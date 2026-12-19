# X7.6 — Native green timer bridge: setTimeout / setInterval in green bodies

**Status: SHIPPED 2026-12-09.** Gate 30 wired (`green-timers:settimeout-setinterval`,
harness `tests/green-threads-conduit/gt_green_timers.js`). Acceptance ALL_GREEN 30/30.
One commit (see git log). C++ surface: `src/green_threads.cc` only.

**REVIEW ROUND (post-ship, independent review SHIP-with-fixes):** F1 one-shot emb-entry leak fixed + `GreenTimerClearImpl` null-guard mirrored + gate de-confounded and expanded to T1-T10 (section 9); reviewer residuals F6/F7 documented (section 10).

---

## 1. Problem (pre-fix)

A green spawn body could not use the timer APIs. Two independent failure layers:

1. **The lift produced a broken `setTimeout`.** The green realm had no timer of its
   own, so `LiftCapturedValues`' global-mention fallback re-parsed the *embedding*
   realm's `setTimeout` (the raw `lib/timers.js` function) into fresh green code. The
   re-parsed copy lost its module-scope free variables: its `validateFunction`
   (wrapped in `hideStackFrames`) references `ErrorCaptureStackTrace`, which exists
   only as `primordials.ErrorCaptureStackTrace` on the embedding realm. The first
   call therefore threw:

   ```
   ReferenceError: ErrorCaptureStackTrace is not defined
       at Object.spawn (node:green_threads:...)
   ```

   The RED proof is captured at `/tmp/gt_timers_gate_prefix.log` (gate rc=1, the
   ReferenceError at spawn time).

2. **Nothing could SERVICE a green-realm timer list even if the function resolved.**
   Green has no `internalBinding('timers')`, no `Environment`, no `uv` loop of its
   own that is guaranteed live across a drive. There was no registry, no expiry
   source, and no delivery path from an expired timer back into a parked body.

## 2. Root cause

- The mention-fallback's *pre-installed* `Has()` guard (the fail-closed check that is
  supposed to keep a re-parse from overwriting a purpose-built green global) runs
  under **pass 1's embedding isolate scope** — a green-heap `Global()->Has()` issued
  while the embedding isolate is current is cross-isolate and silently under-reports
  (`FromMaybe(false)`). It returned `false` even for `gtRead`, which is demonstrably
  installed. So the guard never fired, the broken `setTimeout` lift proceeded, and
  pass 2b installed it over the native (see §5.1 — this is the first of two fixes).
- There was simply no green timer subsystem: no natives, no registry, no expiry
  source, no `kTimer` delivery kind.

## 3. Design — the native bridge

Four pieces, all in `src/green_threads.cc`:

### 3.1 Four natives on every green ctx

`InstallGreenAsyncGlobals` installs `setTimeout`, `setInterval`, `clearTimeout`,
`clearInterval` as `FunctionTemplate` natives on **every** green ctx (body ctx,
worker-isolate ctx, shared ctx) — the same fail-closed precedent as `gtRead` /
`require` / `__rpcLive` / conduit. Installed **before** `RelocateFunction` runs for a
body, so the lift's pre-install check (now authoritative — §5.1) drops the broken
re-parse instead of overwriting the native.

- **Handle**: a plain `{ __gtTimerId: <number> }` object (Timeout-like). No
  `ref()`/`unref()` methods in v1 (see §7).
- **Delay validation**: missing/`undefined` → 1 ms; non-number/non-finite →
  `TypeError`; clamped to `[0, 2147483647]` (Node's `setTimeout` ceiling — beyond it
  Node overflows with a deprecation warning; we clamp honestly).
- **Extra args**: `setTimeout(fn, ms, ...args)` stores the extra args per work
  (`GreenTimerWork::arg_p`, a `vector<unique_ptr<Persistent<Value>>>` — the `args_p`
  idiom, because `Persistent` is non-copyable).
- **Registration affinity**: stamped from `g_green_driving_body` (the owning `gt`,
  `drive_sched`, `is_persist`) + `g_emb_rpc_body_ctx`. Throws
  `"green timer: setTimeout requires a driven body"` if there is no driving body;
  throws `"green timer: the timer service loop failed to start"` if the mailbox
  could not be armed. Every registration appends its id to
  `g_green_driving_body->timer_ids` (owning worker only) for the drive-end sweep.

### 3.2 Green-side registry (process-global)

`GreenTimerWork` holds the V8 `Persistent`s of the callback + extra args + the body's
green ctx, plus the owning body's RPC affinity and `repeat`/`delay_ms`. A
process-global registry (id → work) is guarded by a **leaf mutex**
(`g_green_timer_registry_mtx`): never held across another lock, a V8 call, or a
`uv_async_send`. Ownership rule: **whoever erases, frees** — the work is erased
exactly once by `clearTimeout`/`clearInterval`, the delivery-claim (one-shot only),
or the settle/drive-end cancel; the eraser resets the `Persistent`s and deletes. All
erase sites run on the body's **owning drive worker**, so the `Persistent`s are only
ever reset on the thread that created them.

### 3.3 Emb-side uv_timer mailbox on the gloop daemon loop

A `uv_async` mailbox (`g_green_timer_async`) + a daemon-only id → `uv_timer_t` entry
map live on **GreenIOLoop** (the `gloop` daemon loop), **NOT `uv_default_loop`**.

> **KEY DEVIATION (documented in the commit message):** the original design letter
> said "uv timers on the default loop." That cannot work: in one-shot mode the main
> thread **blocks inside `RunTasks` for the whole drive**, so a default-loop timer can
> never fire while a body is parked. The gloop daemon loop is the only loop guaranteed
> live across every green drive (it already services `gtRead` completions). The
> mailbox `uv_async` is initialized inside `EnsureGloopDaemon`'s `call_once` **before
> the thread spawns** (the same happens-before shape as `g_gloop_daemon_stop`), so the
> daemon thread only ever sees a fully-initialized handle.

ADD / CANCEL mailbox messages serialize the emb-side `uv_timer` entries, which live
**entirely on the daemon thread** (the mailbox-drain cb and the expiry cb both run
there) — so the entry map needs no lock.

> **uv timers are UNREF'd**, and so is the mailbox async (§5.2): a pending green timer
> must never keep the process alive. (The one-shot drive blocks the process
> regardless; a persistent set's ref'd arms are the loop-alive anchors while its
> bodies can still fire timers.)

> **SECOND DEVIATION (documented in the commit message):** repeat timers use libuv's
> **native repeat** (`uv_timer_start`'s repeat argument) instead of the design's
> explicit re-arm at expiry. Same mechanism class (a `uv_timer` re-fires), smaller
> surface: the expiry cb only publishes the `kTimer` work; it never re-arms.

### 3.4 Delivery rides the existing green-call inbox spine

The expiry cb publishes a `kTimer` work through `EmbRpcPublishGreenCall` — a
**WAKE-capable** kind (added to `needs_wake`), so the push + `Reactivate` rouse the
parked body. Each drain site (one-shot + persist) claims the registry work
(one-shot: erase = terminal event; repeat: lookup-only, the work stays registered
until a cancel) and invokes the callback under the **handler-throw idiom** (stderr
report `"green timer: callback threw: %s"` + the drive continues — a throwing
callback never wedges the drive). Delivery of an unknown id (cleared/consumed) is a
no-op and is **not** counted as progress (dead-id drop discipline: `delete w;
continue;`).

### 3.5 Body-scoped timers (cancel-on-settle) — a DOCUMENTED difference from Node

In Node a timer **outlives** the async function that created it. Here green timers
are **body-scoped**: a pending timer is cancelled when its body settles or its drive
ends (the X7.3 destroy-on-settle philosophy applied to timers). Cancel coverage is
**two layers per topology** (no third main-thread sweep):

- one-shot: settle drop (`GreenTimerCancelBody(d)`) + drive-end walk
  (`for (GreenCallData* d : bodies) GreenTimerCancelBody(d);`).
- persist: settle-capture drop + set-close sweep (`GreenTimerCancelSet(rs)`).

Every registration appends to `g_green_driving_body->timer_ids` (owning worker only),
so the sweeps find exactly the body's timers.

> **`GreenTimerCancelSet` deliberately does NOT decrement `pending_timers`.** Works
> found there are orphaned (the owning `GreenCallData` may already be freed by handed
> accounting); decrementing would be a use-after-free. The one-shot **starved gate**
> gained a `pending_timers` clause so a timer-awaiting body BLOCKS (the park
> predicate's inbox-len clause already covers the `kTimer` wake); the persist path
> needs no counter (the worker park predicate has a persist-inbox-len clause).

A live repeat interval keeps its body blockable / waking the worker each tick —
accepted Node event-loop semantics. Documented consequence: a stuck body with a live
interval keeps the drive alive until the watchdog.

### 3.6 Owner-affinity clear (cross-isolate `Persistent` safety)

`clearTimeout`/`clearInterval` compare the work's affinity (`gt` / `is_persist` /
`set`) against `g_emb_rpc_body_ctx`. A mismatch throws
`TypeError("green timer: cannot clear a timer owned by another body")` — resetting a
`Persistent` that belongs to another body's isolate/ctx from the wrong thread is not
safe. Unknown / already-fired id = silent no-op (Node semantics);
`undefined`/`null`/garbage args = no-op.

## 4. Serial mode (GT_SHARED_HEAP=0) is OUT OF SCOPE

In serial mode bodies run on the embedding isolate **without**
`InstallGreenAsyncGlobals` — real Node timers remain, unchanged. The gate is a
shared-heap-mode gate (it asserts the bridge's `{__gtTimerId}` handle shape and the
handler-throw stderr idiom, which only exist where the natives are installed). Both
required modes are shared-heap (default + `GT_SHARED_HEAP=1`) and both are green;
serial mode is explicitly not a target (running the gate there exercises real Node
timer semantics — a throwing callback crashes per genuine Node behavior — not the
bridge).

## 5. Two fixes found during verification (both root-caused, both shipped)

### 5.1 The lift overwrote the native — authoritative pre-install check in pass 2b

The pre-existing pass-1 mention-fallback `Has()` guard (§2) runs cross-isolate and
never fires, so the broken `lib/timers.js` `setTimeout` lift proceeded and pass 2b
**installed it over the native** (the body still saw the lifted source — proven by a
probe: `String(setTimeout)` returned the `lib/timers.js` text, not
`[native code]`).

**Fix:** the **authoritative** pre-install check now lives in **pass 2b** of
`LiftCapturedValues`, where the **green isolate is current** and `Global()->Has()`
reliably sees the green heap — the same fail-closed idiom as
`InstallModuleScopeReject`. A lifted function whose name is already a pre-installed
green global (the timer natives, `gtRead`/`require`/`__rpcLive`/conduit, the binding
shell, the console guard) is **dropped**, never installed over the native. The pass-1
check is kept as a cheap early-out (it also avoids the nested-walk work) with an
honest note that it under-reports. After the fix a probe returns
`String(setTimeout) === "function () { [native code] }"`.

### 5.2 Process-exit deadlock — unref the mailbox async

Every green-timer program **hung on exit** (`process.exit` never returned; the gate's
unref'd watchdog could not fire because the event loop was blocked in native exit
machinery; a `spawnSync` child returned `rc=null`). `sample` was decisive:

- main thread: `ReallyExit` → `Environment::RunAtExitCallbacks` →
  `std::thread::join` → `_pthread_join` (stuck).
- gloop daemon thread: `EnsureGloopDaemon`'s lambda → `uv_run` → `kevent` (never
  exited).

**Root cause:** `uv_async_init` leaves handles **ref'd by default** (the stop handle's
own comment calls it "the REF'd stop handle" with no explicit `uv_ref`). The timer
mailbox async was therefore ref'd too. At exit `StopGloopDaemonOnExit` closes the stop
handle, but the **ref'd mailbox keeps the active-handle count ≥ 1**, so
`uv_run(UV_RUN_DEFAULT)` never returns, the daemon thread never exits, and the join
deadlocks. This was a regression introduced by the mailbox (pre-X7.6 the daemon had
only the stop handle and exited cleanly).

**Fix:** `uv_unref` the mailbox async right after `uv_async_init` — it is a pure
wake-up signal, not a loop-alive anchor (the exact idiom of the detached-RPC async,
`green_threads.cc:10167`). An unref'd async still wakes the loop on `uv_async_send`
(its fd stays in the event base); it only drops out of the active-handle count. Timer
delivery is unaffected (T1–T7 already passed; only *exit* hung). Both exit repros
(`/tmp/gt_exit_plain.js`, `/tmp/gt_exit_throw.js`) went from rc=124 to rc=0.

## 6. Verification matrix

- **Build:** `ninja -C out/Release node -j20` → 0 `error:`, `LINK node` present
  (`/tmp/gt_timers_build.log`).
- **Gate (default mode):** `GT_GREEN_TIMERS_OK failures=0`, rc=0
  (`/tmp/gt_timers_gate_serial.log`).
- **Gate (GT_SHARED_HEAP=1):** `GT_GREEN_TIMERS_OK failures=0`, rc=0
  (`/tmp/gt_timers_gate_shared.log`).
- **Gate T1–T7:** T1 fire-and-resume + handle shape; T2 `clearTimeout` no-op
  semantics (unknown/missing ids); T3 `setInterval` ticks ≥2 + `clearInterval` freeze;
  T4a in-process survival + T4b child-process stderr oracle (`callback threw` +
  `gt-timer-callback-boom`); T5 settle-cancel prompt resolve (<2000 ms, observed
  23 ms); T6 delay ordering; T7 persistent/conduit topology.
- **Acceptance suite:** ALL_GREEN **30/30** (`/tmp/gt_acceptance_30.log`), SUITE_RC=0,
  no zombies, no X7.5 intermittent `std::terminate` fired.
- **Exit repros:** plain + throwing-callback timer programs both rc=0 post-fix.

## 7. v1 limitations (documented, not defects)

- `queueMicrotask` / `setImmediate` are **NOT** bridged (they have no green executor
  yet). Out of scope for v1.
- The handle is a `{ __gtTimerId }` object **without** `ref()`/`unref()` methods.
- `setTimeout` delay is clamped to `[0, 2147483647]` (Node's ceiling) rather than
  reproducing Node's overflow deprecation warning.
- `process.nextTick` fidelity is still pending (the X7 stream-bridge plan's readline
  residual needs it; timers are now fixed).

## 8. As-built anchors (function names — line numbers drift, re-grep)

- `GreenCallData::pending_timers` / `timer_ids` — the per-body counter + id list.
- `GreenEmbRpcCallWork` — `kTimer` kind + `timer_id`; `kTimer` in `needs_wake`.
- `EnsureGloopDaemon` — mailbox `uv_async_init` (+ `uv_unref`) inside `call_once`
  before the thread spawn.
- `StopGloopDaemonOnExit` — flag + `uv_async_send` + join (the exit path §5.2 fixed).
- X7.6 timer subsystem: `GreenTimerWork`, registry (`g_green_timer_registry_mtx`),
  mailbox (`g_green_timer_mailbox` + mutex), `GreenTimerEmbEntryFreeCb`,
  `GreenTimerExpiryCb`, `GreenTimerMailboxCb`, `GreenTimerSetImpl`/`SetTimeout`/
  `SetInterval`, `GreenTimerClearImpl`/`ClearTimeout`/`ClearInterval`,
  `GreenTimerCancelBody`, `GreenTimerCancelSet`, `GreenTimerDeliver`.
- `InstallGreenAsyncGlobals` — the four natives, before `InstallGreenConsoleGuard`.
- `LiftCapturedValues` pass 2b — the authoritative pre-install skip (§5.1).
- One-shot drain `kTimer` branch + settle drop; persist drain `kTimer` branch +
  settle-capture drop + set-close sweep; drive-end walk; starved-gate
  `pending_timers` clause.
- `GreenTimerExpiryCb` one-shot self-close (section 9 F1): for `!repeat`, erase the emb entry + `uv_timer_stop` + `uv_close` after publishing (no per-event emb-entry leak).
- `GreenTimerClearImpl` driven-body null-guard (section 9 F5), mirroring `GreenTimerSetImpl`.


## 9. Review round (post-ship): F1 one-shot leak + gate de-confounding + coverage

An independent reviewer traced the full ship diff and returned **SHIP-with-fixes**
(core sound: ownership/free exactly-once, leaf-lock discipline clean, delivery
id-based so queued-kTimer-after-free is a registry-miss no-op, `pending_timers`
accounting consistent, all four deviations verified justified, serial-mode claims
honest). Fixes applied on top (one conventional commit):

- **F1 (MEDIUM, real leak - the common path).** `GreenTimerExpiryCb` published the
  `kTimer` work but never erased the `g_green_timer_emb_entries` map entry nor
  closed the uv handle for **non-repeat** timers. libuv auto-STOPs a fired
  repeat=0 timer but the handle stays initialized and the map entry stays; no
  CANCEL is ever posted for a delivered one-shot (the delivery-claim erase posts
  none; `GreenTimerCancelBody` sees a registry miss). Result: **every normally-
  delivered one-shot timer leaked one `GreenTimerEmbEntry` + uv handle for the
  process lifetime** - unbounded growth for a per-event `setTimeout` server.
  **Fix:** in the expiry cb, when `!e->repeat`: publish first (so `w` copied
  id/affinity before `e` retires), then erase from the map, `uv_timer_stop`,
  `uv_close` with the existing entry-free callback (legal - the expiry cb runs on
  the daemon loop that owns the map). This made the `GreenTimerCancelBody` /
  mailbox comments ("the emb handle is already closed" for delivered ids) true;
  wording updated.
- **F5 (LOW, hardening).** `GreenTimerClearImpl` decremented
  `g_green_driving_body->pending_timers` with no null check while
  `GreenTimerSetImpl` guards. Mirrored Set's guard (descriptive throw
  `"green timer: clearTimeout requires a driven body"` if no driving body) -
  unreachable today but the asymmetry was a latent null-deref.
- **F8 (cosmetic).** Removed the dead `GreenTimerEmbEntry::interval_ms` field
  (written, never read - native repeat owns the interval). Made the `ClearImpl`
  getter-throw comment honest (a throwing `__gtTimerId` getter propagates, as in
  Node; a non-number value is a silent no-op). Noted fractional-id truncation
  (unreachable in practice; real ids are integers by construction).
- **Gate de-confounded + expanded (F2/F3/F4).** T2 now sleeps 260 ms PAST the
  200 ms delay (an un-cleared timer would observably fire - the old 60 ms sleep
  passed with a completely broken clear). T5b added: a child-process
  cancellation oracle (the child settles the body, then stays ALIVE past the
  5000 ms timer via a main-realm timer; the callback writes a marker file AND
  touches the console guard - either observable fails the oracle; the child
  exits 0 only if neither fired). T8 clear edges (raw numeric id, double-clear
  interval, `clearTimeout` inside a timer callback). T9 concurrent multi-body
  (4 bodies spawned concurrently, per-body counters prove the process-global
  registry has no cross-talk). T10 foreign clear (conduit body A held while
  one-shot body B clears id 1 -> the owner-affinity TypeError, and A's timer
  STILL fires; both halves asserted). **T10 design note:** body A MUST be a
  conduit (persistent) body - a one-shot A would block `native.spawn` (the main
  thread blocks inside RunTasks for the whole drive) and settle before B could
  run, so B would hit a registry miss, not the foreign throw.

The gate is now **T1-T10** (this supersedes section 6's ship-time T1-T7
description).

### Review-round verification

Build 0 `error:` + `LINK node` (`/tmp/gt_timers_fix_build.log`); gate T1-T10
failures=0 in default mode (`/tmp/gt_timers_fix_gate_serial.log`) AND
GT_SHARED_HEAP=1 (`/tmp/gt_timers_fix_gate_shared.log`); 300-one-shot leak repro
rc=0 (`/tmp/gt_leak_repro.js` - every delivered one-shot rides the F1 self-close
path, clean exit, no wedge); acceptance ALL_GREEN 30/30
(`/tmp/gt_timers_fix_acceptance.log`), no zombies, no X7.5 terminate.

## 10. Residuals (reviewer findings, documented - behavior unchanged)

- **F6 (prime-time clear on a RAW async body).** A prime-time `clearTimeout` on
  a raw (unwrapped `native.spawn`) async body throws a bogus foreign TypeError
  because `g_emb_rpc_body_ctx` is not stamped during main-thread prime (only the
  driving body is pinned). **Unreachable via the public API** (the
  `greenBody`/`greenConduitBody` leading await makes prime-time
  registration/clear impossible in practice). Documented, not fixed.
- **F7 (pass-2b first-lift-wins on the shared persist ctx).** Two persist bodies
  with same-named different module-scope helpers: the second body resolves the
  FIRST's version (previously last-wins). Fail-closed direction (a helper name
  collides rather than silently shadowing). Documented, not fixed.
