# Plan: Conduit Backpressure Control Modes — Depth Gate (Hard Force-Park) + `res.write`-Driven Refinement

**Status:** Draft — for review. Not implemented.
**Component:** green-threads conduit backpressure: `lib/green_threads.js` bridge + `src/green_conduit_endpoint.cc`.
**Related:** parent `green-thread-conduit-streaming-plan.md`; sibling `conduit-active-outbound-park-plan.md` (original Phase-4 park-on-write); `conduit-abort-reject-plan.md` (rejection hook); `spawn-conduit-res-backpressure-plan.md` (Model C' API).
**Source-verified:** endpoint struct `GreenConduitEndpoint` green_conduit_endpoint.cc:58-104 (`budget`:70, `out_bytes`:71, `out_pipe`:80, `out_overflow`:81, `arm_ok`:77); `FnConduitWrite` green_conduit_endpoint.cc:326-384 (park predicate 344-382, `GreenStartOutboundWrite` 376-381); `FnCreateEndpoint` green_conduit_endpoint.cc:540-562; `FnConduitSetBudget` green_conduit_endpoint.cc:486-498; `FnConduitQuery` green_conduit_endpoint.cc:502-525; `GreenPersistArmAll`/`PersistSendArms` green_threads.cc:5291 / 3743; `DriveResumePass` outbound resolve green_threads.cc:3992-4011; kExplicit microtasks `body_mq_p` green_threads.cc:2155-2156; `PerformCheckpoint` drives continuations green_threads.cc:2408-2409; `drainRelay`/`writePending` green_threads.js:580-601; `stream.setBudget` green_threads.js:648-651; `conduit()` green_threads.js:517-527; scheduler predicate park `WaitForReactivationWithPred` green-thread-scheduler.cc:502; `BlockGreenThread` green-thread-scheduler.cc:390.

---

## 1. Problem & the corrected model

Backpressure works, but the **park authority** (what decides the body yields) is a single hardcoded depth: `conn.write()` parks when `out_bytes + chunk > budget` (default 65536; examples cap `out_pipe` to 8192). The `res.write()` boolean from the **main thread** — the true signal of downstream accept — only drives the *resume* half (res.write false → `stream.__bp` pause; res 'drain' → `__drive_rearm()` → `DriveResumePass` wakes the body).

Two independent roles, often confused:

| Role | Trigger | Where it lives | Why it can't move |
|---|---|---|---|
| **Force-park** (stop the body racing ahead) | synchronous local check `out_bytes + chunk > budget` in `conn.write`, on the **body's fiber** | `FnConduitWrite`, green_conduit_endpoint.cc:344 | Cooperative fibers self-park at their own `await` (`BlockGreenThread`, green-thread-scheduler.cc:390). `res.write`'s boolean is main-loop-driven and only *observable* to the body on its next write — the body can outrun it (kExplicit continuations drain the whole queue in one PerformCheckpoint sweep until a real green promise force-parks: green_threads.cc:2156, 2408-2409). So a flag alone **cannot** hard-bound the body. |
| **Resume / tighten** (decide *when* it may proceed) | `res.write` boolean → `__bp`/`__drive_rearm` → `DriveResumePass` | main loop + drive worker | This *is* the coupling point: the body's next `conn.write()` only fires after `res.write` returned true. |

**The corrected design (this plan's thesis):**
- The **depth gate is a mandatory hard force-park.** It cannot be removed — it is the only synchronous, local, thread-bound check that stops a runaway body.
- The **`res.write` boolean is a tighter *resume* gate** layered *on top of* the depth gate. It makes the body re-check faithfully against the actual socket-accept signal instead of a byte count, but it does not replace the force-park.

### 1.1 Why `res.write`'s boolean cannot be the sole blocker (proved)
If `conn.write(B)` parked only on "did A's `res.write` return false?":
```
body(conn.write,A): flag==false -> push A -> uv_async_send
main:  relay (concurrent thread) drains out_pipe -> res.write(A) -> if false, set flag
body(conn.write,B): flag==??    -> ???   <-- NOT guaranteed: relay may not have run yet
```
The body writes on a worker; the relay sets the flag on the main loop. Between `conn.write(A)` and `conn.write(B)` there is no ordering guarantee — the body can write A, B, C, D… into the buffer before the flag is set. That is **unbounded memory on a slow client**. The depth gate eliminates this race by force-parking *synchronously* at the over-budget write, independent of main-loop timing.

### 1.2 What `res.write`'s boolean *can* do (and does)
- ✅ **Couple resume:** the body's next `conn.write()` only runs after the previous `res.write()` succeeded (the resume path — `__drive_rearm` → `DriveResumePass` resolves the parked promise only on drain/full-success).
- ✅ **Tighten timing:** let the body re-check against the actual socket-accept boolean, so it doesn't keep producing against a still-full socket just because its queued depth briefly dipped under budget.
- ❌ **Force-park the body on its own** — only the depth gate can do that.

---

## 2. Design: two modes, one endpoint — depth gate always mandatory

### 2.1 New endpoint fields (green_conduit_endpoint.cc:58)
```cpp
enum BpMode { kBudgetDepth = 0, kResWrite = 1 };
BpMode mode = kBudgetDepth;         // chooses WHICH force-park threshold
bool downstream_paused = false;     // set directly off res.write() boolean (main loop)
```
`budget` keeps its existing role, reinterpreted per mode:
- `kBudgetDepth`: `budget` is the **park arbiter** (current behavior, unchanged) — the mandatory force-park threshold.
- `kResWrite`: `budget` is the **mandatory hard force-park floor** (must stay), and `downstream_paused` is the *additional* tighter gate.

**Key constraint (new vs the earlier draft):** `kResWrite` does NOT drop the depth gate — it keeps it as the hard floor and adds `downstream_paused` as a tighter, res.write-driven gate on top. There is no mode where the depth gate is optional.

### 2.2 `FnConduitWrite` park predicate (green_conduit_endpoint.cc:344-384)
Read both `downserver_paused` and `out_bytes` under `ep->out_mtx` (same lock as `out_bytes`/`budget`):
```cpp
bool park = false;
switch (ep->mode) {
  case kBudgetDepth:
    park = (ep->out_bytes + len > ep->budget);                 // mandatory force-park only
    break;
  case kResWrite:
    // depth gate is the HARD floor (never removable); downstream_paused is the
    // tighter, res.write-driven gate layered on top.
    park = ep->downserver_paused || (ep->out_bytes + len > ep->budget);
    break;
}
if (!park) { ep->out_pipe.push_back(s); ep->out_bytes += len; }
else { ep->out_overflow.push_back(s); ep->overflow_bytes += len; over_budget = true; }
```
Everything downstream (overflow relay, `GreenStartOutboundWrite` green_threads.cc:5270, `DriveResumePass` resolve) is unchanged. The mode only changes *how eagerly* the body force-parks.

### 2.3 Set `downserver_paused` off the `res.write()` boolean (main loop)
New native setter `native.__conduit_set_paused(id, bool)` — sets `ep->downserver_paused` under `ep->out_mtx` (**never** held across `GreenPersistArmAll()`; mirror `FnConduitAbort`'s set-under-lock-then-arm pattern, green_conduit_endpoint.cc:770-775). **Main-loop JS** (`drainRelay`/`writePending`, green_threads.js:580) calls it, gated by mode:
```js
// green_threads.js drainRelay — only meaningful under kResWrite (depth gate keeps body safe otherwise):
if (!stream.__bp) {                 // drain fully succeeded -> downstream accepting
  native.__conduit_set_paused(id, false);
  native.__drive_rearm();
}
// res.write() === false path already sets stream.__bp = true; mirror the flag:
native.__conduit_set_paused(id, true);   // mode === kResWrite only
```
The setter is a **no-op in `kBudgetDepth` mode** (gate on `stream.query().mode`), so existing endpoints/tests see zero behavioral change.

### 2.4 Capacity-predicate resume (the tighter *wake* refinement) — folds in here
In `kResWrite` mode, `DriveResumePass` (green_threads.cc:3992) can additionally gate the *wake* on the capacity predicate `out_bytes + chunk_size <= budget`, so the body wakes **only** when its next chunk genuinely fits (no wake→immediate-re-park churn). This is the native-only refinement from the earlier draft; in the two-mode plan it is the recommended *resume* path for `kResWrite` (depth gate still the hard floor). Keep unconditional-resolve for `kBudgetDepth` (unchanged, simpler).

---

## 3. Option plumbing — `conduit(opts)` with `mode`

```js
// lib/green_threads.js — public entry (green_threads.js:517)
function conduit(opts = {}) {
  const ep = native.create_conduit_endpoint(
    opts.mode === 'res-write' ? 1 : 0          // mode flag (park authority)
  );
  const id = ep.id;
  if (opts.budget != null) stream.setBudget(opts.budget);  // mandatory hard force-park floor
  ...
}
```
- **Default `mode` = `kBudgetDepth`** (`0`) — fully backward compatible.
- `create_conduit_endpoint(modeFlag)` (green_conduit_endpoint.cc:540) stores it on the endpoint under a constructor lock (creation is main-loop, single-threaded, so a plain assignment is safe).
- Existing callers (`spawn` Model C', tests, examples) that omit `mode` keep current behavior verbatim.
- `stream.setBudget(n)` (green_threads.js:648) always sets `budget`, which in **both** modes is the **hard force-park floor** — so its contract is now uniform (a memory/park floor), documented per-mode in §4.

### 3.1 Decided native binding layout (closed)
- **`mode` → construction arg.** `conduit(opts)` forwards `opts.mode === 'res-write' ? 1 : 0` to `create_conduit_endpoint(modeFlag)`. Mode is a *construction-time* property (it changes the endpoint's fundamental behavior), so it is NOT folded into the runtime `setBudget` native call.
- **`budget` → `__conduit_set_budget(id, n)` unchanged** — purely the hard force-park floor in both modes. It is **not** reused to carry the transient flag (that would overload one binding with two unrelated meanings).
- **`downserver_paused` → dedicated `__conduit_set_paused(id, bool)`** setter — a transient runtime signal, set/cleared by the main loop, never at construction.
- Net: mode via constructor, one new runtime setter, zero signatures changed on `setBudget`.

### 3.1 Feature matrix
| | `kBudgetDepth` (default) | `kResWrite` (new) |
|---|---|---|
| **Hard force-park** (mandatory) | `out_bytes + chunk > budget` | same depth floor, **never removed** |
| Additional tighter gate | none | `downstream_paused` (res.write boolean) |
| Reacts to | depth proxy of downstream fullness | **actual** socket-accept boolean (tighter) |
| Deterministic memory bound | yes | yes (depth floor) + res.write |
| Backward compatible | yes (default) | opt-in only |

---

## 4. Verification (run after rebuild)

`green_threads.js` is **snapped into `libnode.a`** (`out/Release/obj/gen/node_javascript.cc` as `green_threads_raw`) — JS edits require `make -j20`. Native edits require `ninja -C out/Release node -j20`.

1. **Forced-outrun memory test (design-critical):** build a throwaway config with the depth gate **removed** and `downserver_paused` as the *sole* trigger; stream against a throttled / no-read client; assert peak in-flight memory **exceeds `budget` and scales with the downstream socket up to the full stream size**. This proves the depth gate is *necessary*: it is the only thing bounding conduit memory to `budget`. Done and measured (see §4b).

   **Stronger finding (empirical, both modes):** the removal MUST be tested in **both** modes. In `kBudgetDepth` (default) `downserver_paused` is a no-op, so the body floods (`parks=0`). In `kResWrite` the flag flips true (res.write fires) yet `parks` is **still 0**: the body's `conn.write()` returns a resolved `true` (park=false) and each `await true` resolves on the green microtask loop **faster than the main loop can drain `res` and set the flag**, so `downserver_paused` is always one write behind and never parks it. Probe: first driver tick shows `out_pipe_bytes == 64000` (the entire 500-chunk stream) before any drain. **Conclusion:** the depth floor is the only mechanism that reliably parks a racing body, because `FnConduitWrite` checks `out_bytes + len > budget` **synchronously under `out_mtx` at write time** — no main-loop round trip, nothing can outrun it. The res-write gate is structurally insufficient on its own; it only tightens timing when the floor is present.
2. **Two-mode parity harness:** run the same 1000-chunk stream under both modes against the throttled client; assert identical delivery (`delivered = N`, `server_dupes = none`, body completes). Modes must be behaviorally equivalent on the happy path.
3. **Forced-park invariant (both modes):** under the throttled client, assert `out_bytes` never exceeds `budget` (kBudgetDepth) and, in kResWrite, assert `conn.write()` parks iff `downserver_paused` (or depth exceeds floor). The depth floor must always hold.
4. **Downstream-paused assertion (kResWrite):** instrument `stream.query()` to expose `downserver_paused`; assert it flips true after `res.write()` returns false and clears on full drain — proving it faithfully tracks the boolean.
5. **Tightness benchmark:** measure park→release cycles/sec under bursty intermittent reads (5 ms read / 25 ms pause) in both modes; `kResWrite` should show **≤** cycles of `kBudgetDepth` (or equal) — quantifying the tighter-coupling claim. If equal, `kResWrite` is inert and can be dropped (the flag still adds nothing, but the depth gate remains).
6. **Capacity-predicate resume (kResWrite only):** assert wakes ≤ re-arms (wakes strictly fewer when a partial drain frees capacity).
7. **Backward-compat smoke:** `conduit()` with no `opts` and with `opts.mode='budget'` behaves identically to current HEAD for existing examples/tests.
8. **Regression (kBudgetDepth unchanged):** `ph5_longrun` memory bounded; `fa_trivial`, `fa_for_await` settle; CoW baseline unchanged; `h_conduit_spawn.js` H1–H5 numbers unchanged; real-HTTP example headline intact; no zombie `node`.

---

## 4b. Empirical necessity results (measured, 2026-12-02)

Harness: `tests/green-threads-conduit/h_depth_floor_counterfactual.js` — single awaiting body,
`total=500`, `bytes=128`, `budget=1024`, throttled res drain (`throttle=4` ticks), swept across
downstream socket `cap`. Peak measured = native `out_pipe` + `overflow` + JS-relay `pending` + res buffer.

`cap(socket)` → `max_inflight` / `parks` — **WITHOUT depth floor** vs **WITH depth floor** (current build):

| cap(socket) | WITHOUT floor (max / parks) | WITH floor (max / parks) |
|------------:|-----------------------------|--------------------------|
| 1,024       | 1,024 / 0                   | 2,176 / 62               |
| 2,048       | 2,048 / 0                   | 3,200 / 58               |
| 8,192       | 8,192 / 0                   | 8,576 / 61               |
| 32,768      | 32,768 / 0                  | 9,472 / 61               |
| 131,072     | 64,000 / 0 (FULL stream)    | 9,472 / 61               |

Findings (honest, does NOT claim unbounded runaway; claims a bounded-vs-uncontrolled bound):
- **Without the depth floor** in default mode: `parks=0` — the conduit applies **zero** backpressure;
  `res.write()===false` is ignored (`downserver_paused` never set because the set helper is mode-gated
  to no-op in `kBudgetDepth`). Peak in-flight = `min(cap, total*bytes)` — it tracks the downstream socket
  capacity, reaching the **entire 64 KB stream** at a 128 KB socket (64× the 1,024 budget).
- **With the depth floor**: peak in-flight plateaus at ~9,472 (≈ `budget` + throttled-lag window)
  **regardless of socket cap** — a hard ceiling set by `budget`, not by the socket.
- So the depth floor is *necessary* in the precise sense that it is the **only** mechanism bounding
  conduit memory to the chosen `budget`; without it memory is uncontrolled by the budget and scales with
  socket/stream size. (Not "infinite runaway" — capped by socket + stream, but 64× larger and with no
  backpressure applied.)

---

## 5. Risks / open questions

- **Lock discipline (highest priority):** `downserver_paused` is written by main-loop JS via `__conduit_set_paused` and read by the body in `FnConduitWrite` — **both must hold `ep->out_mtx`**, exactly like `out_bytes`/`budget`. Never read it lock-free, and never hold `out_mtx` across `GreenPersistArmAll()`.
- **The depth floor is mandatory, not optional.** The whole thesis of this plan (§1) is that the `res.write`-driven gate *supplements* — never *replaces* — the depth gate. §6 must never describe a mode that drops it. **Empirically stronger than "supplements":** without the floor, `parks=0` even in `kResWrite` mode — the body's `await true` microtask loop outruns the async `res.write` signal (probe shows the full 64000-byte stream in `out_pipe` before the first drain). The depth floor is checked synchronously under `out_mtx` at write time, so it is the **only** mechanism that reliably parks a racing body; the res-write gate alone is structurally insufficient.
- **Do not hold `out_mtx` across arming.** `__conduit_set_paused` sets the flag then returns; the subsequent `__drive_rearm()` → `GreenPersistArmAll()` runs *after* the mutex is released. Mirror `FnConduitAbort`'s pattern (green_conduit_endpoint.cc:770-775: set under lock, arm after).
- **Flag lifetime across re-arm.** `downserver_paused` must be cleared *before or together with* `__drive_rearm()`, else a body could wake while `downserver_paused` is still true and immediately re-park. Tie the clear to the same `if (!stream.__bp)` full-drain branch.
- **Intermittent `res.write()===false` flapping.** A client that rapidly flaps false→true could toggle `downserver_paused` at high frequency. The flag set is O(1) under a short lock; keep the setter minimal (no logging, no allocation).
- **Is the flag actually tighter (§4.5)?** If `downserver_paused` rarely adds a park beyond what `out_bytes ≥ budget` already does (by the time `res.write()===false`, `out_bytes` is already at budget), the new mode yields no measurable benefit and `kResWrite` can be dropped — the depth floor still stands.

---

## 6. Files touched

- `src/green_conduit_endpoint.cc` — `GreenConduitEndpoint` (+`mode`, `downserver_paused`); `FnCreateEndpoint` (accept mode flag); `FnConduitWrite` (mode-aware park predicate, **depth floor kept in both modes**); `FnConduitQuery` (+`mode`, `downserver_paused`); new `__conduit_set_paused`.
- `src/green_threads.cc` — (optional, §2.4) `DriveResumePass` outbound capacity-predicate gate for `kResWrite` only.
- `lib/green_threads.js` — `conduit(opts)` (+`mode`, forwarded to `create_conduit_endpoint`); `drainRelay`/`writePending` call `__conduit_set_paused(id, …)` keyed on `stream.query().mode`; `setBudget` doc now uniformly "hard force-park floor".

---

## 7. Do / Don't

- **Do** treat the depth gate as the **mandatory hard force-park** in *every* mode — it is the only synchronous, race-free way to stop a runaway body.
- **Do** default to `kBudgetDepth` (0) — existing behavior must be byte-for-byte unchanged.
- **Do** make `downserver_paused` set/clear live in the *main-loop* relay JS (`drainRelay`), the only place the `res.write()` boolean is visible.
- **Do** run the forced-outrun memory test (§4.1) before committing `kResWrite` — it proves the depth gate cannot be dropped.
- **Don't** read `downserver_paused` without `ep->out_mtx`; **don't** set it under lock and then arm; **don't** expose a third `setFloor()` API — `setBudget` *is* the floor.
- **Don't** change `conn.write()`'s JS contract (still returns a green Promise); the mode is invisible to body code except that parking is driven by a tighter authority.
- **Don't** imply in docs/tests that `res.write`'s boolean alone can block the body — it couples *resume*, and the depth floor remains the force-park.
