# Conduit Pump+Worker Unification Plan (Option A)

Status: DESIGN (A1) — pre-implementation. Branch `feature/green-threads`.
Decision record for migrating the conduit persistent drive off the main thread and
onto the GT worker topology, satisfying green-spawn rule #2 (single surface: native
spawn is the only async-parallel mechanism; conduit is a layer on top, never a second
green-drive path).

## 1. Why unify (problem statement)

Today there are TWO green-drive paths:

| | one-shot async spawn | conduit (`spawnConduit`/`spawnDrive` → `__drive_persist`) |
|---|---|---|
| drive entry | `RunTasks` → `DriveGreenAsyncBodiesParallel` (green_threads.cc:3044, called :4190) | `PersistDrive` (:4955, export :6032) |
| resume thread | GT worker threads (`run_partition` :3092) | MAIN thread (`GreenPersistArmCallback` :4924 → `DriveResumePass` :4655) |
| pump | pump thread: `Isolate::Scope(emb)` + `uv_run(emloop)` + `uv_run(gloop)` + emb checkpoint + RPC service (:3402-3440) | none — main loop is the de-facto pump (`uv_run(GreenIOLoop, NOWAIT)` inside the pass :4676) |
| emb work during drive | pump thread only (main blocked on join :3445) | main thread only (RPC falls back to legacy bridge) |
| `require()` in body | RPC bridge (service active) | legacy direct-entry → **FATAL** (pre-existing; null-native-context-root class) |
| lifetime | bounded (join; drive ends at settlement) | unbounded (ref'd arm keeps loop alive until endpoints close) |
| execution | serial per green isolate (mutator lock :3150); workers = OS cores | serial on main loop (:4501-4507 comment: "true cross-body parallelism ... is a follow-up") |

Consequences of the split (all empirical, this session):
1. conduit + `require()` FATALs (legacy bridge on main-thread resume; `tid=0x1`, inside `__drive_persist` ApiCallbackExitFrame) — RPC service cannot exist because the service thread would be the same thread running the body (cv.wait deadlock) or a second thread entering emb (FATAL class).
2. conduit→one-shot same-process interference hang (proven pre-existing via stash+rebuild on HEAD). ROOT-CAUSED this session — NOT the gloop double-caller theory: the one-shot pump's `uv_run(emloop, UV_RUN_DEFAULT)` only returns when emloop's active-handle count hits 0, and a LIVE conduit endpoint keeps a REF'd uv_async arm on uv_default_loop for its whole lifetime (by design). First one-shot spawn after any open conduit endpoint: pump wedges in uv_run forever, main blocks on pump.join(), caller promise never settles (evidence: trace build — needs_emb=0 + DRIVE-START bodies=1, then no DRIVE-RETURNED; CPU flat; closing the endpoint → works; conduit→conduit unaffected). FIXED in Batch 1 commit: pump uses `uv_run(emloop, UV_RUN_NOWAIT)` + 1ms timed park on `g_emb_rpc_pump_cv`; RPC wake moved from uv_async handles (removed) to the condvar (`g_emb_rpc_queue_len` + empty-lock handshake in `EmbRpcRoundTrip`). Permanent gate: tests/green-threads-conduit/gt_conduit_interference.js (shapes c1s/c1s_noaw/c2c/c1sd sequential) + acceptance run_one line.
3. Rule #2 unsatisfied; legacy-bridge deletion (plan Phase 4) blocked on it.

## 2. Target topology (unified)

```
main thread (Node loop)          global persistent worker      gloop daemon pump
  owns emloop (uv_default_loop)    owns ALL green-isolate JS     owns gloop
  services:                        for every live persist set:    (UV_RUN_DEFAULT,
  - RPC queue (async_em cb)        - resume passes (reads,         single caller,
  - caller-promise settle cb         conduit in/out/messages,      process-lifetime)
  - conduit feed -> endpoint          emb-Promise reactions)
  - res.write relay + 'drain'     - parks on scheduler cv
  - arm callbacks -> wake worker
                                  one-shot drive workers (per spawn, bounded, unchanged except gloop)
```

Thread-ownership matrix (the invariant that keeps isolates single-threaded):

| State | Main thread | Persist worker | One-shot worker | gloop daemon | Pump (one-shot) | Pool threads |
|---|---|---|---|---|---|---|
| emb isolate JS (loader, RPC service, caller resolve, res relay) | YES (detached mode) | never | never | never | YES (one-shot mode; main blocked) | never |
| green isolate JS (body resume, checkpoint, deserialize) | PRIME ONLY (before user code — leading await) | YES (all sets, serial) | YES (its partition) | never | never | never |
| uv_default_loop (emloop) | YES (Node loop; one-shot: NO — blocked on join) | never | never | never | YES (one-shot only) | never |
| GreenIOLoop (gloop) | NEVER after this change | never | never | YES (sole caller) | NO (changed) | NEVER |
| endpoint pipes/msgs | feed/relay/post (main-loop API) | dequeue (with locking, see §4.4) | — | — | — | — |
| RPC registry/cache (pump-thread-only today) | services in detached mode | enqueue + block | enqueue + block | — | services in one-shot mode | — |

Key facts that make this sound:
- `greenBody`/`greenConduitBody` wrappers (lib/green_threads.js:70-89, :99-111) put a
  leading `await Promise.resolve()` BEFORE `fn.apply` — user code (incl. `require`)
  NEVER runs during main-thread prime; it first runs on worker resume. This is what
  keeps RPC (worker blocks on cv; service runs on main) deadlock-free.
- `ReactivateGreenThread` is already callable from any thread (pool thread proven;
  green-thread-scheduler.h:99-101) and `notify_all` wakes every parked worker
  (:111-120). Park predicates must be lock-free (evaluated under `react_mutex_`,
  :118-119) — conduit wakes therefore use atomic flags, never endpoint peeks.
- Read completion already carries a per-read owner (`w->owner_sched->ReactivateGreenThread(w->owner_gt)`,
  green_threads.cc:2676) — persistent bodies bind their reads to the persistent
  scheduler at submission, so gtRead wakes need no arm broadcast at all.
- The one-shot worker loop (`run_partition`) already implements the exact resume-pass
  shape the persistent worker needs (drain finished reads → resolve → yield-spin
  `pump_done` → free :3218-3221; drain settled emb reactions via `CopyValueAcross`
  :3231-3267; `PerformCheckpoint` on the body's own queue :3279-3281; settled check
  :3292-3298). The persistent worker = that loop + conduit dequeue steps + settle
  handoff + unbounded lifetime.
- `DriveResumePass`'s green-JS core is structurally identical to `run_partition`
  (same resolver+checkpoint model) — the migration moves code between threads, not
  rewriting semantics.

## 3. Wake paths (unified)

| Event | From thread | Mechanism | To |
|---|---|---|---|
| gtRead completes | libuv pool | `owner_sched->Reactivate(owner_gt)` (existing :2676; persistent reads bind owner at submit) | persist worker |
| conduit feed (`__conduit_feed`) | main | existing `GreenPersistArmAll` → arm broadcast → arm cb (main) sets set/body `wake_pending` atomic + `Reactivate` parked gts (or cv notify) | persist worker |
| res 'drain' (`__drive_rearm` :6040) | main | same as feed | persist worker |
| emb-Promise settles | main (emb microtasks, Node loop) | `GreenEmbPromiseReaction` → `emb_settled` + `Reactivate` (existing one-shot path :3225-3230, :3335-3339) | persist worker |
| RPC method call | persist worker | enqueue + `uv_async_send(async_em)` (existing) + cv.wait | main services (GreenEmbRpcAsyncCb on emloop) |
| body settles | persist worker | per-set `settle` uv_async on emloop → main cb runs `PersistResolveCaller` (emb) → ack flag | main resolves caller promise; worker then frees green state |
| all bodies settle | persist worker | `set` uv_async → main cb: `PersistRelease` + `uv_close(arm)` (existing close_cb frees rs :4942-4946) | main tears down set; worker exits when no sets remain |

The arm machinery (`g_persist_arms`, `PersistSendArms`, broadcast) is KEPT but its
callback role changes: from "run DriveResumePass on main" to "wake the persist
worker". Feed/drain ordering and FIFO coalescing semantics are preserved (one wake
per event batch; worker re-checks state under its own locks).

## 4. Required changes (batched; ONE build at the end of each batch)

### Batch 1 — gloop single-owner daemon pump — **SHIPPED** (commit this tree, src/green_threads.cc)
1. DONE — process-lifetime daemon: `EnsureGloopDaemon()` (call_once; thread `g_gloop_daemon` loops `uv_run(gloop, UV_RUN_DEFAULT)` until `g_gloop_daemon_stop_requested`; ref'd `g_gloop_daemon_stop` uv_async on gloop keeps uv_run blocked idle — cannot keep the process alive since gloop ≠ the Node loop; stop handle uv_closes in `GloopDaemonStopCb` on the daemon thread). `StopGloopDaemonOnExit(void*)` AtExit hook registered LAST in InitGreenThreads (after `DisposeWorkerIsolatesOnExit`) → runs FIRST (LIFO): flag + uv_async_send + join. Lazy start: `EnsureGloopDaemon()` at gtRead submit before `uv_queue_work`.
2. DONE + EXTENDED — one-shot pump dropped `uv_run(gloop)` and the gloop capture (emloop only now; comments updated). **Beyond plan:** the pump ALSO dropped blocking `uv_run(emloop, UV_RUN_DEFAULT)` — that was the interference wedge (§1.2): now `UV_RUN_NOWAIT` + end-of-iteration timed park `{unique_lock lk(g_emb_rpc_pump_mtx); if (!pump_stop && g_emb_rpc_queue_len == 0) g_emb_rpc_pump_cv.wait_for(lk, 1ms, pred);}`. RPC wake rebuilt on the condvar: `g_emb_rpc_async_em/_g` handles, init flags and `GreenEmbRpcAsyncCb` REMOVED; `g_emb_rpc_pump_mtx/_cv` + `g_emb_rpc_queue_len` atomic added near the queue decls; `EmbRpcRoundTrip` = enqueue under queue_mtx → len++ → empty pump_mtx lock_guard (handshake vs park) → notify_all → cv.wait(done); `EmbRpcServiceQueue` len-- on pop; teardown = pump_stop + empty lock_guard + notify_all + join.
3. DONE — `DriveResumePass`: both `uv_run(GreenIOLoop, NOWAIT)` runs removed (:4676 block → comment; :4705 wait → `std::this_thread::yield()` spin with handoff comment). Daemon is sole gloop caller by construction.
4. DONE — verified: acceptance ALL_GREEN 10/10 + interference probes (9 modes across 3 probe versions, all COMPLETE; trailing PROBE_HANG only where endpoints deliberately left open = ref'd-arm process-alive, expected) + RPC gate failures=0 + p0 RESOLVED + MSG_CHANNEL/SAB/FA/SPAWN_CONDUIT green + no zombies. Permanent gate `tests/green-threads-conduit/gt_conduit_interference.js` added (acceptance #11).

### Batch 2 — persistent drive worker (the core migration) — **SHIPPED**
 As-built deltas vs the plan text (deviations disclosed; items 1-5 implemented as
 specified except where noted):
 - Worker lifecycle: `PersistentDriveWorkerMain` + `EnsurePersistentDriveWorker`
   (lazy, first persist drive) + `StopPersistentDriveWorkerOnExit` AtExit hook
   registered BEFORE `StopGloopDaemonOnExit` → runs AFTER the gloop daemon stop and
   BEFORE `DisposeWorkerIsolatesOnExit` / `DisposeGreenIsolate` (LIFO). Worker is
   global; main joins only at teardown; per-set ref'd uv handles are the only
   process-alive dependency.
 - `GreenResumeSet` reworked: worker-owned parked/handed lists; settle hand-off
   queue with `handoff_mtx`/`settle_sent`/`all_done`; close chain 2→1→0
   (`close_count`). `PersistentDriveSetPass` runs on the worker under
   `ScopeMut(&g_green_mutator_lock)` with burst re-drain via `progressed` (replaces
   the plan's main-loop re-arm).
 - Settle values captured into self-contained `GreenIR*` trees + faithful Error
   recon metadata (`settle_ir`/`settle_err_recon`); `PersistResolveCallerFromIR`
   rebuilds caller values on emb only (main owns emb).
 - `GreenCallData` gained `drive_sched` (per-body scheduler binding — one-shot vs
   persistent reactions cannot cross) + handoff fields; reaction guard routes
   persistent-sched reactions to the global wake (`g_persist_wake` + dedicated
   `g_persist_wake_gt`), never touching `r->data`. `GreenIoExecute` reactivate
   lambda is three-way (persistent wake / one-shot owner / arms fallback); depth
   probe atomics added. Prime wrapped in the mutator lock.
 - DEVIATION: `BlockGreenThread` on body green threads omitted — the worker drives
   bare descriptors; the scheduler's runnable-queue consumer for a blocked list
   doesn't exist in this path (drain's `EnqueueGlobal` garbage is inert).
 - DEVIATION: global `g_persist_wake` flag + dedicated `g_persist_wake_gt` replace
   the plan's per-body `wake_pending` atomics.
 - DEVIATION: `pending_emb` (bridged emb-Promise reactions) leaked by design in v1
   — worker `re.release()`s at settle (old `PersistFreeBody` convention). Draining
   would require the worker entering the emb isolate while the main loop runs
   concurrently; no Batch 2 surface produces them.
 - §4.4 landed: `ep->closed`/`ep->aborted` → `std::atomic<bool>` with documented
   write-once protocol for `abort_msg`; `FnConduitAbort` idempotent (first reason
   wins); acquire/release ordering documented at each lock-free read site.
 - Race fixes found by the new gate (worker body first-run vs main-loop
   close+erase): `ConduitTryDequeueInbound`/`InMsg` missing endpoint → terminal-
   closed reject (erase happens post-close; returning false would park the body
   forever); `FnConduitRead`/`FnConduitRecv` dead-backref branch → already-rejected
   promise with the exact close strings (`...while conn.read() was parked` /
   `...while conn.recv() was pending`) instead of a TypeError or an undrainable
   park; `FnWrapEndpoint` unknown/erased id → dead wrapper (null backref) instead
   of RangeError — deterministic in both race modes.
 - Risk 5 fix: `spawnDrive` `const res = opts && opts.res` (bare `res` was a
   ReferenceError).
 - NOTE: with GT_SHARED_HEAP=1 persistent bodies always run on the shared green
   isolate (worker-isolate cache is one-shot/RunTasks-only) — pre-existing
   behavior, unchanged.
 - Verification (coordinator re-ran independently): acceptance ALL_GREEN 12/12
   (incl. NEW gt_conduit_worker_drive.js, 9 CHECK-OK, GT_CONDUIT_WORKER_DRIVE_OK
   failures=0); RPC gate w/ hatch failures=0; p0 RESOLVED; MSG_CHANNEL_OK /
   MSG_CHANNEL_BODY_OK / SAB_OK / SPAWN_CONDUIT_OK / FA_TRIVIAL_OK; close-repro
   10/10 deterministic (was 4/6 flaky TypeError); no zombie nodes; binary matches
   tree (ninja no-op).
1. `PersistentDriveState` (global, worker-owned): one OS worker thread + one
   `vi::GreenScheduler` (created at first persist drive, `g_persistent_drive_scheduler`;
   process-lifetime like the daemon). Worker loop: for each live set (round-robin),
   per body: mutator-lock-free (single worker owns ALL green JS — no cross-thread
   green-isolate access by design), pin `g_green_driving_body`, GC window
   (`GreenEnterAlwaysAllocation`/`Leave` per pass — existing :4663/:4887 pattern),
   drain finished reads (yield-spin pump_done), drain settled `pending_emb`
   (CopyValueAcross emb→green — NEW for conduit bodies, free win), conduit
   in/out/msgs dequeue (§4.4), `PerformCheckpoint`, settled check.
   Park: `BlockGreenThread` + `WaitForReactivationWithPred` with lock-free predicate
   (own bodies' finished reads / emb_settled / `wake_pending` atomics).
2. `PersistDrive` changes (:4955+): create/ensure scheduler+worker BEFORE prime;
   prime bodies on main as today (leading-await contract); bind each body's reads to
   the persistent scheduler (owner capture at submit — remove the `g_async_drive_scheduler
   = nullptr` pin :4994, replace with persistent scheduler); NO first `DriveResumePass`
   on main (:5047 — worker does the first pass); arm cb role change (§3); set
   registered with worker (worker-owned mirror list + atomics for wake flags).
3. Settle handoff: per-set `settle` uv_async (emloop). Worker → main: "body(s)
   settled, resolve callers". Main cb: `PersistResolveCaller(d)` (existing :4552,
   emb-scoped, main owns emb) → `d->caller_resolved.store(true)`. Worker observes
   flag → resets green Persistents (`PersistFreeBody` :4894 green-side parts) → frees.
   Set-done: worker → main cb: `PersistRelease` + `uv_close(arm)` (existing pattern
   :4941-4946); main joins worker only at process teardown (worker is global, not
   per-set).
4. `GreenIoExecute` persistent branch (:2666): retire `g_persistent_drive_count`
   arm-broadcast for READS (owner-pointer Reactivate covers persistent reads);
   keep broadcast only for feed/drain wakes (arm cb → worker wake). Count may still
   gate daemon/scheduler lifecycle.
5. Teardown ordering: last body settles → settle handoff → caller promises resolve →
   set-done → arm closed/freed → worker parks (no live sets). Endpoint close rejects
   parked bodies via existing aborted paths (worker dequeues reject/abort).

### Batch 3 — RPC service in detached mode + conduit require — **SHIPPED**
1. `g_emb_rpc_service_active` semantics: true while (one-shot pump running) OR
   (≥1 persist set live). `GreenEmbRpcAsyncCb` (emloop) services on MAIN in detached
   mode — already valid: main owns emb under Node loop; service = loop callback, not
   nested in user JS. Registry/cache access moves from "pump-thread-only" to
   "service-thread-only" (one-shot pump OR main — never both live for the same
   queue... verify: one-shot and persist sets CAN coexist in one process (interference
   scenario) → service-thread election: whichever armed last? SIMPLEST v1: persist
   worker NEVER services; main services whenever async_em fires (one-shot pump also
   uv_runs emloop → cb fires there too — SAME queue serviced from two threads?!
   → guard: EmbRpcServiceQueue takes a service mutex; drain is idempotent under mtx
   (existing queue mtx covers pop; registry access must then also be mutex-guarded or
   restricted). DECISION: add `g_emb_rpc_service_mtx` around registry/cache/mutex
   mutations in EmbRpcServiceQueue; both service contexts (pump cb, main cb) serialize
   on it. Worker-side registries stay worker-local (enqueue only).
2. Defensive trampoline check: if the calling green thread is the MAIN thread's prime
   context (should be impossible per leading-await contract), throw honest error
   instead of cv.wait deadlock ("require during prime — body must await first").
3. Conduit bodies with `require()` now work (service active while set live). Gate:
   extend gt_green_require_bridge.js or new gt_conduit_require.js — conduit body,
   no hatch needed?? NOTE: routing (BodyNeedsEmbeddingRealm) still routes require-ing
   ASYNC bodies to emb by default; conduit bodies bypass detection (no
   __gtOriginalSource) → stay green → RPC. So conduit+require works WITHOUT the hatch
   once Batch 3 lands. GT_FORCE_GREEN_REQUIRE hatch unchanged for one-shot.
4. Legacy bridge (`GreenBridgeRequireLegacy`): still required for SYNC pool bodies
   (no scheduler/worker). Deletion stays a later phase (sync-pool routing or service).

**As-built (Batch 3 + handle-scope window handshake):**
1. Detached service: `g_emb_rpc_detached_async` — UNREF'd uv_async on uv_default_loop
   (never closed; lazily armed once in PersistDrive; .data=emb) +
   `GreenEmbRpcDetachedCb` (service_active+queue_len gates; Isolate::Scope;
   EmbRpcServiceQueue). Service-active UNION: `g_emb_rpc_pump_running`
   (DriveGreenAsyncBodiesParallel arm/disarm) OR `g_emb_rpc_persist_set_count`
   (PersistDrive registration / PersistReleaseSet) via `EmbRpcRefreshServiceActive()`;
   `EmbRpcRoundTrip` sends the detached handle when armed.
2. §4.3.1 DECISION landed: `g_emb_rpc_service_mtx` + documented lock order
   (service_mtx -> queue_mtx pop-only -> req->mtx); service contexts never take
   `g_green_mutator_lock`.
3. §4.3.2 prime guard landed: thread_local `g_emb_rpc_on_main_thread` (set in
   DriveGreenAsyncBodiesParallel + PersistDrive); both RPC entry points throw
   'require during prime -- body must await first'.
4. Conduit+require needs NO hatch (conduit bodies bypass source detection) — the gate
   proves it; GT_FORCE_GREEN_REQUIRE only routes the gate's ONE-SHOT body.
5. HANDLE-SCOPE WINDOW HANDSHAKE (the race fix — see §7 risk 1 for root cause):
   `g_green_handle_window_open` + `g_green_window_mtx`/`_cv` +
   `g_green_persistent_pass_count`; `GreenHandleWindowOpen(emb)` called on main from
   RunTasks AND M2Probe BEFORE `SetIsolateHandleScopePerWorker(true)`: marks the
   window, then drains registered passes while MAIN re-entrantly services their
   blocked RPCs (main is the only emb owner inside the blocked native call; the pump
   is not armed yet; the detached cb cannot fire on a blocked main) — never taking
   the mutator lock, so every registered pass unblocks (full deadlock analysis in the
   code comment block above GreenHandleWindowOpen). `GreenWindowPassGuard` at
   PersistentDriveSetPass entry registers + defers on the cv WITHOUT mutator lock
   (holding it would stall drive-worker joins forever); dtor deregisters + wakes the
   drain. `GreenHandleWindowClosePasses()` runs at the END of RunTasks (after the
   result copy-back + teardown, which allocate single-threadedly on the green heap
   with the CAS bump pointer disarmed at the flag-OFF point — a pass must not resume
   mid-copy-back) and at M2Probe end. Registration vs. open is race-free by
   construction: flag-set + count-read on the open side and flag-check +
   count-increment on the pass side share ONE `g_green_window_mtx` critical section.
6. HAZARD-5 GUARD (introduced by the union semantics): thread_local
   `g_green_no_rpc_servicer_thread` set on GreenThreadPool/M2Probe one-shot workers
   (no pump; the detached cb needs the loop) — while a service context is armed
   (e.g. a live persist set), their require()/bridged calls throw the honest 'no
   embedding service thread' error instead of an RPC nobody can service (cv hang) or
   legacy emb entry (GetRootForNonJSReceiver FATAL from a green-armed worker —
   pre-existing class). Pre-Batch-3 routing is preserved where it worked
   (service_active false -> legacy for sync pools with no live sets).
7. Legacy bridge untouched (still serves sync-pool bodies with no live sets).

### §4.4 Conduit dequeue thread-safety (part of Batch 2)
`ConduitTryDequeueInbound`/`ConduitTryDequeueInMsg`/`ConduitEndpointAborted`/
`ConduitPeekInbound` (green_conduit_endpoint.h:66-88) are documented "main-loop
only" because `ep->aborted/closed` are read WITHOUT the conduit lock. Migration:
- make `aborted`/`closed`/terminal flags `std::atomic<bool>` (+ reason mutex-guarded
  or atomic<shared_ptr<string>> — pick the smallest sound change);
- dequeues already take `msgs_mtx` — keep; document new contract: "callable from the
  owning drive worker; feeders remain main-loop";
- rewrite header comments (:61-88, :117-121) and the DriveResumePass ownership
  comments (:4710-4717, :4767-4774) to the new thread model.

## 5. Deadlock analysis (Batch 2/3)

- Worker blocks on RPC cv holding `g_green_mutator_lock` (shared mode): main services
  RPC without the mutator lock (service path never takes it) → no cycle. Other persist
  bodies stall during an in-flight RPC — accepted v1 serialization (same as one-shot).
- Prime deadlock: user code never runs on main during prime (leading await) → require
  can never execute on the service thread's own call stack. Defensive check added anyway (§4.3.2).
- Worker wake vs. arm close: feeder takes `g_persist_arms_mtx` for the broadcast
  snapshot (existing PersistSendArms locking :4530-4541); arm cb only sets atomics +
  Reactivate (no rs mutation) → teardown (main, close_cb frees rs) cannot race a wake
  that dereferences freed rs: arm cb finds rs via handle->data — uv_close ensures no
  cb runs after close completes; PersistSendArms lock snapshot prevents send-on-closing
  (existing Phase 0 SIGSEGV fix preserved).
- Settle handoff: worker never touches emb; main never touches green isolates; the
  ack flag (`caller_resolved`) is the only shared state (atomic). Green-side frees
  happen on the worker AFTER main's resolve — no cross-thread Persistent Reset.
- gloop daemon: sole caller by construction (Batch 1 removes the other two).
  Teardown: AtExit stops daemon after Node loop exits (no uv_run after loop death).
- Scheduler predicate rule: park predicate reads ONLY atomics (finished, emb_settled,
  wake_pending) — never conduit locks (evaluated under react_mutex_).

## 6. Gates

- Batch 1: SHIPPED — full suite at 11/11 (acceptance incl. new gt_conduit_interference.js gate + one-shot gates); not merely behavior-identical: the pump wedge is fixed.
- Batch 2: SHIPPED — acceptance 12/12 (ph0-ph4c FIFO/bidi/backpressure, proxy,
  cyclic, rpc-skip, interference, NEW gt_conduit_worker_drive.js) + RPC gate w/
  hatch failures=0 + p0 RESOLVED + message-channel gates + SAB + SPAWN_CONDUIT_OK
  + FA_TRIVIAL_OK; spawnConduit/spawnDrive handles unchanged.
- Batch 3: SHIPPED — acceptance 13/13 (NEW gt_conduit_require.js, 10 checks: detached
  fs/os RPC, duplex stream, resume-time service, truly-concurrent conduit-resume-
  across-drive (drained or deferred, never mid-window; delivery exact), sync-body-
  require-while-set-live honest-error via __m2_probe) + gate run 5x failures=0 +
  RPC gate w/ hatch failures=0 + p0 RESOLVED + MSG_CHANNEL x2 + SAB + SPAWN_CONDUIT_OK
  + FA_TRIVIAL_OK + interference + worker-drive; no zombies.
- All runs: GT_SHARED_HEAP=1, repo binary, tee logs, zombie check after.

## 7. Risks / open questions

1. Service-thread election when one-shot pump AND persist sets are live simultaneously
   (interference scenario): mitigated by service mutex (§4.3.1). VALIDATED — and the
   validation exposed a REAL race, FIXED in Batch 3 (window handshake, §4 as-built 5):
   RunTasks/M2Probe flip the isolate-global per-worker handle-scope flag around
   one-shot drives while the Batch-2 persistent worker (never armed) runs green JS on
   the shared green isolate -> its handle creation routes to an unprepared per-worker
   implementer -> HandleScope::Extend FATAL ('Cannot create a handle without a
   HandleScope'; observed crash = conduit first-pass resume -> require RPC ->
   ConduitDeserializeMsg under flag ON, deterministic 4/4 pre-fix). The race was BORN
   IN BATCH 2 (persistent worker = second green-JS actor; pre-Batch-2 conduit resumed
   on main, which blocks during RunTasks -> no overlap) and became routinely reachable
   from Batch 3 (ANY conduit green JS during a drive window aborts the process). The
   gate's original tick() ordering "avoidance" was not a hard barrier. Truly-
   concurrent gate case (feed during a one-shot drive) now passes 5/5.
2. `PersistRelease`'s `g_worker_isolate_count = 0` (:4921) — per-drive isolate cache
   reset; with a global persistent worker across sets, isolate lifetime must follow
   the SETS, not any single drive. Review EnsureWorkerIsolates/Dispose interaction.
3. Unbounded persist-worker lifetime vs. process exit: daemon + worker threads must
   not keep the process alive (unref'd handles; AtExit ordering; worker parks on cv —
   AtExit must notify `stopping_` via scheduler Shutdown or explicit flag).
4. `GreenEmbPromiseReaction` install path for persist bodies (pending_emb drain is
   new for conduit) — verify the reaction's Reactivate binds to the persistent
   scheduler (owner capture at submit, same as reads).
5. spawnDrive (:189) surface parity — CONFIRMED by surface map: routes through
   __drive_persist per task (:206) and inherits the migration unchanged. LATENT BUG
   found: lib/green_threads.js:201 reads bare `res` but spawnDrive never extracts
   `opts.res` (only spawnConduit :163 does) → spawnDrive never binds res/'drain'.
   Fix in Batch 2 (one-line: `const res = opts && opts.res`).
6. Memory: worker mirror list of live sets + per-body wake atomics — small; sets
   already live in g_persist_sets.
7. REF'D ARMS are a load-bearing lifecycle dependency: both the per-endpoint arm
   (ep->arm, endpoint.cc:832-836) and the per-set arm (rs->arm, green_threads.cc:5035)
   are ref'd uv_async handles on uv_default_loop — a parked conduit body / open
   endpoint KEEPS THE PROCESS ALIVE until FnConduitClose/settle closes them. The
   unified model must preserve this (worker thread itself must NOT be ref'd — it's
   a plain std::thread parked on a cv; the arms remain the loop-alive anchors).
   The gloop daemon pump must be unref-equivalent (it owns no handles; uv_run on
   a loop with only unref'd work doesn't keep the process alive — but the daemon
   THREAD must not block exit: AtExit stop hook, §4.1).
8. FnConduitRecv fast path (endpoint.cc:1308-1356, dequeue at :1322) ALREADY runs
   cross-thread (msgs_mtx) — but its lock-free ep->aborted/closed reads (via
   ConduitTryDequeueInMsg :1275-1286) join the race set once bodies run on workers.
   §4.4 atomics fix covers all four readers + the fast path.

## 9. Conduit surface map (subagent-verified against HEAD — key facts)

Full detail retained in the map below is superseded by this section; references
verified. Endpoint struct: green_conduit_endpoint.cc:207-274 (fields: id :208,
closed :209, aborted/abort_msg :216-217, stream_active :218, budget :219 default
65536, mode :220 kBudgetDepth/kResWrite, downserver_paused :221, out_bytes/
overflow_bytes/delivered :222-224, arm/arm_ok :227-228, out_mtx+out_pipe+
out_overflow :230-232, in_mtx+in_pipe+in_eof :240-242, msgs_mtx+pending_msgs
:249-250, pending_in_msgs :256, drain_fn/msg_deliver_fn Persistents :260/:264).
Locks: out_mtx (outbound + closed/aborted WRITES), in_mtx (inbound), msgs_mtx
(both message deques). Rule: no conduit lock held across GreenPersistArmAll/
uv_async_send/V8 call; no conduit lock under react_mutex_.

ID table: g_tbl_mtx + g_tbl (unordered_map<int64, shared_ptr<Endpoint>>) :287-291
— g_tbl is SOLE OWNER; wrappers carry id+raw backref (BuildWrapper :350-384);
EndpointFrom :303-345 re-validates backref (UAF fix). LookupEndpoint :293-297
(any thread, takes g_tbl_mtx). FnCreateEndpoint :813-843 (main-loop only).
FnWrapEndpoint :845-865 (any isolate — green re-link path; installed as green
global __wrap_conduit_endpoint, InstallGreenConduitGlobals :1535-1554).

Teardown: FnConduitClose :683-715 (main only; closed+arm_ok=false under out_mtx
:704-705, uv_close(&ep->arm, FnConduitArmCloseCb) :706, GreenPersistArmAll() :713
OUTSIDE locks) → parked bodies observe closed/aborted on next pass and reject
(green_threads.cc:4735-4754, :4792-4804). FnConduitArmCloseCb :661-681 (main
only; erases from g_tbl = the ONLY free point; shared_ptr keep-alive across cb).

Inbound: FnConduitFeed :971-992 (main only; in_pipe push under in_mtx :986-989,
GreenPersistArmAll :990); FnConduitFeedEof :997-1015 (in_eof :1010-1011, arm
:1013); FnConduitAbort :1031-1058 (aborted+msg under out_mtx :1051-1055, arm
:1056 after release).

ALL GreenPersistArmAll call sites (complete): endpoint.cc:713 (Close), :990
(Feed), :1013 (FeedEof), :1056 (Abort), :1464 (PostToBody); green_threads.cc:6042
(__drive_rearm export lambda, registered :6040-6044).

Outbound: FnConduitWrite :557-624 (ANY isolate; park predicate :588-600 under
out_mtx — kResWrite also checks downserver_paused; overflow chunk :598-599;
uv_async_send(&ep->arm) :607-608; GreenStartOutboundWrite :617 when over budget
AND driving body). Relay: ep->arm → FnConduitArmCb :453-469 (main only) →
drain_fn(id) (:461-465) then DeliverPendingMessages (:468). drain_fn bound by
stream.bind (js:711) → drainRelay (js:671-685) → __conduit_drain →
FnConduitDrainInternal :508-549 (swaps out_pipe under out_mtx, refills overflow
to budget :525-537) → writePending (js:658-670) → res.write()===false →
__bp + set_paused(true). res 'drain' (js:691-702): clear __bp, set_paused(false),
drainRelay(), __drive_rearm() (:700 — the ONLY parked-write resolve signal);
drainRelay self-rearms when write()===true w/o drain event (js:677-684).
res 'aborted' (js:707-710) → stream.abort → __conduit_abort.

Messages: Phase A FnConduitPostMessage :1079-1179 (ANY isolate; serialize on
calling isolate in GreenAlwaysAllocateScope :1140; pending_msgs push under
msgs_mtx :1168-1172; uv_async_send(ep->arm) :1176-1177 — endpoint's own arm,
NOT GreenPersistArmAll). DeliverPendingMessages :411-451 (main only; swap under
msgs_mtx, deserialize on EMB isolate, msg_deliver_fn). Phase B FnConduitPostToBody
:1371-1466 (main only; serialize on emb :1428-1444; pending_in_msgs push
:1455-1459; GreenPersistArmAll :1464). FnConduitBindMsgs :1474-1503 (main only).

Park primitives (green_threads.cc): GreenStartInboundRead :6075-6092,
GreenStartInMsgRecv :6106-6123, GreenStartOutboundWrite :6142-6157 — all rely on
thread_local g_green_driving_body (:629), pinned by setup (SetupAndRunGreenAsyncBody
:2849) and DriveResumePass per-body pin (:4679-4680). Work vectors on GreenCallData
(:284-314) documented lock-free: appended by driving body only, drained by owning
pass only. OutboundWrite returns EMPTY promise (no throw) when no driving body
(passive fallback).

g_persist_arms mechanics: PersistSendArms :4530-4541 (lock across snapshot+send;
callable from pool thread AND main; Phase-0 SIGSEGV fix preserved). Registration:
PersistDrive :5076-5079 (under g_persist_arms_mtx, only when rs->parked non-empty
after first pass). Broadcast callers: GreenIoExecute :2665-2674 (pool thread,
gated g_persistent_drive_count>0) + GreenPersistArmAll (main). Deregistration:
PersistRelease :4909-4922 (main only). g_persist_sets :5080 — NO lock (main-loop
only; comment :4521-4523). Immediate-settle path: PersistDrive :5062-5074
(PersistRelease + uv_close, close_cb deletes rs; rs.release() :5074).

JS surface: spawnConduit :158-184 (conduit({mode}) :164 → epId :165 → bind(res)
:166 BEFORE first await → setBudget :167 → task [[greenConduitBody(fn), ...args,
epId]] :168 (epId last plain Number, CoW-safe) → makeMessagePort :172 →
__drive_persist :175 → returns {promise, channel, port} :179-183). spawnDrive
:189-218 (per-task loop, __drive_persist per task :206 — NOT batched; :201 bare
`res` bug, see Risk 5). greenConduitBody :99-111 (GREEN_AUTO_PARK marker :109 so
greenBody doesn't double-wrap; epId from last arg :104; conn via bare-global
globalThis.__wrap_conduit_endpoint :106; conn injected as LAST arg :107).
conduit() :580-784 (Duplex writable = inbound feed; bind :688-714; kResWrite
mirror :594-596). makeChannel :230-296 / makeMessagePort :480-490 (postMessage →
__conduit_post_to_body :484-487). conduitDrive :791+.

No C++ consumers outside the two green files: node_http_parser.cc/node_http2.cc/
node_http_common.cc have ZERO conduit references; green_threads_gc.cc:414 comment
only. Real HTTP reaches conduit exclusively via JS (stream.bind 'drain'/'aborted'
handlers, channel.feed/feedEof/abort).

Main-thread assumption list (23 items; load-bearing for migration): lock-free
ep->aborted/closed reads — ConduitTryDequeueInbound :887-908 (incl. :899-901
closed), ConduitEndpointAborted :926-935 (header :68-69), ConduitTryDequeueInMsg
:1265-1286 (:1275/:1282 reads); main-only entry points — FnConduitFeed :970-971,
FnConduitFeedEof :994-996, FnConduitAbort :1026-1030, FnConduitPostToBody
:1358-1359, FnConduitBind :471-474, FnConduitBindMsgs :1471-1472,
FnConduitDrainInternal :505-507, FnConduitSetPaused :740-745, FnConduitDrain
:626-627, FnConduitArmCb :457, DeliverPendingMessages :404-405,
FnConduitArmCloseCb :41-45/:659-660, FnCreateEndpoint :820-821 (mode assignment
race-free by main-only construction); out_pipe drain main-only :57-63/:386-397
(socket/res single-owner); GreenPersistArmAll main-only (green_threads.cc:6159-6162,
header :131-135); __drive_rearm main-only (:6034-6039); g_persist_sets main-only
(:4521-4523); DriveResumePass + GreenPersistArmCallback architecture (:4655-4889,
:4924-4937). §4.4 atomics fix addresses the flag reads; the main-only ENTRY
POINTS stay main-only (feed/relay/bind never move — only the drive/pass side moves
to the worker).

## 8. Out of scope (later phases)

- True cross-body/cross-set parallelism (multiple persist workers) — v1 is one worker,
  serial across sets (same semantics as today's serial main-thread drive).
- Legacy bridge deletion (sync-pool path).
- Default routing flip for one-shot (needs RPC promise bridging; drive-level
  GreenEmbReact exists but RPC method promises still error in v1).
- interference root-cause deep-dive: RESOLVED + FIXED in Batch 1. Root cause was NOT gloop ownership but the pump's blocking `uv_run(emloop, UV_RUN_DEFAULT)` + a live conduit endpoint's ref'd uv_async arm keeping emloop active forever → wedge; fixed via NOWAIT + timed park (see §1.2). Permanent gate in acceptance.