# X7.3a FINDING — persistent-spawn deadlock (proven 2026-12-09)

## Symptom
/tmp/gt_x73_leak_probe.js (MODE=pause, K=8 concurrent persistent spawns in a tight
synchronous loop, GT_SHARED_HEAP=1) hangs forever (6+ min, 0% CPU). JS watchdog can
never fire: the main event loop itself is blocked in native code.

## Evidence chain (all attributable)
1. `sample` of the hung process (/tmp/probe_sample.txt):
   - MAIN thread: JS -> node::PersistDrive + 944 -> std::mutex::lock ->
     __psynch_mutexwait (blocked acquiring a std::mutex).
   - PERSIST WORKER thread (Thread_5093610): PersistentDriveWorkerMain ->
     PersistentDriveSetPass -> MicrotaskQueue::PerformCheckpoint -> RunMicrotasks ->
     PromiseFulfillReactionJob -> [body await-continuation] -> GreenBridgeRequire ->
     EmbRpcRoundTrip + 1064 -> condition_variable::__do_timed_wait -> __psynch_cvwait.
     (The continuation was in a require RPC; the probe's s.pause() at chunk 3 is the
     same EmbRpcRoundTrip shape.)
2. Disassembly (llvm-objdump, binary symbol __ZN4node12_GLOBAL__N_112PersistDrive...
   at 0x10244c8ac): at +0x3b0 (=+944, the sample's return address) the sequence is
   `adrp/add x0 = <mutex>` ; `bl <lock thunk>` ; then TLS access of
   g_tls_green_mutator_held (symbol at 0x105d879d8) -- the exact ScopeMut ctor shape
   (src/green_threads.cc:6213-6227: lock(); if gt_tracked g_tls_green_mutator_held = true).
   => the mutex main blocks on is g_green_mutator_lock (:6196).
3. Source mechanism:
   - PersistDrive (:9026) takes `ScopeMut mutator(&g_green_mutator_lock)` -- comment:
     "the coarse mutator lock so it cannot interleave with the worker driving an [isolate]".
     The lock is REAL in the shared-isolate path (GT_SHARED_HEAP=1); per-worker-isolate
     mode locks nothing (ScopeMut comment :6206-6212).
   - The drive worker takes the same lock per body iteration (ScopeMut) and runs the
     body continuation inside PersistentDriveSetPass's PerformCheckpoint WHILE HOLDING IT.
   - A blocking RPC from the continuation (EmbRpcRoundTrip) waits on req->cv (50 ms timed
     re-check) for MAIN to service g_emb_rpc_queue -- in persistent mode the servicer is
     GreenEmbRpcDetachedCb (:3360) on the MAIN loop. Main is blocked on the lock the
     worker holds => the queue is never serviced => deadlock. (The 50 ms re-check cannot
     help: the service never happens.)

## Deadlock cycle
worker holds g_green_mutator_lock (body iteration)
  -> waits EmbRpcRoundTrip cv for main to service RPC
main (spawn #N+1, PersistDrive) waits g_green_mutator_lock
  -> cannot return to uv_run to service the RPC queue
=> neither progresses. Process-lifetime hang.

## Trigger conditions (all required)
- shared-isolate mode (GT_SHARED_HEAP=1; mutator lock real).
- A second g.spawn (PersistDrive re-entry) landing while a live body's continuation is
  blocked in an RPC (require / instance call like s.pause() / any bridged method).
- Single-spawn shapes never re-enter PersistDrive during an RPC window -> unaffected
  (diag V1/V2/V3, gate 26, HTTP-per-request example all pass).
- Real-world exposure: overlapping HTTP requests (concurrent persistent spawns) -- rare
  timing window (RPC in flight is microseconds) but nonzero => intermittent production hang.

## Why the existing suite never caught it
- All gates spawn ONE body per process (or one conduitDrive call = ONE PersistDrive).
- proxy:4-embodies-parallel-backpressure: 4 bodies via a single drive call (one lock
  acquisition), not 4 sequential g.spawn calls.
- The leak probe's tight synchronous 8x g.spawn loop maximizes the window.

## Candidate fixes -- AUDITED 2026-12-09 (PersistDrive-setup safety audit DONE)
A. Worker releases g_green_mutator_lock around the EmbRpcRoundTrip cv wait (check
   g_tls_green_mutator_held; unlock before wait, relock after; keep TLS flag in sync).
   **REJECT -- UNSAFE (audit evidence):** PersistDrive's locked region (:9244-9274)
   runs FULL JS ON THE GREEN ISOLATE under the lock (GreenEnterAlwaysAllocation arming
   + SetupAndRunGreenAsyncBody prime: RelocateFunction -> LiftCapturedValues ->
   Runtime_DefineClass + the body's first sync segment). The worker holds
   Isolate::Scope + HandleScope + Context::Scope + armed execution state for the ENTIRE
   per-body iteration (ScopeMut :8256 wraps the checkpoint resume; invariant comment
   :8254 "at most one mutator ever touches the green heap"). Releasing the mutex while
   the worker is parked mid-isolate would let main enter the SAME green isolate and run
   prime JS = concurrent isolate entry = guaranteed heap corruption whenever the window
   hits -- it turns a rare hang into a corruption crash.
B. PersistDrive avoids/defers the mutator lock when no worker is mid-iteration -- racy
   (TOCTOU), likely wrong.
C. Architectural: continuations PARK THE FIBER on RPCs instead of blocking the OS worker
   thread (worker moves to the next body/set; RPC results delivered via the existing
   inbox + fiber-wake spine; main/pump services). Correct, preserves the one-mutator
   invariant, and likely subsumes X7.5's blocking-wait abort class -- but a
   scheduler-level change (the trampoline becomes a park point; result ordering vs
   handler delivery). BIG; the architectural follow-up.
D''. PersistDrive: `while (!try_lock) { service_pending_RPCs(); }` -- main services
   (emb-isolate JS only; safe concurrent with parked green workers per the detached-cb
   precedent) until the worker's iteration ends and the lock frees. Localized, violates
   no invariant, and DOES close the window (main never blocks; each service advances
   the worker one RPC); but it busy-spins while the worker runs long pure-JS segments
   and re-enters emb JS inside the spawn native call.
   **SHIPPED 2026-12-09 as the immediate fix (chosen over E: smallest coherent change
   that breaks the same cycle and preserves both invariants; E's async-failure semantics
   and SetupAndRunGreenAsyncBody split are not needed to close the deadlock).** The two
   spin concerns are bounded and precedented: (1) BACKOFF -- a 250us sleep between
   service attempts caps the poll (~4k/s, negligible CPU); the uncontended path takes
   the first try_lock (zero overhead -- all 27 pre-fix gates + examples run that path);
   a worker running green JS holds the lock for one cooperative segment at most, so
   polling costs the same wall time the blocking wait cost today. (2) RE-ENTRANT EMB JS
   -- EmbRpcServiceQueue IS the exact detached-cb service path (same thread, same
   isolate, same function; the uv-async cb only adds Isolate::Scope + destroy/tick
   drains, which RPC completion does not need -- they ride the existing detached cb once
   spawn returns). IMPLEMENTATION: PersistDrive's ScopeMut ->
   std::unique_lock(try_to_lock) + service loop + manual g_tls_green_mutator_held sync
   (mirrors ScopeMut :6505-6520; the foreground-drain gate reads it; TLS cleared before
   the unique_lock dtor unlocks). VERIFIED: gate gt_concurrent_spawn_rpc.js PASSES IN
   BOTH MODES (pre-fix: rc=124 hang) -- GT_CONC_SPAWN_RPC_OK failures=0, 30/30 rounds,
   240 spawns, 3.4s/run.
E. Event-loop-deferred spawn: pre-create the caller-facing Promise resolvers on the
   CALLER (emb) isolate -- no lock needed -- and return rows synchronously; DEFER the
   locked green setup (SetupAndRunGreenAsyncBody + set registration + handle arming) to
   a uv_async retry loop that try_locks. Main's loop stays responsive between retries,
   so the detached cb services worker RPCs -> no deadlock, no spin, no invariant
   violation; cleanest semantics. Moderate surgery: split SetupAndRunGreenAsyncBody
   (resolver/caller-side creation vs green-isolate prime) + PersistDrive prologue.
Decision (2026-12-09): **D'' SHIPPED as the immediate fix** (above). **E remains the
cleaner-semantics upgrade** (fully async spawn; no main-loop stall under contention);
**C stays the architectural follow-up** (C also subsumes X7.5's abort class if it is
the same blocking-wait family).

## Status / queue
- Recorded as campaign item X7.3a (CEO.md). Blocks the leak probe's original concurrent
  shape; X7.3 leak test can proceed with a SEQUENTIAL spawn shape (spawn -> await settle
  + drain -> next) which never re-enters PersistDrive during an RPC window.
- Probe zombie killed (kill -9 61605/61606); evidence preserved in /tmp/probe_sample.txt.
- **FIX SHIPPED 2026-12-09 (D''):** PersistDrive try-locks + services pending RPCs while
  busy (src/green_threads.cc locked-region block); gate 28 wired into
  conduit_acceptance.sh. The concurrent spawn shape is UNBLOCKED.
## Addendum — SCOPE CORRECTION: the persistent-path lock is UNCONDITIONAL (2026-12-09)

The fix-E regression gate (tests/green-threads-conduit/gt_concurrent_spawn_rpc.js,
30 rounds x K=8 tight synchronous g.spawn) hung PRE-FIX IN BOTH MODES: default AND
GT_SHARED_HEAP=1 (rc=124 via external `timeout`; logs /tmp/gt_concspawn_prefix_shared.log,
_shared2.log, _serial.log — all EMPTY: no round completes; NO_ZOMBIE after each kill).

Source proof: the persistent path's worker-side ScopeMut (:8450) and PersistDrive
(:9438) both take `&g_green_mutator_lock` UNCONDITIONALLY. The
`per_worker_isolates ? nullptr : ...` opt-out (:6681; GT_ASYNC_WORKER_ISOLATES
default ON per :491) gates only the ONE-SHOT path. GT_SHARED_HEAP is IRRELEVANT
to this deadlock.

Consequences:
- The deadlock reproduces in EVERY GC mode for the persistent/conduit topology —
  broader than this finding originally stated (:27 and :45 above described the lock
  as shared-isolate-only; that gating applies to the one-shot/M2Probe paths, NOT
  the persistent path).
- Product risk is HIGHER than recorded: ANY overlapping concurrent g.spawn (e.g.
  overlapping HTTP requests through the conduit example) deadlocks the process
  process-lifetime, regardless of GT_SHARED_HEAP.
- Fix E is unaffected: it try-locks from a uv_async retry ON the main loop — the
  persistent-path lock stays, but main is never blocked on it inside a native
  call, so the RPC servicer always runs between attempts.
- The gate is a valid pre-fix failure in BOTH modes (rc=124); post-fix both must
  pass (token GT_CONC_SPAWN_RPC_OK).
