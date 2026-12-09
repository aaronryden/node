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

## Candidate fixes (need design + build + harness; NOT started)
A. Worker releases g_green_mutator_lock around the EmbRpcRoundTrip cv wait (check
   g_tls_green_mutator_held; unlock before wait, relock after; keep TLS flag in sync).
   While parked the worker touches no isolate state, so main's spawn setup interleaving
   should be safe -- MUST verify PersistDrive's under-lock setup (EnsureGreenContext /
   EnsureWorkerIsolates / handle arming) is safe against a parked worker. Affects ALL
   RPC-issuing workers (one-shot included) -> audit one-shot pump interplay.
B. PersistDrive avoids/defers the mutator lock when no worker is mid-iteration -- racy
   (TOCTOU), likely wrong.
C. Architectural: continuations PARK THE FIBER on RPCs instead of blocking the OS worker
   thread (worker moves to the next body/set; main services; fiber wakes). Correct but a
   scheduler-level change (pass must yield mid-iteration) -- big.
D. Main-side: service pending RPCs before blocking on the mutator lock in PersistDrive
   (drain g_emb_rpc_queue inline) -- changes service ownership, risky.
Recommendation: A (smallest, localizes the fix to the wait site) pending the safety audit.

## Status / queue
- Recorded as campaign item X7.3a (CEO.md). Blocks the leak probe's original concurrent
  shape; X7.3 leak test can proceed with a SEQUENTIAL spawn shape (spawn -> await settle
  + drain -> next) which never re-enters PersistDrive during an RPC window.
- Probe zombie killed (kill -9 61605/61606); evidence preserved in /tmp/probe_sample.txt.