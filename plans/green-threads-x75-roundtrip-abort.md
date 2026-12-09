# X7.5 FINDING — intermittent std::terminate in EmbRpcRoundTrip timed wait (2026-12-09)

## Symptom
Acceptance suite run /tmp/gt_acceptance_27b.log: SUITE_RC=1, single failure:
`[FAIL] proxy:4-embodies-parallel-backpressure: rc=134 evidence='<none>'`
(rc=134 = SIGABRT). The gate passed in the prior suite run (27/27 ALL_GREEN,
/tmp/gt_acceptance_27.log) and in 14 standalone/stress runs afterwards
(4 initial + 10 stress loop, /tmp/gt_proxy_repro*.log, /tmp/gt_proxy_stress_*.log);
the full suite re-run was ALL_GREEN 27/27 (/tmp/gt_acceptance_27c.log).
Intermittent: 1 observed in 2 suite runs, 0 in 14 standalone runs. The tick's
diff (gate-27 harness + docs) cannot affect this gate (separate processes;
binary unchanged).

## Evidence — macOS crash report
~/Library/Logs/DiagnosticReports/node-2026-12-09-004516.ips (pid 63891,
EXC_CRASH / SIGABRT, termination code 6, byProc node):

Faulting thread stack (bottom-up):
```
_pthread_start
DriveGreenAsyncBodiesParallel(...)::$_0::operator()   <- ONE-SHOT parallel drive worker
v8::MicrotaskQueue::PerformCheckpoint -> RunMicrotasks -> TryRunMicrotasks
Builtins_JSRunMicrotasksEntry -> Builtins_RunMicrotasks
Builtins_PromiseFulfillReactionJob -> Builtins_AsyncFunctionAwaitResolveClosure
Builtins_CallApiCallbackGeneric
v8::InvokeFunctionCallback
node::GreenEmbRpcInstanceCallTrampoline               <- in-body proxy method call
node::EmbRpcRoundTrip(GreenEmbRpcRequest*)            <- blocking RPC wait
std::__1::condition_variable::__do_timed_wait(unique_lock<mutex>&, ...)
std::terminate -> demangling_terminate_handler -> __abort_message -> abort
```

Reading: `std::terminate` raised from INSIDE `__do_timed_wait` = an exception
escaped the cv wait (libc++abi abort path; the exact type was lost — suite
run_one merges stderr into $out but only greps the token on FAIL, discarding
the libc++abi "terminating due to uncaught exception of type X" message).

## Source analysis (src/green_threads.cc)
- The wait (:3530-3544): `unique_lock lk(req->mtx)` + lost-wakeup-hardened
  `while (!req->done) { if (req->cv.wait_for(lk, 50ms, [req]{ return req->done; })) break; }`.
  The predicate reads one bool — cannot throw. So the escaping exception is
  `std::system_error` from pthread_cond_timedwait failing (Darwin EPERM/EINVAL:
  cond/mutex not initialized or mutex not owned by caller) => the (req->mtx,
  req->cv) pair was destroyed/corrupted WHILE the worker waited.
- Servicer side (EmbRpcServiceQueue :3311-3338): pops under g_emb_rpc_queue_mtx,
  services, then `lock(req->mtx); req->done = true;` + notify_all. NEVER frees
  req.
- ALL 10 `delete req` sites (:3858, :3870, :3882, :3912, :4183, :4195, :4216,
  :4260, :4389, :4398) are CALLER-side, after EmbRpcRoundTrip returns
  (serialize-fail, round-trip-fail, promise-pending hand-off, result path).
  => "servicer frees req under the waiter" is RULED OUT by source.

## Open hypotheses (unresolved)
1. Memory corruption of the req struct (or its mtx/cv) by an adjacent
   writer — intermittent, load-dependent; the one-shot parallel drive runs
   4 bodies + serialize/deserialize paths concurrently.
2. A path that deletes/reuses req WITHOUT the waiter having exited the loop —
   all current delete sites are caller-side post-wait, but the promise-pending
   branch (:3882/:4216) deletes req then resolves a green promise; verify no
   re-entry or second RoundTrip on the same req anywhere.
3. pthread_cond misuse across the fiber boundary: the worker thread runs body
   continuations on fibers; if a fiber suspends between lk lock and wait (or
   the mutex state crosses a context switch), Darwin pthread_cond_timedwait
   can report EPERM. The one-shot parallel drive + AlwaysAllocate + fiber
   scheduling combination is the least-exercised path here.
4. Clock/deadline pathology in wait_for under system clock adjustment (least
   likely; would not produce EPERM-class corruption signature).

## Next steps (own campaign item — not started)
- **Evidence preservation LANDED (2026-12-09):** `conduit_acceptance.sh` run_one now
  saves the FULL harness output (stdout+stderr) to `/tmp/gt_suite_fail_<name>.log`
  on FAIL/TIMEOUT — the 27b run's discarded stderr is exactly what lost the
  libc++abi "uncaught exception of type X" message. Verified: FAIL branch saves
  the file + report line carries the path.
- **Repro status (2026-12-09):** 1 abort in 46 runs total (2 suite runs + 44
  standalone: 4 initial + 10 stress + 30 stress with stderr capture,
  /tmp/gt_x75_stress_1..30.log all rc=0). Intermittent, load/timing-dependent;
  brute-force repro is NOT the lever — the lldb + audit path below is.
- lldb: breakpoint on __cxa_throw + on the abort; rerun the gate under load
  until it fires; inspect req's mtx/cv state at throw.
- Audit req lifetime under DriveGreenAsyncBodiesParallel specifically (the
  crash stack's drive context), including the pump-thread servicer interplay
  (both service contexts can live for one process — :3302-3310).
- Same family as X7.3a (blocking RPC from a worker-thread continuation) but a
  different failure mode (terminate vs lock-against-service hang). Fixes/design
  for X7.3a (fiber-park on RPCs, candidate C) would likely subsume this too.

## Status
- Queued as CEO.md item 13 (X7.5). Suite re-run ALL_GREEN 27/27 confirms no
  regression from the tick's diff; the abort is a latent intermittent product
  bug, observed once.
- Crash report preserved: ~/Library/Logs/DiagnosticReports/node-2026-12-09-004516.ips
- Evidence notes: /tmp/flake_notes.md (superseded by this doc), suite logs
  /tmp/gt_acceptance_27b.log (FAIL) + /tmp/gt_acceptance_27c.log (ALL_GREEN).
