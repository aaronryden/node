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

## CAPTURED EVIDENCE (2026-12-09, suite run 27d — the evidence-preservation fix fired in production)
`/tmp/gt_suite_fail_proxy_4-embodies-parallel-backpressure.log` (full output saved by
the new run_one FAIL path):
```
libc++abi: terminating due to uncaught exception of type std::__1::system_error:
condition_variable timed_wait failed: Invalid argument
```
=> pthread_cond_timedwait returned **EINVAL** inside EmbRpcRoundTrip's 50ms timed
re-check (src/green_threads.cc:3540-3544). Abort context: right after CLIENT_CONNECT
(early in the run), on the one-shot parallel-drive worker's body continuation —
matches the 27b crash-report stack exactly. req is a FRESH `new GreenEmbRpcRequest`
per call (:772-792; no pooling/freelist — audited), so its cond/mutex are properly
initialized at construction; EINVAL mid-wait means the req memory was corrupted or
the pair destroyed WHILE the worker waited. Queue audit: exactly ONE pop site
(servicer :3320), one push (:3512), no teardown drain; all 10 delete-req sites are
caller-side post-RoundTrip. No source-visible freer found => suspected UAF/overflow
from an adjacent writer, masked standalone and unmasked under suite conditions.

## Repro status + honest stop (2 strategies spent)
- Suite runs: 27 pass, 27b ABORT, 27c pass, 27d ABORT => **2/4 (50%)**.
- Standalone: **0/76** — 4 initial + 10 stress + 30 stress-stderr + 12 EXACT run_one
  invocation (cwd=suite dir, timeout wrapper, pipe capture — /tmp/gt_x75_stress_*.log)
  + 20 load-assisted (6 CPU spinners). Invocation shape and raw load RULED OUT as
  the differentiator; same binary, same sequence, same invocation → suite-only.
- Leading explanation: allocator/memory-pressure state after ~11 consecutive heavy
  gates unmasks a latent adjacent-writer corruption (benign-UB standalone, visible
  under suite). Per campaign discipline (two failed strategies → stop), reproduction
  attempts STOP here; evidence recorded.

## Remaining levers (for a future tick, in cost order)
1. **The suite IS the reliable repro (50%)** and now preserves full output. Re-run
   the suite with `MallocScribble=1 MallocPreScribble=1` exported — freed-memory
   scribbling turns a latent UAF into an immediate visible failure (or raises the
   abort rate); a changed signature pinpoints the corruption site class.
2. lldb under the suite repro: breakpoint `__cxa_throw` (+ `EmbRpcRoundTrip`);
   inspect req's mtx/cv bytes + who wrote them (watchpoint on the req address once
   known from a repro).
3. ASAN build (decisive but expensive: full sanitizer rebuild + suite run).
4. X7.3a fix C (fiber-park on RPCs) would remove the blocking-wait shape entirely
   and likely subsume this class — architectural, own item.

## Status
- Queued as CEO.md item 13 (X7.5). Suite re-run ALL_GREEN 27/27 confirms no
  regression from the tick's diff; the abort is a latent intermittent product
  bug, observed once.
- Crash report preserved: ~/Library/Logs/DiagnosticReports/node-2026-12-09-004516.ips
- Evidence notes: /tmp/flake_notes.md (superseded by this doc), suite logs
  /tmp/gt_acceptance_27b.log (FAIL) + /tmp/gt_acceptance_27c.log (ALL_GREEN).
