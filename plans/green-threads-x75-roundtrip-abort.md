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
- Queued as CEO.md item 13 (X7.5). Repro stats (2026-12-09): suite aborts 3/5
  runs (27b, 27d, scribble-27f) vs standalone 0/76 (10x plain + 30x
  stderr-captured + 12x exact run_one invocation + 20x load-assisted with 6
  spinners + 4x initial repro). Two repro strategies spent; honest stop per
  discipline -- remaining levers below.
- **EXCEPTION TYPE CAPTURED (27d; run_one now preserves full harness output):**
  /tmp/gt_suite_fail_proxy_4-embodies-parallel-backpressure.log (8 lines):
  HANDLER_START idx-bodies=4 -> CLIENT_CONNECT -> `libc++abi: terminating due to
  uncaught exception of type std::__1::system_error: condition_variable timed_wait
  failed: Invalid argument`. pthread_cond_timedwait returned EINVAL: the cond/mutex
  pair was invalid or corrupted while the worker waited (libc++ computes the abstime
  as now+50ms, so a malformed deadline is unlikely).
- **SCRIBBLE TEST (lever 1, DONE):** MallocScribble=1 MallocPreScribble=1 suite
  runs: 27e ALL_GREEN (/tmp/gt_acceptance_27e_scribble.log); 27f SUITE_FAILED with
  the IDENTICAL EINVAL signature (/tmp/gt_acceptance_27f_scribble.log + preserved
  fail log). CORRECTION (2026-12-09, after the canary first fire): the original
  inference ("a scribbled 0x55 cond/mutex would change the failure mode -> UAF
  weakened") was WRONG -- pthread_cond_timedwait returns EINVAL for ANY invalid
  cond state, whether the bytes are freed-and-scribbled (0x55...) or
  freed-but-byte-preserved (a destroy()d cond). The signature cannot separate
  UAF from in-place corruption; both remain live.
- **CANARY FIRST FIRE (2026-12-09, canary-suite loop run 2):** the abort hit a
  DIFFERENT gate -- `hardening:r9-r10-unsub-close-hook` rc=134 (timing-random
  across gates, consistent with a stray writer, not a gate-specific bug) -- and
  the chained terminate handler delivered the named diagnostic
  (/tmp/gt_suite_fail_hardening_r9-r10-unsub-close-hook.log):
  `site=terminate-in-wait bad_mask=0 kind=2(kInstanceCall) instance_id=6
  done=0 ok=1 promise_pending=1 bridge_id=6 is_persist=0 set=0x0` + method
  string "delay" (hexdump +56). KEY READ: **bad_mask=0 -- all four magic words
  INTACT** = NOT a struct-boundary overflow. But intact canaries do NOT rule
  out UAF: `delete req` runs ~GreenEmbRpcRequest (destroys mtx/cv) then frees
  the block, and free PRESERVES bytes (no scribble in this run) -> canaries
  intact + cond DESTROYED = exactly the invalid state that yields EINVAL.
  Leading hypothesis: **req deleted (or its cond destroyed) while the worker
  waits**. Field snapshot (ok=1, done=0, promise_pending=1) is consistent with
  mid-service state or reuse garbage -- done=true is set ONLY at the servicer
  (:3442, after the service fn returns); ok is set inside the service fns.
  Gate context: the hardening harness runs 5 R9 pairs CONCURRENTLY on one
  drive and documents "a second one-shot drive in this process wedges on the
  settled-slot promise bridge (pre-existing at HEAD)" -- the in-flight req is
  the promise-bridge shape.
- Remaining levers (cost-ordered):
  1. CANARY-INSTRUMENTED BUILD -- **SHIPPED (5db7a373a05)**, awaits a suite FAIL to
     deliver the diagnostic: four magic words in GreenEmbRpcRequest (struct head/tail
     + a bracket around the (mtx, cv) completion pair), stamped at the EmbRpcRoundTrip
     chokepoint; plain-read checks at pre-lock / post-lock / post-wake (worker) +
     servicer pop + servicer complete. KEY BUILD FACT: this TU compiles -fno-exceptions
     -- a local catch around cv.wait_for is ILLEGAL, and the original abort mechanism
     is thereby fully explained (the libc++ throw reaches std::terminate through a
     non-unwinding frame). Diagnosis rides a CHAINED std::set_terminate handler (armed
     once at first RPC; previous handler preserved): terminate while the thread is
     inside the wait (thread-local wait context) names the site + canary bad-mask
     (which of the four words failed = corruption shape) + scalar fields + 256-byte
     hexdump, then aborts -- the message lands in the preserved suite fail log (run_one
     merges stderr). Verified transparent (proxy x2 / gates 26+27 RC=0, zero
      GT-REQ-CANARY lines; incremental build 0 errors). **FIRED on the first
      suite loop (run 2, hardening gate) -- analysis in Status above:
      bad_mask=0, UAF leading.**
   2. SCRIBBLE + CANARY suite run (cheapest discriminator now): under
      MallocScribble=1, a free BEFORE service-pop/complete makes the canary
      checks fire with a 0x55 bad-mask (names the site, confirms UAF); a
      still-raw EINVAL means the free lands DURING the wait (the syscall sees
      the destroyed cond first) -> go to lever 3.
   3. DELETER-COOPERATION INSTRUMENTATION: a live-req registry (insert at
      RoundTrip entry / queue push, remove at RoundTrip exit); every delete
      site asserts the req is NOT in-flight -- an in-flight delete names
      itself honestly instead of being a silent UAF.
   4. PRECEDING-GATE BISECT (cheap): loop "phase4c then proxy gate" (suite
      neighbors) -- if the abort rate jumps, tmpdir/port interference from a
      prior gate is a factor.
   5. ASAN build (decisive but expensive: full V8+node rebuild with
      -fsanitize=address; heap-buffer-overflow AND use-after-free caught AT
      THE SITE).
   6. X7.3a fix C (fiber-park on RPCs) would likely subsume the whole
      blocking-wait family if the corruption ties to the fiber/park interplay.
- **SHAPE IDENTIFIED (2026-12-09, read-only follow-up):** the canary diag's req is
  the hardening gate's `ee.delay(ms)` bridged-promise instance call (gate :106 --
  `delay` returns an emb Promise via setTimeout; `await live.delay(10)` from a green
  body = kInstanceCall -> servicer sees the promise result -> promise_pending=1 +
  bridge_id -> done -> caller deletes the req at the :4010 path and registers a green
  resolver in the bridge table). The gate DELIBERATELY stresses this lifecycle: 5 R9
  pairs CONCURRENTLY on one drive + a second one-shot drive with the documented
  settled-slot promise-bridge wedge (gate header; /tmp/b5d_notes.md).
- **RULED OUT: concurrent servicers.** g_emb_rpc_service_mtx (:984) serializes the
  WHOLE drain ("serialize the whole drain ... so they can never enter" :3407) --
  main detached-cb and pump-thread service cannot interleave; lock order is
  service_mtx -> queue_mtx (pop only) -> req->mtx (:1524). Concurrent emb-isolate
  entry is not the corruption source.
- **Snapshot reading:** ok=1 + done=0 places the wait INSIDE the servicer's
  completion window (service fn returned -> service-complete canary PASSED ->
  lock(req->mtx) -> done=true at :3442 is the ONLY done writer) -- or reuse
  garbage if the block was recycled. Static analysis found NO path among the 10
  caller-side delete sites that deletes an in-flight req -> the deleter-
  cooperation live-req registry (lever 3) is the decisive instrumentation; the
  scribble+canary suite run (lever 2) is in flight (/tmp/gt_scribble_canary_1..4.log).

**LEVER 2 RESULT (scribble+canary): 4/4 ALL_GREEN** (/tmp/gt_scribble_canary_1..4.log) -- no abort,
signature never converted. Sharp read: under scribble a UAF'd req's `done` field reads
0x55... = TRUE -> the wait loop would exit early with garbage fields; that never happened
-> the free-during-wait simply never occurred in those runs (timing shift; 4 passes at
~50% base is not decisive).

**LEVER 3 SHIPPED (acaabda311c): deleter-cooperation live-req registry.** A req is inserted
from EmbRpcRoundTrip entry (after canary stamps) until its single exit (erase before
`return req->ok`); all 10 caller-side `delete req;` sites became EMB_RPC_FREE_REQ(req)
(__LINE__ tag): if the req is STILL registered at delete time, that is the in-flight
delete -- the log names it (site line + kind/ok/done/promise_pending/bridge_id/instance_id
+ all four canaries) and deletes anyway (behavior preserved). Build clean; transparency
verified (proxy + hardening gates RC=0, zero GT-REQ-CANARY lines).

**REGISTRY LOOP RESULT: 6/6 ALL_GREEN** (/tmp/gt_registry_suite_1..6.log) at base rate --
six clean runs at the historical ~50% base is a 1.6% coincidence, so the instrumented
build has either suppressed the race (timing/layout shift) or the repro is dormant.
NOT claiming fixed: the registry is ARMED -- any future abort is named at the deleter.
A 10-run soak continues in background (/tmp/gt_registry_soak_7..16.log). Remaining levers
if it fires: bisect (preceding-gate), ASAN (decisive/expensive), X7.3a fix C subsumption.
- Crash report preserved: ~/Library/Logs/DiagnosticReports/node-2026-12-09-004516.ips
- Evidence notes: /tmp/flake_notes.md (superseded by this doc), suite logs
  27b (FAIL) / 27c (ALL_GREEN) / 27d (FAIL + captured EINVAL) / 27e (scribble
  ALL_GREEN) / 27f (scribble FAIL + captured EINVAL) / canary loop run 1
  (ALL_GREEN) + run 2 (FAIL: hardening rc=134 WITH canary diagnostic + lifecycle T3
  race FAIL -- the T3 post-close probe races the bridge's auto-'close' notify; the
  gate now codifies BOTH faithful outcomes: permissive value OR honest "is closed"
  throw; write stays deterministic green-realm TypeError).

## Addendum — instrumented soak run 16 ABORT, diagnostic decoded (2026-12-09)

Base-rate suite loop (registry-armed build): **15/16 clean, run 16 SUITE_FAILED** —
`proxy:4-embodies-parallel-backpressure` rc=134 again. The chained terminate handler
FIRED with the full diagnostic (preserved log /tmp/gt_suite_fail_proxy_4-embodies-parallel-backpressure.log):

```
GT-REQ-CANARY-FAIL site=terminate-in-wait req=0x799248c700 bad_mask=0 kind=2
  is_construct=0 method_id=0 instance_id=1 done=0 ok=1 promise_pending=0 bridge_id=0
  gt=0x79931ac500 sched=0x10b0fc900 is_persist=0 set=0x0
```

Decoded readings:
- **No `site=inflight-delete` line** → no delete site caught red-handed; the deleter-cooperation
  registry saw no in-flight delete. The UAF-by-the-10-sites hypothesis is NOT confirmed.
- **bad_mask=0** → all four canaries intact (head +0, canary_mtx +128, canary_cv +248 per the
  struct layout at :773-803; sizeof(req) > 256 so the dump is truncated — +248 is canary_cv, not tail).
  Not a boundary overflow.
- `method_name = "write"` (dump +055), kind=2 (kInstanceCall), one-shot topology (is_persist=0,
  set=0x0) → the aborted RPC was a body's proxy `write()` instance call.
- `ok=1 done=0` = torn read inside the servicer's completion window (servicer sets ok then
  done=true under req->mtx at :3440-3444; diagnostic reads scalars without the lock).
- **Foreign pattern in the (mtx, cv) region**: +136..+199 (std::mutex, 64B) contains
  `5a 54 55 4d` ("ZTUM") x4 + `ff ff ff ff ff ff ff ff` + `0x86b73877` sign-extended;
  +200..+247 (std::condition_variable, 48B) contains `45 4e 4f 43` ("ENOC"),
  `0x8000000000000000`, and **`0x799248c788` = req+0x88 = &req->mtx (a self-pointer to the mutex)**.
  "ZTUM"/"ENOC" appear nowhere in src/, lib/, deps/v8/src/, or the binary's strings.
  UNRESOLVED: either (a) these are legitimate pthread_mutex_t/pthread_cond_t internals on this
  macOS (→ cond region intact → EINVAL has another cause, e.g. mutex destroyed under a live cond),
  or (b) a foreign writer overwrote the completion pair (canaries bracket it only at struct
  distance, so an in-region overwrite leaves them intact).
- DECISIVE NEXT EXPERIMENT (cheap): a small C++ program constructing std::mutex +
  std::condition_variable on this machine, hexdumping both, comparing byte patterns against
  the dump above. (a) → pivot to mutex-destroyed hypotheses; (b) → hunt the writer (watchpoint
  under suite repro, or ASAN).

Rate note: instrumented build ~6% (1/16) vs historical ~50% base — the registry/canary build
may have shifted timing (or the race is genuinely rarer); NOT claiming fixed, instrumentation ARMED.

## Addendum 2 — dump-compare DECISIVE: completion pair was VALID (2026-12-09)

Experiment (/tmp/gt_mutex_dump.cpp, clang++ -std=c++17 on this machine): constructed
std::mutex (sizeof=64) + std::condition_variable (sizeof=48) — offsetof(mtx)=136,
offsetof(cv)=200 EXACTLY matching the req layout — and hexdumped fresh / locked /
waiter / settled states.

RESULT: every "foreign" pattern in the abort dump is LEGITIMATE libc++/pthread
internals on this macOS:
- locked mutex: "ZTUM"(5a 54 55 4d) lockword at +0, a0 20 00 00 at +12 (SAME value
  as the abort dump's +148), ZTUM at +20, ff*8 at +40, owner-ish pointer at +48
  (program: 77 ff 93 fd fe ff ff ff; abort: 77 38 b7 6d 86 ff ff ff — same field,
  different runtime value), "ZTUMZTUM" at +56.
- cond WITH WAITER: "ENOC"(45 4e 4f 43) at +0, ...80 at +15, wait-entry pointer at
  +16, count fields at +24.. — all match the abort dump's +200..+247.
- fresh (unlocked) mutex/cond are near-zero — the abort dump's mutex was in the
  LOCKED state => the servicer was mid-completion critical section at the abort
  instant (consistent with the ok=1/done=0 torn read).

VERDICT: the (mtx, cv) pair was NOT corrupted and NOT freed. pthread_cond_timedwait
returning EINVAL on a valid cond+mutex points at the CALL's inputs/kernel path —
leading suspect: the stack-resident abstime timespec (libc++ wait_for frame; a
green-fiber stack-frame overlap would corrupt it invisibly to heap canaries and
survive MallocScribble), or a kernel-level cond state not visible in the struct.

Remaining levers (cost-ordered):
1. RAW-PTHREAD WAIT INSTRUMENTATION: replace the completion pair with
   pthread_mutex_t/pthread_cond_t + a direct pthread_cond_timedwait call in the
   wait loop; on rc not in {0, ETIMEDOUT} dump rc + the abstime bytes + addresses
   + registry state, then abort. NAMES the failing input on the next abort.
2. FIX C SUBSUMPTION: fiber-park on RPCs removes the blocking cv wait entirely —
   the whole abort class dies with it (architectural; pairs with X7.3a).
3. ASAN build (decisive for stack/heap OOB; expensive full rebuild).
Rate: ~6% under instrumentation (1/16); instrumentation ARMED; NOT fixed.

## Addendum 3 -- LEVER 1 SHIPPED: raw-pthread wait instrumentation (2026-12-09)

As-built (src/green_threads.cc only):

1. `GreenEmbRpcRequest` completion pair converted to RAW pthread primitives:
   `pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;` /
   `pthread_cond_t cv = PTHREAD_COND_INITIALIZER;` (canary brackets unchanged --
   canary_mtx still precedes the pair, canary_cv still follows it).
2. Servicer completion (was `{lock_guard; done=true;} notify_all`):
   `pthread_mutex_lock; done=true; unlock; pthread_cond_broadcast` -- same
   ordering (broadcast outside the critical section).
3. Waiter loop (was `cv.wait_for(lk, 50ms, pred)` + outer while): explicit
   `pthread_mutex_lock`, then per-tick: compute abstime on the waiter's OWN
   stack frame (`clock_gettime(CLOCK_REALTIME)` + 50ms), PRE-VALIDATE
   (`0 <= tv_nsec < 1e9`, `tv_sec > 0`), `pthread_cond_timedwait`, check rc.
   rc==0 (broadcast/spurious) and ETIMEDOUT both re-check `done` under the
   mutex -- semantics identical to the std predicate loop; the mutex is held
   across the loop exactly like the old `unique_lock`.
4. Diagnostics: new `EmbRpcReqWaitFailDiag` prints `GT-REQ-WAIT-FAIL` with
   rc, the abstime VALUE and ADDRESS, req pointer, canary bad_mask,
   done/kind/method_id, thread -- then delegates to `EmbRpcReqCanaryDiag`
   (hexdump + abort, same discipline as every canary site). TWO call sites
   discriminate the hypotheses:
   - `why=abstime-invalid-precall`: the stack-resident timespec was ALREADY
     garbage before pthread saw it -> supports the green-fiber stack-frame
     overlap suspect (heap canaries/scribble cannot see it, as observed).
   - `why=rc-unexpected`: abstime was valid on input, pthread still rejected
     -> points at kernel-level cond state or the mutex's internals.
5. REMOVED as dead: the chained `std::terminate` handler
   (`EmbRpcReqTerminateHandler`, `g_tls_emb_rpc_wait_req`,
   `g_prev_emb_rpc_terminate`, its `call_once` arm) -- the raw wait RETURNS rc
   instead of throwing, so the terminate path it diagnosed cannot fire here
   anymore. The live-req registry (in-flight-delete naming) and all canary
   checks/stamps stay ARMED unchanged.

What the next abort proves (rate unchanged ~6% suite-only; NOT fixed, NOT
claimed): the failing input is NAMED. precall-invalid => stack corruption of
the abstime (pivot: fiber stack instrumentation / fix C subsumption);
rc-unexpected-with-valid-abstime => pthread/kernel cond state (pivot: ASAN for
the kernel-visible fields, or fix C). Either way the anonymous
`std::system_error` abort class is now a two-line diagnosis.

Verification: full acceptance suite (30/30) + gate runs both GC modes on the
instrumented build -- every RPC in the suite exercises the new wait loop.
