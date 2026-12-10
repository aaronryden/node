# Fix C — Mid-Native-Callback Suspension for Sync RPCs (X7.5 endgame)

**Status:** PLAN — direction approved by CEO 2026-12-10 ("Full Fix C rework anyway");
stage sequencing decision pending. No code written yet.
**Supersedes:** the "fix C subsumption" sketch in
`plans/green-threads-x75-roundtrip-abort.md:305` (which assumed the park machinery
existed; it does not — see §2).
**Owner surface:** `deps/v8/src/execution/` (green-thread*) + `src/green_threads.cc`
(RPC trampolines, drive loop).

---

## 1. Goal

Eliminate the blocking `pthread_cond_timedwait` inside `EmbRpcRoundTrip`
(`src/green_threads.cc:3969-4065`) so that a green body can issue a **synchronous**
embedding RPC (instance-call / call / require) and **cooperatively park mid-callback**,
freeing the OS worker, then resume inside the same native callback frame to return the
result to JS.

This cures, by construction:

- **X7.5** — the intermittent `EINVAL` abort in the wait loop (CEO.md item 13). The
  blocking wait is the prerequisite for the whole class; removing it removes the fire.
- **X7.3a-class hangs** — a worker that parks cooperatively never holds
  `g_green_mutator_lock` across a wait, so the D'' service-while-wait workaround
  (CEO.md item 12) stops being load-bearing for RPC windows.

It does **not** change the JS-visible API: `const ok = res.write(chunk)`
(`tests/green-threads-conduit/gt_parallel_proxy.js:161`) keeps returning a boolean
synchronously from the body's point of view.

## 2. Evidence base — why this is a build, not a wire-up

A very-thorough source audit (2026-12-10, explore subagent, both trees) established:
**this runtime cannot suspend/resume a green body mid-V8-native-callback today, and
never could.** Every "resume" in the fork is a fresh entry call, never a machine-context
restore:

| Fact | Citation |
|---|---|
| `RunGreenThread` is a phase state machine: "If the entry yields, Yield() calls the next thread's entry directly (recursive call on the same stack)" | `deps/v8/src/execution/green-thread-execution.cc:15-44` |
| `GreenScheduler::Yield` saves regs **for GC visibility only**, re-enqueues, then calls the next entry on the same OS stack | `deps/v8/src/execution/green-thread-scheduler.cc:241-309` (:301-306) |
| Per-GT mmap'd 16KB stacks + guard pages are allocated but **never entered** (only GC root scans + fabricated test stacks use them) | `green-thread-scheduler.cc:157-175`; `deps/v8/src/heap/heap-ref-table.cc:278`; `green-thread-tests.cc:929-967` |
| Execution model is explicitly "NO setjmp/longjmp" | `deps/v8/src/execution/green-thread-hello-world.cc:9`; `green-thread-tests.cc:578` |
| The ARM64 register-restore seam exists but is **dead code** (declaration never invoked); x64 has save-only. Written verdict: *"the spill buffer exists purely to expose the worker's registers/stack to GC root visiting... **a true switch seam is X2/X3 design work, not a port target**."* | `deps/v8/src/execution/green-thread-asm.cc:92-150, 174-180`; decl at `green-thread-scheduler.cc:36` |
| Spill covers x0–x17/x29/sp/x30 only — **x25 (execution state) and x26 (root) are NOT saved** | `green-thread-asm.cc:12-17` |
| `GreenThread::resume_cb_/resume_data_` exist but are never set or called | `green-thread.h:197-201`; `green-thread.cc:72-73` |
| The only production park (`BlockGreenThread`) runs **in the drive loop after the body's frames have unwound**; resume is exclusively fresh `PerformCheckpoint`/`fn->Call` re-entry | `src/green_threads.cc:8152-8153`; `:7400-7410`, `:8011-8022` |
| Async-body descriptors deliberately own nothing execution-shaped: "holds no arch stack or COW view — it only carries the kBlocked state + reactivation flag" | `src/green_threads.cc:7376-7381` |
| The nearest "pause mid-execution" analog is the forced-GC handshake — but it parks on a CV **in place on the same C++ frame**, not a stack capture | `deps/v8/src/execution/green-thread-cow.cc:496-548` |

The non-blocking **async** RPC template already exists and must not be regressed:
service marks the request `promise_pending` + done immediately, the trampoline returns a
green Promise, the body's `await` parks via `pending_bridges` + `BlockGreenThread` + the
park predicate (`src/green_threads.cc:4729-4771`, `:276`). Fix C extends this park
discipline to the **sync-value** shape — it does not replace it.

### Why the cheap alternatives are excluded

- **Promise-ify the sync API** (return bridge Promises from all trampolines): breaks the
  synchronous JS contract — `res.write()` must return the backpressure boolean
  (`gt_parallel_proxy.js:107,161`); `ok` would be a Promise. Rejected by CEO (API must
  stay sync from the body's view).
- **Narrow robustness fix** (on unexpected rc, recheck `done`; exit with the valid
  result if the servicer completed — the observed Dec-9 fire had `done=1 ok=1`): kept as
  the **documented fallback** (§7), not the chosen direction.

## 3. What must be built (the four requirements)

From the audit's bottom line, expanded:

1. **A real switch seam.** Wire the dead ARM64 restore
   (`green-thread-asm.cc:92-150`) plus an SP/LR swap so the callback's native frames
   live on the per-GT mmap'd stack (`green-thread-scheduler.cc:157-175`) — the stack
   exists; nothing switches onto it. **x64 needs a restore function written from
   scratch** (save-only today, `green-thread-asm.cc:174-180`) — mandatory, because
   x64-LINUX is an arch-conditional-ON platform (AGENTS.md, since X5).
2. **Full arch-context capture/restore.** Extend beyond x0–x17: ARM64 x18–x28 + FP
   state, and — critically — **x25/x26**, which the existing spill does not cover.
   x25 discipline: re-armed fresh at every JS entry (`builtins-arm64.cc:688-699,
   980-996`), transported via the shared `IsolateData::execution_state_base_` mirror
   (`macro-assembler-arm64-inl.h:1242-1277`, esp. :1253-1275), written under the
   mutator lock (`src/green_threads.cc:11920-11930`), re-armed post-deopt
   (`deps/v8/src/deoptimizer/deoptimizer.cc:1321-1333`). A parked frame must save x25
   and re-present the correct mirror on resume; a stale/wrong x25 is the exact class
   that produced the `GetRootForNonJSReceiver` FATAL history (AGENTS.md playbooks).
3. **Isolate-entry hygiene + GC survival for a parked mid-frame body.** Resume must
   re-present a valid `PerIsolateThreadData`/entry-stack chain (the
   worker_scope-inside-mutator-lock lesson, `src/green_threads.cc:11920-11930`), and
   the parked body must survive GC across pass boundaries: its C stack + JS frames must
   be visible as roots. Precedent to extend: `PublishGCRootsForCollector` +
   `PollForGCRequest` handshake (`green-thread-cow.cc:496-548`) and the existing
   `stack_top()` GC scan (`heap-ref-table.cc:278`) — but neither has ever faced a
   *real* parked frame. CoW dirty-set flush (`FlushGreenThreadDirtySet`,
   `green-thread-cow.h:106`) must run across suspension.
4. **Scheduler mid-frame state.** The runnable-queue / parked-list split
   (`green-thread-scheduler.h:48-181`; `BlockGreenThread` :435-482;
   `DrainReactivations` :496-539) already fits a parked body; what's missing is any
   machinery that treats a *mid-frame* descriptor as resumable rather than re-entrant.

## 4. Staged plan (each stage has a kill gate)

### F0 — Plan (this doc). Gate: CEO sequencing sign-off (§5).

### F1 — Switch-seam feasibility spike (ARM64 only, no RPC semantics)

**STATUS 2026-12-10: F1 COMPLETE -- PRIMITIVE PROVEN STANDALONE (SEAM_OK) + V8 INTEGRATION PROVEN, kill gate ALL_GREEN.** The core question --
"does a context-switch seam work at all?" -- is answered YES at the asm level.
Evidence: `plans/green-threads-fixc-seam-spike.cc` (standalone, `clang++ -arch arm64
-O0`, all green, rc=0):
- T1 switch + resume + result: `result=42`, service ran on a DIFFERENT stack, and the
  main-stack `marker=0xcafebabe` survived (sp/x29/x30 save-restore correct).
- T2 repeatability: 3 switch cycles, no corruption, `last_result=44`.
- T3 callee-saved preservation: a pattern loaded into x19-x28 BEFORE setjmp comes back
  intact after resume -- **x25=0x7777 (V8 execution-state) and x26=0x8888 (V8 root)
  preserved**, the exact registers the existing GC-visibility spill (x0-x17) misses.

**MATERIAL CHANGE vs. this plan's original F1 sketch:** the "dead ARM64 restore seam"
(`green-thread-asm.cc:92-150`) is the WRONG shape for this work -- it ends in `ret` to
the saved x30 (tail-call resume-to-caller), not a mid-callback continuation jump. The
spike therefore BUILT a new setjmp/longjmp-style primitive (three PURE hand-written asm
leaf functions: `green_thread_setjmp_arm64` / `_longjmp_arm64` / `_call_on_stack_arm64`,
full callee-saved x19-x30+sp save). Critical lesson: these MUST be pure asm -- a C++
function body gets a compiler prologue that adjusts sp, and saving that post-prologue sp
+ ending in `ret` (skipping the epilogue) corrupts the caller's stack (the first two
spike crashes were exactly this). The primitive, once wired into V8, moves into
`deps/v8/src/execution/green-thread-asm.cc`.

**V8 INTEGRATION PROVEN 2026-12-10 (F1 KILL GATE PASSED -- Fix C proceeds).** The same
switch now runs inside a REAL V8 native callback with live V8 state. The primitive was
ported into `deps/v8/src/execution/green-thread-asm.cc` (ARM64 branch: three pure-asm
leaf fns `green_thread_switch_save_arm64` / `_resume_arm64` / `_to_stack_arm64`, declared
`extern "C"` in `green-thread.h`), and a TEST-ONLY native `gtSeamTest` (`GreenSeamTest`,
src/green_threads.cc; gated on env `GT_SEAM_F1`, OFF by default => echoes its input)
parks the body mid-callback onto a fresh mmap stack, runs an integer-only service
(result = input*2+1 -- no V8 alloc, so no GC can fire while parked), resumes, and returns
`{gated, serviceRan, input, result}`. Evidence:
`test/parallel/test-green-threads-seam-f1.js` PASSES (exit 0, no zombies): 3 seam rounds
in real green bodies (inputs 20/21/22 -> results 41/43/45, all `serviceRan:true`), then
post-seam V8 health (20000-object heap allocation + a 200k-iteration compute body)
survives all three parks; the gated-off sentinel echoes its input. The post-resume V8
allocations (`Object::New`/`Set`/`Number::New`/`Boolean::New`) succeeding proves
**x25/x26 + the HandleScope survived the switch with real V8 state live** -- the exact
risk the standalone spike could not cover. Two findings recorded: (1) green-realm globals
install ONLY on the shared-heap path (`GT_SHARED_HEAP=1`); under serial `GT_SHARED_HEAP=0`
spawn does not install them, so the test pins shared-heap (the premise every working
gtRead test uses). (2) The F1 service is by-construction allocation-free, so GC-survival
of parked frames is NOT exercised here -- that remains F3 work. **KILL-GATE VERDICT:**
full conduit acceptance suite (tests/green-threads-conduit/conduit_acceptance.sh, 30
harnesses) ALL_GREEN -- zero regression (the seam native is flag-gated off by default and
inert to the suite; the X7.5-prone `proxy:4-embodies-parallel-backpressure` +
`hardening:r9-r10` canary gates both pass). Next: F2 (x25 arming discipline, x64 restore
port, GC-forbidden-until-F3 enforcement).

- Wire the ARM64 restore seam + SP/LR swap; enter the per-GT stack for a test body.
- In-process minimal test: green body calls a **test-only** proxy method whose
  trampoline switches onto the GT stack, runs a fake inline "service", switches back,
  and returns the value to JS. No servicer thread, no cross-thread resume, **no GC
  while parked** (forbidden until F3 — the test must assert that).
- Verify: spike test passes in both GC modes; full conduit acceptance suite unchanged
  (the spike path is flag-gated off by default); no zombie nodes; `-j20` builds only.
- **KILL GATE:** if the seam corrupts state, crashes under any existing gate, or the
  suite regresses → abort Fix C, ship the §7 fallback, close item 13 as
  "hardened; root cause platform-level; Fix C aborted at F1".

### F2 — Full context capture + x25 discipline + x64 port

**STATUS 2026-12-10: F2 COMPLETE -- full AAPCS64 context capture + deopt
round-trip proof; x64 gated OFF with honest note; kill gate ALL_GREEN.**

- **Context capture (DONE).** The seam now saves/restores the full AAPCS64
  callee-saved set: GPR x19-x30 + sp (F1) PLUS FP d8-d15 and x18 (F2). The FP
  gap was REAL: AAPCS64 sec 5.1.2 marks v8-v15 callee-saved and every setjmp
  implementation (LLVM libc, bionic, libmprompt) preserves them -- the F1
  integer-only spike hid it. x18 is the Apple platform register (caller-saved
  under AAPCS64, but Apple/libmprompt setjmp save it -- defensive save). Buffer
  grew 128->192 bytes (`kGreenThreadSwitchBufSize`, green-thread.h); resume
  reads every slot BEFORE switching sp and passes val via x0 last.
- **x25 discipline / deopt round-trip (PROVEN).**
  `test/parallel/test-green-threads-seam-f2.js` drives a body-local hot fn
  through Maglev->TurboFan + OSR while interleaving 5000 seam park/resume
  rounds under `--deopt-every-n-times=1 --trace-deopt`: "seam stable under
  forced deopt (5000 rounds, 698 deopts observed)", exit 0, no zombies. The
  post-deopt x25 re-arm is handled by the deoptimizer itself
  (`deoptimizer.cc:1321-1329` re-presents
  `Isolate::CurrentExecutionStateBase()`); the sync spike leaves the mirror
  unchanged across the park, so save/restore x25 is correct. The stale-mirror
  FATAL class is the ASYNC case (F4, cross-drive park). Forced-GC-while-parked
  stays forbidden (gate unchanged; F3).
- **§3.3 isolate-entry hygiene: NO-OP for the sync spike.** Resume happens on
  the same OS thread, so PerIsolateThreadData / entry-stack chain is unchanged;
  cross-thread resume arrives with F4 (async park across drive iterations).
  Documented, no code.
- **x64: gated OFF with honest note.** No x64-LINUX machine here (plan allows
  "gate x64 OFF for the spike with an honest note"). GreenSeamTest was already
  arch-gated (throws "ARM64-only" on x64); GreenSeamService is now wrapped in
  `#if V8_TARGET_ARCH_ARM64` so NO build config can reference the ARM64-only
  resume symbol. x64 restore port deferred to Phase B / F4.
- **Finding (green-body boundary, NOT a seam bug):** module-scope
  function-bearing values (e.g. the `assert` module) do NOT survive the closure
  lift into green bodies (`lib/green_threads.js:162-163` "no module scope";
  install-site comment: closure lift skips function-bearing captured values) --
  a body referencing them dies with "X is not a function". The F2 probe uses a
  body-local fn + explicit throws. Remember for any future in-body test.
- **Verification (all vs the final binary).** F1 seam test re-run green; F2
  deopt probe green; 4 drive-shape probes (createOnly/streamEof/streamPause/
  pullOnce via /tmp/gt_t9_probe.js, GT_SHARED_HEAP=1 GT_NUM_WORKERS=4) all
  rc=0; conduit acceptance suite ALL_GREEN 30/30 (kill gate -- X7.5-prone
  proxy:4 + hardening:r9-r10 canary gates pass); T7 spider HN_SPIDER_OK
  (MAX_LINKS=4 CONCURRENCY=2, w0..w3 spread, GT-busy/wall overlap x1.3).

Next: §5 sequencing fork (Option 3 RECOMMENDED) -> Phase B decision (own-heap
isolates, Design A) -> F3 (GC survival of parked frames) / F4 (RPC parks).

- Extend spill/restore to x18–x28 + FP; save/restore x25/x26 per §3.2; resume-side
  isolate-entry hygiene per §3.3.
- Port the restore seam to x64 (write-from-scratch; develop behind the existing
  arch-conditional gates; validate on the x64-LINUX CI path or gate x64 OFF for the
  spike with an honest note).
- Verify: spike test + forced-GC-while-parked still forbidden (gate stays); deopt
  round-trip test (x25 re-arm, `deoptimizer.cc:1321-1333`); 4 shape probes; suite.
- **KILL GATE:** instability under deopt or any x25 mis-arm signature → reassess
  before continuing (this is the class that previously took down serial mode).

### F3 — GC survival of parked frames
- **Sequencing-dependent — see §5.** Shared-heap route: extend the GC handshake to
  publish parked-frame roots (register the parked GT stack in the root scan path,
  `heap-ref-table.cc:278` precedent; `PublishGCRootsForCollector` coverage for the
  parked frame's handles); CoW dirty-set flush across suspension.
- Own-heap (post-Phase-B) route: each parked body's isolate owns its heap → roots are
  per-isolate trivial; F3 shrinks to an isolate-entry hygiene check.
- Verify: forced GC during park (GC pause handshake fires cleanly); 60×60 CoW stress
  **with parked RPC bodies**; both GC modes; no `GetRootForNonJSReceiver`-class FATAL.
- **KILL GATE:** GC corruption with parked frames → abort (this is the exact FATAL
  family that broke `require('fs')` pre-Phase-B).

### F4 — Node-side integration: RPC parks instead of waits
- Trampolines (instance-call `:4300`, call `:4691`, require ~`:4903`): on a sync RPC,
  enqueue the request, **park mid-frame** (switch onto GT stack / mark body parked),
  return control to the drive loop. Servicer completion reactivates the parked body;
  resume runs the rest of the trampoline (deserialize → `args.GetReturnValue().Set`).
- Drive loop: mid-frame-parked bodies join the I/O-parked park predicate
  (`pending_bridges`-style atomics under `react_mutex_`, `src/green_threads.cc:276,
  :7688`); `BlockGreenThread` grows a mid-frame variant; `DrainReactivations` resumes
  frames, not just re-entries.
- Settle-capture discipline: the one-shot pump and PersistDrive service paths must
  complete a req whose body park was cancelled at settle (the `:4759-4768` lesson —
  no reaction enqueued onto a destroyed microtask queue).
- `EmbRpcRoundTrip` loses its cv.wait loop; the live-req registry + canaries
  (`:3923-3967`, `:1058-1143`) are retained and re-pointed at the **park** (an
  in-flight park delete is still named honestly); `GT-REQ-WAIT-FAIL` diagnostics die
  with the wait and are replaced by park diagnostics.
- Verify: the X7.5 fire gate (`proxy:4-embodies-parallel-backpressure`) under stress;
  full acceptance suite; Path-A parallel suite; T7 spider; concurrent-spawn gate
  (X7.3a family, both GC modes); 4 shape probes; zombie-bracket after every run.
- **KILL GATE:** any new hang class in the concurrent-spawn gates → stop; the D''
  fallback interaction is the first suspect.

### F5 — Campaign verification + bookkeeping
- `tests/green-threads-conduit/conduit_acceptance.sh` (GT_SHARED_HEAP=1
  GT_NUM_WORKERS=4) ALL_GREEN; Path-A suite; proxy stress loop ≥20 runs (the
  historical ~50% fire window — dormancy requires a stress pass, not a smoke pass);
  T7 spider regression; timing/benchmark gate (AGENTS.md §3: context-switch-per-RPC
  vs cv.wait must be measured, not assumed).
- CEO.md item 13 → CURED (with F-stage evidence); item 19 cross-ref; this doc's
  status → SHIPPED; X7.5 plan doc updated to point here. One commit.

## 5. Sequencing decision — the Phase B fork (OPEN, needs CEO call)

Phase B (own-heap Node isolates per body + MessagePort bridge — **Design A, the
governing constraint in AGENTS.md "Green spawn"**) dissolves F3's hardest sub-problem:
under own-heap isolates a parked body's roots are per-isolate trivial, and the
shared-heap GC-root machinery built in F3 would be throwaway.

- **Option 1 — Phase B first, then F1–F5.** Cleanest GC story; Phase B independently
  cures the `require('fs')` crash class. Cost: Phase B is itself campaign-sized;
  Fix C lands much later.
- **Option 2 — Fix C first on shared heap.** F3 must build shared-heap parked-frame
  GC machinery that Phase B later replaces — throwaway work + the highest-risk GC
  surface first. Not recommended.
- **Option 3 — F1/F2 spike first, then decide (RECOMMENDED).** The riskiest unknown
  in the entire campaign is whether the switch seam works at all. F1–F2 are
  heap-model-agnostic (asm + context capture, no GC-during-park, no RPC semantics),
  bounded (~2 builds + suite), and decisive. If the spike survives its kill gates,
  sequence Phase B → F3–F5 with a proven seam in hand; if it fails, the fallback
  ships cheap and the campaign is avoided entirely.

## 6. Risks

- **New crash classes.** This codebase's history is a litany of subtle corruption
  (CoW copy-move tearing, x25 mirror races, GC-root FATALs). Mid-frame suspension adds
  a state dimension every existing guard must survive. Mitigation: stage kill gates,
  flag-gated spike paths, full-suite verification per stage.
- **x64 restore written from scratch.** No dead code to wire on x64; x64-LINUX is an
  ON platform. Mitigation: F2 gates x64 OFF honestly if the port slips, with the
  arch-conditional mechanism already in `features.gypi`.
- **Performance.** Context-switch-per-RPC vs cv.wait is unmeasured. Mitigation: F5
  benchmark gate; sync RPCs on the hot conduit path (`res.write` in a tight loop,
  `gt_parallel_proxy.js:107`) must not regress wall-clock beyond noise.
- **Scope creep.** F4 touches three trampolines, both topologies, and the drive loop.
  Mitigation: every stage independently verifiable and revertible; one build per
  stage batch (AGENTS.md build discipline).

## 7. Documented fallback (abort path)

If any kill gate fires: ship the **narrow robustness fix** — in the `EmbRpcRoundTrip`
wait loop, on an unexpected rc recheck `done` under `req->mtx`; if the servicer
completed (`done=1`), exit with the valid result instead of aborting; keep the named
abort (`EmbRpcReqWaitFailDiag` → `abort()`, `:1142`→`:1105`) only for a genuinely
stuck wait (`done` still false). ~20 lines, cures the observed Dec-9 fire shape
(`done=1 ok=1`, spurious platform EINVAL). CEO.md item 13 closes as "hardened;
root cause platform-level; Fix C aborted at F&lt;N&gt; with evidence." This is a
robustness cure, not a shape elimination — the blocking wait (and the X7.3a hang
class) remain, instrumented and self-naming.

## 8. Verification inventory (all stages)

| Check | Command/vehicle |
|---|---|
| Build | `ninja -C out/Release node -j20 2>&1 \| tee /tmp/build.log`; confirm `LINK node`, 0 `error:` |
| Preflight | pwd/toplevel/branch + no running build + no zombie node (AGENTS.md gates) |
| Spike tests | F1/F2 in-process harnesses (both GC modes; forced-GC forbidden until F3) |
| Suite | `tests/green-threads-conduit/conduit_acceptance.sh` (GT_SHARED_HEAP=1 GT_NUM_WORKERS=4) |
| Fire gate | `proxy:4-embodies-parallel-backpressure` + ≥20-run stress loop |
| Parallel | Path-A parallel suite (14 gates); concurrent-spawn (X7.3a family) |
| Regression | T7 spider (w0..w3 spread, w4 RPC, HN_SPIDER_OK); 4 shape probes |
| Stress | 60×60 CoW with parked bodies (F3+); benchmark gate (F5) |
| Hygiene | zombie-bracket before/after every node run; diff red-flag scan per commit |
