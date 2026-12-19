# X2 Execution-State Transport — Decision Record

Status: DECIDED (spike complete — three read-only evidence passes, all anchors verified
against HEAD 8ca14f9ab0a). This record is the durable synthesis; the port plan's X2
section (plans/green-threads-x64-port-plan.md) defers to it.

## Decision

1. **X2 transport = dedicated reserved callee-save register (option (a))** — the arm64
   x25 design (`kExecutionStateRegister`) ported to x64. Register choice is deferred to
   a role audit of **{rbx, r12}** (implementation step 1 — it gates everything else):
   both are callee-save on SysV *and* Win, both sit in the allocatable pool and the
   Liftoff x64 cache list, neither carries a sandbox/dispatch role. r15 was rejected
   (kJavaScriptCallDispatchHandleRegister + interpreter dispatch table — the most
   entangled candidate); r13/r14/rsp/rbp/r10 are structurally reserved already.
2. **Strategic convergence: option (c) (isolate-root offset) is the endgame under
   design A** (own-heap per-worker isolates). (a) ships now and is removable later —
   the ALLOC-macro pattern keeps flag-OFF builds byte-identical, so the design-A
   migration retires the transport without lasting x64 codegen debt.
3. **Option (b) (TLS slot) is DEAD for this requirement** (evidence E4).

## Evidence

### E1 — No free x64 register exists (spike agent 1)

- Under `V8_COMPRESS_POINTERS`, reserved = {rsp, rbp, r10 scratch, r13 root, r14 cage}
  (deps/v8/src/codegen/x64/register-x64.h:31-52, :287-323). The remaining 11
  allocatable regs ALL carry fixed ABI/builtin roles: rbx
  (kJavaScriptCallExtraArg1Register :303, kRuntimeCallFunctionRegister :306), r12
  (kInterpreterBytecodeArrayRegister :296), r15 (kInterpreterDispatchTableRegister
  :297, kJavaScriptCallDispatchHandleRegister :304), rsi (kContextRegister :292), rdi
  (kJSFunctionRegister :291), rax/rdx/rcx/r8/r9/r11 convention+accumulator roles
  (:288-310).
- Callee-saved sets: SysV {rbx, rbp, r12-r15} (:193), Win {rbx, rdi, rsi, r12-r15}
  (:188). Excluding rbp (frame pointer), r13/r14 (reserved), rdi/rsi (Win arg regs +
  kJSFunction/kContext roles), r15 (sandbox dispatch) → **candidates {rbx, r12}**.
- The arm64 reservation mechanism ports directly: the `ALLOC_X25(R)` macro pattern
  (register-arm64.h:33-43 — empty when the flag is ON, `R(x25)` when OFF) injected
  into ALWAYS_ALLOCATABLE_GENERAL_REGISTERS (:45-49) → x64 gets the same macro pair
  (:31-42) with the chosen register macro-ed out under the flag.
- Callee-savedness is REQUIRED (arm64 precedent: x25 stays in
  C_CALL_CALLEE_SAVE_REGISTERS, register-arm64.h:96-97) — the transport must survive
  C boundaries inside builtins; a caller-saved reg (r11) is clobbered by every C call.

### E2 — Two non-1:1 deltas vs arm64, both handled (spike agent 1)

- **7th-arg ABI:** execution.cc:410-463 / :472-503 passes `ExecutionState*` as the 7th
  C-call arg (arm64 keeps it in register x6 — builtins-arm64.cc:703-710). x64 SysV
  kCArgRegs has 6 entries, Win 4 (register-x64.h:116, :126) → the 7th arg lands ON THE
  STACK. The x64 JSEntry trampoline must load it from the stack slot (before frame
  teardown); the kRunMicrotasks 3rd arg does fit kCArgRegs[2] (builtins-x64.cc:691-695).
- **deoptimizer hazard — RESOLVED BY CHOOSING (a):** deoptimizer.cc:1321-1329 and
  :1729-1737 are arch-neutral under the flag and call `kExecutionStateRegister.code()`;
  with an x64 alias defined they compile and work as-is (re-arm after deopt from
  `CurrentExecutionStateBase()`). Without (a), x64+flag-ON fails to compile here.
- **InitializeRootRegister divergence:** arm64 carries the `arm_execution_state` bool
  (macro-assembler-arm64.h:232-239; CEntry passes false — builtins-arm64.cc:4512);
  x64 (macro-assembler-x64.h:672-679) and the arch-neutral caller
  code-generator.cc:338-339 must be reconciled.
- **All C++ infra is arch-neutral and ALREADY present** — the port surface is purely
  codegen/builtins/register files: execution-state.h (FieldOffset ABI :74-84,
  is_execution_field whitelist :110-130, static_asserts :137-150, `&ExecutionState ==
  &top` :28-29/:60), PerIsolateThreadData::execution_state_ (isolate.h:667-694),
  IsolateData::execution_state_base_ mirror (isolate-data.h:297-303),
  Runtime_GetExecutionStateBase (runtime-internal.cc:215-218; ER
  external-reference.h:543-544, .cc:486-487), CurrentExecutionStateBase (isolate.cc:
  638-656), serial-only mirror write in SetIsolateThreadLocals (isolate.cc:5047-5069),
  kIsGreenThread mode bit (globals.h:2576-2592, `1 << 2`). x64 AsMemOperand is already
  unconditionally root-relative (macro-assembler-x64.h:513-516) — the execution-field
  reroute is additive (arm64 model: macro-assembler-arm64-inl.h:40-60).

### E3 — arm64 reference design + the three invariants (spike agent 2)

Design in one breath: each OS worker gets a per-thread ExecutionState block (embeds
the whole ThreadLocalTop) in its PerIsolateThreadData; x25 is reserved from every
allocator and armed at JS entry from an explicit `ExecutionState*` C-call arg (x2/x6);
CEntry PRESERVES it (never mirror-reloads); generated code addresses execution fields
as `[x25 + FieldOffset(id)]` with FieldOffset derived from the same IsolateData::
GetOffset as the root-relative path; serial/off-green builds stay byte-identical via
the kIsGreenThread bit branch; the one shared mirror is written only by
SetIsolateThreadLocals and read only root-relatively at entry.

Reservation must be honored by EVERY consumer (arm64 list): allocatable-register
macro lists, Liftoff GP cache regs (liftoff-assembler-defs.h:91-99, x27 substitutes),
regexp state (input_end x25→x19 under flag, regexp-macro-assembler-arm64.h:217-227),
write-barrier copy candidates (code-generator-arm64.cc:1306-1311), JS-entry
callee-save reseeding exclusion (builtins-arm64.cc:980-997), deopt re-arm
(deoptimizer.cc:1321-1329, :1729-1737).

**Three invariants the port must not break** (from the arm64 post-mortems,
BUILD-DEBUG-PLAYBOOKS.md:173-210):
1. The transport register is reserved from every allocator AND every reseed site, and
   is PRESERVED (never mirror-reloaded) at CEntry.
2. FieldOffset derives solely from IsolateData::GetOffset minus the TLT holder offset,
   with `&ExecutionState == &top` and the static_asserts — generated code and runtime
   must bake identical bytes.
3. The shared mirror is written ONLY by the running worker (worker_scope inside the
   mutator lock, src/green_threads.cc:11010-11023; serial-only write gate,
   isolate.cc:5047-5069), and arming stays a pure load — NEVER a CallCFunction at
   entry (corrupts the entry frame; regressed serial runs to 100% SIGSEGV).

### E4 — TLS (option b) is dead for generated code (spike agent 3)

- Zero segment-relative support in the x64 assembler (only unrelated
  kIntraSegmentJmpInstrSize, assembler-x64.h:1186-1187); ZERO `tpidr` hits in all of
  deps/v8/src — no arm64 precedent either.
- V8 builtins are emitted at RUNTIME by MacroAssembler into the snapshot blob —
  there is no link step, so an initial-exec fs-relative displacement cannot be
  resolved by the emitter; it would need brand-new segment-Operand codegen plus a
  fixed absolute TLS offset, or a `__tls_get_addr` CALL from generated code — the
  call-from-generated-code class that already bit arm64 (CEntry entry-frame
  corruption, isolate.cc:5060-5063 + invariant 3).
- Link model permits the easy TLS models (standalone executable, v8 static_library —
  common.gypi:10-11; CI ubuntu-latest executable build,
  .github/workflows/x64-build-verify.yml:16-22) but that does not cure the codegen
  blockage. macOS x64 is out of scope (port plan :8-10 Linux; :14-16 open question;
  dylib general-dynamic problem if it ever enters scope).
- C++-side TLS already exists where needed (g_current_per_isolate_thread_data_,
  g_current_isolate_ — isolate.cc:543-545) and is invisible to generated code — which
  is exactly why TLS cannot serve the transport.

### E5 — Topology: (c) is blocked today, free under design A (spike agent 3)

- Current isolate creation: BOTH paths use the shared embedding group heap —
  GetGreenIsolate :4918-4998 (`Isolate::Allocate(embedding->GetGroup())` :4928) and
  AllocateWorkerGreenIsolate :4862-4894 (:4863). (AGENTS.md anchors :1050/:1115 are
  STALE — those lines are thread_local flags; the real sites are :4863/:4928, plus
  src/green_conduit_endpoint.cc:103.)
- Default mode (GT_ASYNC_WORKER_ISOLATES default ON, :507-510): bodies round-robin
  onto per-worker isolates (:8585-8590) and each drive worker enters its own (:11023
  worker_scope, :11029 GreenJSEntry) — BUT worker isolates still
  `SetGreenThreadMode(true)` (:4892), so C++ thread_local_top()/execution_state()
  route to the PerIsolateThreadData heap block (isolate.h:1439-1486) and
  IsolateData.thread_local_top_ stays the stale serial block — per-worker state is
  NOT root-addressable by construction.
- Design A (own-heap per-worker isolates + SetIsolateUpForNode — building blocks at
  src/api/environment.cc:293-303, precedent src/node_worker.cc:194) makes r13
  per-worker and root-relative access single-writer; the mutator-lock mirror
  invariant becomes moot. But (c) then inherits the full own-heap migration (the
  require('fs') root cause) AND the routing reconciliation (green_thread_mode_ also
  gates per-worker handle scopes, isolate.cc:572-579 — a wholesale off-switch
  regresses those).

### E6 — A "(c)-lite" collapses into (a) under the shared topology (spike agent 3)

- Entry-time mirror load (root-relative Ldr — exactly arm64's fallback,
  macro-assembler-arm64-inl.h:1271-1275; x64 already reads kExecutionMode root-
  relative, macro-assembler-x64.cc:5035) requires the loaded ExecutionState base to
  SURVIVE THE WHOLE BODY in a callee-save register for per-field access — that is
  option (a) by another name. Reloading per field access = a load per context()
  read — catastrophic.
- The mirror is deliberately NOT read on the parallel path today: JS entry takes the
  block as an explicit arg precisely because "that shared-mirror read is what
  desynced x25 across workers and SIGSEGV'd" (builtins-arm64.cc:695-696). The
  mirror invariant does not survive the parallel-shared topology without the mutator
  lock, which GT_M2_PARALLEL skips (green_threads.cc:11012).

## Implementation scope (X2 codegen checklist, in order)

1. **Register audit (gates everything):** enumerate every fixed-role use of rbx and
   r12 across builtins-x64.cc, macro-assembler-x64{,-inl}.h/.cc, interpreter x64,
   liftoff-assembler-defs.h x64 branch (cache list {rax,rcx,rdx,rbx,rsi,rdi,r8,r9,
   r12,r15} :34-35 — BOTH candidates are in it), regexp x64 (zero flag hits today),
   code-generator-x64.cc (copy candidates). arm64 precedent for a role move: regexp
   input_end x25→x19. Pick the less-entangled register; record the audit.
2. register-x64.h: ALLOC macro + `ALIAS_REGISTER(kExecutionStateRegister, <chosen>)`
   under the flag (mirror register-arm64.h:33-43, :530-537).
3. macro-assembler-x64: AsMemOperand execution-field reroute (mirror arm64-inl.h:
   40-60); `InitializeRootRegister(bool arm_execution_state)` +
   `InitializeExecutionStateRegister` with serial fast path (root-relative add of TLT
   offset — byte-identical to upstream) + kIsGreenThread bit branch + mirror Ldr
   (mirror arm64-inl.h:1211-1278); Load/StoreExecutionField helpers (mirror arm64
   macro-assembler-arm64.cc:2157-2180); reconcile the arch-neutral caller
   code-generator.cc:338-339 + CallDescriptor::kInitializeRootRegister (linkage.h:
   71, :256-258).
4. builtins-x64.cc: JSEntryVariant arming — load `ExecutionState*` from the STACK
   slot (7th-arg ABI, E2) after the entry frame is built (builtins-x64.cc:399-407
   region); Generate_RunMicrotasksTrampoline arm from kCArgRegs[2] (:691-695);
   Generate_CEntry preserve (InitializeRootRegister(false), :4180); callee-save
   reseed exclusion (arm64 model builtins-arm64.cc:980-997).
5. liftoff-assembler-defs.h x64 branch: drop the chosen register from
   kLiftoffAssemblerGpCacheRegs (:34-35) under the flag — direct-wasm calls must
   carry it through to CEntry (arm64 rationale builtins-arm64.cc:4504-4508).
6. regexp x64 audit: if the chosen register carries any regexp state role, move it
   under the flag (arm64 model).
7. code-generator-x64.cc: copy-candidate exclusion if applicable (mirror
   code-generator-arm64.cc:1306-1311).
8. deoptimizer.cc: verify the arch-neutral re-arm (:1321-1329, :1729-1737) compiles
   and works with the x64 alias — no code change expected.
9. **features.gypi x64 gate stays OFF** (that is X5's job — today the -D emit is
   gated `v8_target_arch=="arm64"`, features.gypi:568-570). X2 is verified with
   manual -D defines; flag-OFF x64 builds must be byte-identical (ALLOC-macro
   pattern).
10. Tests: X64Test transport analog in green-thread-tests.cc (V8 GN target); arm64
    regression — full conduit suite 30/30 + node build; x64 cross-compile of touched
    TUs (the X1 verification technique) since the docker probe cannot compile green
    TUs until X5.

## Addendum 1 — step-1 audit result: RESERVE r12 (2026-12-09)

Audit verdict: **r12**. rbx is structurally DISQUALIFIED — it is a per-call
convention register with no callee-save destination for its roles:
- `kJavaScriptCallExtraArg1Register` is in `DefaultJSRegisterArray` — the 4th
  JS-call param register (interface-descriptors-inl.h:45-50, :470).
- `CallRuntime` loads the function address into rbx on EVERY runtime call
  (macro-assembler-x64.cc:1435, :1464) and the CEntry input contract IS rbx
  ("rbx: pointer to C function", builtins-x64.cc:4200, consumed :4232).
- wasm `GpParamRegisters` includes rbx (interpreter-builtins-x64.cc:494).
- ~100+ literal sites; reserving it would require redesigning the JS-call and
  runtime-call ABIs. `kJSCallerSaved` already lists rbx as caller-saved in JS
  (reglist-x64.h:20-23) — r12 is NOT in the list.

r12's uses (complete literal set, grep-verified):
- STRUCTURAL: `kInterpreterBytecodeArrayRegister` (register-x64.h:296) —
  interpreted/baseline frames own r12 for the frame's life (builtins-x64.cc
  :1080/:1135/:1198/:1226-1236/:1720-1783/:5401-5409; InterpreterDispatch
  Descriptor interface-descriptors-x64-inl.h:382-386). Consequence: the
  transport is DORMANT inside interpreted/baseline frames; JIT frames preserve
  it (allocator-excluded); builtins preserve it (after the scratch-site moves
  below); CEntry preserves it via the existing kOldSP wrapper (:4081-4174,
  arm64 analogue x23 builtins-arm64.cc:4409 — no change needed).
- Preservation skeleton EXISTS: JSEntry pushes r12 at :370, pops at :536.
- NO reseed exclusion needed: x64 JSEntry never reseeds callee-saves (no
  analogue of arm64's builtins-arm64.cc:980-997).
- code-generator-x64.cc: ZERO r12 hits; no kCopyCandidates on x64 (arm64-only)
  → checklist step 7 = N/A.
- regexp x64: r12 is push/backup/restore around matches
  (regexp-macro-assembler-x64.cc:43-44/:349/:1337/:1358/:1581/:1588) — no move
  needed (unlike arm64's input_end x25→x19).

Divergence hazard (dormant transport) — the ONLY execution-field consumers
reachable while dormant (whitelist execution-state.h:110-130):
- builtins-x64.cc:4232 — CEntry WRITES kCFunction via AsMemOperand on every
  runtime call from a handler → would write through the bytecode-array base
  (heap corruption). DECISION: keep kCFunction root-relative on x64 under the
  flag (exclude from the reroute; profiling-only field, safe degradation;
  documented deviation from arm64).
- builtins-x64.cc:4101 — kIsOnCentralStackFlag READ, reachable via
  interpreted-JS→wasm chains inheriting the dormant base (kOldSPRegister would
  carry the bytecode array as "old SP"). Implementation step: gate the
  central-stack path under green OR narrow the reroute predicate for this
  field — decide with evidence, document the choice.
- Not reachable while dormant: kHandler push/pop (:486/:493 — JSEntry boundary,
  armed region), kCEntryFP/kJSEntrySP (:411/:501-508 — boundary), fast-C-call
  slots (:4767-4787 — not execution fields), kExecutionMode read (:5035 — not
  whitelisted).
- GC safety: r12 is pushed at JSEntry like r13/r14 (:370); a stack-parked
  cage-outside base has arm64 precedent (builtins-arm64.cc:986-987).
- Fast-C-call: CallCFunction uses only kScratchRegister+rbp
  (macro-assembler-x64.cc:4760-4794) — no conflict; the sole exception is
  CallApiFunctionAndReturn (edit site 9 below).

Complete flag-ON edit-site list (the implementation scope):
1. register-x64.h:31-42 — ALLOC_R12(R) macro pair (mirror register-arm64.h
   :33-49); ALIAS_REGISTER(kExecutionStateRegister, r12) near :296-323 (mirror
   :536). kInterpreterBytecodeArrayRegister STAYS r12.
2. macro-assembler-x64.h:513-516 — AsMemOperand execution-field reroute
   (mirror macro-assembler-arm64-inl.h:40-60) with kCFunction excluded
   (root-relative) + the kIsOnCentralStackFlag predicate decision.
3. builtins-x64.cc:399-407 region — JSEntry arming from the 7th-arg STACK slot
   (E2) after entry-frame build; skeleton at :370/:536.
4. builtins-x64.cc:691-695 — RunMicrotasks trampoline arm from kCArgRegs[2].
5. builtins-x64.cc:4180+ — CEntry preserve (InitializeRootRegister(bool)
   analogue, macro-assembler-x64.h:672-679; reconcile arch-neutral caller
   code-generator.cc:338-339 + linkage.h:71/:256-258); kOldSP wrapper unchanged;
   hazard sites :4101/:4232 per the divergence analysis.
6. builtins-x64.cc:1566/:2436-2440/:2519/:2703-2705 — move r12 builtin-local
   scratch to caller-saved (4 sites).
7. liftoff-assembler-defs.h:34-35 — drop r12 from kLiftoffAssemblerGpCacheRegs
   under the flag (9 remain; count is dynamic — liftoff-compiler.cc:1115
   .Count(), liftoff-register.h:123 .last()=r15 unaffected; ia32 runs on 5;
   arm64 precedent is a plain drop, no substitute); :41 — move
   kLiftoffFrameSetupFunctionReg out of r12 (constraints: dest ∉
   kGpParamRegisters per assert liftoff-assembler-x64-inl.h:203-206, ∉
   {r15,rsi,r13,r14,rbp} per defs:158-161; update builtins-x64.cc:3190-3202 +
   liftoff-assembler-x64-inl.h:209-211).
8. baseline-assembler-x64-inl.h:25 — drop r12 from the baseline mini-allocator
   scratch list (:43).
9. macro-assembler-x64.cc:5002/:5020-5026/:5073-5085 — CallApiFunctionAndReturn:
   spill/restore incoming r12 (clobbers with NO restore today; arm64 had free
   x19 — macro-assembler-arm64.cc:4916; callers builtins-x64.cc:4640/:4815).
10. macro-assembler-x64{.h,-inl.h,.cc} — InitializeExecutionStateRegister +
    Load/StoreExecutionField (mirror macro-assembler-arm64-inl.h:1211-1278,
    macro-assembler-arm64.cc:2157-2180); serial fast path = root-relative TLT
    offset add (byte-identical when the flag is OFF); kIsGreenThread bit branch
    (globals.h:2576-2592); arming = PURE LOAD, never CallCFunction (invariant
    3).
11. NO edits: reseed exclusion (no x64 analogue), regexp (wrapper-safe), copy
    candidates (arm64-only), deoptimizer.cc:1321-1329/:1729-1737 (arch-neutral
    — compiles once the alias exists).
12. features.gypi:568-570 x64 gate STAYS OFF (X5's job). Flag-OFF x64 builds
    must be byte-identical via the ALLOC-macro pattern.
13. Risk/verify items: backend tolerance of r12 as a NON-allocatable descriptor
    register (interface-descriptors-x64-inl.h:382-386,
    interface-descriptors-inl.h:468-471 — kRootRegister is the fixed-descriptor
    precedent); wasm kGpParamRegisters membership check for the frame-setup
    destination; residual literal-r12 scratch audit across builtins (the 13
    builtins-x64.cc hits are the complete literal set per the audit grep).

Main-agent spot-checks at HEAD f24ab954b51 (audit trusted, verified):
register-x64.h:31-42 allocatable list ✓ (rbx :33, r12 :41); builtins-x64.cc:370
pushq(r12) ✓; no GreenJSEntry symbol in src/builtins ✓ (arm64 arming lives in
flag-ON regions builtins-arm64.cc:688/:980/:4510 — x64 mirrors inside its own
flag-ON regions); zero V8_ENABLE_GREEN_WORKER_EXECUTION_STATE hits in any x64
.cc file ✓ (surface is arch-neutral C++ + arm64-only pre-X2, as expected).

## Addendum 2 — X2 as-built: r12 reserved as the x64 execution-state transport (2026-12-09)

Landed on `feature/green-threads` (base HEAD 821b043c0a6). 8 files, +423/−7, every
change under `#ifdef V8_ENABLE_GREEN_WORKER_EXECUTION_STATE` (explicit per-site
`#ifdef`, not constexpr substitution) so flag-OFF x64 builds are byte-identical to
upstream. `tools/v8_gypfiles/features.gypi` x64 gate untouched (X5's job). The
arch-neutral C++ infra (execution.cc 7th-arg, execution-state.h, PerIsolateThreadData,
isolate.cc, deoptimizer.cc re-arm) was already present and needed no change.

### Per-site as-built outcomes (binding list 1–13, Addendum 1)

1. **register-x64.h** — `ALLOC_R12(V)` macro pair (empty under the flag / `V(r12)`
   otherwise) inserted before `ALWAYS_ALLOCATABLE_GENERAL_REGISTERS`; only that list's
   `V(r12)` → `ALLOC_R12(V)` (the `GENERAL_REGISTERS` list at :26 keeps `V(r12)` — it is
   the literal-register list, not the allocator pool). `constexpr Register
   kExecutionStateRegister = r12;` under the flag after the kPtrComprCageBaseRegister
   block. x64 has NO `ALIAS_REGISTER` macro (grep: zero hits) — the spec's wording is
   shorthand; a plain `constexpr` matches the `kRootRegister` style.
   `kInterpreterBytecodeArrayRegister` stays r12 (the dormancy source).
2. **macro-assembler-x64.h** — `#include "src/execution/execution-state.h"` under the
   flag (sorted position; include is cycle-free — pulls only isolate-data.h +
   thread-local-top.h). `AsMemOperand` reroute returns BEFORE the
   `DCHECK(root_array_available())` (rerouted operands are r12-relative, need no root
   array), mirroring arm64-inl.h:40-60 ordering, with `&& id !=
   IsolateFieldId::kCFunction` (kCFunction stays root-relative — see Deviations).
   `InitializeRootRegister(bool arm_execution_state = true)` as an `#ifdef/#else` dual
   inline (ON: arms via `InitializeExecutionStateRegister()` after the cage load; OFF:
   byte-identical upstream signature — no default arg in the OFF build, so the mangled
   name is unchanged). Declarations for `InitializeExecutionStateRegister`,
   `LoadExecutionField`, `StoreExecutionField`, `LoadExecutionFieldAddress`.
3. **builtins-x64.cc JSEntry arm** — inserted at **:410**, i.e. AFTER the
   `NoRootArrayScope` closes (:408) and BEFORE the first execution-field access
   (`AsMemOperand(kCEntryFP)` at :451). A 3-branch mirror of builtins-arm64.cc:688-711:
   `kRunMicrotasksTrampoline` → `movq(kExecutionStateRegister, kCArgRegs[2])`;
   `kJSEntryTrampoline`/`kJSConstructEntryTrampoline` → `movq` from the 7th-arg stack
   slot (SysV `[rbp+16]`, Win `[rbp+64]`); **else → `InitializeExecutionStateRegister()`**
   (arm64's defensive fallback, mirrored faithfully — NOT `UNREACHABLE`). r12 is pushed
   in the prologue (:370) and popped at the epilogue (:575), so the arm overwrites the
   incoming callee-save only for this JS invocation.
4. **RunMicrotasks arm** — the `kCArgRegs[2]` branch lives inside
   `Generate_JSEntryVariant` (which dispatches all three `entry_trampoline` values;
   callers :547/:551/:556). See Reconciliations.
5. **builtins-x64.cc CEntry** — central-stack path gated (option (a), see Deviations):
   the `namespace { kOldSPRegister = r12; SwitchTo/SwitchFromTheCentralStackIfNeeded }`
   block is wrapped `#if !defined(V8_ENABLE_GREEN_WORKER_EXECUTION_STATE)` (:4165–4263),
   and both call sites (`SwitchToTheCentralStackIfNeeded` :4340, `SwitchFrom…` :4394) +
   `kR12SpillSlot` are gated `#if V8_ENABLE_WEBASSEMBLY && !defined(…)`. The frame-layout
   constant `kSwitchToTheCentralStackSlots` is KEPT so the exit-frame size is unchanged.
   x64 CEntry never calls `InitializeRootRegister` (r13 + r12 are structurally reserved →
   armed by inheritance); `InitializeRootRegister(bool)` was still added for arch-neutral
   parity (code-generator.cc:338-339 calls the no-arg form → default `true` → arms).
6. **builtins-x64.cc scratch moves** (4 sites, each `#ifdef/#else` so the flag-OFF line
   is byte-identical): `Generate_InterpreterPushArgsThenFastConstructFunction` push-args
   scratch r12→**r9** (r11 is taken by `argc_without_receiver`; r9 free in the live
   range); `Generate_CallOrConstructVarargs` shift-args 6th-arg + copy-loop `value`
   r12→**r11** (r9 live as `current`); `Generate_CallOrConstructForwardVarargs` shift-args
   5th-arg r12→**r11** (r15 stays scratch2; r9 is the live first-free-slot pointer);
   `Generate_PushBoundArguments` bound-arg value r12→**r11** (live set rax/rbx/rcx/r10/r8).
7. **liftoff-assembler-defs.h** — `kLiftoffAssemblerGpCacheRegs` drops r12 under the flag
   (9 remain: `{rax,rcx,rdx,rbx,rsi,rdi,r8,r9,r15}`); `kLiftoffFrameSetupFunctionReg`
   r12→**r8**. r8 satisfies every constraint: it is in the cache list, NOT a wasm GP param
   reg `{rsi,rax,rdx,rcx,rbx,r9}` (liftoff-assembler-x64-inl.h:202-206 static_assert), not
   a scratch reg (r10/r11), and ≠ rsi/r13/r14 (defs.h:158-162 asserts). `kMaxGpRegCode`
   (= `…last().code()`, liftoff-register.h:123) is unaffected — r15 stays last in both
   lists. **frame-constants-x64.h** `WasmDebugBreakFrameConstants::kPushedGpRegs` synced
   (drops r12 under the flag) — WasmDebugBreak pushes/pops exactly the Liftoff GP cache
   regs, so the two lists must agree (coupling is by comment convention,
   frame-constants-x64.h:112-114, not a static_assert).
8. **baseline-assembler-x64-inl.h** — `kScratchRegisters[]` drops r12 under the flag
   (`{r8,r9,r11,r15}`). Every `AcquireScratch` site in baseline/x64 takes at most a few
   per (possibly nested) scope, well under the 4-register pool.
9. **macro-assembler-x64.cc CallApiFunctionAndReturn** — incoming r12 spilled with
   `pushq(r12)` + `AllocateStackSpace(kSystemPointerSize)` (net −16, preserves 16-byte
   alignment across `call(function_address)`) before the HandleScope block; restored with
   `addq(rsp, Immediate(kSystemPointerSize))` THEN `popq(r12)` (LIFO: addq skips the alloc
   slot, popq reads the pushed value) after `bind(&leave_exit_frame)`. The spill point is
   verified: `prev_next_address_reg = r12` is only *declared* there (no codegen); the first
   clobber is after the spill. Normal + delete paths both arrive at the restore with
   rsp = −16; the exception path (TailCallRuntime) bypasses it — the unwinder resets rsp to
   the JS handler SP, discarding the transient bytes. arm64 got this for free (x19/x20/w21
   for HandleScope, macro-assembler-arm64.cc:4916-4918, leaving x25 untouched); x64 has no
   free callee-save (rbx caller-held, r13/r14 root/cage), so r12 must be explicitly spilled.
10. **macro-assembler-x64.cc** — `kGreenExecutionModeBit = 2` (file-scope static
    constexpr, mirrors arm64-inl.h:1240) + `InitializeExecutionStateRegister()` + the three
    execution-field accessors, inserted after `StoreRootRelative` in one `#ifdef` block.
    `InitializeExecutionStateRegister`: `leaq(kExecutionStateRegister, Operand(kRootRegister,
    IsolateData::GetOffset(kThreadLocalTop)))`, then `movb(kScratchRegister,
    AsMemOperand(kExecutionMode))` + `testb(…, 1 << kGreenExecutionModeBit)` +
    `j(zero, &done)` + `movq(kExecutionStateRegister, AsMemOperand(kExecutionStateBase))` +
    `bind(&done)`. `movb(Register, Operand)` (assembler-x64.cc:1938-1948) emits MOV r8,r/m8
    with 32-bit REX → loads into r10d zero-extending; the low byte is the mode byte and the
    bit-2 test is correct regardless of upper bits. r10 (kScratchRegister) is safe at the
    only caller (codegen prologue, no live r10). `LoadExecutionField`/`StoreExecutionField`/
    `LoadExecutionFieldAddress` mirror macro-assembler-arm64.cc:2157-2180 (the x64 Operand
    takes `int32_t`, so `LoadExecutionFieldAddress` adds an explicit `static_cast<int32_t>`).
    **Zero generated-code callers** — an explicit per-worker API-parity surface (the caller
    opts in); documented, not dead code to remove.
11. **NO edits (verified)** — reseed exclusion (x64 JSEntry never reseeds callee-saves),
    regexp x64 (r12 is push/backup/restore around matches, wrapper-safe), copy candidates
    (arm64-only — code-generator-x64.cc has ZERO r12 refs), deoptimizer.cc re-arm
    (arch-neutral, compiles once the alias exists), features.gypi (site 12).
12. **features.gypi x64 gate STAYS OFF** — `tools/v8_gypfiles/features.gypi:565-570`
    untouched (the `-D` emit is gated `v8_target_arch=="arm64"`; flipping it is X5).
    Flag-OFF x64 byte-identity is via the `ALLOC_R12` macro pattern + per-site `#ifdef/#else`.
13. **Tests + risk/verify** — `green-thread-tests.cc` gains
    `X64Test.ExecutionStateRegisterReservation` (under `#if V8_TARGET_ARCH_X64`) with
    namespace-scope `static_assert`s: `kExecutionStateRegister.code() == r12.code()` +
    r12 absent from `ALWAYS_ALLOCATABLE_GENERAL_REGISTERS` under the flag / present without;
    and `ExecutionState::FieldOffset(id) == IsolateData::GetOffset(id) −
    GetOffset(kThreadLocalTop)` baking for the 7 whitelisted fields NOT already pinned by
    execution-state.h's header asserts (kCFunction, kPendingHandler{Context,Entrypoint,
    ConstantPool,FP,SP}, kNumFramesAbovePendingHandler), each cross-checked against
    `offsetof(ThreadLocalTop, member)`. docker x64 is compile-only, so `static_assert` (not
    `EXPECT`) is the real check. The r12 literal audit is complete: grep across
    codegen/x64, baseline/x64, wasm/baseline/x64, interpreter/x64, builtins/x64 leaves only
    the flag-OFF `#else` branches.

### Deviations & reconciliations from the binding site list

- **kCFunction stays root-relative (spec-mandated deviation, Addendum 1 :233-237/:258).**
  `AsMemOperand` reroute excludes `kCFunction`. The CEntry write `movq(AsMemOperand
  (kCFunction), rbx)` (builtins-x64.cc:4319) therefore stays root-relative even when r12 is
  dormant — a dormant-r12 write through CEntry would corrupt the bytecode array. kCFunction
  is profiling-only, so root-relative is a safe degradation. arm64 reroutes it; x64 does not.
- **kIsOnCentralStackFlag — option (a): gate the central-stack path under green.** The
  `kIsOnCentralStackFlag` READ (builtins-x64.cc:4187) sits inside
  `SwitchToTheCentralStackIfNeeded`, which uses r12 (`kOldSPRegister`) as the saved-SP
  holder / switch flag. Under the flag r12 can be DORMANT when an interpreted-JS→wasm chain
  reaches CEntry, so `kOldSPRegister` would carry the bytecode array as "old SP". Chosen
  resolution (a): compile the whole central-stack namespace out under the flag
  (:4165–4263) + gate both call sites; KEEP `kSwitchToTheCentralStackSlots` so the exit-frame
  size is unchanged (its sole reader, the gated `cmpb`, is compiled out). The field stays in
  the whitelist (harmless — no ungated reader). Residual: wasm+JSPI runtime calls under green
  x64 flag-ON lose the runtime-call stack switch (unexercised by the conduit suite).
- **Win 7th-arg offset = `[rbp+64]`.** frame-constants-x64.h:66-68 documents
  `kArgcOffset = 6*kSystemPointerSize` (48) / `kArgvOffset = 7*…` (56) as "Stack offsets for
  arguments passed to JSEntry" (Win) ⟹ the 7th arg (execution_state_base) is `[rbp+64]` on
  Win, `[rbp+16]` on SysV (retaddr then arg7). execution.cc confirms: Call/Construct 7-arg
  signature :410-419 passes `isolate->CurrentExecutionStateBase()` as arg 7 (:457-459);
  RunMicrotasks 3-arg :472-479 passes it as arg 3 (:496-498). `kCArgRegs[2]` is the 3rd arg
  on both ABIs (Win {rcx,rdx,r8,r9} register-x64.h:116; SysV {rdi,rsi,rdx,rcx,r8,r9} :126).
- **Site 4 reconciliation — the arm is in the variant, not :691-695.** The spec's
  "builtins-x64.cc:691-695 — RunMicrotasks trampoline arm from kCArgRegs[2]" points at
  `Generate_RunMicrotasksTrampoline` (:731), which is a *different* builtin (it reads
  `kCArgRegs[1]` → queue reg and tail-calls kRunMicrotasks). The x64 arming for ALL three
  entry types lives in `Generate_JSEntryVariant` (the `entry_trampoline ==
  kRunMicrotasksTrampoline` branch), mirroring arm64 where the arm is in the JSEntry variant
  (builtins-arm64.cc:688-711), not in a separate trampoline. Functionally equivalent; the
  spec line ref was a location shorthand.
- **Site 3 arm placement — :410, not the ":399-407 region".** The defensive else-branch
  calls `InitializeExecutionStateRegister()`, whose fallback reads
  `AsMemOperand(kExecutionMode/kExecutionStateBase)` — NOT whitelisted → root-relative →
  `DCHECK(root_array_available())`. Inside the `NoRootArrayScope` (closes :408) that DCHECK
  would fire. Placing the arm AFTER the scope closes (:410) is safe for both branches; the
  main arm path (pure `movq`) works in either position and the reachable paths are identical.
  The spec's ":399-407 region" is read as "after root init", which :410 satisfies.
- **Load/StoreExecutionField are zero-caller.** They are an explicit per-worker accessor
  surface (mirroring arm64) that generated code does not yet call; kept for API parity and
  future callers, documented as such (not stubs).

### Dormancy gap — the key X2 finding (residual risk, LATENT)

The `AsMemOperand` reroute is **field-granular and context-blind**: with the flag ON, every
whitelisted field (except kCFunction) is r12-relative at EVERY use site, regardless of
whether r12 currently holds an `ExecutionState*` (armed) or the interpreter bytecode-array
base (dormant — `kInterpreterBytecodeArrayRegister`, Addendum 1 :214-219). The two sites
Addendum 1 explicitly flagged are mitigated (kCFunction excluded; central-stack gated). The
following whitelisted-field consumers remain rerouted and are **NOT context-guarded**, so an
interpreted-JS→wasm→runtime-call chain that reaches them while r12 is dormant would read /
write through the bytecode-array base:

- **EnterExitFrame / LeaveExitFrame** (macro-assembler-x64.cc — MacroAssembler methods, not
  builtins): `:4696` kCEntryFP + `:4697` kContext (Enter), `:4721`/`:4723` kContext +
  `:4727` kCEntryFP (Leave). Called from the ungated `Generate_CEntry` (:4314/:4410) and the
  CallApiCallback/CallApiAccessor exit-frame paths.
- **Generate_CEntry pending-handler / exception path** (builtins-x64.cc): `:4404` kException,
  `:4437` kNumFramesAbovePendingHandler, `:4444-4446` kPendingHandler{Context,SP,FP},
  `:4457` kCEntryFP, `:4460` kPendingHandlerEntrypoint.
- Further consumers in the deopt / debug-break / exception-epilogue regions
  (builtins-x64.cc `Generate_DeoptimizationEntry` :4950, `Generate_DumpFrame` :5195,
  `Generate_DeoptimizationEntry_LazyAfterFastCall` :5375) — debug/deopt paths, same class.

kHandler (macro-assembler-x64.cc:3949/:3952/:3957) is **not** part of the gap: its only
callers are the JSEntry boundary (armed region).

**Why this is LATENT, not a live x64 bug:** the x64 feature gate is OFF until X5
(features.gypi :565-570), X2 verification is compile-only, and the conduit suite runs on
arm64 (where the same field-granular reroute exists and passes 30/30 — the suite does not
exercise an interpreted-JS→wasm→runtime-call→exception chain with a dormant transport
register). No x64 flag-ON runtime path is enabled today.

**Resolution options:** a field-granular predicate cannot exclude these without also
excluding JSEntry's armed-region uses of the *same* fields (kCEntryFP/kContext are written
by EnterExitFrame in both armed and dormant contexts), so a per-field carve-out is not
sound. The principled fix is **topology-dependent**: under Design A (own-heap Node isolates,
AGENTS.md green-spawn requirement 3) the transport register is never dormant — each body has
its own armed `ExecutionState*` for the frame's life — so the gap dissolves. Until Design A
lands, the gap is a documented residual for X5/X6 (enabling + runtime-hardening) to close,
either by arming r12 at the CEntry/exit-frame boundary or by a context predicate keyed on the
green execution-state mode.

### Verification (X2, 2026-12-09)

- **arm64 build**: `ninja -C out/Release node -j20` → `[51/51] LINK node, POSTBUILDS`;
  zero `error:`/`FAILED:`/`ninja: build stopped` (log `/tmp/gt_x2_build.log`). The shared
  header consumers (liftoff-assembler.o, deoptimizer.o, code-generator.o, builtins-arm64.o)
  recompiled through the arm64 preprocessor — the x64-branch edits are preprocessor-skipped,
  so arm64 is unaffected. No zombie nodes.
- **conduit acceptance**: `tests/green-threads-conduit/conduit_acceptance.sh` → **ALL_GREEN,
  30/30 harnesses rc=0** (log `/tmp/gt_x2_acceptance.log`).
- **setTimeout repro**: `/tmp/gt_settimeout_repro.js` → `REPRO_DONE`, **rc=0 in both modes**
  (default parallel + `GT_SHARED_HEAP=1` serial); no 15s watchdog wedge; no zombie nodes.
- **x64 force-compile** (docker `node-x64-build:latest`, linux/amd64 under QEMU): the touched
  TUs re-invoked from `ninja -t compdb cxx` with `-DV8_ENABLE_GREEN_THREADS
  -DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE` force-added (the flags are OFF on x64 until X5, so
  a normal compile would skip every `#ifdef` path), `-fsyntax-only` (compiler-side TUs — clang
  type-checks the Assembler instruction-stream construction but never executes codegen, so
  syntax-only exercises the identical C++/template/static_assert/`#ifdef` checking a full `-c`
  would). Targets: builtins-x64.cc, macro-assembler-x64.cc, code-generator-x64.cc,
  liftoff-compiler.cc, baseline-compiler.cc, liftoff-assembler.cc. **Result: 6/6 TUs compile
  clean with the green defines** (log `/tmp/gt_x2_x64_verify.log`). code-generator-x64.cc's
  `v8_compiler_for_mksnapshot_source_set` entry first failed on a missing
  `absl/numeric/int128.h` include — that source-set's standalone compdb command lacks
  `-I…/deps/v8/third_party/abseil-cpp` (the normal build supplies it via a config; the header
  exists in-tree). Adding the include made BOTH code-generator-x64.cc source-sets compile — an
  environmental include-path artifact, flag-independent, unrelated to X2 (the `v8_compiler`
  source-set compiled clean throughout, proving the r12/macro-assembler changes type-check in
  that TU).
- **flag-OFF identity**: the `ALLOC_R12` macro + per-site `#ifdef/#else` keep flag-OFF x64
  byte-identical to upstream (no default arg in the OFF `InitializeRootRegister` → mangled
  name unchanged).

## Open items

- Register choice: RESOLVED — r12 (Addendum 1).
- **X2 (r12 reservation): LANDED** (Addendum 2, 2026-12-09) — compile-verified on x64,
  arm64 regression green. Residual for X5/X6: the dormancy gap (Addendum 2) — the ungated
  EnterExitFrame/LeaveExitFrame + CEntry pending-handler execution-field consumers — closes
  under Design A or by arming r12 at the exit-frame boundary; LATENT until the x64 gate flips.
- X5 (features.gypi x64 gate flip) and X6 (runtime hardening) remain; the x64 `-D` emit is
  still gated `v8_target_arch=="arm64"` (features.gypi:565-570).
- macOS x64: out of scope (port plan :14-16). (a) is arch-pure, so it would work if
  macOS x64 ever enters scope.
- Design-A migration (own-heap isolates) remains the main green-threads arc per
  AGENTS.md; when it lands, the transport reservation becomes removable (decision 2) and the
  dormancy gap dissolves (Addendum 2).
