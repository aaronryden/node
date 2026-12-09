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

## Open items

- Register choice: step-1 audit decides {rbx, r12}.
- macOS x64: out of scope (port plan :14-16). (a) is arch-pure, so it would work if
  macOS x64 ever enters scope.
- Design-A migration (own-heap isolates) remains the main green-threads arc per
  AGENTS.md; when it lands, the transport reservation becomes removable (decision 2).
