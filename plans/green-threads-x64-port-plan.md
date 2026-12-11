# Green-Threads x64 (AMD64) Port Plan

Status: PLANNED (2026-12-08). User direction: "x64 is in scope — plan it and
find a way to verify build in an AMD64 docker container."

## Goal & scope

Make the green-threads feature (`v8_enable_green_threads` +
`v8_enable_green_worker_execution_state`) build, link, and pass the
verification matrix on **x86_64 Linux** (servers/CI target).

Open scope decisions (ask user before X5):

- x64 **macOS** (Intel Macs): same codegen family, but the TLS mechanism and
  page/stack conventions differ — include or drop?
- Windows x64: **out of scope** unless directed (PE/COFF asm conventions).

## Baseline — what is ARM64-only today (verified from source, 2026-12-08)

| Layer | Evidence |
|---|---|
| Context-switch asm | `deps/v8/src/execution/green-thread-asm.cc` 100% inside `#if V8_TARGET_ARCH_ARM64` (:10-152); saves x0-x17/x29/sp/x30/q0-q31/FPSR/FPCR into a 696-byte spill buffer (`green_thread_save_registers_arm64` / `..._restore_registers_arm64`, extern "C") |
| x25 execution-state transport | Hooks only in ARM64 codegen: `register-arm64.h` :39/:530 (ALLOC_X25 pulls x25 out of the allocatable list when the flag is ON), `macro-assembler-arm64.h` :232/:240/:1102, `macro-assembler-arm64.cc`, `builtins-arm64.cc`, `code-generator-arm64.cc`, `liftoff-assembler-defs.h` :91, `regexp-macro-assembler-arm64.h`. **Zero hits in `codegen/x64/` or `builtins/x64/`** |
| Trampoline plumbing | `execution.cc` trampolines "arm x25 from x6" — x6 is arm64's C-call arg-7 slot (comment at execution.cc ~:449-494); x64 SysV passes arg 7 on the stack — no direct equivalent |
| Unguarded callers → **x64 link failure** | `green-thread-scheduler.cc:225` (Yield), `:400` (park window), `green-thread-cow.cc:497` (PublishGCRootsForCollector) call `green_thread_save_registers_arm64` with no arch `#if`; the symbol exists only under the ARM64 guard |
| Build flags | Unconditional: `common.gypi:93` (`v8_enable_green_threads%': 1`), `:102` (`v8_enable_green_worker_execution_state%': 1`); mirrored `tools/v8_gypfiles/features.gypi:334/:341`, defines emitted at `:560/:563` — no arch gating anywhere |
| Stack constants | `green-thread-scheduler.cc:29`: 16KB page constant (ARM64 default on macOS) |
| Docs | CEO.md / plan docs / READMEs never mention x64 — scope was never documented |

Already portable (zero work): `src/green_threads.cc` (no arch guards at all),
`src/api/environment.cc:788` hook (JS-level TryCatch exception carry),
`lib/green_threads.js`, spawn/conduit/MessagePort machinery, scheduler/CoW
logic minus the asm calls + page constant, CoW provenance machinery (JS-object
level), and **all 25 acceptance gates + stress harnesses (pure JS)**.
The arch-neutral `#ifdef` seams in `execution.cc` (:410/:450/:472/:489),
`isolate.h` (12 sites), `deoptimizer.cc` (:1321/:1729) already exist — an x64
implementation plugs into them.

Docker environment (measured 2026-12-08, this machine):

- Docker server 29.5.2; `--platform linux/amd64` containers run (`uname -m` =
  x86_64) under **QEMU emulation ≈ 6.75× slower** than arm64 (5M-iteration
  shell loop: 27s amd64 vs 4s arm64). Rosetta is not enabled.
- Docker VM: **2 CPUs / 3.8GB RAM** → full-build impractical (est. 20+ h at
  -j2, OOM risk on V8 codegen TUs). Probe-only path.
- Tracked tree = **0.62GB** (`git archive HEAD` staging); `deps/v8/out` (7.5G)
  and `deps/v8.stock34.bak` (235M) are git-ignored.

## Phases

### X0 — Arch-gating baseline (x64 configures, builds, links; feature cleanly OFF) — **SHIPPED**

- Gate both green flags to ARM64 in `features.gypi`/`common.gypi` until the
  port lands (x64 gets a clean "feature off" build instead of a link error).
- Guard the unguarded ARM64-symbol callers (scheduler :225/:400, cow :497)
  behind `V8_TARGET_ARCH_ARM64` or the X3 arch abstraction.
- Sweep arch-neutral files for other unconditional ARM64 references.
- Exit: x64 full build links on native CI; docker probe compile checks green.
- Effort: small (~1 day). **This is the prerequisite for any x64 iteration.**

### X1 — x64 context-switch asm (`green-thread-asm-x64`)

- Port save/restore to the SysV x64 layout: caller-saved rax/rcx/rdx/rsi/rdi/
  r8-r11, callee-saved rbx/rbp/r12-r15/rsp, plus the vector/flag set V8's x64
  calling convention actually uses (ARM64 saves q0-q31 because its CC leans on
  NEON; x64 spills GPRs — determine the live set from the arm64 mask semantics
  `kGreenRegMaskRoot/Cage/Bytecode/Dispatch` and map them to x64 registers:
  root = r13, cage base per V8 x64 pointer-compression convention — verify,
  bytecode/dispatch per x64 codegen).
- Entry trampoline: replace "arm x25 from x6 (arg 7)" with the x64 equivalent
  of passing the ExecutionState pointer into the green entry (arg-7-on-stack
  read, or the X2 transport choice).
- Effort: medium (2-4 days incl. asm debugging).

### X2 — Execution-state transport for x64 (the hard half — spike first)

Decision space (must be settled by a small spike before codegen work):

- **(a) Dedicated register** — mirror the ARM64 x25 design (steal an
  allocatable GP register via a register-x64.h analogue of ALLOC_X25;
  root-relative mirror loads). Costs register pressure; proven concept on
  arm64.
- **(b) TLS slot** — green workers are OS threads, so an fs-relative TLS slot
  per thread works on Linux x64; the running worker writes its own block
  pointer, codegen loads `fs:[slot]`. No register stolen. macOS x64 TLS
  mechanism must be verified (open item).
- **(c) Isolate-root offset** — each green worker runs on its own own-heap
  isolate (r13 already per-worker); hang the ExecutionState pointer at a
  fixed offset off the isolate root and make codegen's thread_local_top()/
  execution_state() accesses root-relative to the *worker's* root. Needs a
  careful answer for the shared-heap/serial-mode case where one OS thread's
  root points at the embedding isolate while a worker's state must be routed
  (this is exactly the case x25 solves on arm64 — "mirror-load (root-relative
  Ldr) is correct, written by the running worker only", per the build
  playbooks).

Constraints (from the campaign playbooks — these bound any choice):

- No x25-mirror-clobber analogue: the transport must be written **only by the
  running worker**; concurrent scopes must not clobber a shared mirror
  (the M2Probe lesson: take the worker scope inside the mutator lock).
- Forced-GC / `execution_state_base_` mirror races: the arm64 fix took
  `worker_scope` inside the mutator lock — the x64 design must preserve that
  invariant.

Codegen hooks mirroring the ARM64 set once the mechanism is chosen:
`register-x64.h` (if register-stealing), `macro-assembler-x64` (arm/read
helpers ≈ macro-assembler-arm64.h :232/:240/:1102), `code-generator-x64` +
`builtins-x64` (thread_local_top()/execution_state() routing),
`liftoff-assembler-defs.h:91` hook support, `regexp-macro-assembler-x64`
(parity audit), `deoptimizer.cc` :1321/:1729 seams, `execution.cc`
:410-489 trampoline seams.

- Effort: large (1-2 weeks incl. spike + codegen).

### X3 — Scheduler/CoW arch parity

- Page/stack constants: 16KB ARM64/macOS → x64 Linux (4KB pages; stack-size
  strategy) at `green-thread-scheduler.cc:29`.
- Arch-abstract the asm interface (small `GreenThreadAsm` save/restore seam)
  replacing the direct `_arm64` calls (scheduler :225/:400, cow :497), or
  arch-gated duplicates.
- Effort: small-medium (2-3 days).

### X4 — Node-side parity audit

- `src/green_threads.cc`: verify pool/isolate-setup/env behavior is
  arch-neutral (it has no arch guards today); guard only if needed.
- `src/api/environment.cc:788`, `src/node.cc` banner: JS-level, portable —
  verify on x64.
- Effort: small (~1 day).

### X5 — Build-system gating, final state

- Flags ON for both arches in `common.gypi`/`features.gypi`; remove the X0
  ARM64-only gating. Resolve the x64-macOS scope question first.

### X6 — Verification matrix on x64 (native CI)

- `ubuntu-latest` (native x64, 4 cores/16GB): full build + acceptance 25/25 +
  p0 + concurrency/closure/starter + stress2 + real-http.
- Heavy config: 8×150×4 needs 12+ cores — scale to 4×150×4 on standard
  runners or use a larger runner. Disclose the scaling.
- **Expect new race classes**: every arm64 crash class we chased (x25-mirror
  clobber, CoW SIGSEGV, prime-window UAF) was timing-dependent; the x64
  matrix is a campaign, not a checkbox.
- Effort: 1-2 weeks running/triaging, overlapping X phases as gates land.

## Verification harness (built with this plan)

- `tools/green-threads-x64/Dockerfile` — ubuntu 24.04 + clang 18/lld/g++/
  binutils/python3/ninja-build/git, `--platform linux/amd64`.
- `tools/green-threads-x64/docker-probe.sh` — stages the tracked tree via
  `git archive HEAD` (0.62GB) into `~/dev/node-v26-x64build`, builds the
  image, then inside the container: `configure.py --ninja` (x64 host
  detection), compiles the green-thread TUs, and runs nm symbol checks that
  establish the baseline (asm object defines no `green_thread_*` symbols on
  x64; scheduler/cow objects reference them UNDEFINED → link failure certain).
  Idempotent: config.gypi + out/ persist in the staging dir for iteration.
- `.github/workflows/x64-build-verify.yml` — native x64 full build + smoke
  (`workflow_dispatch`; trigger from the Actions tab on the working branch).
  Add a push trigger once X0 lands so every push re-verifies natively.
- Optional (user action): Docker Desktop → Settings → General → enable
  **Rosetta** for x86_64 emulation, and Settings → Resources → raise to
  8 CPU / 16GB. That would make a docker full-build plausible (~2-4 h);
  without it, docker stays probe-only and CI owns full builds.

### Baseline probe results (docker, QEMU)

**Probe v1 (pre-X0) established the compile-failure baseline.** green-thread-
scheduler.o / green-thread-cow.o / green-thread-execution.o failed on `std::deque`
(green-thread-scheduler.h omitted `<deque>`/`<mutex>`/`<condition_variable>` — macOS
libc++ supplied them transitively, Linux libstdc++ does not), and the scheduler TU
additionally hit a `MAP_TYPE` collision (Linux `bits/mman-linux.h:46` `#define
MAP_TYPE 0x0f` vs the torque `instance-type.h:178` enum). green-thread-asm.o
compiled as a no-op on x64 (100% `#if V8_TARGET_ARCH_ARM64`) and defined no
`green_thread_*` symbols. The predicted final-LINK failure (undefined
`green_thread_save_registers_arm64` from scheduler/cow) was real but masked by
these earlier compile errors.

**Probe v2 (post-X0): `PROBE_FAILS=0`** (log `/tmp/x64_x0_probe_v2_20261208_230118.log`):

- **[b] GREEN_TARGETS_ABSENT_GOOD** — no green-thread targets in the x64 ninja graph.
- **[c] 0 green defines across 3321 ccdb entries** — `V8_ENABLE_GREEN_THREADS` /
  `V8_ENABLE_GREEN_WORKER_EXECUTION_STATE` absent from every x64 compile line
  (arch-gating proven at the graph level).
- **[d] non-green TUs compile defines-OFF**: map.cc, external-reference.cc,
  feedback-vector.cc — OK (syntax-only).
- **[e] all 7 green TUs compile on x64 with force-added defines** (representative TU
  `../../deps/v8/src/execution/arguments.cc` + `-DV8_ENABLE_GREEN_THREADS
  -DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE`): green-thread-asm/thread/cow/execution/
  scheduler/processor + heap-ref-table.cc — OK. The portability fixes (deque/mutex/
  condition_variable includes, `#undef MAP_TYPE`, `#if V8_TARGET_ARCH_ARM64` caller
  guards) hold on x64.
- **[f] nm baseline**: 7/7 objects, no undefined `green_thread_(save|restore)_registers_arm64`
  refs — the predicted link failure is resolved.

**X0 SHIPPED.** x64 now configures + compiles with the feature cleanly OFF: green
sources are excluded from the x64 graph, and the green TUs still compile under
force-added defines. The remaining path to a native x64 *link* is X1 (x64
context-switch asm) + X2 (execution-state transport); until those land, x64 is
"feature off," which is the intended X0 exit state.

### X1 — x64 context-switch asm (`green-thread-asm-x64`) — SHIPPED (compile-verified)

X1 ports the register-spill machinery to x64. Key architectural finding that
shaped the port: green scheduling does **not** switch stacks via a saved-context
trampoline — `GreenScheduler::Yield` re-enters the next thread's entry function
by direct recursive C call (green-thread-scheduler.cc:271-276), and the green
body runs on the worker's own stack. The ARM64 `green_thread_save_registers_arm64`
is therefore a **publish-for-scan** spill, not a context switch: it writes the
worker's live registers into the GT's 696-byte `regs_` buffer so the GC root
visitor and CoW redirect pass (`HeapRefTable::RedirectWordsLocked`,
`GreenThreadCow::PublishGCRootsForCollector`) can see and rewrite heap pointers
the parked worker still holds. The ARM64 `restore` function is never called in
production (the dead path is not ported — a true switch seam is X2/X3 design
work). X1 mirrors exactly this contract for x64.

**What landed (this commit):**

- `green-thread-asm.cc`: new `#elif V8_TARGET_ARCH_X64` branch defining
  `green_thread_save_registers_x64(uint8_t* dst)` — a SAVE-only SysV spill inside
  the shared `kGreenRegsSize = 696` buffer:
  - `[0..127]` 16 GPR slots, **argument registers first** (rdi, rsi, rdx, rcx,
    r8, r9), then rax, rbx, rbp, r12, r13 (`kRootRegister`), r14
    (`kPtrComprCageBaseRegister` under pointer compression), r15, r10, r11, rsp.
    The first four slots hold the SysV argument registers, mirroring the ARM64
    x0-x3 layout so a `register_mask = 0b1111` stamp scans argument-register
    slots identically on both arches — `RedirectWordsLocked` treats the mask
    bits as SLOT selectors (slot i scanned when bit i set; mask==0 scans all).
  - `[128..383]` xmm0-xmm15 (`movups`) — the baseline x64 vector set; upper
    ymm/zmm state cannot hold tagged heap pointers (V8 x64 keeps them in GPRs),
    so the low 128 bits are the full root-visibility surface.
  - `[384..391]` mxcsr (4B) + 4B reserved zero — the FP control/status analogue
    of ARM64 FPSR/FPCR.
  - `[392..695]` zero-filled (38 quadwords via `rep stosq`) — the mask==0
    whole-buffer scan must never read uninitialized bytes.
- Five seams wired with `#elif V8_TARGET_ARCH_X64` (ARM64 path untouched):
  scheduler decl guard (:34), `Yield` save+mask stamp (:236), `Block` save+mask
  stamp (:417); cow decl guard (:82), `PublishGCRootsForCollector` save+mask
  stamp (:496). The three `#else` (non-ARM64/x64) comments updated to note X1
  landed ARM64+x64 and the feature stays OFF elsewhere until X5.
- `green-thread-tests.cc`: `TEST(X64Test, SaveFillsBufferAndZeroesTail)` mirrors
  the ARM64 `NeonSaveFillsBuffer` contract (poison buffer → save → assert tail
  zero-filled, pad zero, rsp in stack range, GPR/xmm/MXCSR areas written).
  Compiles to an empty (trivially-passing) test on arm64 via the `#if X64` guard.
- `tools/green-threads-x64/docker-probe.sh`: header comment updated from the X0
  "no green_thread_* symbols on x64" baseline to the X1 state (asm object now
  DEFINES `green_thread_save_registers_x64`; scheduler/cow x64 seams resolve
  against it).

**Verification (local, compile-level):**

- **Cross-compile + disassembly** (`clang++ -std=c++20 -ffreestanding
  -target x86_64-linux-gnu`): the extracted save function compiles clean for
  x86_64 and `objdump -d` confirms the exact layout above (rdi@0 ... rsp@0x78=120,
  xmm0@0x80=128 ... xmm15@0x170=368, stmxcsr@0x180=384, pad@0x184, `rep stosq`
  tail from 0x188=392 with rcx=0x26=38). This caught and fixed a real bug: the
  `rep stosq` `+c` output operand was initially bound to a `constexpr` count
  ("invalid lvalue in asm output") — fixed to a mutable `uintptr_t count`
  lvalue so the compiler can write back the decremented rcx.
- **arm64 regression build**: incremental `ninja -C out/Release node -j20`
  recompiles the three edited green TUs through the (unchanged) ARM64 preprocessor
  path and relinks — confirms no arm64 breakage from the `#elif` additions.
- **docker x64 probe**: compiles the green TUs under real linux/amd64 with the
  x64 preprocessor path active and nm-verifies `green_thread_save_registers_x64`
  is now DEFINED (the X0 baseline's "no x64 green symbols" is superseded).

**Known limitation (shared with ARM64, harmless):** the save fn's `dst` operand
is compiler-allocated (`"r"(dst)`), so it can land in one of the saved GPRs;
that one slot then captures `dst` instead of the live register value. This is
inert to correctness: `dst` points at the GT's inline `regs_` array (a C++
object field), never a V8 heap object, so `RedirectWordsLocked`'s exact-match
redirect can never fire on it; and at the C++ Yield/PublishGCRoots boundary the
live register holds the caller's frame state, not a V8 root the scanner needs
(the primary root mechanism is the green-stack scan over `stack_limit()/
stack_top()`). The ARM64 save has the identical property. Not "fixed" — deviating
would create an arm64/x64 asymmetry for zero GC-correctness gain.

**What X1 does NOT cover (deferred, by design):**

- **Entry trampoline / x25 analogue**: the plan's X1 bullet "replace arm x25
  from x6 with the x64 equivalent" is gated on the **X2 execution-state
  transport decision** (dedicated register vs TLS slot vs isolate-root offset).
  Without that choice there is no register/mechanism to arm, so the trampoline
  lands with X2, not X1. The ARM64 x25 arm lives in builtins-arm64.cc:689-707
  (JS entry) and the codegen hooks in macro-assembler-arm64-inl.h:44-56; the x64
  equivalents (register-x64.h, macro-assembler-x64, code-generator-x64,
  builtins-x64) are X2 scope.
- **Runtime x64 verification**: the asm cannot execute on this arm64 host; real
  x64 runtime behavior needs native CI (`.github/workflows/x64-build-verify.yml`,
  requires a push) or the Dell x64 box. The docker probe is compile+symbol only
  (QEMU runtime is ~7x slow and probe-scoped).
- **X3 scheduler/CoW arch parity** (page/stack constants at
  green-thread-scheduler.cc:29, the `GreenThreadAsm` abstraction seam) and
  **X5 build-system gating** (flip the ARM64-only feature gate ON for x64) remain
  separate phases. Until X5, x64 stays "feature off" — the X1 asm is present and
  compiles but is not linked into a shipping x64 node yet.

**X1 status: SHIPPED at the compile/symbol level.** The x64 register-spill asm
exists, compiles for x86_64 with the exact designed layout, and the seams are
wired; native x64 runtime verification is deferred to CI/X5/X6 per the plan's
phasing.

### X3 — Scheduler/CoW arch parity — SHIPPED (compile-verified)

X3 closes the two remaining x64 gaps in the scheduler/CoW layer: the page-size
constant that the green-stack guard depends on, and the historical verification
gap where no green TU had ever been compiled for x64.

**Plan-discrepancy correction (found while anchoring the work):** the plan
baseline above claimed a "16KB page constant" at `green-thread-scheduler.cc:29`.
That is a misreading — `git blame` (constant introduced 470ce153774) shows
`kGreenThreadPageSize` has been **4096** since the original commit; "16KB"
appeared only in the ARM64 comment ("ARM64 default on macOS: 16KB. We use 4KB
which is the minimum supported on most platforms"). No value change was ever
needed: 4096 is the exact system page size on **every** x86-64 platform
(Linux, and Intel macOS — 4KB pages everywhere on x86-64), so the guard
`mprotect(stack_base, kGreenThreadPageSize, PROT_NONE)` covers exactly the
first mapping page and `usable_base = stack_base + page` stays page-aligned
(and, via the `% 16` invariant, SysV 16-byte-alignment-safe).

**What landed (this commit — two files):**

- `green-thread-scheduler.cc` (:47-66): `kGreenThreadPageSize` becomes an
  explicit arch-gated constant — `#if V8_TARGET_ARCH_ARM64` keeps the original
  comment + 4096 **byte-identical** (the diff is purely additive, +17/-0),
  `#elif V8_TARGET_ARCH_X64` keeps 4096 with the x64 rationale comment and a
  `static_assert(kGreenThreadPageSize % 16 == 0, ...)` pinning the SysV
  call-boundary alignment contract, `#else` keeps 4096 for future arches.
  Sole consumer is `CreateThread` (:140-171: mmap sizing, guard mprotect,
  `usable_base` offset) — grep-verified no other consumer.
- `green-thread-tests.cc` (:33-43): **latent x64-only compile collision
  found and fixed by this phase's verification work** — glibc on x86-64
  defines `MAP_TYPE` (the mmap type mask, `0x0f`,
  `bits/mman-linux.h:46`) which collides with V8's torque-generated
  `MAP_TYPE` instance type: the test includes `<sys/mman.h>` before the
  object headers, so the enum expansion at `instance-type.h:178` saw the
  macro instead of the identifier ("expected identifier" + a cascading
  `FIRST_NONSTRING_TYPE` static-assert failure). The tests only use
  `MAP_PRIVATE`/`MAP_ANONYMOUS`/`MAP_FAILED`, never `MAP_TYPE`, so the fix is
  a guarded `#undef` right after the include. Not defined on arm64 Linux or
  macOS (verified: macOS `cc -E -dM` → 0 hits) — the block is a no-op there,
  arm64 preprocessed output unchanged. The file is in no node graph on either
  arch (V8-only `v8_green_thread_tests` target, `BUILD.gn` :8317), so the
  node binaries are untouched by this change.

- No other code change. The optional `GreenThreadAsm` consolidation was
  **skipped by decision**: the X1 `#elif` seams (scheduler decl guard :34-39,
  Yield :248, Block :441; cow decl :82-86, PublishGCRootsForCollector :505)
  are clear and arch-local; collapsing them into one abstraction is a
  refactor with no x64-parity value while the feature is OFF outside arm64.

**Verification-gap closure — every green TU compiled on x64:** the X1 entry
noted the docker probe could not compile green TUs on x64 because the X0 gate
keeps them out of the ninja graph until X5. X3 closes that gap without
flipping the gate: the x64 compdb row for `deps/v8/src/execution/arguments.cc`
(same directory, same include graph, same defines family — harvested from
`out/Release` compdb, 3321 rows) is reused with each green source substituted,
`-DV8_ENABLE_GREEN_THREADS -DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE` forced
ON, and `-fsyntax-only` applied. All 8 TUs (the 7 canonical green sources
from `BUILD.gn` :6801-6811 plus the V8-only gtest target's
`green-thread-tests.cc`) compiled with **0 errors**:

| TU | RC | errors |
|----|----|--------|
| green-thread-asm.cc | 0 | 0 |
| green-thread.cc | 0 | 0 |
| green-thread-cow.cc | 0 | 0 |
| green-thread-execution.cc | 0 | 0 |
| green-thread-scheduler.cc | 0 | 0 |
| green-processor.cc | 0 | 0 |
| heap-ref-table.cc | 0 | 0 |
| green-thread-tests.cc | 0 | 0 |

(Full command lines + output teed to `/tmp/gt_x3_x64_<tu>.log`; script
`~/dev/node-v26-x64build/x3_verify.sh`, docker `node-x64-build:latest`,
`--platform linux/amd64`.)

**Staging methodology note (reusable for X5/X6):** the x64 staging tree is
built from the git-tracked file set (`git ls-files | tar`), which silently
omits untracked nested DEPS checkouts. `green-thread-tests.cc` needs
`deps/v8/third_party/googletest/src/googletest/` — only `gtest_prod.h` is
git-tracked there; the rest of the gtest checkout is untracked nested content
and had to be rsync'd into staging separately. Any future x64 verification
that compiles gtest-dependent TUs must repeat that copy.

**Flag-OFF x64 byte-identity (the X5 gate stays OFF):** spot-checked three
ways — (1) the x64 compdb contains **0** green sources and **0**
`V8_ENABLE_GREEN*` defines across all 3321 rows; (2) the three gates are
untouched and arm64-gated: `features.gypi` :565-570 (define emit),
`v8.gyp` :1121-1125 (source scrape), `node.gyp` :975-980 (node green
cluster); (3) the only graph-relevant code change (`green-thread-scheduler.cc`)
is inside a green TU absent from the x64 graph, and the second changed file
(`green-thread-tests.cc`) is in no node graph at all — flag-OFF x64 object
code is unchanged from X0/X2.

**Arm64 regression:** full `ninja -C out/Release node -j20` rebuild after the
scheduler edit — 0 errors, `[15/20] LINK node_mksnapshot` + `[20/20] LINK node`
(mksnapshot relinked via `libv8_base_without_compiler.a`); conduit acceptance
suite **ALL_GREEN 30/30** (`SUITE_RC=0`, incl. the X7.6 green-timers gate);
X2 repro (`/tmp/gt_settimeout_repro.js`: setTimeout/setInterval bodies) rc=0
in **both** default and `GT_SHARED_HEAP=1` modes, zombie-clean. The test-file
fix needs no rebuild: `green-thread-tests.cc` is compiled by no node graph on
any arch.

**Discrepancies + latent findings documented (NOT fixed — behavior changes on
arm64 are forbidden under the byte-identity constraint):**

1. **macOS arm64 guard-page rounding (latent, proven):** `PAGESIZE` is 16384
   on macOS arm64; `mprotect(base, 4096, PROT_NONE)` **rounds up to 16KB**,
   so `usable_base = base + 4096` lands *inside* the PROT_NONE region (probe:
   `/tmp/gt_x3_mprotect_probe.c` — child reading `base+4096` killed by
   signal). This would crash the `CreateThread` path on macOS arm64 **if it
   were ever used** — but production never calls it: `CreateGreenThread`
   (`src/green_threads.cc` :8402, comment :8391-8396) explicitly does not
   mmap a stack; bodies run on the worker's own OS stack via recursive Yield
   entry. Fixing it changes arm64 behavior → out of X3 scope; flagged for
   X4/X5.
2. **`FreeGreenThreadLocalStorage` guard-page leak (latent, cross-arch):**
   `InitStack` overwrites `set_stack(stack_base)` with `stack_ = usable_base`
   (`green-thread.cc` :92-100), so the destructor's munmap (:82 → :102) frees
   from `usable_base` and leaks the guard page `[stack_base, stack_base+4KB)`
   per freed GT. Production GTs never call `InitStack` (`stack_` stays
   `kNullAddress` → no munmap), so it is dormant; pre-existing, both arches.
3. **`green-thread-tests.cc` is not in the node graph** (V8-only
   `v8_green_thread_tests` target, `BUILD.gn` :8317) — it is compile-verified
   here via the harvest method, but it will not run in any node CI until the
   V8-side target is wired (X6 concern). The MAP_TYPE collision above was
   exactly such a latent gap: invisible to every node build, fatal on first
   x64 compile.

**Deviations from plan:** none material — the "arch-abstract the asm interface
or arch-gated duplicates" option resolved to *keep the X1 `#elif` seams*
(see above); the plan's 16KB premise corrected (see above).

**X3 status: SHIPPED at the compile-verification level.** Native x64 runtime
verification remains deferred to X5 (gate flip) + X6 (native CI matrix), per
the plan's phasing.

### X4.5 / X5-prep — node-side green TU x64 compile verification — SHIPPED (findings fixed)

X3 compile-verified only V8's 8 green TUs (`deps/v8/src/execution`). The three NODE-side
green TUs — `src/green_threads.cc` (11,656 lines), `src/green_conduit_endpoint.cc`
(1,734), `src/green_threads_gc.cc` (289) — had never been compiled by an x64 front end:
`node.gyp:975` gates them arm64-only, so they are absent from the x64 ninja graph.
X5-prep extended X3's compdb-harvest technique to them (their rows cannot be re-invoked —
they do not exist in the graph — so rows were MERGED instead): NODE row `src/node.cc`
(node_lib) ∪ V8 row `deps/v8/src/execution/arguments.cc` (v8_base_without_compiler) ∪
the arch-neutral subset of the `node.gyp:975` green-block defines ∪ forced
`-DV8_ENABLE_GREEN_THREADS -DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE`, with
`-ferror-limit=0 -fsyntax-only`, under docker `node-x64-build:latest --platform
linux/amd64` (QEMU), 3321-row compdb, two passes (FAITHFUL = exact harvested flags;
DIAG adds `-Wno-error` suppressions purely to classify hard errors vs promotions).

**Findings (as reported, X5-prep):**

1. **F1 — hard type error (platform-specific; fails under any flags):**
   `src/green_threads.cc:948` (in `EmbRpcReqWaitFailDiag`) cast `pthread_self()` to
   `const void*` for the `thread=%p` field (:939). glibc `pthread_t` is `unsigned long`
   (scalar); macOS `pthread_t` is a pointer — the cast compiled only on macOS.
2. **F2/F3 — `-Werror=unused-result` (91 sites):** `green_threads.cc` 83 (43 `Set`,
   19 `Reject` incl. the `Local<Resolver>::New(...)->Reject` chain at :8205, 13
   `Resolve`, 7 `Call` incl. the `ToLocal` bool at :2473, 1 `unique_lock::try_lock`
   `[[nodiscard]]` at :10286) + `green_conduit_endpoint.cc` 8 (2 `Call`, 5 `Reject`,
   1 `Resolve`). The V8 API carries `V8_WARN_UNUSED_RESULT`
   (`deps/v8/include/v8config.h:676`); the flag comes from `node.gyp:1025`
   (`suppress_all_error_on_warn=="false"` — the default configuration) and is present
   in the x64 graph.
3. **F4 — `-Werror=ctad-maybe-unsupported` (4 instantiation contexts):**
   `deps/v8/src/heap/cppgc/heap-object-header.h:357` `std::atomic_ref(...)` CTAD —
   libstdc++ 13's `atomic_ref` lacks a deduction guide; libc++ (macOS) is clean
   (verified). Flag from `node.gypi:33` (`clang==1`, BOTH graphs). V8's own targets
   lack the flag, so only node-side TUs pulling the `isolate.h`/`heap.h` → cppgc chain
   trip it (`green_threads_gc.cc` is the only one of the three).
4. **Observation (warning-only, both platforms):** 19× `-Wmacro-redefined` — node
   `src/util.h` `CHECK`/`UNREACHABLE`/`DCHECK_*` vs `deps/v8/src/base/logging.h`
   redefinitions inside green_threads.cc's include graph; last-one-wins semantics.
   Residual include-hygiene campaign (not fixed here).

**try_lock verdict (:10286):** NOT a concurrency bug — the surrounding loop is
`while (!mutator.owns_lock()) { ...; sleep 250us; mutator.try_lock(); }`: the loop
condition re-validates ownership every iteration, so a failed attempt simply sleeps and
retries; no code path proceeds as if the lock were held after a failed attempt. Fixed by
explicit consumption (`[[maybe_unused]] bool`) + comment; behavior unchanged.

**Fixes (as built, X4.5 — ZERO behavior change; `.Check()`/`.FromJust()`/`.ToLocalChecked()` never used):**

- F1: `thread=%p` → `thread=%#llx`, argument →
  `static_cast<unsigned long long>(reinterpret_cast<uintptr_t>(pthread_self()))` —
  `reinterpret_cast<uintptr_t>` works from both the macOS pointer-typed `pthread_t` and
  the Linux scalar; the format specifier matches the argument type exactly on both
  platforms (no `-Wformat` risk either side).
- F2/F3 Maybe<bool> sites (81): append `.FromMaybe(false)` — the file's own established
  idiom (`green_threads.cc:5501/:5799/:5910`); `Maybe<bool>::FromMaybe` is pure
  (`deps/v8/include/v8-maybe.h:108-110`).
- F2/F3 MaybeLocal sites (8 `Function::Call`): append
  `.FromMaybe(v8::Local<v8::Value>())` — pure (`deps/v8/include/v8-local-handle.h:779-781`);
  all 8 are fire-and-forget calls under `TryCatch`/`HasCaught()` guards (errors flow
  through the TryCatch, not the Maybe).
- :2473 (`ToLocal` bool — `ToLocal` itself carries `V8_WARN_UNUSED_RESULT`,
  `v8-local-handle.h:760`): consumed into `[[maybe_unused]] bool sub_ret_ok` — the
  documented best-effort failure signal is the empty `sub_ret` itself, which the adjacent
  comment already pins.
- :10286: explicit consumption + comment (verdict above).
- F4: explicit template argument `std::atomic_ref<uint16_t>(...)` — a no-op on
  libc++/macOS; the only `atomic_ref` CTAD site in `deps/v8` (grep count 1).

**Document-only residuals (X5 prerequisites / future campaigns):**

1. `node.gyp:1004-1006` hardcodes `V8_TARGET_ARCH_ARM64` / `V8_HAVE_TARGET_OS` /
   `V8_TARGET_OS_MACOS` in the green block — X5's gate flip MUST make these
   arch-conditional (the x64 block needs `V8_TARGET_ARCH_X64`/`V8_TARGET_OS_LINUX`, or
   drops them in favor of V8's own arch detection).
2. **Mac graph anomaly:** `-Werror=unused-result` is ABSENT from the Dec-4 mac ninja
   graph (`out/Release/obj/libnode.ninja` cflags) although mac `config.gypi` says
   `suppress_all_error_on_warn: "false"` and the `node.gyp:1025` condition has existed
   since 2025-01 (`e6f1ddf33fc`); `build.ninja` has no gyp-regenerate rule, and the mac
   green `.o` files are dated Dec 1 — PREDATING `5405ee1e1e8` (Dec 4) which introduced
   the flagged lines — so mac never compiled current sources under this flag. A fresh mac
   reconfigure would very likely activate the flag on arm64 too → the X4.5 fixes protect
   BOTH platforms. Recommended: mac reconfigure test at X5 time (full rebuild; out of
   scope here).
3. **Semantics upgrade = separate future campaign:** many of the 91 sites are
   best-effort paths where Node's own idiom (`.Check()`, `src/env.cc:1805`) would upgrade
   ignored failures to fatal — deliberately NOT done here (zero-behavior-change
   constraint; a new crash class needs its own campaign + tests).
4. `-Wmacro-redefined` ×19 include-hygiene campaign (finding 4).

**Verification (X4.5 as built, 2026-12-09):**
 - x64 faithful re-verify (exact X5-prep `CMD:` lines, NO diag suppressions, docker
   `--platform linux/amd64`, fixed files md5-matched into staging): **RC=0 / 0 errors on
   ALL THREE TUs** — `X45_NODE_TU_VERIFY fails=0` (`/tmp/gt_x45_x64_verify.log`, per-TU
   `/tmp/gt_x45_x64_<tu>.log`; retained warnings are pre-existing classes only:
   green_threads 50, conduit 6 deprecated, gc 0).
 - arm64 build: `ninja -C out/Release node -j20` → **`[1088/1088] LINK node, POSTBUILDS`**,
   0 `error:` (`/tmp/gt_x45_build.log`); all three green TUs recompiled fresh
   (`obj/src/libnode.green_*.o`) + `heap-object-header.o` rebuilt — the mac graph builds
   the fixed sources for the first time.
 - Suite: `tests/green-threads-conduit/conduit_acceptance.sh` → **ALL_GREEN 30/30**, rc=0
   (`/tmp/gt_x45_acceptance.log`).
 - `/tmp/gt_settimeout_repro.js`: **rc=0 in BOTH modes** (default + `GT_SHARED_HEAP=1`).
 - Zombie-clean before/after every run; tree limited to the five intended files until commit.

### X5 — Build-system gate flip: ARM64 + x64-LINUX — SHIPPED (2026-12-09)

**What flipped (all three gates, one shape):** `(arch=="arm64" or (arch=="x64" and OS=="linux")) and v8_enable_green_threads == 1`

| Gate | File (pre-X5 line) | Pre-X5 condition | Post-X5 condition |
|---|---|---|---|
| V8 feature defines | `tools/v8_gypfiles/features.gypi:565` + `:568` | `v8_enable_green_*==1 and v8_target_arch=="arm64"` | `v8_enable_green_*==1 and (v8_target_arch=="arm64" or (v8_target_arch=="x64" and OS=="linux"))` |
| V8 green-source scrape | `tools/v8_gypfiles/v8.gyp:1121` | same arm64 clause | same extended clause |
| node-side green block | `node.gyp:975` | `target_arch=="arm64" and v8_enable_green_threads == 1` | `(target_arch=="arm64" or (target_arch=="x64" and OS=="linux")) and v8_enable_green_threads == 1` |

**Scope decision — x64-macOS stays OFF.** The risk register flagged "x64 macOS TLS
mechanism unverified → scope decision needed at X5". Decision: the gate requires
`OS=="linux"` for x64, so x64-macOS builds the feature cleanly OFF. The x64 CI
runner is `ubuntu-latest` (`.github/workflows/x64-build-verify.yml:16`), so CI
coverage is unaffected. Any other arch/OS combination stays OFF (X0 behavior).

**Define decision (node.gyp green block split).** The pre-X5 block hardcoded
`V8_TARGET_ARCH_ARM64` / `V8_HAVE_TARGET_OS` / `V8_TARGET_OS_MACOS` (X4.5 residual
#1 — the flip MUST make these arch-conditional). As built:

- **Shared block** (under the extended gate): the three sources + the ~21 feature
  defines (…ending `V8_GYP_BUILD`) + `include_dirs` — arch-neutral, applies to
  arm64 and x64-linux alike.
- **Separate arm64-only block**: re-adds the historical trio
  (`V8_TARGET_ARCH_ARM64`/`V8_HAVE_TARGET_OS`/`V8_TARGET_OS_MACOS`) so arm64
  compile lines stay **byte-identical** to pre-X5.
- **x64-linux carries NO explicit arch/OS defines.** v8config.h supplies them by
  host detection: `deps/v8/include/v8config.h:915-945` (`__x86_64__` →
  `V8_TARGET_ARCH_X64` when none is set externally) and `:216-258` (no
  `V8_HAVE_TARGET_OS` → host-OS fallback, `__linux__` → `V8_TARGET_OS_LINUX`).
  Hardcoding the ARM64 trio on x64 would compile x64 TUs against ARM64 layout
  assumptions — the defines must come from the toolchain/host, not the block.

**X0 link-completeness defect resolved by this flip (X4 audit).** With the gate
open on x64-linux, `src/green_threads.cc` compiles → the definitions for
`_register_green_threads` / `GreenForegroundDrainGate` / `GreenForegroundDrainUnlock`
exist in the x64 graph; the reference sites need no gating.

**Verification — x64 docker (staged tree `~/dev/node-v26-x64build`, `git archive HEAD`
+ `/tmp/gt_x5_gate.diff` via `patch -p1`, PATCH_OK; `configure.py --ninja` in-docker
RC=0, clang-18.1.3-too-old warning only):**

- Graph checks (`x5_logs/graph_checks.log`): compdb rows **3331 = 3321 (X3-era) +
  exactly the 10 green TUs**; 10/10 green TUs present (3 node `src/green_*.cc` +
  7 V8 per `deps/v8/BUILD.gn:6803-6809`: green-thread-asm/-thread/-cow/-execution/-
  scheduler, green-processor, heap-ref-table); all 10 rows carry
  `-DV8_ENABLE_GREEN_THREADS` + `-DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE`;
  `rows_carrying_ARM64_define=0` across the WHOLE graph; all 7 V8 rows carry
  `-DV8_TARGET_ARCH_X64`; node green rows carry no explicit arch/OS defines.
  `X5_GRAPH_CHECKS fails=0`.
- Host-detection probe (`#include <v8config.h>` under the exact node green row
  flags): `probe_rc=0`; `V8_TARGET_ARCH_X64` + `V8_TARGET_OS_LINUX` +
  `V8_TARGET_ARCH_64_BIT` defined; `V8_HAVE_TARGET_OS`/`V8_TARGET_ARCH_ARM64`/
  `V8_TARGET_OS_MACOS` ABSENT → the drop-for-x64 decision is empirically confirmed.
- Dry-run `ninja -C out/Release -n node`: RC=0, 4756 steps / 3072 CXX; green CXX
  steps present for all 10; `[4756/4756] LINK node` present. The full x64 link is
  NOT run here — CI owns it (X6; ~20h under QEMU otherwise).
- **Real compile of all 10 green TUs** (exact graph `CMD:` lines from the
  regenerated x64 compdb, full compile to `.o`, docker QEMU): **10/10 RC=0,
  0 `error:` each** — `X5_REAL_COMPILE fails=0`, `REALCOMPILE_RC=0`
  (`x5_logs/realcompile_summary.log` + per-TU `x5_logs/gt_x5_realcompile_*.log`;
  3 node → `obj/src/libnode.green_*.o`, 7 V8 →
  `obj/deps/v8/src/execution/v8_base_without_compiler.green-*.o` +
  `heap-ref-table.o`). First-ever real (non-syntax-only) x64 object-code
  generation of the green cluster; the node.gyp host-detection comment is
  verified by this run.

**Verification — local arm64 (gated build after `rm -f out/Release/build.ninja &&
python3 configure.py --ninja`, RC=0):**

- **arm64 line identity:** `v8_base_without_compiler.ninja` is **byte-identical**
  (0 diff lines) pre/post reconfigure; in `libnode.ninja` the only diffs are (a) the
  three green build edges + their link-input list ORDER (gyp emits the restructured
  blocks later in the file — statement content identical) and (b) a python3
  interpreter path on 4 generated-source edges (homebrew python picked up by the
  fresh configure run — environment artifact, not X5). Full-statement identity
  check (`/tmp/gt_x5_v8_identity.py`): 7/7 V8 green build statements IDENTICAL,
  `V8_GREEN_IDENTITY fails=0`; the 3 node green compile lines byte-identical.
  `-t commands` spot-check: arm64 green rows still carry the trio
  (`V8_TARGET_ARCH_ARM64`/`V8_HAVE_TARGET_OS`/`V8_TARGET_OS_MACOS`).
- **Mac flag-mystery verdict:** `-Werror=unused-result` is ABSENT from the
  regenerated graph too (0 occurrences in `libnode.ninja` and
  `v8_base_without_compiler.ninja` before AND after the reconfigure, and 0
  across ALL `out/Release` ninja files), even though `config.gypi` says
  `suppress_all_error_on_warn: "false"` and the condition
  (`node.gyp:1043`, now) exists since 2025-01 (`e6f1ddf33fc`). The absence
  predates X5 (the pre-X5 snapshots show the same 0), so X5 neither caused nor
  changed it; root cause of the non-firing condition is NOT diagnosed here (a
  minimal standalone gyp probe also failed to fire the condition but did not
  inherit the full configure setup — inconclusive). Consequence: NO forced full
  libnode rebuild was needed for the flag, and the X4.5 fixes still protect
  both platforms (the flag fires in the x64 graph, where the 91+4 sites were
  fixed). Follow-up candidate: diagnose the condition's non-firing under the
  mac configure (separate campaign; does not gate X5/X6).
- **Build:** `ninja -C out/Release node -j20` → **`[1204/1204] LINK node, POSTBUILDS`**,
  0 `error:` (`/tmp/gt_x5_build.log`; fresh `out/Release/node`, 133.9M). Rebuild
  scope: the fresh configure re-ran 4 generated-source ACTION edges (python3
  interpreter path changed — homebrew `python@3.15` picked up by this run vs
  CommandLineTools `python3` in the Dec-4 graph), which regenerated
  torque/postmortem headers → a 1100-CXX cascade (NOT the full ~3300-edge graph):
  6/10 green TUs recompiled fresh (node `green_threads_gc`; V8
  green-thread/-cow/-execution/-scheduler + heap-ref-table), the other 4
  (`green_threads.o`, `green_conduit_endpoint.o`, `green-thread-asm.o`,
  `green-processor.o`) were already up to date with command lines proven
  identical — every green TU therefore has a valid object under the
  post-X5 graph.
- **Suite:** `tests/green-threads-conduit/conduit_acceptance.sh` → **ALL_GREEN
  30/30** (`30` `[ ok ]`, `0` FAIL), rc=0 (`/tmp/gt_x5_acceptance.log`).
- **Repro:** `/tmp/gt_settimeout_repro.js` **rc=0 in BOTH modes** (default +
  `GT_SHARED_HEAP=1`; `REPRO_DONE` in both logs — the `T4-queueMicrotask:
  REJECTED ReferenceError` line is the repro's own expected rejection-path
  output, not a failure): `/tmp/gt_x5_repro_serial.log`,
  `/tmp/gt_x5_repro_shared.log`. Zombie-clean before/after every `node` run.

### X7 — Bridge async stream events into the green body (cross-cutting, arch-independent)

Not an x64-port phase — it completes the green↔main boundary so a body can consume a
real `createReadStream` push-based (persistent/conduit topology only). Full design in
`plans/green-threads-x7-stream-bridge.md`. Key finding: the delivery spine already
exists (handler registration → emb wrapper → per-owner ordered inbox → fiber wake →
green invocation); the gap is main-side stream EMISSION + pause/resume credit + terminal
lifecycle + a thin driver. Phased X7.1–X7.4.

## Risk register

- Emulation timing distorts race gates → matrix runs on native CI only.
- x64 register pressure/ABI differences → new spill/clobber bug classes
  (the x25-mirror-clobber analogue).
- Pointer-compression cage-base convention differs x64 vs arm64 → the
  register-mask mapping in X1 must be verified against V8 x64 conventions,
  not copied.
- Transport decision (X2) gates all codegen work → spike first, decide with
  evidence.
- Docker VM RAM (3.8GB) OOMs V8 codegen TUs on full builds → probe-only.
- mksnapshot/snapshot generation under emulation is slow but works (x64
  binary via QEMU).
- x64 macOS TLS mechanism unverified → scope decision needed at X5. **(X5
  DECISION, shipped: the gate requires `OS=="linux"` for x64 — x64-macOS stays
  feature-OFF until its TLS mechanism is verified; the CI runner is
  ubuntu-latest, so CI coverage is unaffected.)**

## Commit chain

- This plan + harness: single chore commit (docs/plans + tools + workflow).
- X0..X6 each land as focused commits following the campaign pattern
  (code+docs with "(this commit)" self-refs, then hash-fix commit).
