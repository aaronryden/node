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
- x64 macOS TLS mechanism unverified → scope decision needed at X5.

## Commit chain

- This plan + harness: single chore commit (docs/plans + tools + workflow).
- X0..X6 each land as focused commits following the campaign pattern
  (code+docs with "(this commit)" self-refs, then hash-fix commit).
