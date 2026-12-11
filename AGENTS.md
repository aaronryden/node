# AGENTS.md — node-v26 worktree (V8 + Node)

> Full engineering standards (code quality, testing, performance, review, execution
> contract) live in the shared file at `/Users/aryden/dev/AGENTS.md`. **Read that
> for all of that.** This file is the *actionable* layer for this checkout:
> where work happens (and where it never does), and the build/CPU discipline that
> keeps this machine from OOM-killing the session.

## Green spawn — the three non-negotiable requirements

These are governing constraints for all future green-threads work. Every design
decision must satisfy all three. If a change breaks one, it is wrong regardless of
how fast or clean it is.

1. **MUST have a message channel between native green `spawn` threads and the main
   Node event-loop thread.** Model it on `node:worker_threads` (`src/node_worker.cc`):
   a `MessagePort` per body, `MessagePort::Entangle`d to a port on the main-loop
   thread, and bridged through the **EventEmitter `postMessage` / `'message'`** pattern
   (structured clone, no shared memory). The main loop drives from the event loop;
   the body drives on its own OS thread. Backpressure, results, and conduit/streaming
   all flow over this port.

2. **MUST NOT split the surface into two paths.** There is exactly one mechanism for
   async parallel work: **native spawn**. "Conduit" / `__drive_persist` streaming is a
   *feature layered on top of native spawn* (backpressure via the port), never a second
   green-drive path. Unify on native spawn.

3. **Native spawn MUST be able to `require` any system lib** (`fs`, `http`, `os`,
   `crypto`, …) **and run async with suspend/resume on its own SEPARATE isolate.**
   Root cause being fixed: today green worker isolates are made with
   `Isolate::Allocate(embedding->GetGroup())` (green_threads.cc:1050/1115) — the
   `.GetGroup()` **shares the embedding heap**, so Node's native-module objects keep a
   **null native-context root** in the green isolate → the 8t GC traces it →
   `GetRootForNonJSReceiver` FATAL (the `require('fs')` crash). The fix is Node's own
   recipe, not a bridge: give each body an **own-heap** Node isolate +
   `SetIsolateUpForNode` + registered external references (src/node_worker.cc:180-195),
   which is why `node:worker_threads` require works. The cooperative green
   suspend/resume scheduler then runs *inside* that real Node isolate on its thread.

**Conduit / channel rides this bridge (not a second path).** Data plane + control plane are
both `postMessage`/`'message'` over the MessagePort: body chunk → `port.postMessage(chunk)` →
main loop → `res.write()`; `res.write()===false` → `port.postMessage({type:'pause'})` → green
scheduler parks the body fiber; res-drains → `port.postMessage({type:'drain'})` → green
scheduler reactivates the parked fiber; inbound `conn.read()` + abort/close likewise flow over
the port. Conduit is a thin streaming *layer on top of* native spawn's own-isolate body + port —
never a separate `__drive_persist` green-drive path.

**Consequence / guard rails (do not regress these):**
- The `GreenBridgeRequire` → `GreenEmbWrapValue` proxy-and-wrap path is a *patch*, not
  the design. Once an own-heap Node isolate is in place, native modules load natively
  and the bridge/wrap (and the separate `gtRead` async-read hack) become dead code —
  remove them so there is a single require path.
- A body that currently "settles through Node's loop and is not persisted"
  (green_threads.cc:4178) is the shared-heap symptom; the goal is the opposite — a
  persisted, own-isolate body that both `require`s native libs *and* resumes across
  ticks over the port.
- Design A (own-heap Node isolate + cooperative green scheduler + MessagePort bridge,
  conduit layered on top) is the agreed direction; design B (reuse raw `node:worker`)
  is only acceptable if we are willing to drop cooperative yield.

## Before you run anything — preflight gate

Check these **before** every shell / git / build / `node` command. If any fail,
fix it or stop and ask — do not proceed.

1. **Right tree, right branch.** `pwd` and `git rev-parse --show-toplevel` must
   both report `/Users/aryden/dev/node-v26`, and you must be on `feature/green-threads`:
   ```sh
   pwd
   git rev-parse --show-toplevel
   git branch --show-current   # expect: feature/green-threads
   ```
   If either path or the branch is wrong, you're in the wrong checkout or on `main`.
2. **No build already running.** Nothing `ninja` / `clang` / `cc1plus` compiling
   (rule 2 under Build discipline, below).
3. **No zombie `node`.** Nothing left hung from a previous repro/test
   (rule 4 under Build discipline, below).

## Where work happens (and where it never does)

Work for **both V8 and Node** happens **only** in this worktree:

- **Path:** `/Users/aryden/dev/node-v26`
- **Repo / branch:** the Node.js repo (`~/dev/node`), branch `feature/green-threads`.
- **V8 home:** `deps/v8/` — this one tree is the source of truth for V8 too. A
  change to V8 and its equivalent Node change live together here.
- **Shell default:** every shell / git / build command MUST carry
  `workdir: /Users/aryden/dev/node-v26`. The OpenCode session cwd may default
  elsewhere — always `cd` here first.

**Never do feature work in:**

- `/Users/aryden/dev/v8` — upstream V8 (read-only reference)
- `/Users/aryden/dev/v8-14.6` — a separate V8 worktree, not our branch
- the `~/dev/node` main worktree (`main` branch)

Reading any of those to cross-check a commit or API is fine; editing them is not.
(This list also appears in the shared file — it's kept *here* on purpose, because
this rule needs to sit right next to the build commands where the mistake happens.)

**Do NOT spin up a separate git worktree per step.** Everything is done and
committed in this single node-v26 worktree. Per-step discipline means: commit your
changes with a focused message before starting the next step; it does not mean
creating a new worktree. Use `git worktree` only for unrelated parallel branches.

## Build discipline (hard rule — memory/CPU safety)

This machine has ~30 cores. An unconstrained `ninja`/`clang` build spins up 30
compilers at once, exhausts RAM, and OOM-kills the session — it has before.
These rules apply to **every** build and process run.

1. **Cap parallelism to 20, always.** Every `ninja` MUST pass `-j20`:
   ```sh
   ninja -C out/Release node -j20
   ```
   Never `-j0`, never `-j` with no number, never `-j$(nproc)`. (`ulimit -p` limits
   CPU *time*, not concurrency — the only real lever is ninja's `-j`.)
2. **One build at a time.** Before starting a build, confirm nothing is compiling:
   ```sh
   ps -eo pid,args | grep -iE 'ninja|/clang|cc1plus' | grep -v grep
   ```
   If anything shows up, wait for it or `kill` it (`kill -9` only if genuinely
   stale) — never launch a second build over a running one.
3. **Capture output to a log, never through `head`/`grep`.** Pipe to `tee`:
   ```sh
   ninja -C out/Release node -j20 2>&1 | tee /tmp/build.log
   ```
   Closing the pipe with `head`/`grep` raises SIGPIPE upstream and kills ninja
   mid-build — it links fine but never finishes, leaving a stale binary. Afterward
   confirm the linker actually ran:
   ```sh
   grep -E 'error:|LINK node|ninja: build stopped' /tmp/build.log
   ```
   A log that ends at `2 warnings generated.` with no `LINK node` means ninja died
   before linking — rebuild.
4. **No zombie `node`.** A repro, the test runner, or a `GT_SHARED_HEAP=1` harness
   can hang (stuck green thread / deadlock) and leave a `node` burning cores
   silently. Before **and** after every `node` run:
   ```sh
   ps -eo pid,args | grep -E '[n]ode' | grep -v grep
   ```
   The `[n]ode` bracket matches `node` without matching the `grep` line. A stale
   `node` = kill it and find out *why* it hung before the next run — an unbounded,
   never-exiting process is a bug to diagnose, not something to rerun past.

5. **Batch edits around the full build (long feedback loop).** A full `node` rebuild
   here takes several minutes and is the *only* loop that exercises `deps/v8/` C++
   changes (like the green-thread isolate-slot redirect). Do not make a small change
   and wait for a build, then another small change and wait again — that trades
   minutes of wall-clock per edit. Instead:
   - **Make all the coding changes you can reason about up front**, across the files,
     then trigger **one** build. Fix everything you are confident about in that batch;
     iterate on what the build/test surfaces.
   - Only break the loop for a change whose compile-time shape you genuinely cannot
     predict (e.g. a new symbol you must confirm exists before writing more around it).
     Otherwise keep editing until the feature is coherent, then build once.
   - When the build finishes, run the **full** relevant test (serial gate first, then
     the parallel discriminator) rather than a single ad-hoc repro — the full build
     already paid its cost, so verify the whole surface in one shot.

#### GT feature flags are ON — never debug with them off

This fork targets **real green-thread OS-thread-pool parallelism**, so both V8 GT
feature flags are permanently enabled in the build:

- `v8_enable_green_threads` → `-DV8_ENABLE_GREEN_THREADS`
- `v8_enable_green_worker_execution_state` → `-DV8_ENABLE_GREEN_WORKER_EXECUTION_STATE`

The defaults live in `common.gypi` (declared there as `1`, the canonical scope for the
GYP variables) and are mirrored as `': 1` in `tools/v8_gypfiles/features.gypi` so the
value is resolvable inside that file's own `target_defaults` conditions (common.gypi
variables are *not* in features.gypi's scope). `features.gypi` emits the `-D` defines
from its `['v8_enable_green_...==1', { 'defines': [...] }]` conditions. Since X0 those
define-emission conditions (and the `v8.gyp` green-source scrape + the `node.gyp` green
block — all three gates) are arch-conditional: ARM64 everywhere, plus **x64-LINUX since
X5** (the x64 CI runner is ubuntu; x64-macOS stays OFF — its TLS mechanism is
unverified). On any other arch/OS combination the flags build cleanly OFF.

**Consequence for every edit and every test — read this before running anything:**

- **A flag change is a full-rebuild change, not an incremental one.** The flag gates
  `v8_gypfiles` `defines`, so after *any* flip or after changing these `.gypi` files
  you **must regenerate** the ninja files before building:
  ```sh
  # configure.py alone only writes config.gypi. Force a ninja regenerate:
  rm -f out/Release/build.ninja
  python3 configure.py --ninja        # NOT ./configure (defaults to -f make -> no build.ninja)
  ```
  Verify propagation *before* the multi-minute build — `compile_commands.json` is
  only refreshed on demand, so re-fetch it rather than trusting a stale copy:
  ```sh
  ninja -C out/Release -t compdb cxx > /tmp/ccdb.json
  grep -c V8_ENABLE_GREEN_WORKER_EXECUTION_STATE /tmp/ccdb.json   # expect many hits
  ```
  If it reads `0`, do not build a stale binary.
- **Never diagnose, test, or iterate with the flag OFF.** All green-thread debugging,
  benchmarking, and suite runs happen with the flags ON, against the real per-worker
  execution-state path. Turning them off to "make it compile faster" produces a binary
  whose behavior is irrelevant to the feature and wastes the build that follows.
- Enabling `V8_ENABLE_GREEN_WORKER_EXECUTION_STATE` arms x25 to the per-worker
  `ExecutionState` block and routes `thread_local_top()` / `execution_state()` there.
  It only activates under `is_green_thread_mode()`, which the green (shared-heap)
  isolate is set to at construction and which the serial-mode embedding isolate is
  flipped onto only for the pool run. A flag change therefore also forces the
  `mksnapshot` re-snapshot (generated code re-arms x25) — expect the full `node`
  rebuild, not a single `.cc` touch.


#### Build debugging conclusions (detailed post-mortems → `BUILD-DEBUG-PLAYBOOKS.md`)

Keep these conclusions inline; open `BUILD-DEBUG-PLAYBOOKS.md` only when the matching
build crash actually surfaces. The full step-by-step, lldb gotchas, and 40×40/60×60
regression data live there.

- **mksnapshot / header-driven size changes:** after any change that grows a layout
  constant (`external-reference.h`, or any added `EXTERNAL_REFERENCE_LIST` entry), rebuild
  with `make -j20` — never a manual relink alone (it desyncs stale `.o` files and corrupts
  `Isolate`/`IsolateGroup`). Detect stale objects by comparing header vs object mtime
  (`stat -f " %Sm  %N"`). New external references must also have a `FUNCTION_REFERENCE(...)`
  entry in `external-reference.cc`; and `graph-builder.cc` must emit a terminal
  `__ Unreachable()` for dropped branch successors.
- **Green-thread CoW crashes:** reproduce the child **in-process**, never grep the parent —
  a signal-killed `spawnSync` child returns `res.status === null` with empty stdout/stderr.
  Decisive fix: allocate the CoW `FixedDoubleArray` backing store in old space
  (`NewFixedDoubleArray(len, kOld)`); the young-alloc copy moves mid-heap → torn pointer.
  **Do NOT re-add** the `Heap::HandleGCRequest` deferral — it regressed 60×60.
- **Forced-GC `execution_state_base_` mirror race:** take `worker_scope` **inside** the
  mutator lock in `M2Probe` (`src/green_threads.cc`) — before it, concurrent scopes clobber
  the one shared mirror and arm x25 to the wrong block. **Do NOT** arm x25 via `CallCFunction`
  at JS entry (corrupts the entry frame, regressed serial to 100% SEGV); mirror-load
  (root-relative `Ldr`) is correct, written by the running worker only.
- **lldb crash debugging:** hold the signal (`--pass false`); batch needs `-o` for launch
  then `-k '<cmd>'` pairs (never a lone `-k`). The worker abort trace does not unwind — dump
  the **main** thread (`thread select 1` then `bt 90`).

## Why

We once spent effort chasing cross-worktree confusion — a change described as
"in v8" vs "in node-v26" when the two are separate checkouts of related code.
Keeping V8 and Node in one worktree makes the git diff sane and history linear.
The build rules exist because the 30-core box OOM-killed this session before.
