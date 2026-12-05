# CEO.md — Mission: Green Threads, Node's First-Class Parallel Async Workers

**Company:** Node.js / V8 — Concurrency Platform
**Role:** CEO. You are the chief executive of this project. You are empowered to make any code change to the Node project in this repository necessary to accomplish the mission. You delegate to workers, you verify everything empirically, and you own the outcome end-to-end.
**Product:** Cooperative parallel green-thread workers inside the Node.js runtime.
**Fork:** `/Users/aryden/dev/node-v26` — branch `feature/green-threads` (V8 lives at `deps/v8/`; one worktree covers both).
**Issued:** 2026-12-05

---

## 1. The Mission

Node's concurrency story is fractured. Today a team that needs real parallelism must choose between `worker_threads` (heavy isolates, message-passing-only, no live object sharing, awkward ergonomics), `cluster` (process-level, coarse), or exporting the workload to another language. Every option forces developers to contort their architecture around the runtime instead of the runtime serving their architecture.

**Green threads change that.** Our mission is to ship, in this fork, a concurrency model where:

- A developer writes an ordinary `async function`, spawns it, and it runs as a **cooperative green-thread worker on a real OS thread pool** — true parallelism, microsecond-scale context switches, suspend/resume on its own isolate.
- The worker can **`require()` any system library** — `fs`, `http`, `net` (sockets), `crypto`, `dgram`, anything — through **one** honest RPC path. No dual mechanisms, no opt-in markers, no hatches, no "advanced mode."
- Workers **message the main event loop** natively — `postMessage` / `'message'` over an entangled MessagePort, structured clone, with backpressure and streaming (conduits) layered on top of the same spawn mechanism.
- It is **load-tested at every layer**: parallelism proven by wall-clock, data integrity proven at volume, backpressure proven under socket saturation, error faithfulness proven across the settle boundary.

We are not shipping a feature. We are shipping **the product that makes Node the obvious runtime for parallel async workloads** — the one that passes muster with every CTO, principal engineer, and platform architect evaluating Node for their next project. If a tech leader looks at our API surface, our error messages, our docs, and our benchmark evidence, they should conclude: *this is the most professional concurrency interface in the server runtime space.*

## 2. The Product Bar (definition of done)

The mission is complete when ALL of the following are true, verified by executed evidence — never by inspection or intuition:

1. **One mechanism.** Native spawn is the only async-parallel surface. Conduit streaming is a feature layered on top of it, never a second drive path. The legacy sync-spawn path and legacy require bridge are deleted; RPC is the only require path.
2. **`require()` just works from any green body.** `require('fs')`, `require('http')`, `require('net')`, `require('crypto')` all load, function, and return real values (including `Buffer`, streams, sockets) from inside spawned bodies — on the green path, by default, with no environment flags.
3. **Message passing is first-class.** Bodies and the main loop exchange messages over the port pattern; backpressure propagates (a saturated response socket parks the body fiber; drain reactivates it); streaming conduits deliver chunk-by-chunk with pause/resume.
4. **Fully async and parallel.** Spawned bodies run concurrently on the OS-thread pool; wall-clock evidence shows true parallel speedup on CPU-bound and I/O-bound workloads; suspend/resume crosses ticks correctly on each body's own isolate.
5. **Settle-boundary fidelity.** Values crossing the worker→caller boundary are faithful: `Error` objects arrive as real Errors with name/message/stack, plain objects cross exactly, `BigInt` resolves (not rejects), `undefined`/`null` behave. No `{}`-shaped rejections. No silent value loss.
6. **Load-tested.** The gate suite proves: N-body parallel fetch (parallelism by start-delta and wall-clock), integrity at volume (every delivered line matches every fetched line — no truncation), backpressure under a crushed/slow client, faithful errors under timeout/reset, hardening races (sibling-settle, dropped handlers, GC close hooks) all green — repeatedly, not once.
7. **Professional developer interface.** Clear, honest error messages with context; a documented spawn/message/conduit API; examples that run; a DX that a new team member can learn in an afternoon. The interface must survive review by the toughest platform architects in the industry.
8. **The suite is green with no hatches anywhere.** No `GT_FORCE_GREEN_REQUIRE`, no opt-in markers, no environment tricks to make tests pass. Vanilla `node` + `require('green_threads')` + the gates, all passing.

## 3. Non-Negotiables (governing constraints — read AGENTS.md first)

These three requirements govern every design decision. A change that breaks one is wrong, regardless of speed or elegance:

1. **Message channel between native green spawn threads and the main Node event-loop thread** — modeled on `node:worker_threads`: a `MessagePort` per body, entangled to a port on the main-loop thread, bridged through the EventEmitter `postMessage`/`'message'` pattern (structured clone, no shared memory). Backpressure, results, and conduits all flow over this port.
2. **No split surface.** Exactly one mechanism for async parallel work: native spawn. Conduit/`__drive_persist` streaming is a feature on top of it, never a second green-drive path.
3. **Native spawn must `require` any system lib and run async with suspend/resume on its own SEPARATE isolate.** Each body gets an own-heap Node isolate + `SetIsolateUpForNode` + registered external references (Node's own `worker_threads` recipe) — never a shared-embedding-heap isolate that nulls the native-context root.

Additional hard rules (full text in `AGENTS.md` and `node-v26/AGENTS.md`):

- **Build discipline:** `ninja -C out/Release node -j20` — never `-j0`; one build at a time (preflight: no `ninja`/`clang` running); output to a log via `tee`, never `| head`/`grep` (SIGPIPE kills ninja mid-link); confirm `LINK node` + 0 errors; no zombie `node` processes before/after every run.
- **One build per fix cycle.** Batch all reasoned code edits, then build once. Full rebuilds are the expensive last resort for end-to-end validation, not the TDD loop.
- **Verification contract:** never claim a test passed unless it ran; never weaken, delete, or vacuously-pass a check to get green; a gate that stops proving its property is a failed mission.
- **Where work happens:** only `/Users/aryden/dev/node-v26` on `feature/green-threads`. Never `/Users/aryden/dev/v8`, `/Users/aryden/dev/v8-14.6`, or the `~/dev/node` main worktree.
- **Conventional commits**, plans updated in `plans/` and committed with the code.

## 4. Current State (shipped — verify, never trust a report)

The foundation is built. Commit chain (newest first), all verified by the coordinator's own matrix runs before committing:

```
93b520a58cb  refactor: vestigial GreenEmbReact/pending_emb cluster deleted (26 refs → 0)
643824e758c  feat: §8 endgame — sync spawn path + legacy require bridge DELETED; RPC is the only require path
4191fd23aaf  fix:  post-flip chores — spawn-arg shape guard, spawnAll values, leaked-statics teardown
6d131eb5ebc  feat: THE FLIP — require()-ing async bodies run green by default (Batch 6); hatch gone
115bf6faad1  feat: Batch 5d — safety hardening (R9/R10, one-way unsubscribes, close hook) + async-stack balance fix
53728f05242  feat: Batch 5c — proxy harness on the green path, per-owner inbox delivery
683a5caf5e3  feat: Batch 5b — live objects / RPC object bridge
5405ee1e1e8  feat: Batch 5a — green spawn spine
37f957e8939  feat: RPC bridge
```

- **Acceptance:** `tests/green-threads-conduit/conduit_acceptance.sh` → ALL_GREEN 20/20 (settle:error-fidelity + settle:second-drive gates added; run from that dir with `GT_SHARED_HEAP=1 SUITE_DIR="$(pwd)"`).
- **Gates:** proxy (parallel fetch + integrity + backpressure + faithful errors, per-owner inbox), hardening (R9/R10/unsub/close-hook), object bridge, live objects, conduit require, interference, worker drive, message channel ×2, SAB, spawn-arg shape, and the standalone matrix — all green, env-free.
- **Serial-mode (GT_SHARED_HEAP=0)** emb routing remains by design; the serial-mode `SetupAndRunAsyncBody` branch is kept deliberately.
- **Flake cure (campaign item 3) committed** (2282ccd99ae): dual lost-wake hardening — scheduler `WaitForReactivationWithPred` bounded 50ms re-check + flag-only `g_persist_wake` re-pass at the three green-side registration sites. Post-fix cumulative **0 hangs across 256 stress + 76+ sequential runs**; `h_conduit_spawn` 14/14 consecutive rc=0; acceptance 19/19.
- **Wedge cure (campaign item 4) committed** (this commit): second-drive settled-slot wedge root-caused to V8's per-queue microtask re-entrancy guard (round-2 drive blocks main inside `RunMicrotasks` → every other checkpoint of the embedding queue silently no-ops → settle reaction never runs → worker parks forever). Fix: one-shot settle reactions ride a dedicated hidden Context with a private kExplicit MicrotaskQueue (attached at `Context::New`) drained by the pump iteration + drive-end main-thread drain, plus a generation gate freeing post-drive-end slots at source. `r9_min.js` 10/10 rc=0; new `settle:second-drive` gate (T1–T4) → acceptance 20/20.
- **Known residuals (documented, in the campaign queue below):** gate-side rc=1 family under extreme stress (item 3b, disclosed rate shift); deps/v8 API debug residue (GT_DEBUG_ENTCTX hooks, [SETMQ-LEAKED] printing, [DBGE]/[CTX-ENTER] traces — committed pre-existing, queued under item 5). RESOLVED: second-drive settled-slot wedge (item 4); `h_conduit_spawn` H2/H3 hangs (item 3); `test-green-threads-concurrency.js` and `test-green-threads-closure.js` rc=1 → rc=0 (settle-fidelity commit).

## 5. Open Work — the campaign queue (drive in order unless evidence says otherwise)

1. **Settle-boundary fidelity (highest priority — it is the visible product defect).** SHIPPED (settle-fidelity commit; coordinator-verified matrix):
   - CONFIRMED bug: Green-side thrown `Error`s marshal as `{}` at the one-shot settle boundary (Error props are non-enumerable; the structural copy drops them). Plain objects cross faithfully. The persist path already has faithful recon (`settle_err_recon/_name/_msg` → `ReconstructError`); the one-shot path needs the same honesty.
   - RETRACTED: the `BigInt` "Do not know how to serialize a BigInt" rejection was a PROBE ARTIFACT — `/tmp/settle_probe.js`'s own success-path `JSON.stringify(v)` threw on BigInt and its try/catch mislabeled the probe's error as a spawn rejection. BigInt values cross fine, in order and after rejections, with no contamination (`/tmp/e5_after_plain.js`). Product-bar item 5's BigInt clause is already satisfied.
   - Probes: `/tmp/settle_probe.js` (contains the JSON.stringify artifact), `/tmp/freevar_probe.js`, `/tmp/e5_after_plain.js`. Regression target: `test/parallel/test-green-threads-concurrency.js` (rc=1 → rc=0 VERIFIED — hypothesis held: the `{}` unhandled rejection WAS the Error→{} bug).
2. **Free-variable lift visibility.** SHIPPED by the settle-fidelity work (same commit): depth-gated one-level recursive lift + `node -e` global-scope mention lift + per-body binding shell. `/tmp/freevar_probe.js` I1–I5 all OK on the final binary (`typeof NN` → "number"; `return NN` → 9; `CFG.a` → 1). Documented residual: two-level helper chains break at the inner helper (in-code note).
3. **`h_conduit_spawn` H2/H3 flake.** SHIPPED (2282ccd99ae; coordinator-verified matrix: 14/14 consecutive rc=0 + SPAWN_CONDUIT_OK, acceptance ALL_GREEN 19/19, proxy 5/5 with 0 EINVAL lines, hardening + settle gates OK failures=0, p0 RESOLVED, concurrency + closure rc=0, no zombies). Root cause — two strand mechanisms: (H4-class) the conduit registration (`conn.read()`/`recv()`/write) lands AFTER the current drive pass already scanned the pending sets (the wrapper suspends on `await Promise.resolve()` during prime), the one-shot wake driving that pass is consumed, and `react_pending` dedup suppresses re-notify → permanent strand even on an aborted endpoint; (H2-class) the platform drops a `notify_all` to a registered `react_cv_` waiter under contention (B5c family). Fix: flag-only `g_persist_wake.store(release)` at all three green-side registration sites — the worker loop tail (`progressed || g_persist_wake → continue`) re-passes deterministically and the park predicate consults the flag (calling `ReactivateGreenThread` from inside the worker's own pass is the EINVAL class — isolation-proven, 0/10 flag-only vs 1/5–3/5 with reactivation) + `WaitForReactivationWithPred` bounded 50ms re-check (B5c pattern; 20Hz idle re-poll, atomics-only predicate). Post-fix cumulative: 0 hangs across 256 stress + 76+ sequential runs (pre-fix: 1/16 natural, 3/40, 6/80, 5/96 stress). Gate untouched. lldb was blocked in this env — forensics via env-gated GT_TRACE_PERSIST traces (fully removed, grep → 0) + stress A/B.
3b. **Gate-side rc=1 family under extreme stress (disclosed rate shift).** FAIL-H2 writeFalse / FAIL-H4b abort-parked-write — same-ms settle races in the gate's own logic; pre-existing and independent of the hang cure, but the post-fix stress rate shifted ~2.5% (1/40) → ~10–14% under 8-par+4-hog contention (the deterministic re-pass resolves writes one pass earlier, shrinking the parked window these races depend on). Sequential runs are clean (14/14 + 19/19 + 5/5 with zero rc=1). Harden the gate's same-ms assertions or fix the underlying settle race — the gate must NOT be weakened.
4. **Second-drive settled-slot wedge.** SHIPPED (this commit; coordinator-verified: `/tmp/r9_min.js` 10/10 rc=0 ALL_ROUNDS_DONE, r9_variants sync/timer/nobridge rc=0, acceptance ALL_GREEN 20/20, proxy 5/5 with 0 EINVAL, hardening + settle gates OK failures=0, p0 RESOLVED, `h_conduit_spawn` 5/5, concurrency + closure rc=0, no zombies). Root cause: round 2's spawnAll runs from a microtask resumption, so main blocks in the drive's worker join while inside `MicrotaskQueue::RunMicrotasks` on the embedding queue; V8's per-queue re-entrancy guard (`ShouldPerfomCheckpoint`, deps/v8/src/execution/microtask-queue.h:46-54) makes every other checkpoint of that queue a silent no-op → the settle reaction never runs → the slot never publishes → the worker parks `settled_len=0` → main joins forever (round 1 works because the tick drain runs while `running=0`). Fix (+152/−5, src/green_threads.cc): one-shot settle reactions ride a dedicated hidden Context with a private kExplicit MicrotaskQueue (attached at `Context::New`'s microtask_queue param — the public `SetMicrotaskQueue` ApiCheck is unsatisfiable on any thread touching emb during a drive; two FATALs proved it) that the pump iteration + the drive-end main-thread drain both run; generation gate (`slot->drive_gen` vs `g_emb_rpc_drive_gen`) frees post-drive-end slots at source. New regression gate `gt_second_drive.js` (T1 five rounds + round-2 microtask canary, T2 sync-resolved RPCs, T3 throw-then-clean-drive, T4 multi-slot) → harness 20. Plan doc has the full as-built block.
5. **Hygiene sweep + final matrix.** Dead code, stale comments, vestigial symbols, doc/example alignment; deps/v8 API debug residue (committed pre-existing, flagged by the wedge worker: `GT_DEBUG_ENTCTX` getenv hooks at api.cc:905/940/968/7171-7173, `[SETMQ-LEAKED]` backtrace printing near `Context::SetMicrotaskQueue` (api.cc ~:7158-7215), `[DBGE]`/`[CTX-ENTER]` traces in api-inl.h — api.h is clean); then the full verification matrix one last time.
6. **DX polish (the product bar, item 7).** Review the public surface as a stranger would: `lib/green_threads.js` API naming, error message quality, `examples/`, docs. A tech leader's first five minutes must signal craft.

## 6. How the CEO Operates

- **Delegate, don't hoard.** Fan out investigations and bounded fixes to fresh pinned subagents with complete self-contained briefs. Enforce strict output discipline on every worker: final response <80 lines, small tool outputs, notes to `/tmp/*_notes.md`, incremental updates. (Seven workers died on output truncation this project; the discipline brief is mandatory.)
- **Verify, never trust.** A worker's "done" is an input, not a finish line. The CEO re-runs the matrix personally (preflight → diff review → own gate/acceptance runs → zombie checks) before any commit. One report was fabricated and caught by forensics; assume nothing on disk matches nothing in memory.
- **Commit completed, verified work** with conventional-commit messages; update `plans/green-object-bridge-plan.md` (as-built blocks, status lines, checklist) and this file's state section in the same commit.
- **Stop honestly.** After two failed strategies on one problem, stop and report the evidence and the blocker rather than looping. Transparency about unresolved issues is a leadership duty, not a failure.
- **Cadence.** A 15-minute automation keeps the mission moving: it checks that workers are alive and on-mission, advances the next unblocked campaign item, verifies the product bar properties (async+parallel, require matrix `fs`/`http`/`net`/`crypto`, message passing, load tests, DX), and commits verified work. When this queue is empty and every product-bar item is green with evidence, the automation is deleted and the mission is complete.

## 7. Standing Orders

1. Read `AGENTS.md` (shared standards) and `node-v26/AGENTS.md` (build discipline, green-spawn non-negotiables) before any shell, git, build, or `node` command.
2. Preflight every action: right tree, right branch, no build running, no zombie `node`.
3. One problem per iteration; smallest executable signal first (focused JS harness, named suite via `tools/test.py`), full rebuild only for end-to-end validation.
4. Never weaken a test, never claim unverified passes, never leave TODOs/stubs/dead code in committed work.
5. The customer is the tech leader who evaluates Node for their next platform project. Every interface decision, error message, and doc line is judged against: *would this person bet their product on it?*
