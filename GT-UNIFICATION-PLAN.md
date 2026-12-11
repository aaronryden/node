# Green Threads Unification Plan

Status: Stage 1 Phase A SHIPPED 2026-12-10 (Phase A — pool-aware conduit drive on
the shared grouped heap; own-heap Design A deferred to Phase B). T1–T10 complete:
the conduit drive runs on the GT_NUM_WORKERS pool (T7 spider proof: concurrent
n=1 spawns spread w0..w3, GT-busy/wall ×3.8), conduit_acceptance.sh ALL_GREEN
30/30, Path-A parallel suite 14/14, T8 hang cluster cured by T9 (owner_worker
affinity stamping at three construction sites + thread-local drive-depth
counter; depth-probe gates unweakened). Exact todos were tracked in CEO.md item
19 (X8), executed one at a time under CEO direction (T1–T8 by subagents; T9–T10
inline by the CEO after the monitoring automation was deleted).
Last updated: 2026-12-10
Worktree: `/Users/aryden/dev/node-v26`, branch `feature/green-threads`

## 1. Why we are doing this

Today, green threads have **two separate execution paths** for spawning work:

| Path | API | What happens |
|---|---|---|
| Blocking one-shot | `spawn` / `spawnAll` (no conduit opts) | Runs every body to completion before returning. **Blocks the main thread.** |
| Non-blocking conduit | `spawn(fn, args, {conduit opts})` | Returns immediately. **One single background worker** drives all bodies. |

This split breaks the governing rule (AGENTS.md, green-spawn requirements):

> There is exactly one mechanism for async parallel work: native spawn. Conduit is a
> feature layered on top of it, never a second green-drive path.

It also leaves real performance on the table: the conduit path drives every green
body from a **single OS thread**, even though the machine has a pool of up to
`GT_NUM_WORKERS` workers.

**Goal (as specified by the user):**

1. Remove the path that blocks the main thread. It should not exist.
2. The conduit path becomes the one mechanism, backed by a **pool of OS workers**
   that run in parallel with the main thread and with each other.

## 2. How it works today

**Path A — the blocking one-shot path.**
`Spawn` / `SpawnAll` bindings (green_threads.cc:11342-11343, :11506-11507)
→ `RunTasks` (:10500 / :10530)
→ `DriveGreenAsyncBodiesParallel` (:7306).

This path already drives bodies in parallel on N OS workers — **but** it blocks the
main thread until every body finishes (it joins the workers, :8717-8743), and it
services network RPCs on the worker threads. That combination crashes: a second TLS
handshake on a different thread double-adds a per-Environment cleanup hook
(crypto_context.cc:97-128, `CleanupQueue::Add` assert). This is why the HN spider
example uses conduit one-shot spawns instead of `spawnAll`.

**Path B — the non-blocking conduit path.**
`PersistDrive` binding (:11518 / :10171)
→ `PersistentDriveWorkerMain` (:10066) — **exactly one OS thread for the whole
process lifetime**.

The main thread stays free, results are handed back to main asynchronously
(uv_async, :10022-10042), and every network RPC goes through one service thread,
which is what makes it TLS-safe. But one worker drives every parked body: no CPU
parallelism, and that single thread is a bottleneck under load.

**Measured impact** (HN spider example with `GT_NUM_WORKERS=4`): all 12 green
bodies ran on one OS thread (`w0`); all 24 fetch RPCs were serviced on one emb
thread (`w1`); the other three pool workers sat idle.

## 3. The key fact: parallelism on the shared heap already works

The thing that historically blocked parallelism is the **shared heap**: every green
isolate shares one heap (they are created with `Isolate::Allocate(embedding->GetGroup())`,
:4866 / :4931). When several threads run JS on one heap, state can corrupt — that is
why a global mutator lock (`g_green_mutator_lock`, :7244) exists: only one thread
may run green JS at a time. Plus the copy-on-write (CoW) machinery.

But Path A already **proves safe parallelism is possible**. When each worker owns
its own isolate (`GT_ASYNC_WORKER_ISOLATES`, on by default), it:

- partitions bodies **by isolate**, so each worker is the single owner of one
  isolate's internal state (GlobalHandles, microtask queue, promise roots)
  — :7345-7348, :7360-7365;
- **skips the global mutator lock entirely** — :7439
  (`per_worker_isolates ? nullptr : &g_green_mutator_lock`);
- uses **compare-and-swap (CAS) bump-pointer allocation** on the shared heap
  — :8657, :10918;
- runs in **GC-free windows** (garbage collection cannot interrupt a drive pass)
  — :8639-8656, :7373;
- suspends concurrent compilation, so bodies run portable bytecode — :8682.

This combination is battle-tested: the 60×60 CoW suite passes, and the historical
CoW crashes (young-gen pointers moved mid-copy, torn double arrays) are all cured
inside this regime. The "correctly SERIAL" warning at :7426-7438 applies **only**
to the fallback where workers share one isolate — not to the per-worker-isolate
case.

So the shared heap is not a dead end. The conduit path simply does not use any of
Path A's guards yet.

## 4. The heap decision: two options

**Option 1 — own heap per worker.** Give each green worker its own isolated heap
(its own isolate group). No shared heap means no CoW, no CAS, no global lock. This
is the AGENTS.md "Design A" end-state (own-heap Node isolates + `SetIsolateUpForNode`
+ registered external references). It also fixes the `require('fs')` crash at the
root and lets us delete the `GreenBridgeRequire` patch. But it is a large project:
full Node isolate setup per worker, pointer-compression / cage implications, and
re-plumbing everything that crosses isolates. Weeks of work, high risk.

**Option 2 — parallel on the shared (grouped) heap.** Keep the current heap layout
and give the conduit path Path A's proven guards: per-isolate ownership, skipped
mutator lock, CAS allocation, GC-free windows. Smallest delta, everything proven,
and it delivers exactly the parallelism asked for, now.

**Decision: Option 2 now (Phase A), Option 1 later (Phase B).**

- Phase A's work (one drive path, per-isolate partitions, conditional lock) carries
  **directly** into Phase B — nothing is thrown away.
- Unification (one path) is a prerequisite for either option. Once there is a
  single drive path, swapping the heap model underneath it becomes a contained
  subsystem change instead of being entangled with the path split.
- Accepted Phase A costs: the CoW machinery stays; TLS handshakes still serialize
  on the single RPC service thread (JS and I/O waits scale with workers, TLS CPU
  does not); bodies run unoptimized bytecode; GC is deferred during pass windows.

## 5. Stage 1: make the conduit drive pool-aware

Seven changes, all in `src/green_threads.cc`. Every piece has a reference
implementation in Path A that we port rather than invent.

### 5.1 A pool of workers

`EnsurePersistentDriveWorker` (:10134-10141) currently creates one thread. Change
it to create `min(GTNumWorkers, isolate_count)` threads, each running
`PersistentDriveWorkerMain(worker_index)`.

Worker `k` owns the isolates where `isolate_index ≡ k (mod isolate_count)`.
Bodies are already assigned round-robin to per-worker isolates at prime time
(:10320), so ownership falls out for free.

### 5.2 Split each drive pass by ownership

`PersistentDriveSetPass` (:9218) walks the parked bodies of one spawn set. With
N workers, each worker walks **only** the bodies whose isolate it owns; the rest
are skipped (their owner drives them).

The set's completion counters (`completed_count`, `total_bodies`, :9122-9124) are
currently marked "worker-only". They become shared across N owners (mutex or
atomics). `all_done` (:9119) flips when the last body across **all** partitions
has settled.

### 5.3 The CoW fix: make the mutator lock conditional

:9242 takes the global mutator lock unconditionally, per body — a relic of the
one-worker era (the comment at :9087 says it outright: "serially on ONE worker;
the coarse g_green_mutator_lock serializes it").

Change it to Path A's rule (:7439): **skip the lock when per-worker isolates are
active**; keep it for the shared-isolate fallback.

Safety comes from porting Path A's guard stack:

- CAS concurrent allocation enabled per pass window (the :8657 pattern).
- Keep the per-pass AlwaysAllocate window (:9236). This is actually **better**
  than Path A's drive-level window for long-lived streaming bodies, because GC
  can still run while bodies are parked.
- GC requests must pause **all** workers' mutators on the shared heap. Today the
  mutator lock does this implicitly (the GC flush try-locks it, :10471). Once the
  lock is skipped, switch to Path A's pause protocol: `RequestAllMutatorsStop` /
  `WaitForAllMutatorsParked` / `ResumeAllMutators` (:10943-11065). Passes are
  short bursts, so GC latency stays bounded.

### 5.4 Route settle results to the owning worker

The hidden seam: the bridge drain at :9370-9377 assumes "this ONE worker drives
every persist body, so every live persist bridge id is in THIS worker's table."

Fix: each body's RPC pin (:9266-9268 — it already carries the scheduler and the
resume-set pointer) also carries the **owning worker index**. Settled RPC results
are drained only by the owning worker. Results belonging to another worker's body
are requeued at the front of the queue (extending the existing one-shot rule at
:9392-9397), or routed directly at the producer using the pin. The delivery code
already handles cross-isolate delivery (:9408-9415).

### 5.5 Wake plumbing

Keep ONE shared scheduler (Path A's model, :7383), but give each worker its own
wake descriptor. When a body's RPC completes, reactivate that specific body's
green thread; the owning worker's next pass picks it up. The park predicate stays
atomics-only (:10095-10122) — the global backstop counters remain valid, because
any worker's pass can drain them.

### 5.6 What does NOT change (by design)

- **Single service thread for RPC.** Network / TLS work stays on one emb thread.
  This keeps the cert-store crash avoided (crypto_context.cc:97-128). Only the JS
  drive parallelizes.
- **Settle hand-off to main.** `GreenPersistSettleCallback` (:10022-10042)
  rebuilds results on the main thread from the captured IR. Main owns the emb
  handles; unchanged.
- **The conduit layer itself.** conn / port messaging and the wrapper auto-resolve
  (commit 1ca9269) sit on top of the drive and stay untouched — per AGENTS.md
  requirement #2, conduit remains a feature layer, never a second path.
- **Path A (the pool drive).** Untouched in Stage 1; it remains the reference and
  keeps serving the batch API until Stage 2.

### 5.7 Verification gate

- HN spider example shows `[threads]` spread across `w0..w3` instead of `w0=12`,
  and still prints `HN_SPIDER_OK`.
- `conduit_acceptance.sh` → ALL_GREEN.
- `gt_parallel_proxy`, `gt_green_hardening`, `gt_second_drive`,
  `gt_green_live_objects`, `gt_green_object_bridge` → RC=0. (Known pre-existing
  intermittent class: the GT-REQ-WAIT-FAIL EINVAL abort, green_threads.cc:3761-3798
  — rerun up to 3× before judging.)
- 60×60 CoW suite unaffected (Path A untouched).
- No zombie `node` processes after runs.

### 5.8 Risk ranking (honest)

1. **GC pause integration (5.3)** — the deepest piece: shared heap + concurrent
   passes + GC requests. Reference: Path A's pause protocol.
2. **Settle routing races (5.4)** — producer-vs-owner timing. Reference: the
   existing one-shot requeue rule + the RPC pin.
3. Worker pool, pass splitting, wakes (5.1 / 5.2 / 5.5) — mechanical.

## 6. Later stages

- **Stage 2 — remove the blocking path.** Route `Spawn` / `SpawnAll` through the
  unified drive (or retire the bindings); delete the main-thread join
  (RunTasks :8717-8743). After this, no API blocks main.
- **Stage 3 — collapse the lib surface.** One `spawn()` in lib/green_threads.js
  (single + multi), conduit as options, native bindings collapsed to one entry
  point.
- **Stage 4 — examples / docs + full test suite.**
- **Phase B (end-state) — own-heap isolates (AGENTS.md Design A).** Own-heap Node
  isolates per worker (`SetIsolateUpForNode` + registered external references),
  retire `GreenBridgeRequire` and the CoW / CAS machinery, fix the `require('fs')`
  root cause. Done against the single drive path from Stages 1-4, so the heap-model
  swap is a contained change.

## 7. Key source references

| What | Where (src/green_threads.cc unless noted) |
|---|---|
| Global mutator lock | :7244 |
| Pool drive: lock-skip rule | :7439 |
| Pool drive: per-isolate partition | :7345-7352 |
| Pool drive: CAS allocation | :8657, :10918 |
| Pool drive: GC-free windows | :8639-8656, :7373 |
| Pool drive: GC pause protocol | :10943-11065 |
| Blocking one-shot path | :10500 / :10530 → :7306; join :8717-8743 |
| Conduit drive (single worker) | loop :10066; ensure :10134-10141; pass :9218 |
| Unconditional mutator lock (to fix) | :9242 |
| Per-body RPC pin | :9266-9268 |
| Worker-local bridge assumption | :9370-9377 |
| Settle hand-off to main | :10022-10042 |
| Per-worker isolate assignment at prime | :10320 |
| Isolate creation (shared group) | :4866, :4931 |
| TLS cert-store bug | crypto_context.cc:97-128 |
| Known intermittent abort class | :3761-3798 |
