# Green-Thread Cooperative I/O Offload (block-on-await)

**Goal:** No GT OS thread burns a core blocked on long I/O. Every async call
(file I/O, network) is offloaded to libuv's thread pool; while a body's I/O is in
flight its OS worker runs other GT bodies, and the body resumes the instant the
I/O completes — via cooperative block/resume, not idle-poll.

## Why the current async drive wastes cores

`DriveGreenAsyncBodiesParallel` (green_threads.cc) runs N OS workers that each
own a partition of async bodies. Under `g_green_mutator_lock` they resolve
finished `gtRead`s into each body's own microtask queue and `PerformCheckpoint`
the continuation. When nothing has progressed they `sleep_for(50us)` and retry.
So a worker whose bodies are all parked on I/O **still spins the lock / burns
CPU polling** instead of parking efficiently — the core is "stuck" waiting on I/O.

## Design: drive every body through the cooperative pool, block on I/O

Both sync and async bodies share ONE `GreenThreadPool` (N workers, one
`GreenScheduler` each). A body parked on I/O cooperatively blocks (freeing its
worker); I/O completion reactivates it. Continuations still advance serially
(no concurrent `PerformCheckpoint`), so the `GlobalHandles::MakeWeak` FATAL never
returns — no V8-internal hazard.

### V8 changes (`deps/v8/src/execution/`)

- `green-thread.h`: add `GreenThreadState::kBlocked`; add `react_pending_` flag
  (guarded by the scheduler's `react_mutex_`, dedups reactivation) + accessors.
- `green-thread-scheduler.h/.cc`: blocked list (reuses `blocked_next_/prev_`),
  thread-safe reactivation queue + `std::condition_variable`, and:
  - `BlockGreenThread(gt)` — worker-only: save regs (root visibility, mirrors
    `Yield`), set `kBlocked`, link into blocked list. Returns up to
    `ScheduleLoop` (does NOT recurse like `Yield`), so the OS worker runs the
    next body.
  - `ReactivateGreenThread(gt)` — safe from a libuv pool thread: under
    `react_mutex_` set `react_pending_`, push onto `react_queue_`, `notify_all`.
    Does NOT touch the blocked list (that stays worker-only).
  - `DrainReactivations()` / `WaitForReactivation()` / `has_blocked()` — worker
    only: move reactivated bodies from blocked list -> global runnable queue and
    park until one arrives.
- `green-thread-execution.cc`: `RunGreenThread` untouched (entry is `pc_raw`).
- **`ScheduleLoop` is left unchanged.** It already loops until its global queue
  is empty; `WorkerEntry` wraps it in a reactivation loop so blocked bodies that
  are not yet reactivated keep the worker parked instead of exiting. Sync bodies
  (never block) are byte-for-byte unchanged.

### Node changes (`src/green_threads.cc`)

- `GreenAsyncBodyEntry(isolate, gt)` — new scheduler entry for async bodies
  (`pc_raw`). Runs ONE continuation step under the existing whole-body writer
  scope + green isolate scope:
  1. resolve every *finished* `pending_reads` entry into the body's own queue;
  2. `PerformCheckpoint` the body's microtask queue (continuation runs here —
     either it settles, or it hits another `await gtRead`/`gtOffload`);
  3. if settled -> `kComplete`; if it parked on a new read -> `BlockGreenThread`
     (frees the worker); else -> `Yield`.
- `RunTasks`: give every shared-heap green-async body a `GreenThread*` (entry
  `GreenAsyncBodyEntry`) and drive it through `GreenThreadPool` instead of the
  separate `DriveGreenAsyncBodiesParallel` poll-sleep loop. Setup
  (`SetupAndRunGreenAsyncBody`) is unchanged (runs the body to its first await,
  capturing the pending promise + queue + first read).
- `GreenIoWork`: carry the owning `GreenCallData*` so `GreenIoExecute` (libuv
  pool thread) can `ReactivateGreenThread(owner->gt)` the moment the I/O finishes
  — the worker wakes immediately, no 50us poll.
- Generic offload: one binding routes every async I/O through the same
  `uv_queue_work` + block/resume path (`file` = existing `gtRead`; `sleep` =
  latency proxy for network/DB so the block-on-offload is testable without a
  real socket stack).

### Race-freedom (why this is safe)

- Blocked-list add: worker only (`BlockGreenThread`). Blocked-list remove: worker
  only (`DrainReactivations`). So no two threads mutate it.
- `react_queue_` + `react_pending_`: `ReactivateGreenThread` (pool thread) and
  `DrainReactivations` (worker) both take `react_mutex_` -> race-free.
- `react_cv_`: the only wake primitive the parked worker uses; `Shutdown` sets
  `stopping_` + notifies so a parked worker can never hang teardown.
- JS-driving (`PerformCheckpoint`) still happens on the worker under the same
  writer-scope/`AlwaysAllocate` window as before — no new concurrent-state race.

## Validation (JS acceptance, never V8 gtests)

`GT_SHARED_HEAP=1` (always) + `timeout` (GT runs can deadlock) at
`GT_NUM_WORKERS=4,8,12` -> 0 SIGSEGV / 0 FATAL:
`cow`, `shared-heap`, `closure`, `spawnall-n2`, `concurrency`, committed
regression, plus a new `test-green-threads-cooperative-io.js` that asserts an
async body parked on long I/O lets a second body make progress meanwhile.
Serial path (`GT_SHARED_HEAP=0`) must stay green (unchanged).
