# Plan — Bidirectional Streaming Conduit for Green-Thread Bodies

**Status:** IMPLEMENTED + VERIFIED — all Phases 0–4 complete and green on `out/Release/node`; branch `feature/green-threads`, V8 14.6 under `deps/v8/`. Design review (codex `gpt-6.1-sol`) folded in 2026-11-30. Full results + harness evidence are in the **STATUS** block below; build/lock/GC discipline in §12 and the minimal-correctness argument in §13.
**Area:** Green threads (Node.js fork, branch `feature/green-threads`), V8 14.6 under `deps/v8/`
**Related design docs:** `examples/green_threads_README.md` (the "one golden rule"), `green-threads-shared-heap-plan*.md`, `GREEN_THREADS_WORKER_PLAN.md`, `COW_PLAN.md`, `src/green_threads.cc`, `deps/v8/src/execution/green-thread-cow.{h,cc}`, `deps/v8/src/execution/green-thread-scheduler.cc`
**Goal:** Let a green-thread body both **write a stream that the main event loop relays to `res`** and **receive live updates from the main loop** (client messages arriving over a socket) — i.e. turn a one-shot body into a **bidirectional, cross-isolate, cross-thread co-process**, while preserving the invariants that make green threads safe.

## STATUS — IMPLEMENTED + VERIFIED (all Phases 0–4)

The conduit is **implemented and verified** on the compiled `out/Release/node` binary
(branch `feature/green-threads`, V8 14.6 under `deps/v8/`). Every phase below is green;
the consolidated suite is `/tmp/conduit_acceptance.sh` (prints `ALL_GREEN`). Build,
lock-ordering (§ never take conduit locks under the scheduler's `react_mutex_`,
`scheduler.cc:490`) and GC-between-turns discipline is in §12; the minimal-correctness
argument is in §13.

| Phase | Capability | Harness | Verified evidence |
|-------|-----------|---------|-------------------|
| 0 | Persistent, GC-safe cooperative async driver (park/resume across main-loop ticks) | `ph0_conduit_repro.js` | `PHASE0_PARK_RESUME_OK` |
| 1 | Conduit endpoint = native RC state OUTSIDE the V8 heap + per-isolate wrappers carrying the endpoint id (CoW-exempt shared identity) | `ph1_single_endpoint.js` | `PHASE1_OK mainId=1000 sharedIdentity=true isolated=true` |
| 2 | Outbound pipe: body `pipe.write(chunk)` → main-loop `res.write(chunk)`, byte-credit backpressure, FIFO, close→`res.end()` | `ph2_stream_out.js` | `PHASE2_OK n=1000 writes=1000 bytes=11000` |
| 3 | Inbound resolver: main-loop delivers via `__conduit_feed` / `__conduit_feed_eof`; body awaits `conn.read()`, one resume tick per chunk, FIFO | `ph3_inbound.js` | `PHASE3_OK inboundCount=5` |
| 4a | Bidirectional integration: one body streams OUT AND reads IN concurrently on one endpoint; outbound + inbound arms never nest; drive-pass reentrancy depth stays 1 | `ph4_bidir.js` | `PH4_BIDIR_OK K=500 depth_max=1` |
| 4b | Full lifecycle: all four close cases settle every pending read Promise — graceful end, inbound-EOF with open outbound, cancellation rejects a parked read, double-close abort exits 0 | `ph4_lifecycle.js` | `PH4_LIFECYCLE_OK true/4` |

**Fork / teardown.** The EXIT=134 (arm-ownership UAF) probe runs as a 2-process
server+client round-trip and **exits 0 on both ends** — no SIGABRT, no hang, no
double-close. The `uv_close` arm-ownership fix at `green_threads.cc:3985` is in place
and unchanged (do not mask the 134).

**Marshalling contract (task 4).** Only plain strings cross the isolate as
inbound/outbound payloads; no V8 Handle is ever carried across an isolate. A cancelled
read rejects with a plain-data string rather than an `Error`, because only plain data
survives the green → embedding `CopyValueAcross` round-trip intact (an `Error`'s
non-enumerable `message` is dropped — a known cross-isolate limitation, observed even
for a direct `throw new Error(...)` inside a body). `conn.read()` resolves into the
body's **own** green microtask queue (owner-local), mirroring the outbound drain: the
main loop delivers, the owning worker resolves the parked read into its own queue.

---

## 0. Why the rule exists (and what it does NOT solve)

The README golden rule — *"bodies isolate and return plain data; the main loop builds the response — never pass `req`/`res` into a body"* — is enforced by three independent constraints. The review corrects an over-claim in the v1 draft that CoW "solves" the Locker problem.

1. **No V8 Handles across isolates.** With `GT_ASYNC_WORKER_ISOLATES=1`, a body may run on its *own* green isolate. V8 aborts if a body holds a Handle to an object created in another isolate.
2. **libuv sockets are single-owner native handles.** A socket is only safe to operate from the one thread/event-loop that owns it. Concurrent `res.write()` from a worker = torn framing, lost writes, corrupted backpressure state machine.
3. **Locker = one executing thread per isolate, even *within* one isolate.** This is the part v1 overstated. CoW deep-*copies* make it legal for bodies to touch disjoint copies, **but it does not make simultaneous execution inside a single isolate safe**: handle tables, microtask machinery, compilation state (map tiering / feedback vectors / JSDispatchTable), and isolate activation are all isolate-global and mutated by concurrent JS. The current shared-isolate async driver **explicitly serializes** precisely because of this — concurrent `PerformCheckpoint`/resolve corrupts isolate-global handle nodes → `"Check failed: node->IsInUse()"` FATAL, reproduced ~100% under `GT_NUM_WORKERS>=8` (`src/green_threads.cc:2311`).

**Conclusion carried forward:** you can move *data* across an isolate, never a *live object*. The solution is a **conduit** whose socket end is owned by the main event-loop thread and whose per-isolate JS end is a thin wrapper holding a validated endpoint id. (See §6 for why the endpoint is *native RC state outside the V8 heap*, not a CoW-exempt shared-heap object.)

**Queue locks do NOT satisfy the Locker invariant.** They protect the *native transport* between threads, but isolate *execution* needs its own ownership and synchronization — the persistent scheduler requirement in §9. This is the review's key correction to the v1 §13 mapping.

---

## 1. Goal and non-goals

### In scope
- Outbound: a body returns / holds a stream object it can `write(chunk)` to; each chunk is received by the event-loop thread and written to `res`.
- Inbound: a body can `await read()` live client messages that the event-loop thread delivers to it.
- Both directions run over a **persistent** scheduling path (see §9) — the body is a long-lived co-process, not a one-shot `spawn`.
- Backpressure (byte-credit based), ordering, and close signaling on both directions.

### Out of scope (this doc)
- Reworking the CoW heap itself.
- Bodies calling back into unrelated Node C++ modules (except the documented, endpoint-bound socket).
- Rewriting Node's `net`/`http` streaming primitives.

### Design north-star
The event-loop thread is the **sole owner** of every real socket/`res`. The body owns **compute**, never the socket. The conduit carries **marshalled plain-data chunks only** — no V8 Handle ever crosses an isolate. The persistent driver must **return promptly** and let the main loop keep running; it must not block or hold GC-suppression windows for indefinite streaming (§3 of the review).

---

## 2. The unifying model

```
   [ green body / worker isolate B ]                [ event-loop thread / isolate A ]
   ───────────────────────────────────────┐        └────────────────────────────────────────
   out.write(x) ── chunk ──▶ [out pipe]   │── relay ──▶ res.write(x)
   in.read()    ◀─ chunk ── [in pipe]    ┘── deliver ◀─ client socket (req)
   backpressure:  res-full ◀─▶ body-pause        control:  client-slow ◀─▶ pause existing read
```

- **Two one-way pipes** through one gateway endpoint: `out` (body→res) and `in` (client→body).
- **The gateway** is **native reference-counted state living OUTSIDE the V8 heap** (see §6), identified by an opaque **endpoint id** that each isolate's local wrapper carries.
- Both pipes **marshal plain data only**. No V8 Handle crosses a boundary; the wrapper objects are reconstruct-per-isolate.

---

## 3. The architecture

### 3.1 Two kinds of objects (review §4 — the gateway is NOT a CoW-exempt heap object)

| Object | Owning side(s) | Lives in | Role |
|--------|----------------|----------|------|
| **Conduit endpoint** | Created once on main thread | **Native RC state, outside the V8 heap** (`refcount` / shared_ptr) | Shared capability: writes/reads `res`/socket, runs on the owning loop |
| **Local proxy** | Body-side proxy on isolate B; main-side proxy on isolate A | Their own isolates | Thin V8 wrapper carrying only the validated **endpoint id** (and a backref to the endpoint) |

The body never touches the endpoint as a live cross-isolate object; it calls **its local proxy**, which marshals the call onto the endpoint. Reconstructing a proxy across isolates (via `GreenCapture`/`GreenRebuild`) does **not** preserve native internal fields, prototype, or bindings — so the endpoint must be native state, and only an *id* crosses (`src/green_threads.cc:1477`).

### 3.2 Data shape carried across the boundary (review §5 — explicit marshalling contract)

- **Outbound chunk:** plain data produced by the body (string / typed array / pooled Buffer). Define **detachment vs copy**, typed-array byte offsets, supported values, encoding, and a **max chunk size**.
- **Inbound chunk:** client bytes delivered to the body as **plain data copied into the body's isolate** (never a Handle).
- **Control:** `backpressure` (byte-credit, not async pause), `eof`/`close`/`abort` (teardown), both one-way.

### 3.3 The gateway C++ data shape (conceptual — native RC, outside the heap)

```cpp
// OUTSIDE any V8 isolate's heap — owned by neither isolate, ref-counted by C++.
struct GreenConduitEndpoint {   // std::shared_ptr / refcounted, created on main thread
  int64_t endpoint_id;          // validated id carried by each isolate's local proxy wrapper
  uint64_t out_bytes_reserved;  // byte-credit accounting for outbound backpressure

  // Outbound: body -> main -> res. Only the event-loop thread ever touches res.
  std::deque<uint8_t*> out_pipe;  // owned by endpoint, drained on the loop
  std::mutex out_mtx;
  bool   out_paused;

  // Inbound: client -> main -> body. Pushed by the loop; pulled by the owning
  // worker's owner-local pending-read resolver (see §5).
  std::deque<std::pair<uint8_t*, size_t>> in_pipe;
  std::mutex in_mtx;

  // Ownership + teardown state, see §8.
  volatile bool closed;
};
```

Key rules:
- The endpoint is **not** a CoW-tracked heap object — it is C++ native state, so CoW never clones or moves it.
- `out_pipe` is **pushed** by bodies (any worker) and **drained** only by the event-loop thread → `out_mtx`.
- `in_pipe` is **pushed** only by the event-loop thread and **pulled** by the owning worker's resolver → `in_mtx`.
- Lock ordering: a worker may **not** hold `react_mutex_` (the scheduler's wait-predicate lock) while acquiring `out_mtx`/`in_mtx`. The scheduler evaluates its predicate under `react_mutex_` and explicitly prohibits acquiring another lock there (`green-thread-scheduler.cc:490`). Preserve that.

---

## 4. Outbound: body writes → main loop writes `res`

1. Body calls `proxy.write(chunk)`.
2. Proxy marshals `chunk` → portable bytes (detached store / pooled Buffer per §3.2).
3. Body must hold **reserved byte credits** before writing (§7); if not, the proxy awaits credit.
4. Proxy locks `out_mtx`, pushes bytes onto `out_pipe`, and publishes inbound readiness to the endpoint.
5. Event-loop thread drains `out_pipe` in order and calls `res.write(x)`.
6. On `res.write() === false` (socket buffer full) → main loop **stops draining** until the `drain` event, returns the released credits, and posts a `backpressure` (pause) to the body. `res.write(false)` has *accepted* that chunk — stop subsequent draining until `drain`.

This is a streaming version of `spawn` returning data — the body emits chunks over time instead of one blob.

---

## 5. Inbound: client → main loop → body (the demanding half)

### 5.1 The body must be parkable, not polling
The body **cannot** spin on `in_pipe` — that burns a worker thread and destroys parallelism. It must **suspend** at `await read()` and **resume** when the owning worker delivers a chunk.

→ A body that reads inbound traffic is a **co-process**: one green thread checked out by the scheduler repeatedly, parked at `read()`, woken per inbound message.

### 5.2 CORRECTED: the resume path is NOT `GreenJSEntry(iteration_count>=2)` (review §2)
v1 assumed `GreenJSEntry` resumes an await. It does **not**: current `GreenJSEntry` atomically **claims a body once** (`gt->claim_body()`, a CAS) and returns on subsequent entries; it also **rejects Promise-returning bodies** (`src/green_threads.cc:2694`, `:2824`). Async bodies instead **retain Promise continuations in private per-worker microtask queues**. One **owning worker** resolves pending operations and checkpoints that queue; bodies are **partitioned by worker**, and by isolate in per-worker-isolate mode (`src/green_threads.cc:2140`). They are **not** migrated to arbitrary workers.

**So a conduit needs an owner-local pending-read resolver**, not a raw `ReactivateGreenThread`:
- Receiving bytes **publishes readiness** to the endpoint; the **owning worker** constructs the JS value from `in_pipe`, **resolves the body's awaited Promise**, and checkpoints that body's own microtask queue.
- `ReactivateGreenThread` alone is **insufficient**: current parking predicates recognize only `pending_reads` and `pending_emb` (`src/green_threads.cc:2483`). The conduit delivers a *new* kind of pending read; the resolver must register/unregister it so the predicate observes it.

### 5.3 Arrival contracts that MUST be specified (review §2)
- arrival-before-registration, arrival-during-parking, multiple arrivals, duplicate notifications, close-during-read.
- **Readiness must remain observable after another worker drains the shared notification queue** — a delivery from any worker must be reliably handed to the body's *owning* worker without being lost to a drain.
- Precisely one resolver per pending read; exactly-once settle.

### 5.4 x25 is NOT a blocker for Promise-continuation resumption (review §2 — v1 over-worried this)
Arm64 entries receive the executing worker's state explicitly through **x2/x6**, and green-mode isolate entry **no longer writes the shared mirror** (`builtins-arm64.cc:688`; mirror gating `isolate.cc:5063`). Preserve these paths and **never** retain an old worker's `ExecutionState` pointer, and **never** resolve/checkpoint from the *delivering* thread — always from the owning worker. Worker migration of a parked body would require an additional ownership-transfer design.

### 5.5 CoW interaction with inbound data
The inbound chunk must be handed to the body as **its own CoW-owned copy** of plain data (CoW clones captured values on first write, rather than universally deep-copying at spawn — `green-thread-cow.h:26`; and async driving currently runs without an active CoW view — `src/green_threads.cc:2150`). Treat inbound delivery like any other cross-isolate value: marshal + copy into the body's context at resolve time.

---

## 6. The gateway endpoint — native RC state OUTSIDE the V8 heap (review §4)

The v1 "CoW-exempt shared-heap object" is **underspecified and the wrong abstraction**. Exempting an object from CoW does not solve cross-isolate *transfer*: spawn args cross through `GreenCapture`/`GreenRebuild`, which do not preserve a proxy's native internal fields, prototype, or bindings. Prefer:

- **Endpoint = native reference-counted state outside any isolate's heap** (created once on the main thread, ref-counted by C++, never GC'd as a heap object).
- **Local wrappers per isolate** each carry a validated `endpoint_id` + a backref to the shared endpoint. Wrappers are reconstructible across isolates by id.
- Define: **endpoint duplication rules** (can a wrapper be copied to another isolate?), **whether several bodies may share one endpoint**, and the **documented boundary** where isolation is intentionally weakened.
- Lifecycle/teardown coupling: the endpoint outlives any single body's drive run; cleanup on both isolates means *releasing local wrapper refs* with **exactly one native destruction** after all notifications/callbacks are quiescent. Existing teardown deletes descriptors/scheduler state **per run** (`src/green_threads.cc:3520`), so **late conduit notifications must not target freed memory** — gate teardown behind endpoint-quiescence.

This is the single explicit, documented shared-state exception in an otherwise copy-model system — tightly bounded, ref-counted, outside the heap.

---

## 7. Backpressure (both directions, byte-credit based — review §5)

Backpressure must **bound production**, not just send async `pause` messages (which cannot bound how fast a body writes).

- **Outbound backpressure:** reserve **byte credits** before a body accepts/queues a write. When `res.write()===false`, the main loop stops draining and holds released credits; on `drain`, credits flow back. Bound queued + pending-write **byte memory** on the endpoint.
- **Inbound backpressure:** if the owning worker is slow to consume `in_pipe`, **pause the read on the existing connection** (backpressure into `req`) rather than pausing socket acceptance — so the client's TCP buffer can't grow unbounded. Bound `in_pipe` size.

Two independent, decoupled control loops: a slow body never blocks unrelated traffic; a backpressured socket never stalls the event loop.

---

## 8. Ordering & lifecycle / close (review §5)

### Ordering
- `out_pipe` FIFO → `res` output in enqueue order.
- `in_pipe` FIFO → delivered in arrival order. **Note:** FIFO preserves *enqueue* order, not a predetermined order across independent producers — define writer ownership when several workers write one `res`.

### Lifecycle / close (four distinct cases)
Distinguish and settle every pending Promise for each:
- **graceful outbound end** — body `close()` → `res.end()`.
- **inbound EOF** — client disconnect → main loop tears socket → publishes closed → body's `read()` resolves/closes and the co-process exits cleanly. **The example's infinite read loop needs a defined EOF result.**
- **cancellation** — main loop aborts the stream (e.g. client error) → both pipes closed, pending writes dropped.
- **abort** — body throws / rejects mid-stream → settle pending reads, close `res` with the error surfaced on the caller side.
- Disconnect during a blocked write, body timeout, and settlement of every pending Promise must each be specified.
- **Fail-closed:** if either side is missing its peer, teardown the whole conduit (no half-open streams leaked).

---

## 9. The hard part: a persistent, GC-safe async scheduler (review §3 — THE biggest gap)

The current async driver is **one-shot** and **cannot** directly host a long-lived co-process:

- **`RunTasks` drives async bodies *before gathering results*, then joins its workers before returning** (`src/green_threads.cc:3288` drive invocation; `:2548` pump & joins; `:2275` partition lifetime). A conduit's body must outlive the drive call.
- A **dedicated pump thread calls `uv_run(uv_default_loop(), UV_RUN_DEFAULT)`** (`:2548`) — this conflicts with a main-thread-owned relay: a live server handle can stop that call from returning (to service the other loop / observe shutdown).
- The drive holds **GC-suppression windows and a partition-wide HandleScope**; extending that to indefinite streaming risks unbounded retained memory.
- `native.spawn()` wrapped in `Promise.resolve()` does **not** make the native call asynchronous (`lib/green_threads.js:56`) — a persistent scheduler must be genuinely cooperative (yield points), not a blocking JS call.

**Requirement:** the driver must **return promptly**, **support continued main-loop activity**, and **permit GC (collection) between bounded execution turns**. This is the foundational gap — prove it (persistent scheduling, main-loop ownership, bounded memory, cancellation) **before** writing conduit C++. Gateway exemption is *not* the foundational uncertainty (§11 reorder).

---

## 10. Risks & hard parts (updated)

| Risk | Severity | Mitigation |
|------|----------|------------|
| Current driver is one-shot; no persistent co-process scheduler | **Critical** | Build §9 persistent scheduler first; GC-friendly bounded turns |
| Owner-local resolver + parking predicate (new pending-read kind) | High | Register conduit reads so predicates observe them; specify all arrival contracts (§5.3) |
| Wrong resume path (not GreenJSEntry) | High | Own-worker resolver: construct value, resolve Promise, checkpoint body queue (§5.2) |
| Endpoint shared across threads/isolates | High | Native RC state **outside** the heap; ref-counted; one native destruction on quiescence (§6) |
| Backpressure does not bound production | High | Reserve **byte credits**; bound queued/pending-write memory; pause existing read (§7) |
| Marshalling byte ownership ambiguity | Med | Explicit detach-vs-copy, offsets, pooled Buffers, max chunk (§3.2) |
| Late notifications on freed teardown state | Med | Gate endpoint destruction behind notification/callback quiescence (§6) |
| Lock-ordering deadlock with scheduler `react_mutex_` | Med | Never acquire `out_mtx`/`in_mtx` under `react_mutex_` (`scheduler.cc:490`) |
| Ordering across multiple producers writing one `res` | Med | Define writer ownership; FIFO ≠ cross-producer order |
| Worker migration of a parked body | Med | Do not migrate; resolve only on the owning worker (§5.4) |

**Never:** (a) hand a live Handle to `res`/socket into a body; (b) let a body `res.write()` directly; (c) let a body spin-poll `in_pipe`; (d) let the main loop block on a body's compute; (e) resolve/checkpoint from the delivering thread.

---

## 11. Implementation phases (reordered per review §6)

**Phase 0 — Persistent, GC-safe scheduler (foundational, first).**
- A scheduler that returns promptly, keeps the main loop owning its socket, allows GC between bounded turns, and supports cancellation. Not the current one-shot `RunTasks` driver.
- Prove persistent scheduling + main-loop ownership + bounded memory.
- Acceptance: a long-lived co-process that parks/resumes many times with **no memory growth** and correct GC.

**Phase 1 — Gateway endpoint (native RC outside the heap) + wrapping.**
- Endpoint + validated endpoint id; local wrappers per isolate.
- Confirm wrappers reconstruct across isolates (id + backref), preserving nothing native that can't survive.
- Endpoint-duplication / shared-endpoint rules.

**Phase 2 — Outbound stream (proves plumbing).**
- `proxy.write` → byte-credit reserve → marshal → `out_pipe` → main-loop relay → `res.write`.
- Byte-credit backpressure (`res.write(false)` → pause drain → resume on `drain`).
- Close: body close → `res.end`.

**Phase 3 — Inbound delivery (owner-local resolver + parking).**
- `read()` resolves a Promise on the **owning worker**; publishes readiness; wakes the resolver.
- Specify arrival contracts (§5.3); register conduit pending-reads so parking predicates observe them.
- Inbound marshalling into body's isolate; CoW-copy semantics.
- Backpressure: pause the existing read; bound `in_pipe`.

**Phase 4 — Bidirectional integration + lifecycle.**
- Full `createConduit`/`spawnCoProcess`; all four close cases; cleanup = one native destruction on quiescence.

**Phase 5 — Acceptance + regression.**
- Deterministic wakeup/close race cases, **forced GC while parked**, slow consumers, late notifications, concurrent sessions, long-duration memory checks.
- Shared-isolate mode already serializes, so "no serialization cliff" needs **mode-specific expectations** (don't reuse the pure-parallel gate).

---

## 12. Validation & guards (per AGENTS.md + BUILD discipline)

- **Flags stay ON** (`V8_ENABLE_GREEN_THREADS`, `V8_ENABLE_GREEN_WORKER_EXECUTION_STATE`); iterate against the real per-worker path, never debug with them off.
- **Fast feedback first:** focused JS harness `out/Release/node /tmp/conduit-repro.js`; full rebuild only for phase gates.
- **Build:** `ninja -C out/Release -j20`, one build at a time, pipe output to `tee /tmp/build.log`, confirm `LINK node`.
- **No zombie `node`:** check before/after every run (`ps -eo pid,args | grep -E '[n]ode'`).
- **Debug crashes in-process** (`lldb -- out/Release/node ...`), dump the main thread for worker abort traces.
- **A flag/gateway-layout change → rebuild snapshot** (generated code re-arms x25 via x2/x6): expect full node rebuild, not a relink.

---

## 13. Why this is the minimal correct design (corrected)

Every choice maps to a specific invariant or review finding:
- Event-loop thread solely owns `res`/socket, and the endpoint relay lives on that thread → kills **#2** (libuv affinity) and **#3** (no cross-isolate Handle).
- Marshalled plain-data chunks cross, never V8 Handles; the endpoint is native RC state with wrappers carrying only an id → kills the cross-isolate-transfer problem the review flagged (§4).
- The **persistent scheduler** (not queue locks) owns isolate execution, partitioned per worker, with one resolver per owning worker → satisfies the **Locker** invariant (#1/§0). Queue locks only protect native transport; execution ownership is separate.
- Byte-credit backpressure + bounded pipes → stream is **production-bounded** (§7).
- Resolve/checkpoint only from the owning worker (arm64 state via x2/x6, mirror gating on entry) → no x25/mirror race (§5.4).

The conduit is the smallest surface that satisfies all three while giving the body the two capabilities requested: **stream outbound** and **receive live inbound updates** — *provided the persistent scheduler of §9 exists first.*
