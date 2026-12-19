# Green Threads in Node.js

**Fork:** `node-v26` · branch `feature/green-threads` · V8 lives embedded at `deps/v8/`
**What this is:** a first-class parallel-async worker runtime built into Node — cooperative
green threads running on a real OS-thread pool, able to `require` any library, message the main
event loop, and stream with backpressure. One mechanism; no hatches.
**Status:** the campaign queue is complete; every claim below traces to an executed gate, a
committed log, a design plan, or a campaign record in `CEO.md`.

---

## 1. The idea in one paragraph

Node's built-in concurrency model is a single-threaded event loop: excellent for I/O-bound work,
but CPU-parallel work today means `worker_threads` (heavy isolates, message-passing only) or
separate processes. Green threads add a third path. You write an ordinary `async function` —
called a **body** — and spawn it. The runtime runs the body as a cooperative **green thread** on
a pool of OS worker threads: every `await` **parks** the body (freeing its worker), and a later
tick **resumes** it — so I/O and CPU continuations run in true parallel while the main event loop
stays free. From inside a body, `require()` loads any system library (`fs`, `http`, `os`,
`crypto`, …) through a single RPC path serviced on the main thread, and pure-JS modules can be
compiled and executed **on the body's own thread**. There is exactly one mechanism — native
spawn. Streaming, messaging, and backpressure are features layered on top of it.

```js
const g = require('green_threads');

// one-shot: a Promise that settles when the body settles
const promise = g.spawn(work, fetchPage, id, url);

// streaming with backpressure: the body gets a `conn`, the caller gets a handle
const { promise, channel, port } = g.spawn(work, fetchPage, id, url, { res });
```

Both forms above are real API shapes — §3 documents the full surface.

---

## 2. Vocabulary (every term used later, introduced here)

| Term | What it means |
|---|---|
| **body** | the function you spawn — the unit of green work. Written as a plain (sync or async) function. |
| **green thread** | a body running as a cooperative task: it runs until it returns, yields, or awaits, then another body runs. Switching is cheap (register save/restore), not a thread context switch. |
| **worker pool / OS worker** | the pool of real OS threads (`GT_NUM_WORKERS`, default 2) that drive bodies in parallel. Each worker owns a **green isolate**. |
| **green isolate** | a V8 isolate dedicated to green-thread work. Two flavors exist: per-worker isolates (default on, `GT_ASYNC_WORKER_ISOLATES`) and the shared-green-heap path (`GT_SHARED_HEAP=1`, default on) where bodies run green on a dedicated second isolate. |
| **embedding isolate ("emb")** | the main Node.js isolate — the one hosting your event loop, `http` server, and `fetch`. All main-thread work happens here. |
| **realm** | a fresh JavaScript global environment (a `v8::Context`). Every green body gets its **own realm** — module-scope state never leaks between bodies or into the main thread. |
| **park / resume** | an `await` (or an I/O wait) **parks** the body: its stack state is saved and its worker is freed; a later tick **resumes** it. This is what makes the pool scale. |
| **yield** | explicit cooperative switch: `g.yield()` (or `green_threads.yield()` inside a body) hands control to the next green thread. From the main thread it is a no-op. |
| **drive pass** | one scheduling pass: the runtime walks its set of bodies, running/resuming them on workers under a **mutator lock** (a lock that serializes JS execution against garbage collection — GC must not run while a body executes). |
| **pump thread** | a dedicated thread that wakes the drive machinery (wakes, re-arms, RPC service scheduling) without blocking the event loop. |
| **RPC bridge** | the main-thread↔body call path: a body's `require()` of a builtin, or a call into a main-realm marker, is shipped to the emb realm, executed there, and the result is copied back. |
| **marker** | a main-realm function passed into a body as a spawn argument (the `{kind:'fn'}` convention). The body receives a live callable bound to the main realm — e.g. a `fetch` wrapper, since in-body fetch would park on undici internals (Node's built-in fetch implementation). |
| **closure lift** | the capture of a body's free variables and spawn arguments at spawn time, so the body can run in its own realm with only those values. A documented limitation: module-scope `const`s are *not* lifted (see §7.2). |
| **copy-on-write (CoW) isolation** | every green thread owns an isolated *view* of the heap: objects it never writes stay shared; the moment it stores a shared object into one of its own containers, that object is cloned for the thread. `addrOf`/`cowCloneOf` observe shared vs private addresses. |
| **conduit** | the streaming layer on top of spawn: a body gets a green-local `conn` (read/write/postMessage/recv), the main loop gets a `channel`/`port`. Chunks flow body → bounded pipe → main-loop relay → your response stream, with byte-credit **backpressure** (`res.write() === false` parks the body; the `drain` event resumes it). |
| **settle** | a body finishing: its return value (or thrown Error) is copied back across the boundary as a structured clone and resolves the caller's Promise. |
| **NDJSON** | newline-delimited JSON — one JSON object per line, flushed as it is produced. The natural shape for streaming responses. |

---

## 3. The library interface

The public surface is `lib/green_threads.js` — a thin, documented wrapper over the native
binding (`internalBinding('green_threads')`), whose functions map one-to-one onto C++ natives
registered in `src/green_threads.cc`.

### 3.1 Main-thread API (what your server code calls)

| Function | Returns | What it does |
|---|---|---|
| `spawn(fn, ...args)` | `Promise` | **One-shot.** Runs the body to settlement; resolves with its return value, rejects on throw. |
| `spawn(fn, args, opts)` | `{ promise, channel, port }` | **Conduit mode.** A trailing plain-object `opts` (`{ res?, budget?, mode? }`) switches spawn to own the conduit: auto-created, bound to `res` before the body's first await, body driven persistently, `conn` injected as the body's LAST argument. Spawn-arg markers (`{kind:'fn'}`/`{kind:'instance'}`) are auto-resolved into live callables. |
| `spawnAll(tasks)` | `Promise<Array>` | Batch: `tasks` is `[[fn, ...args], ...]`; resolves to all results **at once** (all-at-once — that is why streaming servers use per-item `spawn`). |
| `spawnDrive(tasks, opts)` | `Array<{promise, channel, port}>` | Multiple conduit bodies onto one shared `res`, one handle per task. |
| `yield()` | `undefined` | Cooperative yield (no-op outside a green thread). |
| `addrOf(obj)` | `bigint` | The object's shared main-heap address (CoW observation). |
| `cowCloneOf(obj)` | `bigint \| undefined` | This thread's private clone address once cloned, `undefined` while shared. Body-side tool. |
| `threadId()` | `number` | The calling thread's OS thread id — **on the emb side**. From inside a body use `g.threadId()` (§3.2), which reports the executing worker. |
| `version` | `string` | Native-driven feature constant. |
| `conduit(opts?)` | `Duplex` + methods | The standalone conduit stream view: `bind(res)`, `feed(chunk)`, `feedEof()`, `abort(msg)`, `setBudget(n)`, `query()`, `pending()`, `flush()`, `drainAll()`, `forcePending()`, `drive(tasks)`, `close()`, `id`, `backpressured`. A real `stream.Duplex` — bind it, for-await it, listen for `drain`/`end`. |
| `conduitDrive(tasks, expectedId?)` | `Promise[]` | Drive already-created endpoint ids (`[fn, id]` tuples). |
| `makeMessagePort(id)` | `EventEmitter & { postMessage }` | MessagePort-style main↔body messaging (modeled on `worker_threads`): structured clone, ArrayBuffer transfer supported; the body receives with `await conn.recv()`. |
| `create_conduit_endpoint()` / `__wrap_conduit_endpoint(id)` / `close_conduit_endpoint(ep)` | wrappers | Low-level endpoint plumbing — only the plain-Number `id` ever crosses an isolate boundary. |

Internal plumbing (documented, `__`-prefixed, used by the wrapper and the test harnesses):
`__drive_persist`, `__conduit_bind/drain/query/set_budget/feed/feed_eof/abort/bind_msgs/
post_to_body`, `__drive_rearm`, `__drive_depth_probe`, `__concurrent_entry`, `__m2_probe`
(permanent regression gates).

### 3.2 Body-side surface (what runs inside a green thread)

| Available | Via |
|---|---|
| `require('node:fs')` and other builtins | RPC bridge — module code executes on the emb realm (the only safe place for native-binding modules). |
| `require('./my-util')` — userland `.js`/`.cjs` | **Tier-1 feed**: the source is fetched from the emb realm and compiled + executed **on the body's own OS thread**, with per-body caching, cycle handling, and dependency recursion through the same bridge (§7.2). Resolution base = the calling module's directory. |
| `setTimeout` / `setInterval` / timers | native bridge (a green-side timer registry + a main-loop mailbox serviced by the daemon loop). |
| `g.spawn` / `g.spawnAll` / `g.yield` / `g.addrOf` / `g.cowCloneOf` / `g.version` | the **`g` shell** — a per-body binding object installed into every body realm (registered at `src/green_threads.cc:12874-12891`, installed under every alias: `g`, `green_threads`, …). |
| `g.threadId()` | the OS thread **executing this body** (a direct green-side native — not an RPC round-trip). This is how the streaming example proves its fan-out ran on distinct workers. |
| `conn` (conduit mode only) | `conn.read()`, `conn.write(chunk)`, `conn.postMessage(msg, [transferList])`, `await conn.recv()` — parks the body on budget/backpressure, resumed by the main loop. |
| markers as parameters | conduit mode auto-resolves them; one-shot bodies resolve them themselves via `__rpcLive`. |

**Not** available in a body: `process`, `console` (by design — a body is not a process).
Diagnostics ride a main-realm log marker instead (§6.3). `require` of a `.mjs`/`.json`/native
module keeps the RPC path; `import()` inside a body is not supported yet (documented follow-up).

### 3.3 The three execution shapes

```js
// 1. SYNC body — cooperative interleave on a single C++ stack (no setjmp/longjmp):
g.spawn(() => { heavyPureCpuWork(); g.yield(); moreWork(); });

// 2. ASYNC body — the worker-pool drive: every await parks, freeing its worker;
//    a later tick resumes it. I/O + CPU continuations run in true parallel.
g.spawn(async (url) => (await fetch(url)).text());

// 3. CONDUIT body — streaming with backpressure; the body just uses `conn`:
const { promise } = g.spawn(async (url, conn) => {
  const res = await fetchPage(url);          // marker: main-realm fetch
  await conn.write(res.text);                // parks when the budget/res is full
  conn.postMessage({ done: true });          // structured-clone message to the main loop
}, { res });
```

### 3.4 The showcase: a fully streaming HTTP server

`examples/gt_hn_stream_server_example.js` (+ `gt_hn_stream_server_utils.js`) — every request
fans out **one green thread per story** on the pool; each body fetches its article + comments
through the main-realm marker, parses the HTML **in-body** (helpers `require`d in-body), and
each settle streams one NDJSON row. The caller sees a `meta` row immediately, story rows in
**settle order** as bodies finish, then a summary with the body-thread histogram:

```js
const fetchPage = (url) =>                       // the main-realm fetch marker
  fetch(url, { headers: { 'user-agent': UA }, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) })
    .then((r) => r.text().then((text) => ({ status: r.status, text })));

async function storyWorker(fetchPage, id, title, url, commentsUrl, maxText) {
  const startedAt = Date.now();
  const { toRawText, extractTitle } = require('./gt_hn_stream_server_utils');  // IN-BODY
  const article  = await fetchAndParse(url, 'article');
  const comments = commentsUrl === url ? { ...article, reused: true }
                                       : await fetchAndParse(commentsUrl, 'comments');
  return { id, title, url, article, comments,
           thread: g.threadId(), startedAt, finishedAt: Date.now() };
}

// per story: one spawn → one row, streamed as it settles
const { promise } = g.spawn(storyWorker, [fetchPage, s.id, s.title, s.url, s.commentsUrl, MAX_TEXT], {});
promise.then((row) => send({ type: 'story', ...row }));
```

Run: `GT_NUM_WORKERS=4 out/Release/node examples/gt_hn_stream_server_example.js`, then
`curl -N 'http://127.0.0.1:8127/api/top?limit=4'`. Measured arrival timeline (live Hacker News,
4 stories, 4 workers):

```
 ms   0     100    200    300    400    500    600
      │      │      │      │      │      │      │
meta  ●(+83)
row1            ●(+176)  thread 1038417310   article+comments parsed in-body
row2                  ●(+239)  thread 599079043
row3                              ●(+405)  thread 2424967602
row4                                        ●(+578)  thread 1798082306
summary                                                 ●(+578)  ok=4/4
      └── the first row lands 402 ms before the last — genuine progressive streaming ──┘
```

4 rows → **4 distinct native thread ids** → the fan-out truly ran on 4 parallel OS threads.

---

## 4. How it works in the Node.js source

### 4.1 File map

| File | Role |
|---|---|
| `lib/green_threads.js` | the public wrapper (§3): spawn/spawnAll/conduit/MessagePort surfaces, the auto-park wrapper that injects a body's first `await`, marker auto-resolution, the backpressure relay (the `res.write() === false` → park → `drain` → resume logic lives here, with the no-drop contracts `drainAll`/`forcePending`). |
| `src/green_threads.cc` (~13k lines) | the runtime: native binding registration (the `g` shell at `:12874-12891`; module exports at `:13040-13071`); the spawn paths (`Spawn :12041`, `SpawnAll :9503`, `PersistDrive` for conduit); the drive machinery (`RunTasks :8265` creates the `std::thread` workers per drive, round-robin partition `:8252-8261`); per-body setup (`SetupAndRunGreenAsyncBody :12850` — own realm + `g` shell + a GC-pause window around allocation); isolate lifecycle (Genesis ~3.5 ms/isolate `:578`; reuse across runs `:5518`, opt-out `GT_NO_WORKER_ISOLATE_REUSE :5485`; "never Disposed between runs" `:5766`); the RPC bridge (`EmbRpcServiceRequire :3122` and the Tier-1 feed resolver `:5043-5161`); capture anchors for relative-path resolution (`GreenCaptureEmbLoader :619-652`). |
| `src/green_threads_gc.{cc,h}` | the GC protocol: `GreenGCPause` windows and the rule that green-isolate drains are *deferred* while a drive worker holds the mutator lock — the main thread never blocks on a green isolate's GC. |
| `src/green_conduit_endpoint.{cc,h}` | conduit endpoints: live **outside the V8 heap** (only a plain-Number id crosses an isolate boundary), with a structured-clone wire built on V8's generic `ValueSerializer` (`:1411-1444`) — which is why markers, strings, and `{kind:'source'}` feed descriptors need no wire changes. |

### 4.2 Spawn lifecycle, annotated

```
caller (main event loop)
  │  g.spawn(body, args[, opts])                 lib/green_threads.js
  ▼
auto-park wrapper (injects the first await) → native.spawn / __drive_persist
  ▼
src/green_threads.cc
  ├─ closure lift: free variables + spawn args captured (markers classified)
  ├─ isolate pool: EnsureWorkerIsolates — Genesis (:578) or reuse (:5518)
  ├─ RunTasks (:8265): std::thread workers; body i → worker i % num_workers
  ├─ SetupAndRunGreenAsyncBody (:12850): OWN realm per body + g shell,
  │    inside a GreenGCPause window (GC cannot move fresh objects mid-install)
  ├─ drive passes: pump wakes → mutator lock → V8 scheduler runs / parks bodies
  ├─ require(): builtin → RPC bridge (:3122)   |   userland → Tier-1 feed (:5043)
  ▼
deps/v8/src/execution/  (see §5)
  ├─ GreenScheduler::Yield / BlockGreenThread — the fiber switch
  ├─ green-thread-asm.cc — the callee-saved register seam
  ├─ green-thread-execution.cc — the execution-state register arm
  ▼
settle: structured clone back to the main loop → Promise resolves / row streams
```

### 4.3 The conduit data path (streaming)

```
body ──conn.write(chunk)──► endpoint out_pipe (bounded, outside the heap)
   ▲                              │  main-loop drain runner (uv_async armed)
   │                             ▼
   │        'drain' event ◄── relay: res.write(chunk)
   │                              │  res.write() === false  (a HINT — the chunk is
   │                              ▼   already buffered; advance PAST it, never re-write)
   └── body PARKS ◄── budget exhausted / backpressure flag
       (the res 'drain' event re-arms the drive set → the parked body resumes)
close(): drainAll (entire native backlog) + forcePending (retained chunks) + res.end
         — the no-drop contract: a byte produced is a byte delivered, exactly once.
```

---

## 5. How it works in the V8 source

Green threads are not a Node-only trick — the scheduling primitives live in V8 itself, under
`deps/v8/src/execution/`, gated by two build defines (`V8_ENABLE_GREEN_THREADS`,
`V8_ENABLE_GREEN_WORKER_EXECUTION_STATE`; declared in `common.gypi`, emitted by
`tools/v8_gypfiles/features.gypi`, arch-conditional: ARM64 everywhere + x64-Linux).

### 5.1 File map

| File | Role |
|---|---|
| `green-thread.h` / `green-thread.cc` | core primitives: `GreenThread` states, the register spill area (`kGreenRegsSize = 696` bytes: 168 GPR + 8 pad + 512 NEON + FPSR + FPCR), 16 KB initial stacks with 4 KB guard pages (`kGreenThreadStackInitial` / `kGreenThreadGuardSize`), the 256-deep run queue (`kGreenQueueCapacity`), execution-state register mask bits (root / cage / bytecode / dispatch), and the per-worker handle-scope routing gate (`SetIsolateHandleScopePerWorker :34` — while N OS workers run bodies concurrently, each worker gets its own handle cursor). |
| `green-thread-scheduler.h` / `.cc` | `GreenScheduler`: `Yield()` (switch to the next green thread) and `BlockGreenThread(gt)` (a body parking on an external event — I/O — leaves the run queue; a later tick re-links it). Link/unlink happens on the worker thread only. Stack-switch page constants at `:47-66`; `CreateThread` at `:140-171`. |
| `green-thread-asm.cc` | the context-switch seam: pure-assembly leaf functions that save/restore the full callee-saved register set (ARM64: x19–x30 + sp; the ARM64 procedure-call standard's reserved registers). This is where a parked body's machine state actually lands. |
| `green-thread-execution.cc` | the execution-state transport: a reserved callee-save register (x25 on ARM64; r12 on x64) carries the per-worker `ExecutionState` block across C calls, so V8 internals always see the *right* execution state when a green body is mid-flight. |
| `green-thread-cow.h` / `.cc` | copy-on-write heap isolation (§2 vocabulary): shared-view semantics + private-clone-on-write, with live and TurboFan-level tests (`green-thread-cow-live-test.cc`, `green-thread-turbofan-cow-deep-test.cc`). |
| `green-processor.h` / `.cc` | the `GreenProcessor` abstraction — the run-queue owner that schedules green threads onto OS workers. |
| `green-thread-tests.cc`, `green-thread-hello-world.cc` | V8-side tests/demos (run in V8's own build context — Node consumes the primitives, it does not re-run V8's gtests). |

### 5.2 Touch points inside V8 proper (outside the green-* files)

| Site | Why it matters |
|---|---|
| `execution.cc:363` | the JavaScript-execution assertion understands green mode — a body running on a worker passes the same internal consistency checks as main-thread JS. |
| `deoptimizer.cc:1321-1329` | when optimized code deoptimizes mid-body, the execution-state register is **re-armed** — proven under `--deopt-every-n-times=1`: 5000 context-switch rounds, 698 deopts observed, the seam stayed stable. |
| `microtask-queue.h:46-54` | V8's per-queue re-entrancy guard: microtask checkpoints silently no-op while a queue is draining. This is *why* the settle-reaction fix needed a private microtask queue on a hidden context (§7.3). |
| `cleanup_queue-inl.h:24` | the cleanup-hook `CHECK` that made cross-thread TLS handshakes abort — the bug the per-Environment root-cert-store campaign cured (§7.1). |

### 5.3 The division of labor

**V8 owns the machine-level primitives** — fiber states, register-level context switches, the
execution-state transport, CoW heap isolation, run queues. **Node owns everything around them** —
the isolate/realm lifecycle, the OS-thread pool, the RPC bridge and module feed, the conduit
wire, the GC protocol, and the public API. The seam between the two trees is small and explicit
(`green-thread-asm.cc` + the execution-state register), which is exactly why the whole runtime
could be hardened, ported to a second architecture, and proven — the seam was instrumented and
tested directly (§7.5).

---

## 6. End to end: what the streaming server actually does

1. **Main realm** fetches the HN home page (real `fetch` — the main thread has a real event loop
   and undici), parses story ids/urls with a regex, sends the `meta` NDJSON row immediately.
2. **Per story**: `g.spawn(storyWorker, [...], {})` — one green thread on the pool. The body's
   first parameter is the `fetchPage` **marker** (a main-realm callable); its HTML helpers come
   from an in-body `require('./gt_hn_stream_server_utils')` (§7.2) — pure JS, dependency-free,
   compiled on the worker's thread.
3. **Each body** fetches its article + comments pages through the marker, parses in-body, stamps
   `thread: g.threadId()` and start/finish timestamps, and settles.
4. **The caller** streams one row per settle (`res.write(JSON.stringify(row) + '\n')`), in settle
   order — the first row lands hundreds of ms before the last — then a summary row with the
   body-thread histogram and totals, then `res.end()`.
5. **Observability**: `GT_LOG=1` adds a timestamped event timeline (`start`, `before fetch`,
   `fetch done`, `extract`, `finish`, `row sent`) from **one main-realm clock**; with the flag
   off, the body-side log helper is a no-op — zero RPCs. Logs go to stderr; informational output
   (the startup banner) goes to stdout — clean stream discipline.

**Why per-story `spawn` instead of `spawnAll`**: `spawnAll` drives a batch and resolves all
results at once — the rows could not stream. Per-story spawns settle individually, so the
response is genuinely progressive. **Why the fetch marker**: in-body `fetch` parks on undici
internals (the internal module is unreachable from a green realm); the marker rides the
sanctioned RPC path instead. Both choices are documented in the example's header comments.

**Performance, measured (cold-vs-warm experiment).** Worker isolates are cached across requests
(reuse path `:5518`; "never Disposed between runs" `:5766`); one-time Genesis ≈ 3.5 ms/isolate.
Cold request: meta→first-body-start 29 ms; warm: 18 ms — the ~11 ms delta is the one-time
Genesis, nothing else. The ~45 ms fan-out spread between bodies is per-body own-realm setup
(`SetupAndRunGreenAsyncBody :12850`) — recurring by design (isolation costs a realm) and small
next to 73–834 ms network fetches. Request-to-request total variance was pure HN network
variance (row spread 319 vs 915 ms), not runtime. Nothing wasteful was found; the numbers are
internally consistent (log gaps match reported fetch durations to the millisecond).

---

## 7. Campaigns: every problem we hit, the approach we chose, and the evidence

Each entry: **problem** (plain English) → **why this approach** → **evidence** (executed gates).
Campaign records live in `CEO.md` (items 1–21); designs in `plans/`.

### 7.1 The cross-thread TLS abort (per-Environment root cert store)

**Problem.** A TLS handshake initiated from a second thread could abort the whole process: the
cleanup-hook bookkeeping is thread-local, but the registration is per-Environment — the second
thread's handshake double-inserted the root-cert-store cleanup entry and hit a `CHECK` abort
(`cleanup_queue-inl.h:24`). Green-thread HTTP clients make this reachable on the first
handshake from any second thread.

**Why this approach.** An independent AI reviewer (Codex, gpt-6-sol) adjudicated the design
space over **5 plan rounds**: the borrowed-store idea does *not* fix the race; a
**per-Environment side table** does. The plan (`plans/crypto-per-env-root-cert-store.md`) landed
on: a table mapping `Environment* → store state` + a table mutex; an **owned-reference
acquisition API** (`AcquireRootCertStore`) that makes acquire-and-reference atomic under the
state mutex, so a concurrent reset can never hand out a dying store; a reset entry with a
per-slot distinct-owned-reference contract; comparison sites left borrowed and advisory (worst
case = one extra private copy, **never a use-after-free**). A hard gate required proving the
teardown-exclusivity assumption *before* the change — and that proof surfaced a real gap: the
persistent (conduit) drive was main-thread-only *by comment*, nothing enforced it. That became
the **guard commit** (`a9fc4ca52fe`), landed first by user choice, closing the boundary by
construction.

**Evidence (all executed).** A hermetic C++ test written first (TDD) reproduced the production
signature pre-fix: exit 134, SIGABRT at `cleanup_queue-inl.h:24` → green post-fix. `NodeCrypto*`
cctests 7/7; full cctest **194/194**; the TLS set-default-CA JS family 11/11 (extended 14/14);
a TLS/HTTPS/openssl sweep **280/280 "All tests passed"**; the conduit acceptance matrix 30/30;
a main-thread repro proving 4 handshakes on one Environment.

**The sign-off fight.** An independent implementation review returned **REVISE** with two
blocking findings. We verified both against source instead of complying blind or dismissing:

- *Finding 1* (claimed use-after-free in the concurrent-reset test) assumed
  `X509_STORE_add_cert` **consumes** the caller's certificate reference. The bundled OpenSSL
  source disproves it: `x509_store_add` (`deps/openssl/openssl/crypto/x509/x509_lu.c:386-426`)
  calls `X509_OBJECT_up_ref_count` **before pushing** (`:404`) — the store holds an independent
  reference. Under the claimed semantics the *production* code would have been double-freeing
  for years (the pre-fix upstream pattern is identical), and the flagged test would crash
  deterministically on iteration 2. It passes 100/100 iterations with exact-count assertions.
- *Finding 2* (claimed post-reset mutation hazard) described behavior in **byte-identical
  pre-existing code** — the comparison logic is unchanged by the commit (comments only); the
  plan's §4.4 explicitly anticipated the scenario and its safety claim is memory safety, which
  holds. Hardening it is a logged follow-up, not a blocking defect.

Round 2 verdict: **APPROVED — both findings conceded** ("I relied on the wrong ownership
model"). The lesson is the process: findings are resolved by evidence, never by authority in
either direction.

### 7.2 In-body `require` (the Tier-1 source-feed bridge)

**Problem.** A body's `require` was RPC-only: builtin and module code both executed on the
**emb realm** (serialized across bodies), relative specifiers resolved against the working
directory rather than the module's directory, and `import()` inside a body was universally
`Not supported`. The developer experience: every helper had to be re-declared inline in every
worker, because module-scope bindings do not survive the closure lift.

**The probe lineage (evidence before design).**

| Probe | Finding |
|---|---|
| boundary probe | `require('node:os')` works in-body — but module-scope free variables do not lift; `__dirname`/`__filename`/`require.main` are `undefined` in-body. |
| location probe | required-module functions execute on the **emb thread** (a thread discriminator proved it: the helper answered with the main thread's id, not the body's) — via the bare `loader(name)` RPC call (`green_threads.cc:1386-1390`), which loses the entry-module binding → working-directory resolution. |
| import probe | **all** `import()` forms → `Not supported`. Root cause: zero ESM wiring in the green path — Node wires the dynamic-import host callback during normal bootstrap (`module_wrap.cc:1220-1234`), which green isolates never go through. |
| feedin probe | module source passed as a **string** and compiled through a wrapper **executes in-body** — the discriminator returned the body's thread id. ESM *syntax* fails in a wrapper (module-level syntax needs V8's C++ module machinery). |

**Why this approach.** Three scales were on the table: a one-line loader-binding fix (fixes
resolution but module code still runs on emb — not the prize); the endgame own-heap isolate per
body (subsumes everything but is a large bootstrap project); or the chosen **Tier-1: a hybrid
source-feed resolver inside the require bridge itself**. Every mechanism Tier-1 needs was
already proven (the lift compiles source in-body; strings round-trip over the structured-clone
wire; the RPC channel exists) — so the native-looking UX ships *now*, and the endgame subsumes
it later without UX churn. The magic belongs in the bridge, not in user code or a build step:
the developer writes `require('./util')` and nothing else.

**The design.** The emb side classifies the specifier via a captured anchor module:

```
worker body: require('./util')
        │
        ▼
  ┌──────────────────── classify (emb side) ────────────────────┐
  │ node:* / internal / native / .mjs / .json → RPC path UNCHANGED│
  │   (module code runs on the emb realm — the only safe place   │
  │    for native-binding modules)                               │
  │ userland .js / .cjs → FEED path                              │
  └──────────────────────────┬────────────────────────────────────┘
                             ▼
   emb reads the source (real fs; resolution base = the CALLING module's dir)
                             │
              {kind:'source', path, source, name}
              (rides the existing structured-clone wire — NO wire change)
                             ▼
   body compiles (v8::Script::Compile — the same in-body compile precedent
   the closure lift established, execution-state-safe) in a CommonJS wrapper
   + an injected hybrid require
   (dependencies recurse through the same bridge) + a per-body registry
   (register-before-run; cycles settle with partial exports; failed loads
   are EVICTED, mirroring Node's own loader semantics)
                             ▼
   real in-body exports — module code runs ON THE BODY'S OS THREAD
```

Bonus: the capture anchoring (rooting the embedding isolate + context unconditionally, anchoring
`globalThis.module`) also cured a **pre-existing hang** — in-body `require` under `node -e`
blocked forever because the pump gated on an empty context persistent. Test T2 now proves it.

**Honest borders (documented, not hidden):** native modules stay emb-side; ESM syntax needs the
C++ module machinery (follow-up F2); per-body copies mean module state diverges between bodies
(fine for pure helpers — a contract for stateful singletons); `.js` inside `"type": "module"`
packages now feed and surface a SyntaxError envelope (F5); shebang sources fail compile (F6).

**Evidence.** The T1–T12 matrix green — including the thread discriminator (fed module code
answers with the **body's** `g.threadId()`, which an RPC-bridged module could not fake); green
suite **18/18**; conduit **30/30**; full cctest **194/194**; an independent reviewer subagent
verified every claim against source — **VERDICT: APPROVED**, the GC-safety invariant holds (the
feed path carries strings and JS objects only — no emb handle reaches the body isolate). Nine
non-blocking review findings adjudicated: 2 fixed in-commit, 2 documented, 5 accepted. Commit
`b010e09d34b`: 15 files, +1264/−92.

### 7.3 The hardening campaigns (foundation cures)

| Problem | Root cause | Chosen approach — and why | Evidence |
|---|---|---|---|
| Errors arrive as `{}` | Error properties are non-enumerable; the structural copy drops them | Faithful reconstruction at the settle boundary (same recipe as the conduit path) — not a new serialization | concurrency test rc=1 → rc=0 (hypothesis held) |
| Lost-wake hangs under stress | A wake-up lands after the drive pass already scanned; the platform drops notifications under contention | **Flag-only wake** + bounded condition-variable re-check. Why flag-only: reactivating a thread from the worker's own pass is the invalid-argument crash class — isolation-proven **0/10 flag-only vs 1/5–3/5 with reactivation** | 0 hangs across 256 stress + 76+ sequential runs (pre-fix: 1/16, 3/40, 6/80, 5/96) |
| Second-drive wedge (settle never published) | A round-2 spawn runs *inside* `RunMicrotasks`; V8's per-queue re-entrancy guard silently no-ops microtask checkpoints → the settle reaction never runs → main joins forever | Settle reactions ride a dedicated hidden context with a **private microtask queue**. Why not the public API: `SetMicrotaskQueue`'s api-check is unsatisfiable on any thread touching emb during a drive — two FATALs proved it | minimal repro 10/10; new settle gate T1–T4 |
| Body blur-through under stress (rc=1) | The lost-wake fix invalidated the resolve precondition: registration self-wakes run passes with **no capacity info** → unconditional resolve let bodies blur through the whole outbound stream | **Capacity-gated resolve via drain generation** — snapshot the generation under the outbound mutex with the park decision; resolve only on abort / terminal close / real drain | worker rc=1: 15/160 pre-fix → **0/160**; stress2 80/80 |
| GC FATAL under extreme load (~0.3–0.4% of trials) | Main runs `Heap::CollectGarbage` on a green isolate while a drive worker checkpoints JS on it; GC takes no mutator lock | **Foreground-drain gate** — green-isolate drains *defer* while a pass holds the lock; main never blocks (it is the sole RPC servicer) | 0 across ~1120 post-fix trials vs ~2/18 processes pre-fix |
| Class-definition UAF FATAL | The prime window ran **without** an always-allocate GC-free window → background scavenge relocated fresh class maps → stale map pointers | Arm always-allocate over all green isolates for the whole prime loop (heap grows instead of collecting) | **0 crashes / 1200 heavy trials vs 8/8 sibling crashes pre-fix**; 0 scavenges inside any of the 1200 prime windows |
| Relay OVER-landing (+24K–+53K bytes on the wire) | `res.write() === false` is a backpressure **hint** — the chunk is already buffered — but the relay retained it and re-wrote it on drain | Advance **past** the buffered chunk (`slice(i + 1)`); retain only the un-written remainder. Three test mocks that "rejected on false" (a contract no real Writable implements) were corrected to faithful buffer-on-false — **they had masked the bug** | byte-exact gate across fast/1M/2M throttling; proven non-vacuous by revert→rebuild→restore (buggy binary FAILED +53248/+20480; restored PASSED); wire: 4,124,672 B observed pre-fix vs 4,096,000 nominal → EXACT |
| Relay UNDER-landing (6 parallel throttled clients) | A **named** function expression `pending()` shadowed the closure array → returned the function's arity (0); other streams' global rearms blurred this body to completion while its tail sat in the buffer → lost at close | Unnamed method (shadow eliminated) + a terminal force-delivery wired into both close paths (no-drop contract); needed ≥3 concurrent streams — matches the observed threshold | parallel byte-exact gate; native layer exonerated by trace (enq=1000 drn=1000, all drop counters 0) |
| Late-consumer conduit wedge/OOM (a 4.3 GB bisect case) | The consumer arrived after settle; the overflow was unbounded | Full-drain on close + a **64 MiB bounded** overflow cap | acceptance 25/25 (pre-bound) |

### 7.4 The platform campaigns

| Campaign | Problem | Chosen approach — and why | Evidence |
|---|---|---|---|
| **Pool-aware conduit drive (X8)** | Two spawn paths existed (blocking one-shot vs single-threaded conduit drive) — violating the one-mechanism rule — and the worker pool sat idle (spider: 12 bodies on worker 0, **3 workers idle**) | Parallelize the conduit drive on the shared grouped heap, porting the proven guards (per-isolate partitions, mutator-lock skip, CAS allocation, GC-free windows, GC pause protocol). Why before own-heap isolates: contain the heap-model swap *after* unification. Side cure: three affinity-construction sites never stamped the owning worker → persist events stranded forever; the drive-depth counter became thread-local (pool concurrency ≠ nesting — the gates stayed unweakened) | Spider spread **3/3/3/3 across 4 workers** (was 12/0/0/0); green-body busy 6737 ms vs wall 1762 ms = **overlap ×3.8**; acceptance **ALL_GREEN 30/30** |
| **x64 port (X1–X5)** | Green threads were ARM64-only; the execution-state transport needed a register that survives C calls | **Reserved callee-save register (r12)** — the ARM64 x25 design ported. Why not thread-local storage: V8 codegen has zero segment-addressing support on either arch. Why not an isolate-root offset: blocked under the shared-group topology (it becomes *free* under the own-heap endgame — strategic convergence). Platform gate: ARM64 everywhere + **x64-Linux**; x64-macOS stays OFF (TLS mechanism unverified — an honest scope decision) | cross-compile + disassembly layout proof (caught a real constexpr bug); first-ever x64 compile of all 8 V8 green TUs (0 errors; a latent glibc macro collision found+fixed); first-ever x64 compile of all 3 Node green TUs (1 hard cast bug + 91 unused-result + 4 template-deduction sites fixed); compile-database proof: 3331 rows = 3321 + **exactly the 10 green TUs**, all carrying both defines |
| **Concurrent-spawn deadlock (X7.3a)** | K concurrent spawns in a tight synchronous loop hang forever, in every GC mode — main blocks on the mutator lock while the drive worker holds it and waits for an RPC only main can service | **Service-while-wait**: the drive try-locks; while busy it services pending RPCs (emb-isolate JS only — no service path takes the mutator lock) with 250 µs backoff. Why not releasing the lock: audited **unsafe** — a worker parked mid-isolate + concurrent isolate entry = corruption | the concurrent-spawn repro passes in both GC modes; uncontended spawns take the first try-lock (zero overhead) |
| **Context-switch seam (Fix C / X7.5, deliverables F1+F2)** | An intermittent `std::terminate` in the RPC wait path (~6% of suite runs); the delete hypothesis was disproven by registry+canary evidence → a platform-level spurious condition-variable error on a valid completed RPC now leads; the endgame is mid-native-callback suspension | **F1**: the context-switch seam **proven in-V8** — pure-asm leaf functions, full callee-saved set incl. the execution-state registers, ported into `deps/v8/src/execution/green-thread-asm.cc`. **F2**: the full ARM64 procedure-call-standard capture (integer + floating-point registers, a 192-byte buffer — the FP gap was real per the standard; the integer-only F1 spike hid it) + a deopt round-trip proof | seam tests green (3 park/resume rounds in real bodies; **5000 seam rounds under forced deoptimization, 698 deopts observed, seam stable** — the re-arm after deopt is handled by V8's deoptimizer itself, `deoptimizer.cc:1321-1329`); conduit 30/30 no-regression |
| **Green timers (X7.6)** | `setTimeout` in a body threw `ReferenceError: ErrorCaptureStackTrace` (the re-parse lift lost V8's internal pre-built intrinsics) and nothing could *service* a green timer list | Native bridge: four natives + a green-side registry + an emb-side `uv_timer` mailbox on the **daemon loop** (not the default loop — a one-shot drive *blocks* the main loop inside the drive call, so a default-loop timer could never fire while a body is parked); body-scoped cancel-on-settle | the timer gate wired; two verification bugs root-caused and fixed (the lift overwrote the native → an authoritative pre-install check moved to pass 2b; a process-exit deadlock → a referenced async handle cured) |
| **Stream-bridge investigation (X7)** | A suspected emission gap: async stream events not reaching bodies | **Disproven on first contact** — the delivery spine already works end-to-end; the "zero data events" probes were a measurement artifact (a green-realm `Uint8Array` stringified as comma-joined numbers). Honest correction recorded; the probes were promoted as permanent gates; a real leak found in the process was fixed (destroy-on-settle) | 301 data events / 76890 B byte-exact; 2000/2000 lines, parks=19, byte-exact |

---

## 8. Stats and runtimes

### Suite state (final binaries — all executed, nothing claimed on inspection)

| Gate | Result |
|---|---|
| Conduit acceptance matrix | **ALL_GREEN 30/30**, rc=0 |
| Green-threads parallel suite | **18/18** "All tests passed" |
| Full cctest | **194/194** |
| `NodeCrypto*` cctests | 7/7 |
| TLS set-default-CA family + openssl options | 11/11 (extended 14/14) |
| TLS/HTTPS/openssl JS sweep | **280/280** "All tests passed" |
| In-body require matrix | T1–T12 green |
| Heavy trials (8×150×4) | **1200/1200**, 0 Fatal, 0 BAD |
| Stress2 | 80/80, rc1=0, hang=0 |
| Lost-wake cumulative | 0 hangs / 256 stress + 76+ sequential runs |

### Real-workload timings (live Hacker News, `GT_NUM_WORKERS=4`)

| Metric | Value | Meaning |
|---|---|---|
| meta row arrival | +83 ms (limit=4) | home fetch + parse; first byte to the client |
| story row arrivals | +176 / +239 / +405 / +578 ms | settle-order streaming; **402 ms spread** |
| distinct body threads | 4 | one OS thread per story body — real fan-out |
| summary | +578 ms, ok=4/4 | fan-out total 514 ms |
| fetch durations | article 73 / 81 / 834 ms; comments 329 / 486 / 95 ms | network-bound, internally consistent |
| cold vs warm meta→first-start | 29 ms vs 18 ms | ~11 ms one-time isolate Genesis, cached after |
| pool-aware drive overlap | green-busy 6737 ms vs wall 1762 ms = **×3.8** | ≈4 workers in parallel |
| deopt proof | 5000 seam rounds, 698 deopts, stable | the register seam survives optimization churn |

### Commit sizes (this arc)

| Commit | Scope | Size |
|---|---|---|
| `1ca10e3f8ce` streaming HN server | examples | 1 file, +472 |
| `a9fc4ca52fe` owning-boundary guards | src | 4 files, +260/−4 |
| `172fe7cd522` per-Environment cert store | crypto + tests + plan | 6 files, +1387/−110 |
| `b010e09d34b` in-body require (Tier-1) | src + tests/fixtures + plan + record | 15 files, +1264/−92 |
| `cbda2f622b2` example adopts require + logging | examples + plan | 3 files, +282/−1 |
| `fdbe4f146f0` banner → stdout | examples | 1 file, +1/−1 |

---

## 9. Before / after (plain English)

| | Before | After |
|---|---|---|
| Parallel async work | `worker_threads` (heavy, message-passing only) or processes | **One mechanism**: `g.spawn(fn, ...)` — cooperative bodies on an OS-thread pool, cheap switching, true wall-clock overlap (×3.8 measured) |
| `require` in a body | RPC to the emb realm (serialized), working-directory-relative paths; `import()` unsupported | builtins: same honest RPC. **Userland `.js`/`.cjs`: fed and compiled on the body's own thread**, module-relative resolution, hybrid dependencies, cycles, eviction — native-looking `require('./util')` |
| Helpers in workers | re-declare inline everywhere (the closure-lift limitation) | `require('./gt_hn_stream_server_utils')` — one shared module, in-body |
| TLS from a second thread | **process abort** (duplicate cleanup-hook CHECK) | per-Environment root cert store; owned-reference acquisition; 280/280 sweep + 194/194 cctest green; a hermetic test proves red→green |
| Spawn boundaries | the persistent drive was main-thread-only *by comment* | owning-boundary guards enforce it by construction |
| Streaming servers | batch spawn = all-at-once; in-body fetch parks | NDJSON streams item-by-item (first row 402 ms before the last); backpressure byte-exact under throttling |
| Errors across the boundary | `{}` | real Errors (name/message/stack reconstructed); BigInt, null/undefined faithful |
| Observability | none | `GT_LOG=1` event timeline from one main-realm clock; zero RPC cost when off; clean stdout/stderr split |
| Pool utilization | conduit drive: 1 thread, pool idle | pool-aware drive: bodies spread across workers, overlap ×3.8 |
| Architecture honesty | two spawn paths, legacy bridges, escape hatches | one spawn mechanism; the sync path and legacy require bridge **deleted**; no env tricks to pass tests |

---

## 10. How we know it's true (verification discipline)

1. **Test-first where a bug exists.** The TLS campaign's hermetic cctest was executed *pre-fix*:
   exit 134, SIGABRT at the exact production signature — only then was the fix written. A gate
   that stops proving its property is a failed mission.
2. **Acceptance matrices before landing.** Every campaign ends with the full gate set run on the
   final binary (conduit 30/30, green suite, cctest, JS sweeps) — never on a "should be fine"
   assumption.
3. **Independent review.** An external AI reviewer (Codex, gpt-6-sol) reviewed the TLS plan over
   **5 rounds** (REVISE→…→APPROVED) and the implementation over **2 rounds** (REVISE→APPROVED
   after source-level rebuttal). Subagent reviewers verified the Tier-1 diff claim-by-claim
   against source. Findings are adjudicated with evidence — never complied with blind, never
   dismissed on argument.
4. **Non-vacuous gates.** The relay byte-exact gate was proven by revert→rebuild→restore: the
   buggy binary FAILED (+53248/+20480), the restored binary PASSED. Mocks that masked bugs were
   corrected to faithful stream semantics.
5. **Build discipline.** Parallelism capped (`ninja -j20` — a 30-core box OOM-killed sessions
   before), one build at a time, output captured via `tee` (piping through `head` kills the build
   mid-link), the link step confirmed, process-hygiene checks bracketing every run.
6. **Verify, never trust.** A worker's "done" is an input, not a finish line; the coordinator
   re-runs the matrix personally before any commit. One fabricated report was caught by forensics
   early in the mission — the discipline is permanent.
7. **Honest corrections on the record.** The X7 "emission gap" was disproven on first contact
   (measurement artifact) and corrected in the campaign record; a copy-on-write scenario failure
   discovered *after* a completion claim was triaged, disclosed, and fixed; every documented
   residual stays visible.

---

## 11. What's next (documented, not queued silently)

| Item | Shape |
|---|---|
| **Own-heap isolate per body** (the endgame; the Node `worker_threads` recipe at `src/node_worker.cc:180-195`) | subsumes the require bridge natively (workers `require('fs')` **and** `import()` via full bootstrap); retires the feed path; makes the x64 isolate-root offset transport free |
| **In-body ESM** | C++ `V8::Module` + host link callbacks; the feed wrapper cannot carry module-level syntax |
| **Comparison-site trust isolation** (TLS follow-up) | the stale-comparison mutation is pre-existing upstream trust-semantics; hardening is a separate design |
| **F5/F6 border hardening** | type:module package resolution parity; shebang stripping in the feed wrapper |
| **RPC-wait hardening** | instrumentation shipped (named diagnostics); the fix awaits the mid-native-callback suspension landing (the seam is proven) |
| **Unification stages S2–S4** | route/retire the blocking spawn paths through the unified drive; collapse the library surface; examples/docs + full suite |
| **Closure-lift DX** | module-scope `require`'d constants still do not lift (an honest named rejection is in place); Tier-1 mitigates userland files — a fuller lift fix remains a candidate |

---

*Every number in this document traces to an executed gate, a committed log, a plan file
(`plans/`), or a campaign record in `CEO.md`. Nothing here is claimed on inspection.*
