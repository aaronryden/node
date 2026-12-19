# Green Threads in Node — Usage Guide

How to write correct, parallel green-thread code with this Node.js / V8 fork.

**Five minutes:** [`green_threads_starter.js`](./green_threads_starter.js) walks the
whole surface — spawn + `require()`, port messaging, conduit streaming with
backpressure — and exits with `STARTER_OK`. Runnable servers live in this directory:
[`green_threads_http.js`](./green_threads_http.js) and
[`green_threads_http_parallel.js`](./green_threads_http_parallel.js). The self-contained
conduit streaming example (real socket, real backpressure, prints `RESULT: ... PASS`) is
[`gt_conduit_real_http_example.js`](./gt_conduit_real_http_example.js). Per-request
green-thread streaming of a real FILE line-by-line into the response (slow-client
backpressure included) is
[`gt_conduit_http_file_stream_example.js`](./gt_conduit_http_file_stream_example.js).
A WHATWG-`fetch` spider — the main loop fetches the Hacker News home page, then
one green thread per story owns both of its child fetches (the story URL and
its comments page) through an `{kind:'fn'}` RPC fetch marker and parses them
to raw text in-body — is
[`gt_fetch_hn_spider_example.js`](./gt_fetch_hn_spider_example.js).

## Contents
- [What green threads are](#what-green-threads-are)
- [Enabling the feature](#enabling-the-feature)
- [The API](#the-api)
- [The one golden rule for HTTP servers](#the-one-golden-rule-for-http-servers)
- [Pattern 1 — one green thread per request (sync)](#pattern-1--one-green-thread-per-request-sync)
- [Pattern 2 — fan-out many bodies in one request](#pattern-2--fan-out-many-bodies-in-one-request)
- [Async bodies that run in parallel](#async-bodies-that-run-in-parallel)
- [Real awaited embedding I/O](#real-awaited-embedding-io)
- [Streaming between the main loop and a body (the conduit)](#streaming-between-the-main-loop-and-a-body-the-conduit)
- [Pitfalls (learned the hard way)](#pitfalls-learned-the-hard-way)
- [Verifying parallelism](#verifying-parallelism)
- [Testing](#testing)

---

## What green threads are

Green threads come in two shapes over **one mechanism**:

- A **sync body** is cooperative: it runs until it **returns** or calls
  `green_threads.yield()`, and the scheduler runs the *next* green thread on the
  same C++ stack (no `setjmp`/`longjmp`). Many sync bodies interleave on a
  single stack — heap isolation, not multi-core speedup.
- An **async body** is driven by a pool of green **OS workers**
  (`GT_NUM_WORKERS`, default 2; each worker owns its green isolate under
  `GT_ASYNC_WORKER_ISOLATES`, default on). Every `await` parks the body and
  frees its worker; a later tick resumes it — real parallelism for I/O and CPU
  continuations while the main event loop stays free.

Both shapes run green on a dedicated second isolate by default
(`GT_SHARED_HEAP=1`), and a body can `require()` any system library through the
single RPC path (see [Real awaited embedding I/O](#real-awaited-embedding-io)).
- **Copy-on-write (CoW) heap.** Each green thread owns an isolated view of the
  heap. Objects a thread never writes to stay shared with the main thread and
  other threads. The moment a thread stores into one of its own containers that
  object is cloned: later writes to the clone are invisible to everyone else, and
  writes the main thread makes are invisible to the thread.

## Enabling the feature

Green threads run by default; these flags tune the path:

| Flag | Effect |
|------|--------|
| `GT_SHARED_HEAP=1` | Bodies run on a shared CoW heap (shared across isolates). Required for parallel async-drive. **Default ON** — the node binary runs this way out of the box. Turn OFF per-process with `GT_SHARED_HEAP=0` to get the single-isolate (byte-for-byte unchanged) behavior. |
| `GT_NUM_WORKERS=N` | Number of OS workers driving the async-drive pool. **Default 2** — change per-process: `GT_NUM_WORKERS=8 ./out/Release/node <file>`. |
| `GT_ASYNC_WORKER_ISOLATES=1` | Gives each async-drive worker its **own** green isolate, so continuations actually run in parallel. Without it, async-drive continuations run serially (no wall-time speedup — measured `W1=714ms` vs `W4=704ms` vs `W8=135ms`). **Default ON** — turn OFF with `GT_ASYNC_WORKER_ISOLATES=0` for the single-green-isolate path. |

```sh
GT_SHARED_HEAP=1 GT_NUM_WORKERS=8 GT_ASYNC_WORKER_ISOLATES=1 ./out/Release/node <file>
```

## The API

`require('green_threads')` exposes:

| Function | Returns | Notes |
|----------|---------|-------|
| `spawn(fn, ...args)` | `Promise<any>` | Runs one body; resolves with its return value or rejects on throw. With a trailing conduit options object (`{ res }`) it returns `{ promise, channel, port }` and drives the body persistently (the body gets a green-local `conn` as its LAST arg). |
| `spawnAll(tasks)` | `Promise<Array>` | `tasks = [[fn, ...args], ...]`. Resolves to each body's result **in order** (every row is resolved for you). |
| `spawnDrive(tasks, opts)` | `Array<{ promise, channel, port }>` | Many conduit bodies at once; each gets its own auto-created conduit bound to `opts.res`. |
| `conduit(opts?)` | `stream.Duplex` | The main-loop stream view of one endpoint: `bind(res)`, `feed`, `feedEof`, `abort`, `setBudget`, `query`, `pending`, `flush`, `close`, `backpressured`. |
| `conduitDrive(tasks)` | `Promise[]` | Drive existing endpoint ids persistently: `[fn, numberId]` tuples. |
| `makeMessagePort(id)` | `EventEmitter` | `worker_threads`-style port for one endpoint: `'message'` events from the body; `port.postMessage(...)` → the body's `await conn.recv()`. |
| `yield()` | `undefined` | Cooperatively hand control to the next green thread. No-op from the main thread. |
| `addrOf(obj)` | `bigint` | The shared main-heap address of an object. |
| `cowCloneOf(obj)` | `bigint \| undefined` | This thread's private clone address after a write, or `undefined` while still shared. |
| `version` / `threadId()` | `string` / `number` | Feature detection and the OS thread of the caller. |

The `__`-prefixed exports (`__drive_persist`, `__conduit_*`, `__wrap_conduit_endpoint`, …)
are the internal bridge the public helpers are built on — consumed by the
regression gates, not by user code.

## The one golden rule for HTTP servers

> **Green bodies may only touch plain closure data and return plain data. The main
> Node event loop serializes the response — never hand `req`/`res` into a body.**

Within that, the single rule that bites people most:

**Do not destructure a `green_threads` helper into a body closure.**

```js
// WRONG — corrupts the binding's `native` object → "native is not defined"
const { yield } = require('green_threads');
function body() { yield(); }

// RIGHT — call helpers via the module object
const g = require('green_threads');
function body() { g.yield(); }
```

## Pattern 1 — one green thread per request (sync)

```js
'use strict';
const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const g = require('green_threads');

const PORT = Number(process.env.PORT) || 8124;

// Iterative bigint Fibonacci (exact past Number.MAX_SAFE_INTEGER).
function fib(n) {
  let a = 0n, b = 1n;
  for (let i = 0; i < n; i++) { const t = a + b; a = b; b = t; }
  return a;
}

// Runs as a green thread. `fibN` arrives as the body's argument.
function fibToFile(fibN) {
  const file = path.join(os.tmpdir(), `fib-${crypto.randomBytes(4).toString('hex')}.txt`);
  fs.writeFileSync(file, fib(fibN).toString()); // sync I/O, finished before return
  return path.basename(file);                    // plain string → main loop serializes
}

const server = http.createServer((req, res) => {
  if (req.method !== 'GET' || !req.url.startsWith('/fib')) {
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('usage: GET /fib?n=<0..80>\n');
    return;
  }
  const url = new URL(req.url, 'http://localhost');
  const n = Math.max(0, Math.min(80, Number.parseInt(url.searchParams.get('n') || '30', 10) || 30));

  const fileName = g.spawn(fibToFile, n);   // one green thread per request
  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end(`${fileName}\n`);                  // main loop writes the response
});

server.listen(PORT, () => console.log(`listening on :${PORT}/fib?n=30`));
```

## Pattern 2 — fan-out many bodies in one request

```js
'use strict';
const http = require('http');
const g = require('green_threads');

const PORT = Number(process.env.PORT) || 8124;
const NUM_WORKERS = Number(process.env.GT_NUM_WORKERS || '2');

function heavyCompute() {
  let a = 1;
  for (let i = 0; i < 20000000; i++) a = (a * 1103515245 + 12345) & 0x7fffffff;
  return a;
}

// SYNC body — runs on the shared CW heap; the write below is this body's own clone.
function syncBody(tag) {
  const local = { tag, scratch: [] };
  for (let i = 0; i < 8; i++) local.scratch.push(`${tag}:${i}`);
  local.value = heavyCompute();
  local.writes = local.scratch.length;
  return { tag, writes: local.writes, value: local.value > 0, kind: 'sync' };
}

const server = http.createServer((req, res) => {
  if (req.method !== 'GET' || req.url !== '/jobs') { res.writeHead(404).end('use GET /jobs?n=N'); return; }
  const n = Math.max(1, Math.min(64, Number.parseInt(new URL(req.url, 'http://x').searchParams.get('n') || '8', 10)));
  const t0 = process.hrtime.bigint();
  const tasks = Array.from({ length: n }, (_, i) => [syncBody, 's' + i]);

  g.spawnAll(tasks)                 // all bodies run green
    .then((rows) => sendJson(res, {
      jobs: n, workers: NUM_WORKERS,
      elapsed_ms: +(Number(process.hrtime.bigint() - t0) / 1e6).toFixed(2),
      all_ok: rows.every(r => r && r.value !== false),
      results: rows,
    }));
});

function sendJson(res, obj, status = 200) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) });
  res.end(body);
}

server.listen(PORT, () => console.error(`workers=${NUM_WORKERS} listening on :${PORT}/jobs`));
```

See [`green_threads_http_parallel.js`](./green_threads_http_parallel.js) for a full
example that fans out **both** async and sync bodies into one JSON response.

## Async bodies that run in parallel

```js
async function asyncBody(tag) {
  await Promise.resolve();              // (optional now — see note below) heavy CPU
  return { tag, done: done > 0, kind: 'async' };
}
```

- **The driver parks your body for you.** The green scheduler runs an async body to
  its first `await` before it will track it, so `spawn`/`spawnAll`/`conduitDrive`
  **inject that initial park automatically** — you don't need a leading `await`
  (it's harmless if you write one; the driver won't wrap it twice). The point of
  the park is that only bodies which have yielded get scheduled across the
  `GT_NUM_WORKERS` OS workers; once parked, the body's real work runs there.
- Each body's parallel work runs on its own green isolate when
  `GT_ASYNC_WORKER_ISOLATES=1`.
- Awaiting `spawnAll(...)` gives you an array where async rows are still Promises —
  resolve them with `Promise.all(results)`.

### Where things run

Two questions, answered in two simple panels.

**Panel 1 — the layers.** One main thread, a *pool* of green OS workers, and cooperative
green threads parked on those workers:

```
main thread          green OS worker pool (size = GT_NUM_WORKERS)
-----------          ---------------------------------------------
event loop           |  worker A
Node main isolate    |     green thread #1  (one body, its own isolate)
res.write()          |     green thread #2  (one body)
feed(), timers       |     green thread #3  (one body)
                     |  ...
                     |  worker B
                     |     green thread #4
                     |     green thread #5
                     ---------------------------------------------

A body runs inside ONE green thread on ONE green worker — never on the main thread.
```

**Panel 2 — one body's life.** It runs, parks at `await` (freeing its worker), and
resumes later on a worker:

```
spawn(body)
    |
    v
body runs on a green worker  ------------------------+
    |                                                 |  main loop free
    |-- hits `await` -> PARKS (yields)                 |  to serve I/O
    |                                                 |
    |  ... later, feed() / a read resolves             |
    v                                                 |
DriveResumePass re-arms the driver  ------------------+--> body RESUMES on a green worker
    |
    v
body returns  ->  row settles (resolve value; reject if the body threw)

So: many bodies can be in flight at once (spread across the pool), but any single body
is one green thread at a time — never two copies racing (Locker per isolate).
```

## Real awaited embedding I/O

With the defaults on (`GT_SHARED_HEAP=1`, `GT_ASYNC_WORKER_ISOLATES=1`), an async
body can `await` real embedding I/O (e.g. `await fs.promises.stat(...)`) and the
result flows back. Two ways to touch Node modules inside a body:

- **Plain closure data** — pass values in as arguments. Simplest and always works.
- **`require()` inside a conduit-driven body** (`fs`, `os`, `path`, `crypto`, …) —
  the single RPC path services it from the main thread; no env flags, no opt-in
  markers. Promise-returning methods bridge back faithfully too. The body's realm
  is green: `typeof process === 'undefined'` is the proof. (One-shot `spawn` /
  `spawnAll` bodies are the conduit host's siblings, not its home — stream
  bodies belong in `conduit` / `conduitDrive`.)
- **Passing a real embedding function or object into a body** — any emb function
  or instance among the spawn args is classified at the boundary into an RPC
  marker (`{kind:'fn'}` / `{kind:'instance'}`; emb objects can't cross isolates
  directly — the shared emb heap would crash the green GC). In **conduit** mode
  the wrapper auto-resolves markers into live callables / proxies before your
  body runs, so the body's parameters arrive ready to call — no ceremony.
  One-shot bodies resolve them with the global `__rpcLive(marker)` themselves
  (total + idempotent: plain data and already-resolved values pass through).
  Markers are plain objects, so never end the spawn args with one (a trailing
  plain object is the conduit-options trap). Worked example:
  `examples/gt_fetch_hn_spider_example.js` rides the WHATWG `fetch` closure this
  way — one GT per story, each owning both of its child fetches.

Always return **JSON-safe plain data** (no `BigInt`, no `req`/`res` handles) so the
main loop can stringify the response.

## Streaming between the main loop and a body (the conduit)

`spawn` / `spawnAll` give a body a snapshot of plain data and its plain result back —
great for CPU fan-out, but a body that returns once can't **stream** a response over
10 seconds, and the main loop can't push live updates *into* a running body. The
**conduit** fixes both: a short-lived, live pipe between a body and the main loop.

### Mental model — a message port, not a shared object

Think of a conduit as a **message port** with two one-way pipes through one endpoint:

```
   main event-loop thread                      green body (isolate)
   ────────────────────────                    ─────────────────────
   stream = g.conduit()    ← endpoint id →     conn = __wrap_conduit_endpoint(id)
   stream.feed(msg)  ──── in_pipe ───────────→  await conn.read()
   conn.write(msg)  ──── out_pipe ────▶ arm cb→  stream → res.write()  (only on main)
   stream.feedEof()  ──── EOF ───────────────→  read() resolves null → loop ends
```

- The endpoint is a **native, reference-counted** thing that lives **outside the V8
  heap**. Each side keeps only an opaque **id (a number)** — the id is what survives
  the spawn/CoW clone. Nothing else about the endpoint crosses the isolate.
- Only **plain strings** move through the pipes. This is the marshalling contract
  (below). It is what keeps the two isolates from each other.
- `res`, sockets, and other libuv handles are **single-owner native objects** and can
  **never** be handed to a body — or copied. The conduit never needs to: the main loop
  owns `res` and only ever calls `res.write`/`res.end`, off the body's back.

### Stream shape — a real Duplex (main), read-loop body

`g.conduit()` returns a **real Node `stream.Duplex`** (so it is an `EventEmitter`,
and supports `pause()`/`resume()` and the `drain`/`end`/`close`/`error` events like
any stream). Both directions map onto its sides:

- **Writable side** — `stream.write(msg)` / `stream.feed(msg)` push inbound data to the
  body (main loop only).
- **Outbound relay** — `bind(res)` pops the bounded `out_pipe` and writes each chunk
  DIRECTLY onto `res` on the main loop; when `res.write()` returns `false` the relay
  pauses (the body parks on `conn.write()` past the budget), and `res`'s `drain`
  event resumes it. `stream.backpressured` tells you if it is currently paused.
- `stream.flush()` drains anything still parked in the bounded `out_pipe` before `res.end()`.

A green body builds its side with the green-global `__wrap_conduit_endpoint(id)` and
gets a stream-shaped connection. The supported body shape is a read loop — `conn.read()`
returns a green promise that parks the body; each fed chunk resolves it, and
`feedEof()` resolves it as `null`:

```js
const conn = __wrap_conduit_endpoint(id); // green-global: only valid inside a body

for (;;) {
  const chunk = await conn.read();        // parks; the main loop's feed() resumes it
  if (chunk === null) break;              // feedEof() -> the loop ends
  await conn.write('echo:' + chunk);      // parks past the budget / res backpressure
}
```

Reads and writes settle faithfully: a body read that is cancelled or aborted rejects
the caller (or, when a body throws, `g.conduitDrive` rejects with the actual `Error`,
not an empty object `{`).

### Direction 1 — body → main loop (stream the response out)

```js
const stream = g.conduit();          // main loop owns res
stream.bind(res);                    // every chunk the body writes is relayed here
const rows = g.conduitDrive([         // drive a live/async body
  [body, stream.id],
]);
rows[0].then(() => stream.close());  // flush parked chunks, then end res

async function body(id) {
  const conn = __wrap_conduit_endpoint(id); // green-global body entry point
  let i = 0;
  for (;;) {
    const tick = await conn.read();   // `tick` is whatever the main loop fed
    if (tick === null) break;         // feedEof() ends the loop
    i += 1;
    await conn.write(`seq=${i} tick=${tick}`); // ← written OUT via the relay
  }
  return { completed: i };                // plain data → main loop serializes
}
```

`bind(res)` wires outbound chunks to `res.write()` on the main event-loop thread — the
only thread allowed to touch `res`. `conduitDrive` drives **async** bodies (those that
`await`), so the body parks between feeds and the main loop keeps serving requests.

### Direction 2 — main loop → body (push live updates in)

```js
stream.feed("tick-1");   // lands in the body's inbound pipe, on the main loop
stream.feed("tick-2");
stream.feedEof();        // next read resolves null → the body's loop ends
```

`feed` is always called **from the main loop** (never from a body). The message lands
in the body's inbound pipe; the body's `await conn.read()` resolves it in order.

### The marshalling contract — read this before streaming

| Crosses the pipe | Result |
|-----------------|--------|
| `string`, `number`, `boolean`, `null` | ✅ fine, that's all you get |
| an `Object` / `Array` / `Map` / `Set` | copied once (CoW) — you get a **snapshot copy**, not a live handle |
| a `bigint`, `Date`, `Buffer`, `req`/`res`, a socket | ❌ rejected / not supported — return a plain string instead |
| an thrown `Error` | ❌ does not cross. Carry a **status string** (`"ok"`, `"partial:..."`) instead of throwing |

The rule: the body and the main loop share **state, never handles**. If you need the
body to react to live data, `feed` it; if you need its live output, `write`/`return`
it. That explicit boundary is what makes streaming safe.

### Backpressure

Written chunks queue in `out_pipe`; the main loop pops and `res.write()`s them. When
the socket buffer is full, `res.write()` returns `false` — surface that as a flag and
have the body pause (e.g. feed it fewer updates, or gate writes on a `stream.backpressured`
check) instead of buffering unbounded. Byte-credit backpressure bounds memory both ways.

### Lifecycle — four ways a stream ends

1. **Graceful** — body finishes its loop and returns; `bind` calls `res.end()`.
2. **Inbound EOF** — `stream.feedEof()` → the body's `read()` resolves null → loop ends.
3. **Cancellation** — `stream.close()` → any pending read resolves null; pending writes drop.
4. **Abort** — body throws → drive rejects; any pending read resolves null.

All four settle any pending `read()` cleanly (no double-close, no leak).

### Full worked example

See [`gt_conduit_real_http_example.js`](./gt_conduit_real_http_example.js): self-contained
(real http server + paced client — no curl needed). One green body streams through a
conduit bound to a real `res`, with observed socket backpressure. It prints
`RESULT: ... PASS` and exits 0:

```sh
GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_real_http_example.js
```

The file-streaming variant — one green body per request that owns a TRUE ASYNC
STREAM read outright (in-body `fs.createReadStream` — its `'data'`/`'end'`/`'error'`
events are marshalled across the green↔main boundary and delivered into the body;
chunks decode in-body with `TextDecoder` stream mode — the boundary picture is
documented in the file header) and writes each line straight to `res` under
real socket backpressure — is
[`gt_conduit_http_file_stream_example.js`](./gt_conduit_http_file_stream_example.js).
It self-checks integrity (every line present exactly once, byte-exact relay,
server single-write proof) and prints `FILE_STREAM_OK`:

```sh
GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js
# or serve-only, then: curl --limit-rate 100k 'http://127.0.0.1:8125/stream'
BUILT_IN_CLIENT=0 GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js
```

## Pitfalls (learned the hard way)

1. **Never pass `req`/`res` into a body.** Bodies isolate and return plain data; the
   main loop builds the response.
2. **Never destructure `green_threads` helpers into a body closure.** Use the module
   object: `g.yield()`, not `const { yield } = require('green_threads')`. The former
   corrupts the native binding (`"native is not defined"`).
3. **Return plain data.** JSON-safe values only; keep `BigInt` and live objects out.
4. **Async-drive needs `GT_ASYNC_WORKER_ISOLATES=1`** or the continuation runs serially.
5. **CoW is per-write.** A body's writes land in its own clone and are invisible to
   the main loop — which is the whole point, but means don't expect side effects on
   shared objects to leak out.
6. **`spawnAll` needs `[[fn, ...args], ...]` tuples.** A non-array throws
   `green_threads.spawnAll(tasks): tasks must be an array of [fn, ...args], got <type>`.

## Verifying parallelism

Compare wall-time for a CPU-bound body at `GT_NUM_WORKERS=1` vs `=8`. A healthy
parallel setup should be meaningfully faster at higher worker counts (roughly
`W4 < W1`). The [`/tmp/gt_seq_heavy.js`](../../tmp) probe (8 bodies × 20 rounds)
should be **flat** across worker counts after the per-worker isolate-reuse fix.

## Testing

```sh
# the conduit acceptance gate (spawn, messages, require-RPC, backpressure,
# settle fidelity, hardening — ends ALL_GREEN)
cd tests/green-threads-conduit && GT_SHARED_HEAP=1 SUITE_DIR="$(pwd)" bash conduit_acceptance.sh

# five-minute starter smoke (must print STARTER_OK and exit 0)
GT_SHARED_HEAP=1 ./out/Release/node examples/green_threads_starter.js

# torn-map regression for the async-drive path (highest risk after refactor)
GT_SHARED_HEAP=1 GT_NUM_WORKERS=8 GT_ASYNC_WORKER_ISOLATES=1 \
  python3 tools/test.py --mode=release parallel/test-green-threads-async-context.js
```

## Committed work (history reference)

| Commit | Subject |
|--------|---------|
| `880d9484a99` | routing — let async bodies await real I/O |
| `e2f0dfa8bf1` | Crash A — pump-thread isolate fix |
| `71e14c95e7e` | Crash B — torn-map fix |
| `70a97b4c1b3` | cap — bounds workers > bodies |
| `d64abc95077` | reuse — per-worker isolate reuse (kills anti-parallel Genesis tax) |
| `272348b6e98` | P1 UAF — async-drive stall-path fix |
| `d621b1ff40d` | P2 leak — sole-owner driver free |

All gates stay green at `GT_NUM_WORKERS=8`: torn-map repro, embedding `fs.writeFile`,
and microtask contrast.
