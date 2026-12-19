// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Green-threaded HTTP server: one request handler that fans out BOTH async and
// sync green-thread work, then returns the raw results to the client.
//
//   ./out/Release/node examples/green_threads_http_parallel.js
//   (GT_SHARED_HEAP and GT_ASYNC_WORKER_ISOLATES default ON; set them
//    explicitly if you want the flags visible:)
//   GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 \
//     ./out/Release/node examples/green_threads_http_parallel.js
//
//   curl 'http://localhost:8124/jobs?n=8'
//   curl 'http://localhost:8124/info'
//
// How it works, end to end:
//   * The http server runs on the MAIN Node event loop. It never hands `req`
//     or `res` to a green thread -- green bodies must stay isolated and return
//     plain data, which the main loop then serializes into the response.
//   * Each /jobs request calls green_threads.spawnAll(tasks). Each task body is
//     a plain function that only touches PLAIN CLOSURE DATA (numbers, buffers)
//     and returns a plain value. This is the one rule that must be followed:
//       - Do NOT destructure a green_threads helper into a body closure
//         (e.g. `const {yield} = require('green_threads')` then use it inside
//         a body). That corrupts the binding's `native` object and throws
//         "native is not defined". Call helpers via the module object instead:
//         `g.yield()` where `g = require('green_threads')`.
//   * Async bodies `await` once (to hand the body to the driver) then do heavy
//     CPU work in parallel across OS workers. Sync bodies run on the shared
//     green heap and do a copy-on-write write into their own thread-local clone.
//   * After spawnAll resolves, the main loop receives every body's raw result
//     array, times the request, and writes one JSON response.

'use strict';

const http = require('http');
const g = require('green_threads');

const PORT = Number(process.env.PORT) || 8124;
const NUM_WORKERS = Number(process.env.GT_NUM_WORKERS || '4');
// Per-worker green isolates so async continuations actually drive in parallel.
// Without this the async-drive continuation runs serially.
const PARALLEL = String(process.env.GT_ASYNC_WORKER_ISOLATES || '1');

function heavyCompute() {
  // Loop the JIT cannot prove is dead -> real CPU work per body.
  let a = 1;
  for (let i = 0; i < 20000000; i++) { a = (a * 1103515245 + 12345) & 0x7fffffff; }
  return a;
}

// ---- ASYNC body: awaits once, then does heavy compute in parallel ----
async function asyncBody(tag) {
  await Promise.resolve();            // hand this body to the driver
  const done = heavyCompute();        // CPU work, on THIS body's green isolate
  return { tag, done: done > 0, kind: 'async' };
}

// ---- SYNC body: pure compute + a copy-on-write write to its own clone ----
function syncBody(tag) {
  // Each green thread gets a COW clone of this body's private workspace; the
  // write below is not visible to the main loop, proving isolation.
  const local = { tag, scratch: [] };
  for (let i = 0; i < 8; i++) local.scratch.push(tag + ':' + i);
  local.value = heavyCompute();       // sync CPU work
  local.writes = local.scratch.length;
  return { tag, writes: local.writes, value: local.value > 0, kind: 'sync' };
}

function makeTasks(n) {
  const tasks = [];
  const half = Math.ceil(n / 2);
  for (let i = 0; i < half; i++) tasks.push([asyncBody, 'a' + i]); // async
  for (let i = 0; i < n - half; i++) tasks.push([syncBody, 's' + i]); // sync
  return tasks;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');

  if (url.pathname === '/info') {
    sendJson(res, {
      server: 'node-green-threads-parallel',
      workers: NUM_WORKERS,
      per_worker_isolates: PARALLEL,
      shared_heap: !!process.env.GT_SHARED_HEAP,
      note: 'async-drive continuations need GT_SHARED_HEAP=1 + GT_ASYNC_WORKER_ISOLATES=1',
    });
    return;
  }

  if (url.pathname !== '/jobs') {
    sendJson(res, { error: 'use GET /jobs?n=<count> (default 8) or GET /info' }, 404);
    return;
  }

  const n = Math.max(1, Math.min(64, Number.parseInt(url.searchParams.get('n') || '8', 10)));
  const t0 = process.hrtime.bigint();

  // spawnAll fans `n` bodies out to the green driver. Bodies run green; the
  // main loop only ever touches the resolved result array below.
  g.spawnAll(makeTasks(n))
    .then((results) => Promise.all(results))   // resolve async rows to their values
    .then((rows) => {
      const elapsedMs = Number(process.hrtime.bigint() - t0) / 1e6;
      const ok = rows.every((r) => r && r.done !== false && r.value !== false);
      sendJson(res, {
        jobs: n,
        workers: NUM_WORKERS,
        elapsed_ms: +elapsedMs.toFixed(2),
        all_ok: ok,
        results: rows,
      });
    })
    .catch((err) => sendJson(res, { error: String((err && err.message) || err) }, 500));
});

function sendJson(res, obj, status = 200) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

server.listen(PORT, () => {
  console.error(
    `[green_threads_http_parallel] workers=${NUM_WORKERS} per_worker_isolates=${PARALLEL} ` +
    `listening on :${PORT} (set GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 for parallel)`,
  );
});
