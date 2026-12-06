// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Green-threaded HTTP server.
//
//   ./out/Release/node examples/green_threads_http.js   (default port 8124)
//
// One GET endpoint, /fib?n=<0..80>:
//
//   GET /fib?n=30
//
// Each request is handled by a brand-new green thread. The green-thread body:
//   1. computes fib(n) synchronously (pure CPU work; the body is self-contained
//      -- green bodies capture only their spawn args, not module scope),
//   2. returns the fib value as a plain string.
//
// The main loop then persists the value to a random file in the OS temp dir
// (embedding I/O lives on the main loop; conduit-driven bodies reach modules
// through the RPC path -- see README, "Real awaited embedding I/O") and
// returns the file name to the HTTP caller.

// --- Parallel async-drive (multi-core) note: READ BEFORE USING ASYNC BODIES ---
// If instead you want a *green async body* (an async function) whose
// continuation runs in parallel across OS workers, the host is the conduit
// path (spawn with a trailing { res } conduit marker, or conduitDrive):
//
//     GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 ./out/Release/node <file>
//
// GT_ASYNC_WORKER_ISOLATES=1 gives each async-drive worker its own green
// isolate; without it the continuation drives serially (no wall-time speedup
// -- measured W1=714ms vs W4=704ms vs W8=135ms). Caveats observed in this build:
//   * A body must only touch PLAIN CLOSURE DATA and return plain data. Do NOT
//     destructure a green_threads helper into a body closure (e.g.
//     `const {yield} = require('green_threads')` then use it in a body): that
//     corrupts the binding's `native` object and throws "native is not defined".
//     Call helpers via the module object instead: `g.yield()`.
//   * A green body captures only its spawn args -- module-scope bindings
//     (`path`, `fs`, ...) do NOT cross into the green realm. `require()` inside
//     a body is serviced on the conduit-driven path (README, "Real awaited
//     embedding I/O"; starter act 1). Keep one-shot bodies self-contained:
//     compute plain data, return plain data.
//     See examples/green_threads_http_parallel.js for a complete async+sync
//     fan-out example built on the working paths.

const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');

const green_threads = require('green_threads');

const PORT = Number(process.env.PORT) || 8124;

// Runs as a green thread. fibN is captured as the thread's argument. The body
// is self-contained (no module-scope references cross into the green realm),
// so the BigInt fib loop is inlined and the value crosses back as a string.
function fibToFile(fibN) {
  let a = 0n;
  let b = 1n;
  for (let i = 0; i < fibN; i++) {
    const t = a + b;
    a = b;
    b = t;
  }
  return a.toString();
}

const server = http.createServer(async (req, res) => {
  if (req.method !== 'GET' || !req.url.startsWith('/fib')) {
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('usage: GET /fib?n=<0..80>\n');
    return;
  }

  const url = new URL(req.url, 'http://localhost');
  const n = Number.parseInt(url.searchParams.get('n') || '30', 10);
  const clamped = Number.isNaN(n) ? 30 : Math.max(0, Math.min(80, n));

  // One green thread per request: the body computes fib(n); the main loop
  // persists the result and answers once the body has settled.
  let value;
  try {
    value = await green_threads.spawn(fibToFile, clamped);
  } catch (err) {
    res.writeHead(500, { 'content-type': 'text/plain' });
    res.end(`fib failed: ${err.message}\n`);
    return;
  }

  const file = path.join(
    os.tmpdir(),
    `fib-${crypto.randomBytes(4).toString('hex')}.txt`,
  );
  fs.writeFileSync(file, value);

  res.writeHead(200, { 'content-type': 'text/plain' });
  res.end(`${path.basename(file)}\n`);
});

server.listen(PORT, () => {
  console.log(`green-threads server listening on http://localhost:${PORT}/fib?n=30`);
});
