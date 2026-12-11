// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// The five-minute starter: the whole green-threads surface in one file.
//
//   GT_SHARED_HEAP=1 ./out/Release/node examples/green_threads_starter.js
//
// Three acts, in the order a new team should meet them:
//   1. spawn() an async body that require()s a system library (fs) -- the
//      single RPC path services it from the main thread; no env flags, no
//      opt-in markers.
//   2. exchange messages with the main event loop over the spawn's port
//      (structured clone, both directions, worker_threads-style).
//   3. stream through a conduit with real backpressure: the body's
//      conn.write() parks past res backpressure and resumes on drain while
//      the main event loop stays free.
// Ends with STARTER_OK and exit 0. Full guide: green_threads_README.md.

'use strict';

const g = require('green_threads');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { PassThrough } = require('stream');

let failures = 0;
function check(name, ok, detail) {
  console.log(`  ${ok ? 'ok  ' : 'FAIL'} - ${name}` +
    (ok || detail === undefined ? '' : ` (${detail})`));
  if (!ok) failures += 1;
}

const tick = () => new Promise((r) => setImmediate(r));

// Pump the main loop until cond() holds (or a generous guard expires). The
// main loop stays free the whole time -- that is the product.
async function waitFor(cond, ms = 2000) {
  const deadline = Date.now() + ms;
  while (!cond() && Date.now() < deadline) await tick();
  return cond();
}

// -- Act 1: spawn an async body that require()s a system library -----------
async function actRequire() {
  console.log('== 1. spawn + require() a system library (the single RPC path) ==');
  const file = path.join(os.tmpdir(), `gt_starter_${process.pid}.txt`);
  fs.writeFileSync(file, 'hello from the green body');

  const { promise, channel } = g.spawn(
    async function readIt(p) {
      // require() inside a body is serviced by the RPC path on the main
      // thread -- the only mechanism there is. `process` is undefined in the
      // green realm: proof this is NOT the main isolate.
      const fs = require('fs');
      const text = fs.readFileSync(p, 'utf8');
      const st = await fs.promises.stat(p); // promise results bridge back too
      return { text, size: st.size, realm: typeof process };
    },
    [file],
    {}
  );

  const r = await promise;
  check('body read the file via require(\'fs\')',
    r.text === 'hello from the green body', JSON.stringify(r && r.text));
  check('await fs.promises.stat bridged back faithfully',
    r.size === fs.statSync(file).size, JSON.stringify(r && r.size));
  check('green-realm proof (process undefined in the body)',
    r.realm === 'undefined', JSON.stringify(r && r.realm));
  channel.close();
  fs.unlinkSync(file);
}

// -- Act 2: message the main event loop (port, structured clone) -----------
async function actMessages() {
  console.log('== 2. exchange messages with the main event loop (port) ==');
  const { promise, port, channel } = g.spawn(
    async function pingPong(conn) {
      conn.postMessage({ kind: 'from-body', n: 42 }); // structured clone out
      const reply = await conn.recv();                // parks; main resumes it
      return reply;
    },
    [],
    {}
  );

  const received = [];
  port.on('message', (m) => {
    received.push(m);
    port.postMessage({ kind: 'from-main', saw: m.n }); // main -> body
  });

  const r = await promise;
  check('body message arrived at the main-loop port',
    received.length === 1 && received[0].kind === 'from-body' &&
    received[0].n === 42, JSON.stringify(received));
  check('main postMessage resumed the body via conn.recv()',
    r && r.kind === 'from-main' && r.saw === 42, JSON.stringify(r));
  channel.close();
}

// -- Act 3: stream with backpressure through the conduit -------------------
async function actBackpressure() {
  console.log('== 3. stream with backpressure through the conduit ==');
  const payload = (i) => `chunk${i};` + 'x'.repeat(19); // 26 B per chunk
  // The conduit relays the body's writes onto `res` with byte-credit
  // backpressure: res.write() === false pauses the relay, res 'drain'
  // resumes it, and the body parks on conn.write() past the budget. A tiny
  // highWaterMark sink makes the relay gate on res pressure mid-stream.
  // (The saturation-grade proof -- a real socket, a paced client, observed
  // park/resume -- is examples/gt_conduit_real_http_example.js and the
  // acceptance suite; here we run the shape and assert the stream lands.)
  const sink = new PassThrough({ highWaterMark: 16 });
  const chunks = [];
  sink.on('data', (c) => chunks.push(c.toString()));

  const { promise, channel } = g.spawn(
    async function streamBody(conn) {
      for (let i = 0; i < 4; i++) await conn.write(payload(i));
      return 'streamed';
    },
    [],
    { res: sink, budget: 64 }
  );

  const r = await promise;
  // The body may settle before the relay has flushed the last chunks onto
  // res -- wait for the stream to land, not for the body.
  const expected = [0, 1, 2, 3].map(payload).join('');
  const landed = await waitFor(() => chunks.join('') === expected);
  check('all chunks streamed to res in order under backpressure', landed,
    JSON.stringify(chunks.join('')));
  check('body settled after its last write', r === 'streamed',
    JSON.stringify(r));
  channel.close();
}

async function main() {
  await actRequire();
  await actMessages();
  await actBackpressure();
  console.log('');
  const verdict = failures === 0 ? 'STARTER_OK' : 'STARTER_FAIL';
  console.log(`${verdict} failures=${failures}`);
  process.exit(failures === 0 ? 0 : 1);
}

// Watchdog: a wedged body must fail loudly, not hang the gate.
const t = setTimeout(() => {
  console.error('STARTER_HANG');
  process.exit(1);
}, 15000);
t.unref?.();

main().catch((e) => {
  console.error('STARTER_CRASH', (e && (e.stack || e)) || e);
  process.exit(1);
});