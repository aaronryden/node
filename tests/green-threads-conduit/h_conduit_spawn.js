'use strict';
// H-test suite for the spawn conduit path (Model C') -- plans/green-object-bridge-plan.md.
//
// spawn(conduitBody, [..args], { res }) is the canonical conduit entrypoint. spawn
// OWNS the conduit (auto-created + res bound internally), drives the body
// persistently (native.__drive_persist), and injects a GREEN-LOCAL `conn` as the
// body's LAST arg -- the body never sees an id or calls createConn. spawn returns
// { promise, channel }; the caller drives/observes via channel (feed /
// feedEof / abort / setBudget / query / close).
//
//   H1 spawn-basic      body streams OUT; promise resolves; all delivered.
//   H2 forced-BP        res.write()===false actually engages; body PARKS then
//                       RESUMES; arm (drain -> __drive_rearm -> DriveResumePass)
//                       proven empirically (the real-HTTP-hang diagnostic).
//   H3 inbound-feed     channel.feed() reaches a parked conn.read();
//                       feedEof() ends the loop; promise resolves.
//   H4 abort            channel.abort('boom') rejects a parked conn.read()
//                       AND a parked conn.write() with a faithful Error; graceful
//                       EOF still resolves (opposite paths coexist).
//   H5 CoW-null         a value holding null resolves as null across the isolate.
//   regression          the spawn-arg boundary holds (constants passed as args).
//
// Fork-safe: recording `res` (no fork). Launched with GT_SHARED_HEAP=1.
const g = require('green_threads');
const { EventEmitter } = require('events');

let failures = 0;
function check(name, ok) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name); failures += 1; }
}
const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// Recording res: mimic http.ServerResponse backpressure (write false under
// capacity, 'drain' refills). State tracks genuine writeFalse + drains.
function makeRes(cap) {
  const sink = new EventEmitter();
  const chunks = [];
  const state = { bytes: 0, drained: 0, written: 0, ended: false, writeFalse: 0 };
  sink.writable = true;
  sink.writableEnded = false;
  sink.writableLength = 0;
  sink.write = (chunk) => {
    if (state.ended) return true;
    const len = String(chunk).length;
    // Real Node Writable semantics: write() ALWAYS buffers the chunk; the return
    // value is a backpressure HINT (buffer over the high-water mark), NOT a
    // reject. Buffer first, then signal -- re-writing a false-returning chunk
    // would duplicate it on a real stream (the item-7 over-landing).
    chunks.push(String(chunk));
    state.bytes += len;
    state.written += 1;
    const overHwm = state.bytes > cap;
    sink.writable = !overHwm;
    if (overHwm) state.writeFalse += 1;
    return !overHwm;
  };
  Object.defineProperty(sink, 'bytes', { get() { return chunks.join(''); } });
  sink.end = () => { state.writableEnded = true; state.ended = true; sink.emit('end'); sink.emit('close'); };
  sink.destroy = () => { if (!state.ended) sink.end(); };
  sink.__drain = () => {
    const real = state.bytes > 0;
    state.drained += state.bytes; state.bytes = 0;
    sink.writable = true; sink.emit('drain'); return real;
  };
  sink.state = state;
  return sink;
}

// Body: stream N fixed-width chunks OUT (constants passed as args, per the
// spawn-arg boundary -- module consts are NOT visible green). `conn` is injected
// by spawn -- the body never builds it from an id.
async function outboundBody(total, bytes, conn) {
  const pad = (p) => { let s = p; while (s.length < bytes) s += '0'; return s.substring(0, bytes); };
  let written = 0, parks = 0;
  for (let i = 0; i < total; i++) {
    const r = conn.write(pad('c' + i + ':'));
    if (r && r.then) parks += 1;
    await r;
    written += 1;
  }
  return { written, parks };
}

// Body: read inbound chunks until EOF (null), collecting FIFO. `conn` injected.
async function inboundBody(conn) {
  const got = [];
  for (;;) { const c = await conn.read(); if (c === null) break; got.push(c); }
  return got;
}

async function rejectsWith(fn) {
  try { await fn(); return { ok: false, msg: undefined, inst: undefined }; }
  catch (e) { return { ok: true, msg: e && e.message, inst: e instanceof Error }; }
}

async function run(name, fn) { console.log('-- ' + name + ' --'); await fn(); }

async function H1() {
  const sink = makeRes(256);
  const { promise, channel } = g.spawn(outboundBody, [8, 64], { res: sink });
  check('channel returned with numeric id', !!channel && typeof channel.id === 'number');
  check('channel.query reports the same endpoint', channel.query().id === channel.id);
  let delivered = 0, guard = 0;
  // Yield inside the guard: under extreme load the relay can lag the body, so a
  // pure busy-spin can exhaust the bound with delivered < 8 even though the
  // conduit path is healthy (observed under 8-par+4-hog). Same bound, same
  // assertions — the spawn-arg boundary proof is unchanged.
  while (delivered < 8 && guard++ < 5000) {
    if (sink.__drain()) {}
    delivered = sink.state.written;
    if (delivered < 8) await tick();
  }
  const body = await promise;
  check('H1 promise resolves', !!body);
  check('H1 all chunks written by body', body && body.written === 8);
  check('H1 all delivered to res', delivered === 8);
  check('H1 body produced == delivered', body && body.written === delivered);
  sink.end();
}

async function H2() {
  const sink = makeRes(128);   // small capacity -> res.write()===false engages
  const { promise } = g.spawn(outboundBody, [20, 64], { res: sink, budget: 128 });
  let delivered = 0, drains = 0, guard = 0;
  while (delivered < 20 && guard++ < 5000) {
    if (sink.__drain()) drains += 1;  // free downstream + emit 'drain' -> drainRelay() + __drive_rearm()
    await tick();                     // pump loop -> DriveResumePass resumes the parked fib
    await tick();
    delivered = sink.state.written;
  }
  const body = await promise;
  check('H2 res actually backpressured (writeFalse>0)', sink.state.writeFalse > 0);
  check('H2 body parked on conn.write (parks>0)', body && body.parks > 0);
  check('H2 body resumed + all 20 delivered', body && body.written === 20 && delivered === 20);
  check('H2 drains fired (arm ran)', drains > 0);
  sink.end();
}

async function H3() {
  const sink = makeRes(1024);
  const { promise, channel } = g.spawn(inboundBody, [], { res: sink });
  await tick(); // body parks on first conn.read()
  channel.feed('hello'); await tick();
  channel.feed('world'); await tick();
  channel.feedEof(); await tick();
  const got = await promise;
  check('H3 feed reached parked read (hello,world FIFO)', JSON.stringify(got) === JSON.stringify(['hello', 'world']));
  sink.end();
}

async function H4() {
  // H4a: abort rejects a parked conn.read().
  const sR = makeRes(1024);
  const hpR = g.spawn(inboundBody, [], { res: sR });
  await tick();
  hpR.channel.abort('boom');
  const ra = await rejectsWith(() => hpR.promise);
  check('H4a abort rejects parked read w/ Error("boom")', ra.ok && ra.inst && ra.msg === 'boom');

  // H4b: abort rejects a parked conn.write() (tiny budget -> parks on first write).
  const sW = makeRes(64);
  const hpW = g.spawn(outboundBody, [8, 64], { res: sW, budget: 16 });
  await tick();
  hpW.channel.abort('boom');
  const rb = await rejectsWith(() => hpW.promise);
  check('H4b abort rejects parked write w/ Error("boom")', rb.ok && rb.inst && rb.msg === 'boom');

  // H4c: graceful EOF still resolves the read loop (opposite path coexists).
  const sE = makeRes(1024);
  const hpE = g.spawn(inboundBody, [], { res: sE });
  await tick();
  hpE.channel.feed('ping'); await tick(); hpE.channel.feedEof(); await tick();
  const got = await hpE.promise;
  check('H4c graceful EOF resolves (opposite of abort)', JSON.stringify(got) === JSON.stringify(['ping']));

  sR.end(); sW.end(); sE.end();
}

async function H5() {
  async function nullBody(nullArg) {
    return { value: nullArg }; // body runs green (conn injected but unused here)
  }
  const sink = makeRes(1024);
  const { promise } = g.spawn(nullBody, [null], { res: sink });
  const body = await promise;
  check('H5 null survives CoW crossing (not undefined/{})', body && body.value === null);
  sink.end();
}

async function regression() {
  const sink = makeRes(512);
  const { promise } = g.spawn(outboundBody, [4, 32], { res: sink });
  let delivered = 0, guard = 0;
  // Yield to the event loop inside the guard: the green worker's writes land
  // via the main loop, so a pure busy-spin can observe delivered < 4 under
  // extreme load even though the conduit path is healthy. Same bound, same
  // final assertion — the spawn-arg boundary proof is unchanged.
  while (delivered < 4 && guard++ < 5000) {
    if (sink.__drain()) {}
    delivered = sink.state.written;
    if (delivered < 4) await tick();
  }
  const body = await promise;
  check('regression body delivered via spawn conduit path', body && body.written === 4 && delivered === 4);
  sink.end();
}

(async () => {
  await run('H1 spawn-basic', H1);
  await run('H2 forced-backpressure (arm test)', H2);
  await run('H3 inbound-feed', H3);
  await run('H4 abort (read + write + graceful EOF)', H4);
  await run('H5 CoW null', H5);
  await run('regression (spawn-arg boundary)', regression);
  console.log('');
  const verdict = failures === 0 ? 'SPAWN_CONDUIT_OK' : 'SPAWN_CONDUIT_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => { console.error('SPAWN_CONDUIT_CRASH', e && (e.stack || e)); process.exit(1); });
