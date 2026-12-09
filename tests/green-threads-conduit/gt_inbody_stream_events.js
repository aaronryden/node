'use strict';
// =============================================================================
// X7.1 regression gate: in-body PUSH stream events under the persistent
// conduit topology (persistent spawn { res }).
//
// Proven here (all stream usage IN-BODY via the require RPC path):
//   T1  fs.createReadStream(file) -> 'data'/'end' events are marshalled
//       green<->main and DELIVERED into the parked body: byte-exact assembly,
//       'end' fires, no 'error'. (Delivery spine: GreenEmbRpcHandlerCb ->
//       EmbRpcPublishGreenCall -> per-owner ordered inbox -> fiber wake ->
//       EmbRpcInvokeHandlerWork.)
//   T2  chunk-shape regression guard: chunks cross as GREEN-REALM Uint8Arrays.
//       chunk.toString('utf8') returns comma-joined numbers (TypedArray
//       toString ignores the encoding arg; Buffer is not a green global) --
//       the earlier "zero data events" probes were exactly this artifact.
//       require('util').TextDecoder decodes the same chunk correctly.
//   T3  full body shape (the file-stream example's): stream + TextDecoder
//       stream-mode decode + line split + sync-handler queue + consumer loop
//       with per-line `await conn.write()` -> every line lands byte-exact on
//       res, parks > 0 (conduit-budget backpressure).
//   T4  error fidelity: createReadStream(missing) -> 'error' delivered in-body
//       with a faithful ENOENT Error.
//   T5  X7.2 contract clause -- pause/resume honored between chunks: pause at
//       chunk 3 (RPC from inside a delivered handler), cooperative yield
//       (per-line conn.write), resume, then EOF: the remaining data arrives
//       exactly-once and in order (byte-exact relay across the pause
//       boundary). Delivery may LAG the pause (already-queued inbox events
//       still deliver); the contract is ordering + exactly-once, not an
//       instant stop.
//
// Run: GT_SHARED_HEAP=1 out/Release/node tests/green-threads-conduit/
//      gt_inbody_stream_events.js   (acceptance gate 26)
// Watchdog: 15s -> CHECK-FAIL watchdog-hang + exit 3 (a wedge is a finding).
// =============================================================================

const fsMain = require('fs');
const os = require('os');
const path = require('path');
const { PassThrough } = require('stream');
const g = require('green_threads');

const FIXTURE = path.join(os.tmpdir(), 'gt_inbody_stream_events_fixture.txt');
const MISSING = FIXTURE + '.missing-x71';
const LINES = 1000;
const EXPECTED = (() => {
  const rows = new Array(LINES);
  for (let i = 0; i < LINES; i++) {
    rows[i] = `x71-line-${i}-` + 'y'.repeat(24) + '\n';
  }
  return rows.join('');
})();
fsMain.writeFileSync(FIXTURE, EXPECTED);
try { fsMain.unlinkSync(MISSING); } catch (_) { /* ensure it stays missing */ }

let failures = 0;
function check(name, ok, detail) {
  if (ok) {
    console.log('CHECK-OK ' + name + (detail ? ' -- ' + detail : ''));
  } else {
    failures += 1;
    console.log('CHECK-FAIL ' + name + (detail ? ' -- ' + detail : ''));
  }
}

const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_INBODY_STREAM_EVENTS_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 15000);
watchdog.unref();

// --- T1: delivery -- 'data'/'end' marshalled into a parked persistent body --
async function t1Body(filePath) {
  const fs = require('fs'); // RPC path, in-body
  const out = { events: 0, bytes: 0, bad: 0, ended: false, err: null };
  const chunks = [];
  await new Promise((resolve) => {
    const s = fs.createReadStream(filePath, { highWaterMark: 256 });
    s.on('data', (c) => {
      out.events += 1;
      chunks.push(c);
    });
    s.on('end', () => { out.ended = true; resolve(); });
    s.on('error', (e) => { out.err = String((e && e.message) || e); resolve(); });
  });
  // Byte-exact oracle: the fixture is deterministic ASCII; every assembled
  // byte must equal EXPECTED at its GLOBAL offset.
  let off = 0;
  for (const c of chunks) {
    for (let j = 0; j < c.length; j++) {
      if (c[j] !== (EXPECTED.charCodeAt(off + j) & 0xff)) out.bad += 1;
    }
    off += c.length;
    out.bytes += c.length;
  }
  return out;
}

async function t2Body(filePath) {
  const fs = require('fs');
  const util = require('util');
  const out = {};
  let captured = false;
  await new Promise((resolve) => {
    const s = fs.createReadStream(filePath, { highWaterMark: 256 });
    s.on('data', (c) => {
      // FIRST event only: resolve() settles the promise but delivered events
      // keep arriving (the proxy's destroy() is an async RPC -- more events
      // are already queued), so guard against overwrite.
      if (captured) return;
      captured = true;
      out.tag = Object.prototype.toString.call(c);
      out.ctor = (c && c.constructor && c.constructor.name) || null;
      out.toStringUtf8 = String(c.toString('utf8')).slice(0, 24);
      try {
        out.decoded = String(
          new util.TextDecoder().decode(c.subarray(0, Math.min(c.length, 24))),
        );
      } catch (e) { out.decoded = 'ERR ' + ((e && e.message) || e); }
      s.destroy();
      resolve();
    });
    s.on('end', () => { if (!captured) { out.err = 'ended-without-data'; resolve(); } });
    s.on('error', (e) => { if (!captured) { out.err = String((e && e.message) || e); resolve(); } });
  });
  return out;
}

// --- T3: the example's full body shape (queue + per-line conn.write) --------
async function t3Body(filePath, expectedLines, conn) {
  const fs = require('fs');
  const util = require('util');
  const queue = [];
  let waiter = null;
  let ended = false;
  let sawErr = null;
  let buf = '';
  const decoder = new util.TextDecoder();
  const s = fs.createReadStream(filePath, { highWaterMark: 64 * 1024 });
  s.on('data', (chunk) => {
    // Handler stays SYNCHRONOUS: decode + line-split + queue; the consumer
    // loop below owns the awaits (an await inside a delivered handler would
    // re-enter the delivery drain).
    buf += decoder.decode(chunk, { stream: true });
    let nl;
    while ((nl = buf.indexOf('\n')) >= 0) {
      queue.push(buf.slice(0, nl));
      buf = buf.slice(nl + 1);
    }
    if (waiter) { const w = waiter; waiter = null; w(); }
  });
  s.on('end', () => { ended = true; if (waiter) { const w = waiter; waiter = null; w(); } });
  s.on('error', (e) => {
    sawErr = String((e && e.message) || e);
    ended = true;
    if (waiter) { const w = waiter; waiter = null; w(); }
  });
  let lines = 0;
  let parks = 0;
  for (;;) {
    while (queue.length === 0 && !ended && !sawErr) {
      await new Promise((res) => { waiter = res; });
    }
    if (queue.length === 0) break;
    const line = queue.shift();
    const r = conn.write(line + '\n');
    if (r && r.then) parks += 1; // thenable => the write parked over the budget
    await r;
    lines += 1;
    if (lines > expectedLines + 100) return { lines, parks, sawErr: 'LOOP_GUARD' };
  }
  return { lines, parks, sawErr };
}

// --- T4: error fidelity ------------------------------------------------------
async function t4Body(badPath) {
  const fs = require('fs');
  const out = { isErr: false, msg: null };
  await new Promise((resolve) => {
    const s = fs.createReadStream(badPath);
    s.on('data', () => { /* must never fire */ });
    s.on('end', () => { out.msg = 'ended?!'; resolve(); });
    s.on('error', (e) => {
      out.isErr = e instanceof Error;
      out.msg = String((e && e.message) || e);
      resolve();
    });
  });
  return out;
}

// --- T5: pause/resume cycle (X7.2 contract clause) --------------------------
// Pause at chunk 3 from inside a delivered handler, cooperative yield (the
// consumer's per-line conn.write), resume, then flow to EOF. Contract: the
// RPCs land without wedging and the remaining data arrives exactly-once and
// in order across the pause boundary (byte-exact). Small hwm so the fixture
// yields many chunks (the pause clause needs chunk 3 to exist).
async function t5Body(filePath, expectedLines, conn) {
  const fs = require('fs'); // RPC path, in-body
  const util = require('util');
  const queue = [];
  let waiter = null;
  let ended = false;
  let sawErr = null;
  let buf = '';
  let chunks = 0;
  let pauseReturned = false;
  let resumeReturned = false;
  let resumed = false;
  const decoder = new util.TextDecoder();
  const s = fs.createReadStream(filePath, { highWaterMark: 256 });
  s.on('data', (chunk) => {
    chunks += 1;
    if (chunks === 3 && !resumed) {
      s.pause(); // RPC; events already in the inbox still deliver (lag is OK)
      pauseReturned = true;
    }
    buf += decoder.decode(chunk, { stream: true });
    let nl;
    while ((nl = buf.indexOf('\n')) >= 0) {
      queue.push(buf.slice(0, nl));
      buf = buf.slice(nl + 1);
    }
    if (waiter) { const w = waiter; waiter = null; w(); }
  });
  s.on('end', () => { ended = true; if (waiter) { const w = waiter; waiter = null; w(); } });
  s.on('error', (e) => {
    sawErr = String((e && e.message) || e);
    ended = true;
    if (waiter) { const w = waiter; waiter = null; w(); }
  });
  let lines = 0;
  let parks = 0;
  for (;;) {
    while (queue.length === 0 && !ended && !sawErr) {
      await new Promise((res) => { waiter = res; });
    }
    if (sawErr) break;
    if (queue.length === 0) break;
    const line = queue.shift();
    if (pauseReturned && !resumed) {
      // Resume after one cooperative yield past the pause (the conn.write
      // park below IS the yield); resume on an ended stream is a safe no-op.
      s.resume(); // RPC
      resumeReturned = true;
      resumed = true;
    }
    const r = conn.write(line + '\n');
    if (r && r.then) parks += 1; // thenable => the write parked over budget
    await r;
    lines += 1;
    if (lines > expectedLines + 100) {
      return { lines, parks, sawErr: 'LOOP_GUARD', chunks, pauseReturned, resumeReturned };
    }
  }
  return { lines, parks, sawErr, chunks, pauseReturned, resumeReturned };
}

// Persistent-spawn helper: spawn OWNS the conduit; res bound before the body's
// first await; conn injected as the body's LAST argument. Drains the relay's
// queued output, then closes (close ends res).
async function runPersistent(body, args, budget) {
  const sink = new PassThrough({ highWaterMark: 16 });
  sink.setEncoding('utf8');
  const chunks = [];
  sink.on('data', (c) => chunks.push(c));
  const { promise, channel } = g.spawn(body, args, { res: sink, budget });
  const result = await promise; // rejects propagate to main()'s catch
  for (let i = 0; i < 1000; i++) {
    channel.flush();
    const q = channel.query();
    const pend = channel.pending();
    if ((q.overflow_bytes || q.out_pipe_bytes || pend) === 0) break;
    await new Promise((r) => setTimeout(r, 5));
  }
  channel.close();
  return { result, got: chunks.join('') };
}

async function main() {
  // T1 -- delivery: events marshalled into the parked body, byte-exact.
  const t1 = (await runPersistent(t1Body, [FIXTURE], 4096)).result;
  check(
    'T1 data/end delivered in-body',
    t1.err === null && t1.ended === true && t1.events >= 2 &&
      t1.bytes === EXPECTED.length && t1.bad === 0,
    `events=${t1.events} bytes=${t1.bytes}/${EXPECTED.length} bad=${t1.bad} ` +
    `ended=${t1.ended} err=${t1.err || 'none'}`,
  );

  // T2 -- chunk-shape regression guard (the artifact behind the earlier
  // "zero data events" probes).
  const t2 = (await runPersistent(t2Body, [FIXTURE], 4096)).result;
  const commaJoined = /^[\d,\s]*$/.test(t2.toStringUtf8 || '');
  check(
    'T2 chunks are green Uint8Arrays; toString("utf8") is the comma artifact; TextDecoder decodes',
    t2.tag === '[object Uint8Array]' && t2.ctor === 'Uint8Array' &&
      commaJoined && t2.decoded === EXPECTED.slice(0, 24),
    `tag=${t2.tag} ctor=${t2.ctor} toStringUtf8='${(t2.toStringUtf8 || '').slice(0, 16)}' ` +
    `decoded='${t2.decoded}'`,
  );

  // T3 -- full body shape: every line lands byte-exact with real parking.
  const t3 = await runPersistent(t3Body, [FIXTURE, LINES], 4096);
  check(
    'T3 line-at-a-time stream read -> byte-exact relay + parks',
    t3.result.sawErr === null && t3.result.lines === LINES &&
      t3.result.parks > 0 && t3.got === EXPECTED,
    `lines=${t3.result.lines}/${LINES} parks=${t3.result.parks} ` +
    `bytes=${t3.got.length}/${EXPECTED.length} exact=${t3.got === EXPECTED} ` +
    `err=${t3.result.sawErr || 'none'}`,
  );

  // T4 -- error fidelity: a faithful ENOENT Error crosses into the body.
  const t4 = (await runPersistent(t4Body, [MISSING], 4096)).result;
  check(
    'T4 error delivered in-body (faithful ENOENT)',
    t4.isErr === true && /ENOENT/.test(t4.msg || ''),
    `isErr=${t4.isErr} msg='${(t4.msg || '').slice(0, 60)}'`,
  );

  // T5 -- X7.2 contract clause: pause/resume honored between chunks; the
  // remaining data lands exactly-once and in order across the pause boundary.
  const t5 = await runPersistent(t5Body, [FIXTURE, LINES], 4096);
  check(
    'T5 pause/resume cycle -> exactly-once ordered relay across the boundary',
    t5.result.sawErr === null && t5.result.pauseReturned === true &&
      t5.result.resumeReturned === true && t5.result.lines === LINES &&
      t5.got === EXPECTED,
    `chunks=${t5.result.chunks} pause=${t5.result.pauseReturned} ` +
    `resume=${t5.result.resumeReturned} lines=${t5.result.lines}/${LINES} ` +
    `parks=${t5.result.parks} exact=${t5.got === EXPECTED} ` +
    `err=${t5.result.sawErr || 'none'}`,
  );

  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  clearTimeout(watchdog);
  const verdict =
    failures === 0 ? 'GT_INBODY_STREAM_EVENTS_OK' : 'GT_INBODY_STREAM_EVENTS_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_INBODY_STREAM_EVENTS_FAIL failures=' + (failures + 1));
  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  process.exit(1);
});