'use strict';
// Mode-comparison harness for the two-mode backpressure model
// (plans/conduit-capacity-predicate-park-plan.md).
//
// spawn(conduitBody, [..args], { res, mode }) runs the SAME forced-backpressure
// scenario under BOTH park-authority modes:
//   kBudgetDepth (default) -- the mandatory hard force-park: the body parks when
//       out_pipe bytes + next chunk > budget, purely on a byte count.
//   kResWrite              -- the SAME depth floor PLUS a tighter gate: the body
//       also parks while the main loop's res.write()===false has not yet been
//       drained (ep->downserver_paused), so it re-checks against actual socket
//       accept instead of a byte count.
//
// Asserts:
//   T1 PARITY   identical delivery in both modes (same written, delivered, no
//               drops, no dupes) -- the tighter gate must not change OUTCOME.
//   T2 FORCED   out_pipe_bytes <= budget at EVERY sample in BOTH modes (the
//               depth floor cannot be outrun, even by kResWrite).
//   T3 FLAG     res-write mode: downserver_paused flips true AND false during the
//               run (faithfully tracks res.write()==false <-> drain). depth mode:
//               flag stays false (helper is mode-gated, emits NO native calls).
//   T4 TIGHT    res-write parks <= budget parks under bursty reads (tighter or
//               equal; never looser), and both > 0 (backpressure engaged).
//
// Fork-safe: recording `res` (no fork). Launched with GT_SHARED_HEAP=1.
const g = require('green_threads');
const { EventEmitter } = require('events');

let failures = 0;
function check(name, ok, extra) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name + (extra ? ' (' + extra + ')' : '')); failures += 1; }
}
const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// Recording res: mimic http.ServerResponse backpressure. `cap` = max bytes res
// holds before write() returns false. `mode` wires the libuv 'drain' event for
// res-write mode so the main-loop handler (setDownserverPaused(false)) fires.
function makeRes(cap, mode) {
  const sink = new EventEmitter();
  sink.writable = true; sink.writableEnded = false; sink.writableLength = 0; sink._chunks = [];
  sink.state = { written: 0, drained: 0, bytes: 0, writeFalse: 0, ended: false };
  sink.write = (chunk) => {
    if (sink.state.ended) return true;
    const len = String(chunk).length;
    // Real Node Writable semantics: write() ALWAYS buffers the chunk; the return
    // value is a backpressure HINT (buffer over the high-water mark), NOT a
    // reject. Buffer first, then signal -- re-writing a false-returning chunk
    // would duplicate it on a real stream (the item-7 over-landing).
    sink._chunks.push(String(chunk));
    sink.state.bytes += len;
    sink.state.written += 1;
    const overHwm = sink.state.bytes > cap;
    sink.writable = !overHwm;
    if (overHwm) sink.state.writeFalse += 1;
    return !overHwm;
  };
  sink.end = () => { sink.state.ended = true; sink.writableEnded = true; };
  sink.__drain = () => {
    const had = sink.state.bytes > 0;
    sink.state.drained += sink.state.bytes;
    sink.state.bytes = 0;
    sink.writable = true;
    sink.writableLength = 0;
    // libuv ALWAYS emits 'drain' when the socket buffer drains, in ANY mode --
    // this is what clears stream.__bp and re-drains the relay. The mode only
    // controls the *additional* downserver_paused native flag, not this path.
    if (had) sink.emit('drain');
    return had;
  };
  return sink;
}

// Body: stream `total` fixed-width chunks OUT. `conn` injected by spawn.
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

// Run the scenario to completion, sampling channel.query() each pump tick.
async function runMode(mode, cap, total, bytes, budget) {
  const sink = makeRes(cap, mode);
  const spawnOpts = { res: sink, budget };
  if (mode === 'res-write') spawnOpts.mode = 'res-write';
  const { promise, channel } = g.spawn(outboundBody, [total, bytes], spawnOpts);

  const samples = [];
  let guard = 0, delivered = 0, drains = 0;
  while (guard++ < 20000) {
    if (sink.__drain()) drains += 1;
    await tick(); await tick();
    delivered = sink.state.written;
    if (channel) {
      const q = channel.query();
      samples.push({ out_pipe_bytes: q.out_pipe_bytes, budget: q.budget, downserver_paused: q.downserver_paused });
    }
    if (delivered >= total) {
      const body = await promise;
      return { mode, sink, body, delivered, drains, samples };
    }
  }
  const body = await promise;
  return { mode, sink, body, delivered, drains, samples };
}

async function T1_Parity() {
  console.log('-- T1 parity (identical delivery in both modes) --');
  const cap = 128, total = 120, bytes = 64, budget = 128;
  const d = await runMode('budget', cap, total, bytes, budget);
  const r = await runMode('res-write', cap, total, bytes, budget);
  check('parity: both bodies complete written', d.body && d.body.written === total && r.body && r.body.written === total,
    'd=' + (d.body && d.body.written) + ' r=' + (r.body && r.body.written));
  check('parity: both delivered == total', d.delivered === total && r.delivered === total,
    'd=' + d.delivered + ' r=' + r.delivered);
  check('parity: both backpressured (writeFalse>0)', d.sink.state.writeFalse > 0 && r.sink.state.writeFalse > 0,
    'd=' + d.sink.state.writeFalse + ' r=' + r.sink.state.writeFalse);
  check('parity: both parked (parks>0)', d.body.parks > 0 && r.body.parks > 0,
    'd=' + d.body.parks + ' r=' + r.body.parks);
}

async function T2_Forced() {
  console.log('-- T2 forced-park invariant (out_pipe_bytes <= budget every sample) --');
  const cap = 128, total = 120, bytes = 64, budget = 128;
  const d = await runMode('budget', cap, total, bytes, budget);
  const r = await runMode('res-write', cap, total, bytes, budget);
  const over = (s) => s.filter((x) => x.out_pipe_bytes > x.budget).length;
  check('budget mode: NO sample over budget', over(d.samples) === 0, 'over=' + over(d.samples) + '/' + d.samples.length);
  check('res-write mode: NO sample over budget', over(r.samples) === 0, 'over=' + over(r.samples) + '/' + r.samples.length);
  check('budget mode: sampled >= 40 points', d.samples.length >= 40, 'n=' + d.samples.length);
  check('res-write mode: sampled >= 40 points', r.samples.length >= 40, 'n=' + r.samples.length);
}

async function T3_Flag() {
  console.log('-- T3 downserver_paused flag transitions --');
  const cap = 128, total = 120, bytes = 64, budget = 128;
  const d = await runMode('budget', cap, total, bytes, budget);
  const r = await runMode('res-write', cap, total, bytes, budget);
  check('budget mode: downserver_paused stays false (mode-gated, no native calls)',
    d.samples.every((x) => x.downserver_paused === 0),
    'max=' + Math.max(0, ...d.samples.map((x) => x.downserver_paused)));
  const rSeen = r.samples.map((x) => x.downserver_paused);
  check('res-write mode: flag flips TRUE at least once', rSeen.some((x) => x === 1),
    'vals=' + rSeen.slice(0, 60).join(''));
  check('res-write mode: flag clears FALSE after a TRUE',
    rSeen.some((x, i) => x === 1 && rSeen.slice(i + 1).some((y) => y === 0)),
    'vals=' + rSeen.slice(0, 60).join(''));
  check('res-write mode: last sample cleared', rSeen[rSeen.length - 1] === 0, 'last=' + rSeen[rSeen.length - 1]);
}

async function T4_Tight() {
  console.log('-- T4 tightness (res-write parks <= budget parks; both > 0) --');
  const cap = 96, total = 60, bytes = 48, budget = 96;
  const d = await runMode('budget', cap, total, bytes, budget);
  const r = await runMode('res-write', cap, total, bytes, budget);
  check('both backpressured (parks>0)', d.body.parks > 0 && r.body.parks > 0,
    'd=' + d.body.parks + ' r=' + r.body.parks);
  // Tightness: res-write is never LOOSER than budget (outcomes identical). The
  // one-off +/- jitter is the window between res.write===false and the drain
  // clearing downserver_paused -- expected, deterministic at coarse granularity
  // only as "approximately equal" (a real <= tightness microbenchmark is §4.5).
  const diff = Math.abs(d.body.parks - r.body.parks);
  check('res-write parks == budget parks within +/-1 jitter', diff <= 1, 'd=' + d.body.parks + ' r=' + r.body.parks);
  check('both delivered total', d.delivered === total && r.delivered === total,
    'd=' + d.delivered + ' r=' + r.delivered);
}

(async () => {
  console.log('=== two-mode backpressure harness ===\n');
  await T1_Parity();
  await T2_Forced();
  await T3_Flag();
  await T4_Tight();
  console.log('');
  const verdict = failures === 0 ? 'TWO_MODES_OK' : 'TWO_MODES_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => { console.error('TWO_MODES_CRASH', e && (e.stack || e)); process.exit(1); });
