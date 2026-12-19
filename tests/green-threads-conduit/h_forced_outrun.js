'use strict';
// Forced-outrun memory test — plan §4.1 (design-critical gate).
//
// Goal: prove the depth gate is the MANDATORY hard force-park by trying to
// OUTRUN it. Use a client whose res.write() ALWAYS returns true (no cap, never
// drains) -- so res.write never reports false and ep->downserver_paused is never
// set. If the only force-park were the res.write gate, this scenario would never
// park and the body would flood out_pipe with every chunk (unbounded memory).
//
// With the depth gate present (current build), the body must STILL park at budget:
//   - parks > 0              (the gate engaged without any res backpressure)
//   - max(out_pipe_bytes) <= budget   (depth floor bounds memory even when res never refuses)
//   - all `total` chunks delivered (correctness preserved)
//
// Fork-safe: recording `res` (no fork). Launched with GT_SHARED_HEAP=1.
const g = require('green_threads');

let failures = 0;
function check(name, ok, extra) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name + (extra ? ' (' + extra + ')' : '')); failures += 1; }
}
const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// A res that accepts EVERYTHING (write always true) and never drains -- the
// pathological "fast client that never backpressures" the depth gate must still
// tame. writableLength stays 0 (res never reports a full buffer).
function makeUnboundedRes() {
  const sink = { writable: true, writableEnded: false, writableLength: 0, state: { written: 0 } };
  sink.write = (chunk) => { sink.state.written += 1; return true; };  // never false -> res.write gate never trips
  return sink;
}

// Body: produce `total` fixed-width chunks OUT over an always-accepting res.
async function outboundBody(total, bytes, conn) {
  const pad = (p) => { let s = p; while (s.length < bytes) s += '0'; return s.substring(0, bytes); };
  let written = 0, parks = 0;
  for (let i = 0; i < total; i++) {
    const r = conn.write(pad('x' + i + ':'));
    if (r && r.then) parks += 1;
    await r;
    written += 1;
  }
  return { written, parks };
}

async function forced() {
  const total = 500, bytes = 128, budget = 1024;
  const sink = makeUnboundedRes();
  const { promise, channel } = g.spawn(outboundBody, [total, bytes], { res: sink, budget });

  let maxOut = 0, guard = 0, delivered = 0;
  while (guard++ < 20000) {
    await tick(); await tick();
    delivered = sink.state.written;
    const q = channel.query();
    if (q.out_pipe_bytes > maxOut) maxOut = q.out_pipe_bytes;
    if (delivered >= total) break;
  }
  const body = await promise;
  return { body, sink, maxOut, delivered, budget, total, bytes };
}

(async () => {
  console.log('=== forced-outrun memory test (depth floor) ===\n');
  const r = await forced();
  check('body delivered all chunks (correctness preserved)', r.delivered === r.total && r.body && r.body.written === r.total,
    'd=' + r.delivered + ' total=' + r.total);
  check('body PARKED (gate engaged without res backpressure)', r.body.parks > 0, 'parks=' + (r.body && r.body.parks));
  check('out_pipe_bytes NEVER exceeded budget (depth floor bounded memory)',
    r.maxOut <= r.budget, 'max=' + r.maxOut + ' budget=' + r.budget);
  check('memory bounded well under total stream size',
    r.maxOut <= r.budget, 'max=' + r.maxOut + ' vs total=' + (r.total * r.bytes));
  console.log('');
  console.log(failures === 0 ? 'FORCED_OK failures=0' : 'FORCED_FAIL failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => { console.error('FORCED_CRASH', e && (e.stack || e)); process.exit(1); });
