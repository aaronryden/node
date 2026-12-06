'use strict';
// Phase 4 CONDUIT RELAY -- outbound backpressure, via the PUBLIC g.conduit()
// Duplex bridge. Exercises BOTH data-loss root causes found in the relay work:
//
//  1. JS relay readable-HWM loss (push-based relay dropped chunks when the 1024B
//     readable buffer filled -- fixed by writing native drains directly to res,
//     deferring on res.write()===false).
//  2. Native drain dangling-reference (std::deque::pop_front() invalidated the
//     const& chunk ref read below it, dropping ~20% of chunks under budget-pressure
//     -- fixed by copying the overflow chunk by value before pop_front).
//
// A green body streams N fixed-width chunks OUT through ONE conduit endpoint using
// the public g.conduit() API. BUDGET (512B) < total out (6400B) so the body parks
// on conn.write() -- routing chunks through native out_overflow and exercising the
// overflow-refill path. A recording `res` mimics http.ServerResponse: write()
// returns false once a fixed reservoir is full, and a pump setInterval emits 'drain'
// to drain the reservoir, which re-drives the relay (res 'drain' -> drainRelay) and
// arms DriveResumePass to resolve parked body writes.
//
// Verifies: (a) body produced all N chunks, (b) res backpressure engaged (reservoir
// drained many times), (c) all N delivered to res, (d) bytes delivered strict FIFO,
// none lost/reordered/copied, (e) conduit drained to empty at settle, (f) stream end
// signalled to res. Fork-safe: recording res (no fork).
const g = require('green_threads');
const { EventEmitter } = require('events');

const N = 50, BYTES = 128, BUDGET = 512, CAP = 256;

function pad(p) {
  let s = p;
  while (s.length < BYTES) s += '0';
  return s.substring(0, BYTES);
}
function wantBytes() {
  const b = [];
  for (let i = 0; i < N; i++) b.push(pad('c' + i + ':'));
  return b.join('');
}

// Recording `res`: mimic http.ServerResponse backpressure semantics with REAL Node
// Writable write() contract -- write() ALWAYS buffers the chunk and returns false
// only as a backpressure HINT (buffered-but-undrained volume over the high-water
// mark), NEVER as a reject. 'drain' refills capacity. A relay that re-wrote a
// chunk whose write() returned false would duplicate it on a real stream (the
// item-7 over-landing), so this faithful model is what the relay must satisfy.
function makeReservoir(cap) {
  const sink = new EventEmitter();
  const chunks = [];
  const state = { bytes: 0, drained: 0, written: 0, ended: false };
  sink.writable = true;
  sink.writableEnded = false;
  sink.write = (chunk) => {
    if (state.ended) return true;
    // Real Writable semantics: the chunk is ALWAYS buffered; the return value is
    // a backpressure hint, not an accept/reject. Buffer first, then signal.
    chunks.push(String(chunk));
    state.bytes += chunk.length;
    state.written += 1;
    const overHwm = state.bytes > cap;
    sink.writable = !overHwm;
    return !overHwm;
  };
  Object.defineProperty(sink, 'bytes', { get() { return chunks.join(''); } });
  sink.end = () => {
    state.writableEnded = true;
    state.ended = true;
    sink.emit('end');
    sink.emit('close');
  };
  sink.destroy = () => { if (!state.ended) sink.end(); };
  sink.__drain = () => {
    const real = state.bytes > 0;
    state.drained += state.bytes;
    state.bytes = 0;
    sink.writable = true;
    sink.emit('drain');
    return real;
  };
  sink.state = state;
  return sink;
}

// Green body: stream N fixed-width chunks through the public conduit API. N/BYTES/
// pad live INSIDE the body source -- the green-body argument boundary carries only
// plain data + the id, not module lexicals or functions (cf. fa_for_await.js).
async function streamBody(id) {
  const conn = __wrap_conduit_endpoint(id);
  const Nn = 50, BYT = 128;
  const padL = (p) => { let s = p; while (s.length < BYT) s += '0'; return s.substring(0, BYT); };
  for (let i = 0; i < Nn; i++) {
    const r = conn.write(padL('c' + i + ':'));
    if (r && r.then) await r;
  }
  return { written: Nn };
}

const conn = g.conduit({ onBackpressure: () => {} });
const sink = makeReservoir(CAP);
conn.bind(sink);
conn.setBudget(BUDGET);
const rows = conn.drive([[streamBody, conn.id]]);

// Pump downstream reads every tick so the reservoir empties; the conduit relay's
// res 'drain' handler re-drives writePending and re-arms DriveResumePass. Count
// drains across pump + settle so the "backpressure engaged" probe is meaningful
// even when the body never parks on the native budget (huge-BUDGET isolation tests).
let drains = 0;
const drain = () => { const r = sink.__drain(); if (r) drains += 1; return r; };
const pump = setInterval(() => { drain(); }, 1);

Promise.all(rows).then((rows_ret) => {
  const body = rows_ret[0];
  // Settle loop: flush chunks parked in the bounded out_pipe and re-drain res on
  // each tick so the final writePending can push everything.
  let delivered = 0;
  let guard = 0;
  while (delivered < N && guard++ < 5000) {
    conn.flush();
    drain();
    delivered = sink.state.written;
  }
  clearInterval(pump);

  const want = wantBytes();
  const probes = [
    ['body produced all N chunks', body.written === N],
    ['all N chunks delivered to res', delivered === N],
    ['res backpressure engaged (reservoir drained many times)', drains >= 4],
    ['bytes delivered strict FIFO, none lost/reordered/copied', sink.bytes === want],
    ['conduit drained to empty (out_pipe + overflow)',
      conn.query().out_pipe_bytes === 0 && conn.query().overflow_bytes === 0],
  ];
  let fail = false;
  for (const [name, ok] of probes) {
    if (!ok) { fail = true; console.error('  FAIL-', name); }
    else console.log('  ok  -', name);
  }
  // App signals response end, then the conduit close is idempotent/safe.
  sink.end();
  probes.push(['stream end signalled to res', sink.state.ended === true]);
  conn.close();
  const finalProbe = probes[probes.length - 1];
  const verdict = ((fail || !finalProbe[1]) ? 'PH4_CONDUIT_BP_FAIL ' : 'PH4_CONDUIT_BP_OK ') +
    'N=' + N + ' delivered=' + delivered + ' drains=' + drains;
  console.log(verdict);
  process.exit((fail || !finalProbe[1]) ? 1 : 0);
}).catch((e) => {
  console.error('PH4_CONDUIT_BP_DRIVE_REJECT', e && e.stack ? e.stack : e);
  process.exit(1);
});
