'use strict';
// Counterfactual necessity test for the depth floor (plan §4.1).
//
// Isolates what the depth floor ADDS: in-flight memory bounded by `budget`
// INDEPENDENT of downstream socket capacity and main-loop drain timing.
//
//   WITH depth floor     -> body parks SYNCHRONOUSLY on conn.write() when
//                           out_pipe bytes + next chunk > budget. No main-loop
//                           round trip. In-flight stays ~ budget regardless of
//                           how big the downstream socket (cap) is.
//
//   WITHOUT depth floor  -> park is gated ONLY on ep->downserver_paused. In
//                           default (kBudgetDepth) mode the flag is never set
//                           (the res.write===false setter is a no-op) -> body
//                           floods to the socket cap. In kResWrite mode the flag
//                           IS settable, yet empirically parks is STILL 0: the
//                           body's `await true` microtask loop outruns the async
//                           main-loop drain, so downserver_paused is always one
//                           write behind and never parks the racing body (probe
//                           shows the full stream in out_pipe before the first
//                           drain). Compare both against the floor build.
//
// Run twice and diff: set CONDUIT_TEST_MODE=budget|res-write (default budget).
//
// Prints a table: for each downstream socket `cap`, the peak in-flight memory
// and body.parks. Run once on the WITH-floor build and once on the WITHOUT-floor
// build, then diff.
//
// Fork-safe: recording `res` (no fork). Launched with GT_SHARED_HEAP=1.
const g = require('green_threads');

function makeRes(cap) {
  const sink = new (require('events').EventEmitter)();
  sink.writable = true; sink.writableEnded = false; sink.writableLength = 0; sink._chunks = [];
  sink.state = { written: 0, drained: 0, bytes: 0, writeFalse: 0, ended: false };
  sink.write = (chunk) => {
    if (sink.state.ended) return true;
    const len = String(chunk).length;
    if (sink.state.bytes + len > cap) { sink.writable = false; sink.state.writeFalse += 1; return false; }
    sink._chunks.push(String(chunk));
    sink.state.bytes += len; sink.state.written += 1;
    return true;
  };
  sink.end = () => { sink.state.ended = true; sink.writableEnded = true; };
  return sink;
}

async function outboundBody(total, bytes, conn) {
  const pad = (p) => { let s = p; while (s.length < bytes) s += '0'; return s.substring(0, bytes); };
  let written = 0, parks = 0;
  for (let i = 0; i < total; i++) {
    const r = conn.write(pad('c' + i + ':'));
    if (r && r.then) parks += 1;
    await r; written += 1;
  }
  return { written, parks };
}

// Drain the res sink every `throttle` ticks (simulates main-loop lag).
async function runThrottled(total, bytes, budget, cap, throttle, mode) {
  const sink = makeRes(cap);
  const spawnOpts = { res: sink, budget };
  if (mode === 'res-write') spawnOpts.mode = 'res-write';
  const { promise, channel } = g.spawn(outboundBody, [total, bytes], spawnOpts);
  let maxOut = 0, guard = 0, delivered = 0;
  let drainTick = 0;
  const pump = () => {
    const had = sink.state.bytes > 0;
    sink.state.drained += sink.state.bytes;
    sink.state.bytes = 0;
    sink.writable = true; sink.writableLength = 0;
    sink.emit('drain');
    return had;
  };
  while (guard++ < 100000) {
    if ((++drainTick) % throttle === 0) pump();
    await new Promise((r) => setImmediate(() => setImmediate(r)));
    delivered = sink.state.written;
    const q = channel.query();
    const jsPending = channel.pending ? channel.pending() : 0;
    const buffered = q.out_pipe_bytes + q.overflow_bytes + jsPending + sink.state.bytes;
    if (buffered > maxOut) maxOut = buffered;
    if (delivered >= total) break;
  }
  const body = await promise;
  return { body, maxOut, delivered, budget, total, bytes, cap, sink };
}

const TOTAL = 500, BYTES = 128, BUDGET = 1024, THROTTLE = 4;
const CAPS = [1024, 2048, 8192, 32768, 131072];
const MODE = (process.env.CONDUIT_TEST_MODE || 'budget').toLowerCase();

(async () => {
  console.log(`MODE=${MODE}  cap(socket)  budget  max_inflight  parks  delivered`);
  for (const cap of CAPS) {
    const r = await runThrottled(TOTAL, BYTES, BUDGET, cap, THROTTLE, MODE);
    console.log(
      `${String(cap).padEnd(13)}  ${String(BUDGET).padEnd(6)}  ` +
      `${String(r.maxOut).padEnd(11)}  ${String(r.body.parks).padEnd(5)}  ` +
      `${String(r.delivered).padEnd(9)}  writeFalse=${String(r.sink.state.writeFalse)}`
    );
  }
  process.exit(0);
})().catch((e) => { console.error('CRASH', e && (e.stack || e)); process.exit(1); });
