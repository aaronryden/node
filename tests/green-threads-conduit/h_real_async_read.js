'use strict';
// Real-async producer test (loopback form). The producer's file I/O runs on the
// caller/main thread via a real fs.createReadStream: each line read (a real
// async yield to uv_run) is channel-fed into the body as a STRING (the feed
// contract: payloads must be strings -- lib/green_threads.js "payload must be
// a string"), and the body awaits conn.read() (a green-local promise --
// suspends the fiber, yields to uv_run), then conn.write()s it out. Green
// bodies CAN require('fs') inline (the RPC bridge is the only require path;
// proven by gt_p0_require_fatal.js) -- this harness measures the INBOUND
// channel path, so the read side deliberately stays on the main thread. We
// measure parks/delivered/writeFalse and peak inflight so we can see whether
// the res-write() backpressure gate engages without the depth floor.
//
// The input file (default /tmp/conduit_stream_input.txt) is harness-owned:
// nothing else in the tree creates it, so it is self-generated when missing.
//
// Body signature (conn injected LAST by the conduit API): loopbackBody(cap, conn).
const g = require('green_threads');
const fs = require('fs');

function makeRes(cap) {
  const EventEmitter = require('events').EventEmitter;
  const sink = new EventEmitter();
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

// Body: read one line (async yield), write it out, repeat until feedEof (null).
async function loopbackBody(cap, conn) {
  let written = 0, parks = 0, sawErr = null;
  for (;;) {
    const line = await conn.read();            // green-local promise -> yields fiber to uv_run
    if (line === null) break;
    // The stream-error marker arrives as a JSON STRING (the feed contract):
    // {"__err__":true,"msg":"..."} -- JSON.stringify emits keys in insertion
    // order, so the prefix check is stable.
    if (line.startsWith('{"__err__":')) {
      try { sawErr = JSON.parse(line).msg; } catch (_) { sawErr = 'MARKER_PARSE_ERR'; }
      break;
    }
    const r = conn.write(String(line).slice(0, cap));
    if (r && r.then) parks += 1;
    await r;
    written += 1;
    if (written > 4000000) { sawErr = 'LOOP_GUARD'; break; }
  }
  return { written, parks, sawErr };
}

const MODE = (process.env.CONDUIT_MODE || 'res-write').toLowerCase();
const PATH = process.argv[2] || '/tmp/conduit_stream_input.txt';
const CAP = Number(process.env.CAP || 65536);
const THROTTLE = Number(process.env.THROTTLE || 8);   // pump res every N ticks
const TARGET_WRITES = Number(process.env.TARGET_WRITES || 1000000);

// Self-generate the input file when missing: it is harness-owned, and the
// stream-error path below (a missing file) is exactly what used to feed an
// object past the string-only channel guard. Deterministic content, enough
// lines to drive TARGET_WRITES writes through the loopback.
if (!fs.existsSync(PATH)) {
  const lines = new Array(TARGET_WRITES + 200000);
  for (let i = 0; i < lines.length; i++)
    lines[i] = 'gt-inbound-' + i + '-' + 'x'.repeat(24) + '\n';
  fs.writeFileSync(PATH, lines.join(''));
  console.log(`GENERATED_INPUT ${PATH} lines=${lines.length}`);
}

(async () => {
  const sink = makeRes(CAP);
  const { promise, channel } = g.spawn(loopbackBody, [CAP], { res: sink, mode: MODE });

  // Reader: real async file stream on the MAIN thread -> feeds lines green.
  const stream = fs.createReadStream(PATH, { highWaterMark: 65536 });
  let buffer = '';
  const feedLine = (line) => { channel.feed(line); };
  stream.on('data', (chunk) => {
    buffer += chunk.toString('utf8');
    let nl;
    while ((nl = buffer.indexOf('\n')) >= 0) { feedLine(buffer.slice(0, nl)); buffer = buffer.slice(nl + 1); }
  });
  stream.on('end', () => channel.feedEof());
  // The error marker is fed as a JSON STRING -- channel.feed rejects objects
  // ("payload must be a string"); the body decodes it via the prefix check.
  stream.on('error', (e) => channel.feed(JSON.stringify({ __err__: true, msg: e.message })));

  // Settled tracker: when the body settles (EOF, error marker, or the
  // target-window close below) there is nothing left to pump -- break instead
  // of spinning the guard ticks.
  let settled = false;
  promise.then(() => { settled = true; }, () => { settled = true; });

  const guard = { n: 0 };
  let maxOut = 0;
  let targetHit = false;
  const pump = () => { sink.state.bytes = 0; sink.writable = true; sink.writableLength = 0; sink.emit('drain'); };
  while (guard.n++ < 2000000) {
    if ((guard.n % THROTTLE) === 0) pump();
    const q = channel.query();
    const buffered = q.out_pipe_bytes + q.overflow_bytes + sink.state.bytes;
    if (buffered > maxOut) maxOut = buffered;
    if (!targetHit && sink.state.written >= TARGET_WRITES) {
      // Measurement window closed. Terminate the conduit cleanly so the body
      // settles instead of being abandoned mid-stream: EOF unblocks a parked
      // conn.read(), and the pump below keeps emitting 'drain' for a parked
      // conn.write(). Abandoning the body here used to wedge `await promise`
      // forever -- the next backpressured write parks with no pump to drain it.
      targetHit = true;
      channel.feedEof();
    }
    if (settled) break;
    await new Promise((r) => setImmediate(() => setImmediate(r)));
  }
  const b = await promise;
  sink.end();
  console.log(`MODE=${MODE} CAP=${CAP} THROTTLE=${THROTTLE} | parks=${b.parks} written=${b.written} res.written=${sink.state.written} res.writeFalse=${sink.state.writeFalse} max_inflight=${maxOut} err=${b.sawErr || 'none'}`);
  process.exit(0);
})().catch((e) => { console.error('CRASH', e && (e.stack || e)); process.exit(1); });
