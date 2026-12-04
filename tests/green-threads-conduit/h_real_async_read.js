'use strict';
// Real-async producer test (loopback form). Green bodies CANNOT require('fs') at
// runtime (it FATAL-crashes the isolate), so the producer's file I/O runs on the
// caller/main thread via a real fs.createReadStream. Each line read (real async
// yield to uv_run) is channel-fed into the body, which awaits conn.read() (a
// green-local promise -- suspends the fiber, yields to uv_run), then conn.write()s
// it out. We measure parks/delivered/writeFalse and peak inflight so we can see
// whether the res-write() backpressure gate engages without the depth floor.
//
// Body signature (conn injected LAST): loopbackBody(conn, cap).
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
async function loopbackBody(conn, cap) {
  let written = 0, parks = 0, sawErr = null;
  for (;;) {
    const line = await conn.read();            // green-local promise -> yields fiber to uv_run
    if (line === null) break;
    if (line && line.__err__) { sawErr = line.msg; break; }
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

(async () => {
  const sink = makeRes(CAP);
  const { promise, channel } = g.spawn(loopbackBody, [null, CAP], { res: sink, mode: MODE });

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
  stream.on('error', (e) => channel.feed({ __err__: true, msg: e.message }));

  const guard = { n: 0 };
  let maxOut = 0;
  const pump = () => { sink.state.bytes = 0; sink.writable = true; sink.writableLength = 0; sink.emit('drain'); };
  while (guard.n++ < 2000000) {
    if ((guard.n % THROTTLE) === 0) pump();
    const q = channel.query();
    const buffered = q.out_pipe_bytes + q.overflow_bytes + sink.state.bytes;
    if (buffered > maxOut) maxOut = buffered;
    if (sink.state.written >= 1000000) break;
    await new Promise((r) => setImmediate(() => setImmediate(r)));
  }
  const b = await promise;
  sink.end();
  console.log(`MODE=${MODE} CAP=${CAP} THROTTLE=${THROTTLE} | parks=${b.parks} written=${b.written} res.written=${sink.state.written} res.writeFalse=${sink.state.writeFalse} max_inflight=${maxOut} err=${b.sawErr || 'none'}`);
  process.exit(0);
})().catch((e) => { console.error('CRASH', e && (e.stack || e)); process.exit(1); });
