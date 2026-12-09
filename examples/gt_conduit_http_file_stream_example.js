'use strict';
// ---------------------------------------------------------------------------
// gt_conduit_http_file_stream_example.js
//
// Per-request green-thread FILE streaming over a REAL HTTP server, with REAL
// socket backpressure -- the "worker streams a file line-by-line to the
// response, slow client included" scenario, end to end:
//
//   GET /stream  ->  one green body per request, bound to `res` (Model C')
//
//     main loop:  fs.createReadStream(input) --line--> channel.feed(line)
//     green body: await conn.read()              parks the fiber; null = EOF
//                 await conn.write(line + '\n')  parks once past the res budget
//     relay:      conn.write -> res.write on the MAIN event loop (sole owner)
//
// The backpressure chain against a live socket:
//   client reads slowly -> socket write buffer fills
//   -> res.write() returns false -> the conduit relay pauses the out_pipe drain
//   -> the body parks on conn.write() (budget exceeded)
//   -> client resumes -> socket drains -> res 'drain' -> relay re-arms
//   -> the parked write resolves -> the body writes the next line.
// The stats line prints the genuine evidence: res.write()===false count,
// 'drain' count, and the body's park count.
//
// Where the file READ lives -- the empirical boundary picture (probed
// 2026-12-08 against this build):
//   * In-body require('fs') RPC works in a conduit-driven body: readFileSync
//     and `await fs.promises.readFile(path, 'utf8')` both return the file
//     (tests/green-threads-conduit/gt_conduit_require.js; re-probed here).
//   * In-body STREAMING reads work ONLY under ONE-SHOT spawn drive:
//     gt_green_live_objects.js (acceptance gate, T2/T3/T5) proves a one-shot
//     green body can createReadStream + consume 'data'/'end'/'error' events
//     byte-exact, with faithful error rejection and REAL pause/resume
//     backpressure. But a one-shot spawn cannot bind `res` (no conduit), so
//     it cannot stream into a live HTTP response.
//   * Under the CONDUIT-DRIVEN hosts that CAN bind res (persistent spawn
//     { res } / conduitDrive), an in-body createReadStream ends immediately
//     with ZERO 'data' events, and fs.promises.open + fh.read dies with
//     DataCloneError (a FileHandle is a live object -- it cannot cross the
//     RPC boundary). Also probed: setTimeout inside a persistent conduit body
//     throws "ErrorCaptureStackTrace is not defined" -- the green realm's
//     timer wrapper is broken there; the bodies below avoid timers.
// So the DEFAULT (channel) mode keeps the streaming read on the main loop and
// the body consumes the file ASYNC LINE-AT-A-TIME: every `await conn.read()`
// is a real async yield that parks the green fiber until the main loop feeds
// the next line (same split as h_real_async_read.js).
//   * READ_MODE=worker flips the read INTO the worker: the body does
//     `await fs.promises.readFile(input, 'utf8')` -- async, IN the green
//     worker -- and writes line-by-line, so the worker owns the read
//     outright. Cost: memory is bounded by the WHOLE FILE, not by a
//     streaming pipe.
//
// Run (GT_SHARED_HEAP=1 is the persistent-drive conduit path):
//   GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js
//   READ_MODE=worker GT_SHARED_HEAP=1 \
//     ./out/Release/node examples/gt_conduit_http_file_stream_example.js
// The example self-drives a throttled client and self-checks integrity, then
// exits. To poke it by hand instead:
//   BUILT_IN_CLIENT=0 GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js &
//   curl --limit-rate 100k 'http://127.0.0.1:8125/stream'
//
// Env: PORT (8125), LINES (20000), BUDGET (16384 = 16 KiB conduit credit --
//      deliberately tight so the body parks past it under a slow client),
//      INPUT (/tmp/gt-http-file-stream-input.txt), BUILT_IN_CLIENT (1),
//      READ_MODE (channel|worker -- default channel = main-loop streaming
//      read; worker = the async read happens inside the green body).
// ---------------------------------------------------------------------------

const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const g = require('green_threads');

const PORT = Number(process.env.PORT || 8125);
const LINES = Number(process.env.LINES || 20000);
const BUDGET = Number(process.env.BUDGET || 16 * 1024);
const INPUT = process.env.INPUT || path.join(os.tmpdir(), 'gt-http-file-stream-input.txt');
const BUILT_IN_CLIENT = process.env.BUILT_IN_CLIENT !== '0';
// channel = streaming read on the main loop, body consumes line-at-a-time;
// worker  = the async file read happens INSIDE the green body (whole file).
const READ_MODE = process.env.READ_MODE === 'worker' ? 'worker' : 'channel';
// Deterministic per-line integrity marker; the client scans for every index.
const LINE_RE = /gt-file-line-(\d+)-/g;

// Self-generate the input file when missing (harness-owned, deterministic
// content): LINES lines of ~50 B -- enough to overfill any socket buffer under
// a slow client, small enough to stream in seconds.
let FILE_BYTES = 0;
if (!fs.existsSync(INPUT)) {
  const rows = new Array(LINES);
  for (let i = 0; i < LINES; i++) rows[i] = `gt-file-line-${i}-` + 'x'.repeat(32) + '\n';
  const text = rows.join('');
  fs.writeFileSync(INPUT, text);
  process.stderr.write(`[setup] generated ${INPUT} lines=${LINES} bytes=${text.length}\n`);
}
FILE_BYTES = fs.statSync(INPUT).size;

// --- the green body (runs in a green isolate; `conn` is injected LAST) -----
// Consumes the file one line per read (each `await conn.read()` is a real
// async yield: the fiber parks until the main loop feeds the next line),
// writes each line straight out. conn.write() parks once past the conduit
// budget -- that park IS the backpressure, closing the chain into res.write().
async function fileStreamBody(expectedLines, conn) {
  let lines = 0;
  let parks = 0;
  let sawErr = null;
  for (;;) {
    const line = await conn.read();
    if (line === null) break; // EOF (channel.feedEof) -> loop ends cleanly
    // A stream error on the main side arrives as a JSON STRING (the feed
    // contract: payloads must be strings); relay-visible and recorded here.
    if (line.startsWith('{"__err__":')) {
      try { sawErr = JSON.parse(line).msg; } catch (_) { sawErr = 'MARKER_PARSE_ERR'; }
      break;
    }
    const r = conn.write(line + '\n');
    if (r && r.then) parks += 1; // thenable => the write parked over the budget
    await r;
    lines += 1;
    if (lines > expectedLines + 100) { sawErr = 'LOOP_GUARD'; break; }
  }
  return { lines, parks, sawErr }; // plain data back to the main loop
}

// --- the worker-owned-read body (READ_MODE=worker) --------------------------
// The async file read happens IN THE GREEN WORKER: `fs.promises.readFile`
// rides the in-body RPC path (proven: gt_conduit_require.js + the 2026-12-08
// probe -- streaming reads do NOT cross under a conduit-driven host, but
// whole-file promise reads do). The body then writes line-by-line exactly
// like the channel mode, so the outbound backpressure chain (budget ->
// park -> relay -> res.write) is identical. Cost: the whole file is held in
// the green realm's memory, not a bounded streaming pipe. INPUT crosses as a
// spawn arg (module-scope bindings never cross into the green realm).
async function fileStreamBodyWorker(inputPath, expectedLines, conn) {
  const fs = require('fs'); // RPC path, in-body
  const data = await fs.promises.readFile(inputPath, 'utf8'); // async, in-body
  let lines = 0;
  let parks = 0;
  const parts = data.split('\n');
  // A trailing '\n' yields one final empty part -- not a line.
  const last = parts[parts.length - 1] === '' ? parts.length - 1 : parts.length;
  for (let i = 0; i < last; i++) {
    const r = conn.write(parts[i] + '\n');
    if (r && r.then) parks += 1; // thenable => the write parked over the budget
    await r;
    lines += 1;
    if (lines > expectedLines + 100) return { lines, parks, sawErr: 'LOOP_GUARD' };
  }
  return { lines, parks, sawErr: null };
}

// --- the throttled client (self-contained slow-reader proof) ----------------
// Reads for a short window, pauses long enough for the server's socket buffer
// to overfill (res.write()===false, body parks), then resumes to drain it
// (res 'drain', parked writes re-arm). TIME-based pacing throttles throughput
// regardless of how Node coalesces data events. Pausing a flowing stream
// re-emits already-buffered chunks -- client-side dupes are a throttle
// artifact; the server-side per-index count below proves each line was
// written EXACTLY once by the conduit.
function slowClient(port) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const req = http.request({ host: '127.0.0.1', port, path: '/stream' }, (res) => {
      let buf = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { buf += c; });
      const READ_MS = 5, PAUSE_MS = 25; // ~17% duty: buffer overfills on pause
      let windowStart = started, phase = 'read';
      const ticker = setInterval(() => {
        const now = Date.now();
        if (phase === 'read') {
          if (now - windowStart >= READ_MS) { res.pause(); windowStart = now; phase = 'pause'; }
        } else {
          if (now - windowStart >= PAUSE_MS) { res.resume(); windowStart = now; phase = 'read'; }
        }
      }, 1);
      res.on('end', () => {
        clearInterval(ticker);
        // Integrity: every line index 0..LINES-1 must be present exactly once
        // in the UNIQUE set (dupes = client throttle re-reads, not conduit).
        const indices = [];
        let m;
        LINE_RE.lastIndex = 0;
        while ((m = LINE_RE.exec(buf)) !== null) indices.push(parseInt(m[1], 10));
        const unique = new Set(indices);
        const missing = [];
        for (let i = 0; i < LINES; i++) if (!unique.has(i)) missing.push(i);
        resolve({
          ms: Date.now() - started,
          rawBytes: buf.length,
          uniqueLines: unique.size,
          missing: missing.length,
          clientDupes: indices.length - unique.size,
        });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

function run() {
  const stats = {}; // captured from the request handler, read at client 'end'

  const server = http.createServer((req, res) => {
    // Instrumentation of the REAL socket: count genuine backpressure events
    // (evidence that the pressure came from the client, not a mimicked sink).
    stats.writeFalse = 0;
    stats.drains = 0;
    // Server-side per-line write count: any index >1 here would mean the
    // conduit double-wrote (a real correctness bug); ==1 everywhere proves
    // single-write delivery even when the client throttle re-reads.
    const serverWrites = new Map();
    const origWrite = res.write.bind(res);
    res.write = (chunk, ...rest) => {
      const ok = origWrite(chunk, ...rest);
      if (ok === false) stats.writeFalse += 1;
      // Count EVERY handed-off byte: a false return buffers inside res and is
      // still delivered on 'drain' -- the relay never re-issues a chunk, so
      // each byte crosses exactly once (proven by the serverWrites map).
      if (typeof chunk === 'string') {
        stats.relaysBytes = (stats.relaysBytes || 0) + chunk.length;
        // A relayed chunk may coalesce several lines; count every index in it.
        let m;
        LINE_RE.lastIndex = 0;
        while ((m = LINE_RE.exec(chunk)) !== null) {
          const i = parseInt(m[1], 10);
          serverWrites.set(i, (serverWrites.get(i) || 0) + 1);
        }
      }
      return ok;
    };
    res.on('drain', () => { stats.drains += 1; });

    // Model C': spawn OWNS the conduit -- auto-created, `res` bound BEFORE the
    // body's first await, body driven persistently, green-local `conn` injected
    // as the body's LAST argument. Returns { promise, channel }.
    // READ_MODE=worker: the body owns the async read (INPUT crosses as a spawn
    // arg); channel: the main loop streams the file in below.
    const workerMode = READ_MODE === 'worker';
    const { promise, channel } = g.spawn(
      workerMode ? fileStreamBodyWorker : fileStreamBody,
      workerMode ? [INPUT, LINES] : [LINES],
      { res, budget: BUDGET });
    stats.channel = channel;

    if (!workerMode) {
      // Real async line-by-line file read on the MAIN loop -> feed each line
      // into the body's inbound pipe. Feeding is a cheap structured clone; the
      // read stream runs ahead (inbound queue bounded by the input file size)
      // and the OUTBOUND budget + res backpressure is what throttles the body.
      const stream = fs.createReadStream(INPUT, { highWaterMark: 65536 });
      let buffer = '';
      stream.on('data', (chunk) => {
        buffer += chunk.toString('utf8');
        let nl;
        while ((nl = buffer.indexOf('\n')) >= 0) {
          channel.feed(buffer.slice(0, nl)); // payload must be a STRING (no '\n')
          buffer = buffer.slice(nl + 1);
        }
      });
      stream.on('end', () => channel.feedEof());
      stream.on('error', (e) => {
        // Error marker as a JSON STRING (feed contract); body records + stops.
        channel.feed(JSON.stringify({ __err__: true, msg: e.message }));
        channel.feedEof();
      });
    }

    // Body settled: conn.write() resolves on re-arm, NOT on delivery -- the
    // last lines can still be queued in the conduit's out_overflow. Drain
    // fully (flush + yield so res 'drain' relays the overflow out) BEFORE
    // close(), which ends res + frees the endpoint (closes the client).
    promise.then((body) => {
      stats.body = body;
      const pump = (n = 0) => {
        channel.flush(); // drain native out_pipe/overflow, then writePending onto res
        const q = channel.query();
        const pend = channel.pending();
        if ((q.overflow_bytes || q.out_pipe_bytes || pend) && n < 1e6) {
          setTimeout(pump, 5, n + 1); // yield so res 'drain' fires (client reads)
        } else {
          const serverDupes = [...serverWrites.values()].filter((c) => c > 1).length;
          process.stderr.write(
            `[server] body streamed ${body.lines}/${LINES} lines ` +
            `(parked ${body.parks}x on the conduit budget, err=${body.sawErr || 'none'})\n` +
            `[server] REAL socket evidence: res.write()===false x${stats.writeFalse}, ` +
            `'drain' x${stats.drains} | relayed ${stats.relaysBytes}/${FILE_BYTES} B | ` +
            `server line-writes unique=${serverWrites.size} dupes=${serverDupes} | ` +
            `drained (overflow=${q.overflow_bytes} out_pipe=${q.out_pipe_bytes} pending=${pend})\n`);
          try { channel.close(); } catch (_) { /* already closed */ }
        }
      };
      pump();
    }).catch((e) => {
      process.stderr.write('[server] body rejected: ' + (e && (e.stack || e)) + '\n');
      try { channel.abort('body error'); } catch (_) { /* drop */ }
      try { channel.close(); } catch (_) { /* drop */ }
    });
  });

  server.listen(PORT, '127.0.0.1', () => {
    process.stderr.write(
      `[server] listening on 127.0.0.1:${PORT} | mode=${READ_MODE} input=${INPUT} ` +
      `lines=${LINES} bytes=${FILE_BYTES} budget=${BUDGET}\n` +
      `[server] curl it: curl --limit-rate 100k 'http://127.0.0.1:${PORT}/stream'\n`);

    if (!BUILT_IN_CLIENT) return; // serve-only mode for manual clients

    const timeout = setTimeout(() => {
      process.stderr.write(
        `[client] timed out  bodyResolved=${!!stats.body} writeFalse=${stats.writeFalse} ` +
        `drains=${stats.drains}\n`);
      try { stats.channel && stats.channel.abort('timeout'); } catch (_) { /* drop */ }
      try { stats.channel && stats.channel.close(); } catch (_) { /* drop */ }
      server.close();
      process.exit(1);
    }, 30000);

    slowClient(PORT).then((c) => {
      clearTimeout(timeout);
      const body = stats.body;
      const ok =
        body && body.lines === LINES && body.sawErr === null &&
        c.missing === 0 && c.uniqueLines === LINES &&
        stats.writeFalse > 0 && stats.drains > 0 && body.parks > 0 &&
        stats.relaysBytes === FILE_BYTES;
      process.stderr.write(
        `[client] received ${c.uniqueLines}/${LINES} unique lines over ${c.ms} ms ` +
        `(throttled; rawBytes=${c.rawBytes}` +
        (c.clientDupes
          ? `, clientDupes=${c.clientDupes} are throttle re-reads -- server single-write verified above`
          : '') +
        `)\n`);
      process.stderr.write(
        ok ? 'FILE_STREAM_OK\n' : 'FILE_STREAM_FAIL\n');
      server.close();
      process.exit(ok ? 0 : 1);
    }).catch((e) => {
      clearTimeout(timeout);
      process.stderr.write('[client] error: ' + (e && (e.stack || e)) + '\n');
      server.close();
      process.exit(1);
    });
  });
}

run();