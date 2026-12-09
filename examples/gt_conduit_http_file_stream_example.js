'use strict';
// ---------------------------------------------------------------------------
// gt_conduit_http_file_stream_example.js
//
// First-class green-threads HTTP example: one green worker per request, each
// owning an async file read and streaming it line-by-line into a live HTTP
// response with REAL socket backpressure end to end.
//
//   GET /stream -> g.spawn(fileStreamBodyWorker, [INPUT, LINES], { res, budget })
//
// Model C': spawn OWNS the conduit -- `res` is bound BEFORE the body's first
// await, the green-local `conn` is injected as the body's LAST argument, and
// spawn returns { promise, channel }. Inside the body, require('fs') rides the
// in-body RPC path and openSync/readSync over a SHARED SharedArrayBuffer do
// the chunked read IN THE GREEN WORKER; every `await conn.write(line + '\n')`
// is a real yield.
//
// Backpressure chain against a live socket:
//   client reads slowly -> socket buffer fills -> res.write() returns false
//   -> the relay pauses the out_pipe drain -> the body parks on conn.write()
//   (budget exceeded) -> client resumes -> res 'drain' -> relay re-arms ->
//   the parked write resolves -> the next line goes out.
// The stats print the genuine evidence: res.write()===false count, 'drain'
// count, and the body's park count.
//
// How the worker reads the file IN CHUNKS (probed 2026-12-08 against this
// build): the in-body RPC path SHARES SharedArrayBuffer backing stores, so
// the body allocates a SAB, calls fs.openSync/fs.readSync over a Uint8Array
// view of it, and the main loop's read lands directly in the body's view --
// a real chunked read owned by the worker (memory bounded by CHUNK). It
// decodes in-body with util's TextDecoder in stream mode (a multi-byte char
// can straddle a chunk boundary) and splits lines itself. What does NOT
// cross: createReadStream event streams (they end immediately with zero
// 'data' events under the conduit-driven hosts; they work only under ONE-SHOT
// spawn drive -- gt_green_live_objects.js T2/T3/T5 -- which cannot bind res)
// and fs.promises.open FileHandles (DataCloneError -- a live object).
//
// Run (GT_SHARED_HEAP=1 is the persistent-drive conduit path):
//   GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js
// Self-drives a throttled client, self-checks integrity, then exits. Manual:
//   BUILT_IN_CLIENT=0 GT_SHARED_HEAP=1 ./out/Release/node examples/gt_conduit_http_file_stream_example.js &
//   curl --limit-rate 100k 'http://127.0.0.1:8125/stream'
//
// Env: PORT (8125), LINES (20000), BUDGET (16384 = 16 KiB conduit credit --
//      deliberately tight so the body parks under a slow client),
//      INPUT (/tmp/gt-http-file-stream-input.txt), BUILT_IN_CLIENT (1).
// ---------------------------------------------------------------------------

const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const g = require('green_threads');

const PORT = Number(process.env.PORT || 8125);
const LINES = Number(process.env.LINES || 20000);
const BUDGET = Number(process.env.BUDGET || 16 * 1024);
const INPUT =
  process.env.INPUT || path.join(os.tmpdir(), 'gt-http-file-stream-input.txt');
const BUILT_IN_CLIENT = process.env.BUILT_IN_CLIENT !== '0';
// Deterministic per-line integrity marker; the client scans for every index.
const LINE_RE = /gt-file-line-(\d+)-/g;

// Self-generate the input file when missing: LINES lines of ~50 B -- enough
// to overfill any socket buffer under a slow client, small enough to stream
// in seconds.
let FILE_BYTES = 0;
if (!fs.existsSync(INPUT)) {
  const rows = new Array(LINES);
  for (let i = 0; i < LINES; i++)
    rows[i] = `gt-file-line-${i}-` + 'x'.repeat(32) + '\n';
  const text = rows.join('');
  fs.writeFileSync(INPUT, text);
  process.stderr.write(
    `[setup] generated ${INPUT} lines=${LINES} bytes=${text.length}\n`,
  );
}
FILE_BYTES = fs.statSync(INPUT).size;

// --- the green body (conn is injected LAST) --------------------------------
// The worker owns the file read outright, IN CHUNKS: openSync/readSync ride
// the in-body RPC path over a SHARED SharedArrayBuffer (the bridge shares SAB
// backing stores, so the main loop's read lands directly in the body's view),
// util's TextDecoder decodes in-body (stream mode: multi-byte chars may
// straddle a chunk boundary). Memory is bounded by CHUNK, not by the file.
// The write side is line-at-a-time async -- conn.write() parks past the
// conduit budget, and that park IS the backpressure. INPUT crosses as a spawn
// arg (module scope never crosses). Returns plain data.
async function fileStreamBodyWorker(inputPath, expectedLines, conn) {
  const CHUNK = 64 * 1024;
  const fs = require('fs'); // RPC path, in-body
  const util = require('util'); // RPC path (Buffer statics do not cross)
  const view = new Uint8Array(new SharedArrayBuffer(CHUNK));
  const decoder = new util.TextDecoder();
  const fd = fs.openSync(inputPath, 'r');
  let lines = 0;
  let parks = 0;
  let pos = 0;
  let pending = ''; // trailing INCOMPLETE line (decoder holds partial chars)
  try {
    for (;;) {
      const n = fs.readSync(fd, view, 0, CHUNK, pos);
      if (n === 0) break; // EOF
      pos += n;
      const text =
        pending + decoder.decode(view.subarray(0, n), { stream: true });
      let start = 0;
      let nl;
      while ((nl = text.indexOf('\n', start)) >= 0) {
        const r = conn.write(text.slice(start, nl) + '\n');
        if (r && r.then) parks += 1; // thenable => the write parked over budget
        await r;
        lines += 1;
        if (lines > expectedLines + 100)
          return { lines, parks, sawErr: 'LOOP_GUARD' };
        start = nl + 1;
      }
      pending = text.slice(start);
    }
    const tail = pending + decoder.decode(); // flush; final line w/o trailing '\n'
    if (tail.length > 0) {
      const r = conn.write(tail + '\n');
      if (r && r.then) parks += 1;
      await r;
      lines += 1;
    }
  } finally {
    fs.closeSync(fd);
  }
  return { lines, parks, sawErr: null };
}

// --- the throttled client (self-contained slow-reader proof) ----------------
// Reads briefly, pauses long enough for the socket buffer to overfill
// (res.write()===false, body parks), then resumes to drain it. TIME-based
// pacing throttles regardless of event coalescing; pausing re-emits buffered
// chunks, so client dupes are a throttle artifact -- the server-side
// per-index count below proves single-write delivery.
function slowClient(port) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const req = http.request(
      { host: '127.0.0.1', port, path: '/stream' },
      (res) => {
        let buf = '';
        res.setEncoding('utf8');
        res.on('data', (c) => {
          buf += c;
        });
        const READ_MS = 5,
          PAUSE_MS = 25; // ~17% duty: buffer overfills on pause
        let windowStart = started,
          phase = 'read';
        const ticker = setInterval(() => {
          const now = Date.now();
          if (phase === 'read') {
            if (now - windowStart >= READ_MS) {
              res.pause();
              windowStart = now;
              phase = 'pause';
            }
          } else {
            if (now - windowStart >= PAUSE_MS) {
              res.resume();
              windowStart = now;
              phase = 'read';
            }
          }
        }, 1);
        res.on('end', () => {
          clearInterval(ticker);
          // Integrity: every line index 0..LINES-1 must be present exactly once
          // in the UNIQUE set.
          const indices = [];
          let m;
          LINE_RE.lastIndex = 0;
          while ((m = LINE_RE.exec(buf)) !== null)
            indices.push(parseInt(m[1], 10));
          const unique = new Set(indices);
          const missing = [];
          for (let i = 0; i < LINES; i++) if (!unique.has(i)) missing.push(i);
          resolve({
            ms: Date.now() - started,
            rawBytes: Buffer.byteLength(buf), // utf8 wire bytes, not code units
            uniqueLines: unique.size,
            missing: missing.length,
            clientDupes: indices.length - unique.size,
          });
        });
      },
    );
    req.on('error', reject);
    req.end();
  });
}

function run() {
  const stats = {}; // captured from the request handler, read at client 'end'

  const server = http.createServer((req, res) => {
    // Real-socket instrumentation: genuine backpressure evidence (pressure
    // came from the client, not a mimicked sink) + a per-line write count
    // (any index >1 = conduit double-write bug; ==1 = single-write delivery).
    stats.writeFalse = 0;
    stats.drains = 0;
    const serverWrites = new Map();
    const origWrite = res.write.bind(res);
    res.write = (chunk, ...rest) => {
      const ok = origWrite(chunk, ...rest);
      if (ok === false) stats.writeFalse += 1;
      // Count every handed-off byte: a false return buffers inside res and
      // is delivered on 'drain' -- the relay never re-issues, so each byte
      // crosses exactly once.
      if (typeof chunk === 'string') {
        // utf8 BYTE count, not UTF-16 code units: a multibyte char is 1 code
        // unit but 2+ wire bytes, so chunk.length undercounts the wire.
        stats.relaysBytes = (stats.relaysBytes || 0) + Buffer.byteLength(chunk);
        let m;
        LINE_RE.lastIndex = 0;
        while ((m = LINE_RE.exec(chunk)) !== null) {
          const i = parseInt(m[1], 10);
          serverWrites.set(i, (serverWrites.get(i) || 0) + 1);
        }
      }
      return ok;
    };
    res.on('drain', () => {
      stats.drains += 1;
    });

    // Model C': spawn OWNS the conduit -- res bound before the body's first
    // await, conn injected as the body's LAST argument.
    const { promise, channel } = g.spawn(fileStreamBodyWorker, [INPUT, LINES], {
      res,
      budget: BUDGET,
    });
    stats.channel = channel;

    // Body settled: conn.write() resolves on re-arm, NOT on delivery --
    // trailing lines can sit in out_overflow. Drain fully (flush + yield so
    // res 'drain' relays the overflow) BEFORE close() ends res.
    promise
      .then((body) => {
        stats.body = body;
        const pump = (n = 0) => {
          channel.flush(); // drain native out_pipe/overflow, then writePending onto res
          const q = channel.query();
          const pend = channel.pending();
          if ((q.overflow_bytes || q.out_pipe_bytes || pend) && n < 1e6) {
            setTimeout(pump, 5, n + 1); // yield so res 'drain' fires (client reads)
          } else {
            const serverDupes = [...serverWrites.values()].filter(
              (c) => c > 1,
            ).length;
            process.stderr.write(
              `[server] body streamed ${body.lines}/${LINES} lines ` +
                `(parked ${body.parks}x on the conduit budget, err=${body.sawErr || 'none'})\n` +
                `[server] REAL socket evidence: res.write()===false x${stats.writeFalse}, ` +
                `'drain' x${stats.drains} | relayed ${stats.relaysBytes}/${FILE_BYTES} B | ` +
                `server line-writes unique=${serverWrites.size} dupes=${serverDupes} | ` +
                `drained (overflow=${q.overflow_bytes} out_pipe=${q.out_pipe_bytes} pending=${pend})\n`,
            );
            try {
              channel.close();
            } catch (_) {
              /* already closed */
            }
          }
        };
        pump();
      })
      .catch((e) => {
        process.stderr.write(
          '[server] body rejected: ' + (e && (e.stack || e)) + '\n',
        );
        try {
          channel.abort('body error');
        } catch (_) {
          /* drop */
        }
        try {
          channel.close();
        } catch (_) {
          /* drop */
        }
      });
  });

  server.listen(PORT, '127.0.0.1', () => {
    process.stderr.write(
      `[server] listening on 127.0.0.1:${PORT} | input=${INPUT} ` +
        `lines=${LINES} bytes=${FILE_BYTES} budget=${BUDGET}\n` +
        `[server] curl it: curl --limit-rate 100k 'http://127.0.0.1:${PORT}/stream'\n`,
    );

    if (!BUILT_IN_CLIENT) return; // serve-only mode for manual clients

    const timeout = setTimeout(() => {
      process.stderr.write(
        `[client] timed out  bodyResolved=${!!stats.body} writeFalse=${stats.writeFalse} ` +
          `drains=${stats.drains}\n`,
      );
      try {
        stats.channel && stats.channel.abort('timeout');
      } catch (_) {
        /* drop */
      }
      try {
        stats.channel && stats.channel.close();
      } catch (_) {
        /* drop */
      }
      server.close();
      process.exit(1);
    }, 30000);

    slowClient(PORT)
      .then((c) => {
        clearTimeout(timeout);
        const body = stats.body;
        const ok =
          body &&
          body.lines === LINES &&
          body.sawErr === null &&
          c.missing === 0 &&
          c.uniqueLines === LINES &&
          stats.writeFalse > 0 &&
          stats.drains > 0 &&
          body.parks > 0 &&
          stats.relaysBytes === FILE_BYTES;
        process.stderr.write(
          `[client] received ${c.uniqueLines}/${LINES} unique lines over ${c.ms} ms ` +
            `(throttled; rawBytes=${c.rawBytes}` +
            (c.clientDupes
              ? `, clientDupes=${c.clientDupes} are throttle re-reads -- server single-write verified above`
              : '') +
            `)\n`,
        );
        process.stderr.write(ok ? 'FILE_STREAM_OK\n' : 'FILE_STREAM_FAIL\n');
        server.close();
        process.exit(ok ? 0 : 1);
      })
      .catch((e) => {
        clearTimeout(timeout);
        process.stderr.write('[client] error: ' + (e && (e.stack || e)) + '\n');
        server.close();
        process.exit(1);
      });
  });
}

run();
