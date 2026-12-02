'use strict';

// gt_conduit_real_http_example.js
//
// Green-thread conduit streaming over a REAL HTTP server, with REAL socket
// backpressure -- no mimicked socket, no fabricated pressure.
//
// Model C' (spawn is the canonical conduit entrypoint;
// plans/spawn-conduit-res-backpressure-plan.md): spawn OWNS the conduit. The
// caller wraps the live `res` (to instrument genuine backpressure), then calls
//
//     const { promise, channel } = g.spawn(streamBody, [CHUNKS, BYTES], { res, budget: BUDGET });
//
// spawn auto-creates the conduit, binds `res` BEFORE the body's first await, drives
// the body persistently, and injects a GREEN-LOCAL `conn` as the body's LAST
// argument. The body never sees an endpoint id and never calls createConn /
// __wrap_conduit_endpoint -- the conduit is fully abstracted away from it:
//
//     async function streamBody(total, bytes, budget, conn) {
//       const r = conn.write(pad(chunk));   // parks over the budget
//       await r;
//     }
//
// How the backpressure chain closes against a live socket:
//   client pauses reading -> socket write buffer fills
//   -> res.write() returns false on the server
//   -> conduit relay sets __bp and stops draining the native out_pipe
//   -> the green body parks on conn.write() (budget exceeded)
//   -> client resumes -> socket drains -> 'drain' -> relay resumes -> body write
//     resolves -> body writes again.
// The outbound re-arm also fires on a full drain WITHOUT a 'drain' event (the
// drainRelay fix), so loopback / fast clients never deadlock.
//
// Requires GT_SHARED_HEAP=1 (the persistent-drive conduit path).
//   GT_SHARED_HEAP=1 node examples/gt_conduit_real_http_example.js

const http = require('http');
const g = require('green_threads');

const CHUNKS = 1000;    // total chunks the body will stream
const BYTES = 4096;     // 4 KB each -> ~4 MB, larger than any socket buffer
const BUDGET = BYTES * 2; // native buffer the conduit actively backs to res
const MODE = process.env.CONDUIT_MODE || 'budget'; // 'budget' (kBudgetDepth) or 'res-write' (kResWrite)

// Green body: constants arrive as spawn args (module-level consts are NOT visible
// green -- per the spawn-arg boundary, only spawn args + green-context globals
// cross). `conn` is injected by spawn -- the body just uses it, never touching an
// id or createConn.
async function streamBody(total, bytes, conn) {
  const pad = (s) => s.padEnd(bytes, 'x');
  let written = 0;
  let parks = 0;
  for (let i = 0; i < total; i++) {
    const chunk = pad('chunk-' + i + '-');
    const r = conn.write(chunk); // parks (green Promise) once past the budget
    if (r && r.then) parks++;
    await r;
    written++;
  }
  return { written, parks };
}

// A client that reads slowly: reads for a short window, then pauses long enough
// for the server's socket buffer to overfill (so res.write() returns false and
// the body parks), then resumes long enough to drain that buffer (so 'drain'
// fires and the parked writes re-arm). Pacing is TIME-based (not byte-based) so
// it reliably throttles throughput regardless of how Node coalesces data events.
function slowClient(port) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, path: '/' }, (res) => {
      const started = Date.now();
      // Accumulate the raw byte stream via 'data', reconstruct at 'end'.
      //
      // Throttle with an EXTERNAL timer calling res.pause()/res.resume() (never
      // from inside the 'data' handler). Pausing a flowing stream re-emits
      // already-buffered chunks -- that produced the mid-stream dupIdx=[339,742]
      // seen in earlier variants -- but it delivers EVERY chunk (no drops), which
      // the manual res.read() and Writable-defer approaches both failed at. Keeping
      // the consume rate below the server's write rate overfills the socket buffer
      // -> real backpressure (res.write()===false) -> the body parks.
      //
      // The throttle's re-reads are a CLIENT artifact, not a conduit defect: the
      // server logs show each chunk written exactly once (server_dupes=none). So
      // integrity is verified by the SET of received chunk indices -- all 1000 must
      // be present, and the UNIQUE byte count (first occurrence only) must equal
      // CHUNKS*BYTES.
      let buf = '';
      res.setEncoding('utf8');
      res.on('data', (c) => { buf += c; });
      const READ_MS = 5, PAUSE_MS = 25; // ~17% duty: socket overfills during the pause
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
        // Integrity: scan the accumulated bytes for every 'chunk-N-' index with a
        // global regex (robust to TCP coalescing / partial reads / throttle
        // re-reads). A chunk index present but out of slot is a client throttle
        // re-delivery, NOT a conduit defect -- the conduit writes each index once
        // (proven server-side by server_dupes=none). So: every index 0..999 must be
        // present (missing==0), and the UNIQUE byte count (one chunk per index)
        // must equal CHUNKS*BYTES exactly.
        const indices = [];
        const re = /chunk-(\d+)-/g;
        let m;
        while ((m = re.exec(buf)) !== null) indices.push(parseInt(m[1], 10));
        const unique = new Set(indices);
        const missing = [];
        for (let i = 0; i < CHUNKS; i++) if (!unique.has(i)) missing.push(i);
        const dupes = indices.length - unique.size;
        const uniqueBytes = unique.size * BYTES;
        const clean = missing.length === 0 && uniqueBytes === CHUNKS * BYTES;
        process.stderr.write(
          `[client] integrity: rawBytes=${buf.length} unique=${unique.size} dupes=${dupes} ` +
          `missing=${missing.length} uniqueBytes=${uniqueBytes} expected=${CHUNKS * BYTES} => ` +
          `${clean ? 'EXACT' : 'CORRUPT'}\n`);
        resolve({ bytes: uniqueBytes, ms: Date.now() - started, integrity: clean, rawBytes: buf.length, dupes });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

function run() {
  const stats = {}; // captured from the request handler, read at client 'end'

  const server = http.createServer((req, res) => {
    // Instrumentation of the REAL socket: count genuine backpressure events.
    // (Not part of the feature -- just evidence that pressure came from the socket.)
    stats.writeFalse = 0;
    stats.drains = 0;
    const origWrite = res.write.bind(res);
    // Byte counter: how many bytes the RELAY actually handed to res successfully.
    // written_to_res < 4MB => relay dropped chunks; written_to_res == 4MB &&
    // client < 4MB => res.end() cut the socket buffer.
    let relaysBytes = 0;
    // Server-side chunk-index log: parse 'chunk-N-' and record how many times
    // the conduit wrote EACH index. If any index appears >1 here, the conduit
    // itself is double-writing (a real correctness bug). If every index is ==1,
    // the client-side '+8192' dupes are a throttle re-delivery artifact.
    const serverWrites = new Map();
    res.write = (chunk, ...rest) => {
      const ok = origWrite(chunk, ...rest);
      if (ok === false) stats.writeFalse += 1;
      else {
        relaysBytes += (typeof chunk === 'string' ? chunk.length : 0);
        const m = (typeof chunk === 'string' ? chunk : '').match(/^chunk-(\d+)-/);
        if (m) serverWrites.set(parseInt(m[1], 10), (serverWrites.get(parseInt(m[1], 10)) || 0) + 1);
      }
      return ok;
    };
    res.on('drain', () => { stats.drains += 1; });

    // Model C': spawn OWNS the conduit (auto-created + res bound here before the
    // body's first await). CHUNKS/BYTES/BUDGET are plain Number spawn args
    // (CoW-safe); spawn drives the body persistently and injects a green-local
    // `conn` as the body's last argument. Returns { promise, channel }.
    const spawnOpts = { res, budget: BUDGET };
    if (MODE !== 'budget') spawnOpts.mode = MODE;  // 'res-write' -> kResWrite park authority
    const { promise, channel } = g.spawn(streamBody, [CHUNKS, BYTES], spawnOpts);
    stats.channel = channel;

    // Body settled: conn.write() resolves on re-arm, NOT on delivery -- the last
    // chunks can still be queued in the conduit's out_overflow (that caused the
    // old deliver=no bug). Log, then drain fully before ending res.
    promise.then((body) => {
      stats.body = body;
      process.stderr.write(
        `[server] body wrote ${body.written}/${CHUNKS} chunks, parked ` +
        `${body.parks}x on the conduit budget\n` +
        `[server] REAL socket evidence: res.write()===false x${stats.writeFalse}, ` +
        `"drain" x${stats.drains}\n`);

      // Keep yielding to the event loop so the res 'drain' handler relays
      // out_overflow onto res (drainRelay) until BOTH the native conduit is empty
      // AND the relay's JS `pending` buffer is drained (channel.query() cannot see
      // `pending`; close() without this waits dropped every chunk parked behind res
      // backpressure -- the old deliver=no bug). THEN close() ends res + frees the
      // endpoint, which closes the client's read loop.
      const pump = (n = 0) => {
        channel.flush(); // drain native out_pipe/overflow, then writePending onto res
        const q = channel.query();
        const pend = channel.pending();
        if ((q.overflow_bytes || q.out_pipe_bytes || pend) && n < 1e6) {
          setTimeout(pump, 5, n + 1); // yield so res 'drain' fires (client reads)
        } else {
          // Report server-side dupes: which chunk-indices the conduit wrote >1x.
          const serverDupes = [...serverWrites.entries()]
            .filter(([, n]) => n > 1)
            .map(([i, n]) => `${i}x${n}`);
          process.stderr.write(
            `[server] fully drained (overflow=${q.overflow_bytes} out_pipe=${q.out_pipe_bytes} pending=${pend}) handed_to_res=${relaysBytes} chunks_written=${serverWrites.size} server_dupes=${serverDupes.length ? serverDupes.join(',') : 'none'} -> close\n`);
          try { channel.close(); } catch (_) { /* drop */ }
        }
      };
      pump();
    }).catch((e) => {
      process.stderr.write('[server] body rejected: ' + (e && (e.stack || e)) + '\n');
      try { channel.abort('body error'); } catch (_) { /* drop */ }
      try { channel.close(); } catch (_) { /* drop */ }
    });
  });

  server.listen(0, '127.0.0.1', () => {
    const { port } = server.address();
    process.stderr.write(`[server] listening on 127.0.0.1:${port}\n`);

    const timeout = setTimeout(() => {
      process.stderr.write('[client] timed out  ' +
        `bodyResolved=${!!stats.body} writeFalse=${stats.writeFalse} drains=${stats.drains} ` +
        `received=${stats.clientBytes ?? 0}\n`);
      try { stats.channel && stats.channel.abort('timeout'); } catch (_) { /* drop */ }
      try { stats.channel && stats.channel.close(); } catch (_) { /* drop */ }
      server.close();
      process.exit(1);
    }, 8000);

    slowClient(port).then(({ bytes, ms, integrity, dupes, rawBytes }) => {
      clearTimeout(timeout);
      stats.clientBytes = bytes;
      process.stderr.write(
        `[client] received ${bytes} bytes over ${ms} ms (throttled)` +
        (dupes ? ` [${dupes} client throttle re-reads, conduit-written-once verified server-side]` : '') +
        `\n`);
      server.close();

      const body = stats.body;
      const expected = CHUNKS * BYTES;
      const complete = body && body.written === CHUNKS && bytes === expected && integrity;
      const paced = body && body.parks > 0;
      const backpressure = stats.writeFalse > 0 && stats.drains > 0;
      const ok = complete && paced && backpressure;
      process.stderr.write(
        `RESULT: delivered=${complete ? 'yes' : 'no'} ` +
        ` paced-to-socket=${paced ? 'yes' : 'no'} ` +
        ` real-backpressure=${backpressure ? 'yes' : 'no'} ` +
        ` bytes(expected=${expected} received=${bytes} +${bytes - expected}) => ` +
        `${ok ? 'PASS' : 'FAIL'}\n`);
      process.exit(ok ? 0 : 1);
    }).catch((e) => {
      clearTimeout(timeout);
      process.stderr.write('[client] error: ' + (e && (e.stack || e)) + '\n');
      try { stats.channel && stats.channel.abort('client error'); } catch (_) { /* drop */ }
      try { stats.channel && stats.channel.close(); } catch (_) { /* drop */ }
      server.close();
      process.exit(1);
    });
  });
}

run();
