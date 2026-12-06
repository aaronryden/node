'use strict';

// gt_relay_exact.js — BYTE-EXACT conduit relay gate (campaign item 7).
//
// Regression gate for conduit relay OVER-LANDING under a throttled client. The
// product contract: a nominal N x B byte stream must land on the wire as EXACTLY
// N x B bytes — no duplicated chunks (over-landing), no drops (under-landing) —
// under ANY client throttling.
//
// The defect this guards: the outbound relay's writePending() retained a chunk
// whose res.write() had returned false. In Node, write()===false is a
// BACKPRESSURE SIGNAL, not a reject — the chunk is already buffered by res and
// will be delivered. Retaining it made the next res 'drain' re-write (duplicate)
// those bytes on the wire, so a slow client saw more than N x B. The fix advances
// past the false-returning chunk; this gate proves the wire stays byte-exact.
//
// Why curl (not a pause/resume Node client): pausing a flowing Node readable
// re-emits already-buffered chunks, inflating the RAW byte count with a CLIENT
// artifact that would mask (or fake) the very duplication under test. curl reads
// at a fixed rate and never re-reads, so its byte count is the server's TRUE wire
// output — a confound-free oracle. (The existing gt_conduit_real_http_example.js
// counts UNIQUE chunk indices, which is blind to duplication; this gate counts
// RAW bytes.)
//
// Cases: fast client, --limit-rate 1M, --limit-rate 2M. Every case must deliver
// EXACTLY CHUNKS*BYTES bytes, and the server body must have written exactly
// CHUNKS chunks. Watchdog + honest FAIL markers.
//
//   GT_SHARED_HEAP=1 node tests/green-threads-conduit/gt_relay_exact.js
//   -> stdout GT_RELAY_EXACT_OK  (rc=0)  |  GT_RELAY_EXACT_FAIL (rc=1)

const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');
const g = require('green_threads');

const CHUNKS = Number(process.env.GT_RELAY_CHUNKS || 1000);
const BYTES = Number(process.env.GT_RELAY_BYTES || 4096);
const NOMINAL = CHUNKS * BYTES;
const BUDGET = BYTES * 2; // small outbound budget -> reliable socket overflow vs a slow client

// Green body: stream CHUNKS fixed-size chunks through the conduit (Model C':
// conn is injected by spawn as the LAST arg; the body just awaits each write).
async function streamBody(total, bytes, conn) {
  const pad = (s) => s.padEnd(bytes, 'x');
  let written = 0;
  for (let i = 0; i < total; i++) {
    await conn.write(pad('chunk-' + i + '-'));
    written++;
  }
  return { written };
}

// In-process conduit HTTP server. spawn OWNS the conduit (auto-creates + binds
// res before the body's first await). On body settle, pump-drain the relay
// (native out_pipe/overflow AND the JS pending buffer) onto res before end(), so
// nothing is dropped behind res backpressure (the drain-until-empty contract).
function startServer() {
  const state = { requests: 0, written: [], errors: [] };
  const server = http.createServer((req, res) => {
    state.requests++;
    const { promise, channel } = g.spawn(streamBody, [CHUNKS, BYTES], { res, budget: BUDGET });
    promise.then((body) => {
      state.written.push(body.written);
      const pump = (n = 0) => {
        channel.flush(); // drain native out_pipe/overflow, then writePending onto res
        const q = channel.query();
        const pend = channel.pending();
        if ((q.overflow_bytes || q.out_pipe_bytes || pend) && n < 1e6) {
          setTimeout(pump, 2, n + 1); // yield so res 'drain' fires (the client reads)
        } else {
          try { channel.close(); } catch (_) { /* drop */ }
          try { res.end(); } catch (_) { /* socket already gone */ }
        }
      };
      pump();
    }).catch((e) => {
      state.errors.push(String((e && e.message) || e));
      try { channel.close(); } catch (_) { /* drop */ }
      try { res.end(); } catch (_) { /* drop */ }
    });
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port, state }));
  });
}

// Fetch via curl and measure the RAW file size. Async (execFile) so the
// in-process server's event loop keeps serving while curl streams. --max-time
// bounds a stuck transfer; the byte count is the wire truth (curl never re-reads).
function curlFetch(port, label, limitRate) {
  const outFile = path.join(os.tmpdir(), `gt_relay_${label}_${process.pid}.bin`);
  const args = ['-s', '--max-time', '15', '-o', outFile];
  if (limitRate) args.push('--limit-rate', limitRate);
  args.push(`http://127.0.0.1:${port}/`);
  return new Promise((resolve) => {
    execFile('curl', args, { timeout: 16000 }, (err) => {
      let bytes = -1;
      try { bytes = fs.statSync(outFile).size; fs.unlinkSync(outFile); }
      catch (_) { /* no file produced */ }
      resolve({
        label,
        limitRate: limitRate || 'fast',
        bytes,
        curlError: err ? String((err && err.message) || err) : null,
      });
    });
  });
}

async function main() {
  // Watchdog backstop: a wedged relay fails honestly instead of hanging the suite.
  const watchdog = setTimeout(() => {
    process.stderr.write('GT_RELAY_EXACT_FAIL watchdog: exceeded 45s\n');
    process.exit(1);
  }, 45000);
  watchdog.unref?.();

  const { server, port, state } = await startServer();

  const results = [];
  results.push(await curlFetch(port, 'fast', null));
  results.push(await curlFetch(port, 'r1M', '1M'));
  results.push(await curlFetch(port, 'r2M', '2M'));

  let ok = true;
  const lines = [];
  for (const r of results) {
    const exact = r.bytes === NOMINAL && !r.curlError;
    if (!exact) ok = false;
    lines.push(
      `  ${r.label.padEnd(4)} limit=${String(r.limitRate).padEnd(4)} ` +
      `bytes=${r.bytes} expected=${NOMINAL} delta=${r.bytes - NOMINAL} ` +
      `${exact ? 'EXACT' : 'MISMATCH'}` + (r.curlError ? ` curlError=${r.curlError}` : '')
    );
  }

  // Server-side contract: every request's body wrote exactly CHUNKS chunks, no errors.
  const bodyOk =
    state.errors.length === 0 &&
    state.written.length === results.length &&
    state.written.every((w) => w === CHUNKS);
  if (!bodyOk) ok = false;

  try { server.close(); } catch (_) { /* drop */ }

  process.stderr.write(lines.join('\n') + '\n');
  process.stderr.write(
    `  server: requests=${state.requests} body_written=${JSON.stringify(state.written)} ` +
    `errors=${state.errors.length ? state.errors.join(';') : 'none'}\n`);

  if (ok) {
    process.stdout.write('GT_RELAY_EXACT_OK\n');
    process.exit(0);
  } else {
    process.stderr.write('GT_RELAY_EXACT_FAIL: relay not byte-exact (over/under-landing)\n');
    process.stdout.write('GT_RELAY_EXACT_FAIL\n');
    process.exit(1);
  }
}

main().catch((e) => {
  process.stderr.write('GT_RELAY_EXACT_FAIL crash: ' + ((e && e.stack) || e) + '\n');
  process.exit(1);
});
