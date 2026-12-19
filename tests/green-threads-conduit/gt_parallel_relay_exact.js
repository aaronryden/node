'use strict';

// gt_parallel_relay_exact.js — PARALLEL relay UNDER-LANDING byte-exact gate.
//
// Regression gate for conduit relay data loss under N CONCURRENT throttled
// clients on one server. The product contract: every stream of a nominal N x B
// byte body must land on its client's wire as EXACTLY N x B bytes — no drops —
// when multiple streams share the process (drive set, outbound drain generation,
// and event loop).
//
// The defect this guards: conduit()'s stream.pending() was a NAMED FUNCTION
// EXPRESSION (`function pending() { return pending.length; }`) — the name binds
// to the function object inside its own body, shadowing the relay-buffer
// `pending` array, so pending() reported the function ARITY (0) instead of the
// buffer length. A drain-until-empty pump therefore watched only the NATIVE
// queues and closed while chunks retained behind res backpressure (__bp) still
// sat in the JS pending buffer; close() then dropped them (writePending
// early-returns on __bp) and res.end() ended the wire short. Parallel streams
// made this deterministic: the GLOBAL outbound drain generation lets one
// stream's res 'drain' re-arm resolve ANOTHER stream's parked writes, blurring
// that body to completion while its own res is throttled — the exact window
// where the retained tail is lost. Single-stream runs never hit the window
// (the body only completes after its own drains), which is why this gate runs
// PARALLEL clients and why the defect survived every single-stream gate.
//
// Oracle: curl (raw wire bytes, never re-reads — confound-free, same rationale
// as gt_relay_exact.js). PARALLEL concurrent --limit-rate clients against ONE
// server; every client file must be EXACTLY CHUNKS*BYTES and every body must
// have written exactly CHUNKS chunks. Watchdog + honest FAIL markers.
//
//   GT_SHARED_HEAP=1 node tests/green-threads-conduit/gt_parallel_relay_exact.js
//   -> stdout GT_PARALLEL_RELAY_EXACT_OK  (rc=0)  |  GT_PARALLEL_RELAY_EXACT_FAIL (rc=1)

const http = require('http');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');
const g = require('green_threads');

const CHUNKS = Number(process.env.GT_PAR_RELAY_CHUNKS || 600);
const BYTES = Number(process.env.GT_PAR_RELAY_BYTES || 4096);
const NOMINAL = CHUNKS * BYTES;
const PARALLEL = Number(process.env.GT_PAR_RELAY_PARALLEL || 6);
const RATE = process.env.GT_PAR_RELAY_RATE || '1M';
const BUDGET = BYTES * 2; // small outbound budget -> reliable retention behind backpressure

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

// In-process conduit HTTP server: one spawn per request (its own green body +
// endpoint). On body settle, pump-drain the relay (native out_pipe/overflow AND
// the JS pending buffer) onto res before end() — the drain-until-empty contract.
// pending() must report the TRUE relay-buffer length or the pump closes early
// and the retained tail is dropped (the defect under test).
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
      try { res.end(); } catch (_) { /* socket already gone */ }
    });
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port, state }));
  });
}

// PARALLEL concurrent rate-limited curls; each file size must equal NOMINAL
// exactly. Async (execFile) so the server's event loop keeps serving all streams.
function curlFetch(port, label, limitRate) {
  const outFile = path.join(os.tmpdir(), `gt_par_relay_${label}_${process.pid}.bin`);
  const args = ['-s', '--max-time', '15', '-o', outFile];
  if (limitRate) args.push('--limit-rate', limitRate);
  args.push(`http://127.0.0.1:${port}/`);
  return new Promise((resolve) => {
    execFile('curl', args, { timeout: 16000 }, (err) => {
      let bytes = -1;
      try { bytes = fs.statSync(outFile).size; fs.unlinkSync(outFile); }
      catch (_) { /* no file produced */ }
      resolve({ label, bytes, curlError: err ? String((err && err.message) || err) : null });
    });
  });
}

async function main() {
  // Watchdog backstop: a wedged relay fails honestly instead of hanging the suite.
  const watchdog = setTimeout(() => {
    process.stderr.write('GT_PARALLEL_RELAY_EXACT_FAIL watchdog: exceeded ' +
      (process.env.GT_PAR_RELAY_WATCHDOG || 40) + 's\n');
    process.exit(1);
  }, Number(process.env.GT_PAR_RELAY_WATCHDOG || 40) * 1000);
  watchdog.unref?.();

  const { server, port, state } = await startServer();
  const results = await Promise.all(
    Array.from({ length: PARALLEL }, (_, i) => curlFetch(port, `s${i}`, RATE))
  );

  let ok = true;
  const lines = [];
  for (const r of results) {
    const exact = r.bytes === NOMINAL && !r.curlError;
    if (!exact) ok = false;
    lines.push(
      `  ${r.label} rate=${RATE} bytes=${r.bytes} expected=${NOMINAL} ` +
      `delta=${r.bytes - NOMINAL} ${exact ? 'EXACT' : 'MISMATCH'}` +
      (r.curlError ? ` curlError=${r.curlError}` : '')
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
    process.stdout.write('GT_PARALLEL_RELAY_EXACT_OK\n');
    process.exit(0);
  } else {
    process.stderr.write(
      'GT_PARALLEL_RELAY_EXACT_FAIL: parallel relay not byte-exact (under-landing)\n');
    process.stdout.write('GT_PARALLEL_RELAY_EXACT_FAIL\n');
    process.exit(1);
  }
}

main().catch((e) => {
  process.stderr.write('GT_PARALLEL_RELAY_EXACT_FAIL crash: ' + ((e && e.stack) || e) + '\n');
  process.exit(1);
});
