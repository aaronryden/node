'use strict';

// gt_conduit_http_server_example.js
//
// Green-thread conduit streaming over a REAL HTTP server, with REAL socket
// backpressure. This is the server-only half: it streams N fixed-size chunks
// through a conduit bound to the response `res`. Connect your own client
// (curl --limit-rate, a slow reader, etc.) to drive genuine backpressure and
// watch the green body park/unpark on `conn.write()`.
//
//     Model C' (spawn is the canonical conduit entrypoint;
//     plans/spawn-conduit-res-backpressure-plan.md): spawn OWNS the conduit.
//     It auto-creates the conduit, binds `res` BEFORE the body's first await,
//     drives the body persistently, and injects a GREEN-LOCAL `conn` as the
//     body's LAST argument. The body never sees an endpoint id or calls
//     createConn / __wrap_conduit_endpoint -- the conduit is fully abstracted:
//
//         const { promise, channel } =
//             g.spawn(streamBody, [CHUNKS, BYTES], { res });
//
//         async function streamBody(total, bytes, conn) {
//           const r = conn.write(pad(chunk));  // parks (green Promise) past the budget
//           await r;
//         }
//
//     Backpressure chain against a live socket:
//       client stops reading -> socket write buffer fills
//       -> res.write() returns false on the server
//       -> conduit relay sets __bp and stops draining the native out_pipe
//       -> the green body parks on conn.write() (budget exceeded)
//       -> client resumes -> socket drains -> 'drain' -> relay re-arms -> body
//         write resolves and it writes again.
//
//     The outbound re-arm also fires on a full drain WITHOUT a 'drain' event
//     (the drainRelay fix), so loopback / fast clients never deadlock.
//
//     Client-abort handling: if the client drops the connection mid-stream, the
//     relay's parked conn.write() is rejected and the body unwinds with an Error
//     ("client aborted") instead of leaking. The request handler registers a
//     res 'close' net (guarded by a settled flag so a completed body is never
//     aborted); the library also maps res 'aborted' -> stream.abort.
//
// Requires GT_SHARED_HEAP=1 (the persistent-drive conduit path):
//     GT_SHARED_HEAP=1 node examples/gt_conduit_http_server_example.js
//
//     # stream fast (little/no backpressure):
//     curl -0 http://127.0.0.1:8787/ | wc -c
//
//     # throttle the client so the socket overfills and the body parks:
//     curl --limit-rate 200K -0 http://127.0.0.1:8787/ | wc -c

const http = require('http');
const g = require('green_threads');

const PORT = process.env.PORT ? parseInt(process.env.PORT, 10) : 8787;
const CHUNKS = process.env.CHUNKS ? parseInt(process.env.CHUNKS, 10) : 1000;  // 1000 chunks
const BYTES = process.env.BYTES ? parseInt(process.env.BYTES, 10) : 4096;      // 4 KB each (~4 MB total)
const BUDGET = process.env.BUDGET ? parseInt(process.env.BUDGET, 10) : BYTES * 2; // outbound budget

// Green body: `total`, `bytes` arrive as spawn args (module-level consts are NOT
// visible green -- per the spawn-arg boundary, only spawn args + green-context
// globals cross). `conn` is injected by spawn as the LAST arg; the body just
// uses it, never touching an id or createConn.
async function streamBody(total, bytes, conn) {
  // `pad` is a LOCAL closure (defined inside the body) so it is visible green.
  const pad = (s) => s.padEnd(bytes, 'x');
  let written = 0;
  let parks = 0;
  for (let i = 0; i < total; i++) {
    const chunk = pad('chunk-' + i + '-', bytes);
    const r = conn.write(chunk); // green Promise once past the budget
    if (r && r.then) parks++;    // parks over the budget
    await r;
    written++;
  }
  return { written, parks };
}

const server = http.createServer((req, res) => {
  // spawn OWNS the conduit: auto-creates it, binds `res` BEFORE the body's first
  // await (arming res 'drain' -> __drive_rearm), drives persistently, and hands
  // the body a green-local `conn`. Budget is deliberately small so a 4 MB stream
  // reliably overflows a socket buffer against a slower client -> real backpressure.
  const { promise, channel } = g.spawn(streamBody, [CHUNKS, BYTES], { res, budget: BUDGET });

  let settled = false;
  // Abort net: if the client drops the connection while the body is still
  // running, reject its parked conn.write() so the green body unwinds and the
  // persistent drive set is reclaimed instead of leaking. 'close' fires on both
  // graceful completion and abrupt drop, so guard on !settled (a completed body
  // must never be aborted). The library relay already maps res 'aborted' ->
  // stream.abort, but 'aborted' is unreliable in modern Node, so 'close' is the
  // reliable signal here.
  const abortBody = () => {
    if (settled) return;
    try { channel.abort('client aborted'); } catch (_) { /* nothing parked */ }
  };
  res.on('close', abortBody);

  promise.then(
    (stats) => {
      settled = true;
      process.stderr.write(
        `[server] body done (${stats.written} chunks, ${stats.parks} parks, ` +
          `${stats.parks > 0 ? 'real backpressure' : 'fast client'})\n`);
      // Flush the JS relay buffer first (a full drain without a 'drain' event),
      // then end res so the socket closes cleanly after the conduit is empty.
      channel.flush();
      setTimeout(() => { try { channel.close(); } catch (_) { /* drop */ } }, 0);
      try { res.end(); } catch (_) { /* socket already gone */ }
    },
    (err) => {
      settled = true;
      process.stderr.write(`[server] body failed: ${err}\n`);
      try { channel.close(); } catch (_) { /* drop */ }
      try { res.end(); } catch (_) { /* socket already gone */ }
    }
  );
});

server.listen(PORT, '127.0.0.1', () => {
  process.stderr.write(
    `gt_conduit_http_server_example: listening on http://127.0.0.1:${PORT}/ ` +
    `(${CHUNKS} chunks x ${BYTES} B) — curl --limit-rate 200K http://127.0.0.1:${PORT}/\n`);
});
