// gt_partial_stream_example.js
// GT -> main event loop -> res : partial chunks preserved, byte-credit backpressure.
// Run server (from the repo root):
//   GT_SHARED_HEAP=1 ./out/Release/node examples/gt_partial_stream_example.js &
// Run client:
//   GT_SHARED_HEAP=1 ./out/Release/node examples/gt_partial_stream_client.js
const http = require('http');
const g = require('green_threads');
const PORT = 8080;

const server = http.createServer((req, res) => {
  const conn = g.conduit();
  conn.bind(res); // relay outbound chunks (body -> main -> res)

  // Drive one green body. The body receives each fed chunk and writes it
  // BACK in two halves, so partial chunking is visible in the client output.
  const rows = g.conduitDrive([[async function relayParts(id) {
    const c = __wrap_conduit_endpoint(id); // green-global: only valid inside a body
    for (;;) {
      const chunk = await c.read(); // parks; fed chunks resolve it, EOF -> null
      if (chunk === null || chunk === undefined) break;
      const s = chunk;
      for (let i = 0; i < s.length; i += 2) {
        await c.write(s.slice(i, i + 2)); // partial-1, partial-2, ... each its own res chunk
      }
    }
    return null;
  }, conn.id]]);

  // Push several PARTIAL chunks into the body's read loop, then close it.
  conn.feed('he');
  conn.feed('llo');
  conn.feed(', w');
  conn.feed('orld!');
  conn.feedEof();

  // Body settled -> flush any chunks parked behind res backpressure onto
  // res, then end the response (close is idempotent).
  rows[0].then(
    () => conn.close(),
    (err) => { console.error('body failed:', err); conn.close(); }
  );
});

server.listen(PORT, () => {
  console.log(`GT partial-stream server -> http://localhost:${PORT}/`);
});