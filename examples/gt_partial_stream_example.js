// gt_partial_stream_example.js
// GT -> main event loop -> res : partial chunks preserved, byte-credit backpressure.
// Run server: node gt_partial_stream_example.js &
// Run client: node gt_partial_stream_client.js
const http = require('http');
const g = require('green_threads');
const PORT = 8080;

const server = http.createServer((req, res) => {
  const conn = g.conduit();
  conn.bind(res); // relay outbound chunks (body -> main -> res)

  // Push several PARTIAL chunks into the body's read loop, then close it.
  conn.feed('he');
  conn.feed('llo');
  conn.feed(', w');
  conn.feed('orld!');
  conn.feedEof();

  // Drive one green body. The body receives each fed chunk and writes it
  // BACK in two halves, so partial chunking is visible in the client output.
  g.conduitDrive([[function relayParts(id) {
    const c = wrap_conduit_endpoint(id); // green-global: only valid inside a body
    return c.consume(async (chunk) => {
      const s = chunk;
      for (let i = 0; i < s.length; i += 2) {
        c.write(s.slice(i, i + 2)); // partial-1, partial-2, ... each its own res chunk
      }
      return null; // only the explicit writes are the stream
    });
  }, conn.id]]);
});

server.listen(PORT, () => {
  console.log(`GT partial-stream server -> http://localhost:${PORT}`);
});
