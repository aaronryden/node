'use strict';
// h_inbound_read_example.js
//
// Inbound read pattern via spawn (Model C'): a green body drives its OWN read
// loop with `await conn.read()` (null === EOF), while the MAIN LOOP feeds it
// through the `channel` returned by spawn.
//
//   · spawn OWNS the conduit (auto-created + driven persistently) — the body
//     never sees an id and never calls createConn; it only ever uses `conn`.
//   · `channel.feed(msg)`  ->  resolves the body's next parked conn.read() with msg
//   · `channel.feedEof()`  ->  resolves the body's next conn.read() as null (EOF)
//   · each feed re-arms the persistent drive set so the owning DriveResumePass
//     resumes the body's parked read on the next event-loop tick.
//
//   GT_SHARED_HEAP=1 node tests/green-threads-conduit/h_inbound_read_example.js
const g = require('green_threads');

const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// BODY: reads chunks in a tight loop until EOF (null). `conn` is injected by
// spawn; the body never touches an id, createConn, or the res.
async function conduitBody(conn) {
  const got = [];
  for (;;) {
    const c = await conn.read();   // parks here; resumed by channel.feed()
    if (c === null) break;         // EOF -> end the read loop cleanly
    got.push(c);
  }
  return { lines: got.length, last: got[got.length - 1] || null };
}

async function main() {
  // spawn returns { promise, channel }. No { res } needed here (pure inbound).
  const { promise, channel } = g.spawn(conduitBody, [], {});
  await tick(); // let the body park on its first conn.read()

  for (const m of ['a', 'bb', 'ccc']) {
    channel.feed(m); // main-loop -> parked body read (re-arms the set)
    await tick();
  }
  channel.feedEof(); // resolves the next read as null -> body ends its loop
  await tick();

  const res = await promise;
  const ok = res.lines === 3 && res.last === 'ccc';
  console.log(ok ? 'H_INBOUND_OK' : 'H_INBOUND_FAIL',
    'lines=' + res.lines + ' last=' + res.last);
  channel.close(); // free the endpoint (main-loop only)
  process.exit(ok ? 0 : 1);
}

main().then(() => {}, (e) => {
  console.error('H_INBOUND_CRASH', e && (e.stack || e));
  process.exit(1);
});
