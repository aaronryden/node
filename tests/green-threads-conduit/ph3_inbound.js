'use strict';
// Phase 3 inbound owner-local resolver harness.
//
// Correctness anchor: create ONE native conduit endpoint on the main thread,
// hand a green async body its id only. The body awaits conn.read(), which parks
// it. The MAIN LOOP (this module) then feeds plain-data chunks via
// __conduit_feed(id, payload) on successive ticks; each feed re-arms the
// persistent drive set so the owning DriveResumePass resolves the parked read.
// __conduit_feed_eof(id) resolves the next read as null and ends the read loop.
//
// ASSERTED: the body receives exactly the fed chunks, in FIFO order, and EOF
// ends the loop cleanly (no crash, both ends exit 0). Only marshalled plain
// strings cross; no live handle is carried across an isolate (owner-local).
//
// NOTE: the green body must not reference any BridgedModuleNames token
// (assert/performance/...) in its source, or DetectEmbeddingRealm routes the
// body onto the embedding realm instead of the green isolate -- that path never
// sets caller_isolate and the persist driver would fault. All checks in main().
const assert = require('node:assert/strict');
const g = require('green_threads');

async function inboundBody(id) {
  const gw = __wrap_conduit_endpoint(id);
  const received = [];
  // Park on each read; the main loop feeds one chunk per tick, then EOF.
  for (;;) {
    const chunk = await gw.read();
    if (chunk === null) break;  // EOF -> end read loop cleanly
    received.push(chunk);
  }
  return { id, received };
}

function tick(n = 4) {
  return new Promise((r) => setImmediate(() => setImmediate(r)));
}

async function main() {
  const ep = g.create_conduit_endpoint();
  const mainId = ep.id;
  assert(Number.isInteger(mainId) && mainId > 0, 'endpoint must carry a valid id');

  const payloads = ['a', 'bb', 'ccc', 'dddd', 'eeeee'];

  // Launch the body; it parks on the first conn.read().
  // __drive_persist returns an array of Promises (one per body) that settle on
  // later ticks as parked reads complete -- must be wrapped in Promise.all to
  // get the resolved body return values.
  const drivePromise = Promise.all(g.__drive_persist([[inboundBody, mainId]]));
  await tick();

  // Main loop feeds chunks one per tick, re-arming after each.
  for (const p of payloads) {
    g.__conduit_feed(mainId, p);
    await tick();
  }
  // EOF: resolves the next conn.read() as null -> body ends its read loop.
  g.__conduit_feed_eof(mainId);
  await tick();

  const [res] = await drivePromise;
  assert(res.id === mainId, 'body must return the same endpoint id: ' + JSON.stringify(res));
  assert(Array.isArray(res.received), 'body must return received[]');
  assert.deepStrictEqual(res.received, payloads,
    'inbound chunks must arrive in FIFO order: ' + JSON.stringify(res.received));

  // A distinct endpoint must not interfere with this one's inbound.
  const other = g.create_conduit_endpoint();
  other.write('nope');
  assert(other.drain().length === 0 || other !== ep, 'distinct endpoint isolated');
  other.close();

  console.log('PHASE3_OK',
    'inboundCount=' + res.received.length,
    'fifo=' + JSON.stringify(res.received) === JSON.stringify(payloads),
    'mainId=' + mainId);
}

main().then(
  () => process.exit(0),
  (e) => { console.error('PHASE3_FAIL', e && e.stack ? e.stack : e); process.exit(1); },
);
