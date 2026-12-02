'use strict';
// Phase 4 (task 2) FULL LIFECYCLE — the four close cases, each settling every
// pending Promise with exit 0, no 134/abort/hang, clean uv close.
//
// (a) graceful outbound end   : body drains inbound, reads EOF, resolves normally.
// (b) inbound EOF, open OUT   : __conduit_feed_eof ends the READ loop; the body
//                               still writes outbound AFTER EOF (outbound decoupled
//                               from inbound EOF), then resolves normally.
// (c) cancellation            : a body parked on conn.read() is cancelled via
//                               ep.close(); the parked read REJECTS (not hangs),
//                               the caller Promise rejects with a clear error, and
//                               the drive set tears down (no dangling set).
// (d) abort                   : same parked-read cancellation, but ep.close() is
//                               called twice to prove the close/idempotency guard
//                               prevents a double-close 134; teardown is clean.
//
// Fork-safe: recording `res`, no fork.
const g = require('green_threads');

function makeRes() {
  const chunks = [];
  let ended = false;
  return {
    writable: true,
    write(chunk) { if (!ended) chunks.push(String(chunk)); return true; },
    end() { ended = true; },
    get bytes() { return chunks.join(''); },
    get count() { return chunks.length; },
    get ended() { return ended; },
  };
}
function bind(res, id) {
  g.__conduit_bind(id, (eid) => {
    const parts = g.__conduit_drain(eid);
    for (const c of parts) res.write(c);
  });
}
const settle = (ms) => new Promise((r) => setTimeout(r, ms));

async function caseGracefulOutbound() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  const res = makeRes();
  bind(res, id);
  async function body(id) {
    const conn = __wrap_conduit_endpoint(id);
    const got = [];
    for (;;) { const m = await conn.read(); if (m === null) break; got.push(m); conn.write('echo:' + m); }
    return { got };
  }
  const rows = g.__drive_persist([[body, id]]);
  const inmsgs = ['alpha', 'beta', 'gamma'];
  for (const m of inmsgs) g.__conduit_feed(id, m);
  g.__conduit_feed_eof(id);
  const [r] = await Promise.all(rows);
  let parts;
  while ((parts = g.__conduit_drain(id)).length) for (const c of parts) res.write(c);
  res.end();
  const ok = r.got.length === 3 && JSON.stringify(r.got) === JSON.stringify(inmsgs) && res.bytes === 'echo:alphaecho:betaecho:gamma';
  g.close_conduit_endpoint(ep);
  return { ok, name: 'a:graceful-outbound', detail: 'inbound=' + r.got.length + ' outbound=' + res.count };
}

async function caseInboundEOPOpenOutbound() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  const res = makeRes();
  bind(res, id);
  async function body(id) {
    const conn = __wrap_conduit_endpoint(id);
    const got = [];
    for (;;) { const m = await conn.read(); if (m === null) break; got.push(m); }
    // OUTBOUND still open AFTER inbound EOF: these writes must drain through the
    // (never-closed) outbound pipe, proving EOF is inbound-only.
    conn.write('POST:' + got.length);
    conn.write('BYE');
    return { got };
  }
  const rows = g.__drive_persist([[body, id]]);
  const inmsgs = ['x', 'y'];
  for (const m of inmsgs) g.__conduit_feed(id, m);
  g.__conduit_feed_eof(id);
  const [r] = await Promise.all(rows);
  let parts;
  while ((parts = g.__conduit_drain(id)).length) for (const c of parts) res.write(c);
  res.end();
  // EOF ended the read loop (got==['x','y']) yet outbound carried post-EOF writes.
  const ok = JSON.stringify(r.got) === JSON.stringify(inmsgs) && res.bytes === 'POST:2BYE';
  g.close_conduit_endpoint(ep);
  return { ok, name: 'b:inbound-eof-open-outbound', detail: 'got=' + JSON.stringify(r.got) + ' outbound=' + JSON.stringify(res.bytes) };
}

async function caseCancellation() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  const res = makeRes();
  bind(res, id);
  async function body(id) {
    const conn = __wrap_conduit_endpoint(id);
    const v = await conn.read();   // parks; ep.close() must REJECT this
    return { got: v };             // unreachable on cancellation
  }
  const rows = g.__drive_persist([[body, id]]);
  await settle(30);                 // let the body park on the read
  // Cancellation: close while parked -> the in_pipe read rejects (not hangs).
  g.close_conduit_endpoint(ep);
  const settled = await Promise.allSettled(rows).then((r) => r[0]);
  const ok = settled.status === 'rejected' &&
    String(settled.reason).toLowerCase().includes('closed');
  // Idempotent close after settle (no dangling set / no re-entry).
  g.close_conduit_endpoint(ep);
  await settle(20);
  return { ok, name: 'c:cancellation-rejects-parked-read', detail: settled.status };
}

async function caseAbort() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  async function body(id) {
    const conn = __wrap_conduit_endpoint(id);
    return await conn.read();        // parked; abort = close while parked
  }
  const rows = g.__drive_persist([[body, id]]);
  await settle(30);                  // park
  // Abort: close while parked rejects the read. Then close a SECOND time to
  // prove the idempotency guard prevents a double uv_close (the EXIT=134 bug).
  g.close_conduit_endpoint(ep);
  const settled = await Promise.allSettled(rows).then((r) => r[0]);
  g.close_conduit_endpoint(ep);
  g.close_conduit_endpoint(ep);
  await settle(20);
  const ok = settled.status === 'rejected';
  return { ok, name: 'd:abort-double-close-clean', detail: settled.status };
}

async function main() {
  const results = [];
  for (const fn of [caseGracefulOutbound, caseInboundEOPOpenOutbound, caseCancellation, caseAbort]) {
    let r;
    try { r = await fn(); } catch (e) { r = { ok: false, name: fn.name, detail: 'THREW ' + (e && e.stack ? e.stack : e) }; }
    results.push(r);
    console.log((r.ok ? '  ok  - ' : '  FAIL- ') + r.name + (r.detail ? ' [' + r.detail + ']' : ''));
    await settle(10);  // let any pending uv_close / drive teardown drain
  }
  const allOk = results.every((r) => r.ok);
  console.log((allOk ? 'PH4_LIFECYCLE_OK ' : 'PH4_LIFECYCLE_FAIL ') + allOk + '/' + results.length);
  process.exit(allOk ? 0 : 1);
}

main().catch((e) => { console.error('PH4_LIFECYCLE_UNCAUGHT', e && e.stack ? e.stack : e); process.exit(1); });
