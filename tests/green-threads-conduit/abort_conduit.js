'use strict';
// Abort / cancel for the green-threads conduit. Proves the OPPOSITE terminal
// of graceful EOF (which resolves conn.read() as null so the read loop breaks):
// aborting REJECTS the body's parked conn.read()/conn.write() with a REAL
// Error, so the body's await throws, its body Promise rejects, and the caller's
// Promise.all/spawn settles with a faithful Error (name + message, instanceof
// Error) -- not {} and not a hang.
//
// Three cases, fork-safe (record results, no fork):
//   (1) ABORT-PARDED-READ  : body parks on conn.read(); abort before EOF -> the
//       caller rejects with instanceof Error, message === 'boom'.
//   (2) ABORT-PARDED-WRITE : body parks on conn.write() (over outbound budget);
//       abort -> the write-await ALSO rejects with an Error.
//   (3) COEXISTENCE        : graceful EOF on a different parked-read body still
//       resolves null (returns normally) while the aborted body rejects -- the
//       two terminals are independent and both settle (Promise.all does not hang).
//
// Green bodies may only receive PLAIN DATA as spawn args (no functions, no
// objects cross the boundary), so any helper an body needs is defined INSIDE the
// body source, never passed in.
const g = require('green_threads');
const assert = require('assert');

const settle = (ms) => new Promise((r) => setTimeout(r, ms));
const tick = () => new Promise((r) => setImmediate(r));

function makeRes() {
  const chunks = [];
  let ended = false;
  return {
    writable: true,
    write(chunk) { if (!ended) chunks.push(String(chunk)); return true; },
    end() { ended = true; },
    get bytes() { return chunks.join(''); },
    get count() { return chunks.length; },
  };
}

// (1) body parks on conn.read() for the whole run (no feed); it never returns.
async function readBody(id) {
  const conn = __wrap_conduit_endpoint(id);
  const got = [];
  for (;;) {
    const m = await conn.read();      // parks on the FIRST read; never fed
    if (m === null) break;            // EOF: unreachable once we abort
    got.push(m);
  }
  return { got };
}

// (2) body writes over-budget chunks; the write that overflows the budget parks.
// NOTE: a parked write() resolves to undefined (DriveResumePass resolves, never
// rejects, on the normal res-'drain' path), so we must NOT read the write()
// return as success/failure -- we detect parking via the endpoint's overflow
// bytes instead. Aborting a parked write REJECTS it with an Error.
async function writeBody(id) {
  const conn = __wrap_conduit_endpoint(id);
  let last = 0;
  for (let i = 0; i < 6; i++) {
    const p = 'x'.repeat(40);   // 40B each
    await conn.write(p);        // 1st fits (budget 64); overflow writes park
    last = i;
  }
  return { written: last + 1 };
}

async function caseAbortParkedRead() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  const rows = g.__drive_persist([[readBody, id]]);
  await settle(40);                    // let the body park on conn.read()
  // Abort BEFORE EOF: the parked read must REJECT, not resolve null.
  g.__conduit_abort(id, 'boom');
  const settled = await Promise.allSettled(rows).then((r) => r[0]);
  g.close_conduit_endpoint(ep);
  await settle(20);

  let err = null, kind = 'unsettled';
  if (settled && settled.status === 'rejected') {
    kind = 'rejected';
    err = settled.reason;
  }
  const isRealError = err instanceof Error;
  const msgOk = !!err && err.message === 'boom';
  const nameOk = !!err && err.name === 'Error';
  const ok = kind === 'rejected' && isRealError && msgOk && nameOk;
  return { ok, name: '1:abort-parked-read',
    detail: `status=${kind} instanceofError=${isRealError} message='${err && err.message}' name='${err && err.name}'` };
}

async function caseAbortParkedWrite() {
  const ep = g.create_conduit_endpoint();
  const id = ep.id;
  g.__conduit_set_budget(id, 64);      // force the 2nd 40B write to overflow -> park
  // NOTE: binding a res relay is unnecessary -- a green body parks on the
  // over-budget write regardless of the outbound relay (parking lives in
  // GreenStartOutboundWrite, not on res). Skip it so nothing frees capacity and
  // the body truly stays parked until we abort it.
  const rows = g.__drive_persist([[writeBody, id]]);

  // Detect "parked" as: the body has NOT settled on its own (it is blocked
  // awaiting the over-budget write's green Promise, and nothing re-arms the set).
  let settledCount = 0;
  for (const r of rows) r.then(() => settledCount++, () => settledCount++);
  const bodySettled = () => settledCount >= rows.length;
  await settle(60);
  const parked = !bodySettled();

  g.__conduit_abort(id, 'write-cancelled');
  const settled = await Promise.allSettled([...rows]).then((r) => r[0]);
  g.close_conduit_endpoint(ep);
  await settle(20);

  let err = null, kind = 'unsettled';
  if (settled && settled.status === 'rejected') { kind = 'rejected'; err = settled.reason; }
  const isRealError = err instanceof Error;
  const msgOk = !!err && err.message === 'write-cancelled';
  const ok = parked && kind === 'rejected' && isRealError && msgOk;
  return { ok, name: '2:abort-parked-write',
    detail: `parked=${parked} status=${kind} instanceofError=${isRealError} message='${err && err.message}'` };
}

async function caseCoexistEOF() {
  // aborted body rejects; a DIFFERENT body on a different endpoint gets graceful
  // EOF and resolves null -- proving both terminals coexist and neither hangs.
  const epAbort = g.create_conduit_endpoint();
  const idAbort = epAbort.id;
  const epEof = g.create_conduit_endpoint();
  const idEof = epEof.id;

  const rowsA = g.__drive_persist([[readBody, idAbort]]);
  const rowsE = g.__drive_persist([[readBody, idEof]]);
  await settle(40);

  g.__conduit_abort(idAbort, 'boom');              // abort one body
  g.__conduit_feed(idEof, 'hello');                // feed the other body
  g.__conduit_feed_eof(idEof);                     // then graceful EOF -> null

  const [a, e] = await Promise.allSettled([...rowsA, ...rowsE]).then((r) => r);
  g.close_conduit_endpoint(epAbort);
  g.close_conduit_endpoint(epEof);
  await settle(20);

  const aRejects = a.status === 'rejected' && a.reason instanceof Error && a.reason.message === 'boom';
  // EOF body resolves { got: ['hello'] } (reads the chunk, then null breaks).
  const eofResolves = e.status === 'fulfilled' && !!e.value && Array.isArray(e.value.got) &&
    e.value.got.length === 1 && e.value.got[0] === 'hello';
  const ok = aRejects && eofResolves;
  return { ok, name: '3:coexist-abort-rejects/eof-resolves',
    detail: `abort=${a.status}(err=${(a.reason && a.reason.message) || ''}) eof=${e.status} eofval=${JSON.stringify(e.value)}` };
}

async function main() {
  const cases = [caseAbortParkedRead, caseAbortParkedWrite, caseCoexistEOF];
  const results = [];
  for (const fn of cases) {
    let r;
    try { r = await fn(); }
    catch (e) { r = { ok: false, name: fn.name, detail: 'THREW ' + (e && e.stack ? e.stack : e) }; }
    results.push(r);
    console.log((r.ok ? '  ok  - ' : '  FAIL- ') + r.name + (r.detail ? ' [' + r.detail + ']' : ''));
    await settle(10);
  }
  const allOk = results.every((r) => r.ok);
  console.log((allOk ? 'ABORT_CONDUIT_OK ' : 'ABORT_CONDUIT_FAIL ') + allOk + '/' + results.length);
  process.exit(allOk ? 0 : 1);
}
main().catch((e) => { console.error('ABORT_CONDUIT_UNCAUGHT', e && e.stack ? e.stack : e); process.exit(1); });
