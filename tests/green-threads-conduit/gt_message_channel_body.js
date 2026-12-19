'use strict';
// Phase B gate: the MAIN->BODY half of the green<->main message channel.
//
// The main event loop posts a message TO a green spawn body (port.postMessage
// -> __conduit_post_to_body -> pending_in_msgs -> GreenPersistArmAll) and the
// body receives it via `await conn.recv()` through the cooperative
// park/resume pattern (the same DriveResumePass hand-off as conn.read()).
// Bodies stay GREEN + cooperative-persisted; only neutral serialized bytes
// cross the boundary; ArrayBuffer transfer is an ownership move.
//
//   T1 main->body object round-trip: main posts a nested object; body recv()s
//      TWO messages -- the first PARKS the body (resume path), the second
//      hits the already-queued FAST path -- and posts both back to main.
//   T2 main->body ArrayBuffer transfer: main posts { buf } with [buf]; the
//      SOURCE is detached on the main side (byteLength 0 after post) and the
//      BODY receives the intact 8 bytes (ownership moved, not copied).
//   T3 Phase A no regression: body conn.postMessage -> main port.on('message')
//      still delivers the full structured clone.
//
// Launched with GT_SHARED_HEAP=1 ./out/Release/node gt_message_channel_body.js.
const g = require('green_threads');

let failures = 0;
function check(name, ok) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name); failures += 1; }
}
const tick = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// Pump the main loop until cond() holds (or a generous guard expires).
async function waitFor(cond, guard = 500) {
  let n = 0;
  while (!cond() && n++ < guard) await tick();
  return cond();
}

async function t1MainToBodyObjectRoundTrip() {
  console.log('-- T1 main->body object round-trip (park + fast path) --');
  const msgA = {
    kind: 'to-body',
    tags: ['alpha', 'beta'],
    n: 42,
    nested: { s: 'hello body' },
  };
  const msgB = { kind: 'second', arr: [1, 2, 3] };
  const { promise, port } = g.spawn(
    async function recvBody(conn) {
      const a = await conn.recv();  // PARKS: nothing queued yet at body start.
      const b = await conn.recv();  // FAST PATH: msgB already queued by main.
      conn.postMessage({ gotA: a, gotB: b });
      return 'recv-done';
    },
    [],
    {}
  );
  const got = [];
  port.on('message', (m) => got.push(m));
  // Both posts land while the body is parked on recv#1 (or between resumes);
  // the arm wake resolves recv#1, the continuation's recv#2 fast-paths msgB.
  port.postMessage(msgA);
  port.postMessage(msgB);
  const result = await promise;
  const delivered = await waitFor(() => got.length === 1);
  check('T1 body settled with its return value', result === 'recv-done');
  check('T1 both recvs delivered back to main-loop port', delivered);
  const m = got[0] || {};
  const a = m.gotA || {};
  const b = m.gotB || {};
  check(
    'T1 parked recv round-trip (nested array/string/number)',
    a.kind === 'to-body' &&
      Array.isArray(a.tags) &&
      a.tags.length === 2 &&
      a.tags[0] === 'alpha' &&
      a.tags[1] === 'beta' &&
      a.n === 42 &&
      a.nested &&
      a.nested.s === 'hello body'
  );
  check(
    'T1 fast-path recv round-trip (array)',
    b.kind === 'second' && Array.isArray(b.arr) && b.arr.length === 3 &&
      b.arr[0] === 1 && b.arr[1] === 2 && b.arr[2] === 3
  );
}

async function t2MainToBodyTransfer() {
  console.log('-- T2 main->body ArrayBuffer transfer (source detached, bytes intact) --');
  const { promise, port } = g.spawn(
    async function abRecvBody(conn) {
      const m = await conn.recv();
      const view = new Uint8Array(m.buf);
      const intact =
        m.buf instanceof ArrayBuffer &&
        m.buf.byteLength === 8 &&
        view[0] === 0xde && view[1] === 0xad &&
        view[6] === 0xef && view[7] === 0xbe;
      return { intact, len: m.buf.byteLength, marker: m.marker };
    },
    [],
    {}
  );
  const ab = new ArrayBuffer(8);
  const view = new Uint8Array(ab);
  view[0] = 0xde;
  view[1] = 0xad;
  view[6] = 0xef;
  view[7] = 0xbe;
  port.postMessage({ marker: 'xfer', buf: ab }, [ab]);
  // Transfer evidence observed on the MAIN side right after post: the source
  // buffer is detached (byteLength 0) -- ownership moved toward the body.
  const srcDetached = ab.byteLength === 0;
  const r = await promise;
  check(
    'T2 SOURCE buffer detached on main side (byteLength 8 -> 0: ownership moved)',
    srcDetached
  );
  check(
    'T2 body received intact ArrayBuffer + marker via recv()',
    !!r && r.intact === true && r.len === 8 && r.marker === 'xfer'
  );
}

async function t3PhaseANoRegression() {
  console.log('-- T3 Phase A no regression (body post -> main port) --');
  const payload = { kind: 'greeting', tags: ['alpha', 'beta'], n: 7 };
  const { promise, port } = g.spawn(
    async function postBody(payload, conn) {
      conn.postMessage(payload);
      return 'posted';
    },
    [payload],
    {}
  );
  const got = [];
  port.on('message', (m) => got.push(m));
  const result = await promise;
  const delivered = await waitFor(() => got.length === 1);
  check('T3 body->main message still delivered', delivered);
  check('T3 body settled', result === 'posted');
  const m = got[0] || {};
  check(
    'T3 full structured clone intact (Phase A semantics)',
    m.kind === 'greeting' &&
      Array.isArray(m.tags) &&
      m.tags[0] === 'alpha' &&
      m.tags[1] === 'beta' &&
      m.n === 7
  );
}

async function main() {
  await t1MainToBodyObjectRoundTrip();
  await t2MainToBodyTransfer();
  await t3PhaseANoRegression();
  console.log('');
  const verdict = failures === 0 ? 'MSG_CHANNEL_BODY_OK' : 'MSG_CHANNEL_BODY_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

// Watchdog: a hung body/delivery must fail loudly, not wedge the gate.
const t = setTimeout(() => {
  console.error('MSG_CHANNEL_BODY_HANG');
  process.exit(1);
}, 10000);
t.unref?.();

main().catch((e) => {
  console.error('MSG_CHANNEL_BODY_CRASH', (e && (e.stack || e)) || e);
  process.exit(1);
});
