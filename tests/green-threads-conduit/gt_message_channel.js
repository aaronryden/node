'use strict';
// Phase A gate: the green<->main MESSAGE CHANNEL with FULL structured clone.
//
// A green body postMessages (conn.postMessage, wired on the conduit endpoint
// wrapper) and the main-loop port (MessagePort-style EventEmitter from
// g.spawn(...).port) receives 'message' with the round-tripped value:
//
//   T1 object round-trip  body posts an object with nested array/string/number;
//                          main-loop port receives an equal structured clone.
//   T2 ArrayBuffer transfer  body posts { buf } with [buf] in the transfer
//                          list; the RECEIVING side gets the intact 8 bytes AND
//                          the body proves the SOURCE buffer was DETACHED
//                          (byteLength 0 after postMessage) -- ownership moved,
//                          it was not copied.
//   T3 main-side postMessage  port.postMessage from the main loop is delivered
//                          TO THE BODY (Phase B semantics: the body receives it
//                          via `await conn.recv()` -- see gt_message_channel_body.js
//                          for the full main->body gate).
//
// Launched with GT_SHARED_HEAP=1 ./out/Release/node gt_message_channel.js.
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

async function t1ObjectRoundTrip() {
  console.log('-- T1 object round-trip (nested array/string) --');
  const payload = {
    kind: 'greeting',
    tags: ['alpha', 'beta'],
    n: 42,
    nested: { s: 'hello world' },
  };
  const { promise, port } = g.spawn(
    async function objBody(obj, conn) {
      conn.postMessage({ ...obj, echoed: true });
      return 'done';
    },
    [payload],
    {}
  );
  const got = [];
  port.on('message', (m) => got.push(m));
  const result = await promise;
  const delivered = await waitFor(() => got.length === 1);
  check('T1 message delivered to main-loop port', delivered);
  check('T1 body settled with its return value', result === 'done');
  const m = got[0] || {};
  check(
    'T1 full structured clone round-trip (nested array/string/number)',
    m.kind === 'greeting' &&
      Array.isArray(m.tags) &&
      m.tags.length === 2 &&
      m.tags[0] === 'alpha' &&
      m.tags[1] === 'beta' &&
      m.n === 42 &&
      m.nested &&
      m.nested.s === 'hello world' &&
      m.echoed === true
  );
}

async function t2ArrayBufferTransfer() {
  console.log('-- T2 ArrayBuffer transfer (ownership, source detached) --');
  const { promise, port } = g.spawn(
    async function abBody(conn) {
      const ab = new ArrayBuffer(8);
      const view = new Uint8Array(ab);
      view[0] = 0xde;
      view[1] = 0xad;
      view[6] = 0xef;
      view[7] = 0xbe;
      const pre = ab.byteLength;
      conn.postMessage({ marker: 'transfer', buf: ab }, [ab]);
      // Transfer evidence, observed INSIDE the body right after postMessage:
      // the source buffer is detached (byteLength 0) -- ownership moved out
      // of the green isolate, it was not copied.
      return { pre, srcDetached: ab.byteLength === 0 };
    },
    [],
    {}
  );
  let got = null;
  port.on('message', (m) => { got = m; });
  const r = await promise;
  const delivered = await waitFor(() => got !== null);
  check('T2 message delivered to main-loop port', delivered);
  check(
    'T2 SOURCE buffer detached on green side (byteLength 8 -> 0: ownership transferred, not copied)',
    !!r && r.pre === 8 && r.srcDetached === true
  );
  if (got) {
    const view = new Uint8Array(got.buf);
    check(
      'T2 received ArrayBuffer intact (8 bytes de ad .. ef be)',
      got.buf instanceof ArrayBuffer &&
        got.buf.byteLength === 8 &&
        view[0] === 0xde &&
        view[1] === 0xad &&
        view[6] === 0xef &&
        view[7] === 0xbe &&
        got.marker === 'transfer'
    );
  } else {
    check('T2 received ArrayBuffer intact', false);
  }
}

async function t3MainSidePost() {
  console.log('-- T3 main-side postMessage (Phase B: delivered to the BODY) --');
  const { promise, port } = g.spawn(
    async function recvBody(conn) {
      const m = await conn.recv();  // parks; the main post below resumes it.
      return m;
    },
    [],
    {}
  );
  // The body has parked on recv() by the time spawn returns; this post queues
  // the message and re-arms the drive set (cooperative resume path).
  port.postMessage({ from: 'main' });
  const m = await promise;
  check(
    'T3 main-side postMessage delivered to the body via conn.recv()',
    m && m.from === 'main'
  );
}

async function main() {
  await t1ObjectRoundTrip();
  await t2ArrayBufferTransfer();
  await t3MainSidePost();
  console.log('');
  const verdict = failures === 0 ? 'MSG_CHANNEL_OK' : 'MSG_CHANNEL_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

// Watchdog: a hung body/delivery must fail loudly, not wedge the gate.
const t = setTimeout(() => {
  console.error('MSG_CHANNEL_HANG');
  process.exit(1);
}, 10000);
t.unref?.();

main().catch((e) => {
  console.error('MSG_CHANNEL_CRASH', (e && (e.stack || e)) || e);
  process.exit(1);
});