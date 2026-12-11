// Repro / regression for green_threads.__drive_persist with a FOR-AWAIT body.
//
// (a) Happy path: a for-await body over the public conduit conn (which is
//     async-iterable -- for-await parks on conn.read() exactly like consume()).
//     It reads K chunks, writes an echo each, ends on EOF, and returns
//     {received: K}. Resolves -> exit 0 with the correct value.
// (b) Throw path: a for-await body that throws a TypeError mid-loop. Before the
//     fix the caller rejected with an empty object {} (the Error's non-enumerable
//     name/message dropped by CopyValueAcross->GreenCapture); after the fix the
//     caller rejects with a faithful TypeError carrying the class + message.
'use strict';
const g = require('green_threads');
const assert = require('assert');

const K = 3;

// The internal __wrap_conduit_endpoint conduit exposes read() but no
// Symbol.asyncIterator, so the body drives for-await over a local
// async-iterable reader that parks on conn.read() (same park/resolve the
// public async-iterable would).
async function* makeAsyncReader(conn) {
  for (;;) {
    const m = await conn.read();
    if (m === null) break;           // EOF: read() resolves null -> end loop
    yield m;
  }
}

// (a) happy for-await: park on read() via async iteration, echo each chunk.
async function forAwaitEcho(id) {
  const conn = __wrap_conduit_endpoint(id);
  // Local async-iterable reader. Functions cannot cross the green-body
  // argument boundary (only plain data does), so the reader lives inside the
  // body source itself. It drives for-await over conn.read(), mirroring what
  // the public async-iterable would.
  async function* makeAsyncReader(c) {
    for (;;) {
      const m = await c.read();
      if (m === null) break;   // EOF: read() resolves null -> end loop
      yield m;
    }
  }
  let received = 0;
  for await (const m of makeAsyncReader(conn)) {
    received += 1;
    conn.write('echo:' + m);
  }
  return { received };
}

// (b) throwing for-await: blow up on a bad chunk.
async function forAwaitThrow(id) {
  const conn = __wrap_conduit_endpoint(id);
  // Local async-iterable reader (see forAwaitEcho — cannot be passed as an arg).
  async function* makeAsyncReader(c) {
    for (;;) {
      const m = await c.read();
      if (m === null) break;
      yield m;
    }
  }
  for await (const m of makeAsyncReader(conn)) {
    if (m === 'bad') throw new TypeError('malformed chunk: ' + m);
  }
  return { should_not_reach: true };
}

function collectOut(id) {
  const out = [];
  g.__conduit_bind(id, () => {
    let parts;
    while ((parts = g.__conduit_drain(id)).length) for (const c of parts) out.push(c);
  });
  return out;
}

async function main() {
  // (a) happy path: resolve with {received: K}.
  {
    const ep = g.create_conduit_endpoint();
    const out = collectOut(ep.id);
    const rows = g.__drive_persist([[forAwaitEcho, ep.id]]);
    setTimeout(() => {
      for (let i = 0; i < K; i++) g.__conduit_feed(ep.id, 'm' + i);
      g.__conduit_feed_eof(ep.id);
    }, 30);
    const [val] = await Promise.all(rows);
    assert.deepStrictEqual(val, { received: K }, 'for-await happy path return value');
    assert.deepStrictEqual(out, ['echo:m0', 'echo:m1', 'echo:m2'], 'for-await echoes FIFO');
    g.close_conduit_endpoint(ep);
    console.log('for-await happy: received=' + val.received + ' echoes=' + out.length + ' OK');
  }

  // (b) throw path: caller rejects with a faithful TypeError, not {}.
  {
    const ep = g.create_conduit_endpoint();
    g.__conduit_bind(ep.id, () => {});
    const rows = g.__drive_persist([[forAwaitThrow, ep.id]]);
    setTimeout(() => {
      g.__conduit_feed(ep.id, 'good');
      g.__conduit_feed(ep.id, 'bad');
      g.__conduit_feed_eof(ep.id);
    }, 30);
    let err;
    try {
      await Promise.all(rows);
      throw new Error('for-await throw body should have rejected the caller');
    } catch (e) {
      err = e;
    }
    assert.ok(err instanceof Error, 'throwing for-await must reject with an Error');
    assert.strictEqual(err.constructor.name, 'TypeError', 'rejection keeps its class');
    assert.strictEqual(err.message, 'malformed chunk: bad', 'rejection keeps its message');
    g.close_conduit_endpoint(ep);
    console.log('for-await throw: rejected ' + err.constructor.name + '(' + err.message + ') OK');
  }

  console.log('FA_FOR_AWAIT_OK');
}
main().then(() => process.exit(0)).catch((e) => {
  console.error('FA_FOR_AWAIT_FAIL', e && e.stack ? e.stack : e);
  process.exit(1);
});
