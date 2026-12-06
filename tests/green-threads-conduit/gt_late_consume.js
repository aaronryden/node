'use strict';
// Gate (CEO §5 item 9c): late-consumer conduit shapes must land byte-exact.
// A body whose writes are NOT awaited (fire-and-forget) never parks, so the
// outbound overflow relay absorbs everything res has not drained yet. Close
// used to move exactly ONE budget batch of that overflow and destruct the
// rest (SHORT-land / wedge / unbounded-RSS classes). stream.close and
// makeChannel.close now drainAll (swap + move ALL overflow) before res.end,
// and the native write path bounds the overflow relay at 64 MiB with a
// descriptive rejection instead of growing without limit.
//   T1: fire-and-forget 8MB (< cap), consumer attaches after settle,
//       close -> EXACT (the old code SHORT-landed this shape).
//   T2: awaiting body, sub-budget volume (never parks -> settles with the
//       consumer still absent), consumer attaches after settle, close ->
//       EXACT. (An awaiting body whose volume exceeds the budget PARKS until
//       res drains -- cooperative backpressure by design; its late-consumer
//       coverage lives in the relay gates, which drain through real res.)
//   T3: fire-and-forget ~70MB (> cap) -> promise rejects with the overflow-
//       cap Error, then close completes without hanging.
const g = require('green_threads');
const { PassThrough } = require('stream');

let failures = 0;
function check(ok, msg) {
  console.log((ok ? '  ok  - ' : '  FAIL- ') + msg);
  if (!ok) failures++;
}

setTimeout(() => {
  console.log('GT_LATE_CONSUME_WEDGE watchdog 17s rssMB=' +
    Math.round(process.memoryUsage().rss / 1e6));
  process.exit(3);
}, 17000);

// Attach a counting consumer, close the channel, resolve with the byte count
// seen on 'end'. The consumer attaches AFTER settle (the late-consumer shape).
function lateConsume(h, sink) {
  return new Promise((resolve) => {
    let bytes = 0;
    sink.on('data', (c) => { bytes += c.length; });
    sink.on('end', () => resolve(bytes));
    h.channel.close();
  });
}

(async () => {
  // T1: fire-and-forget body, 2000 x 4096 = 8MB (< 64MiB cap), late consumer.
  {
    const N = 2000, B = 4096;
    const chunk = 'x'.repeat(B);
    const sink = new PassThrough(); // NO consumer yet
    const h = g.spawn(async function body(n, conn) {
      for (let i = 0; i < n; i++) conn.write(chunk); // fire-and-forget
      return { queued: n };
    }, [N], { res: sink });
    try {
      await h.promise;
    } catch (e) {
      check(false, 'T1 body settled (threw ' + String(e) + ')');
      return finish();
    }
    const got = await lateConsume(h, sink);
    check(got === N * B, 'T1 fire-and-forget late-consume EXACT (got=' +
      got + ' expected=' + (N * B) + ')');
  }

  // T2: awaiting body, sub-budget volume (8 x 4096 = 32KB < 64KB budget ->
  // never parks), consumer attaches strictly AFTER settle, close -> EXACT.
  {
    const N = 8, B = 4096;
    const chunk = 'x'.repeat(B);
    const sink = new PassThrough(); // NO consumer yet
    const h = g.spawn(async function body(n, conn) {
      let written = 0;
      for (let i = 0; i < n; i++) { await conn.write(chunk); written++; }
      return { written };
    }, [N], { res: sink });
    try {
      const r = await h.promise;
      check(r && r.written === N, 'T2 body wrote all chunks (' +
        JSON.stringify(r) + ')');
    } catch (e) {
      check(false, 'T2 body settled (threw ' + String(e) + ')');
      return finish();
    }
    const got = await lateConsume(h, sink);
    check(got === N * B, 'T2 awaiting late-consume EXACT (got=' +
      got + ' expected=' + (N * B) + ')');
  }

  // T3: fire-and-forget ~70MB (> 64MiB cap) -> descriptive rejection, then
  // close must complete without hanging (watchdog above catches a wedge).
  {
    const N = 18000, B = 4096; // 73,728,000 bytes > 67,108,864 cap
    const chunk = 'x'.repeat(B);
    const sink = new PassThrough(); // NO consumer, ever
    const h = g.spawn(async function body(n, conn) {
      for (let i = 0; i < n; i++) conn.write(chunk); // fire-and-forget
      return { queued: n };
    }, [N], { res: sink });
    let msg = null;
    try {
      await h.promise;
      check(false, 'T3 overflow-cap body rejected (resolved)');
    } catch (e) {
      msg = String((e && e.message) || e);
    }
    check(msg !== null && /overflow cap/.test(msg),
      'T3 rejects with overflow-cap error');
    check(msg !== null && /awaiting conn\.write/.test(msg),
      'T3 error points at the fix');
    h.channel.close(); // must not hang or throw after a cap rejection
    check(true, 'T3 close after cap rejection returned');
  }

  finish();

  function finish() {
    if (failures === 0) {
      console.log('GT_LATE_CONSUME_OK');
      process.exit(0);
    }
    console.log('GT_LATE_CONSUME_FAIL failures=' + failures);
    process.exit(1);
  }
})();