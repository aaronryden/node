'use strict';
// =============================================================================
// Permanent regression gate: conduit -> one-shot drive interference.
//
// Bug (pre-existing, root-caused and fixed with the Batch 1 gloop daemon):
// the one-shot async drive's pump thread ran uv_run(uv_default_loop,
// UV_RUN_DEFAULT), which only returns once the loop's active-handle count
// drains to zero — and a LIVE conduit endpoint keeps a REF'd uv_async arm on
// uv_default_loop for its entire lifetime (by design: the arm is what wakes
// the drive when data arrives). The first one-shot spawn after ANY open
// conduit endpoint therefore wedged the pump in uv_run forever: main blocked
// on pump.join(), the caller's promise never settled, CPU flat.
//
// Fix: the pump never blocks — uv_run(emloop, UV_RUN_NOWAIT) plus a 1ms timed
// park on g_emb_rpc_pump_cv each iteration; RPC wakes via the condvar, not a
// uv_async handle (handles removed entirely).
//
// Shapes covered (all sequential in ONE process — that is the regression
// condition; each shape leaves an open endpoint until its channel.close()):
//   c1s     conduit -> await -> one-shot (string tail, avoids isConduitOptions)
//   c1s_noaw conduit fired WITHOUT await -> one-shot immediately -> late await
//   c2c     conduit -> conduit (was never affected; guards the invariant)
//   c1sd    conduit -> await -> channel.close() -> one-shot
//
// Watchdog: on a wedge the main thread is blocked in pump.join() while the
// pump thread still runs Node loop callbacks (uv_run(emloop)), so this timer
// fires there — it detects the hang regardless of which thread pumps.
// Marker: GT_CONDUIT_INTERFERENCE_OK / GT_CONDUIT_INTERFERENCE_FAIL
// =============================================================================
const g = require('green_threads');

let failures = 0;
const check = (name, ok, extra) => {
  if (ok) {
    console.log(`CHECK-OK ${name}`);
  } else {
    failures++;
    console.log(`CHECK-FAIL ${name}${extra !== undefined ? ' ' + extra : ''}`);
  }
};

const conduitSpawn = () => g.spawn(async function cbody(conn) {
  await null;
  return { c: 42 };
}, [], { budget: 1024 });

// String tail — NOT a plain object — so isConduitOptions (lib/green_threads.js)
// is false and this stays on the one-shot path.
const oneShotSpawn = () => g.spawn(async function body(tag) {
  await null;
  return { n: tag };
}, 'seven');

async function main() {
  // c1s: one-shot drive while the first conduit endpoint is still open.
  {
    const h = conduitSpawn();
    const cr = await h.promise;
    check('c1s-conduit-settles', cr && cr.c === 42, JSON.stringify(cr));
    const r = await oneShotSpawn();
    check('c1s-one-shot-after-open-conduit', r && r.n === 'seven', JSON.stringify(r));
    h.channel.close();
  }
  // c1s_noaw: fire the conduit drive WITHOUT awaiting, one-shot immediately.
  {
    const h = conduitSpawn();
    const r = await oneShotSpawn();
    check('c1s-noaw-one-shot', r && r.n === 'seven', JSON.stringify(r));
    const cr = await h.promise;
    check('c1s-noaw-conduit-late-settle', cr && cr.c === 42, JSON.stringify(cr));
    h.channel.close();
  }
  // c2c: conduit -> conduit (conduit-to-conduit was never affected).
  {
    const h = conduitSpawn();
    const cr = await h.promise;
    check('c2c-first', cr && cr.c === 42, JSON.stringify(cr));
    const h2 = conduitSpawn();
    const cr2 = await h2.promise;
    check('c2c-second', cr2 && cr2.c === 42, JSON.stringify(cr2));
    h2.channel.close();
    h.channel.close();
  }
  // c1sd: close first, then one-shot (control path — always worked).
  {
    const h = conduitSpawn();
    const cr = await h.promise;
    check('c1sd-conduit-settles', cr && cr.c === 42, JSON.stringify(cr));
    h.channel.close();
    const r = await oneShotSpawn();
    check('c1sd-one-shot-after-close', r && r.n === 'seven', JSON.stringify(r));
  }
}

setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_CONDUIT_INTERFERENCE_FAIL failures=1');
  process.exit(3);
}, 20000).unref();

main().then(() => {
  console.log(`GT_CONDUIT_INTERFERENCE_${failures === 0 ? 'OK' : 'FAIL'} failures=${failures}`);
  process.exit(failures === 0 ? 0 : 1);
}).catch((e) => {
  console.log(`CHECK-FAIL threw ${String((e && e.message) || e)}`);
  console.log('GT_CONDUIT_INTERFERENCE_FAIL failures=1');
  process.exit(1);
});