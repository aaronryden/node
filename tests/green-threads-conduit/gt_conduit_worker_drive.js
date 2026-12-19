'use strict';
// =============================================================================
// Permanent regression gate: conduit persistent drive OFF the main thread.
//
// Batch 2 of plans/conduit-pump-worker-unification-plan.md: the persistent
// drive (green body resume/park/IO settle) moved from the main loop's
// DriveResumePass onto ONE global persistent drive worker thread. Caller
// promises still settle on the main loop via a resolve_q handoff (worker
// captures the settle value into a GreenIR tree; main rebuilds it in the
// embedding realm). This gate exercises every cross-thread seam:
//
//   basic      high-level conduit spawn settles through the worker handoff
//   throw      rejected body -> faithful TypeError at the caller (Error recon)
//   inbound    parked reads fed from main -> FIFO order (arm-cb -> worker wake)
//   close      close_cancels_parked_read: worker rejects with the closed string
//   abort      abort_cancels_parked_read: faithful Error w/ abort_msg
//              (exercises the lock-free atomic aborted/abort_msg handoff)
//   concurrent three sets published simultaneously -> worker round-robins,
//              all settle independently
//   spawnDrive multi-body spawnDrive(tasks, {}) -> handles resolve
//              (guards the bare-`res` ReferenceError fix)
//   depth      __drive_depth_probe().max_depth <= 1 (no nested drives)
//
// Bodies must not reference BridgedModuleNames tokens (assert/performance/...)
// or routing lands them on the embedding realm, not the green isolate.
// Watchdog: any wedge (worker lost a wake, handoff stalled) trips the 20s
// timer -> FAIL + exit 3, so run_one fails on regression.
// Marker: GT_CONDUIT_WORKER_DRIVE_OK / GT_CONDUIT_WORKER_DRIVE_FAIL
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

const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log(`GT_CONDUIT_WORKER_DRIVE_FAIL failures=${failures + 1}`);
  process.exit(3);
}, 20000);
watchdog.unref();

const CLOSED_READ_REJECT = 'conduit endpoint closed while conn.read() was parked';

// Plain object opts ({budget}) => isConduitOptions true => conduit path.
const conduitSpawn = () => g.spawn(async function cbody(conn) {
  await null;
  return { c: 42 };
}, [], { budget: 1024 });

async function throwBody() {
  await null;
  throw new TypeError('worker-drive-throws');
}

async function inboundBody(id) {
  const gw = __wrap_conduit_endpoint(id);
  const received = [];
  for (;;) {
    const chunk = await gw.read();
    if (chunk === null) break;
    received.push(chunk);
  }
  return { id, received };
}

async function parkedReadBody(id) {
  const gw = __wrap_conduit_endpoint(id);
  const chunk = await gw.read();
  return { id, chunk: chunk === null ? 'eof' : chunk };
}

function tick(n = 4) {
  return new Promise((r) => setImmediate(() => setImmediate(r)));
}

async function main() {
  // basic: the settle value crosses worker -> resolve_q -> main GreenRebuild.
  {
    const h = conduitSpawn();
    const cr = await h.promise;
    check('basic-conduit-settles', cr && cr.c === 42, JSON.stringify(cr));
    h.channel.close();
  }

  // throw: rejected body settles via settle_err_recon -> faithful TypeError.
  {
    const ep = g.create_conduit_endpoint();
    const rows = g.__drive_persist([[throwBody, ep.id]]);
    let reason;
    try { await rows[0]; } catch (e) { reason = e; }
    check('throw-faithful-reject',
      reason instanceof TypeError && reason.message === 'worker-drive-throws',
      reason === undefined ? 'no-reject' : String(reason));
    g.close_conduit_endpoint(ep);
    await tick();
  }

  // inbound: main feeds chunks -> arm-cb wakes the worker -> parked reads
  // resolve in FIFO order; EOF ends the loop.
  {
    const ep = g.create_conduit_endpoint();
    const id = ep.id;
    const payloads = ['w1', 'w2', 'w3'];
    const drive = Promise.all(g.__drive_persist([[inboundBody, id]]));
    await tick();
    for (const p of payloads) {
      g.__conduit_feed(id, p);
      await tick();
    }
    g.__conduit_feed_eof(id);
    await tick();
    const [res] = await drive;
    check('inbound-fifo',
      res && Array.isArray(res.received) &&
      JSON.stringify(res.received) === JSON.stringify(payloads),
      JSON.stringify(res && res.received));
    g.close_conduit_endpoint(ep);
    await tick();
  }

  // close: closing the endpoint while a read is parked rejects that read
  // (string) -> body rejects -> caller rejects; worker-side cancellation.
  {
    const ep = g.create_conduit_endpoint();
    const id = ep.id;
    const drive = Promise.all(g.__drive_persist([[parkedReadBody, id]]));
    await tick();
    g.close_conduit_endpoint(ep);
    let reason;
    try { await drive; } catch (e) { reason = e; }
    check('close-cancels-parked-read', reason === CLOSED_READ_REJECT,
      reason === undefined ? 'no-reject' : String(reason));
    await tick();
  }

  // abort: __conduit_abort sets aborted+abort_msg under out_mtx (once); the
  // worker reads them lock-free and rejects with a faithful Error carrying the
  // message -- the cross-thread atomic handoff.
  {
    const ep = g.create_conduit_endpoint();
    const id = ep.id;
    const drive = Promise.all(g.__drive_persist([[parkedReadBody, id]]));
    await tick();
    g.__conduit_abort(id, 'aborted-by-gate');
    let reason;
    try { await drive; } catch (e) { reason = e; }
    check('abort-cancels-parked-read',
      reason instanceof Error && reason.message === 'aborted-by-gate',
      reason === undefined ? 'no-reject' : String(reason));
    await tick();
  }

  // concurrent: three sets published at once; the worker round-robins them and
  // each settle handoff is independent (resolve_q / handoff_mtx per set).
  {
    const handles = [conduitSpawn(), conduitSpawn(), conduitSpawn()];
    const results = await Promise.all(handles.map((h) => h.promise));
    check('concurrent-sets',
      results.length === 3 && results.every((r) => r && r.c === 42),
      JSON.stringify(results));
    for (const h of handles) h.channel.close();
    await tick();
  }

  // spawnDrive: multi-body conduit path. `{}` opts must not throw (the bare
  // `res` ReferenceError fix); every handle settles through the worker.
  {
    const handles = g.spawnDrive(
      [[async function d1(tag) { await null; return { tag }; }, 'one'],
       [async function d2() { await null; return { tag: 'two' }; }]],
      {});
    check('spawn-drive-returns-handles', Array.isArray(handles) && handles.length === 2);
    const results = await Promise.all(handles.map((h) => h.promise));
    check('spawn-drive-settles',
      results[0] && results[0].tag === 'one' && results[1] && results[1].tag === 'two',
      JSON.stringify(results));
    for (const h of handles) h.channel.close();
    await tick();
  }

  // depth: drives never nest -- the worker drives directly, so max_depth<=1.
  {
    const depth = g.__drive_depth_probe();
    check('drive-depth-probe', depth && depth.max_depth <= 1, JSON.stringify(depth));
  }
}

main().then(
  () => {
    clearTimeout(watchdog);
    console.log(`GT_CONDUIT_WORKER_DRIVE_${failures === 0 ? 'OK' : 'FAIL'} failures=${failures}`);
    process.exit(failures === 0 ? 0 : 1);
  },
  (e) => {
    clearTimeout(watchdog);
    console.error(`GT_CONDUIT_WORKER_DRIVE_FAIL failures=${failures + 1}`,
      e && e.stack ? e.stack : e);
    process.exit(1);
  },
);