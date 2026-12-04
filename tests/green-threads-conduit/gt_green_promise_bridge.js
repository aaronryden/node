'use strict';
// =============================================================================
// Batch 4 P1+P2 gate: green promise-result bridge.
//
// A green body calls an embedding method that returns a Promise (fs.promises.*
// through the RPC bridge): the service side attaches the emb settle reaction
// (FnEmbRpcPromiseSettle/Reject via Promise::Then + Function::New + External),
// marks the request done IMMEDIATELY (promise-pending marker + bridge id -- no
// worker cv.wait spans the settle), and the trampoline hands the body a green
// promise registered in the worker-local bridge table. The body's await parks
// via the existing scheduler machinery; when the emb promise settles the
// reaction serializes the value ON EMB to neutral wire bytes, queues the slot
// on the settled queue and reactivates a wake target (one-shot: the body's
// gt; persist: the process-lifetime g_persist_wake_gt -- Batch 4 P2); the
// owning drive worker drains the queue, deserializes the wire in the body's
// own green ctx (ConduitDeserializeMsg) and resolves/rejects the green
// promise.
//
// Run standalone (wired into conduit_acceptance.sh since P2):
//   GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_green_promise_bridge.js
//
// Proof points (ONE-SHOT drive shapes, P1):
//   T1 fs.promises.readFile round-trip -- awaited Buffer bytes exactly equal
//      the harness's fs.readFileSync of the same path.
//   T2 rejection marshaling -- readFile of a missing path -> green catch gets
//      an Error whose message contains ENOENT.
//   T3 late-settle / multi-await -- sequential awaits: each settle arrives
//      after the worker parked (the body re-parks between awaits), sequence
//      exact.
//   T4 Promise.all of two reads -- both values exact, order independent.
//   T5 GC pressure -- issue a promise call, allocate ~50k objects/arrays,
//      THEN await: the resolver Persistent survives, delivery exact.
//   T6 fire-and-forget (P1 shape of T8) -- body calls a promise method but
//      does NOT await it and returns: drive settles cleanly, exit 0, no crash
//      (the late settle finds !g_async_drive_active -> slot freed, or a stale
//      id -> dropped at drain).
//   T7 sync regressions -- fs.readFileSync via RPC and require('os') values
//      still work (the sync path is untouched: byte-identical wire).
//
// Proof points (PERSIST/conduit shapes, P2 -- __drive_persist bodies on the
// global persistent-drive worker):
//   T3  conduit body awaits fs.promises.readFile while main feeds the
//       endpoint DURING the await: BOTH the feed delivery AND the promise
//       settle land before the resume checkpoint (§3.7 semantics -- the pass's
//       fixed drain order is reads -> inbound -> bridges -> in_msgs ->
//       outbound -> checkpoint, so both are resolved deterministically per
//       pass; NOT cross-queue arrival-order interleaving). Values exact.
//   T3b mid-flight set close -- close the channel WHILE the promise settle is
//       in flight: the body is parked on the bridge (not the endpoint), so
//       the close cannot complete the set until the body settles; when the
//       settle lands the body resumes with the exact value and the set closes
//       cleanly. No crash, no hang (watchdog covers).
//   T4p Promise.all of two reads inside a conduit body -- both exact.
//   T5p GC pressure inside a conduit body (50k allocs between issue and
//       settle) -- resolver survives, delivery exact.
//
// Watchdog: any wedge trips the 20s timer -> CHECK-FAIL watchdog-hang +
// GT_GREEN_PROMISE_BRIDGE_FAIL + exit 3.
// Marker: GT_GREEN_PROMISE_BRIDGE_OK / GT_GREEN_PROMISE_BRIDGE_FAIL failures=N
// =============================================================================
process.env.GT_FORCE_GREEN_REQUIRE = '1';
const fs = require('fs');
const os = require('os');
const path = require('path');
const g = require('green_threads');

let failures = 0;
const check = (name, ok, extra) => {
  if (ok) {
    console.log('CHECK-OK ' + name);
  } else {
    failures++;
    console.log('CHECK-FAIL ' + name + (extra !== undefined ? ' ' + extra : ''));
  }
};

const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_GREEN_PROMISE_BRIDGE_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

const tick = (n = 2) =>
  n > 0
    ? new Promise((r) => setImmediate(() => setImmediate(r)))
    : Promise.resolve();

async function main() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gt_promise_bridge_'));
  const fa = path.join(dir, 'a.txt');
  const fb = path.join(dir, 'b.txt');
  fs.writeFileSync(fa, 'promise-bridge-A');
  fs.writeFileSync(fb, 'promise-bridge-B');
  const missing = path.join(dir, 'no_such_file_xyz');
  const expectedA = Array.from(fs.readFileSync(fa));
  const expectedB = Array.from(fs.readFileSync(fb));

  // ONE-SHOT spawn with STRING positional tails -- never end g.spawn args with
  // a plain object or array (the isConduitOptions trap silently switches to
  // conduit mode). native.spawn -> RunTasks -> DriveGreenAsyncBodiesParallel
  // -> pump + drive workers: the topology P1 bridges.
  const r = await g.spawn(
    async function promiseBody(faPath, fbPath, missingPath) {
      const fs = require('fs');
      const os = require('os');
      const out = {};

      // T1: awaited readFile round-trip.
      const bufA = await fs.promises.readFile(faPath);
      out.t1 = Array.from(bufA);

      // T7: sync regression -- readFileSync + os values through the RPC bridge
      // (unchanged paths; the sync wire must be byte-identical).
      out.t7sync = fs.readFileSync(faPath, 'utf8');
      out.t7os = os.platform();
      out.t7arch = os.arch();

      // T2: rejection marshaling -- the green catch must receive an Error
      // whose message carries the honest ENOENT text.
      try {
        await fs.promises.readFile(missingPath);
        out.t2 = '<resolved?!>';
      } catch (e) {
        out.t2 = String((e && e.message) || e);
        out.t2IsError = e instanceof Error;
      }

      // T3: late-settle / multi-await -- sequential awaits; between them the
      // worker parks (pending_bridges > 0, settled queue empty) and each
      // settle arrives on a later pass. Sequence must be exact.
      const seq = [];
      const bufB = await fs.promises.readFile(fbPath);
      seq.push('b:' + Array.from(bufB).join(','));
      const plat = os.platform();
      seq.push('plat:' + plat);
      const bufA2 = await fs.promises.readFile(faPath);
      seq.push('a:' + Array.from(bufA2).join(','));
      out.t3 = seq;

      // T4: Promise.all of two reads -- both values exact.
      const both = await Promise.all([
        fs.promises.readFile(faPath),
        fs.promises.readFile(fbPath),
      ]);
      out.t4a = Array.from(both[0]);
      out.t4b = Array.from(both[1]);

      // T5: GC pressure -- issue the promise call, synchronously allocate
      // ~50k objects/arrays, THEN await: the worker-local resolver Persistent
      // must survive the pressure and deliver exactly.
      const p5 = fs.promises.readFile(fbPath);
      let keep = null;
      for (let i = 0; i < 50000; i++) {
        const junk = { i, s: 'x'.repeat(16), a: [i, i + 1] };
        if ((i % 10000) === 0) keep = junk;
      }
      const buf5 = await p5;
      out.t5 = Array.from(buf5);
      out.t5keep = keep !== null;

      // T6: fire-and-forget -- call a promise method, do NOT await it, return.
      // The drive must settle cleanly; the late settle is freed (drive gone)
      // or dropped at drain (stale id) -- either way, no crash, no hang.
      const pending = fs.promises.readFile(faPath);
      out.t6pending = typeof pending === 'object' && pending !== null;
      out.t6 = true;

      return out;
    },
    fa,
    fb,
    missing
  );

  console.log('-- Batch 4 P1: green promise-result bridge (one-shot) --');
  if (process.env.GT_GATE_DEBUG) console.log('DEBUG-R ' + JSON.stringify(r, null, 1));

  // T1
  check(
    'T1 fs.promises.readFile round-trip (Buffer bytes exact)',
    r && Array.isArray(r.t1) && r.t1.join(',') === expectedA.join(','),
    r ? JSON.stringify(r.t1) : 'no-result'
  );

  // T7 (sync regressions -- unchanged paths)
  check(
    'T7 sync fs.readFileSync + os values still work via the bridge',
    r && r.t7sync === 'promise-bridge-A' && r.t7os === process.platform &&
      r.t7arch === process.arch
  );

  // T2
  check(
    'T2 rejection marshals ENOENT message to the green catch',
    r && r.t2IsError === true && /ENOENT/.test(r.t2),
    r ? String(r.t2) : 'no-result'
  );

  // T3
  check(
    'T3 sequential awaits: both settles landed, exact sequence, resumed on later passes',
    r && Array.isArray(r.t3) && r.t3.length === 3 &&
      r.t3[0] === 'b:' + expectedB.join(',') &&
      r.t3[1] === 'plat:' + process.platform &&
      r.t3[2] === 'a:' + expectedA.join(','),
    r ? JSON.stringify(r.t3) : 'no-result'
  );

  // T4
  check(
    'T4 Promise.all([readFile(a), readFile(b)]) -- both values exact',
    r && Array.isArray(r.t4a) && Array.isArray(r.t4b) &&
      r.t4a.join(',') === expectedA.join(',') &&
      r.t4b.join(',') === expectedB.join(','),
    r ? JSON.stringify([r.t4a, r.t4b]) : 'no-result'
  );

  // T5
  check(
    'T5 GC pressure between invoke and settle -- resolver survives, delivery exact',
    r && Array.isArray(r.t5) && r.t5.join(',') === expectedB.join(',') &&
      r.t5keep === true,
    r ? JSON.stringify(r.t5) : 'no-result'
  );

  // T6
  check(
    'T6 fire-and-forget promise call -- drive settled cleanly (no crash/hang)',
    r && r.t6 === true && r.t6pending === true
  );

  // ===========================================================================
  // Batch 4 P2: PERSIST/conduit topology shapes (T3/T3b/T4p/T5p). Conduit
  // bodies ride the global persistent-drive worker: the bridge drain runs in
  // PersistentDriveSetPass (fixed per-pass order: reads -> inbound ->
  // bridges -> in_msgs -> outbound -> checkpoint, §3.6/§3.7), the settle
  // reaction wakes through the process-lifetime g_persist_wake_gt, and dead
  // slots (a settle landing after the body's table entry was dropped at
  // settle capture / set close) are reclaimed by the drain / worker-loop
  // sweep -- no leak per settle, no UAF, no hang.
  // ===========================================================================
  console.log('-- Batch 4 P2: green promise-result bridge (persist/conduit) --');

  // T3: conduit body awaits fs.promises.readFile while main feeds the
  // endpoint DURING the await (channel.feed -> the endpoint inbound pipe ->
  // the body's parked conn.read()). §3.7 semantics (assert exactly that):
  // BOTH the feed delivery AND the promise settle land before the resume
  // checkpoint -- deterministic per-pass drain order, NOT arrival-order
  // interleaving. The body's resume sees the exact file bytes AND the fed
  // chunk; whichever arrived first, neither is lost or corrupted.
  {
    const h = g.spawn(
      async function interleaveBody(faPath, conn) {
        const fs = require('fs');
        const p = fs.promises.readFile(faPath);  // bridge settle in flight
        const readP = conn.read();               // parks until main feeds
        const [buf, chunk] = await Promise.all([p, readP]);
        return { bytes: Array.from(buf), chunk };
      },
      [fa],
      {}
    );
    await tick();
    h.channel.feed('feed-during-await');
    const r3 = await h.promise;
    h.channel.close();
    check(
      'T3 conduit body: bridge settle + feed delivery BOTH land before resume ' +
        '(§3.7 per-pass drain order, values exact)',
      r3 && Array.isArray(r3.bytes) &&
        r3.bytes.join(',') === expectedA.join(',') &&
        r3.chunk === 'feed-during-await',
      JSON.stringify(r3)
    );
  }

  // T3b: mid-flight set close -- close the channel WHILE the promise settle
  // is in flight. The body is parked on the bridge (not on the endpoint), so
  // the close cannot complete the set until the body settles; when the
  // settle lands the body resumes with the exact value and the set closes
  // cleanly. No crash, no hang (the watchdog covers a regression to wedge).
  {
    const h = g.spawn(
      async function closeDuringSettleBody(faPath) {
        const fs = require('fs');
        const buf = await fs.promises.readFile(faPath);
        return { bytes: Array.from(buf) };
      },
      [fa],
      {}
    );
    await tick();
    h.channel.close();  // close mid-flight: the settle is still in flight
    const r3b = await h.promise;
    check(
      'T3b channel closed while promise settle in flight -- clean exit, exact value',
      r3b && Array.isArray(r3b.bytes) &&
        r3b.bytes.join(',') === expectedA.join(','),
      JSON.stringify(r3b)
    );
  }

  // T4p: Promise.all of two reads inside a conduit body -- both exact.
  {
    const h = g.spawn(
      async function allBody(faPath, fbPath) {
        const fs = require('fs');
        const both = await Promise.all([
          fs.promises.readFile(faPath),
          fs.promises.readFile(fbPath),
        ]);
        return { a: Array.from(both[0]), b: Array.from(both[1]) };
      },
      [fa, fb],
      {}
    );
    const r4p = await h.promise;
    h.channel.close();
    check(
      'T4p Promise.all([readFile(a), readFile(b)]) in a conduit body -- both exact',
      r4p && Array.isArray(r4p.a) && Array.isArray(r4p.b) &&
        r4p.a.join(',') === expectedA.join(',') &&
        r4p.b.join(',') === expectedB.join(','),
      JSON.stringify(r4p)
    );
  }

  // T5p: GC pressure inside a conduit body -- issue the promise call,
  // synchronously allocate ~50k objects/arrays between issue and settle, then
  // await: the worker-local resolver Persistent survives and delivery exact.
  {
    const h = g.spawn(
      async function gcBody(fbPath) {
        const fs = require('fs');
        const p = fs.promises.readFile(fbPath);
        let keep = null;
        for (let i = 0; i < 50000; i++) {
          const junk = { i, s: 'x'.repeat(16), a: [i, i + 1] };
          if ((i % 10000) === 0) keep = junk;
        }
        const buf = await p;
        return { bytes: Array.from(buf), keep: keep !== null };
      },
      [fb],
      {}
    );
    const r5p = await h.promise;
    h.channel.close();
    check(
      'T5p GC pressure between invoke and settle in a conduit body -- ' +
        'resolver survives, delivery exact',
      r5p && Array.isArray(r5p.bytes) &&
        r5p.bytes.join(',') === expectedB.join(',') &&
        r5p.keep === true,
      JSON.stringify(r5p)
    );
  }

  fs.rmSync(dir, { recursive: true, force: true });

  console.log('');
  const verdict =
    failures === 0 ? 'GT_GREEN_PROMISE_BRIDGE_OK' : 'GT_GREEN_PROMISE_BRIDGE_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_GREEN_PROMISE_BRIDGE_FAIL failures=' + (failures + 1));
  process.exit(1);
});