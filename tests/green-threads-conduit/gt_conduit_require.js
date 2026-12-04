'use strict';
// =============================================================================
// Permanent regression gate: require() inside CONDUIT bodies (Batch 3 of
// plans/conduit-pump-worker-unification-plan.md).
//
// Before Batch 3 a conduit (__drive_persist) body had NO pump: its require()
// fell back to GreenBridgeLegacy, a drive worker entering the embedding
// isolate directly -> the GetRootForNonJSReceiver FATAL. Batch 3 arms a
// detached-mode RPC service: g_emb_rpc_service_active is the union of
// (one-shot pump running) OR (>=1 persistent set live), and an UNREF'd
// uv_async on uv_default_loop services the queue ON THE MAIN THREAD while
// sets are live. Conduit bodies bypass source detection (greenConduitBody
// sets no __gtOriginalSource) -> stay green -> ride the RPC path, no hatch
// needed for them.
//
// Shapes covered:
//   fs/os RPC    conduit body requires fs + os with NO hatch (detached-mode
//                main-thread service; no pump exists for persist bodies),
//                plus the realm proof (typeof process === 'undefined') and
//                the RPC-path proof (a Promise-returning method on a
//                persistent body is BRIDGED through the detached-mode service
//                -- Batch 4 P2: fs.promises.stat resolves with the stat
//                values instead of the pre-P2 honest error; that path exists
//                ONLY on the RPC surface, while a ONE-SHOT body's promise
//                call is BRIDGED the same way)
//   stream       body conn.write -> bound PassThrough res; main channel.feed
//                -> parked conn.read resolves on the worker (full duplex
//                round-trip through the endpoint)
//   resume-rpc   RPC #1 -> park on conn.read -> feed -> resume -> RPC #2
//                (module cache hit) -- the resume-time service path
//   concurrency  a conduit set stays LIVE across a TRULY CONCURRENT one-shot
//                drive: the conduit body's resume races the drive window. The
//                handle-scope window handshake in src/green_threads.cc
//                (GreenHandleWindowOpen/GreenHandleWindowClosePasses +
//                GreenWindowPassGuard) makes the RunTasks/M2Probe flag window
//                and persistent passes mutually exclusive -- a pass in flight
//                at window open is drained (its RPCs serviced by main
//                re-entrantly), a pass starting while the window is open
//                defers until it closes -- so the resume deserializes with the
//                per-worker flag OFF and delivery is exact. Before the fix
//                this shape FATALed deterministically ("Cannot create a handle
//                without a HandleScope"). Keeps the §7-risk-1 coverage: the
//                one-shot PUMP and the main detached cb coexist as service
//                contexts in one process (g_emb_rpc_service_mtx serializes).
//   hazard-5     a sync one-shot body requiring while a conduit set is live
//                (driven through __m2_probe -- the JS-reachable no-pump
//                surface; GreenThreadPool workers carry the same guard) fails
//                honestly with the "no embedding service thread" error: the
//                RPC path there would enqueue with no servicer (main blocked,
//                detached cb cannot fire, no pump) and hang, and legacy emb
//                entry from a green-armed worker FATALs (the pre-existing
//                GetRootForNonJSReceiver class, reproduced even with the
//                service flag false). See the WINDOW NOTE in block 4.
//
// Hatch: the lever-1 opt-in is set via process.env HERE, before any spawn --
// BodyNeedsEmbeddingRealm reads getenv("GT_FORCE_GREEN_REQUIRE") at every
// call, so the assignment routes the ONE-SHOT body green (RPC via pump)
// instead of the embedding realm. The hatch is process-wide and harmless to
// the conduit bodies (they stay green regardless). The acceptance suite
// itself stays hatch-free: each harness process gets its own env.
//
// Watchdog: any wedge (lost wake, service deadlock) trips the 20s timer ->
// FAIL + exit 3, so run_one fails on regression. Explicit process.exit in
// .then/.catch so trailing open arms can never block exit.
// Marker: GT_CONDUIT_REQUIRE_OK / GT_CONDUIT_REQUIRE_FAIL
// =============================================================================
process.env.GT_FORCE_GREEN_REQUIRE = '1';
// The hazard-5 block drives a SYNC require body through __m2_probe: skip the
// main-thread warmup, which would run the body on main (where require() hits
// the "require during prime" guard AND burns the one-shot body claim, so the
// worker would never run it) -- the no-servicer guard only exists on the
// workers.
process.env.GT_M2_WARMUP = '1';

const g = require('green_threads');
const fs = require('fs');
const os = require('os');
const { PassThrough } = require('stream');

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
  console.log(`GT_CONDUIT_REQUIRE_FAIL failures=${failures + 1}`);
  process.exit(3);
}, 20000);
watchdog.unref();

function tick(n = 4) {
  return new Promise((r) => setImmediate(() => setImmediate(r)));
}

// Bounded poll for an event-driven delivery (outbound relay onto res runs on
// main-loop arm cbs; the exact tick count is not observable from the body).
async function waitFor(fn, ms = 2000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (fn()) return true;
    await tick(2);
  }
  return fn();
}

const TEXT = 'conduit-rpc-ok';
const textFile = os.tmpdir() + '/gt_conduit_require_' + process.pid;
fs.writeFileSync(textFile, TEXT);

async function main() {
  // fs/os RPC through the detached-mode service (no pump for persist bodies).
  {
    const h = g.spawn(async function fsOsBody(path) {
      // greenConduitBody injected the leading await: this code runs on the
      // persistent worker's FIRST resume -- the detached-mode service path.
      const fs = require('fs');
      const os = require('os');
      const out = { processType: typeof process };
      out.roundTrip = fs.readFileSync(path, 'utf8');
      out.host = os.hostname();
      out.platform = os.platform();
      // RPC-path proof (Batch 4 P2): a Promise-returning method on a
      // PERSISTENT body is BRIDGED through the detached-mode service --
      // fs.promises.stat of the existing file resolves with the stat values
      // (the wire carries the Stats object's own enumerable properties).
      // Before P2 this call threw the honest P1 error ("promise bridging for
      // persist bodies lands in P2"); the RPC surface is still the only place
      // this happens (the legacy bridge never runs under the hatch).
      const st = await fs.promises.stat(path);
      out.statSize = st && st.size;
      out.statMode = st && st.mode;
      return out;
    }, [textFile], {});
    const r = await h.promise;
    check('realm-proof-process-undefined', r && r.processType === 'undefined',
      JSON.stringify(r && r.processType));
    check('fs-roundtrip-via-detached-rpc', r && r.roundTrip === TEXT,
      JSON.stringify(r && r.roundTrip));
    check('os-values-match-embedding-side',
      r && r.host === os.hostname() && r.platform === process.platform,
      JSON.stringify(r && { host: r.host, platform: r.platform }));
    const expectStat = fs.statSync(textFile);
    check('promise-result-persist-bridged-rpc-proof',
      r && r.statSize === expectStat.size && r.statMode === expectStat.mode,
      JSON.stringify(r && { size: r.statSize, mode: r.statMode }));
    h.channel.close();
  }

  // Full duplex stream round-trip through the endpoint: body conn.write ->
  // bound PassThrough res; main channel.feed -> parked conn.read.
  {
    const sink = new PassThrough();
    const chunks = [];
    sink.on('data', (c) => chunks.push(c.toString()));
    const h = g.spawn(async function streamBody(tag, conn) {
      const os = require('os');
      conn.write('body->res:' + tag);
      const echoed = await conn.read();
      return { host: os.hostname(), echoed };
    }, ['t1'], { res: sink });
    await tick();
    h.channel.feed('feed->body');
    const r = await h.promise;
    const delivered = await waitFor(() => chunks.join('') === 'body->res:t1');
    check('stream-write-to-res', delivered, JSON.stringify(chunks));
    check('stream-feed-to-parked-read',
      r && r.echoed === 'feed->body' && r.host === os.hostname(),
      JSON.stringify(r));
    h.channel.close();
  }

  // Resume-time service: RPC #1 -> park on conn.read -> feed -> resume ->
  // RPC #2 (module cache hit) + a third require after the second park.
  {
    const h = g.spawn(async function resumeRpcBody(path, conn) {
      const fs = require('fs');
      const before = fs.readFileSync(path, 'utf8');
      const chunk = await conn.read();
      const fs2 = require('fs');
      // Module-cache-hit proof: the SECOND require('fs') returns the working
      // module (readFileSync is a function). Probe with typeof, NOT .length --
      // Function.length is the pre-default parameter count and is 0 for
      // readFileSync, so the arity probe false-negatives a correct cache hit.
      const after = typeof fs2.readFileSync === 'function';
      await conn.write('body-done');
      return { before, chunk, after };
    }, [textFile], {});
    await tick();
    h.channel.feed('park-feed');
    const r = await h.promise;
    check('resume-time-rpc-and-cache',
      r && r.before === TEXT && r.chunk === 'park-feed' && r.after === true,
      JSON.stringify(r));
    h.channel.close();
  }

  // Concurrency (plan §7 risk 1 + the Batch 3 window-handshake fix): a
  // conduit set stays LIVE across a TRULY CONCURRENT one-shot drive. Before
  // the fix this shape FATALed deterministically (4/4, exit 133): RunTasks
  // flips the isolate-GLOBAL per-worker handle-scope flag
  // (SetIsolateHandleScopePerWorker true @drive-start / false @join) while the
  // persistent worker runs green JS on the SAME shared green isolate, and a
  // mid-pass flip re-routes Isolate::handle_scope_data() from the shared
  // cursor to the worker's sealed per-worker HandleScopeImplementer ->
  // HandleScope::Extend's ApiCheck (level == sealed_level) fires -> "Cannot
  // create a handle without a HandleScope" FATAL inside
  // ValueDeserializer::ReadValue (crash stack: PersistentDriveWorkerMain ->
  // microtask resume -> GreenBridgeRequire -> ConduitDeserializeMsg). The fix
  // (GreenHandleWindowOpen/ClosePasses + GreenWindowPassGuard in
  // src/green_threads.cc) makes window and passes mutually exclusive: a pass
  // in flight at window open is DRAINED (its RPCs serviced by main
  // re-entrantly -- main is the only thread that can own emb there), a pass
  // starting while the window is open DEFERS until it closes -- so the resume
  // RPC always deserializes with the flag OFF. The block still validates
  // §7-risk-1: the persist set, the one-shot PUMP and the main detached cb
  // coexist as service contexts and g_emb_rpc_service_mtx serializes them.
  //
  // WINDOW NOTE (read before "optimizing" the ordering): the feed is posted
  // in the SAME turn as the drive start ON PURPOSE. The wake cb cannot fire
  // while main is blocked in RunTasks, so the conduit resume lands either
  // mid-window (drained by the handshake) or right after the close broadcast
  // (deferred) -- both interleavings are correct by construction, and tick()
  // is deliberately NOT a barrier (worker wake latency > tick is exactly what
  // used to put the first pass inside the window). The watchdog covers a
  // regression to hang.
  {
    const h = g.spawn(async function interfereBody(conn) {
      const os = require('os');
      const host1 = os.hostname();       // first-pass RPC -- races the window
      const chunk = await conn.read();    // parks ACROSS the one-shot drive
      const host2 = os.hostname();        // resume RPC -- serviced post-window
      // PERSISTENT body + Promise result -> BRIDGED (Batch 4 P2): the call
      // returns a green promise and does NOT throw, so promiseErr stays ''.
      // The body deliberately does NOT await it -- fire-and-forget across a
      // concurrent one-shot drive: the settle may land before or after the
      // set closes; either way the table entry and the queued slot are
      // reclaimed cleanly (settle-capture drop / dead-id drain free;
      // gt_green_promise_bridge.js T3b covers the close shape). An honest
      // error here would mean the bridge regressed to a throwing path.
      let promiseErr = '';
      try { require('fs').promises.stat(os.tmpdir()); }
      catch (e) { promiseErr = String((e && e.message) || e); }
      return { host1, host2, chunk, promiseErr };
    }, [], {});
    // Let the first pass get going (host1 RPC + park on conn.read), then post
    // the feed and start the drive in the SAME turn -- the conduit resume
    // races the window (see WINDOW NOTE).
    await tick();
    h.channel.feed('race-feed');
    // One-shot drive. Hatch -> green realm -> RPC via the PUMP. STRING tail
    // (never a plain object/array: isConduitOptions would switch it to
    // conduit mode -- lib/green_threads.js:117-119).
    const oneShot = await g.spawn(async function oneshotRequireBody(tag) {
      const os = require('os');
      // ONE-SHOT body + Promise result -> BRIDGED (Batch 4 P1): the service
      // attaches the settle reaction and the trampoline hands back a green
      // promise -- the call does NOT throw, so promiseErr stays '' (the
      // unawaited emb stat fulfills; the late settle is freed or dropped --
      // gt_green_promise_bridge.js T6 covers that shape). An honest error
      // here would mean the bridge regressed to the v1 path.
      let promiseErr = '';
      try { require('fs').promises.stat(os.tmpdir()); }
      catch (e) { promiseErr = String((e && e.message) || e); }
      return { host: os.hostname(), tag, promiseErr };
    }, 'tail');
    check('oneshot-rpc-via-pump',
      oneShot && oneShot.host === os.hostname() && oneShot.tag === 'tail' &&
      oneShot.promiseErr === '',
      JSON.stringify(oneShot));
    // The conduit resume completes once the window closes (drained or
    // deferred -- never mid-window); delivery must be exact. The persist
    // body's promise call is BRIDGED (Batch 4 P2) -- promiseErr stays ''
    // (the unawaited fire-and-forget bridge is reclaimed cleanly whether its
    // settle lands before or after the set closes).
    const cr = await h.promise;
    check('conduit-resume-rpc-truly-concurrent',
      cr && cr.host1 === os.hostname() && cr.host2 === os.hostname() &&
      cr.chunk === 'race-feed' && cr.promiseErr === '',
      JSON.stringify(cr));
    h.channel.close();
  }

  // Hazard-5 guard: a SYNC one-shot body requiring while a conduit set is
  // live must fail honestly and deterministically -- the RPC path there
  // enqueues with NO servicer (main is blocked in the drive, the detached cb
  // cannot fire, no pump exists for a sync pool) and would hang, and the
  // legacy emb entry is not a sound fallback from a green-armed worker
  // (GetRootForNonJSReceiver FATAL -- pre-existing, the class the RPC bridge
  // exists to avoid). The guard throws the no-service error instead: the body
  // catches it, so the probe completes with the honest message. __m2_probe is
  // the JS-reachable surface whose workers run one-shot bodies with no pump
  // (GreenThreadPool workers carry the same guard); GT_M2_WARMUP=1 (set at
  // the top) keeps the body off the main-thread warmup -- the guard lives on
  // the workers -- and n=1 avoids concurrent-compile concerns. The watchdog
  // covers a regression to hang.
  {
    // Keep a conduit set LIVE across the probe: persist_set_count > 0 makes
    // service_active true even though no pump exists for this drive.
    const h = g.spawn(async function liveSetBody(conn) {
      const chunk = await conn.read();
      return { chunk };
    }, [], {});
    await tick();
    const report = g.__m2_probe(1, function syncRequireBody() {
      try {
        require('os').hostname();
        return 'NO-ERROR';
      } catch (e) {
        return String((e && e.message) || e);
      }
    });
    check('sync-body-require-while-set-live-honest-error',
      report && report.all_ok === true &&
      Array.isArray(report.results) &&
      typeof report.results[0] === 'string' &&
      /no embedding service thread/.test(report.results[0]),
      JSON.stringify(report && report.results));
    h.channel.close();
  }

  fs.unlinkSync(textFile);
}

main().then(
  () => {
    clearTimeout(watchdog);
    console.log(`GT_CONDUIT_REQUIRE_${failures === 0 ? 'OK' : 'FAIL'} failures=${failures}`);
    process.exit(failures === 0 ? 0 : 1);
  },
  (e) => {
    clearTimeout(watchdog);
    console.error(`GT_CONDUIT_REQUIRE_FAIL failures=${failures + 1}`,
      e && e.stack ? e.stack : e);
    process.exit(1);
  },
);