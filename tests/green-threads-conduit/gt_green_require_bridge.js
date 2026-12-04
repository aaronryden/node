'use strict';
// Lever-1 gate: require() inside a GREEN async spawn body, serviced by the
// pump-thread RPC bridge (GreenBridgeRequireRpc).
//
// The crash this replaces: a drive worker entering the embedding isolate
// directly (GreenBridgeRequireLegacy) while the pump thread concurrently owned
// emb -> shared thread_local_top_ corruption -> GetRootForNonJSReceiver FATAL.
// The RPC bridge keeps the worker OUT of emb entirely: module loads and method
// calls are serviced by the pump (the sole legitimate emb owner during the
// drive) and answered with neutral wire bytes; green proxies carry only a
// method_id integer (no emb persistent on the green heap).
//
// Run with:
//   GT_SHARED_HEAP=1 GT_FORCE_GREEN_REQUIRE=1 ./out/Release/node gt_green_require_bridge.js
//
// Proof points:
//   T1 realm proof        per-body async green ctx does NOT lift emb globals
//                         (typeof process === 'undefined') -> the body really
//                         ran green, not in the embedding realm.
//   T2 fs sync round-trip require('fs') writeFileSync/readFileSync/unlinkSync
//                         through the bridge (RPC per call).
//   T3 os values          require('os') platform/arch/tmpdir match the emb side.
//   T4 persistence        a park/resume AFTER require: the module proxies
//                         survive the drive handoff and keep working.
//   T5 GC pressure        50k allocations with the proxies reachable, then
//                         another RPC call -- proxies are plain data, so the
//                         legacy method_p GC-FATAL class cannot occur here.
//   T6 promise bridge      a Promise-returning method is BRIDGED (Batch 4 P1):
//                         fs.promises.stat of a missing path rejects with the
//                         real ENOENT message -- the RPC path served the call
//                         and the settle crossed the settled queue.
//   T7 construct dispatch (Batch 5a)  `new` on a bridged export -> a live
//                         instance proxy whose captured method surface
//                         answers with exact Node semantics.
//   T8 error marshaling   require() of a missing module marshals the loader's
//                         MODULE_NOT_FOUND message back to the body as a
//                         plain-string Error.
//   T9 buffer values      crypto.randomBytes(16) crosses back as a 16-byte
//                         typed array (structured-clone value path).
const g = require('green_threads');

// The RPC bridge only services require() on the async-drive path with the pump
// running. Without the lever-1 opt-in hatch, require-ing bodies route to the
// embedding realm (default shipping routing), so the gate self-skips: the
// acceptance suite runs in shipping configuration and this line is its evidence
// token (conduit_acceptance.sh matches GT_GREEN_REQUIRE_BRIDGE_(OK|SKIPPED)).
if (!process.env.GT_FORCE_GREEN_REQUIRE) {
  console.log('GT_GREEN_REQUIRE_BRIDGE_SKIPPED (re-run with GT_FORCE_GREEN_REQUIRE=1)');
  process.exit(0);
}

let failures = 0;
function check(name, ok) {
  if (ok) console.log('  ok  - ' + name);
  else { console.error('  FAIL-' + name); failures += 1; }
}

async function main() {
  // ONE-SHOT spawn (no trailing options object -> NOT conduit dispatch):
  // native.spawn -> RunTasks -> DriveGreenAsyncBodiesParallel -> pump + drive
  // workers -- the path where the RPC bridge services require() calls.
  // (Conduit mode (__drive_persist) resumes bodies on the main thread with no
  // pump; require() there still takes the legacy bridge -- a separate,
  // pre-existing gap tracked in the plan: the conduit path needs its own
  // service or routing in a later phase.)
  const promise = g.spawn(
    async function requireBody() {
      const out = {};

      // T1: realm proof -- the per-body async green ctx lifts NO emb globals.
      out.processType = typeof process;

      // T2/T3/T9: modules through the bridge.
      const os = require('os');
      const fs = require('fs');
      const crypto = require('crypto');
      out.platform = os.platform();
      out.arch = os.arch();
      out.tmpdirType = typeof os.tmpdir();
      const tmp =
        os.tmpdir() + '/gt_rpc_gate_' + Date.now() + '_' + Math.floor(Math.random() * 1e9);
      fs.writeFileSync(tmp, 'lever1-rpc-ok');
      out.roundTrip = fs.readFileSync(tmp, 'utf8');
      fs.unlinkSync(tmp);
      let statThrew = '';
      try { fs.statSync(tmp); } catch (e) { statThrew = String((e && e.message) || e); }
      out.statError = statThrew;
      const rnd = crypto.randomBytes(16);
      out.rndLen = rnd.byteLength;
      out.rndIsBytes = rnd instanceof Uint8Array;

      // T4: park/resume persistence -- await AFTER require, then re-use the
      // proxies (and a second require, served from the pump's module cache).
      await null;
      out.afterPark = fs.readFileSync.length > 0; // typeof check via truthiness of a fn ref
      out.afterParkIsFn = typeof fs.readFileSync === 'function';
      const fs2 = require('fs');
      out.cachedRequireIsFn = typeof fs2.writeFileSync === 'function';

      // T5: GC pressure with proxies reachable, then another RPC call.
      let keep = null;
      for (let i = 0; i < 50000; i++) {
        const junk = { i, s: 'x'.repeat(16), a: [i, i + 1] };
        if ((i % 10000) === 0) keep = junk;
      }
      out.postGc = fs.readFileSync.length >= 0;
      out.postGcRound = (function () {
        const p2 = os.tmpdir() + '/gt_rpc_gate2_' + Date.now();
        fs.writeFileSync(p2, 'gc-pressure');
        const back = fs.readFileSync(p2, 'utf8');
        fs.unlinkSync(p2);
        return back;
      })();
      out.keep = keep !== null;

      // T6: Promise result -> BRIDGED (Batch 4 P1 promise bridge): stat of a
      // missing path now rejects with the real ENOENT message marshaled back
      // through the settled queue -- the RPC path handled the call (the v1
      // "not bridged yet" error is gone; the RPC-path proof is T7's construct
      // dispatch, whose live instance only exists on the RPC path).
      try {
        await fs.promises.stat('/definitely/missing/xyz');
        out.promiseErr = '<resolved?!>';
      } catch (e) {
        out.promiseErr = String((e && e.message) || e);
      }

      // T7: construct dispatch (Batch 5a). Node's `events` module exports the
      // EventEmitter constructor AS the module itself (module.exports =
      // EventEmitter), and v1 function-module descriptors carry no properties
      // -- so construct the export directly. The old v1 TypeError guard is
      // now a real construct dispatch: the result is a live green proxy whose
      // captured method surface answers with exact Node semantics.
      try {
        const EE = require('events');
        const inst = new EE();
        out.ctorType = typeof inst;
        out.ctorLc0 = inst.listenerCount('t7-no-such-listener');
        inst.on('t7evt', () => {});
        out.ctorLc1 = inst.listenerCount('t7evt');
      } catch (e) {
        out.ctorErr = String((e && e.message) || e);
      }

      // T8: missing module -> loader error marshaled back as a string Error.
      try {
        require('gt_no_such_module_xyz');
        out.missingErr = '<loaded?!>';
      } catch (e) {
        out.missingErr = String((e && e.message) || e);
      }

      return out;
    }
  );

  console.log('-- Lever-1 green require RPC bridge --');
  const r = await promise;
  if (process.env.GT_GATE_DEBUG) console.log('DEBUG-R ' + JSON.stringify(r, null, 1));
  check('T1 realm proof (process undefined in green body)', r && r.processType === 'undefined');
  check('T2 fs.writeFileSync/readFileSync round-trip', r && r.roundTrip === 'lever1-rpc-ok');
  check('T2 statSync after unlink surfaces ENOENT', r && /ENOENT/.test(r.statError));
  check(
    'T3 os.platform/os.arch match the embedding side',
    r && r.platform === process.platform && r.arch === process.arch && r.tmpdirType === 'string'
  );
  check(
    'T4 proxies survive park/resume (re-use + cached re-require)',
    r && r.afterParkIsFn === true && r.cachedRequireIsFn === true
  );
  check(
    'T5 GC pressure with reachable proxies, then RPC still works',
    r && r.postGcRound === 'gc-pressure' && r.keep === true
  );
  check(
    'T6 Promise result bridged -> rejection marshals ENOENT (Batch 4 P1)',
    r && /ENOENT/.test(r.promiseErr)
  );
  check(
    'T7 `new` on a bridged export -> live instance proxy (Batch 5a construct ' +
      'dispatch; exact listenerCount semantics)',
    r && r.ctorType === 'object' && r.ctorLc0 === 0 && r.ctorLc1 === 1
  );
  check(
    'T8 missing module error marshaled back',
    r && /Cannot find module/.test(r.missingErr) && /gt_no_such_module_xyz/.test(r.missingErr)
  );
  check(
    'T9 crypto.randomBytes(16) crosses as a 16-byte typed array',
    r && r.rndLen === 16 && r.rndIsBytes === true
  );

  console.log('');
  const verdict = failures === 0 ? 'GT_GREEN_REQUIRE_BRIDGE_OK' : 'GT_GREEN_REQUIRE_BRIDGE_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

// Watchdog: a hung RPC/body must fail loudly, not wedge the gate.
const t = setTimeout(() => {
  console.error('GT_GREEN_REQUIRE_BRIDGE_HANG');
  process.exit(1);
}, 20000);
t.unref?.();

main().catch((e) => {
  console.error('GT_GREEN_REQUIRE_BRIDGE_CRASH', (e && (e.stack || e)) || e);
  process.exit(1);
});