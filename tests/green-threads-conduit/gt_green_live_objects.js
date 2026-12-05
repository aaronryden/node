'use strict';
// =============================================================================
// Batch 5b gate: the green object bridge -- LIVE returns, factories, and
// callbacks-as-args on top of the B5a spine.
//
// B5b items proven here (ONE-SHOT drive shapes):
//   T1  zlib.gzip(buf, cb): a GREEN function passed as an RPC argument rides
//       the B5a handler-marker path -- the service post-binds the emb wrapper
//       (handler id only), the invoke helper calls zlib.gzip with it, and the
//       async completion (emb thread -- the pump owns uv_default_loop during
//       the one-shot drive) marshals (err, result) back through the green-
//       calls queue. The cb fires with err===null and the gzip output (magic
//       1f 8b). Callback-marshaling proof WITHOUT any network.
//   T1b zlib.gunzip(garbage, cb): the FAILURE leg of the same path -- the
//       Error object clones through the RPC serializer (V8 WriteJSError) and
//       the green cb receives a real Error (faithful rejection).
//   T2  fs.createReadStream(file) -> the factory result duck-types live
//       (callable 'on', several prototype levels up: ReadStream -> Readable
//       -> Stream -> EventEmitter) -> the service registers it and returns
//       the {kind:'instance'} descriptor -> the body gets a green proxy whose
//       captured method surface includes on/pause/resume/destroy. 'data'
//       events assemble the file content BYTE-EXACT + 'end'.
//   T3  fs.createReadStream(missing) -> the stream emits 'error' (ENOENT) ->
//       the Error rides the handler payload path -> the green await REJECTS
//       faithfully (instanceof Error, message preserved).
//   T4  two factories -> DISTINCT instances (distinct proxies); the same
//       instance delivered twice (pause() returns the stream -> registry
//       identity hit -> id-only marker) -> the IDENTICAL green proxy (worker-
//       local EmbRpcInstanceCache hit; res===res).
//   T4b nested instance inside an event payload: emit('stream', greenProxy)
//       -> post-bound real emb stream -> the synchronous wrapper re-enters
//       inside the emit round-trip -> the payload classifier registers-or-
//       finds (identity hit) -> the handler receives the SAME cached proxy.
//   T5  explicit backpressure: highWaterMark 64; the stream pauses at its 3rd
//       data event (a handler-invoked instance-call RPC -- rides the existing
//       service context); a SECOND stream created AFTER the pause is the
//       clock -- its 10 data events bound the pause window. If pause were a
//       no-op, the first stream (started earlier, same file) stays ahead and
//       races the clock (measured no-op baseline countAtResume=15). A WORKING
//       pause freezes s1 near the pause point: pause() is an async RPC, so a
//       few in-flight reads can complete before the service applies it (the
//       window count lands at 3..~4, never near the no-op 15). Asserted: count
//       frozen (<=8) across the window, then resume -> full 4096 bytes
//       byte-exact.
//
// Run standalone (wired into conduit_acceptance.sh):
//   GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_green_live_objects.js
//
// Watchdog: any wedge trips the 20s timer -> CHECK-FAIL watchdog-hang +
// GT_GREEN_LIVE_OBJECTS_FAIL + exit 3.
// Marker: GT_GREEN_LIVE_OBJECTS_OK / GT_GREEN_LIVE_OBJECTS_FAIL failures=N
// =============================================================================
process.env.GT_FORCE_GREEN_REQUIRE = '1';
const g = require('green_threads');
const fsMain = require('fs');
const osMain = require('os');
const pathMain = require('path');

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
  console.log('GT_GREEN_LIVE_OBJECTS_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

// Fixture: 4096 bytes, byte at position i = i & 15 (a deterministic pattern
// the green body re-derives per chunk for the byte-exact check). Written
// main-side (the gate process is a normal emb Node program) and unlinked at
// the end.
const FIXTURE = pathMain.join(
  osMain.tmpdir(),
  'gt_green_live_objects_' + process.pid + '.bin'
);
{
  const buf = Buffer.alloc(4096);
  for (let i = 0; i < 4096; i++) buf[i] = i & 15;
  fsMain.writeFileSync(FIXTURE, buf);
}

async function main() {
  // ===========================================================================
  // Body A -- T1/T1b/T2/T3/T4/T4b. ONE-SHOT spawn with a STRING positional
  // tail -- never end g.spawn args with a plain object or array (the
  // isConduitOptions trap silently switches to conduit mode).
  // ===========================================================================
  const rA = await g.spawn(
    async function liveObjectsBodyA(file, tag) {
      const fs = require('fs');
      const zlib = require('zlib');
      const EventEmitter = require('events');
      const out = {};

      // --- T1: zlib.gzip(buf, cb) -- green cb as arg, err+result -----------
      const data = new Uint8Array(64);
      for (let i = 0; i < 64; i++) data[i] = i & 0xff;
      const gz = await new Promise((resolve, reject) => {
        zlib.gzip(data, (err, res) => {
          if (err) reject(err);
          else resolve(res);
        });
      });
      out.t1IsUA = gz instanceof Uint8Array;
      out.t1Len = gz.length;
      out.t1Magic = gz[0] === 0x1f && gz[1] === 0x8b;

      // --- T1b: the failure leg -- Error marshaling --------------------------
      try {
        await new Promise((resolve, reject) => {
          zlib.gunzip(new Uint8Array([1, 2, 3]), (err, res) => {
            if (err) reject(err);
            else resolve(res);
          });
        });
        out.t1b = 'no-error?!';
      } catch (e) {
        out.t1bIsError = e instanceof Error;
        out.t1bMsg = String((e && e.message) || e);
      }

      // --- T2: factory -> live stream proxy; byte-exact assembly + end ------
      const s = fs.createReadStream(file, { highWaterMark: 64 });
      const chunks = [];
      let off = 0;
      let bad = 0;
      let ended = false;
      await new Promise((resolve, reject) => {
        s.on('data', (c) => {
          chunks.push(c);
          for (let j = 0; j < c.length; j++)
            if (c[j] !== ((off + j) & 15)) bad++;
          off += c.length;
        });
        s.on('end', () => { ended = true; resolve(); });
        s.on('error', reject);
      });
      out.t2Ended = ended;
      out.t2Bytes = off;
      out.t2Bad = bad;
      out.t2Chunks = chunks.length;

      // --- T3: missing file -> 'error' event -> faithful rejection ----------
      const missing = fs.createReadStream(file + '.missing-' + tag);
      try {
        await new Promise((resolve, reject) => {
          missing.on('data', () => {});
          missing.on('error', reject);
          missing.on('end', resolve);
        });
        out.t3 = 'no-error?!';
      } catch (e) {
        out.t3IsError = e instanceof Error;
        out.t3Msg = String((e && e.message) || e);
      }

      // --- T4: distinct factories + same-instance identity -------------------
      const p1 = fs.createReadStream(file, { highWaterMark: 64 });
      const p2 = fs.createReadStream(file, { highWaterMark: 64 });
      out.t4Distinct = p1 !== p2;
      // pause() returns the stream itself -> the service classifies the
      // result as a registry identity hit -> id-only marker -> the worker-
      // local cache resolves it to the SAME green proxy.
      const p1b = p1.pause();
      const p2b = p2.pause();
      out.t4Identity = p1b === p1 && p2b === p2 && p1b !== p2b;
      p1.destroy();
      p2.destroy();

      // --- T4b: nested instance inside an event payload ----------------------
      const ee = new EventEmitter();
      const s3 = fs.createReadStream(file, { highWaterMark: 64 });
      let got = null;
      let r4b;
      const sig4b = new Promise((res) => { r4b = res; });
      ee.on('stream', (obj) => { got = obj; r4b(); });
      // The green proxy argument rides the instance-marker path (post-bound
      // to the real emb stream); the synchronous emit wrapper then re-enters
      // inside the emit round-trip and the payload classifier hands the
      // handler the identity-hit marker -> the SAME cached proxy.
      ee.emit('stream', s3);
      await sig4b;
      out.t4bIdentity = got === s3;
      out.t4bHasOn = typeof got.on === 'function';
      s3.destroy();

      out.tag = tag;
      return out;
    },
    FIXTURE,
    'live-A'
  );

  console.log('-- Batch 5b: green live objects (one-shot A) --');
  if (process.env.GT_GATE_DEBUG) console.log('DEBUG-A ' + JSON.stringify(rA, null, 1));

  // T1
  check(
    'T1 zlib.gzip(buf, cb) -- green cb as arg; err===null + gzip magic result',
    rA && rA.t1IsUA === true && rA.t1Len > 0 && rA.t1Magic === true,
    rA ? JSON.stringify([rA.t1IsUA, rA.t1Len, rA.t1Magic]) : 'no-result'
  );

  // T1b
  check(
    'T1b zlib.gunzip(garbage, cb) -- Error marshaled faithfully across the ' +
      'boundary (instanceof Error + message)',
    rA && rA.t1bIsError === true && /header/.test(String(rA.t1bMsg)),
    rA ? JSON.stringify([rA.t1bIsError, rA.t1bMsg]) : 'no-result'
  );

  // T2
  check(
    'T2 fs.createReadStream -> live proxy; data events assemble the file ' +
      'BYTE-EXACT + end',
    rA && rA.t2Ended === true && rA.t2Bytes === 4096 && rA.t2Bad === 0 &&
      rA.t2Chunks >= 2,
    rA ? JSON.stringify([rA.t2Ended, rA.t2Bytes, rA.t2Bad, rA.t2Chunks])
       : 'no-result'
  );

  // T3
  check(
    'T3 createReadStream(missing) -> error event -> green catch (faithful ' +
      'ENOENT rejection)',
    rA && rA.t3IsError === true && /ENOENT/.test(String(rA.t3Msg)),
    rA ? JSON.stringify([rA.t3IsError, rA.t3Msg]) : 'no-result'
  );

  // T4
  check(
    'T4 two factories -> distinct instances; same instance twice (pause() ' +
      'return) -> identical proxy',
    rA && rA.t4Distinct === true && rA.t4Identity === true,
    rA ? JSON.stringify([rA.t4Distinct, rA.t4Identity]) : 'no-result'
  );

  // T4b
  check(
    'T4b nested instance in event payload -- handler receives the SAME cached ' +
      'proxy (identity + live method surface)',
    rA && rA.t4bIdentity === true && rA.t4bHasOn === true,
    rA ? JSON.stringify([rA.t4bIdentity, rA.t4bHasOn]) : 'no-result'
  );

  // ===========================================================================
  // Body B -- T5: explicit pause/resume backpressure. Isolated in its own
  // body so the pause-window timing has a clean event lane.
  // ===========================================================================
  const rB = await g.spawn(
    async function liveObjectsBodyB(file, tag) {
      const fs = require('fs');
      const out = {};

      const s1 = fs.createReadStream(file, { highWaterMark: 64 });
      let s1Count = 0;
      let off = 0;
      let bad = 0;
      let phase = 'flow';
      let pauseResolve;
      const pauseSig = new Promise((res) => { pauseResolve = res; });
      s1.on('data', (c) => {
        s1Count++;
        for (let j = 0; j < c.length; j++)
          if (c[j] !== ((off + j) & 15)) bad++;
        off += c.length;
        if (phase === 'flow' && s1Count === 3) {
          // Handler-invoked instance-call RPC: pause() blocks the drain until
          // the service applies it -- the pause is IN EFFECT before the
          // handler returns (and before pauseResolve).
          phase = 'paused';
          s1.pause();
          pauseResolve();
        }
      });
      let endResolve;
      const endSig = new Promise((res) => { endResolve = res; });
      s1.on('end', endResolve);
      s1.on('error', (e) => {
        out.t5Err = String((e && e.message) || e);
        endResolve();
      });

      await pauseSig; // s1 frozen on the emb side from here on

      // Clock: a SECOND stream created AFTER the pause. Its 10 data events
      // bound the pause window (see the header proof: a no-op pause leaves s1
      // ahead -> its 4th event lands before the clock's 10th under FIFO).
      const s2 = fs.createReadStream(file, { highWaterMark: 64 });
      let s2Count = 0;
      let resumeResolve;
      const resumeSig = new Promise((res) => { resumeResolve = res; });
      s2.on('data', () => {
        s2Count++;
        if (s2Count === 10 && phase === 'paused') {
          out.countAtResume = s1Count;
          phase = 'resumed';
          s1.resume();
          resumeResolve();
        }
      });
      s2.on('end', () => {});
      s2.on('error', () => {});

      await resumeSig;
      await endSig; // s1 flows to completion after the resume
      out.s1Count = s1Count;
      out.bytes = off;
      out.bad = bad;
      out.s2Count = s2Count;
      out.tag = tag;
      return out;
    },
    FIXTURE,
    'live-B'
  );

  console.log('-- Batch 5b: green live objects (one-shot B -- backpressure) --');
  if (process.env.GT_GATE_DEBUG) console.log('DEBUG-B ' + JSON.stringify(rB, null, 1));

  // T5
  // Freeze bound: pause() is an async instance-call RPC, so the emb stream can
  // complete a few in-flight reads between the handler's pause decision and the
  // service applying it (observed: +1 under a warm OS-cache in the two-body
  // gate; +0 isolated). A WORKING pause therefore freezes s1 at 3..~4, while a
  // NO-OP pause lets s1 (started 3 ahead, same file) race ahead of the clock --
  // measured no-op baseline countAtResume=15 (s1 >= s2Count+head-start). The
  // bound 8 tolerates the in-flight reads and still cleanly discriminates the
  // no-op case (15 > 8). Resume -> full 4096 bytes byte-exact (s1Count=64).
  check(
    'T5 pause/resume explicit backpressure -- count frozen near the pause ' +
      'point across the window, then full byte-exact delivery after resume',
    rB && !rB.t5Err && rB.countAtResume >= 3 && rB.countAtResume <= 8 &&
      rB.bytes === 4096 && rB.bad === 0 && rB.s1Count > 3,
    rB ? JSON.stringify([rB.t5Err, rB.countAtResume, rB.bytes, rB.bad,
                         rB.s1Count])
       : 'no-result'
  );

  console.log('');
  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  const verdict =
    failures === 0 ? 'GT_GREEN_LIVE_OBJECTS_OK' : 'GT_GREEN_LIVE_OBJECTS_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_GREEN_LIVE_OBJECTS_FAIL failures=' + (failures + 1));
  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  process.exit(1);
});