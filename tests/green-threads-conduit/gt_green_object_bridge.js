'use strict';
// =============================================================================
// Batch 5a gate: the green object bridge -- construct dispatch, emb instance
// registry, green proxies, handler marshaling, and the green-calls queue.
//
// A green body constructs a real emb object (`new events.EventEmitter()`):
// the trampoline stamps is_construct, the service side runs the compiled
// Reflect.construct helper and ALWAYS registers the result as a live instance
// (object registry, method surface captured once), and the worker builds a
// green PROXY (internal-field object, field[0] = instance id in an External --
// no emb handle ever crosses) with one FunctionTemplate per captured method
// name (a slot id in an External indexes the worker-local instance method
// table). Method calls ride kInstanceCall RPCs; green functions passed as RPC
// args become HANDLER MARKERS: the service post-binds an emb wrapper Function
// carrying ONLY the handler id, and when the emb event fires (re-entrantly
// inside the service drain for a synchronous emit, or later on an emb-owner
// thread) the wrapper serializes the event args on emb and queues a work
// entry on the green-calls queue; the owning drive worker drains it (one-shot:
// run_partition, after bridges before the checkpoint; persist:
// PersistentDriveSetPass, after in_msgs before outbound), deserializes in the
// handler's own body ctx and invokes the green fn.
//
// Run standalone (wired into conduit_acceptance.sh):
//   GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_green_object_bridge.js
//
// Proof points (ONE-SHOT drive shapes):
//   T1 new EventEmitter() -> on('x', h) / emit('x', {value}) round-trip: the
//      handler is invoked with the exact payload; the body awaits the
//      handler's signal (delivery precedes the resume checkpoint).
//   T2 off() stops delivery (the post-off emit returns false per Node
//      semantics; a second guaranteed event signal yields one more drain
//      iteration -- a wrongly-queued entry would be delivered FIFO before the
//      resume and the count check catches it).
//   T3 multiple handlers on one event: BOTH fire (two wrapper entries, FIFO
//      drain, both increments land before the combined signal resolves).
//   T4 construct a non-class -> honest error whose message carries the
//      natural "is not a constructor" text (the envelope carries the
//      message; the green side throws a plain Error -- the honest error
//      shape of the RPC surface). TARGET NOTE: the design doc named
//      require('os').platform, but os.platform IS constructible -- a plain
//      function declaration has [[Construct]], and `new os.platform()`
//      returns {} in REAL Node too (the primitive return is discarded by the
//      construct machinery; verified against system node). The gate uses
//      os.totalmem instead -- genuinely non-constructible ("is not a
//      constructor") -- so the assertion is honest about V8 semantics.
//   T5 emit with an emb-uncloneable payload -> serialize_error delivered as a
//      real Error to the handler (never a silent drop, R8). PAYLOAD USED: a
//      GREEN function passed as the emit payload -- the worker-side classifier
//      registers it as a handler marker, the service post-binds it to an emb
//      wrapper Function, and the listener wrapper's emb-side serialization of
//      that function fails (emb functions are not cloneable) -> the honest
//      serialize_error path.
//   T6 body settles with a queued green-calls entry (fire-and-forget emit on
//      the body's LAST turn -- the wrapper fires re-entrantly inside the emit
//      round-trip, so the entry is queued before the settle): the settle drop
//      removes the handler registration, the entry is a dead-id drop -- freed
//      at the next drain or by the RunTasks-level drive-end drain. Clean
//      exit, no crash/UAF (the gate completing IS the assertion; the 20s
//      watchdog covers a wedge).
//   T7 instance method with args + return classification: EventEmitter.emit
//      returns a BOOLEAN (true while the event has listeners) -- the envelope
//      delivers the plain value (no instance marker, no promise-pending);
//      listenerCount('x') delivers the exact number. Asserted per Node
//      semantics: emit WITH a listener returns true, AFTER off() returns
//      false.
//   T8 proxy identity + chainability: on() returns the emitter -> the result
//      re-classifies as a registry-known instance marker (id only) -> the
//      worker-local cache resolves it to the SAME green proxy (=== identity);
//      repeated emits through the returned reference reuse the same proxy.
//
// Persist/conduit shape (exercises the PersistentDriveSetPass green-calls
// drain, the settle-capture handler drop, the worker-loop reclaim sweep and
// the persist park-predicate clause):
//   T1p conduit body: construct + on/emit round-trip + a second emit; the
//      handler delivery rides the pass drain (fixed per-pass order: reads ->
//      inbound -> bridges -> in_msgs -> GREEN_CALLS -> outbound ->
//      checkpoint); the body resumes with the exact value and the set closes
//      cleanly.
//
// Watchdog: any wedge trips the 20s timer -> CHECK-FAIL watchdog-hang +
// GT_GREEN_OBJECT_BRIDGE_FAIL + exit 3.
// Marker: GT_GREEN_OBJECT_BRIDGE_OK / GT_GREEN_OBJECT_BRIDGE_FAIL failures=N
// =============================================================================
process.env.GT_FORCE_GREEN_REQUIRE = '1';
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
  console.log('GT_GREEN_OBJECT_BRIDGE_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

async function main() {
  // ===========================================================================
  // Body A -- one-shot drive shapes T1/T2/T3/T4/T5/T7/T8. ONE-SHOT spawn with
  // a STRING positional tail -- never end g.spawn args with a plain object or
  // array (the isConduitOptions trap silently switches to conduit mode).
  // ===========================================================================
  const rA = await g.spawn(
    async function objectBridgeBody(tag) {
      // require('events') exports the EventEmitter CLASS itself (Node's
      // module shape: module.exports = EventEmitter, with a self-reference
      // .EventEmitter) -- the bridge describes a function-valued module as
      // {kind:'fn'}, so the green side gets the constructor proxy DIRECTLY
      // (no .EventEmitter property to destructure off it).
      const EventEmitter = require('events');
      const os = require('os');
      const out = {};

      // --- T1 + T7: construct, on/emit round-trip, emit's boolean return -----
      const ee = new EventEmitter();
      let t1Value = null;
      let t1Resolve;
      const t1Sig = new Promise((res) => { t1Resolve = res; });
      ee.on('x', (v) => { t1Value = v; t1Resolve(); });
      // T7: Node semantics -- emit returns true while the event has listeners.
      out.t7emitRet = ee.emit('x', { value: 42 });
      await t1Sig;
      out.t1 = t1Value;
      // T7: a numeric-returning instance method with an argument.
      out.t7lc = ee.listenerCount('x');

      // --- T2: off() stops delivery ------------------------------------------
      let t2Count = 0;
      let t2Resolve1;
      const t2Sig1 = new Promise((res) => { t2Resolve1 = res; });
      const h2 = () => { t2Count++; t2Resolve1(); };
      ee.on('y', h2);
      ee.emit('y', 1);
      await t2Sig1;                 // delivery #1 landed
      ee.off('y', h2);
      // T7: Node semantics -- emit with NO listeners returns false.
      out.t2emitRetNoListener = ee.emit('y', 2);
      // Yield: a guaranteed second event signal parks the body for one more
      // drain iteration. The green-calls queue is FIFO: if off() were broken,
      // the stray 'y' entry (queued during the emit round-trip above) would
      // be delivered BEFORE this signal's entry, so the count is exact at the
      // resume checkpoint.
      let t2Resolve2;
      const t2Sig2 = new Promise((res) => { t2Resolve2 = res; });
      ee.on('z', () => { t2Resolve2(); });
      ee.emit('z', 1);
      await t2Sig2;
      out.t2Count = t2Count;        // must still be 1

      // --- T3: multiple handlers both fire ------------------------------------
      const ee3 = new EventEmitter();
      let c3a = 0;
      let c3b = 0;
      let r3;
      const s3 = new Promise((res) => { r3 = res; });
      ee3.on('m', () => { c3a++; if (c3a + c3b === 2) r3(); });
      ee3.on('m', () => { c3b++; if (c3a + c3b === 2) r3(); });
      ee3.emit('m', { n: 3 });
      await s3;                     // watchdog covers a single-fire regression
      out.t3 = [c3a, c3b];

      // --- T4: construct a non-class -> honest error ---------------------------
      // os.totalmem is genuinely non-constructible (os.platform is NOT -- a
      // plain function has [[Construct]]; `new os.platform()` returns {} in
      // real Node too, see the header note).
      try {
        const bad = new os.totalmem();
        out.t4 = '<constructed?!>';
        out.t4bad = bad !== null;
      } catch (e) {
        out.t4 = String((e && e.message) || e);
        out.t4IsError = e instanceof Error;
      }

      // --- T5: emb-uncloneable payload -> serialize_error as Error ------------
      // Payload: a GREEN function. The worker classifier registers it as a
      // handler marker; the service post-binds it to an emb wrapper Function;
      // the LISTENER wrapper then serializes that function on emb -- emb
      // functions are not cloneable -> the honest serialize_error work entry
      // -> the listener handler receives a real Error (never a silent drop).
      const ee5 = new EventEmitter();
      let t5Arg = null;
      let r5;
      const s5 = new Promise((res) => { r5 = res; });
      ee5.on('bad', (arg) => { t5Arg = arg; r5(); });
      const payloadFn = function innerPayload() { return 1; };
      ee5.emit('bad', payloadFn);
      await s5;
      out.t5IsError = t5Arg instanceof Error;
      out.t5Msg = String((t5Arg && t5Arg.message) || t5Arg);

      // --- T8: proxy identity + chainability -----------------------------------
      const ee8 = new EventEmitter();
      const p1 = ee8.on('c', () => {});
      out.t8onReturnsProxy = p1 === ee8;
      const p2 = ee8.on('c', () => {});
      out.t8repeatIdentity = p2 === ee8 && p1 === p2;
      // Repeated emits through the returned reference reuse the same proxy.
      out.t8emitViaProxy = p1.emit('c', 1);
      out.t8emitViaOriginal = ee8.emit('c', 2);

      out.tag = tag;
      return out;
    },
    'object-bridge-A'
  );

  console.log('-- Batch 5a: green object bridge (one-shot) --');
  if (process.env.GT_GATE_DEBUG) console.log('DEBUG-A ' + JSON.stringify(rA, null, 1));

  // T1
  check(
    'T1 new EventEmitter() + on/emit round-trip -- handler got the exact payload',
    rA && rA.t1 && rA.t1.value === 42 && rA.tag === 'object-bridge-A',
    rA ? JSON.stringify(rA.t1) : 'no-result'
  );

  // T2
  check(
    'T2 off() stops delivery -- handler ran exactly once across two emits',
    rA && rA.t2Count === 1,
    rA ? 'count=' + rA.t2Count : 'no-result'
  );

  // T3
  check(
    'T3 multiple handlers on one event -- BOTH fired',
    rA && Array.isArray(rA.t3) && rA.t3[0] === 1 && rA.t3[1] === 1,
    rA ? JSON.stringify(rA.t3) : 'no-result'
  );

  // T4
  check(
    'T4 construct a non-class (os.totalmem) -- honest is-not-a-constructor error',
    rA && rA.t4IsError === true && /is not a constructor/.test(rA.t4),
    rA ? String(rA.t4) : 'no-result'
  );

  // T5
  check(
    'T5 emb-uncloneable emit payload -- serialize_error delivered as Error ' +
      '(green fn payload -> emb wrapper fn -> uncloneable)',
    rA && rA.t5IsError === true && /not cloneable/.test(rA.t5Msg),
    rA ? String(rA.t5Msg) : 'no-result'
  );

  // T7
  check(
    'T7 instance method returns classify honestly -- emit true with listener, ' +
      'false after off(), listenerCount exact',
    rA && rA.t7emitRet === true && rA.t2emitRetNoListener === false &&
      rA.t7lc === 1,
    rA ? JSON.stringify([rA.t7emitRet, rA.t2emitRetNoListener, rA.t7lc])
       : 'no-result'
  );

  // T8
  check(
    'T8 proxy identity + chainability -- on() returns the SAME proxy; repeated ' +
      'emits reuse it',
    rA && rA.t8onReturnsProxy === true && rA.t8repeatIdentity === true &&
      rA.t8emitViaProxy === true && rA.t8emitViaOriginal === true,
    rA ? JSON.stringify([rA.t8onReturnsProxy, rA.t8repeatIdentity,
                         rA.t8emitViaProxy, rA.t8emitViaOriginal])
       : 'no-result'
  );

  // ===========================================================================
  // Body B -- T6: the body settles with a queued green-calls entry. The emit
  // is the body's LAST action: the wrapper fires re-entrantly inside the emit
  // round-trip (entry queued BEFORE the settle), the settle drop removes the
  // handler registration, and the queued entry is a dead-id drop -- freed at
  // the next drain or by the RunTasks-level drive-end drain. Clean exit, no
  // crash/UAF: this spawn resolving + the gate reaching its verdict IS the
  // assertion (the watchdog covers a wedge).
  // ===========================================================================
  const rB = await g.spawn(
    async function lateEmitBody(tag) {
      // require('events') exports the EventEmitter CLASS itself (Node's
      // module shape: module.exports = EventEmitter, with a self-reference
      // .EventEmitter) -- the bridge describes a function-valued module as
      // {kind:'fn'}, so the green side gets the constructor proxy DIRECTLY
      // (no .EventEmitter property to destructure off it).
      const EventEmitter = require('events');
      const ee = new EventEmitter();
      ee.on('late', () => {});
      const ret = ee.emit('late', { late: 1 });
      // No await after the emit: the body settles on this very turn with the
      // work entry queued. Delivery can only arrive after the settle.
      return { ret, tag };
    },
    'late-emit-B'
  );
  check(
    'T6 body settles with a queued green-calls entry -- dead-id drop, clean ' +
      'exit (no crash/UAF)',
    rB && rB.ret === true && rB.tag === 'late-emit-B',
    rB ? JSON.stringify(rB) : 'no-result'
  );

  // ===========================================================================
  // Body C -- persist/conduit shape (T1p): the conduit body rides the global
  // persistent-drive worker; its handler delivery runs in the
  // PersistentDriveSetPass green-calls drain (fixed order: reads -> inbound ->
  // bridges -> in_msgs -> GREEN_CALLS -> outbound -> checkpoint), the settle
  // drops the handler registrations at settle-capture, and the worker-loop
  // reclaim sweep + persist park-predicate clause cover the rest.
  // ===========================================================================
  console.log('-- Batch 5a: green object bridge (persist/conduit) --');
  {
    const h = g.spawn(
      async function persistObjectBody(tag, conn) {
        // require('events') exports the EventEmitter CLASS itself (Node's
      // module shape: module.exports = EventEmitter, with a self-reference
      // .EventEmitter) -- the bridge describes a function-valued module as
      // {kind:'fn'}, so the green side gets the constructor proxy DIRECTLY
      // (no .EventEmitter property to destructure off it).
      const EventEmitter = require('events');
        const ee = new EventEmitter();
        let val = null;
        let r;
        const sig = new Promise((res) => { r = res; });
        ee.on('x', (v) => { val = v; r(); });
        ee.emit('x', { value: 7 });
        await sig;
        // A second round-trip through the same proxy after the first delivery
        // (the pass drain runs again; the handler registration is still live
        // until the body settles).
        const ret = ee.emit('x', { value: 8 });
        return { val, ret, tag };
      },
      ['persist-C'],
      {}
    );
    const rC = await h.promise;
    h.channel.close();
    if (process.env.GT_GATE_DEBUG) console.log('DEBUG-C ' + JSON.stringify(rC, null, 1));
    check(
      'T1p conduit body: construct + on/emit round-trip via the pass drain -- ' +
        'exact value, emit boolean, clean set close',
      rC && rC.val && rC.val.value === 7 && rC.ret === true &&
        rC.tag === 'persist-C',
      rC ? JSON.stringify(rC) : 'no-result'
    );
  }

  console.log('');
  const verdict =
    failures === 0 ? 'GT_GREEN_OBJECT_BRIDGE_OK' : 'GT_GREEN_OBJECT_BRIDGE_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_GREEN_OBJECT_BRIDGE_FAIL failures=' + (failures + 1));
  process.exit(1);
});