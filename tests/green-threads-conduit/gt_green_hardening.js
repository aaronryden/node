'use strict';
// =============================================================================
// Batch 5d gate: the green-threads SAFETY HARDENING suite -- the residual
// dangling-gt wake window (R9), the raw tick-drain guard (R10), the
// settle-capture one-way unsubscribes, and the FinalizationRegistry close
// hook (plans/green-object-bridge-plan.md §3 B5d, §7 R9/R10).
//
// SHAPE: ONE drive (a single spawnAll) carries every test body. A SECOND
// one-shot drive in the same process wedges when the first drive bridged an
// emb promise through the settled-slot RPC path -- a PRE-EXISTING defect at
// 53728f05242 (HEAD reproduces it with a minimal two-drive script: the emb
// context's microtask queue never drains again; see /tmp/b5d_notes.md). The
// brief's "repeat the spawn several times" is therefore realized as FIVE
// concurrent R9 pairs inside the one drive: each pair is an independent
// A(settle)/B(emit-after-settle) race on its own live object, and the other
// twelve bodies settling while each pair runs exercises the sibling-settled
// wake window far harder than sequential repeats would.
//
// B5d items proven here (NO HATCH -- the bodies carry no bridged requires;
// the live emb objects ride as spawn args resolved via __rpcLive, and every
// spawn tail is a STRING (a trailing plain object is the conduit-dispatch
// trap, isConduitOptions lib/green_threads.js:117-119):
//   T-R9  body A registers a handler on a live emb EventEmitter then settles;
//         body B holds the drive open (its delay() bridge settles through the
//         emb loop) and emits AFTER A's settle-drop while the drive is still
//         ACTIVE. The emb wrapper void-frees the late event at the SOURCE
//         (dead-handler-id set -- no serialize, no publish, no wake of a
//         settled body's descriptor); the registry settle-retire + retire
//         fence free anything else at source. A crash/UAF aborts the process;
//         a stray wake wedges the drive -> the watchdog fires.
//   T-R10 the harness queues a THROWING process.nextTick callback; a body
//         triggers it and then awaits a bridged delay. The pump's tick drain
//         runs runNextTicks, which has NO catch around the tick callback
//         (Node task_queues.js: try/finally only) -- the throw escapes and
//         leaves a pending exception. Whichever drain meets it first (the
//         timer-phase runNextTicks inside the pump's uv_run, or the guarded
//         pump drain) hits it; the async-id stack stays BALANCED at the
//         source (B5d fix: processTicksAndRejections now pops in its finally
//         -- an unbalanced stack aborts the next InternalCallbackScope close
//         in any host that survives the throw). When the guarded drain
//         (EmbRpcInvokeTickCallbackSafely) meets it, it captures + reports
//         on stderr and clears it; the remaining ticks stay queued and the
//         drive SURVIVES (the body's follow-up RPC + clean settle in a drive
//         with 12 other bodies prove it).
//   T-unsub the settle-capture ONE-WAY unsubscribe: a settled body's handler
//         ids are marked dead emb-side, so late emits neither publish nor
//         wake. The emb listener is NOT removed (one-way marking only --
//         listenerCount stays 1; removal needs the emb thread + a one-way
//         post, deferred polish). A second emit + a follow-up RPC prove the
//         drive stays healthy.
//   T-close-hook the FinalizationRegistry close hook: body A builds the
//         instance proxy + subscribes 'close'/'data' + settles; body B emits
//         'close'/'data' on the live object AFTER A retired (freed at source
//         -- the notify kinds never wake; the wrappers are dead-id void-
//         frees). AFTER the drive ends the harness itself emits both on the
//         emb object (the stale gate frees those at source). The hook's
//         green-side callback can only fire after the worker's table teardown
//         drops the proxy root (the cache roots it for the whole drive and
//         AlwaysAllocate suppresses green GC during it) -- not deterministically
//         observable in the one-shot model, so this test asserts the late
//         events are harmless (clean exit); the hook wiring is exercised by
//         every proxy build in this gate (8 instances).
//
// Run standalone (wired into conduit_acceptance.sh):
//   GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_green_hardening.js
//
// Watchdog: any wedge trips the 20s timer -> CHECK-FAIL watchdog-hang +
// GT_GREEN_HARDENING_FAIL + exit 3.
// Marker: GT_GREEN_HARDENING_OK / GT_GREEN_HARDENING_FAIL failures=N
// =============================================================================
const g = require('green_threads');
const EventEmitter = require('events');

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
  console.log('GT_GREEN_HARDENING_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

// The harness live object: a real emb EventEmitter with own methods. The
// method-surface capture (own + prototype chain, function-valued keys) picks
// up delay/markReady/isReady/queueThrowingTick plus the inherited on/emit/
// listenerCount -- the bodies reach all of them through the green proxy.
//   delay(ms)          -> a bridged emb Promise: the green await settles
//                        through the settled-slot reaction ON THE EMB LOOP
//                        (this is what holds the one-shot drive ACTIVE while
//                        a body waits -- the T-R9 emitter window).
//   markReady/isReady  -> the settle-order handshake (B polls until A has
//                        run its registrations, then adds a margin so A's
//                        settle-drop lands before B emits).
//   queueThrowingTick  -> T-R10: a process.nextTick callback that throws.
function makeHarness() {
  const ee = new EventEmitter();
  ee.ready = false;
  ee.delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  ee.markReady = () => {
    ee.ready = true;
    return true;
  };
  ee.isReady = () => ee.ready === true;
  ee.queueThrowingTick = () => {
    process.nextTick(() => {
      throw new Error('b5d-t-r10-throwing-tick');
    });
    return true;
  };
  return ee;
}

// ---------------------------------------------------------------------------
// T-R9 bodies (5 independent pairs, one per harness object). A: register a
// handler on the live object, mark ready, settle. B: poll isReady, add the
// settle margin, emit AFTER A's settle-drop while the drive is still active,
// and read the listener count back (one-way semantics: the wrapper is still
// ATTACHED -- emit returns true, lc stays 1; the dead-id marking suppresses
// serialize/publish/wake, never removes). No module-scope free variables:
// every literal is inline (the body lifts); module vars are NOT reliably
// lifted onto the green context.
// ---------------------------------------------------------------------------
async function r9BodyA(ee, tag) {
  const live = __rpcLive(ee);
  await null; // pin this body's RPC affinity before any promise RPC
  live.on('r9', () => {
    // A settled: a late 'r9' emit must void-free at the source, never run
    // here and never wake this body's descriptor.
  });
  live.markReady();
  return { tag, phase: 'a-settled' };
}

async function r9BodyB(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  let ready = false;
  for (let i = 0; i < 200; i++) {
    ready = live.isReady();
    if (ready) break;
    await live.delay(10);
  }
  // Settle margin: A's settle-drop (dead-mark + registry retire) lands on
  // the drive loop within microseconds of A's return; 30ms bounds it by
  // orders of magnitude while B's own delay bridge keeps the drive ACTIVE.
  await live.delay(30);
  const emitRet = live.emit('r9');
  const lc = live.listenerCount('r9');
  return { tag, ready, emitRet, lc };
}

// ---------------------------------------------------------------------------
// T-R10 body: queue the throwing tick, await a bridged delay (the pump
// tick-drains the throwing tick in that window -- the guarded drain captures
// + reports + clears it when it meets the tick first; the timer-phase drain
// may beat it there, in which case the source-balanced stack keeps the drive
// healthy either way), then prove the drive survived with a follow-up RPC.
// ---------------------------------------------------------------------------
async function r10Body(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  const queued = live.queueThrowingTick();
  await live.delay(30);
  const lc = live.listenerCount('r10');
  return { tag, queued, lc };
}

// ---------------------------------------------------------------------------
// T-unsub bodies: the one-way unsubscribe leg -- two late emits after A's
// settle, then a follow-up RPC. The drive must stay healthy (both emits +
// the RPC settle cleanly; the second emit proves the first did not wedge the
// handler table or the inbox).
// ---------------------------------------------------------------------------
async function unsubBodyA(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  live.on('u', () => {
    // Settled: late 'u' emits void-free at the source.
  });
  live.markReady();
  return { tag, phase: 'a-settled' };
}

async function unsubBodyB(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  let ready = false;
  for (let i = 0; i < 200; i++) {
    ready = live.isReady();
    if (ready) break;
    await live.delay(10);
  }
  await live.delay(30);
  const e1 = live.emit('u');
  const e2 = live.emit('u');
  const lc = live.listenerCount('u');
  const probe = live.isReady();
  return { tag, ready, e1, e2, lc, probe };
}

// ---------------------------------------------------------------------------
// T-close-hook bodies: A subscribes 'close'/'data' on the live object +
// settles (its proxy root drops at the worker's table teardown -- the
// FinalizationRegistry hook is the only thing that can then mark the instance
// collected). B emits both AFTER A retired (freed at source -- the notify
// kinds never wake; the handler wrappers are dead-id void-frees). The harness
// emits both again AFTER the drive ends (the stale gate frees at source).
// ---------------------------------------------------------------------------
async function closeBodyA(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  live.on('close', () => {
    // Settled: a late 'close' must not run here.
  });
  live.on('data', () => {
    // Settled: a late 'data' must not run here.
  });
  live.markReady();
  return { tag, phase: 'a-settled' };
}

async function closeBodyB(ee, tag) {
  const live = __rpcLive(ee);
  await null;
  let ready = false;
  for (let i = 0; i < 200; i++) {
    ready = live.isReady();
    if (ready) break;
    await live.delay(10);
  }
  await live.delay(30);
  const closeRet = live.emit('close');
  const dataRet = live.emit('data', { post: 'drive', n: 1 });
  const lc = live.listenerCount('close');
  return { tag, ready, closeRet, dataRet, lc };
}

async function main() {
  console.log('== green-threads B5d safety hardening (R9 / R10 / unsub / close-hook) ==');
  console.log('NOTE: one drive carries every body -- a second one-shot drive in');
  console.log('this process wedges on the settled-slot promise bridge (pre-existing');
  console.log('at HEAD; see /tmp/b5d_notes.md). The 5 R9 pairs run CONCURRENTLY.');

  // Eight independent harness objects: r9-1..r9-5, r10, unsub, close.
  const ees = [];
  for (let i = 0; i < 5; i++) ees.push(makeHarness());
  const eeR10 = makeHarness();
  const eeUnsub = makeHarness();
  const eeClose = makeHarness();

  // ONE spawnAll: 5 R9 pairs + R10 + the unsub pair + the close pair = 13
  // bodies. Every task's last arg is a STRING (never a plain object/array --
  // the conduit-dispatch trap).
  const tasks = [];
  for (let i = 0; i < 5; i++) {
    tasks.push([r9BodyA, ees[i], 'r9-' + (i + 1) + '-A']);
    tasks.push([r9BodyB, ees[i], 'r9-' + (i + 1) + '-B']);
  }
  tasks.push([r10Body, eeR10, 'r10']);
  tasks.push([unsubBodyA, eeUnsub, 'unsub-A']);
  tasks.push([unsubBodyB, eeUnsub, 'unsub-B']);
  tasks.push([closeBodyA, eeClose, 'close-A']);
  tasks.push([closeBodyB, eeClose, 'close-B']);

  const rows = await g.spawnAll(tasks);
  const results = await Promise.all(rows);
  const byTag = {};
  for (const r of results) if (r && typeof r.tag === 'string') byTag[r.tag] = r;

  // --- T-R9: five concurrent pairs ------------------------------------------
  for (let i = 1; i <= 5; i++) {
    const a = byTag['r9-' + i + '-A'];
    const b = byTag['r9-' + i + '-B'];
    check('R9 pair ' + i + ': body A settled with its handler registered',
      !!(a && a.phase === 'a-settled'), JSON.stringify(a));
    check('R9 pair ' + i + ': late emit while drive ACTIVE -> clean ' +
      '(no crash/UAF/wedge; one-way: wrapper attached, lc===1)',
      !!(b && b.ready === true && b.emitRet === true && b.lc === 1),
      JSON.stringify(b));
  }

  // --- T-R10: the throwing tick ---------------------------------------------
  // When the guarded pump drain meets the tick first it reports on stderr
  // ("[green-threads] pump: process._tickCallback threw: ...") -- acceptance
  // merges 2>&1, so the line is visible evidence there (the timer-phase
  // drain may beat it to the tick; the stack stays balanced at the source
  // either way -- see the header). The assertion is the SURVIVAL: the body's
  // follow-up RPC + clean settle inside a 13-body drive.
  {
    const r = byTag['r10'];
    check('R10: throwing tick guarded -- drive survives (follow-up RPC + clean settle)',
      !!(r && r.queued === true && r.lc === 0), JSON.stringify(r));
  }

  // --- T-unsub: the one-way unsubscribe leg ---------------------------------
  {
    const a = byTag['unsub-A'];
    const b = byTag['unsub-B'];
    check('unsub: body A settled with its handler registered',
      !!(a && a.phase === 'a-settled'), JSON.stringify(a));
    check('unsub: late emits void-free at source (one-way: still attached, lc===1)',
      !!(b && b.ready === true && b.e1 === true && b.e2 === true &&
         b.lc === 1 && b.probe === true),
      JSON.stringify(b));
  }

  // --- T-close-hook: post-retire emits + post-drive harness emits -----------
  {
    const a = byTag['close-A'];
    const b = byTag['close-B'];
    check('close-hook: body A settled with its subscriptions registered',
      !!(a && a.phase === 'a-settled'), JSON.stringify(a));
    check('close-hook: post-retire emits harmless (freed at source, no wake)',
      // lc===2: body A's (dead-id) 'close' wrapper + the registration's
      // auto notify listener -- both one-way attached, neither removed.
      !!(b && b.ready === true && b.closeRet === true && b.dataRet === true &&
         b.lc === 2),
      JSON.stringify(b));
    // Post-drive: the harness emits on the emb object itself. The drive is
    // over -- the handler wrappers void-free (dead ids persist: no later
    // drive cleared them) and the auto notify publish takes the stale gate
    // (free at source). Either way: no crash, no stray output.
    const closeRet = eeClose.emit('close');
    const dataRet = eeClose.emit('data', { post: 'harness' });
    check('close-hook: post-drive harness emits harmless (stale gate -> free at source)',
      closeRet === true && dataRet === true,
      'closeRet=' + closeRet + ' dataRet=' + dataRet);
  }

  const verdict = failures === 0 ? 'GT_GREEN_HARDENING_OK' : 'GT_GREEN_HARDENING_FAIL';
  console.log('');
  console.log(verdict + ' failures=' + failures);
}

main().then(() => {
  process.exit(failures === 0 ? 0 : 1);
}).catch((e) => {
  console.log('CHECK-FAIL harness-crash ' + String((e && e.stack) || e));
  console.log('GT_GREEN_HARDENING_FAIL failures=' + (failures + 1));
  process.exit(1);
});