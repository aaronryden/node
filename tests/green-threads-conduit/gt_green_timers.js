'use strict';
// =============================================================================
// X7.6 regression gate: the native green timer bridge -- setTimeout /
// setInterval / clearTimeout / clearInterval inside green bodies.
//
// Pre-fix state: the green realm lifted the embedding realm's setTimeout by
// RE-PARSING its source text (the mention-fallback in LiftCapturedValues), and
// the raw lib/timers.js function lost its module-scope free variables -- the
// first call threw `ReferenceError: ErrorCaptureStackTrace is not defined`
// (the hideStackFrames-wrapped validateFunction's catch block references it;
// it exists only as primordials.ErrorCaptureStackTrace on the emb realm).
// Even with the variables present nothing could SERVICE a green-realm timer
// list: green has no internalBinding('timers') and no Environment/uv. The fix
// is a NATIVE bridge (plans/green-threads-x76-green-timers.md): four natives
// installed by InstallGreenAsyncGlobals, a green-side registry + an emb-side
// (gloop daemon) uv_timer mailbox, and kTimer delivery over the existing
// green-call inbox spine.
//
// Proven here (every body is an async body via g.spawn):
//   T1  fire-and-resume: `await new Promise(r => setTimeout(r, 10))` resolves;
//       the handle is a Timeout-like object with a numeric __gtTimerId.
//   T2  clearTimeout: a 200ms timer cleared immediately never fires -- the
//       body sleeps 260ms (PAST the delay) so an un-cleared timer would
//       observably fire before settle (the de-confounded oracle); unknown /
//       missing ids are silent no-ops.
//   T3  setInterval: ticks while the body sleeps, stops exactly at
//       clearInterval (count frozen across a later 80ms window).
//   T4  throw-in-callback honesty: a throwing timer callback is reported on
//       stderr (the "handler threw" idiom) and the drive continues -- the body
//       still settles. Asserted in a child process so the stderr report is
//       observable, plus the in-process survival assertion.
//   T5  settle-cancel (prompt resolve): a body that registers a 5000ms timer
//       and settles after ~20ms resolves PROMPTLY (the drive does not wait
//       out the timer). Green timers are BODY-SCOPED: pending timers are
//       cancelled when the body settles -- a documented difference from Node,
//       where a timer outlives the async function.
//   T5b settle-cancel (cancellation oracle): a CHILD process settles the same
//       shape, then stays ALIVE past the 5000ms timer (a main-realm timer
//       keeps it alive). If the post-settle callback fires, TWO observables
//       trip: a marker file, and the console guard's throw (reported as
//       "callback threw" on stderr -- the green console has no delegate). The
//       child exits 0 only if NEITHER fired: a real cancellation proof, not
//       just promptness.
//   T6  ordering: 10ms/30ms timers fire in delay order.
//   T7  persistent (conduit) topology: the same bridge under __drive_persist
//       (the persist-inbox kTimer drain branch + persist settle-cancel).
//   T8  clear edges: raw numeric id clear, double-clear of an interval, and
//       clearTimeout called INSIDE a timer callback (reentrancy).
//   T9  concurrent multi-body: 4 bodies spawned concurrently, each with its
//       own one-shot + interval; per-body counters prove the process-global
//       registry has no cross-talk.
//   T10 foreign clear: in a fresh child process the first green timer is
//       deterministically id 1; body A holds it while body B clears it -> the
//       owner-affinity TypeError, and A's timer STILL fires (both halves).
//
// Run: out/Release/node tests/green-threads-conduit/gt_green_timers.js
//      (acceptance gate 30; also GT_SHARED_HEAP=1 explicitly -- the default is
//      already shared-heap ON).
// Watchdog: 20s -> CHECK-FAIL watchdog-hang + exit 3 (a wedge is a finding).
// =============================================================================

const { spawnSync } = require('child_process');
const { PassThrough } = require('stream');
const g = require('green_threads');

let failures = 0;
function check(name, ok, detail) {
  if (ok) {
    console.log('CHECK-OK ' + name + (detail ? ' -- ' + detail : ''));
  } else {
    failures += 1;
    console.log('CHECK-FAIL ' + name + (detail ? ' -- ' + detail : ''));
  }
}

const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_GREEN_TIMERS_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- T1: fire-and-resume -----------------------------------------------------
async function t1Body() {
  const typeofSetTimeout = typeof setTimeout;
  const typeofClear = typeof clearTimeout;
  const h = setTimeout(() => {}, 5);
  const handleShape =
    typeof h === 'object' && h !== null && typeof h.__gtTimerId === 'number'
      ? 'object:number-id'
      : typeof h + ':' + (h && typeof h.__gtTimerId);
  await sleep(10);
  return { typeofSetTimeout, typeofClear, handleShape };
}

// --- T2: clearTimeout ---------------------------------------------------------
async function t2Body() {
  let fired = false;
  const h = setTimeout(() => {
    fired = true;
  }, 200);
  clearTimeout(h);
  // Double-clear, unknown / missing ids: silent no-ops (Node semantics).
  clearTimeout(h);
  clearTimeout(undefined);
  clearTimeout(987654321);
  // Sleep PAST the 200ms delay: if clearTimeout were broken the timer would
  // observably fire (fired = true) before settle -- the de-confounded oracle.
  await sleep(260);
  return { fired };
}

// --- T3: setInterval + clearInterval ------------------------------------------
async function t3Body() {
  let count = 0;
  const h = setInterval(() => {
    count += 1;
  }, 10);
  await sleep(120);
  clearInterval(h);
  const atClear = count;
  await sleep(80);
  return { atClear, after: count };
}

// --- T5: settle-cancel (body-scoped timers) ------------------------------------
async function t5Body() {
  // Must NEVER fire: the body settles ~20ms in, and settle cancels every
  // pending timer of the body (destroy-on-settle, the X7.3 philosophy).
  setTimeout(() => {
    throw new Error('gt-timer-fired-after-settle');
  }, 5000);
  await sleep(20);
  return 'T5_SETTLED';
}

// --- T6: delay ordering ---------------------------------------------------------
async function t6Body() {
  const order = [];
  setTimeout(() => order.push('fast'), 10);
  setTimeout(() => order.push('slow'), 30);
  await sleep(90);
  return order;
}

// --- T7: persistent (conduit) topology ------------------------------------------
async function t7Body(conn) {
  await sleep(10);
  conn.write('PERSIST_TIMER_OK');
  return 'T7_OK';
}

async function runPersistent(body) {
  const sink = new PassThrough();
  const chunks = [];
  sink.on('data', (c) => chunks.push(String(c)));
  const { promise, channel } = g.spawn(body, [], { res: sink });
  const result = await promise;
  channel.close();
  return { result, got: chunks.join('') };
}

// --- T8: clear edges (raw id, double-clear, reentrant clear) -------------------
async function t8Body() {
  // (a) clear with the VALID RAW numeric id (not the handle object).
  let rawFired = false;
  const h1 = setTimeout(() => {
    rawFired = true;
  }, 15);
  clearTimeout(h1.__gtTimerId);
  // (b) double-clear of an interval: the second clear is a no-op.
  let ticks = 0;
  const h2 = setInterval(() => {
    ticks += 1;
  }, 10);
  clearInterval(h2);
  clearInterval(h2);
  // (c) clearTimeout called INSIDE a timer callback (reentrancy).
  let innerFired = false;
  const h3 = setTimeout(() => {
    innerFired = true;
  }, 60);
  setTimeout(() => {
    clearTimeout(h3);
  }, 20);
  await sleep(120);
  return { rawFired, ticks, innerFired };
}

// --- T9: concurrent multi-body registry independence ----------------------------
async function t9Body(i) {
  let oneShots = 0;
  let ticks = 0;
  const iv = setInterval(() => {
    ticks += 1;
  }, 10);
  setTimeout(() => {
    oneShots += 1;
  }, 15);
  await sleep(90);
  clearInterval(iv);
  const atClear = ticks;
  await sleep(50);
  return { i, oneShots, ticks, frozen: ticks === atClear };
}

async function main() {
  // T1 -- fire-and-resume + handle shape.
  const t0 = Date.now();
  const t1 = await g.spawn(t1Body);
  check(
    'T1 setTimeout fires and the body resumes',
    t1.typeofSetTimeout === 'function' && t1.typeofClear === 'function' &&
      t1.handleShape === 'object:number-id',
    `typeofSetTimeout=${t1.typeofSetTimeout} typeofClear=${t1.typeofClear} ` +
    `handleShape=${t1.handleShape}`,
  );

  // T2 -- clearTimeout suppresses the callback (sleep past the delay); unknown
  // ids are no-ops.
  const t2 = await g.spawn(t2Body);
  check('T2 clearTimeout prevents the fire (sleep past the delay)',
    t2.fired === false, `fired=${t2.fired}`);

  // T3 -- setInterval ticks, clearInterval freezes the count.
  const t3 = await g.spawn(t3Body);
  check(
    'T3 setInterval ticks >=2 then clearInterval freezes the count',
    t3.atClear >= 2 && t3.after === t3.atClear,
    `atClear=${t3.atClear} after=${t3.after}`,
  );

  // T4 -- a throwing callback is reported on stderr and the drive continues.
  // In-process survival first (the body settles despite the throw).
  const t4 = await g.spawn(async function () {
    setTimeout(() => {
      throw new Error('gt-timer-callback-boom');
    }, 5);
    await sleep(30);
    return 'BODY_SURVIVED';
  });
  check('T4a throwing timer callback does not wedge the drive',
    t4 === 'BODY_SURVIVED', `result=${JSON.stringify(t4)}`);
  // Child-process stderr oracle: the throw must be REPORTED (the existing
  // handler-throw idiom: stderr report + worker continues), never swallowed.
  const childScript = [
    "const g = require('green_threads');",
    "g.spawn(async function () {",
    "  setTimeout(() => { throw new Error('gt-timer-callback-boom'); }, 5);",
    "  await new Promise((r) => setTimeout(r, 30));",
    "  return 'BODY_SURVIVED';",
    "}).then((r) => {",
    "  if (r !== 'BODY_SURVIVED') { console.log('CHILD_BAD ' + r); process.exit(1); }",
    "  console.log('CHILD_OK');",
    "  process.exit(0);",
    "}).catch((e) => { console.log('CHILD_REJECT ' + ((e && e.message) || e)); process.exit(1); });",
  ].join('\n');
  const child = spawnSync(process.execPath, ['-e', childScript], {
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 15000,
    encoding: 'utf8',
  });
  const childOut = String(child.stdout || '');
  const childErr = String(child.stderr || '');
  const childDetail = `rc=${child.status} stdout='${childOut.trim().slice(0, 80)}' ` +
    `stderr='${childErr.trim().slice(0, 200)}'`;
  const childOk = child.status === 0 &&
    /CHILD_OK/.test(childOut) &&
    /callback threw/.test(childErr) &&
    /gt-timer-callback-boom/.test(childErr);
  check('T4b the throw is reported on stderr (handler-throw idiom)', childOk,
    childDetail);

  // T5 -- settle-cancel prompt resolve (the drive does NOT wait out the
  // 5000ms timer). The CANCELLATION proof is T5b below (a prompt resolve
  // alone would also pass with zero cancellation).
  const t5Start = Date.now();
  const t5 = await g.spawn(t5Body);
  const t5Ms = Date.now() - t5Start;
  check('T5 settle resolves promptly (does not wait out the 5000ms timer)',
    t5 === 'T5_SETTLED' && t5Ms < 2000,
    `result=${JSON.stringify(t5)} elapsed_ms=${t5Ms}`);

  // T5b -- settle-cancel cancellation oracle (child process). The child
  // settles the body, then stays ALIVE past the 5000ms timer (a main-realm
  // timer keeps it alive -- main-realm timers work). If the post-settle
  // callback fires, TWO observables trip: the marker file, and the console
  // guard's throw ("callback threw" on stderr -- the green console has no
  // delegate, any access throws). The child exits 0 only if NEITHER fired.
  const t5bScript = [
    "const g = require('green_threads');",
    "const fs = require('fs');",
    "const path = require('path');",
    "const os = require('os');",
    "const marker = path.join(os.tmpdir(), 'gt_t5b_marker_' + process.pid);",
    "g.spawn(async function () {",
    "  setTimeout(() => {",
    "    try { require('fs').writeFileSync(marker, 'FIRED'); } catch (e) {}",
    "    console.log('GT_T5B_POST_SETTLE_FIRE');",
    "  }, 5000);",
    "  await new Promise((r) => setTimeout(r, 20));",
    "  return 'T5_SETTLED';",
    "}).then((r) => {",
    "  if (r !== 'T5_SETTLED') { console.log('CHILD_BAD ' + r); process.exit(1); }",
    "  console.log('CHILD_SETTLED');",
    "  setTimeout(() => {",
    "    let fired = false;",
    "    try { fired = fs.existsSync(marker); } catch (e) {}",
    "    try { fs.unlinkSync(marker); } catch (e) {}",
    "    console.log(fired ? 'CHILD_TIMER_FIRED' : 'CHILD_NO_FIRE');",
    "    process.exit(fired ? 1 : 0);",
    "  }, 5600);",
    "}).catch((e) => { console.log('CHILD_REJECT ' + ((e && e.message) || e)); process.exit(1); });",
  ].join('\n');
  const t5bChild = spawnSync(process.execPath, ['-e', t5bScript], {
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 15000,
    encoding: 'utf8',
  });
  const t5bOut = String(t5bChild.stdout || '');
  const t5bErr = String(t5bChild.stderr || '');
  const t5bDetail = `rc=${t5bChild.status} stdout='${t5bOut.trim().slice(0, 120)}' ` +
    `stderr='${t5bErr.trim().slice(0, 200)}'`;
  const t5bOk = t5bChild.status === 0 &&
    /CHILD_SETTLED/.test(t5bOut) &&
    /CHILD_NO_FIRE/.test(t5bOut) &&
    !/GT_T5B_POST_SETTLE_FIRE/.test(t5bOut) &&
    !/callback threw/.test(t5bErr);
  check('T5b the 5000ms callback never fires after settle (child oracle)',
    t5bOk, t5bDetail);

  // T6 -- delay ordering.
  const t6 = await g.spawn(t6Body);
  check('T6 timers fire in delay order',
    Array.isArray(t6) && t6.length === 2 && t6[0] === 'fast' && t6[1] === 'slow',
    `order=${JSON.stringify(t6)}`);

  // T7 -- the persistent (conduit) topology rides the same bridge.
  const t7 = await runPersistent(t7Body);
  check('T7 persistent body: timer fires + settles',
    t7.result === 'T7_OK' && /PERSIST_TIMER_OK/.test(t7.got),
    `result=${JSON.stringify(t7.result)} got='${t7.got}'`);

  // T8 -- clear edges: raw numeric id, double-clear interval, reentrant clear.
  const t8 = await g.spawn(t8Body);
  check('T8 clear edges: raw id + double-clear + reentrant clear',
    t8.rawFired === false && t8.ticks === 0 && t8.innerFired === false,
    JSON.stringify(t8));

  // T9 -- concurrent multi-body: 4 bodies, each with its own one-shot +
  // interval; per-body counters prove registry independence (no cross-talk
  // through the process-global registry).
  const t9Results = await Promise.all(
    [0, 1, 2, 3].map((i) => g.spawn(t9Body, i)),
  );
  const t9Ok = t9Results.length === 4 &&
    t9Results.every(
      (r) => r && r.oneShots === 1 && r.ticks >= 4 && r.frozen === true,
    ) &&
    [0, 1, 2, 3].every((i) => t9Results.some((r) => r.i === i));
  check('T9 concurrent bodies: independent per-body timers (no cross-talk)',
    t9Ok, JSON.stringify(t9Results));

  // T10 -- foreign clear (child process): in a FRESH process the first green
  // timer registration is deterministically id 1. Body A is a CONDUIT
  // (persistent) body -- its drive does NOT block the main thread, so A stays
  // alive (parked on a 700ms sleep, its 400ms timer pending) while body B
  // (one-shot) clears id 1 -> the owner-affinity TypeError (caught,
  // returned), and A's timer STILL fires (the foreign path does not erase).
  // (A one-shot A would block native.spawn and settle before B could run --
  // B would hit a registry miss, not the foreign throw.)
  const t10Script = [
    "const g = require('green_threads');",
    "const { PassThrough } = require('stream');",
    "const sink = new PassThrough();",
    "const aHandle = g.spawn(async function () {",
    "  let firedA = false;",
    "  const h = setTimeout(() => { firedA = true; }, 400);",
    "  await new Promise((r) => setTimeout(r, 700));",
    "  return { id: h.__gtTimerId, firedA };",
    "}, [], { res: sink });",
    "setTimeout(async () => {",
    "  const b = await g.spawn(async function () {",
    "    try { clearTimeout(1); return 'NO_THROW'; }",
    "    catch (e) { return String((e && e.message) || e); }",
    "  });",
    "  const a = await aHandle.promise;",
    "  aHandle.channel.close();",
    "  console.log('T10_B=' + b);",
    "  console.log('T10_A=' + JSON.stringify(a));",
    "  const pass = /cannot clear a timer owned by another body/.test(b) &&",
    "    a.firedA === true && a.id === 1;",
    "  console.log(pass ? 'CHILD_OK' : 'CHILD_BAD');",
    "  process.exit(pass ? 0 : 1);",
    "}, 150);",
  ].join('\n');
  const t10Child = spawnSync(process.execPath, ['-e', t10Script], {
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 15000,
    encoding: 'utf8',
  });
  const t10Out = String(t10Child.stdout || '');
  const t10Err = String(t10Child.stderr || '');
  const t10Detail = `rc=${t10Child.status} stdout='${t10Out.trim().slice(0, 200)}' ` +
    `stderr='${t10Err.trim().slice(0, 200)}'`;
  const t10Ok = t10Child.status === 0 &&
    /CHILD_OK/.test(t10Out) &&
    /cannot clear a timer owned by another body/.test(t10Out);
  check('T10 foreign clear throws + the owner timer still fires',
    t10Ok, t10Detail);

  clearTimeout(watchdog);
  const verdict =
    failures === 0 ? 'GT_GREEN_TIMERS_OK' : 'GT_GREEN_TIMERS_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_GREEN_TIMERS_FAIL failures=' + (failures + 1));
  process.exit(1);
});
