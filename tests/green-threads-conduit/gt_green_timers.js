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
//   T2  clearTimeout: a 200ms timer cleared immediately never fires (the
//       body sleeps on a 60ms timer first -- the drive must survive the
//       cancel + the pending-timer park).
//   T3  setInterval: ticks while the body sleeps, stops exactly at
//       clearInterval (count frozen across a later 80ms window).
//   T4  throw-in-callback honesty: a throwing timer callback is reported on
//       stderr (the "handler threw" idiom) and the drive continues -- the body
//       still settles. Asserted in a child process so the stderr report is
//       observable, plus the in-process survival assertion.
//   T5  settle-cancel: a body that registers a 5000ms timer and settles after
//       ~20ms resolves PROMPTLY (the drive does not wait out the timer) and
//       the process exits (watchdog). Green timers are BODY-SCOPED: pending
//       timers are cancelled when the body settles -- a documented difference
//       from Node, where a timer outlives the async function.
//   T6  ordering: 10ms/30ms timers fire in delay order.
//   T7  persistent (conduit) topology: the same bridge under __drive_persist
//       (the persist-inbox kTimer drain branch + persist settle-cancel).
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
  // Unknown / missing ids are silent no-ops (Node semantics).
  clearTimeout(h);
  clearTimeout(undefined);
  clearTimeout(987654321);
  await sleep(60);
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

  // T2 -- clearTimeout suppresses the callback; unknown ids are no-ops.
  const t2 = await g.spawn(t2Body);
  check('T2 clearTimeout prevents the fire', t2.fired === false,
    `fired=${t2.fired}`);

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

  // T5 -- settle-cancel: prompt resolve (the drive does NOT wait out the
  // 5000ms timer) + process exit (the watchdog above covers a hang).
  const t5Start = Date.now();
  const t5 = await g.spawn(t5Body);
  const t5Ms = Date.now() - t5Start;
  check('T5 settle cancels the pending 5000ms timer (prompt resolve)',
    t5 === 'T5_SETTLED' && t5Ms < 2000,
    `result=${JSON.stringify(t5)} elapsed_ms=${t5Ms}`);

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
