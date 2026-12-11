'use strict';
// Regression gate: the second-drive settled-slot wedge (CEO.md campaign item 4).
// A second (or later) one-shot drive in one process used to wedge on the
// settled-slot promise bridge: round 2's spawnAll runs from a microtask
// resumption, so the main thread blocks in the drive's worker join while
// INSIDE MicrotaskQueue::RunMicrotasks on the embedding context's queue; V8's
// per-queue re-entrancy guard (ShouldPerfomCheckpoint) then made every other
// checkpoint of that queue a silent no-op, so the settle reaction never ran,
// the slot was never published, and the worker parked with settled_len=0
// forever. The fix gives one-shot settle reactions a dedicated hidden Context
// with a private kExplicit MicrotaskQueue (attached at Context::New) that the
// pump iteration and the drive-end main-thread drain both run, plus a
// generation gate so post-drive-end reactions free their slot at source.
//
// T1: five consecutive one-shot drives, each body awaits TWO bridged delayed
//     RPCs; a microtask canary is scheduled right before round 2's drive (the
//     exact resumption context that triggered the wedge).
// T2: sync-resolved bridge RPCs (already-resolved promise harness, no timer)
//     across three rounds -- the variant that wedged identically pre-fix.
// T3: a drive whose body THROWS a green-side Error (settle rejection path),
//     immediately followed by a clean bridged-RPC drive -- the rejected slot
//     must not strand the next drive's settle hand-off.
// T4: a two-body spawnAll (two slots in one drive) following a single-body
//     drive -- multi-slot settle publishing on a later generation.
// No hatch, no env gates. Watchdog 15s inside the harness timeout.
// Verdict: GT_SECOND_DRIVE_OK failures=0

const g = require('green_threads');
const EventEmitter = require('events');

let failures = 0;
function check(name, cond, detail) {
  if (!cond) {
    failures++;
    process.stderr.write('FAIL ' + name + (detail ? ' :: ' + detail : '') + '\n');
  }
}

function timerHarness() {
  const ee = new EventEmitter();
  ee.delay = (ms) =>
    new Promise((resolve) => setTimeout(resolve, ms));
  return ee;
}

function syncHarness() {
  const ee = new EventEmitter();
  ee.delay = () => Promise.resolve(undefined);
  return ee;
}

function makeBody(tag) {
  return async function body(ee, t) {
    const live = __rpcLive(ee);
    await null;
    const r1 = await live.delay(5);
    const r2 = await live.delay(5);
    return { tag: t, r1: r1 === undefined, r2: r2 === undefined };
  };
}

const wd = setTimeout(() => {
  process.stderr.write('GT_SECOND_DRIVE_WATCHDOG_FIRED\n');
  process.exit(3);
}, 15000);
wd.unref();

(async () => {
  // T1: five rounds, canary microtask before round 2's drive.
  for (let r = 1; r <= 5; r++) {
    if (r === 2) {
      Promise.resolve().then(() => {
        process.stderr.write('CANARY_R2\n');
      });
    }
    const rows = await g.spawnAll([[makeBody('b' + r), timerHarness(), 'b' + r]]);
    const results = await Promise.all(rows);
    check('T1.round' + r,
      results.length === 1 && results[0].tag === 'b' + r &&
      results[0].r1 === true && results[0].r2 === true,
      JSON.stringify(results));
  }

  // T2: sync-resolved RPCs, three rounds.
  for (let r = 1; r <= 3; r++) {
    const rows = await g.spawnAll([[makeBody('s' + r), syncHarness(), 's' + r]]);
    const results = await Promise.all(rows);
    check('T2.round' + r,
      results.length === 1 && results[0].r1 === true && results[0].r2 === true,
      JSON.stringify(results));
  }

  // T3: throwing drive, then a clean bridged drive. spawnAll resolves via its
  // own Promise.all over the rows, so a rejected body surfaces at the
  // spawnAll await itself -- both awaits are inside the try.
  let threw = false;
  try {
    const throwRows = await g.spawnAll([[async () => {
      await null;
      throw new Error('second-drive-throw');
    }]]);
    await throwRows[0];
  } catch (e) {
    threw = e instanceof Error && e.message === 'second-drive-throw';
  }
  check('T3.throw-crosses', threw);
  const cleanRows = await g.spawnAll([[makeBody('c3'), timerHarness(), 'c3']]);
  const clean = await Promise.all(cleanRows);
  check('T3.next-drive-clean', clean[0].tag === 'c3' && clean[0].r1 === true);

  // T4: two-body spawnAll after a single-body drive.
  const twoRows = await g.spawnAll([
    [makeBody('x1'), timerHarness(), 'x1'],
    [makeBody('x2'), timerHarness(), 'x2'],
  ]);
  const two = await Promise.all(twoRows);
  check('T4.two-bodies',
    two.length === 2 && two[0].tag === 'x1' && two[1].tag === 'x2' &&
    two[0].r1 === true && two[1].r2 === true,
    JSON.stringify(two));

  process.stderr.write('GT_SECOND_DRIVE_OK failures=' + failures + '\n');
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => {
  process.stderr.write('GT_SECOND_DRIVE_CRASH ' + String((e && e.stack) || e) + '\n');
  process.exit(1);
});