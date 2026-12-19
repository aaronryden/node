'use strict';
// ===========================================================================
// gt_cyclic_arg.js
//
// Regression gate: GreenCapture (src/green_threads.cc) must not stack-overflow
// on cyclic spawn arguments. Pre-fix, by_addr registration happened AFTER the
// child recursion, so a self-referencing value recursed forever and the native
// stack died with "Check failed: isolate_->IsOnCentralStack()" (exit 133).
// Post-fix, the node is registered before children are filled: a back-reference
// copies the in-progress node's snapshot, so the captured IR tree is acyclic
// and the cycle becomes a hole ({} / []) -- documented v1 flatten semantics.
//
// This is a pre-existing latent bug (any green body + cyclic arg, no require
// involved); it was exposed during the Batch-5 green-require work when the
// proxy harness's `res` stream argument (res.req <-> req.res) started being
// copied onto the green isolate. Runs WITHOUT any force flag: bodies here are
// plain-compute and route green by default.
//
// Gate-development discoveries documented here so future edits don't re-trip:
//  1. isConduitOptions once had NO Array.isArray guard: a trailing ARRAY
//     argument (args.length >= 2) silently switched g.spawn to conduit mode.
//     The guard now exists -- a trailing array stays positional (proven by
//     gt_spawn_arg_shape.js); the string tails here predate it and stay.
//  2. PRE-EXISTING (reproduced on committed HEAD, unrelated to this gate): a
//     conduit spawn followed by a one-shot spawn in the SAME process hangs the
//     one-shot (the conduit's persistent drive set wedges the next async
//     drive). Tracked in plans/conduit-native-spawn-own-isolate-plan.md §0.
//
// Marker: GT_CYCLIC_ARG_OK / GT_CYCLIC_ARG_FAIL failures=N
// ===========================================================================

const g = require('green_threads');

let failures = 0;
function check(name, ok, extra) {
  if (ok) console.log('  ok  - ' + name + (extra ? '  (' + extra + ')' : ''));
  else { console.error('  FAIL- ' + name + (extra ? '  (' + extra + ')' : '')); failures += 1; }
}

const hangTimer = setTimeout(() => {
  console.error('GT_CYCLIC_ARG_HANG');
  process.exit(3);
}, 20000);
hangTimer.unref();

async function main() {
  // T1: direct self-cycle object argument.
  const cyc = { n: 1 };
  cyc.self = cyc;
  const r1 = await g.spawn(
    async function body(a, tail) {
      await null;
      return {
        gotN: a && a.n,
        selfType: a && typeof a.self,
        selfIsObj: !!(a && a.self) && typeof a.self === 'object',
        selfKeys: a && a.self ? Object.keys(a.self).length : -1,
        selfN: a && a.self ? a.self.n : null,
        tail,
      };
    },
    cyc,
    'tail1'
  );
  check('T1 self-cycle arg: body resolves, value copied', r1 && r1.gotN === 1 && r1.tail === 'tail1');
  // The hole is a snapshot of the keys filled BEFORE the back-reference:
  // 'n' is pushed before 'self' is captured, so a.self === {n: 1}.
  check('T1 self-cycle flattened to pre-backref snapshot ({n:1})', r1 && r1.selfIsObj === true && r1.selfKeys === 1 && r1.selfN === 1);

  // T2: deeper two-node cycle (A -> B -> A) plus an array cycle.
  const a2 = { tag: 'A' };
  const b2 = { tag: 'B', a: a2 };
  a2.b = b2;
  const arr = [1, 2];
  arr.push(arr);
  const r2 = await g.spawn(
    async function body(x, y, tail) {
      await null;
      return {
        aTag: x && x.tag,
        bViaA: x && x.b && x.b.tag,
        aViaB: x && x.b && x.b.a && x.b.a.tag,
        thirdLevelUndefined: !!(x && x.b && x.b.a) && x.b.a.b === undefined,
        arrLen: y && y.length,
        arrSelfIsArray: !!(y && Array.isArray(y[2])),
        tail,
      };
    },
    a2,
    arr,
    // Trailing STRING keeps this a ONE-SHOT spawn: a trailing plain object OR
    // array matches isConduitOptions (lib/green_threads.js:117-119 has no
    // Array.isArray guard) and would silently switch the call to conduit mode.
    'tail2'
  );
  check('T2 two-node cycle: tags copied, chain terminates', r2 && r2.aTag === 'A' && r2.bViaA === 'B' && r2.aViaB === 'A' && r2.tail === 'tail2');
  // x.b is a snapshot of B taken while filling A; x.b.a is a snapshot of A
  // taken while filling B (only 'tag' pushed by then) -> x.b.a.b is undefined.
  check('T2 cycle snapshot below depth ends in undefined (no crash)', r2 && r2.thirdLevelUndefined === true);
  check('T2 array cycle: elements copied, self-ref flattened', r2 && r2.arrLen === 3 && r2.arrSelfIsArray === true);

  // T3: acyclic args still copy faithfully (no regression to normal path).
  const plain = { list: [1, 'two', { three: 3 }], flag: true };
  const r3 = await g.spawn(async function body(p) {
    await null;
    return { n: p.list.length, two: p.list[1], three: p.list[2].three, flag: p.flag };
  }, plain);
  check('T3 acyclic arg copy unchanged', r3 && r3.n === 3 && r3.two === 'two' && r3.three === 3 && r3.flag === true);

  console.log(
    (failures === 0 ? 'GT_CYCLIC_ARG_OK' : 'GT_CYCLIC_ARG_FAIL') + ' failures=' + failures
  );
  process.exitCode = failures === 0 ? 0 : 1;
}

main().catch((e) => {
  console.error('GT_CYCLIC_ARG_FAIL unexpected', e);
  process.exit(1);
});