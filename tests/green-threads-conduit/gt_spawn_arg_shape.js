'use strict';
// =============================================================================
// Spawn-arg-shape gate: the isConduitOptions Array.isArray trap guard AND the
// spawnAll value contract (one gate, two arg/result-shape proofs).
//
// (a) TRAILING ARRAY = POSITIONAL one-shot spawn. Before the guard, a trailing
//     array (args.length >= 2) silently switched spawn(fn, ...) into conduit
//     mode -- the documented footgun (gt_cyclic_arg.js header): the caller got
//     a {promise, channel, port} handle and the body never ran as a one-shot.
//     After the guard the array is just the body's first positional arg.
//     String-tail convention: every OTHER spawn tail in this suite is a string
//     to stay clear of the trap; here the array shapes are the tested variable
//     and are passed EXPLICITLY as positional args.
// (b) TRAILING PLAIN OBJECT = conduit dispatch. spawn(fn, 'tag', {}) returns
//     the conduit handle {promise, channel, port}; h.promise resolves to the
//     body's value. Runs LAST: a conduit spawn's persistent drive must not
//     precede a one-shot drive in this process (the pre-existing
//     conduit->one-shot wedge, gt_cyclic_arg.js header item 2).
// (c) spawnAll VALUE contract (chore-2 regression, documented here because it
//     is the same arg/result-shape surface): greenBody auto-park-wraps every
//     body, so the native rows are caller Promises; the JS wrapper hoists
//     Promise.all, so `await spawnAll([[syncBody]])` returns the actual VALUES
//     -- not [Promise] (which inspects/serializes as the hollow [{}]).
//
// NO HATCH: no env opt-outs, no swallowed errors.
// Marker: GT_SPAWN_ARG_SHAPE_OK / GT_SPAWN_ARG_SHAPE_FAIL failures=N
// ===========================================================================

const g = require('green_threads');

let failures = 0;
function check(name, ok, detail) {
  if (ok) {
    process.stderr.write('PASS ' + name + '\n');
  } else {
    failures++;
    process.stderr.write('FAIL ' + name + (detail ? ' :: ' + detail : '') + '\n');
  }
}

// 20s watchdog: a wedged drive must FAIL, never hang the suite.
const wd = setTimeout(() => {
  process.stderr.write('GT_SPAWN_ARG_SHAPE_FAIL failures=' + (failures + 1) +
    ' (watchdog 20s)\n');
  process.exit(3);
}, 20000);
wd.unref();

(async () => {
  // --- (a) trailing array stays POSITIONAL ----------------------------------
  // (a1) the array is the body's FIRST positional arg; the result is the
  //      VALUE. Pre-guard this call returned a conduit handle instead.
  const a1 = await g.spawn(function (arr) {
    return 'A1:' + JSON.stringify(arr);
  }, [1, 2, 3]);
  check('a1: trailing array is the body\'s first positional arg',
    a1 === 'A1:[1,2,3]', 'got ' + JSON.stringify(a1));
  check('a1: result is a value, NOT a conduit handle',
    !(a1 && typeof a1 === 'object' && a1.promise && a1.channel),
    'got a conduit handle');

  // (a2) array tail AFTER a string arg: BOTH stay positional.
  const a2 = await g.spawn(function (s, arr) {
    return 'A2:' + s + ':' + JSON.stringify(arr);
  }, 'tail', [4, 5]);
  check('a2: string + array tails both positional',
    a2 === 'A2:tail:[4,5]', 'got ' + JSON.stringify(a2));

  // (a3) empty-array tail: still positional (never consumed as conduit opts).
  const a3 = await g.spawn(function (arr) {
    return 'A3:len=' + arr.length;
  }, []);
  check('a3: empty-array tail positional', a3 === 'A3:len=0',
    'got ' + JSON.stringify(a3));

  // --- (c) spawnAll returns VALUES (chore-2 regression) ---------------------
  // Sync body -> the actual string, not a Promise row (the hollow [{}]).
  const rows = await g.spawnAll([[() => 'hello-spawnall']]);
  check('c1: spawnAll(sync body) returns the VALUE, not a Promise row',
    Array.isArray(rows) && rows.length === 1 &&
    rows[0] === 'hello-spawnall' && !(rows[0] instanceof Promise),
    'got ' + JSON.stringify(rows));
  // Multi-task order + positional args survive the unwrap.
  const rows2 = await g.spawnAll([[() => 7], [(x) => x * 6, 7]]);
  check('c2: spawnAll multi-task order + values',
    Array.isArray(rows2) && rows2[0] === 7 && rows2[1] === 42,
    'got ' + JSON.stringify(rows2));

  // --- (b) trailing plain object = conduit handle {promise, channel, port} --
  const h = g.spawn(async function cbody(tag, conn) {
    return 'B:' + tag;
  }, 'tag', {});
  check('b1: conduit handle shape {promise, channel, port}',
    !!(h && h.promise && typeof h.promise.then === 'function' &&
       h.channel && typeof h.channel === 'object' && h.port !== undefined),
    'got keys ' + JSON.stringify(Object.keys(h || {})));
  const b2 = await h.promise;
  check('b2: conduit body settles through h.promise',
    b2 === 'B:tag', 'got ' + JSON.stringify(b2));

  const token = failures === 0 ? 'GT_SPAWN_ARG_SHAPE_OK' : 'GT_SPAWN_ARG_SHAPE_FAIL';
  process.stderr.write(token + ' failures=' + failures + '\n');
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => {
  process.stderr.write('GT_SPAWN_ARG_SHAPE_FAIL failures=' + (failures + 1) +
    ' :: ' + String((e && e.stack) || e) + '\n');
  process.exit(1);
});
