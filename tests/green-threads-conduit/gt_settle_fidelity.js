'use strict';
// =============================================================================
// Settle-boundary Error-fidelity gate: green-side thrown reasons cross the
// one-shot settle boundary (GreenGreenCaptureSettle -> RunTasks copy-back)
// FAITHFULLY to the embedding caller.
//
// The structural green->embedding copy drops an Error's non-enumerable
// name/message, so before the fix every thrown Error crossed as {} (the
// caller rejected with an object-less Object -- test-green-threads-
// concurrency.js's '#<Object>' unhandled rejection was exactly this). The
// settle boundary now reads the reason's name/message ON THE GREEN ISOLATE
// when the body promise REJECTED, and rebuilds the exact Error class on the
// embedding isolate via ReconstructError -- the same faithful pattern the
// persist path uses (drive-hand-off capture -> PersistResolveCallerFromIR).
// Non-Error reasons keep crossing structurally, exactly as before.
//
// Documented limitation (same as the persist path): the reconstruction
// carries name + message only. A cross-isolate stack is NOT faithful and is
// never fabricated; own enumerable properties of a thrown Error do not cross
// the recon (the T1b check below documents the contract without pinning the
// limitation as a pass/fail -- name/message/class are the contract).
//
// Run standalone (wired into conduit_acceptance.sh):
//   GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_settle_fidelity.js
//
// Proof points (ONE-SHOT drive shapes; no hatch -- green is the default):
//   T1  thrown Error('boom') -> caller catch gets instanceof Error, name
//       'Error', message 'boom' (ctor name Error, not Object).
//   T1b thrown Error carrying extra own props -> name/message/class still
//       exact (the recon contract); extra props do not cross (limitation).
//   T2  Error SUBCLASS: thrown TypeError -> instanceof TypeError + name +
//       message; thrown RangeError -> instanceof RangeError.
//   T3  plain-object rejection {plain:'obj'} (and a nested-data object, and
//       a string reason) still cross STRUCTURALLY -- keys/values exact, NOT
//       an Error (no regression of the pre-existing faithful path).
//   T4  resolve VALUES: BigInt (12345n/999n), undefined, null, plain object,
//       string, array, nested object -- all resolve exact, in order.
//   T5  interleaved sequence, 3 rounds: resolve/reject spawns alternating --
//       every caller row gets ITS OWN value/reason (no cross-contamination
//       between spawns: settle state must not leak row-to-row).
//
// Watchdog: any wedge trips the 20s timer -> CHECK-FAIL watchdog-hang +
// GT_SETTLE_FIDELITY_FAIL + exit 3.
// Marker: GT_SETTLE_FIDELITY_OK / GT_SETTLE_FIDELITY_FAIL failures=N
// =============================================================================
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
// BigInt-safe display for check()'s extra argument: a settle value carrying a
// BigInt would otherwise make JSON.stringify THROW while building the message
// (the harness must not die on the very values it is checking).
const show = (v) => {
  try {
    return JSON.stringify(v, (_k, val) =>
      typeof val === 'bigint' ? `${val}n` : val);
  } catch {
    return String(v);
  }
};


const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_SETTLE_FIDELITY_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 20000);
watchdog.unref();

// Settled outcome of one spawn, normalized to a string tail (no binary dumps).
const outcome = async (p) => {
  try {
    return { ok: true, value: await p };
  } catch (e) {
    return {
      ok: false,
      ctor: e && e.constructor && e.constructor.name,
      name: e && e.name,
      message: e && e.message,
      isError: e instanceof Error,
      isTypeError: e instanceof TypeError,
      isRangeError: e instanceof RangeError,
      keys: e && typeof e === 'object' ? Object.keys(e) : null,
      plain: e && typeof e === 'object' ? e.plain : undefined,
      str: typeof e === 'string' ? e : undefined,
      value: e,
    };
  }
};

async function main() {
  // --- T1: thrown Error crosses with class + message + instanceof ---------
  {
    const r = await outcome(g.spawn(async () => {
      throw new Error('boom');
    }));
    check('T1 rejected', r.ok === false, show(r));
    check('T1 instanceof Error', r.isError === true, 'ctor=' + r.ctor);
    check('T1 ctor name Error', r.ctor === 'Error', 'ctor=' + r.ctor);
    check('T1 name Error', r.name === 'Error', 'name=' + r.name);
    check('T1 message boom', r.message === 'boom', 'message=' + r.message);
  }

  // --- T1b: Error with extra own enumerable props: recon contract ---------
  // The reconstruction carries name/message/class exactly; own enumerable
  // props do NOT cross (documented limitation, same as the persist path --
  // asserted here only as the contract, not as a pass/fail on the props).
  {
    const r = await outcome(g.spawn(async () => {
      const e = new Error('withprops');
      e.extra = 'x';
      throw e;
    }));
    check('T1b instanceof Error', r.isError === true, 'ctor=' + r.ctor);
    check('T1b name/message exact', r.name === 'Error' && r.message === 'withprops',
      'name=' + r.name + ' message=' + r.message);
  }

  // --- T2: Error subclasses reconstruct as their own class ---------------
  {
    const r = await outcome(g.spawn(async () => {
      throw new TypeError('tbad');
    }));
    check('T2 TypeError instanceof', r.isTypeError === true, 'ctor=' + r.ctor);
    check('T2 TypeError name', r.name === 'TypeError', 'name=' + r.name);
    check('T2 TypeError message', r.message === 'tbad', 'message=' + r.message);
  }
  {
    const r = await outcome(g.spawn(async () => {
      throw new RangeError('rbad');
    }));
    check('T2 RangeError instanceof', r.isRangeError === true, 'ctor=' + r.ctor);
    check('T2 RangeError name/message',
      r.name === 'RangeError' && r.message === 'rbad',
      'name=' + r.name + ' message=' + r.message);
  }

  // --- T3: non-Error rejections still cross structurally ------------------
  {
    const r = await outcome(g.spawn(async () => {
      throw { plain: 'obj' };
    }));
    check('T3 plain-object rejected', r.ok === false, show(r));
    check('T3 plain-object NOT an Error', r.isError === false, 'ctor=' + r.ctor);
    check('T3 plain-object keys exact',
      Array.isArray(r.keys) && r.keys.length === 1 && r.keys[0] === 'plain',
      'keys=' + show(r.keys));
    check('T3 plain-object value exact', r.plain === 'obj', 'plain=' + r.plain);
  }
  {
    const r = await outcome(g.spawn(async () => {
      throw { nested: { list: [1, 2, 3], tag: 'deep' } };
    }));
    const v = r.value;
    check('T3 nested object faithful',
      r.ok === false && r.isError === false && v && v.nested &&
      Array.isArray(v.nested.list) && v.nested.list.join(',') === '1,2,3' &&
      v.nested.tag === 'deep',
      show(r));
  }
  {
    const r = await outcome(g.spawn(async () => {
      throw 'str-reason';
    }));
    check('T3 string reason faithful', r.ok === false && r.str === 'str-reason',
      'str=' + r.str);
  }

  // --- T4: resolve VALUES exact, in order ---------------------------------
  {
    const rows = await Promise.all([
      g.spawn(async () => 12345n),
      g.spawn(async () => undefined),
      g.spawn(async () => null),
      g.spawn(async () => ({ x: 1 })),
      g.spawn(async () => 'sval'),
      g.spawn(async () => [1, 'two', 3n]),
      g.spawn(async () => ({ a: [1, { b: 'deep' }] })),
      g.spawn(async () => 999n),
    ]);
    check('T4 bigint #1', typeof rows[0] === 'bigint' && rows[0] === 12345n,
      'got=' + String(rows[0]));
    check('T4 undefined', rows[1] === undefined, 'got=' + String(rows[1]));
    check('T4 null', rows[2] === null, 'got=' + String(rows[2]));
    check('T4 object', rows[3] && rows[3].x === 1, show(rows[3]));
    check('T4 string', rows[4] === 'sval', 'got=' + String(rows[4]));
    check('T4 array', Array.isArray(rows[5]) && rows[5].length === 3 &&
      rows[5][0] === 1 && rows[5][1] === 'two' && rows[5][2] === 3n,
      show(rows[5]));
    check('T4 nested object', rows[6] && rows[6].a && rows[6].a[1] &&
      rows[6].a[1].b === 'deep', show(rows[6]));
    check('T4 bigint #2', typeof rows[7] === 'bigint' && rows[7] === 999n,
      'got=' + String(rows[7]));
  }

  // --- T5: interleaved resolve/reject sequence, no cross-contamination ----
  for (let round = 1; round <= 3; round++) {
    const rows = await Promise.all([
      outcome(g.spawn(async () => 'A')),
      outcome(g.spawn(async () => { throw new Error('E1'); })),
      outcome(g.spawn(async () => 42n)),
      outcome(g.spawn(async () => { throw new TypeError('E2'); })),
      outcome(g.spawn(async () => ({ v: 'C' }))),
      outcome(g.spawn(async () => { throw new RangeError('E3'); })),
    ]);
    check('T5 r' + round + ' row0 resolves A',
      rows[0].ok === true && rows[0].value === 'A', show(rows[0]));
    check('T5 r' + round + ' row1 rejects Error E1',
      rows[1].ok === false && rows[1].isError === true &&
      rows[1].name === 'Error' && rows[1].message === 'E1',
      show(rows[1]));
    check('T5 r' + round + ' row2 resolves 42n',
      rows[2].ok === true && rows[2].value === 42n, String(rows[2].value));
    check('T5 r' + round + ' row3 rejects TypeError E2',
      rows[3].ok === false && rows[3].isTypeError === true &&
      rows[3].message === 'E2', show(rows[3]));
    check('T5 r' + round + ' row4 resolves C',
      rows[4].ok === true && rows[4].value && rows[4].value.v === 'C',
      show(rows[4]));
    check('T5 r' + round + ' row5 rejects RangeError E3',
      rows[5].ok === false && rows[5].isRangeError === true &&
      rows[5].message === 'E3', show(rows[5]));
  }

  console.log('');
  const verdict =
    failures === 0 ? 'GT_SETTLE_FIDELITY_OK' : 'GT_SETTLE_FIDELITY_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_SETTLE_FIDELITY_FAIL failures=' + (failures + 1));
  process.exit(1);
});