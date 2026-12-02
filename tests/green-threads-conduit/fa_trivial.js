// Repro / regression for green_threads.__drive_persist (g.conduitDrive path).
//
// Two shapes, both driven through native.__drive_persist:
//   (a) a NO-AWAIT body: proves a body that never parks still settles via
//       __drive_persist (the report's "hang" scenario) -- resolves with the
//       body's return value.
//   (b) a body that THROWS: proves the rejection reason reaches the caller
//       faithfully. Before the fix the thrown Error's non-enumerable name/message
//       were dropped by CopyValueAcross->GreenCapture and the caller rejected with
//       an empty object {} ; after the fix it rejects with a faithful Error whose
//       class + message are preserved.
'use strict';
const g = require('green_threads');
const assert = require('assert');

async function noAwaitReturn(id) { return { ok: 1 }; }
async function noAwaitThrow(id) { throw new Error('boom-from-no-await'); }

function driveOne(body) {
  return new Promise((resolve) => {
    const ep = g.create_conduit_endpoint();
    const rows = g.__drive_persist([[body, ep.id]]);
    let settled = false;
    const finish = (tag, v) => {
      if (settled) return; settled = true;
      try { g.close_conduit_endpoint(ep); } catch (_) {}
      resolve({ tag, v });
    };
    Promise.all(rows).then(
      (vals) => finish('RESOLVED', vals[0]),
      (err) => finish('REJECTED', err),
    );
    const t = setTimeout(() => finish('HANG', null), 6000);
    t.unref?.();
  });
}

async function main() {
  const rA = await driveOne(noAwaitReturn);
  assert.strictEqual(rA.tag, 'RESOLVED', 'no-await body must settle (not hang)');
  assert.deepStrictEqual(rA.v, { ok: 1 }, 'no-await return value must match');

  const rB = await driveOne(noAwaitThrow);
  assert.strictEqual(rB.tag, 'REJECTED', 'throwing body must reject the caller');
  assert.ok(rB.v instanceof Error, 'rejection must be an Error, not {}');
  assert.notStrictEqual(rB.v, {} && typeof rB.v === 'object' && Object.keys(rB.v).length === 0,
    'rejection must not be an empty object');
  assert.strictEqual(rB.v.message, 'boom-from-no-await', 'rejection message preserved');

  console.log('FA_TRIVIAL_OK noAwaitReturn=' + JSON.stringify(rA.v) +
    ' noAwaitThrow=' + rB.v.constructor.name + ':' + rB.v.message);
}
main().then(() => process.exit(0)).catch((e) => {
  console.error('FA_TRIVIAL_FAIL', e && e.stack ? e.stack : e);
  process.exit(1);
});
