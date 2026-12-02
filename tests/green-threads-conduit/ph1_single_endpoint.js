'use strict';
// Phase 1 conduit harness (native endpoint OUTSIDE the V8 heap).
//
// Correctness anchor: create ONE native endpoint on the main thread, hand a
// local wrapper to a green async body, and assert the body's wrapper and the
// main-loop wrapper address the SAME endpoint -- shared identity, not just
// equal values. The body rebuilds its wrapper from the endpoint id (a Number),
// which is all that crosses CoW at spawn; the endpoint itself is native state
// never captured, so it cannot be cloned/duplicated. A write performed from
// inside the body is observed through the main-loop wrapper.
//
// NOTE: the green body must not reference any BridgedModuleNames token
// (assert/performance/... ) in its source, or DetectEmbeddingRealm routes the
// body onto the embedding realm (SetupAndRunAsyncBody) instead of the green
// isolate -- that path never sets caller_isolate and the persist driver would
// fault. All checks live in main(), outside the body.
const assert = require('node:assert/strict');
const g = require('green_threads');

// 1. Endpoint created once on the main thread; carries a validated id.
const ep = g.create_conduit_endpoint();
assert(ep !== null && typeof ep === 'object', 'endpoint must be an object');
const mainId = ep.id;
assert(Number.isInteger(mainId) && mainId > 0, 'endpoint must carry a valid id');
// A fresh wrapper on the SAME isolate for the same id addresses the same
// endpoint: rebuild-by-id is deterministic, not value-equal.
const epAgain = g.__wrap_conduit_endpoint(mainId);
assert(epAgain.id === mainId, 're-wrapped wrapper must report the same id');

// 2+3. One async green body references the endpoint by id only (no bridged
// module token in its source). It rebuilds its green wrapper from the id and
// writes through it; the main wrapper observes the same writes.
async function conduitBody(id) {
  const gw = __wrap_conduit_endpoint(id);
  gw.write('chunk-from-green');
  gw.write('second-chunk');
  return { id, writes: 2 };
}

async function main() {
  const [res] = await Promise.all(g.__drive_persist([[conduitBody, mainId]]));

  // Shared identity + CoW-exemption: the main wrapper sees exactly what the green
  // body wrote through the SAME endpoint. If CoW had cloned the endpoint at
  // spawn, ep.drain() would be empty here.
  const drained = ep.drain();
  assert(Array.isArray(drained) && drained.length === 2,
    'shared endpoint must observe both green writes: ' + JSON.stringify(drained));
  assert.deepStrictEqual(drained, ['chunk-from-green', 'second-chunk'],
    'green writes must arrive in order through the single shared endpoint');
  assert(res.id === mainId && res.writes === 2,
    'body must observe the SAME endpoint id across CoW and write twice');

  // 4. Distinct endpoints are isolated (id is the key); close() is guarded.
  const other = g.create_conduit_endpoint();
  other.write('only-on-other');
  assert(ep.drain().length === 0, 'a distinct endpoint must not leak into ep');
  assert(other.drain()[0] === 'only-on-other', 'other endpoint must be its own');

  ep.close();
  ep.write('should-be-dropped');
  assert(ep.drain().length === 0, 'a closed endpoint must drop further writes');

  console.log('PHASE1_OK',
    'mainId=' + mainId,
    'sharedIdentity=' + (drained.length === 2),
    'isolated=' + (other.id !== mainId));
}

main().then(
  () => process.exit(0),
  (e) => { console.error('PHASE1_FAIL', e && e.stack ? e.stack : e); process.exit(1); },
);
