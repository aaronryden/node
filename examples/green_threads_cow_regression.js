// Copyright 2025 the V8 project authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Regression demo: green-thread heap isolation under the async drive.
//
// History: the CoW deep-clone machinery once re-created arbitrary heap objects
// (exotic types such as JS Map instances, MAP_TYPE) with JSObject::NewWithMap.
// Cloning those objects is invalid and silently corrupted the heap, so
// concurrent green-thread work returned wrong files. The fix restricted the
// deep copy to value types and plain JSObject/JSArray wrappers -- exactly the
// types HeapRefTable::IsCowCloneableRootType accepts -- so every other type
// (functions, proxies, Maps, Sets, strings, BigInts, ...) stayed shared and
// was never cloned.
//
// That filter still exists in V8 for the CoW write barrier -- but under the
// current all-async architecture the barrier is a DOCUMENTED NO-OP during the
// drive (src/green_threads.cc: the per-thread CurrentGreenThread() slot is
// intentionally left null for async bodies, "which is what makes the CoW
// barrier a no-op"; arming it per-worker is the x25 execution-state clobber
// class the parallel-async SIGSEGV fixes removed). Heap isolation for green
// bodies now comes from ARGUMENT RELOCATION: every body receives relocated
// copies of its arguments on the dedicated green isolate, so body writes
// never touch the main-heap view, and exotic objects never traverse a
// deep-clone path at all.
//
// This file exercises that contract and exits non-zero on any failure:
//   node examples/green_threads_cow_regression.js

const green_threads = require('green_threads');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');

let failures = 0;
function check(condition, message) {
  if (condition) {
    console.log('  ok  -', message);
  } else {
    console.error('  FAIL-', message);
    failures++;
  }
}

function fib(n) {
  let a = 0n;
  let b = 1n;
  for (let i = 0; i < n; i++) {
    const t = a + b;
    a = b;
    b = t;
  }
  return a;
}

(async () => {
  // -------------------------------------------------------------------------
  // 1. Plain-object relocation isolation: the body mutates its own relocated
  //    copy; the main-heap view is untouched.
  // -------------------------------------------------------------------------
  console.log('[1] plain-object relocation isolation');
  const sharedObj = { value: 42 };
  const cw = await green_threads.spawn((shared) => {
    const own = { payload: shared };
    own.payload.value += 1000;
    return {
      selfValue: own.payload.value,
      cloneUndef: green_threads.cowCloneOf(shared) === undefined,
    };
  }, sharedObj);
  check(cw.selfValue === 1042, 'body reads/mutates its own relocated copy (42 + 1000 = 1042)');
  check(sharedObj.value === 42, 'main-thread view is untouched (42)');
  check(cw.cloneUndef === true,
    'cowCloneOf is undefined -- the CoW barrier is a no-op under the async drive');

  // -------------------------------------------------------------------------
  // 2. Arrays are relocated per body: the main-heap array stays untouched.
  // -------------------------------------------------------------------------
  console.log('[2] array relocation isolation');
  const sharedArr = [1, 2, 3];
  const ar = await green_threads.spawn((arr) => {
    arr.push(999);
    return { length: arr.length };
  }, sharedArr);
  check(ar.length === 4, 'body sees its own extended array (4)');
  check(sharedArr.length === 3, 'main-thread array unchanged (3)');

  // -------------------------------------------------------------------------
  // 3. Nested structures: deep relocation keeps the main-heap view intact.
  // -------------------------------------------------------------------------
  console.log('[3] nested-structure isolation');
  const nested = { n: 5, arr: [1e15, 2], obj: { deep: true } };
  const nr = await green_threads.spawn((x) => {
    x.n += 1;
    x.arr[0] = 9e15;
    x.obj.deep = false;
    return { n: x.n, head: x.arr[0], deep: x.obj.deep };
  }, nested);
  check(nr.n === 6 && nr.head === 9e15 && nr.deep === false,
    'body mutated its own deep copy');
  check(nested.n === 5 && nested.arr[0] === 1e15 && nested.obj.deep === true,
    'main-heap nested view untouched');

  // -------------------------------------------------------------------------
  // 4. Exotic arguments do NOT arrive functional: a Map argument is relocated
  //    as a plain shell (no .set), so green bodies must pass plain data across
  //    the boundary. (Under the old CoW deep-clone machinery a Map was never
  //    cloneable -- the root-cause corruption class -- and is unreachable by
  //    design now: the barrier that could clone it is a no-op on the drive.)
  // -------------------------------------------------------------------------
  console.log('[4] exotic arguments (Map) do not arrive functional');
  const mr = await green_threads.spawn((m) => {
    return { hasSet: typeof m.set === 'function' };
  }, new Map([['a', 1]]));
  check(!mr.hasSet, 'Map argument arrives degraded -- pass plain data across the boundary');

  // -------------------------------------------------------------------------
  // 5. Concurrent load: N green bodies each fib() + write a temp file via the
  //    inline require RPC (the only require path); every file must hold the
  //    correct value. This is the shape that crashed before the CoW fixes.
  // -------------------------------------------------------------------------
  console.log('[5] concurrent fib -> file load');
  const COUNT = 20;
  const fibN = 40;
  const expected = fib(fibN).toString();
  const files = await green_threads.spawnAll(
    Array.from({ length: COUNT }, () => [async (n) => {
      const fsx = require('fs');
      const osx = require('os');
      const pathx = require('path');
      const cryptox = require('crypto');
      let a = 0n;
      let b = 1n;
      for (let i = 0; i < n; i++) {
        const t = a + b;
        a = b;
        b = t;
      }
      const file = pathx.join(osx.tmpdir(),
        `fib-${cryptox.randomBytes(4).toString('hex')}.txt`);
      fsx.writeFileSync(file, a.toString());
      return pathx.basename(file);
    }, fibN]));
  let correct = 0;
  for (const f of files) {
    const full = path.join(os.tmpdir(), f);
    const contents = fs.readFileSync(full, 'utf8');
    fs.rmSync(full);
    if (contents === expected) correct++;
  }
  check(correct === COUNT,
    `all ${COUNT} concurrent files hold the correct value (${correct}/${COUNT})`);

  console.log(failures === 0 ? '\nREGRESSION PASS' : `\nREGRESSION FAIL (${failures} checks)`);
  process.exit(failures === 0 ? 0 : 1);
})();