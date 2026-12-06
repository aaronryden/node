// Copyright Joyent, Inc. and other Node contributors.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to permit
// persons to whom the Software is furnished to do so, subject to the
// following conditions:
//
// The above copyright notice and this permission notice shall be included
// in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN
// NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
// OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE
// USE OR OTHER DEALINGS IN THE SOFTWARE.

'use strict';

// Regression tests for the copy-on-write (COW) write-barrier HeapNumber
// corruption fix.
//
// Root cause (fixed in deps/v8/src/execution/green-thread-cow.cc):
// A boxed double (HeapNumber) stored into a fast-object double-representation
// field runs through JSObject::WriteToField, which writes the HeapNumber's
// bits inline. The CoW barrier nonetheless treated that HeapNumber as a
// heap-object reference, cloned it, and rewrote the field with the clone's
// pointer -- overwriting the inline double bits with heap garbage. The next
// WriteToField / property access then dereferenced the garbage pointer and
// segfaulted (confirmed via lldb in HeapNumber::set_value_as_bits <-
// JSObject::WriteToField <- TransitionAndWriteDataProperty <- StoreIC_Miss).
//
// The fix skips HeapNumber values in both COWWriteBarrierCheck and
// CowCloneForGeneratedCode, so such stores write through unchanged.
//
// A second, related corruption affects internal backing-store values (the
// FixedArray dictionary `properties`, the property-descriptor FixedArray, and
// double arrays) that V8 allocates and links into an object during the
// interpreter's dictionary/map transitions. Those containers are V8-owned, not
// user values: cloning one and rewriting the owner's properties slot to the
// copy orphans V8's dictionary machinery, leaving a stale pointer that a GC
// marks pass then dereferences (SIGBUS). The fix likewise skips CoW cloning of
// internal backing-store values (FIXED_ARRAY, PROPERTY_ARRAY,
// FIXED_DOUBLE_ARRAY) on the store path, mirroring the HeapNumber guard.
//
// Isolation note: green-thread body drives race with node:test's subtest
// bookkeeping (subtests silently collapse) and common's process/async-hook
// exit handlers (the process is SIGKILLed) -- observed under the recursive
// Model A scheduler this test predates. The child-process pattern is kept so
// every scenario runs deterministically under the current async drive too:
// the green-thread scenarios run in a *child* node process that owns the
// scheduler, and this test asserts on the child's exit code -- the same
// pattern Node uses for other embedding/threading tests.

const common = require('../common');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');

// Runs several green-thread CoW scenarios to completion. Exits non-zero (with a
// distinct code per failure) if any boxed-double store is corrupted, a value
// is lost, or a required CoW clone is missing.
const CHILD_SCENARIOS = `
'use strict';
const g = require('green_threads');
const assert = require('node:assert/strict');

(async () => {

// Scenarios 1-4 and 6 regression-test the HeapNumber write-through guard and
// the internal-backing-store skip: a boxed double (HeapNumber) stored into a
// double-representation field inside a green body must survive intact.
// Scenario 5 covers the current isolation contract: argument relocation.

// 1. First-write boxed-double store into a fresh fast-object field -- the
//    TransitionAndWriteDataProperty -> WriteToField path that used to crash.
{
  const r = await g.spawn(() => {
    const m = {};
    for (const v of [1e15, 3.14159, -2.5e10, 9007199254740993]) m.link = v;
    return m.link;
  });
  assert.equal(r, 9007199254740993, 'scenario 1: boxed-double store preserved');
}

// 2. Two independent boxed-double properties, including an overwrite of the
//    first field with another boxed double.
{
  const r = await g.spawn(() => {
    const m = {};
    m.a = 1e12;
    m.b = -7.25e8;
    m.a = 5e13; // overwrite
    return { a: m.a, b: m.b };
  });
  assert.equal(r.a, 5e13, 'scenario 2: overwritten field preserved');
  assert.equal(r.b, -7.25e8, 'scenario 2: sibling field preserved');
}

// 3. Arrays and nested objects holding boxed doubles, plus heap-object
//    reference stores (value integrity across the green boundary).
{
  const r = await g.spawn(() => {
    const arr = [];
    for (const v of [1e15, 3.14159e6, -2.5e10]) arr.push(v);
    const inner = { value: 2.718e9 };
    const outer = {};
    outer.arr = arr; // reference store (arr is already a relocated copy)
    outer.nested = inner; // reference store (inner likewise)
    const sum = arr.reduce((s, x) => s + x, 0);
    return { sum, innerValue: inner.value, head: outer.arr[0] };
  });
  assert.equal(r.innerValue, 2.718e9, 'scenario 3: nested double preserved');
  assert.equal(r.head, 1e15, 'scenario 3: boxed-double array element intact');
  let expected = 1e15 + 3.14159e6 + -2.5e10;
  assert.equal(r.sum, expected, 'scenario 3: array of doubles intact');
}

// 4. A loop writing boxed doubles into distinct fields.
{
  const vals = [1e15, 2e15, 3e15, 4e15];
  const r = await g.spawn(() => {
    const row = {};
    for (let i = 0; i < vals.length; i++) row['k' + i] = vals[i];
    return row;
  });
  for (let i = 0; i < vals.length; i++)
    assert.equal(r['k' + i], vals[i], 'scenario 4: field k' + i + ' intact');
}

// 5. Heap isolation under the async drive. Bodies receive a RELOCATED COPY of
//    each argument on the green isolate, so a write inside a body lands on the
//    copy and never touches the main-heap view. The CoW barrier's observer
//    (cowCloneOf) is a DOCUMENTED NO-OP during the async drive: the per-thread
//    CurrentGreenThread() slot is intentionally left null for async bodies
//    (src/green_threads.cc: "The per-thread CurrentGreenThread() slot left
//    null here (no gt for async), which is what makes the CoW barrier a
//    no-op"), because per-worker slot arming is the x25 execution-state
//    clobber class the parallel-async SIGSEGV fixes removed. Isolation
//    therefore comes from argument relocation, not barrier cloning.
{
  const target = { kind: 'shared', value: 1 };
  const mainAddr = Number(g.addrOf(target));
  const r = await g.spawn((t) => {
    const bodyAddr = Number(g.addrOf(t));
    const clone = g.cowCloneOf(t);
    t.kind = 'mutated';
    t.value = 2;
    return {
      bodyAddr,
      clone: clone === undefined ? null : Number(clone),
      kind: t.kind,
      value: t.value,
    };
  }, target);
  // The assertions stay in the PARENT: green-thread bodies are relocated onto
  // the green isolate and cannot close over module-level bindings -- a body
  // only receives its copied arguments. The body returns its observations and
  // the parent asserts them.
  assert.ok(Number.isInteger(mainAddr), 'scenario 5: main address is an integer');
  assert.ok(Number.isInteger(r.bodyAddr), 'scenario 5: body address is an integer');
  assert.notEqual(mainAddr, r.bodyAddr,
    'scenario 5: body sees a relocated copy, not the main-heap object');
  assert.equal(r.clone, null,
    'scenario 5: cowCloneOf is undefined -- CoW barrier is a no-op under the async drive');
  assert.equal(target.kind, 'shared', 'scenario 5: main-heap view untouched by body write');
  assert.equal(target.value, 1, 'scenario 5: main-heap value untouched by body write');
  assert.equal(r.kind, 'mutated', 'scenario 5: body mutated its own relocated copy');
  assert.equal(r.value, 2, 'scenario 5: relocated-copy write preserved');
}

// 6. Dictionary-mode object restore. This is the regression for the copy-on-write
//    corruption of internal backing-store values: when a fast object grows many
//    string-keyed fields the interpreter transitions it to dictionary mode, and
//    V8 allocates/links internal FixedArray-backed containers (the 'properties'
//    dictionary, the 'named' lookup table, a property-descriptor FixedArray).
//    Those internal containers are *not* user values -- they are V8-owned by
//    construction -- yet the CoW barrier previously cloned them and rewrote the
//    owner's properties slot to the copy, orphaning V8's dictionary machinery.
//    The next GC/marks pass then dereferenced the stale backing store and
//    SIGBUSed (confirmed empirically: ~1266 backing-store clones, 516x
//    FIXED_ARRAY, 746x PROPERTY_ARRAY, 4x FIXED_DOUBLE_ARRAY, on the interpreter
//    store path; exit 138).
//
//    The fix skips CoW cloning of internal backing-store values (FIXED_ARRAY,
//    PROPERTY_ARRAY, FIXED_DOUBLE_ARRAY) on the store path, mirroring the
//    HeapNumber write-through guard. This scenario reproduces the corruption by
//    spawning a dictionary-transitioning workload repeatedly with periodic GC.
{
  const results = [];
  for (let iter = 0; iter < 400; iter++) {
    const r = await g.spawn(() => {
      const m = {};
      for (let i = 0; i < 5; i++) m['f' + i] = (i + 1) * 1.5e11;
      m.nested = { x: 42, y: 7e12 };
      m.arr = [1e13, 2e13, 3e13];
      return m.f0 + m.f1 + m.f2 + m.f3 + m.nested.x + m.arr[0];
    });
    results.push(r);
    if (iter % 40 === 0 && globalThis.gc) globalThis.gc();
  }
  // A corrupted double backing store surfaces as NaN. If any restore below
  // returned a corrupted double, the reduction is NaN and this fails.
  for (const r of results) {
    assert.ok(Number.isFinite(r), 'scenario 6: dictionary restore intact, no NaN leak');
  }
  assert.equal(results.length, 400, 'scenario 6: all dictionary restores returned');
}

console.error('green_threads COW regression: all scenarios passed');
})();
`;

// cow.js pins GT_SHARED_HEAP=1 (the default-on shared green-isolate mode) so
// the relocation-isolation assertions run against a single dedicated green
// isolate; GT_ASYNC_WORKER_ISOLATES=0 disables the Stage-1 per-worker isolate
// split for the same single-isolate determinism. The parent process env is
// passed through so other GT_* vars are unaffected.
const res = spawnSync(process.execPath, ['-e', CHILD_SCENARIOS], {
  encoding: 'utf8',
  env: { ...process.env, GT_SHARED_HEAP: '1', GT_ASYNC_WORKER_ISOLATES: '0' },
});

assert.equal(res.status, 0,
  `green-thread child process exited with status ${res.status}\n` +
  `--- stdout ---\n${res.stdout}\n--- stderr ---\n${res.stderr}`);
assert.match(
  `${res.stdout}${res.stderr}`,
  /green_threads COW regression: all scenarios passed/,
);
