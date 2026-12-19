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

// Fix C F1: context-switch seam feasibility -- the in-V8 integration test.
//
// The standalone spike (plans/green-threads-fixc-seam-spike.cc) proved the asm
// primitive (full callee-saved save incl. V8's x25 execution-state / x26 root,
// stack switch, resume) in isolation. This test runs the SAME switch inside a
// REAL V8 native callback: a green body calls the test-only `gtSeamTest`
// global, whose trampoline (GreenSeamTest, src/green_threads.cc) saves the
// machine context, switches sp onto a fresh stack, runs a fake inline service
// there (integer-only -- no V8, no allocation, so NO GC can fire while parked;
// GC survival of parked frames is F3 work), resumes, and returns the value.
//
// What this proves that the spike could not: the seam survives with REAL V8
// state live (x25/x26 holding real execution-state/root pointers, an active
// HandleScope, the isolate mid-native-callback). If the switch corrupted
// x25/x26 or the handle scope, the post-resume V8 allocation in the trampoline
// -- and every subsequent body/GC in this process -- would crash or misbehave.
//
// The seam path is flag-gated (GT_SEAM_F1); with the flag unset `gtSeamTest`
// is inert and echoes its input (the gate check below). ARM64-only for F1.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');

// The seam asm is ARM64-only for F1 (x64 restore is deferred to F2). Skip
// elsewhere rather than fail -- this is an arch-specific feasibility probe.
if (process.arch !== 'arm64') {
  console.log('# skip: green_threads seam-f1 context-switch seam is ARM64-only (F1)');
} else {
  // Shared-heap green-isolate mode (GT_SHARED_HEAP=1): the path on which the
  // green-realm globals (gtRead, gtSeamTest, ...) are installed on the body
  // context -- the same premise every working gtRead test uses. Under serial
  // GT_SHARED_HEAP=0, spawn does not install these globals, so a body that
  // references gtSeamTest would hit a ReferenceError. The seam is a
  // machine-level primitive independent of the heap model, and its service is
  // integer-only (no V8 allocation), so no allocation-driven GC can fire while
  // parked (full GC-survival of parked frames under shared-heap is F3 work).
  const SEAM_ENV = {
    ...process.env,
    GT_SEAM_F1: '1',
    GT_SHARED_HEAP: '1',
    GT_ASYNC_WORKER_ISOLATES: '0',
    GT_NUM_WORKERS: '2',
  };

  // The child runs the seam repeatedly inside a green body, then hammers the
  // heap + runs a compute body to prove V8 is healthy after every park.
  const CHILD = `
'use strict';
const g = require('green_threads');
const assert = require('node:assert/strict');

(async () => {
  const ROUNDS = 3;
  for (let i = 0; i < ROUNDS; i++) {
    const input = 20 + i;
    // gtSeamTest is a bare green-realm global (installed like gtRead). It parks
    // this body mid-native-callback (machine-level stack switch onto a fresh
    // stack), runs the fake inline service (result = input*2+1), resumes, and
    // returns { gated, serviceRan, input, result }.
    const r = await g.spawn((x) => gtSeamTest(x), input);
    assert.equal(r.gated, false, 'seam path enabled (GT_SEAM_F1 set)');
    assert.equal(r.serviceRan, true, 'inline service ran on the switched stack');
    assert.equal(r.input, input, 'input round-tripped through the seam');
    assert.equal(r.result, input * 2 + 1, 'service result returned through the seam');
  }

  // Post-seam V8 health: heavy heap allocation + a compute body must still work
  // after three parks. If x25/x26 or a HandleScope were corrupted by the switch,
  // this is where it crashes -- not inside the trampoline.
  const junk = [];
  for (let i = 0; i < 20000; i++) junk.push({ i, pad: 'p'.repeat(16) });
  const compute = await g.spawn(() => {
    let a = 0;
    for (let i = 0; i < 200000; i++) a ^= (i * 2654435761) >>> 0;
    return a;
  });
  assert.equal(typeof compute, 'number', 'compute body settled after the seam rounds');

  console.log('green_threads seam-f1 ok');
})().catch((e) => { console.error(e); process.exit(1); });
`;

  // Gate check: WITHOUT GT_SEAM_F1 the probe is inert and returns its input
  // unchanged (sentinel), proving the seam path is off by default.
  const GATE_CHILD = `
'use strict';
const g = require('green_threads');
const assert = require('node:assert/strict');
(async () => {
  const r = await g.spawn((x) => gtSeamTest(x), 7);
  assert.equal(r, 7, 'gated-off probe echoes the input sentinel (no seam, no service)');
  console.log('green_threads seam-f1 gate ok');
})().catch((e) => { console.error(e); process.exit(1); });
`;

  function runChild(script, env) {
    const res = spawnSync(process.execPath, ['-e', script], {
      encoding: 'utf8',
      timeout: 60000,
      env,
    });
    assert.equal(
        res.status, 0,
        `child exited status ${res.status} (signal ${res.signal})\n` +
        `--- stdout ---\n${res.stdout}\n--- stderr ---\n${res.stderr}`,
    );
    return res;
  }

  const seam = runChild(CHILD, SEAM_ENV);
  assert.match(`${seam.stdout}${seam.stderr}`, /green_threads seam-f1 ok/);

  // Gate child: same deterministic env but WITHOUT GT_SEAM_F1.
  const { GT_SEAM_F1, ...gateEnv } = SEAM_ENV;
  const gate = runChild(GATE_CHILD, gateEnv);
  assert.match(`${gate.stdout}${gate.stderr}`, /green_threads seam-f1 gate ok/);

  console.error(
      'green_threads seam-f1: context-switch seam proven in-V8 ' +
      '(seam rounds + gated-off sentinel)',
  );
}