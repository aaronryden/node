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

// Fix C F2: deopt round-trip stability -- the x25 discipline probe.
//
// F1 proved the seam parks/resumes with live V8 state. F2's kill gate is
// "instability under deopt": the deoptimizer re-arms x25 (the V8
// execution-state register) from Isolate::CurrentExecutionStateBase() after
// every deopt (deps/v8/src/deoptimizer/deoptimizer.cc:1326-1328 under
// V8_ENABLE_GREEN_WORKER_EXECUTION_STATE). This test forces aggressive deopts
// (--deopt-every-n-times=1, traced with --trace-deopt) around thousands of
// seam park/resume rounds inside ONE green body: the body's hot function is
// optimized (Maglev -> TurboFan), deoptimized, on-stack-replaced, and
// deoptimized again WHILE interleaved with the seam. Every round must still
// return the correct service result, and the parent asserts that deopts
// ACTUALLY occurred -- a probe with zero deopts would be vacuous.
//
// Single worker (GT_NUM_WORKERS=1): the deterministic x25 resume proof mode
// (cf. test-green-threads-p2-abi-proof.js). Forced deopt makes the optimizer
// write Code state again (the M2 UpdateCode race class that the one-time
// warmup neutralizes); a single worker removes that confounder so the signal
// is the seam+deopt interaction alone.
//
// ARM64-only (the seam asm is ARM64-only for the F1/F2 spike; the x64 restore
// is gated OFF with an honest note -- see GreenSeamService / GreenSeamTest in
// src/green_threads.cc).

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');

// The seam asm is ARM64-only for the F1/F2 spike. Skip elsewhere rather than
// fail -- this is an arch-specific stability probe.
if (process.arch !== 'arm64') {
  console.log('# skip: green_threads seam-f2 deopt round-trip is ARM64-only (F2)');
} else {
  // Shared-heap green-isolate mode: the path on which the green-realm globals
  // (gtSeamTest, ...) are installed on the body context (same premise as the
  // F1 test and every working gtRead test).
  const SEAM_ENV = {
    ...process.env,
    GT_SEAM_F1: '1',
    GT_SHARED_HEAP: '1',
    GT_ASYNC_WORKER_ISOLATES: '0',
    GT_NUM_WORKERS: '1',
  };

  // 5000 rounds is the validated working set: it drives `hot` through
  // Maglev -> TurboFan optimization + OSR + repeated eager deopts under
  // --deopt-every-n-times=1, interleaved with the seam parks.
  const ROUNDS = 5000;

  const CHILD = `
'use strict';
const g = require('green_threads');

(async () => {
  const ROUNDS = ${ROUNDS};
  const acc = await g.spawn(async () => {
    // \`hot\` is defined INSIDE the body: a function-bearing value captured from
    // the parent realm is skipped by the closure lift, so the hot target must
    // be body-local to be called (and optimized/deoptimized) here. The same
    // boundary ("no module scope") means module-scope function-bearing values
    // -- e.g. the assert module -- are NOT usable inside a body, so the round
    // checks below use explicit throws instead.
    function hot(x) { return gtSeamTest(x); }
    let sum = 0;
    for (let i = 0; i < ROUNDS; i++) {
      const input = 20 + (i % 1000);
      const v = hot(input);
      if (v.serviceRan !== true) throw new Error('service did not run on round ' + i);
      if (v.result !== input * 2 + 1) throw new Error('bad result on round ' + i + ': ' + v.result);
      sum += v.result;
    }
    return sum;
  });

  // Post-seam V8 health after thousands of parks + opt/deopt churn: heavy
  // heap allocation + a compute body must still work. If x25/x26 or a
  // HandleScope were corrupted by the switch or a stale re-arm, this is where
  // it crashes -- not inside the trampoline.
  const junk = [];
  for (let i = 0; i < 20000; i++) junk.push({ i, pad: 'p'.repeat(16) });
  const compute = await g.spawn(() => {
    let a = 0;
    for (let i = 0; i < 200000; i++) a ^= (i * 2654435761) >>> 0;
    return a;
  });
  if (typeof compute !== 'number') throw new Error('compute body did not settle with a number');

  console.log('green_threads seam-f2 ok rounds=' + ROUNDS + ' acc=' + acc);
})().catch((e) => { console.error(e); process.exit(1); });
`;

  const res = spawnSync(
      process.execPath,
      ['--deopt-every-n-times=1', '--trace-deopt', '-e', CHILD],
      { encoding: 'utf8', timeout: 120000, env: SEAM_ENV },
  );
  assert.equal(
      res.status, 0,
      `child exited status ${res.status} (signal ${res.signal})\n` +
      `--- stdout (tail) ---\n${String(res.stdout).slice(-4000)}\n` +
      `--- stderr (tail) ---\n${String(res.stderr).slice(-4000)}`,
  );
  const out = `${res.stdout}${res.stderr}`;
  assert.match(out, /green_threads seam-f2 ok/);

  // Self-proving: the probe is only meaningful if deopts actually occurred.
  // --trace-deopt emits "[bailout (...): begin. deoptimizing 0x... ...]" lines.
  const deopts = (out.match(/deoptimizing/g) || []).length;
  assert.ok(
      deopts > 0,
      'expected forced deopts during the probe, saw 0 -- the x25 re-arm path ' +
      '(deoptimizer.cc CurrentExecutionStateBase) would not have been exercised',
  );

  console.error(
      `green_threads seam-f2: seam stable under forced deopt ` +
      `(${ROUNDS} rounds, ${deopts} deopts observed)`,
  );
}