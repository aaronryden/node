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

// Owning-boundary guards for the two worker-reachable embedding RPC entries
// that arm handles on uv_default_loop() with caller state:
//   1. green_threads.__drive_persist (PersistDrive, src/green_threads.cc)
//      -- pins the CALLER's isolate as the detached RPC service target.
//   2. green_threads.create_conduit_endpoint (FnCreateEndpoint,
//      src/green_conduit_endpoint.cc) -- arms the endpoint's service async,
//      reached FIRST by any conduit spawn (spawnConduit -> conduit() ->
//      create_conduit_endpoint -> __drive_persist).
// Both entries are main-thread-only by construction (the bindings install
// per-Environment), but that invariant used to live only in a comment: a
// worker-thread caller would race the main loop's uv_run with a foreign
// uv_async_init AND make the main thread service a foreign Environment's emb
// RPC after that Environment may already be draining its cleanup queue. This
// is GAP Row 2b of the teardown-exclusivity hard gate (plans/
// crypto-per-env-root-cert-store.md §4.5): the owning-boundary fix lands
// first, as its own emb-scoped change.
//
// Each guard (the entry function's first statement) compares pthread_self()
// against a main-thread id captured at static-init time and rejects a
// foreign-thread caller with a TypeError BEFORE any state mutation. This test
// proves both halves in one child process:
//   (a) WORKER-PATH: a node:worker_threads Worker running (1) the conduit
//       spawn form -- rejected at create_conduit_endpoint before any arm --
//       and (2) the direct __drive_persist form -- rejected at PersistDrive
//       itself, before the GT_SHARED_HEAP check -- is rejected cleanly with
//       the guards' "main thread" TypeErrors.
//   (b) MAIN-PATH sanity: the SAME conduit spawn on the child's own main
//       thread still settles to 1 -- the guards do not break the legitimate
//       path.
//
// The guards are arch-independent (pthread_self compares), so unlike the
// ARM64-only seam tests there is NO arch skip.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');

// Same env pins as test-green-threads-seam-f1.js: shared-heap green-isolate
// mode (the path on which the persistent drive + conduit arms are live), a
// deterministic worker count, and the per-worker isolates opt-out (the seam
// test's pin -- keeps the drive topology fixed across machines).
const GUARD_ENV = {
  ...process.env,
  GT_SHARED_HEAP: '1',
  GT_ASYNC_WORKER_ISOLATES: '0',
  GT_NUM_WORKERS: '2',
};

// The worker source is SELF-CONTAINED: it requires green_threads itself and
// builds the conduit body inline. No module-scope function-bearing value
// crosses the green-body closure lift (the documented F1 hazard -- a captured
// value is re-parsed into fresh green code that never carries its native
// methods), and `assert` is unavailable inside a green body, so the body is a
// bare `async () => 1` that captures nothing. The worker reports the spawn's
// settle-or-reject outcome as a single message; the child asserts on it.
const WORKER_SRC = `
'use strict';
const { parentPort } = require('node:worker_threads');
const g = require('green_threads');

// Probe 1 (conduit form): trailing plain object {} -> spawnConduit ->
// create_conduit_endpoint -> __drive_persist. The owning-boundary guard at
// create_conduit_endpoint rejects the worker-thread call BEFORE any
// uv_async_init on the child's main loop (that arm used to be unguarded -- a
// foreign uv_async_init racing the child's main uv_run). The rejection
// surfaces as a synchronous throw or a rejected promise depending on
// spawnConduit's wrapping; the child accepts either.
try {
  const h = g.spawn(async () => 1, [], {});
  h.promise.then(
    (v) => parentPort.postMessage({ probe: 'conduit', msg: 'UNEXPECTED-SETTLE:' + v }),
    (e) => parentPort.postMessage({ probe: 'conduit', msg: String((e && e.message) || e) }),
  );
} catch (e) {
  parentPort.postMessage({ probe: 'conduit', msg: String((e && e.message) || e) });
}

// Probe 2 (direct form): hits the PersistDrive owning-boundary guard itself
// (its first statement, before the GT_SHARED_HEAP check). Synchronous
// TypeError; an accept here is the latent-UB path the guard exists to close.
try {
  g.__drive_persist([[async () => 1]]);
  parentPort.postMessage({ probe: 'persist', msg: 'UNEXPECTED-ACCEPT' });
} catch (e) {
  parentPort.postMessage({ probe: 'persist', msg: String((e && e.message) || e) });
}
`;

// The child runs both paths and prints a single marker line on success. It
// exits 0 explicitly (the conduit endpoints it opens are ref'd handles on the
// child's main loop, so the loop would not drain on its own).
const CHILD = `
'use strict';
const g = require('green_threads');
const { Worker } = require('node:worker_threads');
const assert = require('node:assert/strict');

const WORKER_SRC = ${JSON.stringify(WORKER_SRC)};

(async () => {
  // (a) WORKER-PATH: both owning-boundary guards reject worker-thread calls.
  // Each guard is its entry function's first statement, so it fires before
  // the GT_SHARED_HEAP check -- the messages name the main thread. The child
  // collects one message per probe, order-independent.
  const msgs = {};
  await new Promise((resolve, reject) => {
    const w = new Worker(WORKER_SRC, { eval: true });
    const t = setTimeout(
        () => reject(new Error('worker-path timeout')), 20000);
    w.on('message', (m) => {
      msgs[m.probe] = m.msg;
      if (msgs.conduit !== undefined && msgs.persist !== undefined) {
        clearTimeout(t);
        resolve();
      }
    });
    w.on('error', (e) => { clearTimeout(t); reject(e); });
    w.on('exit', (c) => {
      clearTimeout(t);
      reject(new Error('worker exited code=' + c + ' before messaging'));
    });
  });
  assert.match(msgs.conduit, /main thread/,
      'worker-thread conduit spawn must be rejected by the owning-boundary guard, got: ' + msgs.conduit);
  assert.match(msgs.persist, /main thread/,
      'worker-thread __drive_persist must be rejected by the owning-boundary guard, got: ' + msgs.persist);

  // (b) MAIN-PATH sanity: the same conduit spawn on the child's main thread
  // settles to 1. greenConduitBody injects only a trivial Promise.resolve()
  // yield, so a body that captures nothing and returns 1 settles without any
  // conn I/O -- this proves the guards do not break the legitimate path.
  const h = g.spawn(async () => 1, [], {});
  const v = await h.promise;
  assert.equal(v, 1, 'main-thread conduit spawn settles to 1');

  console.log('green_threads persist-drive-guard: worker calls rejected cleanly ' +
      '(conduit: ' + msgs.conduit + ' | persist: ' + msgs.persist +
      '), main call settled ' + v);
  process.exit(0);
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

const guard = runChild(CHILD, GUARD_ENV);
assert.match(
    `${guard.stdout}${guard.stderr}`,
    /green_threads persist-drive-guard: worker calls rejected cleanly/,
);

console.error(
    'green_threads persist-drive-guard: worker-thread conduit + __drive_persist ' +
    'calls rejected by the owning-boundary guards; main-thread conduit path intact',
);
