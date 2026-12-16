'use strict';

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

// Tier-1 in-body require suite (plans/green-inbody-require.md §5, T1-T12):
// require('<userland .js/.cjs>') inside a green worker body compiles and
// executes the module IN-BODY with CJS semantics, while builtins / .json /
// .mjs / native keep the emb-RPC path.
//
// Convention deviation from the plan: every child except T2 is a FILE-ENTRY
// spawn (test/fixtures/green-threads/inbody_entry.js, mode via argv[2]).
// The plan used `-e` children, but in-body require under `node -e` hangs in
// the pre-change build -- GreenCaptureEmbLoader rooted nothing without
// process.mainModule, so the pump gated on an empty ctx persistent and the
// require RPC blocked with no servicer. The capture extension in this change
// (unconditional ctx root + globalThis.module fallback anchor) is what makes
// -e work; T2 still exercises that path directly, and every other case rides
// the proven file-entry path so one capture regression cannot mask the rest.
//
// File-entry children run with cwd = test/parallel (NOT the fixtures dir):
// a worker's './x' specifier succeeding there proves the §3.2 resolution
// base is the ENTRY module's dir, not cwd.

const common = require('../common');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');

const FIXTURES = path.join(__dirname, '..', 'fixtures', 'green-threads');
const ENTRY = path.join(FIXTURES, 'inbody_entry.js');
const UTIL_ABS = path.join(FIXTURES, 'inbody_util.js');

const ENV = { ...process.env, GT_SHARED_HEAP: '1', GT_NUM_WORKERS: '4' };

function runChild(args, opts) {
  const res = spawnSync(process.execPath, args, {
    encoding: 'utf8',
    timeout: 60000,
    env: ENV,
    ...opts,
  });
  assert.equal(
    res.status, 0,
    `child exited with status ${res.status} signal ${res.signal}` +
    `${res.error ? ' error ' + res.error : ''}\n` +
    `--- args ---\n${JSON.stringify(args)}\n` +
    `--- stdout ---\n${res.stdout}\n--- stderr ---\n${res.stderr}`);
  let parsed;
  try {
    parsed = JSON.parse(res.stdout.trim());
  } catch (e) {
    assert.fail(
      `child stdout is not JSON: ${JSON.stringify(res.stdout)}` +
      `\n--- stderr ---\n${res.stderr}`);
  }
  assert.equal(
    parsed.ok, true,
    `child reported failure: ${parsed.err}\n--- stderr ---\n${res.stderr}`);
  return parsed.out;
}

// One file-entry mode, cwd = test/parallel (see header: proves the entry-dir
// resolution base, not cwd).
function runMode(mode, ...extra) {
  return runChild([ENTRY, mode, ...extra], { cwd: __dirname });
}

// T1 -- absolute-path feed: the worker requires the fixture by ABSOLUTE path
// (passed via argv); resolution passes it through, the .js branch feeds the
// source in-body.
{
  const out = runMode('t1', UTIL_ABS);
  assert.equal(out, 'hi', 'T1: absolute-path feed ran in-body');
}

// T2 -- cwd-relative feed under `node -e`: mainModule is absent, so the
// captured anchor falls back to the eval wrapper module (filename
// '<cwd>/[eval]') and relative specifiers resolve against cwd -- the
// documented fallback rule (§3.1 step 3). This is also the case the capture
// extension fixes (pre-change: in-body require under -e hung).
{
  const child = `
'use strict';
const g = require('green_threads');
(async () => {
  const worker = () => {
    const u = require('./inbody_util.js');
    return u.toRawText('<p>hi</p>');
  };
  const r = await g.spawn(worker);
  process.stdout.write(JSON.stringify({ ok: true, out: r }) + '\\n');
})().catch((e) => {
  process.stdout.write(
    JSON.stringify({ ok: false, err: String((e && e.message) || e) }) + '\\n');
});
`;
  const res = spawnSync(process.execPath, ['-e', child], {
    encoding: 'utf8',
    cwd: FIXTURES,
    timeout: 60000,
    env: ENV,
  });
  assert.equal(
    res.status, 0,
    `T2 child exited with status ${res.status} signal ${res.signal}` +
    `${res.error ? ' error ' + res.error : ''}\n` +
    `--- stdout ---\n${res.stdout}\n--- stderr ---\n${res.stderr}`);
  const parsed = JSON.parse(res.stdout.trim());
  assert.equal(parsed.ok, true, `T2 child reported: ${parsed.err}`);
  assert.equal(parsed.out, 'hi', 'T2: cwd-relative feed ran in-body');
}

// T3 -- mainModule-relative feed: the entry requires './inbody_util.js'
// inside a worker; it resolves against the entry module's dir (the fixtures
// dir) -- the magical base.
{
  const out = runMode('t3');
  assert.equal(out, 'hi', 'T3: entry-dir-relative feed ran in-body');
}

// T4 -- builtins unchanged: both `node:os` and bare `os` ride the RPC path.
{
  const out = runMode('t4');
  const parts = String(out).split('|');
  assert.equal(parts.length, 2, `T4: expected platform|platform, got ${out}`);
  assert.ok(parts[0].length > 0, 'T4: node:os platform non-empty');
  assert.equal(parts[0], parts[1], 'T4: node:os and os agree');
}

// T5 -- hybrid dep: the fed util internally requires node:os; the platform
// string crosses back through the RPC fallback.
{
  const out = runMode('t5');
  assert.equal(out, require('node:os').platform(),
    'T5: fed module reached a builtin via the injected require');
}

// T6 -- nested feed with base discrimination: the fed util lives in a
// SUBDIRECTORY and requires its sibling by relative specifier; success proves
// the injected require anchors at the FED MODULE's dir -- the entry dir would
// resolve the differently-marked fixtures-dir sibling and fail.
{
  const out = runMode('t6');
  assert.equal(out, 'nested-sub-ok',
    'T6: nested feed anchored at the fed module dir');
}

// T7 -- registry identity: two requires of the same path in one body are the
// SAME exports object (register-before-run cache).
{
  const out = runMode('t7');
  assert.equal(out, true, 'T7: double require returned the identical object');
}

// T8 -- in-body execution: the fed util's threadWho() (g.threadId() called
// inside the module) equals the worker's own g.threadId() -- proving the
// module ran on the worker's thread, not emb/main. Secondary: two concurrent
// workers' thread ids differ (GT_NUM_WORKERS=4); drive distribution is not
// guaranteed, so the timing-parallelism fallback (wall < 1.6x single spin)
// stands in when both bodies landed on one worker.
{
  const out = runMode('t8');
  assert.equal(out.who1, out.self1,
    'T8: fed module A ran on the worker thread (threadWho === g.threadId)');
  assert.equal(out.who2, out.self2,
    'T8: fed module B ran on the worker thread (threadWho === g.threadId)');
  assert.ok(
    out.who1 !== out.who2 || out.concMs < 1.6 * out.singleMs,
    `T8 secondary: distinct worker threads expected, got who1=${out.who1} ` +
    `who2=${out.who2} singleMs=${out.singleMs} concMs=${out.concMs}`);
}

// T9 -- cycles (A <-> B): settles within the timeout with partial-export
// semantics -- B saw A's mid-load {} exports; no hang, no crash.
{
  const out = runMode('t9');
  assert.equal(out.name, 'a', 'T9: cycle A settled');
  assert.equal(out.bName, 'b', 'T9: cycle B settled');
  assert.equal(out.saw, true, 'T9: B saw A partial exports (cycle semantics)');
}

// T10 -- errors: missing file and syntax-error fixture reject cleanly with
// message text, and the process SURVIVES (a later require still works).
{
  const out = runMode('t10');
  assert.match(out.e1, /Cannot find module/,
    `T10: missing-file rejection expected MODULE_NOT_FOUND text, got ${out.e1}`);
  assert.match(out.e2, /inbody_syntax_error/,
    `T10: syntax-error rejection expected the module name, got ${out.e2}`);
  assert.match(out.e2, /threw/,
    `T10: syntax-error rejection expected the threw envelope, got ${out.e2}`);
  assert.equal(out.ok, 'inbody-util-ok',
    'T10: process survived -- later require still works');
}

// T11 -- .mjs unchanged: the feed branch excludes .mjs (/.c?js$/ only), so
// require() keeps the RPC path -- and Node >=22.12 require(esm) RESOLVES a
// synchronous ESM graph (the plan's ERR_REQUIRE_ESM expectation was stale
// for Node 26). The namespace export crosses the wire as a described value.
{
  const out = runMode('t11');
  assert.ok(out !== null && typeof out === 'object',
    `T11: expected the .mjs namespace via the RPC path, got ${JSON.stringify(out)}`);
  assert.equal(out.marker, 'inbody-esm-ok',
    `T11: .mjs namespace marker expected, got ${JSON.stringify(out)}`);
}

// T12 -- .json unchanged: parsed data crosses the RPC path as a plain
// inlined clone.
{
  const out = runMode('t12');
  assert.equal(out.hello, 'world', 'T12: json feed parsed (hello)');
  assert.equal(out.n, 42, 'T12: json feed parsed (n)');
}
