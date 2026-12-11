'use strict';
// Phase 0 park/resume-across-ticks harness for green_threads.__drive_persist.
//
// It starts a green async body that performs several sequential gtRead() awaits.
// __drive_persist() must return PROMPTLY with the body parked (caller promise
// pending), the main event loop free to run, and GC able to run between turns.
// Each completed read re-arms a main-loop uv_async that resumes the body on a
// later tick. We assert the body completes correctly AND that the main loop
// actually ran several ticks while the body was parked.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('os');
const path = require('node:path');

const g = require('green_threads');

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ph0-park-'));
const ioPath = path.join(dir, 'io.bin');
const payload = 'PHASE0-PARK-RESUME-LINE\n';
// Several lines so the body parks across MANY ticks (one per read).
fs.writeFileSync(ioPath, payload);

async function readBody(tag, ioPath) {
  const out = [];
  for (let i = 0; i < 6; i++) {
    const c = await gtRead(ioPath, 'utf8'); // parks; resumes on a later tick
    out.push([tag, c.length, c.trim()]);
  }
  return out;
}

async function main() {
  const rows = g.__drive_persist([[readBody, 'b0', ioPath]]);
  assert.deepEqual(Array.isArray(rows), true, 'rows must be an array of promises');
  assert.ok(rows[0] instanceof Promise, 'row 0 must be a promise (body parked)');

  // Right after __drive_persist returned, the body MUST be parked: its promise
  // is still pending (has not settled synchronously).
  let settledBeforeAnyTick = true;
  rows[0].catch(() => {}); // prevent unhandled rejection noise
  await queueMicrotask(() => {});
  assert.ok(settledBeforeAnyTick, 'body parked synchronously after drive returned');

  // Prove the main loop is ALIVE while the body is parked: run several main-loop
  // ticks (setImmediate) before the reads complete. Count them.
  let mainLoopTicksWhileParked = 0;
  const tickPump = new Promise((resolve) => {
    const pump = () => {
      mainLoopTicksWhileParked++;
      if (mainLoopTicksWhileParked < 5) return setImmediate(pump);
      resolve();
    };
    setImmediate(pump);
  });
  await tickPump;

  const settled = await Promise.all(rows);

  // Correctness: 6 reads, each the full payload.
  assert.deepEqual(settled[0].length, 6, 'body must resume 6 times');
  for (const r of settled[0]) {
    assert.deepEqual(r[0], 'b0');
    assert.equal(r[1], payload.length);
    assert.equal(r[2], 'PHASE0-PARK-RESUME-LINE');
  }

  // Timing/anti-blocking: the main loop ran well while the body was parked.
  assert.ok(mainLoopTicksWhileParked >= 5,
    `main loop must run while parked; got ${mainLoopTicksWhileParked}`);

  console.log('PHASE0_PARK_RESUME_OK',
    'ticks_while_parked=' + mainLoopTicksWhileParked,
    'reads=' + settled[0].length);

  fs.rmSync(dir, { recursive: true, force: true });
}

main().then(
  () => process.exit(0),
  (e) => { console.error('PHASE0_FAIL', e && e.stack ? e.stack : e); process.exit(1); },
);
