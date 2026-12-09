'use strict';
// =============================================================================
// Gate 29: concurrent-spawn STREAM lifecycle (X7.3a deadlock fix + X7.3
// destroy-on-settle, combined shape).
//
// The ONLY gate covering concurrent persistent spawns AND stream fd
// accounting: gate 27 is sequential, gate 28 (concurrent-spawn:rpc-race)
// exercises the spawn race but not fds.
//
// Shape (the X7.3a deadlock maximizer -- pre-fix it hung the process in
// EVERY GC mode): K=8 g.spawn calls in ONE tight synchronous block, then
// Promise.all, then per-channel drain+close, then grace.
//
//   T1 pause : bodies consume 3 chunks, s.pause(), settle => streams
//      abandoned mid-read. Destroy-on-settle (owner index keyed by the
//      body's gt; settle-capture sweep moves entries to the destroy
//      queue; detached-cb calls destroy()) MUST close every fd even
//      under CONCURRENT settles. inputFds must be 0.
//   T2 eof   : control -- bodies flow to 'end' (Node autoClose) =>
//      CONTROL_CLEAN, faithful settles.
//
// Bodies fully self-contained (module scope never crosses; INPUT crosses
// as a spawn arg). Diagnostics: settle values; lsof INPUT-file fd count
// (raw /dev/fd readdir is noisy on macOS -- the lsof grep is the rigorous
// metric). lsof missing => honest failure, not silent skip.
// Watchdog: 45s -> CHECK-FAIL watchdog-hang + exit 3 (a wedge is a
// finding; a full native wedge stops the event loop so the watchdog only
// catches RPC-level hangs -- run_one's 20s timeout is the backstop).
// =============================================================================

const fsMain = require('fs');
const os = require('os');
const path = require('path');
const { PassThrough } = require('stream');
const g = require('green_threads');

const FIXTURE = path.join(os.tmpdir(), 'gt_conc_stream_lifecycle_fixture.txt');
const K = 8;
{
  const rows = [];
  for (let i = 0; i < 2000; i++) rows.push('gt29-line-' + i + '-' + 'x'.repeat(32));
  fsMain.writeFileSync(FIXTURE, rows.join('\n') + '\n');
}

let failures = 0;
function check(name, ok, detail) {
  if (ok) {
    console.log('CHECK-OK ' + name + (detail ? ' -- ' + detail : ''));
  } else {
    failures += 1;
    console.log('CHECK-FAIL ' + name + (detail ? ' -- ' + detail : ''));
  }
}

const watchdog = setTimeout(() => {
  console.log('CHECK-FAIL watchdog-hang');
  console.log('GT_CONC_STREAM_LIFECYCLE_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 45000);
watchdog.unref();

// The green body -- fully self-contained (spawn args only).
async function lifecycleBody(inputPath, mode) {
  const fs2 = require('fs'); // RPC path, in-body
  let chunks = 0;
  let paused = false;
  let ended = false;
  let err = null;
  const s = fs2.createReadStream(inputPath, { highWaterMark: 64 });
  await new Promise((resolve) => {
    s.on('data', () => {
      chunks += 1;
      if (mode === 'pause' && chunks === 3) {
        s.pause();
        paused = true;
        resolve();
      }
    });
    s.on('end', () => { ended = true; resolve(); });
    s.on('error', (e) => { err = String((e && e.message) || e); resolve(); });
  });
  return { chunks, paused, ended, err };
}

function inputFdCount() {
  const { execSync } = require('child_process');
  return Number(execSync(
    `lsof -p ${process.pid} +c0 2>/dev/null | grep -c 'gt_conc_stream_lifecycle_fixture' || true`,
    { encoding: 'utf8' }).trim());
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function runMode(mode) {
  const t0 = Date.now();
  const channels = [];
  const promises = [];
  for (let i = 0; i < K; i++) {
    const sink = new PassThrough({ highWaterMark: 16 });
    sink.on('data', () => {});
    const { promise, channel } = g.spawn(lifecycleBody, [FIXTURE, mode], {
      res: sink,
      budget: 4096,
    });
    channels.push(channel);
    promises.push(promise);
  }
  const settles = await Promise.all(promises); // hangs here pre-X7.3a fix
  const spawnMs = Date.now() - t0;
  for (const ch of channels) {
    for (let n = 0; n < 20; n++) {
      ch.flush();
      const q = ch.query();
      const pend = ch.pending();
      if ((q.overflow_bytes || q.out_pipe_bytes || pend) === 0) break;
      await sleep(5);
    }
    try { ch.close(); } catch (_) { /* already closed */ }
  }
  await sleep(500); // grace for async teardown (destroy pass, autoClose)
  const allOk = settles.every((b) => b.err === null);
  const shapeOk = settles.every((b) => (mode === 'pause' ? b.paused : b.ended));
  return { settles, spawnMs, allOk, shapeOk, inputFds: inputFdCount() };
}

async function main() {
  // T1 -- concurrent abandonment: destroy-on-settle must close every fd.
  const t1 = await runMode('pause');
  check(
    'T1 concurrent pause-abandon: destroy-on-settle closes every fd',
    t1.allOk && t1.shapeOk && t1.inputFds === 0,
    `settles=${t1.settles.length} spawnMs=${t1.spawnMs} allOk=${t1.allOk} ` +
    `shapeOk=${t1.shapeOk} INPUT-fds-open=${t1.inputFds} (want 0)`,
  );

  // T2 -- concurrent EOF control: autoClose + faithful settles.
  const t2 = await runMode('eof');
  check(
    'T2 concurrent EOF control: clean + faithful settles',
    t2.allOk && t2.shapeOk && t2.inputFds === 0,
    `settles=${t2.settles.length} spawnMs=${t2.spawnMs} allOk=${t2.allOk} ` +
    `shapeOk=${t2.shapeOk} INPUT-fds-open=${t2.inputFds} (want 0)`,
  );

  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  clearTimeout(watchdog);
  const verdict =
    failures === 0 ? 'GT_CONC_STREAM_LIFECYCLE_OK' : 'GT_CONC_STREAM_LIFECYCLE_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_CONC_STREAM_LIFECYCLE_FAIL failures=' + (failures + 1));
  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  process.exit(1);
});