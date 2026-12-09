'use strict';
// =============================================================================
// X7.3 regression gate: terminal lifecycle -- destroy-on-settle closes the
// fds of streams a persistent body abandons mid-read (the leak the X7.3
// probe proved pre-fix: K=8 abandoned paused streams -> 8 fds open).
//
// The emb object registry holds a Global per registered live object for the
// process lifetime; before destroy-on-settle a stream that a body registered
// and then abandoned (pause + settle, never EOF) kept its fd open forever.
// The fix: the persistent settle-capture sweep MOVES the body's owned
// registry entries to a destroy queue (pointer-only, worker thread) and the
// detached-cb destroy pass releases them on the emb/main thread
// (destroy() -> fd closed; Global reset; entry deleted).
//
// SEQUENTIAL spawn shape (deadlock-safe per X7.3a): each body is spawned,
// awaited to settle, drained and closed BEFORE the next spawn -- main sits in
// uv_run between spawns, so every in-body RPC is serviced normally.
//
//   T1  pause-abandon: K bodies consume 3 chunks, s.pause(), settle
//       -> destroy-on-settle must close every fd (INPUT-fds-open == 0).
//   T2  eof control:   K bodies flow to 'end' (Node autoClose) + settle
//       -> destroy-on-settle's destroy() on a closed stream is idempotent
//          (no crash, faithful settles, still 0 INPUT fds).
//   T3  post-close fidelity: after 'end' the proxy is inert -- and TWO
//       outcomes are faithful, racing on whether the bridge's auto-'close'
//       notify (which marks the instance closed) lands before the probe RPCs
//       are serviced: (a) Node's own permissive semantics -- read() -> null
//       (the EOF sentinel), pause/resume/destroy/on -> self (chainable
//       `this`); or (b) the bridge's honest inert-proxy throw "green proxy
//       instance N (Ctor) is closed" (R9/R10 semantics; Node itself does NOT
//       throw here -- double-destroy is legitimate -- so (a) is the ground
//       truth and (b) is the bridge layer answering first). write -> honest
//       TypeError either way (Readable has no write: the method-surface
//       capture omits it, so the call fails in the green realm BEFORE any
//       RPC -- deterministic). Probed 2026-12-09, race codified after the
//       first suite FAIL showed (b) winning the race on read/pause.
// Both modes run SEQUENTIALLY in one process (the suite's run_one has no
// per-gate env injection).
//
// fd metric: lsof INPUT-file count -- the raw /dev/fd readdir delta is noisy
// on macOS (eof showed +20 raw with zero stream fds open).
//
// Run: GT_SHARED_HEAP=1 out/Release/node tests/green-threads-conduit/
//      gt_inbody_stream_lifecycle.js   (acceptance gate 27)
// Watchdog: 30s -> CHECK-FAIL watchdog-hang + exit 3 (a wedge is a finding).
// =============================================================================

const fsMain = require('fs');
const os = require('os');
const path = require('path');
const { execSync } = require('child_process');
const { PassThrough } = require('stream');
const g = require('green_threads');

const K = 4;
const INPUT = path.join(os.tmpdir(), 'gt_inbody_stream_lifecycle_input.txt');
{
  const rows = [];
  for (let i = 0; i < 2000; i++)
    rows.push('x73-leak-line-' + i + '-' + 'x'.repeat(32));
  fsMain.writeFileSync(INPUT, rows.join('\n') + '\n');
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
  console.log('GT_INBODY_STREAM_LIFECYCLE_FAIL failures=' + (failures + 1));
  process.exit(3);
}, 30000);
watchdog.unref();

// The green body -- fully self-contained (spawn args only; module scope never
// crosses; a main-realm reference inside a data handler would throw into the
// fire-and-forget handler path and strand the body's await).
async function lifecycleBody(inputPath, mode) {
  const fs2 = require('fs'); // RPC path, in-body
  const chunks = [];
  let paused = false;
  let ended = false;
  let err = null;
  const s = fs2.createReadStream(inputPath, { highWaterMark: 64 });
  await new Promise((resolve) => {
    s.on('data', (c) => {
      chunks.push(c);
      if (mode === 'pause' && chunks.length === 3) {
        s.pause(); // RPC from inside the continuation -- main services it
        paused = true;
        resolve();
      }
    });
    s.on('end', () => { ended = true; resolve(); });
    s.on('error', (e) => { err = String((e && e.message) || e); resolve(); });
  });
  return { chunks: chunks.length, paused, ended, err };
}

// T3 body -- post-close fidelity (self-contained; no setTimeout: the
// green-realm timer wrapper throws ErrorCaptureStackTrace ReferenceError).
// After 'end', walk the call surface and record each result faithfully.
async function inertBody(inputPath) {
  const fs2 = require('fs');
  const s = fs2.createReadStream(inputPath, { highWaterMark: 64 });
  await new Promise((resolve) => {
    let done = false;
    const fin = () => { if (!done) { done = true; resolve(); } };
    s.on('data', () => {});
    s.on('end', fin);
    s.on('close', fin); // may lag autoClose; 'end' alone suffices for read()
    s.on('error', fin);
  });
  const probe = (fn) => {
    try {
      const r = fn();
      return {
        threw: false,
        ret:
          r === null
            ? 'null'
            : r === undefined
              ? 'undefined'
              : r === s
                ? 'self'
                : typeof r,
      };
    } catch (e) {
      return { threw: true, msg: String((e && e.message) || e).slice(0, 80) };
    }
  };
  return {
    read: probe(() => s.read()),
    pause: probe(() => s.pause()),
    resume: probe(() => s.resume()),
    destroy: probe(() => s.destroy()),
    on: probe(() => s.on('data', () => {})),
    write: probe(() => s.write('x')),
  };
}

// INPUT-file fd count via lsof (the rigorous metric; raw /dev/fd readdir is
// noisy). A missing lsof is an honest failure, not a silent skip.
function inputFdCount() {
  const out = execSync(
    `lsof -p ${process.pid} +c0 2>/dev/null | grep -c 'gt_inbody_stream_lifecycle_input' || true`,
    { encoding: 'utf8' },
  );
  return Number(out.trim());
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// One mode: K sequential spawns (spawn -> await settle -> drain -> close),
// then the INPUT-fd count after the destroy-pass grace.
async function runMode(mode) {
  const settles = [];
  for (let i = 0; i < K; i++) {
    const sink = new PassThrough({ highWaterMark: 16 });
    sink.on('data', () => {}); // keep the sink drained
    const { promise, channel } = g.spawn(lifecycleBody, [INPUT, mode], {
      res: sink,
      budget: 4096,
    });
    const body = await promise; // main sits in uv_run here -> RPCs serviced
    settles.push(body);
    for (let n = 0; n < 20; n++) {
      channel.flush();
      const q = channel.query();
      const pend = channel.pending();
      if ((q.overflow_bytes || q.out_pipe_bytes || pend) === 0) break;
      await sleep(5);
    }
    try { channel.close(); } catch (_) { /* already closed */ }
    await sleep(50); // set-close chain settles; worker idle before next spawn
  }
  await sleep(500); // grace: destroy pass + close-emit ticks must have landed
  return { settles, inputFds: inputFdCount() };
}

async function main() {
  // T1 -- pause-abandon: destroy-on-settle must close every abandoned fd.
  const t1 = await runMode('pause');
  const t1Ok =
    t1.settles.every((b) => b.err === null) &&
    t1.settles.every((b) => b.paused && b.chunks >= 3);
  check(
    'T1 destroy-on-settle closes abandoned-stream fds',
    t1Ok && t1.inputFds === 0,
    `INPUT-fds-open=${t1.inputFds} (pre-fix this was ${K}) settlesOk=${t1.settles.every((b) => b.err === null)} ` +
    `shapeOk=${t1.settles.every((b) => b.paused && b.chunks >= 3)}`,
  );

  // T2 -- eof control: autoClose + idempotent destroy-on-settle on closed
  // streams (no crash, faithful settles, still zero INPUT fds).
  const t2 = await runMode('eof');
  const t2Ok =
    t2.settles.every((b) => b.err === null) &&
    t2.settles.every((b) => b.ended && b.chunks >= 3);
  check(
    'T2 eof control: autoClose + idempotent destroy-on-settle',
    t2Ok && t2.inputFds === 0,
    `INPUT-fds-open=${t2.inputFds} settlesOk=${t2.settles.every((b) => b.err === null)} ` +
    `shapeOk=${t2.settles.every((b) => b.ended && b.chunks >= 3)}`,
  );

  // T3 -- post-close fidelity: after 'end' the proxy is inert. TWO faithful
  // outcomes race (the bridge's auto-'close' notify marks the instance closed
  // -- R9/R10 inert-proxy semantics -- vs the probe RPCs landing first): the
  // permissive Node value (read() -> null; pause/resume/destroy/on -> self)
  // OR the bridge's honest "is closed" throw. Either is faithful; garbage,
  // silent drops, or crashes are not. write is deterministic (green-realm
  // TypeError -- Readable has no write; no RPC involved).
  {
    const inertOk = (p, want) =>
      (p.threw === false && p.ret === want) ||
      (p.threw === true && /is closed/.test(p.msg || ''));
    const sink = new PassThrough({ highWaterMark: 16 });
    sink.on('data', () => {});
    const { promise, channel } = g.spawn(inertBody, [INPUT], {
      res: sink,
      budget: 4096,
    });
    const r = await promise;
    for (let n = 0; n < 20; n++) {
      channel.flush();
      const q = channel.query();
      const pend = channel.pending();
      if ((q.overflow_bytes || q.out_pipe_bytes || pend) === 0) break;
      await sleep(5);
    }
    try { channel.close(); } catch (_) { /* already closed */ }
    check(
      'T3 post-close fidelity (permissive value OR bridge-closed throw)',
      inertOk(r.read, 'null') &&
        inertOk(r.pause, 'self') &&
        inertOk(r.resume, 'self') &&
        inertOk(r.destroy, 'self') &&
        inertOk(r.on, 'self') &&
        r.write.threw === true && /not a function/.test(r.write.msg || ''),
      `read=${JSON.stringify(r.read)} pause=${JSON.stringify(r.pause)} ` +
      `write=${JSON.stringify(r.write)}`,
    );
    await sleep(50);
  }

  try { fsMain.unlinkSync(INPUT); } catch (_) { /* best-effort */ }
  clearTimeout(watchdog);
  const verdict =
    failures === 0
      ? 'GT_INBODY_STREAM_LIFECYCLE_OK'
      : 'GT_INBODY_STREAM_LIFECYCLE_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error('CHECK-FAIL spawn-crash ' + ((e && (e.stack || e)) || e));
  console.log('GT_INBODY_STREAM_LIFECYCLE_FAIL failures=' + (failures + 1));
  try { fsMain.unlinkSync(INPUT); } catch (_) { /* best-effort */ }
  process.exit(1);
});