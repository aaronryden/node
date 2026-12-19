'use strict';
// =============================================================================
// X7.3a regression gate: CONCURRENT persistent spawn + in-body RPC race.
//
// The X7.3a deadlock (plans/green-threads-x73a-deadlock.md): main's PersistDrive
// blocks on g_green_mutator_lock (ScopeMut :9438) while a drive worker holds that
// same lock for its per-body iteration (:8450) AND blocks in EmbRpcRoundTrip's
// cv wait for main to service the RPC queue -- main cannot service because it is
// blocked on the lock the worker holds. CORRECTED SCOPE (proven by this gate):
// the persistent path takes the coarse mutator lock UNCONDITIONALLY -- the
// per_worker_isolates opt-out (:6681) gates only the ONE-SHOT path -- so the
// deadlock reproduces in EVERY mode (default AND GT_SHARED_HEAP=1; verified
// rc=124 hang in both pre-fix). GT_ASYNC_WORKER_ISOLATES is irrelevant here.
//
// Shape (the leak-probe maximizer that produced the original hang):
//   30 rounds x K=8 g.spawn() calls in ONE tight synchronous JS block -- no
//   await between spawns, so main stays inside the spawn loop while worker #1
//   picks up set #1 and its body's FIRST statement (require('fs') bridged RPC)
//   parks the worker in the cv wait. Per spawn: fresh PassThrough sink (the
//   proven shape from the original repro), drained + closed after the round.
//   Hang detection is LAYERED: a per-round 4s watchdog catches RPC-level hangs
//   (event loop still alive -> timer fires -> CHECK-FAIL + exit 3), but a FULL
//   deadlock wedge stops the event loop in native code and NO JS timer can
//   fire (the original leak-probe hang proved this: 30s watchdog, 6-min zombie)
//   -- for that class the backstop is run_one's 20s timeout (rc=124) / an
//   external `timeout` wrapper. Pre-fix standalone proof uses `timeout`.
//
// EXPECTATION:
//   pre-fix (before X7.3a fix E): HANGS in BOTH modes -- default AND
//     GT_SHARED_HEAP=1 (verified: rc=124 via external timeout in both; the
//     event loop is wedged in native code so no JS timer can fire -- run_one's
//     20s timeout rc=124 is the in-suite signal).
//   post-fix: BOTH modes pass -- spawn returns rows synchronously; the locked
//     green prime is deferred to a uv_async retry that never blocks the loop.
//
// Run: GT_SHARED_HEAP=1 out/Release/node tests/green-threads-conduit/
//      gt_concurrent_spawn_rpc.js   (acceptance gate 28, wired with fix E)
// =============================================================================

const fsMain = require('fs');
const os = require('os');
const path = require('path');
const { PassThrough } = require('stream');
const g = require('green_threads');

const FIXTURE = path.join(os.tmpdir(), 'gt-concurrent-spawn-rpc-fixture.txt');
const ROUNDS = 30;
const K = 8;
const BUDGET = 4096;

{
  const rows = [];
  for (let i = 0; i < 50; i++) rows.push('concurrent-spawn-line-' + i);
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

// The body: FIRST statement after the auto-park yield is the bridged require('fs')
// RPC (parks the worker in EmbRpcRoundTrip's cv wait -- the deadlock's other
// half), then a createReadStream whose 'data' events write to conn.
async function body(filePath, i, conn) {
  const fs = require('fs'); // RPC path, in-body -- THE park point
  const s = fs.createReadStream(filePath, { highWaterMark: 64 * 1024 });
  let bytes = 0;
  await new Promise((resolve) => {
    s.on('data', (c) => {
      bytes += c.length;
      conn.write(c);
    });
    s.on('end', resolve);
    s.on('error', resolve);
  });
  return { i, bytes };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function drainAndClose(channel) {
  for (let n = 0; n < 100; n++) {
    channel.flush();
    const q = channel.query();
    const pend = channel.pending();
    if ((q.overflow_bytes || q.out_pipe_bytes || pend) === 0) break;
    await sleep(2);
  }
  try { channel.close(); } catch (_) { /* already closed */ }
}

async function runRound(round) {
  const settles = [];
  const channels = [];
  // THE MAXIMIZER: K spawns in one tight synchronous block -- no await between
  // them. Main stays inside PersistDrive for spawn #N+1 while worker #1 drives
  // body #1 into its first RPC.
  for (let i = 0; i < K; i++) {
    const sink = new PassThrough({ highWaterMark: 16 });
    sink.on('data', () => {}); // keep the sink drained
    const { promise, channel } = g.spawn(body, [FIXTURE, i], {
      res: sink,
      budget: BUDGET,
    });
    channels.push(channel);
    settles.push(promise);
  }
  const results = await Promise.all(settles);
  for (const ch of channels) await drainAndClose(ch);
  await sleep(20); // set-close chain settles before the next round
  return results;
}

// Per-round watchdog: catches RPC-level hangs (loop alive). A FULL deadlock
// wedge stops the loop in native code -- no JS timer can fire then (run_one's
// 20s timeout / external `timeout` is the backstop for that class). The timer
// is cleared when the round settles, and the rejection is pre-handled, so a
// completed round can never crash the process with an unhandled rejection.
async function runRoundGuarded(round) {
  let wd;
  const wdPromise = new Promise((_, reject) => {
    wd = setTimeout(
      () => reject(new Error('round ' + round + ' watchdog-hang')),
      4000,
    );
    wd.unref();
  });
  wdPromise.catch(() => {}); // never unhandled
  try {
    return await Promise.race([runRound(round), wdPromise]);
  } finally {
    clearTimeout(wd);
  }
}

(async () => {
  let completed = 0;
  let totalResults = 0;
  for (let round = 0; round < ROUNDS; round++) {
    await runRoundGuarded(round);
    completed += 1;
    totalResults += K;
  }
  check(
    'concurrent-spawn:rpc-race ' + ROUNDS + 'x' + K + ' tight spawns',
    completed === ROUNDS,
    `rounds=${completed}/${ROUNDS} spawns=${totalResults}`,
  );

  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  const verdict =
    failures === 0 ? 'GT_CONC_SPAWN_RPC_OK' : 'GT_CONC_SPAWN_RPC_FAIL';
  console.log(verdict + ' failures=' + failures);
  process.exit(failures === 0 ? 0 : 1);
})().catch((e) => {
  console.error('CHECK-FAIL ' + ((e && e.message) || e));
  console.log('GT_CONC_SPAWN_RPC_FAIL failures=' + (failures + 1));
  try { fsMain.unlinkSync(FIXTURE); } catch (_) { /* best-effort */ }
  process.exit(3);
});