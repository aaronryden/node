'use strict';
// Phase-0 baseline repro: a green body that requires a NATIVE module (fs).
// EXPECTED on current (shared-group) build: FATAL GetRootForNonJSReceiver
// (is_green=0, map_type=0xe4) — native-context root is null on the shared heap.
// After Phase 1 (redesign green_thread_mode so native_context is set per
// green-body entry): this body must run to completion and print the round-trip.
const g = require('green_threads');
const OUT = '/tmp/gt_p0_fs_write.txt';

function _rm() { try { require('fs').rmSync(OUT); } catch (_) {} }

async function body(kind, out) {
  const m = require(kind);              // native module inside a green body
  m.writeFileSync(out, 'gt-p0-fatal');
  const back = m.readFileSync(out, 'utf8');
  // Force a mark-compact GC to expose the null-root trace on the 8t heap.
  const sink = [];
  for (let i = 0; i < 1200000; i++) sink.push({ a: new ArrayBuffer(8), b: m });
  return { ok: back === 'gt-p0-fatal', held: !!m, sinkLen: sink.length };
}

_rm();
const p = g.spawn(body, 'fs', OUT);
const started = Date.now();
p.then((r) => {
  const dt = Date.now() - started;
  console.log('[main] RESOLVED', JSON.stringify(r), 'dt=', dt);
  process.exit(0);
}).catch((e) => {
  console.log('[main] CAUGHT', (e && e.stack) || e);
  process.exit(1);
});
