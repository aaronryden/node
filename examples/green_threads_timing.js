// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Green-thread timing harness.
//
//   ./out/Release/node examples/green_threads_timing.js
//
// Spawns N green threads, each doing a chunk of CPU work (iterative BigInt
// Fibonacci, the same CPU profile as the HTTP demo) and yielding between chunks
// so the scheduler interleaves them. It logs the wall-clock execution span of
// every green thread, then answers one question rigorously:
//
//   Do these N green threads do the work faster than one thread would?
//
// Proof: it runs the IDENTICAL total work (N * CHUNKS chunks) as a plain
// synchronous loop on the embedding thread and compares wall times. These
// bodies are SYNC green threads: cooperative coroutines that interleave on
// one C++ stack (no setjmp/longjmp -- see src/green_threads.cc and
// lib/green_threads.js), so the green-thread wall time is ~= the synchronous
// baseline. Sync bodies give you heap ISOLATION (copy-on-write views), not
// multi-core speedup; ASYNC bodies are the parallel story -- they are driven
// by the GT_NUM_WORKERS OS-worker pool with per-worker green isolates (see
// green_threads_README.md, "Async bodies that run in parallel").
//
// Tunables (env): GT_TIMING_THREADS, GT_TIMING_CHUNKS,
//   GT_TIMING_FIB_PER_CHUNK, GT_TIMING_YIELD_EVERY.

'use strict';

const green_threads = require('green_threads');
const { performance } = require('node:perf_hooks');

const NUM_THREADS = Number(process.env.GT_TIMING_THREADS || '12');
const CHUNKS = Number(process.env.GT_TIMING_CHUNKS || '30');
const FIB_PER_CHUNK = Number(process.env.GT_TIMING_FIB_PER_CHUNK || '4000');
const YIELD_EVERY = Number(process.env.GT_TIMING_YIELD_EVERY || '1');
// Resolved OS-worker count mirrors the async drive in src/green_threads.cc:
// use GT_NUM_WORKERS when set (> 0), else the host core count. The drive caps
// this at the number of bodies, so it is a true upper bound on parallelism.
// NOTE (§8 endgame): the sync pool + cooperative yield() interleave are gone;
// bodies run async on the drive workers and yield() is now a no-op, so this
// harness measures async-drive parallelism, not cooperative nesting.
const os = require('node:os');
const numWorkers = (Number(process.env.GT_NUM_WORKERS) || 0) > 0
  ? Number(process.env.GT_NUM_WORKERS)
  : os.cpus().length;

// CPU work for one chunk. fib() keeps BigInt exact and grows the operand size,
// so the later iterations are genuinely expensive -- a fair analog to the fib
// HTTP demo.
function fib(n) {
  let a = 0n;
  let b = 1n;
  for (let i = 0; i < n; i++) {
    const t = a + b;
    a = b;
    b = t;
  }
  return a;
}

// Runs as a green-thread body: CHUNKS chunks of fib, yielding between them.
function body(chunkSize, yieldEvery) {
  // Bodies run in the green realm, where `performance` is not defined; the
  // ms-resolution wall clock there is Date.now().
  const start = Date.now();
  let last = 0n;
  for (let c = 0; c < chunkSize; c++) {
    last = fib(FIB_PER_CHUNK);
    if (yieldEvery > 0 && c % yieldEvery === 0) green_threads.yield();
  }
  // dur spans from this body's first resume to its completion; with cooperative
  // nesting these spans overlap, which is exactly the interleave we visualize.
  return { dur: Date.now() - start };
}

function timeWork(fn) {
  const t = performance.now();
  const value = fn();
  return { value, ms: performance.now() - t };
}

async function main() {
  // Warm up the fib JIT so per-thread timings aren't skewed by first-call
  // compilation on the earliest-resuming body.
  fib(FIB_PER_CHUNK);

  // Baseline: the exact same total work (NUM_THREADS * CHUNKS chunks) as a
  // plain synchronous loop on the embedding thread.
  const baseline = timeWork(() => {
    let last = 0n;
    for (let j = 0; j < NUM_THREADS; j++)
      for (let c = 0; c < CHUNKS; c++) last = fib(FIB_PER_CHUNK);
    return last;
  });

  // Green threads: NUM_THREADS bodies, each doing CHUNKS chunks, interleaving
  // via yield(). Same total work, same embedding thread.
  const t0 = performance.now();
  // spawnAll resolves to one { dur } per body, in task order.
  const results = await green_threads.spawnAll(
    Array.from({ length: NUM_THREADS }, () => [body, CHUNKS, YIELD_EVERY]),
  );
  const cow = performance.now() - t0;

  console.log(
    `\n=== green-thread timing: ${NUM_THREADS} threads, ${CHUNKS} chunks each`,
  );
  console.log(
    `   (each "span" is one body's wall time from first resume to completion;`,
  );
  console.log(
    `    they overlap because the scheduler runs them cooperatively on 1 thread)\n`,
  );
  for (let i = 0; i < results.length; i++)
    console.log(`  gt-${i}: ${results[i].dur.toFixed(1)} ms`);
  console.log('  ----------------------------------------');
  console.log(
    `  synchronous baseline (same work, 1 real thread): ${baseline.ms.toFixed(1)} ms`,
  );
  console.log(`  green_threads.spawnAll wall time              : ${cow.toFixed(1)} ms`);
  const ratio = baseline.ms > 0 ? cow / baseline.ms : 0;
  console.log(`  green / sync                                  : ${ratio.toFixed(2)}`);
  console.log(`  resolved OS threads (GT_NUM_WORKERS)          : ${numWorkers}`);
  if (ratio < 0.75) {
    console.log(
      '\n  => PARALLEL: green threads ran on multiple OS threads and finished',
      'faster than the single-thread baseline -- true GT parallel processing.',
    );
  } else {
    console.log(
      '\n  => SERIAL: green threads spent ~ the same wall time as doing the\n' +
      '     work on one thread. SYNC bodies interleave cooperatively on one\n' +
      '     stack, so there is no multi-core speedup; ASYNC bodies run on the\n' +
      '     GT_NUM_WORKERS OS-worker pool (green_threads_README.md,\n' +
      '     "Async bodies that run in parallel").'
    );
  }
}

main().catch((err) => { console.error(err); process.exitCode = 1; });
