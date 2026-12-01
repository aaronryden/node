// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Green threads integration.
//
// This module exposes the V8 green-thread scheduler together with its
// copy-on-write (COW) heap isolation. It is a thin, documented wrapper over
// the native binding, which you can also reach directly via
// `internalBinding('green_threads')`.
//
// Execution model
// ---------------
// Green threads are cooperative and run on the embedding thread using recursive
// entry calls (no setjmp/longjmp, no OS threads). A body runs until it either
// returns or calls `green_threads.yield()`. When a body yields, the scheduler
// runs the next green thread on the same C++ stack; control returns to the
// yielding body only after that other thread yields or completes. This lets
// many threads interleave their work while sharing a single real thread.
//
// Copy-on-write isolation
// -----------------------
// Every green thread also owns an isolated view of the heap. Objects that a
// thread never writes to remain shared with the main thread and with other
// threads. The moment a thread stores a shared object into one of its own
// containers, that object is cloned for the thread: subsequent writes to the
// clone are invisible to the main thread, and writes the main thread does are
// invisible to the thread. Use `addrOf` and `cowCloneOf` to observe this:
// `addrOf` reports the shared (main-heap) address, while `cowCloneOf` reports
// the private copy a thread holds once (and if) it has cloned it.
//
// The public surface below maps directly onto the native functions.

'use strict';

const native = internalBinding('green_threads');


/**
 * Run a single green thread body to completion and return a Promise.
 *
 * spawn() ALWAYS returns a Promise, regardless of body type:
 *  - A sync body runs green (on the green isolate/heap); its Promise resolves
 *    with the body's return value (or rejects if the body throws).
 *  - An async body (an async function) runs GREEN on the green isolate in
 *    shared-heap mode (its `await` parks that green thread cooperatively while
 *    it drives real embedding I/O through the green global `gtRead`), or on the
 *    embedding isolate in serial mode (where Node's async I/O bindings are
 *    directly reachable). Either way its Promise resolves/rejects when the body's
 *    own Promise settles.
 *
 * @param {(...args: any[]) => any} fn The body to run.
 * @param {...any} args Arguments passed to the body as its parameters.
 * @returns {Promise<any>} Resolves to the body's result; rejects on throw.
 */
function spawn(fn, ...args) {
  if (typeof fn !== 'function')
    throw new TypeError('green_threads.spawn(fn, ...args): fn must be a function');
  try {
    return Promise.resolve(native.spawn(fn, ...args));
  } catch (err) {
    // A sync body threw synchronously (the native binding re-throws); surface
    // it as a rejection so spawn() never throws from body execution.
    return Promise.reject(err);
  }
}

/**
 * Run several green threads cooperatively to completion.
 *
 * Returns a Promise that resolves to an array of each body's result, in
 * `tasks` order. Each element is:
 *  - the body's value for a sync body (Promise-resolved), or
 *  - a Promise for an async body, resolved/rejected when that body settles.
 * Awaiting the returned Promise plus each async row (Promise.all) yields all
 * values; awaiting the outer Promise alone leaves async rows pending.
 *
 * @param {Array<[(...args: any[]) => any, ...any[]]>} tasks
 *   An array of `[fn, ...args]` tuples. Each `fn` runs as its own green
 *   thread; bodies interleave via `green_threads.yield()`.
 * @returns {Promise<Array<any>>}
 */
function spawnAll(tasks) {
  if (!Array.isArray(tasks))
    throw new TypeError('green_threads.spawnAll(tasks): tasks must be an array of [fn, ...args]');
  try {
    return Promise.resolve(native.spawnAll(tasks));
  } catch (err) {
    return Promise.reject(err);
  }
}

/**
 * Run async (green-async) bodies persistently: park them on I/O and resume them
 * on later main-loop ticks, instead of blocking the event loop until they
 * settle. Returns an array of caller-facing Promises (one per task) immediately
 * -- green-async bodies parked on a read are NOT yet settled and their Promises
 * resolve/reject on later ticks as their reads complete, while the main event
 * loop stays free. A body with no await settles within this call.
 *
 * Requires the green shared-heap path (GT_SHARED_HEAP=1). Requires async bodies;
 * a non-async `fn` is a TypeError.
 *
 * @param {Array<[(...args: any[]) => any, ...any[]]>} tasks
 *   Array of `[asyncFn, ...args]` tuples, each an async function.
 * @returns {Promise<any[]>} Array of caller Promises (green-async rows always).
 */
function __drive_persist(tasks) {
  if (!Array.isArray(tasks))
    throw new TypeError('__drive_persist(tasks): tasks must be an array of [fn, ...args]');
  for (const t of tasks) {
    if (!Array.isArray(t) || typeof t[0] !== 'function')
      throw new TypeError('__drive_persist(tasks): each task must be an [fn, ...args] array');
  }
  return native.__drive_persist(tasks);
}

/**
 * Cooperatively yield control to the next green thread, returning when the
 * scheduler resumes this one. Calling yield() from the main thread (outside a
 * green thread) is a no-op.
 * @returns {undefined}
 */
function yield_() {
  return native.yield();
}

/**
 * Report the untagged heap address of an object, i.e. the shared main-heap
 * view shared by the main thread and all green threads.
 * @param {object} obj A heap object.
 * @returns {bigint} The object's main-heap address.
 */
function addrOf(obj) {
  if (obj === null || typeof obj !== 'object')
    throw new TypeError('green_threads.addrOf(obj): obj must be an object');
  return native.addrOf(obj);
}

/**
 * Report this green thread's private copy of an object.
 *
 * Only meaningful while called from inside a green thread body. Returns the
 * address of the thread's own clone once it has cloned the object on write, or
 * `undefined` while the object is still shared. This is the primary tool for
 * proving copy-on-write isolation.
 * @param {object} obj A heap object.
 * @returns {bigint | undefined} The private copy's address, or undefined.
 */
function cowCloneOf(obj) {
  if (obj === null || typeof obj !== 'object')
    throw new TypeError('green_threads.cowCloneOf(obj): obj must be an object');
  return native.cowCloneOf(obj);
}

// Exposed as a plain string constant for feature detection, driven by the
// native binding so the two cannot drift apart.
const version = String(native.version());

// TEMP diagnostic passthrough (remove before finalize).
function __dbg(...a) {
  return native.__dbg(...a);
}

// TEMP M1 probe passthrough (remove before finalize). Calls into a native
// multi-mutator entry probe on the green isolate.
function __concurrent_entry(...a) {
  return native.__concurrent_entry(...a);
}

// TEMP M2 probe passthrough. Drives n OS workers to run n self-contained
// allocating CoW bodies simultaneously in one green isolate. Returns
// { results: [...], all_ok: bool }.
function __m2_probe(...a) {
  return native.__m2_probe(...a);
}

// Returns the OS thread ID (as a hash) for the current thread.
function threadId() {
  return native.threadId();
}

// Phase 1 conduit endpoint. green_threads.create_conduit_endpoint() returns a
// main-isolate wrapper for ONE native endpoint that lives outside the V8 heap.
// Only the endpoint id crosses a green spawn (a Number), so the CoW deep-copy at
// spawn never clones or duplicates the endpoint. A green body rebuilds its own
// wrapper from that id via __wrap_conduit_endpoint, and both wrappers address
// the same single endpoint: a write from inside the body is observable through
// the main wrapper. See plans/green-thread-conduit-streaming-plan.md §3/§6.
function create_conduit_endpoint() {
  return native.create_conduit_endpoint();
}

// Rebuild a per-isolate conduit wrapper for an endpoint id. Runs on any isolate
// (main or green), which is how a green body re-links an id it was handed.
function __wrap_conduit_endpoint(id) {
  if (typeof id !== 'number')
    throw new TypeError('__wrap_conduit_endpoint(id): id must be a number');
  return native.__wrap_conduit_endpoint(id);
}

// Phase 2 outbound-stream plumbing (main-loop only). The green body never
// touches res directly: write() uv_async_sends the endpoint's arm, and the
// main-loop drainRunner (persisted here) pops the bounded out_pipe and writes
// to res on the main event-loop thread. All four run on the embedding/main
// isolate.

// __conduit_bind(id, drainFn): mark the endpoint stream-active and persist the
// main-loop drain runner invoked from the arm callback. drainFn(id) pops chunks
// via __conduit_drain and relays them to res (with res.write false => pause).
function __conduit_bind(id, drainFn) {
  if (typeof id !== 'number' || typeof drainFn !== 'function')
    throw new TypeError('__conduit_bind(id, drainFn): id must be number, drainFn a function');
  return native.__conduit_bind(id, drainFn);
}

// __conduit_drain(id): pop the active out_pipe (and refill from overflow up to
// budget), return the popped chunks as an array of strings. Main-loop only.
function __conduit_drain(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_drain(id): id must be a number');
  return native.__conduit_drain(id);
}

// __conduit_query(id): read-only stats {id, budget, out_pipe_bytes,
// overflow_bytes, delivered_bytes, stream_active, closed} for harness checks.
function __conduit_query(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_query(id): id must be a number');
  return native.__conduit_query(id);
}

// __conduit_set_budget(id, bytes): cap bytes actively backed to res.
function __conduit_set_budget(id, bytes) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_set_budget(id, bytes): id must be a number');
  return native.__conduit_set_budget(id, bytes >>> 0);
}

// Close a conduit endpoint: terminate its re-arm uv_async_t so it is freed
// deterministically instead of leaking into the event-loop teardown. The
// wrapper exposes the bound close() method; the native FnConduitClose is wired
// to args.This(), so drive it through the wrapper.
function close_conduit_endpoint(ep) {
  if (ep && typeof ep.close === 'function') ep.close();
}

// Phase 4 bidirectional reentrancy probe: current + max drive-pass depth.
// With separate inbound-feed and outbound-drain uv_async arms, a resume pass
// is invoked only off its own arm callback, so this stays at depth 1.
function __drive_depth_probe() {
  return native.__drive_depth_probe();
}
// Phase 3 inbound delivery (main-loop only, event-loop thread). Feed a plain-data
// chunk into a parked body's conn.read() on endpoint `id`, then re-arm the drive
// set so the owning DriveResumePass resolves the read. This is how a client
// message arriving on the real connection reaches a green body awaiting inbound.
function __conduit_feed(id, payload) {
  if (typeof id !== 'number' || typeof payload !== 'string')
    throw new TypeError('__conduit_feed(id, payload): id must be number, payload a string');
  return native.__conduit_feed(id, payload);
}

// Phase 3 inbound EOF: resolve the body's next conn.read() on `id` as null so its
// read loop can end cleanly when the connection closes. Main-loop only.
function __conduit_feed_eof(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_feed_eof(id): id must be a number');
  return native.__conduit_feed_eof(id);
}

// --- Public main-loop conduit streaming API --------------------------------
//
// The internal conduit bridge below (`__`-prefixed) is already proven; these
// two helpers expose a clean, documented surface so callers never reach into
// the internal names. Only the endpoint id (a plain Number) crosses an isolate,
// so the public view is a thin wrapper over `create_conduit_endpoint()` plus
// the internal plumbing.

// Public main-loop stream view. Creates one native endpoint and wraps it with
// readable methods: `bind` relays the bounded out_pipe to an http.ServerResponse
// with byte-credit backpressure; `feed`/`feedEof` deliver inbound chunks to a
// parked body read; `setBudget` caps bytes actively backed to res; `close` frees
// the endpoint deterministically. `opts.onBackpressure(full)` fires on every
// full<->empty transition. A green body re-links this endpoint's id via the bare
// global `__wrap_conduit_endpoint(id)` (see the example), never via this view.
function conduit(opts) {
  const ep = native.create_conduit_endpoint();
  const id = ep.id;
  if (typeof id !== 'number')
    throw new Error('conduit(): native endpoint is missing an id Number');

  let prevBp = false;

  // Fire opts.onBackpressure on a full<->empty transition only.
  function fireBackpressure() {
    if (stream.__bp !== prevBp) {
      prevBp = stream.__bp;
      if (opts && typeof opts.onBackpressure === 'function')
        opts.onBackpressure(stream.__bp);
    }
  }

  const stream = {
    __epId: id,          // plain-Number id, CoW-safe to hand to a green body
    __bp: false,         // byte-credit backpressure flag (res.write === false)
    _res: undefined,     // the bound ServerResponse, owned by the event loop
    // Rebuild a per-isolate wrapper for this endpoint id (green body's tool).
    wrap: () => native.__wrap_conduit_endpoint(id),
    // main-loop: relay the bounded out_pipe to res, with byte-credit backpressure.
    bind(res) {
      stream._res = res;
      if (res && typeof res.on === 'function')
        res.on('drain', () => { stream.__bp = false; fireBackpressure(); });
      native.__conduit_bind(id, (eid) => {
        const parts = native.__conduit_drain(eid);
        for (const c of parts) {
          if (res && res.writableEnded) continue;
          stream.__bp = res.write(c) === false;
        }
        fireBackpressure();
      });
      return stream;
    },
    // main-loop: deliver one inbound chunk to a parked body read.
    feed(payload) { native.__conduit_feed(id, String(payload)); return stream; },
    // main-loop: resolve the body's next parked read as null (read-loop EOF).
    feedEof() { native.__conduit_feed_eof(id); return stream; },
    // main-loop: cap bytes actively backed to res.
    setBudget(n) { native.__conduit_set_budget(id, n >>> 0); return stream; },
    // main-loop: read-only stats for the endpoint.
    query() { return native.__conduit_query(id); },
    // Flush any chunks still parked in the bounded out_pipe (call after the body
    // settles, before res.end) -- mirrors the harness flush loops.
    flush() {
      const res = stream._res;
      let parts;
      while ((parts = native.__conduit_drain(id)).length) {
        for (const c of parts) {
          if (res && res.writableEnded) return stream;
          res.write(c);
        }
      }
      return stream;
    },
    // Convenience driver: validates each task is [fn, THIS stream's id].
    drive(tasks) { return conduitDrive(tasks, id); },
    // Free the endpoint deterministically; idempotent after the close UAF fix.
    close() {
      if (stream.__closed) return stream;
      stream.__closed = true;
      try { native.__wrap_conduit_endpoint(id).close(); } catch (_) { /* idempotent */ }
      return stream;
    },
    get backpressured() { return stream.__bp; },
    get id() { return id; },
  };

  return stream;
}

// Public driver wrapper. Validates each task is [fn, numberId] (and, when driven
// from a stream view, that numberId matches that stream's id) before delegating
// to the persistent scheduler. Returns the array of caller-facing Promises.
function conduitDrive(tasks, expectedId) {
  if (!Array.isArray(tasks) || tasks.length === 0)
    throw new TypeError('conduitDrive(tasks): tasks must be a non-empty array of [fn, numberId]');
  for (const t of tasks) {
    if (!Array.isArray(t) || t.length !== 2 || typeof t[1] !== 'number')
      throw new TypeError('conduitDrive: each task must be [fn, numberId] with numberId a Number');
    if (typeof expectedId === 'number' && t[1] !== expectedId)
      throw new TypeError('conduitDrive: task endpoint id ' + t[1] +
        ' does not match the owning stream id ' + expectedId);
  }
  return native.__drive_persist(tasks);
}

/** @type {{ (fn: (...args: any[]) => any, ...args: any[]): Promise<any>,
 *          spawnAll: (tasks: any[]) => Promise<any[]>,
 *          yield: () => undefined,
 *          addrOf: (obj: object) => bigint,
 *          cowCloneOf: (obj: object) => bigint | undefined,
 *          version: string,
 *          threadId: () => number,
 *          __concurrent_entry: (n: number, fibBase: number) =>
 *              { count: number, concurrent: boolean, results_ok: boolean,
 *                expected: number[], actual: number[] } }} */
module.exports = {
  spawn,
  spawnAll,
  yield: yield_,
  addrOf,
  cowCloneOf,
  version,
  threadId,
  __dbg,
  __concurrent_entry,
  __m2_probe,
  __drive_persist,
  create_conduit_endpoint,
  __wrap_conduit_endpoint,
  __conduit_bind,
  __conduit_drain,
  __conduit_query,
  __conduit_set_budget,
  __conduit_feed,
  __conduit_feed_eof,
  close_conduit_endpoint,
  __drive_depth_probe,
  conduit,
  conduitDrive,
};
