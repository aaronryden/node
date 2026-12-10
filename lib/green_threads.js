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
// One mechanism, two body shapes:
//  - A sync body runs as a cooperative green thread: it runs until it returns
//    or calls `green_threads.yield()`, and the scheduler interleaves bodies on
//    a single C++ stack (no setjmp/longjmp).
//  - An async body is driven by a pool of green OS workers (GT_NUM_WORKERS,
//    default 2; each worker owns its green isolate under GT_ASYNC_WORKER_ISOLATES,
//    default on): every `await` parks the body and frees its worker, and a
//    later tick resumes it -- I/O and CPU continuations run in true parallel
//    while the main event loop stays free.
// By default (GT_SHARED_HEAP=1) bodies run green on a dedicated second
// isolate: bodies are re-parsed as green code, arguments are copied in
// (copy-on-write, below), and results are copied back out. From a body,
// require() loads any system library (fs, http, os, crypto, ...) through the
// single RPC path serviced on the main thread -- there is no second mechanism.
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
const { Duplex } = require('stream');
const { EventEmitter } = require('events');

// Value context for guard messages: arrays report their length, null reports
// itself, everything else reports its typeof (an object value can be huge;
// its type is the honest token).
function gotContext(v) {
  if (v === null) return 'null';
  if (Array.isArray(v)) return `an array of ${v.length}`;
  return typeof v;
}


/**
 * Run a green thread body and return a Promise.
 *
 * spawn() ALWAYS returns a Promise:
 *  - A sync body runs green to completion; its Promise resolves with the
 *    body's return value (or rejects if the body throws).
 *  - An async body runs green on the worker-pool drive: each `await` parks
 *    the body and resumes it on a later tick; its Promise resolves/rejects
 *    when the body's own Promise settles.
 *  - A trailing plain-object conduit options (e.g. `{ res }`) switches to
 *    persistent conduit mode: spawn returns `{ promise, channel, port }`
 *    instead of a bare Promise, and the body receives a green-local `conn`
 *    as its LAST argument (see conduit() and examples/green_threads_starter.js).
 *    In conduit mode the wrapper also auto-resolves spawn-arg RPC markers
 *    ({kind:'fn'} / {kind:'instance'}) into live callables/proxies, so the
 *    body's parameters arrive ready to call. One-shot bodies resolve markers
 *    with __rpcLive themselves (see the green-threads-conduit tests).
 *
 * @param {(...args: any[]) => any} fn The body to run.
 * @param {...any} args Arguments passed to the body as its parameters (in
 *   conduit mode a trailing plain-object options argument is conduit context,
 *   not a body parameter).
 * @returns {Promise<any>} Resolves to the body's result; rejects on throw.
 */
// Marker so the driver never wraps a body twice (spawn -> spawnAll -> ...) and
// so future code can recognize bodies the driver auto-parked. Plain Symbol ->
// non-enumerable, stays out of closure/COW inspection.
const GREEN_AUTO_PARK = Symbol('green_threads.autoPark');

// Inject the single initial `await` that the green scheduler requires before it
// will track an async body. The driver (SetupAndRunGreenAsyncBody) runs a body
// to its FIRST await and only then parks it into the persistent drive; a body
// that never awaits never settles (the hang/forgotten-error symptom we fixed in
// c12124048ea). Wrapping every body here means the user no longer has to write
// the leading `await Promise.resolve()` themselves — the driver does it for
// them, and the body's real work then runs across the OS worker pool.
function greenBody(fn) {
  if (typeof fn !== 'function') return fn;
  if (fn[GREEN_AUTO_PARK] === true) return fn; // already patched
  const wrapped = async function greenBodyWrapper(...args) {
    // One guaranteed yield to the green scheduler: parks & registers this body.
    await Promise.resolve();
    return fn.apply(this, args);
  };
  wrapped[GREEN_AUTO_PARK] = true;
  return wrapped;
}

// conduit variant of greenBody (Model C'): run the body green with one injected
// yield, then hand it a GREEN-LOCAL `conn` as its LAST argument -- so a body just
// uses `conn` and never sees a raw id or calls createConn/__wrap_conduit_endpoint
// itself. The wrapper builds the conn via globalThis.__wrap_conduit_endpoint(epId)
// (bare global lookup hits the green-context global factory, giving a conn that
// lives in the body's isolate; bypasses THIS module's closure). epId is the last
// task arg (plain Number, CoW-safe). greenBody (in __drive_persist) recognizes the
// GREEN_AUTO_PARK marker and does NOT wrap it a second time.
//
// The wrapper ALSO auto-resolves spawn-arg RPC markers ({kind:'fn'} /
// {kind:'instance'}, classified by EmbRpcClassifySpawnArg at the boundary) into
// live callables/proxies via __rpcLive BEFORE calling the body -- a conduit body's
// parameters arrive ready to call, with no __rpcLive ceremony. __rpcLive is total
// (GreenRpcLive, src/green_threads.cc): non-markers pass through unchanged and
// already-resolved proxies/functions are idempotent, so bodies that resolve
// markers themselves (gt_parallel_proxy et al) keep working untouched. Resolution
// runs here -- after the wrapper's park, on the body's OWNING worker -- exactly
// where the worker-local instance tables live. The one-shot native.spawn path
// (greenBody) has no such hook: bodies there still resolve markers themselves.
function greenConduitBody(fn) {
  if (typeof fn !== 'function') return fn;
  const wrapped = async function greenConduitWrapper(...args) {
    // One guaranteed yield to the green scheduler: parks & registers this body.
    await Promise.resolve();
    const epId = args[args.length - 1];
    const userArgs = args.slice(0, -1).map((a) => globalThis.__rpcLive(a));
    const conn = globalThis.__wrap_conduit_endpoint(epId);   // green-local conn
    return fn.apply(this, [...userArgs, conn]);
  };
  wrapped[GREEN_AUTO_PARK] = true;
  return wrapped;
}

// A trailing plain-object argument marks the persistent-conduit spawn path
// (spawn(fn, [..args], { res })). It carries conduit context (the bound res) and
// is NOT passed into the body -- a green body captures only its spawn args + the
// green-context global __wrap_conduit_endpoint (no res, no module scope).
function isConduitOptions(o) {
  // Only a trailing PLAIN object is the conduit marker -- a trailing ARRAY
  // stays POSITIONAL (one-shot spawn). Without the Array.isArray guard a
  // trailing array silently switched spawn(fn, ...) into conduit mode (the
  // documented footgun, gt_cyclic_arg.js header).
  return o && typeof o === 'object' && !Array.isArray(o) &&
    !(o instanceof Duplex) && o.__epId === undefined;
}

function spawn(fn, ...args) {
  if (typeof fn !== 'function')
    throw new TypeError('green_threads.spawn(fn, ...args): fn must be a function, got ' + gotContext(fn));

  // Conduit dispatch (Model C'): a trailing plain-object options marks conduit
  // mode. The remaining args are the body's positional args only -- NO endpoint id
  // is passed by the caller. spawn OWNS the conduit: it auto-creates it, binds res
  // before the body's first await, drives the body persistently, and injects a
  // green-local `conn` as the body's LAST argument (the body just uses `conn`).
  // spawn returns { promise, channel } instead of a bare Promise. The
  // { res } is a caller-side binding, never passed into the body (green-body
  // argument boundary: no res, no module scope).
  let opts;
  let positional;
  if (args.length >= 2 && isConduitOptions(args[args.length - 1])) {
    opts = args.pop();
    positional = args;
  } else {
    positional = args;
  }
  if (opts) return spawnConduit(fn, positional, opts);

  // One-shot mode (unchanged): drive the body to settlement via native.spawn.
  try {
    return Promise.resolve(native.spawn(greenBody(fn), ...positional));
  } catch (err) {
    // A sync body threw synchronously (the native binding re-throws); surface
    // it as a rejection so spawn() never throws from body execution.
    return Promise.reject(err);
  }
}

// Spawn conduit path (Model C'): spawn OWNS the conduit. It auto-creates it,
// binds res BEFORE the body's first await, drives the body persistently through
// native.__drive_persist (with a green-local `conn` injected as the body's LAST
// arg), and returns { promise, channel }. The caller passes only the body's
// positional args + { res } -- no endpoint id is passed in.
function spawnConduit(fn, positional, opts) {
  if (!Array.isArray(positional)) positional = [positional];
  // Caller may pass args variadic (fn, a, b, {res}) or wrapped (fn, [a, b], {res});
  // normalize the single-array form to a spread.
  if (positional.length === 1 && Array.isArray(positional[0])) positional = positional[0];
  const res = opts && opts.res;
  const stream = conduit(opts && opts.mode ? { mode: opts.mode } : {});  // spawn owns + creates the conduit (plan §3.1: mode arg)
  const epId = stream.id;
  if (res) stream.bind(res);           // arm res 'drain' -> __drive_rearm before first await
  if (opts && typeof opts.budget === 'number') stream.setBudget(opts.budget);
  const tasks = [[greenConduitBody(fn), ...positional, epId]];
  // Phase A message channel: bind the main-loop 'message' deliverer BEFORE the
  // body runs, so a conn.postMessage() from the body's first ticks is never
  // dropped for want of a consumer.
  const port = makeMessagePort(epId);
  let callerPromise;
  try {
    callerPromise = native.__drive_persist(tasks)[0];
  } catch (err) {
    return { promise: Promise.reject(err), channel: null, port };
  }
  return {
    promise: Promise.resolve(callerPromise),
    channel: makeChannel({ id: epId, res, stream }),
    port,
  };
}

/**
 * Spawn several conduit bodies at once: each task is `[fn, ...args]` and each
 * gets its own auto-created conduit bound to `opts.res` before the body's
 * first await. Returns one `{ promise, channel, port }` handle per task, in
 * order. (spawn owns the conduit -- no endpoint id crosses the caller; the
 * body receives a green-local `conn` as its LAST argument.)
 *
 * @param {Array<[Function, ...any]>} tasks Conduit bodies to drive.
 * @param {{ res?: any, budget?: number }} opts Conduit context: the response
 *   stream every task relays onto, plus an optional byte budget.
 * @returns {Array<{ promise: Promise<any>, channel: object, port: object }>}
 */
function spawnDrive(tasks, opts) {
  if (!Array.isArray(tasks) || tasks.length === 0)
    throw new TypeError('spawnDrive(tasks, opts): tasks must be a non-empty array of [fn, ...args], got ' + gotContext(tasks));
  if (!isConduitOptions(opts))
    throw new TypeError('spawnDrive(tasks, opts): opts must be conduit context { res }, got ' + gotContext(opts));
  // Bind the caller-side res ONCE for every task (the loop below uses it for
  // stream.bind + makeChannel) -- a bare `res` here would be a ReferenceError.
  const res = opts && opts.res;
  const handles = [];
  for (const [i, t] of tasks.entries()) {
    if (!Array.isArray(t) || typeof t[0] !== 'function')
      throw new TypeError(`spawnDrive(tasks, opts): task ${i} must be [fn, ...args], got ` + gotContext(t));
    const args = t.slice(1);
    const stream = conduit();
    const epId = stream.id;
    if (res) stream.bind(res);
    if (typeof opts.budget === 'number') stream.setBudget(opts.budget);
    const port = makeMessagePort(epId);  // Phase A message channel (deliverer bound pre-body)
    let callerPromise;
    try {
      callerPromise = native.__drive_persist([[greenConduitBody(t[0]), ...args, epId]])[0];
    } catch (err) {
      handles.push({ promise: Promise.reject(err), channel: null, port });
      continue;
    }
    handles.push({
      promise: Promise.resolve(callerPromise),
      channel: makeChannel({ id: epId, res, stream }),
      port,
    });
  }
  return handles;
}

// Build a thin, main-loop-only conduit bridge keyed on a plain-Number endpoint id.
// Every op routes a native call carrying only the id -- never res, never the
// Duplex -- matching the plan's channel contract (§2). The backpressured
// getter reports the bound res socket-buffer occupancy as a writer-side pressure
// proxy; the conduit's own __bp flag lives on the owning Duplex (stream).
//
// The `flush` op is delegated to the owning Duplex so it runs the same
// backpressure-aware relay (drainRelay / writePending / pending retention) the
// res 'drain' path uses -- the JS-level `pending` buffer lives on the Duplex,
// not here, so the proxy must hand off to it.
function makeChannel(opts) {
  const id = opts && opts.id;
  if (typeof id !== 'number')
    throw new TypeError('makeChannel(opts): opts.id must be a Number, got ' + gotContext(id));
  const res = opts && opts.res;
  const relay = opts && opts.stream;
  return {
    id,
    get backpressured() {
      return Boolean(res && res.writableLength > 0);
    },
    // Main-loop: deliver one inbound chunk to a parked body read (== write()).
    feed(payload) {
      if (typeof payload !== 'string')
        throw new TypeError('channel.feed(payload): payload must be a string, got ' + gotContext(payload));
      native.__conduit_feed(id, payload);
      return this;
    },
    // Main-loop: resolve the body's next parked read as null (read-loop EOF).
    feedEof() {
      native.__conduit_feed_eof(id);
      return this;
    },
    // Main-loop: hard abort/cancel -- rejects a parked conn.read()/conn.write()
    // with a faithful Error(msg). Opposite of feedEof (null-resolve).
    abort(msg) {
      native.__conduit_abort(id, typeof msg === 'string' ? msg : 'aborted');
      return this;
    },
    // Main-loop: cap bytes actively backed to res.
    setBudget(n) {
      native.__conduit_set_budget(id, n >>> 0);
      return this;
    },
    // Main-loop: read-only stats.
    query() {
      return native.__conduit_query(id);
    },
    // Main-loop: bytes parked in the relay buffer (drained from native but not yet
    // accepted by `res` due to backpressure). Delegates to the owning Duplex so the
    // drain-until-empty loop can terminate on the relay buffer, not just query().
    pending() {
      if (relay && typeof relay.pending === 'function') return relay.pending();
      return 0;
    },
    // Main-loop: drain out_overflow -> out_pipe -> res, respecting res
    // backpressure (the relay retains the unflowed remainder in its JS `pending`
    // buffer so nothing is dropped). Delegates to the owning Duplex because that
    // is where the relay + `pending` closure live. Used by the drain loop in the
    // real-HTTP example before close().
    flush() {
      if (relay && typeof relay.flush === 'function') relay.flush();
      return this;
    },
    // Main-loop: idempotent close -- drain the relay buffer onto res first (so no
    // chunk parked behind res backpressure is dropped), then free the endpoint and
    // end res. The drain best-effort-flushes whatever the socket currently accepts;
    // the drain-until-empty caller drives pending() to 0 before ending res so this
    // flush is a complete flush, not a partial one.
    close() {
      // Terminal no-drop: move the ENTIRE native-side backlog (bounded
      // out_pipe + the whole out_overflow queue) onto the relay first -- the
      // bounded flush() refills at most ~budget per call and would silently
      // drop a fire-and-forget body's backlog (the short-landing class).
      if (relay && typeof relay.drainAll === 'function') relay.drainAll();
      if (relay && typeof relay.flush === 'function') relay.flush();
      // Terminal force-delivery: chunks retained behind res backpressure must
      // not be dropped at close (the no-drop contract of this method).
      if (relay && typeof relay.forcePending === 'function') relay.forcePending();
      try { native.__wrap_conduit_endpoint(id).close(); } catch (_) { /* idempotent */ }
      if (res && !res.writableEnded) res.end();
      return this;
    },
  };
}

/**
 * Run several green threads cooperatively to completion.
 *
 * Returns a Promise that resolves to an array of each body's RESULT VALUE, in
 * `tasks` order. Every body is auto-park-wrapped (greenBody) and so settles
 * through a caller Promise row; the wrapper resolves those rows for you, so
 * awaiting the outer Promise alone yields all values. A row that REJECTS
 * rejects the outer Promise; a body parked on I/O that never completes leaves
 * the outer Promise pending (the documented unsettled outcome).
 *
 * @param {Array<[(...args: any[]) => any, ...any[]]>} tasks
 *   An array of `[fn, ...args]` tuples. Each `fn` runs as its own green
 *   thread; bodies interleave via `green_threads.yield()`.
 * @returns {Promise<Array<any>>}
 */
function spawnAll(tasks) {
  if (!Array.isArray(tasks))
    throw new TypeError('green_threads.spawnAll(tasks): tasks must be an array of [fn, ...args], got ' + gotContext(tasks));
  try {
    // greenBody auto-park-wraps every body as an async function, so EVERY
    // native row is a caller-facing Promise (never a raw value -- inspected
    // or serialized, the old shape surfaced as the hollow [{}]). Hoist the
    // unwrap: resolve each row so the caller gets the body VALUES.
    return Promise.resolve(native.spawnAll(
      tasks.map(t => [greenBody(t[0]), ...t.slice(1)])))
      .then((rows) => Promise.all(rows));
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
 * loop stays free. Every body is auto-parked once before its real work runs,
 * so a body written with no explicit `await` still parks, settles, and behaves
 * correctly — the leading `await` is injected by the driver, not required from
 * the user.
 *
 * Runs on the shared-green-heap path (GT_SHARED_HEAP, on by default). Requires
 * async bodies; a non-async `fn` is a TypeError.
 *
 * @param {Array<[(...args: any[]) => any, ...any[]]>} tasks
 *   Array of `[asyncFn, ...args]` tuples, each an async function.
 * @returns {Promise<any[]>} Array of caller Promises (green-async rows always).
 */
function __drive_persist(tasks) {
  if (!Array.isArray(tasks))
    throw new TypeError('__drive_persist(tasks): tasks must be an array of [fn, ...args], got ' + gotContext(tasks));
  for (const [i, t] of tasks.entries()) {
    if (!Array.isArray(t) || typeof t[0] !== 'function')
      throw new TypeError(`__drive_persist(tasks): task ${i} must be an [fn, ...args] array, got ` + gotContext(t));
  }
  return native.__drive_persist(tasks.map(t => [greenBody(t[0]), ...t.slice(1)]));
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
    throw new TypeError('green_threads.addrOf(obj): obj must be an object, got ' + gotContext(obj));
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
    throw new TypeError('green_threads.cowCloneOf(obj): obj must be an object, got ' + gotContext(obj));
  return native.cowCloneOf(obj);
}

// Exposed as a plain string constant for feature detection, driven by the
// native binding so the two cannot drift apart.
const version = String(native.version());

// M1/M2 probe passthroughs -- permanent regression gates consumed by
// tests/green-threads-conduit/, not part of the user-facing surface.
// __concurrent_entry calls the native multi-mutator entry probe on the green
// isolate; __m2_probe drives n OS workers to run n self-contained allocating
// CoW bodies simultaneously in one green isolate, returning
// { results: [...], all_ok: bool }.
function __concurrent_entry(...a) {
  return native.__concurrent_entry(...a);
}

function __m2_probe(...a) {
  return native.__m2_probe(...a);
}

/**
 * The OS thread ID (as a hash) of the calling thread.
 *
 * From a green-threads BODY, call `g.threadId()` (the green `g` shell) instead:
 * that binding is a direct native callback on the green side and reports the
 * drive worker executing the body. This module-level wrapper runs on the
 * embedding side -- and a require('green_threads') passthrough made FROM a
 * body executes on the emb RPC service thread, not the body's own worker.
 * @returns {number}
 */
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
    throw new TypeError('__wrap_conduit_endpoint(id): id must be a number, got ' + gotContext(id));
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
    throw new TypeError('__conduit_bind(id, drainFn): id must be a number, got ' + gotContext(id) +
      '; drainFn must be a function, got ' + gotContext(drainFn));
  return native.__conduit_bind(id, drainFn);
}

// __conduit_bind_msgs(id, deliverFn): persist the main-loop message deliverer
// for endpoint `id`. deliverFn(msgId, message) fires from the arm callback for
// every structured-cloned message a green body posted via conn.postMessage
// (Phase A green->main channel). Main loop only.
function __conduit_bind_msgs(id, deliverFn) {
  if (typeof id !== 'number' || typeof deliverFn !== 'function')
    throw new TypeError('__conduit_bind_msgs(id, deliverFn): id must be a number, got ' + gotContext(id) +
      '; deliverFn must be a function, got ' + gotContext(deliverFn));
  return native.__conduit_bind_msgs(id, deliverFn);
}

// __conduit_post_to_body(id, message, [transferList]): Phase B main->body send.
// Serializes `message` on the main loop (structured clone; ArrayBuffer transfer
// moves ownership -- the source is detached here, the body's conn.recv()
// re-attaches it intact), queues it on the endpoint, and re-arms the drive set
// so a body parked on `await conn.recv()` resumes with the message. Main loop
// only.
function __conduit_post_to_body(id, message, transferList) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_post_to_body(id, message, [transferList]): id must be a number, got ' + gotContext(id));
  if (transferList !== undefined && transferList !== null && !Array.isArray(transferList))
    throw new TypeError('__conduit_post_to_body(id, message, [transferList]): transferList must be an array, got ' + gotContext(transferList));
  return native.__conduit_post_to_body(id, message, transferList || []);
}

/**
 * Build a main-loop MessagePort-style consumer for conduit endpoint `id`,
 * modeled on node:worker_threads MessagePort semantics: an EventEmitter that
 * fires 'message' for every structured-cloned message a green body posts
 * (conn.postMessage(msg, [transferables]) -- ArrayBuffer transfer included,
 * the source buffer detached on the green side). The other direction is
 * symmetric: port.postMessage(message, [transferList]) sends TO the body,
 * which receives it with `await conn.recv()`.
 *
 * @param {number} id The conduit endpoint id.
 * @returns {EventEmitter & { postMessage: (message: any, transferList?: any[]) => any }}
 */
function makeMessagePort(id) {
  if (typeof id !== 'number')
    throw new TypeError('makeMessagePort(id): id must be a Number, got ' + gotContext(id));
  const port = new EventEmitter();
  port.postMessage = (message, transferList) => {
    __conduit_post_to_body(id, message, transferList || []);
    return port;
  };
  __conduit_bind_msgs(id, (_msgId, message) => { port.emit('message', message); });
  return port;
}

// __conduit_drain(id): pop the active out_pipe (and refill from overflow up to
// budget), return the popped chunks as an array of strings. Main-loop only.
function __conduit_drain(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_drain(id): id must be a number, got ' + gotContext(id));
  return native.__conduit_drain(id);
}

// __conduit_query(id): read-only stats {id, budget, out_pipe_bytes,
// overflow_bytes, delivered_bytes, stream_active, closed} for harness checks.
function __conduit_query(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_query(id): id must be a number, got ' + gotContext(id));
  return native.__conduit_query(id);
}

// __conduit_set_budget(id, bytes): cap bytes actively backed to res.
function __conduit_set_budget(id, bytes) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_set_budget(id, bytes): id must be a number, got ' + gotContext(id));
  return native.__conduit_set_budget(id, bytes >>> 0);
}

/**
 * Close a conduit endpoint wrapper: terminates its re-arm uv_async_t so it is
 * freed deterministically instead of leaking into the event-loop teardown.
 * @param {{ close: () => any }} ep A conduit endpoint wrapper.
 */
function close_conduit_endpoint(ep) {
  if (ep && typeof ep.close === 'function') ep.close();
}

// Phase 4 bidirectional reentrancy probe: current + max drive-pass depth.
// With separate inbound-feed and outbound-drain uv_async arms, a resume pass
// is invoked only off its own arm callback, so this stays at depth 1.
function __drive_depth_probe() {
  return native.__drive_depth_probe();
}

// Phase 4 outbound backpressure wake (main-loop only, event-loop thread).
// The res 'drain' handler relays out_onto res, then calls this to re-arm
// every persistent drive set so DriveResumePass resolves the bodies parked on
// conn.write(). Mirrors how the inbound feed arms the set on __conduit_feed.
function __drive_rearm() {
  native.__drive_rearm();
}
// Phase 3 inbound delivery (main-loop only, event-loop thread). Feed a plain-data
// chunk into a parked body's conn.read() on endpoint `id`, then re-arm the drive
// set so the owning DriveResumePass resolves the read. This is how a client
// message arriving on the real connection reaches a green body awaiting inbound.
function __conduit_feed(id, payload) {
  if (typeof id !== 'number' || typeof payload !== 'string')
    throw new TypeError('__conduit_feed(id, payload): id must be a number, got ' + gotContext(id) +
      '; payload must be a string, got ' + gotContext(payload));
  return native.__conduit_feed(id, payload);
}

// Phase 3 inbound EOF: resolve the body's next conn.read() on `id` as null so its
// read loop can end cleanly when the connection closes. Main-loop only.
function __conduit_feed_eof(id) {
  if (typeof id !== 'number')
    throw new TypeError('__conduit_feed_eof(id): id must be a number, got ' + gotContext(id));
  return native.__conduit_feed_eof(id);
}

// Phase 3/abort hard abort/cancel of endpoint `id` (main-loop only). Rejects the
// body's parked conn.read()/conn.write() with a faithful Error(msg) -- the
// opposite of graceful EOF (null-resolve). Call from the main loop on a hard
// stop (res abort / client close / server drop); never from a green body.
function __conduit_abort(id, msg) {
  if (typeof id !== 'number' || (msg !== undefined && typeof msg !== 'string'))
    throw new TypeError('__conduit_abort(id, msg): id must be a number, got ' + gotContext(id) +
      '; msg must be an optional string, got ' + gotContext(msg));
  return native.__conduit_abort(id, msg === undefined ? 'aborted' : msg);
}

// --- Public main-loop conduit streaming API --------------------------------
//
// The internal conduit bridge below (`__`-prefixed) is already proven; these
// two helpers expose a clean, documented surface so callers never reach into
// the internal names. Only the endpoint id (a plain Number) crosses an isolate,
// so the public view is a thin wrapper over `create_conduit_endpoint()` plus
// the internal plumbing.

/**
 * Create a conduit: the main-loop stream view (a real `stream.Duplex`) of one
 * native endpoint -- the public streaming surface. Only the plain-Number endpoint
 * id ever crosses an isolate, so a green body re-links the same endpoint via the
 * green-global `__wrap_conduit_endpoint(id)` (see examples/green_threads_starter.js).
 *
 * Main-loop methods: `bind(res)` relays the body's outbound chunks onto `res`
 * with byte-credit backpressure (res.write() === false pauses the relay, the
 * 'drain' event resumes it); `feed`/`feedEof` deliver inbound chunks to a parked
 * body read; `abort(msg)` hard-cancels parked reads/writes; `setBudget(n)` caps
 * bytes actively backed to res; `query()` reads stats; `pending()`/`flush()`
 * manage the relay buffer; `close()` frees the endpoint deterministically.
 *
 * @param {{ mode?: 'budget' | 'res-write',
 *           onBackpressure?: (full: boolean) => void }} [opts]
 * @returns {import('stream').Duplex & { id: number, backpressured: boolean,
 *   bind: (res: any) => any, feed: (payload: string) => any,
 *   feedEof: () => any, abort: (msg?: string) => any,
 *   setBudget: (n: number) => any, query: () => object,
 *   pending: () => number, flush: () => any, drive: (tasks: any[]) => Promise[],
 *   close: () => any, wrap: () => object }}
 */
function conduit(opts = {}) {
  // Forward the park-authority mode flag to native (plan §3.1: mode is a
  // construction-time arg). Default kBudgetDepth keeps existing callers
  // byte-for-byte unchanged.
  const modeFlag = opts.mode === 'res-write' ? 1 : 0;
  const ep = native.create_conduit_endpoint(modeFlag);
  const id = ep.id;
  // kResWrite re-checks against the actual res.write() boolean in addition to the
  // mandatory depth floor. Gated so kBudgetDepth (default) emits NO extra native
  // calls and stays byte-for-byte unchanged.
  const isResWriteMode = modeFlag === 1;
  // Main-loop relay: mirror res.write()===false onto the native
  // ep->downserver_paused flag (kResWrite tighter gate), read by the body in
  // FnConduitWrite. No-op in kBudgetDepth mode.
  function setDownserverPaused(paused) {
    if (isResWriteMode) native.__conduit_set_paused(id, !!paused);
  }
  if (typeof id !== 'number')
    throw new Error('conduit(): native endpoint is missing an id Number, got ' + gotContext(id));

  let prevBp = false;

  // Fire opts.onBackpressure on a full<->empty transition only.
  function fireBackpressure() {
    const full = stream.__bp;
    if (full !== prevBp) {
      prevBp = full;
      if (opts && typeof opts.onBackpressure === 'function')
        opts.onBackpressure(full);
    }
  }

  // Main loop relay of the bounded out_pipe onto `res` using the Duplex readable
  // side, with byte-credit backpressure (res.write() === false pauses the
  // readable queue; res 'drain' resumes it). This is the Node-stream shape --
  // the conduit is a real Duplex: Readable side = outbound relay, Writable side
  // = inbound feed. Callers can for-await it, resume/pause, and listen for
  // 'drain'/'end'/'close'/'error' like any other stream.
  const stream = new Duplex({
    highWaterMark: 1024,
    // writable side: main -> body inbound feed (main loop only).
    write(chunk, _enc, cb) {
      native.__conduit_feed(id, String(chunk));
      cb();
    },
    // readable: unused — outbound is relayed directly to res (writePending),
    // never pushed onto this side, so no read drive or 'data' plumbing.
    read(_size) {},
    // writable final: main -> body EOF.
    final(cb) {
      try { native.__conduit_feed_eof(id); } catch (_) {}
      cb();
    },
    // destroy: free the endpoint deterministically (idempotent after the UAF fix).
    destroy(err, cb) {
      stream.__closed = true;
      try { native.__wrap_conduit_endpoint(id).close(); } catch (_) { /* idempotent */ }
      cb(err);
    },
  });

  stream._res = undefined;

  // Outbound relay: pop the bounded out_pipe and write each chunk DIRECTLY onto
  // `res`, mirroring the proven harness pattern (ph2/ph4_*). A bounded `pending`
  // holds chunks drained from native but not yet handed to res. res.write()===false
  // is the ONLY backpressure signal and re-drives the relay on the next res
  // 'drain' -- but false does NOT mean "rejected": res has already buffered that
  // chunk, so the relay advances past it and never re-writes it (a re-write
  // duplicates bytes on the wire). Un-written chunks are deferred, never dropped.
  //
  // Outbound is deliberately NOT routed through the Duplex readable side. A
  // push-based relay (stream.push() -> 'data' -> res.write()) lost chunks under
  // active backpressure: the readable side's 1024B high-water mark is decoupled
  // from both the conduit budget and res, so push() returned no signal while the
  // drain outran the flowing 'data' scheduler, with no way to retain or
  // retransmit the pushed-but-unflowed remainder (no HWM break, no res write
  // false, empty buffer/pending at the moment of loss). Writing directly to res
  // and gating on res.write()===false closes that gap.
  let pending = [];
  function writePending() {
    const res = stream._res;
    if (!res || res.writableEnded || stream.__bp) return;
    let i = 0;
    for (; i < pending.length; i++) {
      if (res.write(pending[i]) === false) {
        stream.__bp = true;
        setDownserverPaused(true);
        break;
      }
    }
    // res.write() returning false is a backpressure SIGNAL, not a reject: that
    // chunk is ALREADY buffered by res and will be delivered. Advance PAST it so
    // the next 'drain' does not re-write (duplicate) it; retain only the
    // un-written remainder (i+1..). Retaining pending[i] re-landed those bytes.
    pending = i === pending.length ? [] : pending.slice(i + 1);
  }
  function drainRelay() {
    const res = stream._res;
    if (!res || res.writableEnded || stream.__bp) return;
    const drained = native.__conduit_drain(id);
    if (drained.length) pending = pending.concat(drained);
    writePending();
    // Budget freed DIRECTLY onto res (res.write()===true) WITHOUT a 'drain'
    // event -- the normal loopback / fast-client case. Re-arm the persistent
    // drive set so a body parked on conn.write() re-drives and completes.
    // Without this it never resumes unless res returns false and emits 'drain'.
    if (!stream.__bp) {
      setDownserverPaused(false);
      native.__drive_rearm();
    }
  }

  // main-loop relay: pop the bounded out_pipe and write each chunk directly to res.
  stream.bind = function bind(res_) {
    const res = stream._res = res_;
    if (res && typeof res.on === 'function')
      res.on('drain', () => {
        stream.__bp = false;
        setDownserverPaused(false);
        drainRelay();
        // Active outbound backpressure wake (Phase 4): downstream just freed
        // capacity, so re-arm every persistent drive set -- the ONLY signal that
        // drives DriveResumePass to resolve green bodies parked on conn.write().
        // Mirrors the inbound feed (native.__conduit_feed arms the set). No new
        // spawn argument; the arm originates on the main-loop event thread only.
        native.__drive_rearm();
        fireBackpressure();
      });
    // Hard abort: a client protocol abort / connection drop (HTTP 'aborted',
    // SIGPIPE-class drop) tears the connection down mid-stream. Reject parked
    // bodies so their await throws and the whole settle chain unwinds. Main-loop
    // only (event-loop thread), so calling native.__conduit_abort is safe.
    if (res && typeof res.on === 'function')
      res.on('aborted', () => {
        try { stream.abort('client aborted'); } catch (_) { /* drop: nothing parked */ }
      });
    native.__conduit_bind(id, () => { drainRelay(); });
    stream.__bp = false;
    return stream;
  };
  // main-loop: deliver one inbound chunk to a parked body read (== write()).
  stream.feed = function feed(payload) {
    native.__conduit_feed(id, String(payload));
    return stream;
  };
  // main-loop: resolve the body's next parked read as null (read-loop EOF).
  stream.feedEof = function feedEof() {
    native.__conduit_feed_eof(id);
    return stream;
  };
  // main-loop: hard abort/cancel the endpoint. Rejects the body's parked
  // conn.read()/conn.write() with a faithful Error(msg) -- opposite of feedEof
  // (null-resolve). Mirrors a downstream client abort / server drop.
  stream.abort = function abort(msg) {
    native.__conduit_abort(id, typeof msg === 'string' ? msg : 'aborted');
    return stream;
  };
  // main-loop: cap bytes actively backed to res.
  stream.setBudget = function setBudget(n) {
    native.__conduit_set_budget(id, n >>> 0);
    return stream;
  };
  // main-loop: read-only stats for the endpoint.
  stream.query = function query() { return native.__conduit_query(id); };
  // main-loop: bytes drained from native but not yet accepted by `res` (waiting
  // behind res backpressure). Exposed so the drain-until-empty loop can terminate
  // on the relay buffer, not just the native query() snapshot. The function
  // expression MUST NOT be named `pending`: a named function expression binds
  // its own name inside the body, shadowing the relay-buffer `pending` -- the
  // method then reported the function ARITY (0) instead of the buffer length,
  // and drain-until-empty callers closed while chunks were still retained behind
  // backpressure (wire data loss under parallel streams).
  stream.pending = function pendingCount() { return pending.length; };
  // Flush any chunks still parked in the bounded out_pipe (call after the body
  // settles, before res.end) -- mirrors the harness flush loops. Writes directly
  // to res, retaining any res.write()===false remainder in `pending` for the next
  // res 'drain' (so nothing is dropped under backpressure).
  stream.flush = function flush() {
    const res = stream._res;
    if (!res) return stream;
    const drained = native.__conduit_drain(id);
    if (drained.length) pending = pending.concat(drained);
    writePending();
    return stream;
  };
  // Terminal full drain: move EVERYTHING still native-side (the bounded
  // out_pipe PLUS the whole out_overflow backlog) into `pending` in ONE call,
  // so the close paths land every byte the body produced -- the no-drop
  // contract. The bounded __conduit_drain refills at most up to the budget per
  // call; a fire-and-forget body (writes not awaited) never parks, so its
  // backlog can dwarf the budget and a single bounded flush would silently
  // drop the rest (the short-landing class). Uses the wrapper's
  // drain-everything accessor, which returns undefined once the endpoint is
  // gone (late close is then a safe no-op).
  stream.drainAll = function drainAll() {
    const res = stream._res;
    if (!res || res.writableEnded) return stream;
    const wrap = native.__wrap_conduit_endpoint(id);
    const everything =
        wrap && typeof wrap.drain === 'function' ? wrap.drain() : undefined;
    if (everything && everything.length) pending = pending.concat(everything);
    writePending();
    return stream;
  };
  // Terminal force-delivery: hand every chunk still retained in `pending`
  // (behind res backpressure) to res so the close paths honor their documented
  // no-drop contract -- res buffers these writes and res.end() flushes them to
  // the socket before the FIN. Terminal-only: never call from flush(), where
  // forcing mid-stream would defeat backpressure.
  stream.forcePending = function forcePending() {
    const res = stream._res;
    if (!res || res.writableEnded || !pending.length) return stream;
    const retained = pending;
    pending = [];
    for (const c of retained) res.write(c);
    return stream;
  };
  // Convenience driver: validates each task is [fn, THIS stream's id].
  stream.drive = function drive(tasks) { return conduitDrive(tasks, id); };
  // Idempotent close: deliver any pending outbound chunks to res, signal EOF,
  // free the endpoint, and destroy. No longer relies on the Duplex readable side.
  stream.close = function close() {
    if (stream.__closed) return stream;
    stream.__closed = true;
    const res = stream._res;
    if (res) {
      // Full no-drop drain: out_pipe + the ENTIRE out_overflow backlog in one
      // shot (the bounded __conduit_drain would leave a fire-and-forget
      // backlog behind to be destructed with the endpoint -- short-landing).
      stream.drainAll();
      stream.forcePending();
      if (!res.writableEnded) res.end();
    }
    try { native.__wrap_conduit_endpoint(id).close(); } catch (_) { /* idempotent */ }
    stream.destroy();
    return stream;
  };
  // Rebuild a per-isolate wrapper for this endpoint id (green body's tool).
  stream.wrap = () => native.__wrap_conduit_endpoint(id);
  // plain-Number id, CoW-safe to hand to a green body.
  stream.__epId = id;
  // Byte-credit backpressure flag (res.write() === false).
  Object.defineProperty(stream, 'backpressured', {
    get() { return stream.__bp; }, enumerable: false, configurable: true,
  });
  Object.defineProperty(stream, 'id', {
    get() { return id; }, enumerable: true, configurable: true,
  });

  return stream;
}

/**
 * Drive already-created conduit endpoints persistently: each task is
 * `[fn, numberId]`, where numberId is a conduit endpoint id (validated against
 * `expectedId` when driven from a stream view via `stream.drive(tasks)`).
 * Returns the array of caller-facing Promises (one per task).
 *
 * @param {Array<[Function, number]>} tasks
 * @param {number} [expectedId] When set, every task id must match it.
 * @returns {Promise[]}
 */
function conduitDrive(tasks, expectedId) {
  if (!Array.isArray(tasks) || tasks.length === 0)
    throw new TypeError('conduitDrive(tasks): tasks must be a non-empty array of [fn, numberId], got ' + gotContext(tasks));
  for (const [i, t] of tasks.entries()) {
    if (!Array.isArray(t) || t.length !== 2 || typeof t[1] !== 'number')
      throw new TypeError(`conduitDrive(tasks): task ${i} must be [fn, numberId] with numberId a Number, got ` + gotContext(t));
    if (typeof expectedId === 'number' && t[1] !== expectedId)
      throw new TypeError(`conduitDrive(tasks): task ${i} endpoint id ` + t[1] +
        ' does not match the owning stream id ' + expectedId);
  }
  return native.__drive_persist(tasks.map(t => [greenBody(t[0]), t[1]]));
}

/** @type {{ (fn: (...args: any[]) => any, ...args: any[]): Promise<any>,
 *          // Conduit overload: spawn(fn, [..args], { res }) drives the body
 *          // persistently (native.__drive_persist) and injects a green-local
 *          // `conn` as the body's LAST arg -- spawn OWNS the conduit (auto-created
 *          // + res bound internally); the caller passes only positional args +
 *          // { res } (no endpoint id). See examples/green_threads_starter.js.
 *          // Spawn-arg RPC markers ({kind:'fn'}/{kind:'instance'}) are
 *          // auto-resolved into live callables/proxies before the body runs.
 *          (fn: (...args: any[]) => any, args: any[], opts: { res: any, budget?: number, mode?: 'budget' | 'res-write' }):
 *              { promise: Promise<any>, channel: object },
 *          spawnDrive: (tasks: any[], opts: { res: any }) =>
 *              Array<{ promise: Promise<any>, channel: object }>,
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
  __conduit_abort,
  __conduit_bind_msgs,
  __conduit_post_to_body,
  makeMessagePort,
  close_conduit_endpoint,
  __drive_depth_probe,
   __drive_rearm,
  conduit,
  conduitDrive,
  spawnDrive,
};
