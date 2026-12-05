// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Green threads integration for Node.js.
//
// This native bridge exposes the V8 green-thread scheduler (cooperative,
// single-OS-thread "Model A" with recursive entry calls) together with its
// copy-on-write (COW) heap isolation to user JavaScript through
// `require('green_threads')`.
//
// Execution model
// ---------------
// Green threads run cooperatively on the embedding thread via recursive entry
// calls. Each green thread has an entry point `void(Isolate*, void*)` that is
// a state machine driven by `GreenThread::iteration_count()`:
//
//   * iteration_count == 1  -> the green thread runs its body once.
//   * iteration_count >= 2  -> a no-op re-entry; the body already completed at
//                              iteration 1, so the scheduler only re-enters a
//                              thread after it yields.
//
// `GreenScheduler::Yield()` saves the current green thread, runs the next one
// recursively on the same C++ stack, and returns when control comes back.
// `GreenScheduler::ScheduleLoop()` drains every scheduled green thread to
// completion. Because context switching happens by recursion (never by
// setjmp/longjmp), RAII `HandleScope`/`Context::Scope` nesting naturally tracks
// which green thread is on top.
//
// Copy-on-write
// -------------
// Each green thread owns a `HeapRefTable` mapping main-heap object addresses to
// its own private copies. The mapping is populated lazily: the first time a
// green thread stores a reference to a shared heap object into one of its own
// objects, the COW write barrier (wired into `CombinedWriteBarrierInternal`)
// clones the referenced object for that green thread and records the clone in
// its table. Objects the main thread never writes to stay shared, and main-heap
// objects mutated inside a green thread are invisible to the main thread.
//
// The public helpers `addrOf` and `cowCloneOf` let JavaScript observe this:
//   * `addrOf(obj)`       returns the untagged heap address of `obj`.
//   * `cowCloneOf(obj)`   returns the current green thread's private copy of
//                         `obj` (or undefined if it has not cloned it yet).

#include <cstdint>
#include <cstdio>
#include <string>
#include <cstdlib>
#include <ctime>
#include <pthread.h>
#include <execinfo.h>
#include <csignal>
#include <signal.h>
#include <cstring>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <cmath>
#include <limits>
#include <algorithm>
#include <mutex>
#include <thread>
#include <condition_variable>

#include <fcntl.h>
#include <unistd.h>

#include "node_binding.h"
#include "util.h"

#include "uv.h"

#include "v8.h"

#include "src/common/ptr-compr.h"
#include "src/execution/green-thread.h"
#include "src/execution/green-thread-cow.h"
#include "src/execution/green-thread-scheduler.h"
#include "src/execution/heap-ref-table.h"

// NOTE: green_threads.cc deliberately does NOT include V8 object headers
// (contexts.h, scope-info.h, js-function.h, string.h). Those pull V8's
// heap.h -> tracing/trace-event.h, which collides with node's tracing/trace_event.h
// (pulled below via env-inl.h -> node_internals.h). The internal closure
// scope-walk that needs them now lives in green_threads_gc.cc (the single TU
// allowed to include V8's heap headers), exposed here as the public-API
// CaptureGreenClosureVars(). See green_threads_gc.h for the full rationale.

// GreenGCPause (GC suspension across the green-compile + run window) is defined
// in green_threads_gc.cc, a dedicated V8-context translation unit. Declaring it
// here would pull V8's tracing/trace-event.h (via heap.h -> gc-tracer.h) into
// the same TU as node's tracing/trace_event.h (pulled below via env-inl.h for
// per_process::v8_platform); those two headers define the same symbols under
// different include guards and collide. See green_threads_gc.h for details.
#include "green_threads_gc.h"
#include "green_conduit_endpoint.h"

// Environment / SnapshotData (and the inline accessors used below) live here so
// the green isolate can share the embedding isolate's V8 snapshot blob.
#include "env.h"
#include "env-inl.h"
#include "node_internals.h"
#include "node_snapshot_builder.h"
#include "node_v8_platform-inl.h"

// Diagnostic-only: install during an M2Probe run to capture the location and
// green-thread phase of a fatal SIGSEGV/SIGABRT (macOS writes no core). Prints
// phase + pthread + a backtrace, then re-raises for the default termination so
// the exit code stays 139. Guarded so it never leaks into a release build.
#ifdef V8_ENABLE_GREEN_THREADS
namespace {
bool gt_faulting = false;
void gt_fault_handler(int sig, siginfo_t* si, void* ucp) {
  (void)ucp;
  if (gt_faulting) return;  // avoid recursion / re-entrancy
  gt_faulting = true;
  void* bt[48];
  int n = ::backtrace(bt, 48);
  ::backtrace_symbols_fd(bt, n, 2);
  ::fflush(stderr);
  struct sigaction sa;
  ::memset(&sa, 0, sizeof(sa));
  sa.sa_handler = SIG_DFL;
  ::sigaction(sig, &sa, nullptr);
  ::raise(sig);
}

// RAII: installs gt_fault_handler for the wrapping scope and restores the
// previous disposition on exit.
class GTFaultGuard {
 public:
  GTFaultGuard() {
    ::memset(&sa_impl_, 0, sizeof(sa_impl_));
    sa_impl_.sa_sigaction = gt_fault_handler;
    sa_impl_.sa_flags = SA_SIGINFO;
    ::sigaction(SIGSEGV, &sa_impl_, &prev_);
  }
  ~GTFaultGuard() { ::sigaction(SIGSEGV, &prev_, nullptr); }
 private:
  struct sigaction sa_impl_{};
  struct sigaction prev_{};
};
}  // namespace
#endif

namespace node {
// Forward declaration of the green `g` shell installer, defined below in node
// scope. LiftEmbeddingGlobals (in the anonymous namespace) calls it, so this
// lives here in node scope to match the definition's linkage/scope.
static void InstallGreenGlobalsShell(v8::Local<v8::Context> green_ctx);

namespace {

// Forward declaration (anonymous-namespace scope, matching the definition below
// so the mangled names agree). Called by EnsureGreenContext.
static void InstallGreenAsyncGlobals(v8::Local<v8::Context> green_ctx, v8::Isolate* green_iso);

namespace vi = v8::internal;

using v8::Array;
using v8::BigInt;
using v8::Context;
using v8::Function;
using v8::FunctionCallbackInfo;
using v8::HandleScope;
using v8::EscapableHandleScope;
using v8::FunctionTemplate;
using v8::Isolate;
using v8::Local;
using v8::MaybeLocal;
using v8::Boolean;
using v8::Number;
using v8::Object;
using v8::Persistent;
using v8::Promise;
using v8::Script;
using v8::String;
using v8::Undefined;
using v8::Value;

using vi::Address;  // v8::internal::Address (untagged heap pointer)

// Forward declaration: GreenIoWork (defined further below) is referenced by the
// GreenCallData.pending_reads vector. A declaration suffices -- unique_ptr /
// vector only need the complete type at destruction, which happens where
// GreenIoWork is fully defined.
struct GreenIoWork;
struct GreenCallData;

// One pending bridged embedding-Promise settle. A green async body awaiting a
// bridged emb Promise (e.g. `await fs.promises.readFile(...)`) does NOT suspend
// on an emb Promise directly -- the bridge hands the body a fresh GREEN promise
// GP and returns it immediately, so the body's await parks on GP. The body's
// owning drive worker later resolves GP (into its own green queue) once the emb
// Promise settles. The settle value lives in an emb-rooted Persistent
// (args[0] of the reaction, which runs on emb where the promise lives); the
// green resolve + marshal to green happen on the drive worker, matching the
// gtRead model (GreenIoWork stores buf/err on a libuv pool thread and the
// owning drive worker reads + resolves it after Reactivate).
struct GreenEmbReact {
  // Owning body. MAY be freed (RunTasks teardown, on the async-drive stall path)
  // before the bridged emb-Promise settles, so GreenEmbPromiseReaction must NOT
  // touch this pointer once the drive is gone -- see that reaction.
  GreenCallData* data;
  // Shared async-drive scheduler. Valid only while g_async_drive_active: it is
  // deleted in RunTasks (:3239) after the drive returns, so read it behind the
  // same guard the reaction uses.
  vi::GreenScheduler* sched;
  Persistent<Context> green_ctx_p; // Body's green context (resolve GP here).
  // Green resolver GP = gp_res_p->GetPromise(). Resolved only by the drive
  // worker (normal path); never on the late (stall) path.
  Persistent<Promise::Resolver> gp_res_p;
  // emb-rooted: fulfilled value or rejection reason. Rooted on the emb isolate,
  // so it is safe to Reset/free on the emb realm (the reaction's thread).
  Persistent<Value> settle_val_p;
  std::atomic<bool> emb_settled{false}; // release by reaction, acquire by drive worker.
  bool is_error;                    // Set at creation: false=fulfilled, true=rejected.
  // Free-owner guard. The drive worker (normal path) or the reaction (late
  // stall path, where no worker will drain) frees this react exactly once; the
  // exchange guards the single delete so neither frees twice.
  std::atomic<bool> released{false};
};

// One pending conduit inbound read (a green body's `await conn.read()`). The
// main loop feeds the plain-data payload (and EOF) onto the endpoint's native
// in_pipe; DriveResumePass -- the same main-loop arm callback that resolves
// gtReads -- pulls the next chunk here and resolves this body's awaited green
// Promise into its OWN queue, so the body resumes with the marshalled value.
// Like pending_reads, appended only by the driving body (conn.read() runs green
// with g_green_driving_body pinned) and drained only by its owning drive pass,
// so the vector needs no lock and no live Handle ever crosses an isolate.
struct GreenInboundWork {
  int64_t endpoint_id = -1;             // which conduit endpoint to pull from
  Persistent<Promise::Resolver> green_resolver_p;  // resolved by DriveResumePass
};

// One pending conduit outbound write (a green body's `await conn.write()` that
// exceeded the endpoint's outbound budget and parked). The body enqueues the
// chunk to the endpoint's out_overflow (the main-loop relay drains it onto res),
// registers this work, and returns a green Promise; DriveResumePass resolves it
// the next time res 'drain' frees capacity, so the body retries its write loop on
// the freed out_pipe slot. Like pending_inbound, appended only by the driving body
// (conn.write() runs green with g_green_driving_body pinned) and drained only by
// its owning drive pass, so the vector needs no lock and no live Handle ever
// crosses an isolate.
struct GreenOutboundWork {
  int64_t endpoint_id = -1;  // abort hook (sibling plan): reject parked writes by endpoint
  Persistent<Promise::Resolver> green_resolver_p;  // resolved by DriveResumePass
};

// One pending main->body message recv (a green body's `await conn.recv()` that
// found pending_in_msgs empty and parked -- Phase B). The main loop posts the
// serialized message (neutral wire bytes) onto the endpoint's pending_in_msgs
// and re-arms the drive set; the owning DriveResumePass pulls it here,
// deserializes it IN THE BODY'S GREEN CONTEXT, and resolves this body's awaited
// green Promise into its OWN queue -- the same park/resume hand-off as
// pending_inbound / pending_outbound. Like those, appended only by the driving
// body (conn.recv() runs green with g_green_driving_body pinned) and drained
// only by its owning drive pass, so the vector needs no lock and no live Handle
// ever crosses an isolate.
struct GreenInMsgWork {
  int64_t endpoint_id = -1;             // which conduit endpoint to pull from
  Persistent<Promise::Resolver> green_resolver_p;  // resolved by DriveResumePass
};

// Per-green-thread JavaScript invocation state. A single instance is shared
// between the scheduler's C++ entry point and the running spawnAll call.
struct GreenIR;  // defined below (value marshalling); pointer-only member here
struct GreenCallData {
  Isolate* isolate = nullptr;
  Persistent<Context> context_p;
  // Outstanding green-async reads (gtRead) submitted by this body, in
  // submission order. GreenGtRead appends the GreenIoWork here; the body's
  // owning drive worker resolves each finished read into the body's own queue
  // and frees it. Thread-local g_green_driving_body routes each submission to
  // the correct body; a body's reads are appended only by its setup (embedding
  // thread) and then its owning drive worker, never concurrently, so the vector
  // needs no lock. Kept alive on data (freeing it also frees the reads) until
  // the async teardown loop below clears it.
  std::vector<std::unique_ptr<GreenIoWork>> pending_reads;
  // Outstanding bridged emb-Promise settles (GreenEmbReact), submitted by this
  // body when a bridged method returns an emb Promise (e.g. fs.promises.*). The
  // owning drive worker resolves each settled GP into the body's green queue;
  // like pending_reads, appended only by the setup/green-thread that owns the
  // body and drained only by its owning drive worker -- never concurrently.
  std::vector<std::unique_ptr<GreenEmbReact>> pending_emb;
  // Batch 4 P1: outstanding promise-bridge calls this body issued through the
  // RPC surface and has NOT yet been delivered (or explicitly dropped). The
  // trampoline increments it when it hands the body a green promise; the
  // one-shot drain step decrements it on delivery or stale-drop. The drive
  // loop reads it lock-free so a body parked on a bridged Promise blocks +
  // parks (instead of starving) while its settle is in flight -- the same
  // role pending_emb plays for the legacy bridge.
  std::atomic<int> pending_bridges{0};
  // Batch 4 P2 (persist topology only): bridge ids THIS body issued whose
  // worker-table entry has not delivered/dropped yet. The persistent pass
  // drops the worker-table entries for these ids AT SETTLE CAPTURE: a body
  // that settled can never observe a bridge result (its private microtask
  // queue is destroyed in the same settle branch), so delivering a late
  // settle to its resolver would enqueue reaction jobs onto a dead queue.
  // Late settles then find no id and are dropped at drain (dead-slot free).
  // Appended only by the body's own trampoline (g_green_driving_body is
  // pinned per body iteration) and consumed only by the persistent pass --
  // no lock, no cross-thread access.
  std::vector<uint64_t> bridge_ids;
  // Batch 5a: outstanding RPC handler registrations this body issued (green
  // functions it passed as RPC args, e.g. proxy.on('x', greenFn)). The body's
  // worker increments it at handler registration and the park predicates use
  // it lock-free ("this body can be woken by green-call work"); the persist
  // settle-capture drop and the one-shot settle drop decrement it per dropped
  // handler id. green_call_handler_ids mirrors bridge_ids: appended only by
  // the body's own trampoline thread, consumed only by the settle drops.
  std::atomic<int> pending_green_calls{0};
  std::vector<uint64_t> green_call_handler_ids;
  // Pending conduit inbound reads (a green body's `await conn.read()`). The main
  // loop feeds payloads onto the endpoint's native in_pipe and re-arms the drive
  // set; the owning DriveResumePass resolves each finished read into this body's
  // own queue. Appended only by the driving body (conn.read() runs green with
  // g_green_driving_body pinned) and drained only by that pass -- no lock, no
  // Handle crossing an isolate. Kept on data until the async teardown clears it.
  std::vector<std::unique_ptr<GreenInboundWork>> pending_inbound;
   // Pending conduit outbound writes (a green body's `await conn.write()` that
   // overflowed the endpoint budget and parked -- Phase 4 active backpressure).
   // When downstream (res) frees capacity the owning DriveResumePass resolves each
   // parked write so the body's retry lands in the freed out_pipe slot; the chunk
   // itself was already handed to the main loop's out_overflow relay. Like
   // pending_inbound, appended only by the driving body and drained only by that
   // pass -- no lock, no Handle crossing an isolate. Kept on data until the async
   // teardown clears it.
   std::vector<std::unique_ptr<GreenOutboundWork>> pending_outbound;
   // Pending main->body message recvs (a green body's `await conn.recv()` that
   // parked -- Phase B). The main loop posts serialized messages onto the
   // endpoint's pending_in_msgs and re-arms the drive set; the owning
   // DriveResumePass dequeues + deserializes each in the body's green context
   // and resolves the parked recv. Like pending_inbound/pending_outbound,
   // appended only by the driving body and drained only by that pass -- no
   // lock, no Handle crossing an isolate. Kept on data until teardown frees it.
   std::vector<std::unique_ptr<GreenInMsgWork>> pending_in_msgs;
  // Owned per green-async body: its own MicrotaskQueue. Each async body drives
  // its continuations from its own queue (via Context::GetMicrotaskQueue), so
  // N workers can resume disjoint bodies concurrently without racing one shared
  // queue (DriveGreenAsyncBodiesParallel's per-worker body ownership). The embedder must
  // keep the queue alive until the context is gone; struct-destruction order
  // (context_p declared above) disposes the context first, then this.
  std::unique_ptr<v8::MicrotaskQueue> body_mq_p;
  Persistent<Function> fn_p;      // The user's green-thread body.
  // Isolate that owns fn_p's handle (the embedding isolate in every mode). The
  // body is the embedding Function itself, so its Persistent can only be read
  // back on that isolate -- GreenJSEntry recovers it there before switching to
  // the green isolate/context for execution.
  Isolate* fn_isolate = nullptr;
  // Arguments passed to the body. Each is stored as its own Persistent<Value>
  // cell, wrapped in a unique_ptr so the argument vector can grow (a
  // Persistent<Value> is non-copyable and cannot live in a std::vector by
  // value). Storing each argument as a rooted Persistent cell -- rather than as
  // a transient Local -- is what keeps green-isolate argument values alive from
  // the copy that re-creates them in RunTasks until GreenJSEntry hands them to
  // the body, across the whole ScheduleLoop run.
  std::vector<std::unique_ptr<Persistent<Value>>> args_p;
  Persistent<Value> result_p;   // Body return value.
  // First thrown body's captured exception, rooted on the executing (green)
  // isolate. Captured in GreenJSEntry -- while the TryCatch is still in scope,
  // before its Exit restores the isolate's pending state -- so RunTasks can
  // carry it onto the embedding isolate and re-throw it. Clearing the pending
  // state after capture is what stops the task's exception leaking to a sibling
  // task on the shared green heap (and stops the isolate reporting it as
  // "Uncaught").
  Persistent<Value> exc_p;
  // Disjoint per-worker allocation marker (a small rooted object on the green
  // heap) used by the forced-GC acceptance test (item 2): it is rooted for the
  // whole probe so the forced GC -- which runs while this worker is parked --
  // cannot reclaim it, and post_gc_consistent verifies it survived intact.
  Persistent<Value> marker_p;
  bool threw = false;
  // Thrown-exception metadata. When a body throws a non-array Error-like value,
  // GreenJSEntry reads its resolved `name`/`message` here -- the real prototype
  // is intact at throw time, whereas the structured copy carries no prototype
  // and drops an Error's non-enumerable `message`, so the exact error class is
  // reconstructed faithfully on the embedding isolate in RunTasks. `exc_p` still
  // roots the raw thrown value, used for the non-error copy path.
  bool exc_is_error = false;
  std::string exc_name;
  std::string exc_msg;
  vi::GreenThread* gt = nullptr;  // Underlying green thread descriptor.

  // --- Async (await) support ---
  // Set for a body whose SharedFunctionInfo is an async function (async fn /
  // async arrow / async generator / async concise method). Such a body runs on
  // the EMBEDDING isolate, where Node's async I/O bindings (setTimeout /
  // process / require) actually live -- the fresh green realm cannot host them
  // (its lifted setTimeout calls the Node-internal validateFunction, which is
  // not a global, so it ReferenceErrors). A sync body keeps running green, so
  // genuine compute still parallelizes on the green isolate; only async bodies
  // -- which are inherently serial around I/O -- run on embedding. Its result
  // row in the returned array is a caller-facing Promise resolved (or rejected)
  // by reactions chained onto the body promise and driven by the normal Node
  // event loop. No green parking, drain, or resumer is involved.
  bool awaiting = false;
  // Rooted on data->isolate (the embedding isolate for an async body): the
  // Resolver of the caller-facing Promise handed to the JS caller.
  Persistent<Promise::Resolver> caller_resolver_p;
  Persistent<Context> caller_ctx_p;

  // --- Green-async (await) support ---
  // An async body in shared-heap mode runs on the GREEN isolate (not the
  // embedding isolate). V8 saves an async function's JS stack in its own
  // closure, so when the body parks at `await`, fn->Call returns a pending
  // promise and the C++ frame is already gone -- the body is later resumed by
  // driving the green isolate's microtask queue (RunMicrotasks), with external
  // triggers (timers / I/O) progressed by running the embedding libuv loop.
  // The scheduler/pool only ever drives SYNC bodies, so green-async bodies
  // (async_green) are driven directly here. A green-async body (Option C): an
  // async function whose body runs on the GREEN isolate, so its control flow and
  // compute stay green and `await` cooperatively parks it (its continuation lives
  // in the async closure while fn->Call has returned a pending promise). It holds
  // a bare GreenThread* descriptor (created in SetupAndRunGreenAsyncBody) used
  // ONLY by the cooperative block/resume primitives to free the OS core while
  // parked on I/O -- NOT a runnable green thread and no COW view. `awaiting`
  // stays true so the pool never creates a runnable green thread / COW view for
  // one and the sync teardown loop skips it.
  bool async_green = false;
  // Rooted on data->isolate (the green isolate): the body's pending promise,
  // held from fn->Call until the drive phase settles it.
  Persistent<Promise> async_promise_p;
  // Rooted on the embedding isolate: the resolver of the caller-facing Promise
  // handed to the JS caller. The green body promise settles in the drive loop,
  // at which point a green reaction (GreenGreenCallerResolveFulfilled/Rejected)
  // Enters this isolate and resolves it. `caller_isolate` records which one.
  Isolate* caller_isolate = nullptr;
  // Set once the body promise has settled (a reaction fired and captured the
  // settle value). The drive loop waits for every green-async body to reach
  // this before returning so the caller Promises handed out are settled.
  bool async_settled = false;
  // The value the green body promise settled with (return value if fulfilled,
  // rejection reason if rejected) -- captured by the green settle reaction as a
  // GREEN Persistent (args[0] is a green handle). RunTasks copies it into the
  // embedding isolate and resolves the caller resolver with it.
  Persistent<Value> settle_value_p;

  // --- Batch 2: persistent-worker drive handoff ------------------------------
  // Scheduler bound at body creation (SetupAndRunGreenAsyncBody's drive_sched
  // param): the one-shot drive scheduler during a RunTasks round, the global
  // persistent-drive scheduler on the __drive_persist path. gtRead submissions
  // (GreenGtRead) and bridged-promise reactions (GreenBridgeMethodCallback)
  // capture THIS pointer instead of the g_async_drive_scheduler global, so a
  // one-shot round and the persistent worker can run concurrently (the
  // interference gate's shapes) without cross-binding wakes.
  vi::GreenScheduler* drive_sched = nullptr;
  // Written by the persistent worker at settle hand-off (green side, while the
  // body's isolate scope is live), read by the main loop's settle callback
  // under the set's handoff_mtx (which orders the write before the read):
  // the body's settle value captured into a thread-crossable GreenIR tree,
  // plus faithful-Error reconstruction metadata. The main loop rebuilds the
  // value on the embedding isolate (PersistResolveCallerFromIR) and resolves
  // the caller Promise -- the worker never touches emb, main never re-enters
  // the green isolate after prime.
  GreenIR* settle_ir = nullptr;
  bool settle_is_error = false;   // body promise REJECTED (caller must Reject)
  bool settle_err_recon = false;  // Error-like reason: rebuild via name/message
  std::string settle_err_name;
  std::string settle_err_msg;
  // Set by the main loop's settle callback after resolving the caller Promise;
  // observed (acquire) by the worker before it deletes the body data.
  std::atomic<bool> caller_resolved{false};
};

// Registry from green thread to its call data. The scheduler entry point is
// keyed by the GreenThread pointer the scheduler hands back on every call.
std::unordered_map<vi::GreenThread*, GreenCallData*> g_gt_registry;

// Returns the green address (untagged heap pointer) of a heap object handle,
// matching the key form the COW write barrier stores in each HeapRefTable
// (`Tagged<HeapObject>::ptr() - kHeapObjectTag`).
//
// In this build pointers are uncompressed and V8_ENABLE_DIRECT_HANDLE is off,
// so Local<Object>::operator->() returns a pointer to the handle's internal
// Address slot rather than to the object. The slot holds the tagged heap
// pointer (object address + kHeapObjectTag); dereference it and strip the tag
// to recover the exact untagged address the barrier keys on.
inline Address UntaggedObjectAddress(Local<Object> obj) {
  Address tagged = *reinterpret_cast<Address*>(obj.operator->());
  return tagged - static_cast<Address>(vi::kHeapObjectTag);
}

// ====================================================================
// Shared-green-heap mode (P0)
// --------------------------------------------------------------------
// When the env var GT_SHARED_HEAP is set, green threads execute on a
// dedicated second V8 isolate with its own heap, so a failure inside a
// green body cannot corrupt Node's main isolate; the embedding isolate
// keeps its own context and event loop. Task bodies are re-parsed onto
// the green isolate (so the running code is green Code), task arguments
// are copied into the green heap (so bodies mutate private copies and
// the shared `parent` in the harness is not corrupted), and results are
// copied back out. Every path here is opt-in: the default is the existing
// single-isolate behavior and is left byte-for-byte unchanged.
// ====================================================================

static bool GreenHeapEnabled() {
  // Default ON: shared-heap green threads are the whole point of this fork.
  // Callers can opt out with GT_SHARED_HEAP=0.
  const char* v = ::getenv("GT_SHARED_HEAP");
  return v == nullptr || v[0] != '0';
}

// Per-worker green isolates for async-drive continuation parallelism.
// Default ON (parallel continuations); opt out with GT_ASYNC_WORKER_ISOLATES=0.
static bool AsyncWorkerIsolatesEnabled() {
  const char* v = ::getenv("GT_ASYNC_WORKER_ISOLATES");
  return v == nullptr || v[0] != '0';
}

// Effective green-thread drive-pool size. Unset or invalid (<=0) -> 2 (the new
// default). Positive -> that value. Lets a harness pin the OS worker pool to a
// fixed number regardless of host cores, so real multi-core parallelism is
// exercised deterministically instead of one worker per core.
static int GTNumWorkers(int hw) {
  if (hw < 1) hw = 1;
  const char* wenv = ::getenv("GT_NUM_WORKERS");
  if (wenv == nullptr) return 2;
  int requested = atoi(wenv);
  return (requested > 0) ? requested : 2;
}

// Green isolate (created lazily, tied to the process lifetime). It joins
// Node's own isolate group so it shares the string table, and gets its own
// array-buffer allocator so green-heap corruption stays contained.
static Isolate* g_green_isolate = nullptr;

// Green context (created lazily). A fresh context starts with the standard
// builtins; embedding-defined helper functions (e.g. `fib`) are lifted by
// re-parsing their source, skipping anything that is not real JS (native
// bindings synthesize a non-compilable source, which we detect and skip).
static Persistent<Context> g_green_ctx;

// Stage 1 per-worker green isolate state. When GT_ASYNC_WORKER_ISOLATES is set,
// each async-drive OS worker owns its OWN green isolate so its body's continuations
// run green on that isolate (not the shared g_green_isolate). g_worker_isolates[w]
// is isolate for worker index w; g_worker_ctx_by_iso maps each worker isolate to the
// Persistent that roots its MainContext across a RunTasks call (ContextFor looks it up
// during value copies onto a worker isolate, where no context is otherwise entered).
// When the flag is off everything stays empty and g_worker_isolate_count == 0, so the
// baseline uses green_isolate_ret throughout and behaviour is byte-identical.
static std::vector<Isolate*> g_worker_isolates;
static std::unordered_map<Isolate*, std::unique_ptr<Persistent<Context>>> g_worker_ctx_by_iso;
static int g_worker_isolate_count = 0;

// A persistent copy of the last-built per-worker isolate SET (Isolate* pointers,
// shallow). Reused across RunTasks rounds so the ~3.5ms/isolate Genesis
// (BootstrapIsolate + Context::New bootstrap + AlwaysAllocate arm) in
// EnsureWorkerIsolates is paid ONCE per distinct GT_NUM_WORKERS value instead of
// once per spawnAll round -- the anti-parallel floor proven by the diagnostic
// subagent. g_worker_isolate_cache_count is the GT_NUM_WORKERS the set was built
// for; a different value supersedes it. The rooted bridging contexts live in
// g_worker_ctx_by_iso (single source of truth, preserved across reuse).
static std::vector<Isolate*> g_worker_isolate_cache;
static int g_worker_isolate_cache_count = 0;

// Embedding loader for the green `require` bridge. `require`/`module` are module
// scoped (not on the embedding realm global in file-entry), so green bodies have
// no working require of their own in shared-heap mode. We capture ONE working
// loader once -- `process.mainModule.require`, which is bound to the entry module
// and loads node: builtins -- and root it on the embedding isolate. Captured
// lazily on first GreenBridgeRequire from the embedding realm; the bridge reads
// it on every call.
static Isolate* g_green_emb_loader_isolate = nullptr;
static Persistent<Value> g_green_emb_loader_p;
// The embedding isolate + realm context captured alongside the loader, so the
// green bridge can root emb-handles (the emb require-call receiver, the emb
// promise Then-reactions) and reconstruct the emb context from a persistent.
static Isolate* g_green_embedding_isolate = nullptr;
static Persistent<Context> g_green_emb_ctx_p;

// Capture (once) a working embedding loader and root it on the embedding
// isolate. require/module are module-scoped (not global) in file-entry, so we
// reach the entry module's own `require` through the always-global `process`:
// `process.mainModule.require` is `Module.prototype.require` bound to the entry
// module and loads node: builtins. Returns false (leaving loader unset) only if
// the chain is somehow unavailable -- GreenBridgeRequire then reports clearly.
static void GreenCaptureEmbLoader(Isolate* emb, Local<Context> emb_ctx) {
  if (!g_green_emb_loader_p.IsEmpty()) return;
  {
    v8::Isolate::Scope iso_scope(emb);
    HandleScope hs(emb);
    v8::Context::Scope cs(emb_ctx);
    Local<Value> proc;
    Local<String> pkey =
        String::NewFromUtf8(emb, "process", v8::NewStringType::kNormal)
            .ToLocalChecked();
    if (!emb_ctx->Global()->Get(emb_ctx, pkey).ToLocal(&proc) ||
        !proc->IsObject())
      return;
    // proc.mainModule.require (mainModule may be absent in some runtimes).
    Local<Value> main_mod;
    Local<String> mkey =
        String::NewFromUtf8(emb, "mainModule", v8::NewStringType::kNormal)
            .ToLocalChecked();
    if (!Local<Object>::Cast(proc)->Get(emb_ctx, mkey).ToLocal(&main_mod) ||
        !main_mod->IsObject())
      return;
    Local<Value> req;
    Local<String> rkey =
        String::NewFromUtf8(emb, "require", v8::NewStringType::kNormal)
            .ToLocalChecked();
    if (!Local<Object>::Cast(main_mod)->Get(emb_ctx, rkey).ToLocal(&req) ||
        !req->IsFunction())
      return;
    g_green_emb_loader_isolate = emb;
    g_green_emb_loader_p.Reset(emb, Local<Function>::Cast(req));
    g_green_embedding_isolate = emb;
    g_green_emb_ctx_p.Reset(emb, emb_ctx);
  }
}

// True only while an async-drive round (DriveGreenAsyncBodiesParallel) owns the
// bridged emb-Promise reactions: the drive workers drain + resolve + free each
// GreenEmbReact, and data/sched are valid. Flipped false after the drive returns
// (RunTasks) and before teardown frees data -- so a reaction whose emb-Promise
// settles late (the stall path) can tell the drive is gone and must not touch the
// now-dangling data/sched, nor double-free a react the teardown stopped owning.
static std::atomic<bool> g_async_drive_active{false};

// B5d (R9): in-flight one-shot WAKE intents. A one-shot publisher that intends
// to Reactivate a body's gt (the green-call kHandler/kSerializeError wake and
// the one-shot settled-slot wake) registers its intent under this LEAF mutex,
// in the same critical section that re-checks g_async_drive_active, and
// releases it after the wake. RunTasks drains the counter to zero after the
// flag flips false and BEFORE it frees the drive scheduler and the bare gt
// descriptors -- and the drain OBSERVES the counter under this same mutex:
// the publisher's (active-check + increment) and the drain's observation are
// serialized, so a publisher that passed the fast stale gate can never
// outlive the pointers it wakes with. (A plain atomic-counter drain would
// NOT be sound: a publisher preempted between the check and the increment
// would be invisible to it.) Increment-before-flip -> the drain waits; the
// re-check after the flip -> the stale path frees at source. Without this the
// residual R9 window stays open -- a publisher preempted between the stale
// gate and the wake could ReactivateGreenThread on a freed gt/scheduler (the
// B5b instance-notification class; kHandler/kSerializeError and the settled-
// slot wake still fire there).
static std::mutex g_emb_rpc_wake_intent_mtx;
static std::atomic<size_t> g_emb_rpc_drive_wake_intents{0};

// --- Batch 2: the ONE global persistent-drive worker -------------------------
// A single process-lifetime OS thread + scheduler drives every parked
// persistent set (__drive_persist / conduit bodies). Created on the first
// PersistDrive, joined at process teardown (StopPersistentDriveWorkerOnExit,
// an env AtExit hook). The main loop never runs a drive pass after prime: it
// only publishes sets to the worker, wakes it (g_persist_wake + Reactivate of
// the dedicated wake descriptor), and resolves caller Promises from the
// worker-captured GreenIR settle data. This keeps the ownership invariant:
// green-isolate JS runs ONLY on the worker (after the leading-await prime),
// embedding-isolate JS ONLY on the main loop.
struct GreenResumeSet;  // defined in the persistent-driver section below
static std::thread g_persist_worker_thread;
static vi::GreenScheduler* g_persistent_drive_scheduler = nullptr;
// Dedicated wake descriptor: every persistent wake source Reactivates THIS
// (process-lifetime) bare descriptor instead of a body's gt, so no wake can
// ever race a body-data free. Never blocked, never scheduled -- it only carries
// the react_pending dedup gate + the react_cv_ notify that un-parks the worker.
static vi::GreenThread* g_persist_wake_gt = nullptr;
static std::atomic<bool> g_persistent_worker_stop{false};
// True while the worker thread is alive and processing. Bridged emb-Promise
// reactions consult it (with r->sched == g_persistent_drive_scheduler) to take
// the persistent hand-off path instead of the one-shot / late paths.
static std::atomic<bool> g_persistent_drive_active{false};
// Lock-free park predicate flag: every wake source stores true BEFORE
// Reactivate(wake_gt); the worker clears it at the top of each pass. The
// worker parks on WaitForReactivationWithPred, whose predicate is evaluated
// under react_mutex_ and so must touch only atomics.
static std::atomic<bool> g_persist_wake{false};
// Worker-owned mirror of the live sets (raw pointers; g_persist_sets on the
// main loop keeps its own copy for handle bookkeeping). Guarded by
// g_persist_worker_mtx -- taken only for the vector snapshot/copy, never
// nested with any other lock.
static std::mutex g_persist_worker_mtx;
static std::vector<GreenResumeSet*> g_persist_sets_worker;
static std::once_flag g_persist_worker_once;

// Embedding-promise settle reaction. Fires ON the embedding realm (the emb
// Promise lives there, so its reactions run there when its event loop progresses
// it). Records the settle value (args[0]) into an emb-rooted Persistent and flags
// settlement, then Reactivates the owning body's drive worker so the drive loop
// can resolve the GREEN promise GP the body awaited. Like GreenIoExecute handing
// buf/err back from a libuv pool thread, this only touches emb state + the
// reactivation signal -- all green work happens later on the owning drive worker.
//
// UAF-safety: a stranded react (its emb-Promise has not settled when the drive
// stalls) is deliberately NOT freed by RunTasks teardown -- ownership is
// transferred to this reaction (see RunTasks's async teardown). So r is valid
// here on both paths. On the normal path (drive active) the worker owns r; on
// the late path (drive gone) this reaction is the last owner and frees r.
static void GreenEmbPromiseReaction(const FunctionCallbackInfo<Value>& args) {
  GreenEmbReact* r = static_cast<GreenEmbReact*>(
      v8::External::Cast(*args.Data())->Value());
  v8::Isolate* emb = args.GetIsolate();
  v8::HandleScope hs(emb);
  r->settle_val_p.Reset(emb, args[0]);
  // Capture the scheduler pointer BEFORE flagging settlement: once emb_settled
  // is visible, the observing drive worker may free this react (released-guard),
  // so no field of r may be read after the store. The persistent path only
  // needs sched + the process-lifetime wake descriptor; the one-shot path's
  // r->data read stays safe because body data outlives the one-shot drive.
  vi::GreenScheduler* sched = r->sched;
  r->emb_settled.store(true, std::memory_order_release);
  if (g_async_drive_active.load(std::memory_order_acquire)) {
    // Drive still running: the react is still in the body's pending_emb and a
    // drive worker will drain it, resolve GP with settle_val_p, and free r.
    // Hand off -- leave r owned by the worker and do NOT touch data/sched once
    // the drive is gone (they dangle after RunTasks).
    if (sched != nullptr && r->data != nullptr && r->data->gt != nullptr)
      sched->ReactivateGreenThread(r->data->gt);
    return;
  }
  if (g_persistent_drive_active.load(std::memory_order_acquire) &&
      sched == g_persistent_drive_scheduler && sched != nullptr) {
    // Persistent drive (Batch 2): the global worker owns this body's data and
    // may free it any tick after observing emb_settled -- so NEVER touch
    // r->data here. Wake the worker through the dedicated process-lifetime
    // wake descriptor + the lock-free predicate flag; the worker frees this
    // react (released-guarded) once it sees emb_settled in its stranded watch.
    g_persist_wake.store(true, std::memory_order_release);
    sched->ReactivateGreenThread(g_persist_wake_gt);
    return;
  }
  // Drive already torn down (stall path): no worker will drain this react, and
  // RunTasks transferred its ownership to the reaction (teardown did NOT free
  // it), so this late reaction -- which runs on the embedding realm after
  // RunTasks returned -- is the last reference. Only r->settle_val_p (emb-rooted)
  // and the atomic flag are touched; r's green Persistents are disposed by the
  // delete on the same emb/RunTasks thread path that already resets them at
  // teardown. Free it exactly once (released guards a race with a worker free).
  if (!r->released.exchange(true)) delete r;
}

// One bridged embedding method, exposed to green as a plain JS function. Its
// callback marshals args green->emb, calls the real emb method, and marshals the
// result emb->green. A Promise result is bridged to a fresh GREEN promise (GP)
// the body awaits (see GreenBridgeRequire/GreenEmbReact): the body suspends on GP
// while the emb Promise runs its async I/O on emb, and the drive loop resolves GP
// + Reactivates the body once the emb reaction settles.
struct GreenBridgeMethod {
  Persistent<Value> method_p;    // emb: the function to call.
  Persistent<Value> receiver_p;  // emb: the object it is a property of (this).
};

  // Per-OS-thread pointer to the green-async body whose continuation is currently
  // being driven on this thread. GreenGtRead installs each read here so the body's
  // owning worker can find and resolve it in the body's own queue. Set by the
  // embedding setup thread around a body's first await and by each drive worker
  // around that body's continuations; thread-local so distinct workers never
  // clobber each other's target.
  static thread_local GreenCallData* g_green_driving_body = nullptr;

  // Process-global pointer to the ONE shared GreenScheduler that drives the
  // green-async body pool (created by RunTasks and live for the whole spawnAll).
  // A green-async body's gtRead submits its read against this scheduler and its
  // completion (a libuv pool thread) reactivates the body through it, so the
  // drive worker can park until the I/O finishes. It is a plain (not thread-local)
  // global on purpose: the embedding setup thread, every spawned drive worker, and
  // GT_TRUE_PARALLEL's warm-up all read the same stable value for the run --
  // GreenIoExecute needs no global at all, since it reactivates via the per-read
  // owner pointer captured at submission.
  static vi::GreenScheduler* g_async_drive_scheduler = nullptr;

// --- Phase 0 persistent (park/resume-across-ticks) async drive --------------
// The one-shot driver joins its workers before RunTasks returns, so a green
// async body cannot be parked and later resumed across separate main-loop ticks.
// The persistent path below solves that on the embedding thread: a drive returns
// promptly with bodies parked, and each completed read uv_async_sends a per-drive
// "arm" handle that re-drives the parked set on a later main-loop tick. Two
// process-global pieces coordinate the read-completion path (a libuv pool thread)
// with those main-loop ticks:
//   * g_persistent_drive_count > 0  -> a persistent drive is live, so a completing
//     read must re-arm rather than Reactivate a parked drive worker (there is none).
//   * g_persist_arms                -> the arm handles still registered to receive
//     that re-arm (guarded by g_persist_arms_mtx; touched only on the main loop
//     except by GreenIoExecute, which briefly takes the lock to broadcast).
// Forward declaration; defined in the persistent-driver section below.
static void PersistSendArms();
static std::atomic<int> g_persistent_drive_count{0};
static std::mutex g_persist_arms_mtx;
static std::vector<uv_async_t*> g_persist_arms;

struct GreenValueCopier {
  Isolate* src;  // Isolate the source handle lives on.
  Isolate* dst;  // Isolate to rebuild the value on.
};

// Forward declaration: defined below; GreenBridgeMethodCallback (just after)
// uses it to marshal args/results across the green/embedding isolate boundary.
static std::unique_ptr<Persistent<Value>> CopyValueAcross(
    const GreenValueCopier& copier, Local<Value> value);

static void GreenBridgeMethodCallback(const FunctionCallbackInfo<Value>& args) {
  GreenBridgeMethod* m =
      static_cast<GreenBridgeMethod*>(v8::External::Cast(*args.Data())->Value());
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  Local<Context> gctx = green->GetCurrentContext();
  const int argc = args.Length();

  Isolate* emb = g_green_emb_loader_isolate;
  Local<Context> emb_ctx = Local<Context>::New(emb, g_green_emb_ctx_p);

  // Marshal each green arg to embedding and unbox into emb Locals held in
  // emb_scope (below) so they stay rooted for the whole Call. CopyValueAcross
  // manages its own isolate/handle scopes internally and returns a durable
  // emb-rooted Persistent; we unbox it here while emb_scope is live.
  v8::TryCatch tc(emb);
  {
    v8::Isolate::Scope iso_scope(emb);
    HandleScope emb_hs(emb);
    v8::Context::Scope emb_ctx_scope(emb_ctx);

    std::vector<Local<Value>> emb_argv;
    emb_argv.reserve(argc);
    for (int i = 0; i < argc; i++) {
      GreenValueCopier copier{green, emb};
      auto cp = CopyValueAcross(copier, args[i]);
      emb_argv.push_back(Local<Value>::New(emb, *cp));
    }

    Local<Function> meth =
        Local<Function>::Cast(Local<Value>::New(emb, m->method_p));
    Local<Value> recv = Local<Value>::New(emb, m->receiver_p);
    Local<Value> result;
    if (!meth->Call(emb_ctx, recv, argc, emb_argv.data()).ToLocal(&result)) {
      // Embedding method threw: copy the exception back and rethrow on green.
      Local<Value> exc = tc.HasCaught() ? tc.Exception() : v8::Undefined(emb);
      {
        GreenValueCopier copier{emb, green};
        auto ep = CopyValueAcross(copier, exc);
        v8::Isolate::Scope green_scope(green);
        green->ThrowException(Local<Value>::New(green, *ep));
        args.GetReturnValue().SetUndefined();
        return;
      }
    }

    // Promise result: bridge GP (green) to the body's await via a pending emb
    // settle. The body suspends on GP; the drive loop resolves it once the emb
    // Promise settles.
    if (result->IsPromise()) {
      Local<Context> bctx = gctx;
      Local<Promise::Resolver> gp_res;
      if (!Promise::Resolver::New(bctx).ToLocal(&gp_res)) {
        green->ThrowException(v8::Exception::Error(
            String::NewFromUtf8(green,
                "green_threads: cannot create green promise resolver",
                v8::NewStringType::kNormal).ToLocalChecked()));
        args.GetReturnValue().SetUndefined();
        return;
      }
      Local<Promise> gp = gp_res->GetPromise();
      Local<Promise> emb_p = Local<Promise>::Cast(result);
      const bool is_async = (g_green_driving_body != nullptr);
      if (!is_async) {
        // No body driving -- cannot suspend an await on GP. Fail clearly rather
        // than silently drop the async result.
        Local<Value> e = v8::Exception::Error(String::NewFromUtf8(
            green, "green_threads: async bridge called without a driving body",
            v8::NewStringType::kNormal).ToLocalChecked());
        green->ThrowException(e);
        args.GetReturnValue().SetUndefined();
        return;
      }
      GreenCallData* data = g_green_driving_body;
      // Bind the reaction to the BODY's drive scheduler (one-shot round vs the
      // global persistent worker), not the g_async_drive_scheduler global: a
      // persistent body's reaction must Reactivate through the persistent
      // scheduler even while a one-shot round owns that global (or null).
      vi::GreenScheduler* sched = data->drive_sched;
      auto make_react = [&](bool is_err) {
        GreenEmbReact* r = new GreenEmbReact();
        r->data = data;
        r->sched = sched;
        r->is_error = is_err;
        r->green_ctx_p.Reset(green, bctx);
        r->gp_res_p.Reset(green, gp_res);
        return r;
      };
      GreenEmbReact* ful = make_react(false);
      GreenEmbReact* rej = make_react(true);
      Local<v8::External> ef = v8::External::New(green, ful);
      Local<v8::External> er = v8::External::New(green, rej);
      Local<Function> fulfillFn =
          Function::New(emb_ctx, GreenEmbPromiseReaction, ef).ToLocalChecked();
      Local<Function> rejectFn =
          Function::New(emb_ctx, GreenEmbPromiseReaction, er).ToLocalChecked();
      (void)emb_p->Then(emb_ctx, fulfillFn, rejectFn).ToLocalChecked();
      data->pending_emb.push_back(
          std::unique_ptr<GreenEmbReact>(ful));
      data->pending_emb.push_back(
          std::unique_ptr<GreenEmbReact>(rej));
      args.GetReturnValue().Set(gp);
      return;
    }

    // Sync result: marshal emb -> green within a green scope, then return it.
    Local<Value> gres;
    {
      GreenValueCopier copier{emb, green};
      auto cp = CopyValueAcross(copier, result);
      v8::Isolate::Scope green_scope(green);
      HandleScope green_hs(green);
      gres = Local<Value>::New(green, *cp);
    }
    args.GetReturnValue().Set(gres);
    return;
  }
}

// Wrap an embedding-isolate value into a green proxy so a green body sees a
// working Node API. Functions become GreenBridgeMethod-backed green functions
// (each call round-trips through the embedding isolate); plain objects recurse
// (so nested namespaces like fs.promises.readFile resolve lazily); everything
// else (strings/numbers/arrays/primitive objects) copies via CopyValueAcross.
// `receiver` is the embedding object `v` is a property of and is used as `this`
// when `v` is a function.
static Local<Value> GreenEmbWrapValue(Isolate* green, Local<Context> gctx,
                                      Isolate* emb, Local<Context> emb_ctx,
                                      Local<Value> v, Local<Value> receiver) {
  // One green HandleScope roots every handle created in this call and in any
  // recursion below (including the green proxies returned), so nested results
  // survive until they are Set into their parent object.
  HandleScope top(green);
  v8::Isolate::Scope green_iso(green);
  v8::Context::Scope gc(gctx);
  if (v->IsFunction()) {
    GreenBridgeMethod* m = new GreenBridgeMethod();
    {
      v8::Isolate::Scope emb_iso(emb);
      HandleScope ehe(emb);
      v8::Context::Scope ecs(emb_ctx);
      m->method_p.Reset(emb, v);
      m->receiver_p.Reset(emb, receiver);
    }
    Local<v8::External> ext = v8::External::New(green, m);
    return v8::FunctionTemplate::New(green, GreenBridgeMethodCallback, ext)
        ->GetFunction(gctx).ToLocalChecked();
  }
  // Plain JS object: enumerate on emb, wrapping each child and building the
  // green object. A method child uses `v` as `this`; a nested object child is
  // wrapped recursively so its own methods use itself as `this`.
  if (v->IsObject() && !v->IsArray() && !v->IsDate() && !v->IsRegExp() &&
      !v->IsMap() && !v->IsSet() && !v->IsTypedArray() &&
      !v->IsArrayBuffer() && !v->IsPromise()) {
    Local<Object> gobj = Object::New(green);
    {
      v8::Isolate::Scope emb_iso(emb);
      HandleScope ehe(emb);
      v8::Context::Scope ecs(emb_ctx);
      Local<Object> vobj = v.As<Object>();
      Local<Array> keys = Local<Array>::Cast(
          vobj->GetPropertyNames(emb_ctx)
              .ToLocalChecked());
      for (uint32_t i = 0; i < keys->Length(); i++) {
        Local<String> key =
            Local<String>::Cast(keys->Get(emb_ctx, i).ToLocalChecked());
        Local<Value> child = vobj->Get(emb_ctx, key).ToLocalChecked();
        Local<Value> wrapped;
        if (child->IsFunction()) {
          wrapped = GreenEmbWrapValue(green, gctx, emb, emb_ctx, child, v);
        } else if (child->IsObject() && !child->IsArray() &&
                   !child->IsDate() && !child->IsRegExp() && !child->IsMap() &&
                   !child->IsSet() && !child->IsTypedArray() &&
                   !child->IsArrayBuffer() && !child->IsPromise()) {
          wrapped = GreenEmbWrapValue(green, gctx, emb, emb_ctx, child, child);
        } else {
          GreenValueCopier copier;
          copier.src = emb;
          copier.dst = green;
          auto p = CopyValueAcross(copier, child);
          v8::Isolate::Scope green_scope(green);
          wrapped = Local<Value>::New(green, *p);
        }
        gobj->Set(gctx, key, wrapped).Check();
      }
    }
    return gobj;
  }
  // Non-function value: copy to green.
  GreenValueCopier copier;
  copier.src = emb;
  copier.dst = green;
  auto p = CopyValueAcross(copier, v);
  v8::Isolate::Scope green_scope(green);
  return Local<Value>::New(green, *p);
}

// Green global `require(specifier)` -- LEGACY direct-entry path. Loads a Node
// module by ENTERING the embedding isolate from the calling (green) thread and
// wrapping the exports with emb persistents (GreenBridgeMethod::method_p) on
// the green heap.
//
// TRANSITIONAL FALLBACK ONLY: it is sound when emb access is exclusive to the
// calling thread (sync pool bodies: no pump runs, the main thread is blocked in
// pool.Run) but UNSOUND during an async drive -- a drive worker entering emb
// there races the pump thread's own emb ownership (shared thread_local_top_)
// and corrupts it (the GetRootForNonJSReceiver FATAL). The RPC bridge below
// (GreenBridgeRequireRpc) is the sound path for async drives; this legacy body
// survives for the sync-pool and __drive_persist/conduit paths, which have no
// pump to service RPCs, until those get a service or routing of their own. Its
// method_p-on-green-heap persistents remain the documented GC-FATAL hazard
// class -- removal is a later phase.
static void GreenBridgeRequireLegacy(const FunctionCallbackInfo<Value>& args) {
  Isolate* green = args.GetIsolate();
  HandleScope hs(green);
  Local<Context> gctx = green->GetCurrentContext();

  std::string name;
  if (args[0]->IsString()) {
    v8::String::Utf8Value u(green, args[0]);
    name.assign(*u, u.length());
  } else {
    args.GetReturnValue().Set(
        v8::Exception::TypeError(
            String::NewFromUtf8(green,
                "green_threads.require(specifier): specifier must be a string",
                v8::NewStringType::kNormal).ToLocalChecked()));
    return;
  }

  Isolate* emb = g_green_emb_loader_isolate;
  if (emb == nullptr || g_green_emb_loader_p.IsEmpty()) {
    // No working loader: the eager capture in RunTasks (FIX A) populates it from
    // the embedding realm, so there is nothing to retry here. Do NOT fall back
    // to capturing on the green realm -- the green async context has no `process`
    // (no working require), so this would capture a broken loader and make every
    // require() silently wrong. Fail with a clear error instead.
    args.GetReturnValue().Set(v8::Exception::Error(String::NewFromUtf8(
        green, "green_threads.require: embedding loader unavailable",
        v8::NewStringType::kNormal).ToLocalChecked()));
    return;
  }
  Local<Context> emb_ctx = Local<Context>::New(emb, g_green_emb_ctx_p);

  Local<Value> mod;
  v8::TryCatch tc(emb);
  {
    v8::Isolate::Scope iso_scope(emb);
    HandleScope he(emb);
    v8::Context::Scope ecs(emb_ctx);
    Local<Function> loader =
        Local<Function>::Cast(Local<Value>::New(emb, g_green_emb_loader_p));
    Local<String> nameLocal = String::NewFromUtf8(
        emb, name.c_str(), v8::NewStringType::kNormal).ToLocalChecked();
    Local<Value> argv[1] = {nameLocal};
    if (!loader->Call(emb_ctx, emb_ctx->Global(), 1, argv).ToLocal(&mod)) {
      Local<Value> exc = tc.HasCaught() ? tc.Exception() : v8::Undefined(emb);
      {
        GreenValueCopier copier{emb, green};
        auto ep = CopyValueAcross(copier, exc);
        v8::Isolate::Scope green_scope(green);
        green->ThrowException(Local<Value>::New(green, *ep));
        args.GetReturnValue().SetUndefined();
        return;
      }
    }
  }

  args.GetReturnValue().Set(
      GreenEmbWrapValue(green, gctx, emb, emb_ctx, mod, mod));
}

// ============================================================================
// Green require RPC bridge (lever-1).
//
// Problem: a drive worker running a require()-ing green body used to ENTER the
// embedding isolate directly (GreenBridgeRequireLegacy) while the pump thread
// concurrently owned emb under its own Isolate::Scope (uv_run of the emb loop).
// Two threads in one isolate share emb's single thread_local_top_ -> corrupted
// state -> the GetRootForNonJSReceiver FATAL. V8 isolates are strictly
// single-threaded; there is no narrow fix.
//
// Design: the green worker NEVER enters emb. It enqueues an RPC (module name,
// or {method_id, serialized args}) and blocks on its own completion cv; the
// pump -- the sole legitimate emb owner during the drive, with Isolate::Scope
// already active around both uv_run calls -- services the queue and answers
// with neutral wire bytes (the Phase A/B structured-clone format). Green-side
// proxies carry ONLY a method_id integer in an External: no emb persistent ever
// lands on the green heap, so the legacy method_p GC-FATAL class is
// structurally gone on this path.
//
// Wake (Batch 1/3 shape): the one-shot pump parks on g_emb_rpc_pump_cv
// between iterations (no uv_async handles -- a blocking uv_run(emloop) wedges
// once a live conduit arm keeps the loop busy), woken by the enqueue notify;
// detached mode (persistent sets live, no pump) wakes the main-thread service
// cb through an UNREF'd uv_async on uv_default_loop (GreenEmbRpcDetachedCb).
// The service flag gates both enqueue (the trampoline and the require
// dispatcher fall back to legacy outside the service window) and service (a
// stale fire outside the window is a no-op -- emb is never entered off a
// service thread).
//
// Deadlock-freedom: a blocked worker holds g_green_mutator_lock for its whole
// iteration, so the OTHER workers stall on the lock -- but neither service
// context (pump, main detached cb) ever takes the mutator lock, and the pump
// only stops after every drive worker joined, so a blocked RPC can never be
// orphaned.
//
// v1 limits (documented; later phases): synchronous surface only -- a Promise
// result is an honest error, not a bridged await; no transfer lists (ArrayBuffers
// copy, SharedArrayBuffers share via the serializer delegate); `new` on a proxy
// is an error; module descriptors are cached per name (post-load mutation of
// module.exports is not seen); describe depth is capped with an
// unsupported-stub fallback for graphs that cannot clone or enumerate.
// ============================================================================

struct GreenEmbRpcRequest {
  enum Kind : uint8_t { kRequire, kCall, kInstanceCall };
  Kind kind;
  std::string module_name;              // kRequire
  uint32_t method_id = 0;               // kCall
  // Batch 5a: construct dispatch (kCall with this set -- a constructor IS a
  // registered function, no new registry): the service side runs the compiled
  // Reflect.construct helper instead of the invoke helper, and the result
  // ALWAYS registers as a live instance (never a value snapshot).
  bool is_construct = false;
  // Batch 5a (kInstanceCall): the target instance + method. The service side
  // looks the instance up in the object registry, Gets the method, and applies
  // it with the registry object as receiver -- no per-method registry entries.
  uint64_t instance_id = 0;
  std::string method_name;              // kInstanceCall: wire string
  std::vector<uint8_t> args_wire;       // kCall/kInstanceCall: serialized argv array
  std::vector<std::shared_ptr<v8::BackingStore>> args_sabs;
  // Completion state: written by the pump under req->mtx, read by the blocked
  // worker after cv.wait(done) -- the mutex gives the happens-before edge.
  std::mutex mtx;
  std::condition_variable cv;
  bool done = false;
  bool ok = false;
  std::string error;
  std::vector<uint8_t> result_wire;
  std::vector<std::shared_ptr<v8::BackingStore>> result_sabs;
  // Batch 4 P1 promise-bridge affinity: the calling body's wake target, filled
  // by EmbRpcRoundTrip from the worker's thread-local body context (set by the
  // drive loops around each body iteration -- run_partition for one-shot,
  // PersistentDriveSetPass for persist). Null when no body context is pinned
  // (a call outside any body); the service side fails promise RPCs honestly in
  // that case. Batch 4 P2: both topologies pin the context -- persist bodies
  // carry is_persist + the owning set (the persist wake path never reads
  // gt/sched). Written before the queue push, read by the servicer: the queue
  // mutex is the hand-off edge.
  vi::GreenThread* gt = nullptr;
  vi::GreenScheduler* sched = nullptr;
  bool is_persist = false;
  // Batch 4 P2: the owning persistent set of a persist body's bridge (null
  // for one-shot bodies). The trampoline stamps it onto the worker-table
  // entry so the settle-capture and set-close drops can find that set's
  // stranded entries; the persist settle reaction never reads it (it wakes
  // through the process-lifetime g_persist_wake_gt -- the legacy persistent-
  // branch idiom -- because body data may be freed at any tick).
  GreenResumeSet* set = nullptr;
  // Batch 4 P1 promise-pending marker: set by the service side INSTEAD of a
  // result_wire when the invoked method returned a Promise. The request is
  // marked done immediately (the worker's cv.wait returns WITHOUT the settle)
  // and bridge_id keys the worker-local resolver table entry the trampoline
  // registers. Written by the servicer before done=true under req->mtx, so
  // the worker reads them after cv.wait(done) with the mutex happens-before
  // edge -- the sync wire path never touches these fields.
  bool promise_pending = false;
  uint64_t bridge_id = 0;
};

static std::deque<GreenEmbRpcRequest*> g_emb_rpc_queue;
static std::mutex g_emb_rpc_queue_mtx;
static std::atomic<bool> g_emb_rpc_service_active{false};
// Pump wake channel: the one-shot pump NEVER blocks inside uv_run (see its
// loop -- a blocking uv_run(emloop) wedges forever once a live conduit
// endpoint keeps a ref'd arm on uv_default_loop), so RPC requests wake it
// through this condvar instead of uv_async handles. The pump parks on it
// between iterations (1ms bound); an enqueue notify makes servicing immediate.
static std::mutex g_emb_rpc_pump_mtx;
static std::condition_variable g_emb_rpc_pump_cv;
static std::atomic<size_t> g_emb_rpc_queue_len{0};
static std::atomic<uint32_t> g_emb_rpc_next_method_id{1};
// Batch 4 P1: promise-bridge ids -- a SEPARATE counter from method ids (the
// two namespaces are independent: method ids key the function registry,
// bridge ids key the worker-local resolver table; starting at 1 keeps the
// "id 0 is never valid" convention on both).
static std::atomic<uint64_t> g_emb_rpc_next_bridge_id{1};
// Batch 5a: three more independent namespaces (same "id 0 is never valid"
// convention): object ids key the emb instance registry (service-thread),
// handler ids key the worker-local handler table, and instance-method slot ids
// key the worker-local instance method table (the green proxy's per-method
// External payload).
static std::atomic<uint64_t> g_emb_rpc_next_object_id{1};
static std::atomic<uint64_t> g_emb_rpc_next_handler_id{1};
static std::atomic<uint64_t> g_emb_rpc_next_instance_slot{1};

// Batch 3 service-active inputs. g_emb_rpc_service_active is the UNION of the
// two service contexts that can answer the global queue: the one-shot pump
// (g_emb_rpc_pump_running) and detached mode -- at least one live persistent
// set served by the main thread through g_emb_rpc_detached_async below
// (g_emb_rpc_persist_set_count). Both counters move on the main thread only
// (RunTasks arm/disarm; PersistDrive register; PersistReleaseSet unregister);
// the pump and the workers read the derived flag.
static std::atomic<int> g_emb_rpc_pump_running{0};
static std::atomic<int> g_emb_rpc_persist_set_count{0};
static void EmbRpcRefreshServiceActive() {
  g_emb_rpc_service_active.store(
      g_emb_rpc_pump_running.load(std::memory_order_acquire) > 0 ||
          g_emb_rpc_persist_set_count.load(std::memory_order_acquire) > 0,
      std::memory_order_release);
}

// Service-thread serialization (Batch 3 / plan §4 Batch 3 item 1): the
// one-shot pump thread AND the main-thread detached cb can both be live for
// the SAME global queue (interference scenario), so whichever fires first owns
// the drain and the other waits here; the drain loop is idempotent under the
// mutex (each pop takes g_emb_rpc_queue_mtx, so a serialized waiter simply
// finds the queue empty). LOCK ORDER (never inverted):
//   g_emb_rpc_service_mtx -> g_emb_rpc_queue_mtx (pop only, released before
//   the emb JS runs) -> req->mtx (done flag, released before cv.notify).
// Enqueuers (green workers / the persistent worker) take g_emb_rpc_queue_mtx
// and req->mtx but NEVER g_emb_rpc_service_mtx, and neither service context
// ever takes g_green_mutator_lock -- a blocked enqueuer holds the mutator
// lock while waiting on req->cv, so a service path taking it would deadlock
// (§5). The worker side never services -- enqueue only.
static std::mutex g_emb_rpc_service_mtx;

// Detached-mode service wake (Batch 3): a uv_async on uv_default_loop (the
// Node loop) that runs EmbRpcServiceQueue ON THE MAIN THREAD while persistent
// sets are live and no one-shot pump exists. Lazily armed once by PersistDrive
// (main-thread only, so the arm needs no lock) and NEVER closed: it is
// UNREF'd on purpose -- a ref'd handle would pin the process alive forever,
// and the loop-alive anchors while an RPC can be pending are the per-set
// ref'd arms (Risk 7) plus the one-shot pump's own drain, never this handle.
// An unref'd handle left open at exit costs nothing (Node does not
// uv_loop_close), and closing it would reintroduce an init-vs-closing race
// against a later PersistDrive re-arm for zero benefit.
static uv_async_t g_emb_rpc_detached_async = {};
static std::atomic<bool> g_emb_rpc_detached_armed{false};

// Defensive prime check (Batch 3 / plan §4 Batch 3 item 2): true on the
// thread that starts a drive round -- structurally the Node main-loop thread
// (DriveGreenAsyncBodiesParallel and PersistDrive both run there, before any
// body primes; drive workers, the pump thread, and the persistent worker
// never do). Reaching the RPC enqueue path ON this thread would block on
// req->cv with main as both caller and -- in detached mode -- the only
// servicer: an unrecoverable deadlock. The leading-await contract
// (greenBody / greenConduitBody inject the first await) makes it unreachable,
// so the enqueue paths throw an honest error instead of wedging.
static thread_local bool g_emb_rpc_on_main_thread = false;

// Hazard-5 guard (Batch 3 fix): true on OS threads that run one-shot bodies
// with NO RPC servicer reachable -- GreenThreadPool sync-pool workers and
// M2Probe fan-out workers. Both run while main is blocked inside RunTasks /
// M2Probe, so the detached cb cannot fire and the drive pump is not armed (it
// only exists inside DriveGreenAsyncBodiesParallel, after pool.Run). Batch 3's
// service-active UNION (g_emb_rpc_persist_set_count) makes service_active true
// during those phases whenever a persistent set is live -- an enqueue from
// such a thread would block on req->cv with nobody left to answer it (the
// pre-Batch-3 pump-only flag was false there, so those bodies never reached
// the RPC path). The legacy path is NOT a sound fallback for them either:
// entering emb from a green-armed worker thread trips the shared emb
// thread_local_top_ / x25 execution-state mismatch and FATALs in
// GetRootForNonJSReceiver (pre-existing, reproduced with the service flag
// false -- the same class that motivated the RPC bridge). So the RPC entry
// points check this marker and fail honestly instead (the same "no embedding
// service thread" error the no-service branch throws): no hang, no crash,
// catchable in the body. Set for the worker's whole lifetime: a pool/probe
// worker only ever runs one-shot bodies.
static thread_local bool g_green_no_rpc_servicer_thread = false;

// Batch 4 P1: the CURRENT BODY's RPC affinity on this OS thread -- set by the
// drive loops BEFORE they run any code of a body and cleared after, the same
// thread_local pattern as g_emb_rpc_on_main_thread /
// g_green_no_rpc_servicer_thread above (run_partition for one-shot bodies,
// PersistentDriveSetPass for persist bodies -- Batch 4 P2). EmbRpcRoundTrip
// copies it into the request so the servicer can bind the promise-settle
// reaction to the right worker wake target. Null fields when no body context
// is pinned (a call outside any body) -- the service side then fails promise
// RPCs honestly.
struct GreenEmbRpcBodyCtx {
  vi::GreenThread* gt = nullptr;
  vi::GreenScheduler* sched = nullptr;
  bool is_persist = false;
  // Batch 4 P2: the owning persistent set for a persist body's bridges (null
  // for one-shot). The trampoline stamps it onto the worker-table entry so
  // the settle-capture / set-close drops can find that set's stranded
  // entries. The persist settle reaction IGNORES gt/sched and wakes through
  // the process-lifetime g_persist_wake_gt (body data may be freed at any
  // tick; the wake descriptor never is).
  GreenResumeSet* set = nullptr;
};
static thread_local GreenEmbRpcBodyCtx g_emb_rpc_body_ctx = {};

// Service-thread-only registry of bridged emb functions (+ their receiver),
// and the per-module-name descriptor wire cache. Process lifetime,
// intentionally never freed: method ids must stay valid for the whole process.
// Mutated only inside EmbRpcServiceQueue, serialized by g_emb_rpc_service_mtx
// (Batch 3: the one-shot pump thread and the main-thread detached cb share
// these -- never two threads at once without the mutex).
struct GreenEmbRpcMethod {
  v8::Global<v8::Value> fn;
  v8::Global<v8::Value> recv;  // may be empty
};

static std::unordered_map<uint32_t, std::unique_ptr<GreenEmbRpcMethod>>&
EmbRpcMethodRegistry() {
  static auto* reg =
      new std::unordered_map<uint32_t, std::unique_ptr<GreenEmbRpcMethod>>();
  return *reg;
}

static std::unordered_map<std::string, GreenQueuedMessage>&
EmbRpcModuleCache() {
  static auto* cache = new std::unordered_map<std::string, GreenQueuedMessage>();
  return *cache;
}

// JS-level invoke/require/construct helpers, compiled once into the emb
// context on the pump thread. The pump runs emb JS on a thread that ALTERNATES
// emb ownership with the main thread, and V8's C++ TryCatch capture depends on
// handler-chain address classification (TopExceptionHandlerType compares
// try_catch_handler_address() against the stack-chained thread->handler_) that
// is not reliable across that alternation -- a failed embedder-side Call can
// come back empty with tc.HasCaught() false. Catching INSIDE emb JS removes
// the dependence entirely: the helpers wrap the real call in try/catch and
// return a cloneable envelope {ok:true, v} / {ok:false, e:String(message)}, so
// the pump never needs C++ exception capture for invoke/require/construct at
// all.
static v8::Global<v8::Function> g_emb_rpc_invoke_fn;
static v8::Global<v8::Function> g_emb_rpc_require_fn;
// Batch 5a: construct helper -- Reflect.construct(fn, args, fn) in the same
// envelope shape as the invoke helper. Non-class targets throw naturally
// (TypeError "not a constructor") -> the honest error envelope; a class
// returns the fresh instance, which the service side ALWAYS registers as a
// live instance (§2.3 -- construct results are never value-snapshotted).
static v8::Global<v8::Function> g_emb_rpc_construct_fn;

static const char* kEmbRpcInvokeSrc =
    "(function (fn, recv, args) {"
    "  try { return { ok: true, v: Reflect.apply(fn, recv, args) }; }"
    "  catch (e) { return { ok: false, e: String((e && e.message) || e) }; }"
    "})";

static const char* kEmbRpcConstructSrc =
    "(function (fn, args) {"
    "  try { return { ok: true, v: Reflect.construct(fn, args, fn) }; }"
    "  catch (e) { return { ok: false, e: String((e && e.message) || e) }; }"
    "})";

static const char* kEmbRpcRequireSrc =
    "(function (loader, name) {"
    "  try { return { ok: true, v: loader(name) }; }"
    "  catch (e) { return { ok: false, e: String((e && e.message) || e) }; }"
    "})";

static bool EmbRpcCompileHelper(v8::Isolate* emb, v8::Local<v8::Context> ctx,
                                const char* src,
                                v8::Global<v8::Function>* out) {
  v8::MaybeLocal<v8::Script> compiled = v8::Script::Compile(
      ctx, v8::String::NewFromUtf8(emb, src, v8::NewStringType::kNormal)
               .ToLocalChecked());
  v8::Local<v8::Script> script;
  if (!compiled.ToLocal(&script)) return false;
  v8::Local<v8::Value> out_v;
  if (!script->Run(ctx).ToLocal(&out_v) || !out_v->IsFunction()) return false;
  out->Reset(emb, out_v.As<v8::Function>());
  return true;
}

static bool EmbRpcEnsureHelpers(v8::Isolate* emb, v8::Local<v8::Context> ctx) {
  if (!g_emb_rpc_invoke_fn.IsEmpty() && !g_emb_rpc_require_fn.IsEmpty() &&
      !g_emb_rpc_construct_fn.IsEmpty())
    return true;
  if (g_emb_rpc_invoke_fn.IsEmpty() &&
      !EmbRpcCompileHelper(emb, ctx, kEmbRpcInvokeSrc, &g_emb_rpc_invoke_fn))
    return false;
  if (g_emb_rpc_require_fn.IsEmpty() &&
      !EmbRpcCompileHelper(emb, ctx, kEmbRpcRequireSrc, &g_emb_rpc_require_fn))
    return false;
  if (g_emb_rpc_construct_fn.IsEmpty() &&
      !EmbRpcCompileHelper(emb, ctx, kEmbRpcConstructSrc,
                           &g_emb_rpc_construct_fn))
    return false;
  return true;
}

// Read a {ok, v/e} envelope produced by the helpers: *ok_out false means the
// JS catch fired and *err_out carries the stringified message.
static bool EmbRpcUnwrapEnvelope(v8::Isolate* emb, v8::Local<v8::Context> ctx,
                                 v8::Local<v8::Value> env_v, bool* ok_out,
                                 std::string* err_out,
                                 v8::Local<v8::Value>* v_out) {
  if (!env_v->IsObject()) return false;
  v8::Local<v8::Object> env = env_v.As<v8::Object>();
  v8::Local<v8::Value> ok_v;
  if (!env->Get(ctx, v8::String::NewFromUtf8Literal(emb, "ok")).ToLocal(&ok_v))
    return false;
  *ok_out = ok_v->BooleanValue(emb);
  if (!*ok_out) {
    v8::Local<v8::Value> e_v;
    if (env->Get(ctx, v8::String::NewFromUtf8Literal(emb, "e")).ToLocal(&e_v) &&
        e_v->IsString()) {
      v8::String::Utf8Value m(emb, e_v);
      if (*m != nullptr) err_out->append(*m, static_cast<size_t>(m.length()));
    }
    return true;
  }
  if (!env->Get(ctx, v8::String::NewFromUtf8Literal(emb, "v")).ToLocal(v_out))
    return false;
  return true;
}

static uint32_t EmbRpcRegisterFunction(v8::Isolate* emb,
                                       v8::Local<v8::Value> fn,
                                       v8::Local<v8::Value> recv) {
  uint32_t id =
      g_emb_rpc_next_method_id.fetch_add(1, std::memory_order_relaxed);
  auto m = std::make_unique<GreenEmbRpcMethod>();
  m->fn.Reset(emb, fn);
  if (recv->IsObject()) m->recv.Reset(emb, recv);
  EmbRpcMethodRegistry().emplace(id, std::move(m));
  return id;
}

// ============================================================================
// Batch 4 P1/P2: promise-result bridge (one-shot drive + persist/conduit
// topologies).
//
// A bridged method that returns an emb Promise: the service side attaches a
// settle reaction (the fork's single idiom: Promise::Then + Function::New +
// External, see GreenBridgeMethodCallback) to a heap EmbRpcPromiseSlot and
// marks the request done IMMEDIATELY with the promise-pending marker -- no
// worker cv.wait spans the settle. The reaction runs wherever the emb promise
// settles (emb-owner threads only: the one-shot pump, main in detached mode,
// or the window-open drain): it serializes the settle value ON EMB into
// neutral wire bytes (GreenSerializeValue, the same serializer + SAB delegate
// the sync RPC path uses -- no V8 handle ever crosses threads for a promise
// result), pushes the slot onto the settled queue, and reactivates a wake
// target: one-shot -> the owning body's gt (the GT one-shot reaction idiom);
// persist -> the process-lifetime g_persist_wake_gt + g_persist_wake (the GT
// persistent reaction idiom -- NEVER body data, NEVER the mutator lock).
// The owning drive worker drains the queue (one-shot: run_partition; persist:
// PersistentDriveSetPass + the worker-loop reclaim sweep), deserializes the
// wire in the body's OWN green ctx (ConduitDeserializeMsg, the trampoline's
// existing result-deserialization call), and resolves/rejects the green
// promise the body awaits. The body's await parks via the EXISTING scheduler
// machinery (pending_bridges + BlockGreenThread + the park predicate) -- no
// new park or wait is added anywhere.
//
// LIFETIME: the slot is allocated by the servicer and freed exactly once --
// by the reaction itself when the one-shot drive is already gone (stale
// discipline), by the owning worker's drain step on delivery/stale-drop, by
// the RunTasks-level teardown drain at drive end (one-shot), or by the
// persistent pass drain / worker-loop sweep on dead persist slots (settle
// after the body's table entry was dropped at settle capture or set close --
// a persist settle has NO stale-free path at settle time: the slot always
// queues, and drop-at-drain by id lookup is its stale discipline). A
// NEVER-SETTLING emb promise (leaked by user code) leaks its slot for the
// process lifetime -- ACCEPTED, the same class as the legacy pending_emb v1
// leak (see the PersistentDriveSetPass stranded-watch comment).
// ============================================================================
struct EmbRpcPromiseSlot {
  uint64_t id;                 // bridge id (g_emb_rpc_next_bridge_id)
  bool is_persist;             // true for persist-body bridges (Batch 4 P2)
  vi::GreenThread* gt;         // owning body's wake descriptor (one-shot)
  vi::GreenScheduler* sched;   // the body's drive scheduler (one-shot)
  // Published by the reaction (release) right before the queue push; the
  // drainer observes it via the queue mutex. Informational in P1 -- queue
  // membership is the delivery signal.
  std::atomic<bool> settled;
  bool ok;                     // true = fulfilled wire, false = rejection
  std::string wire;            // serialized settle value (ok=true) or empty
  // Out-of-band SharedArrayBuffers of the settle value (SAB parity with the
  // sync RPC result path; shared, never detached).
  std::vector<std::shared_ptr<v8::BackingStore>> sabs;
  // Honest message for ok=false: the rejection reason's message (or string),
  // or the serializer's DataCloneError-class message on a failed clone.
  std::string error;
};

// Settled-slot queue. LEAF lock (same discipline as the conduit endpoint's
// msgs_mtx): NEVER held across a V8 call, a uv_async_send, or any other lock
// -- the reaction pushes under it and Reactivates OUTSIDE it; the drainer pops
// into a local vector under it and does all V8 work outside. It lives OUTSIDE
// the Batch-3 g_emb_rpc_service_mtx lock order (a servicer never takes it
// while holding service_mtx: the push happens in the settle reaction, not in
// the service drain), so no lock-order edge is added to the documented chain.
static std::mutex g_emb_rpc_settled_mtx;
static std::deque<EmbRpcPromiseSlot*> g_emb_rpc_settled_queue;
static std::atomic<size_t> g_emb_rpc_settled_len{0};
// Batch 4 P2: outstanding PERSIST-body bridge table entries -- the lock-free
// proxy for "any body in a live set has an undelivered bridge" that the
// persistent worker's park predicate needs (the predicate runs under
// react_mutex_ and may touch ONLY atomics; the per-body pending_bridges
// counters live behind the set/parked vectors, which the predicate must not
// take). Incremented by the trampoline when it registers a persist bridge;
// decremented EXACTLY ONCE per table entry's terminal event -- delivery at
// the pass drain, the settle-capture drop, or the set-close drop. A
// queue-side free of a dead slot never touches it.
static std::atomic<int> g_emb_rpc_persist_bridges{0};

// Common settle hand-off: publish the slot's outcome, then either free it
// (the one-shot drive is already gone -- no worker will ever drain) or enqueue
// it and Reactivate a wake target. Runs on an emb-owner thread; takes NO
// mutator lock and touches NO green V8 handle (wire bytes only).
static void EmbRpcPublishSettledSlot(EmbRpcPromiseSlot* slot) {
  // Read the affinity fields BEFORE the settled store: once settled is
  // visible the queue push may hand the slot to a drainer that frees it
  // (mirrors the legacy reaction's capture-before-flag discipline).
  vi::GreenThread* gt = slot->gt;
  vi::GreenScheduler* sched = slot->sched;
  slot->settled.store(true, std::memory_order_release);
  if (!slot->is_persist &&
      !g_async_drive_active.load(std::memory_order_acquire)) {
    // Stale discipline (P1): the one-shot drive already ended -- the owning
    // worker's table is gone and nothing will drain the queue. Free the slot
    // here (the reaction is the last owner) and do NOT enqueue. Does NOT
    // apply to persist slots (below): there is no drive-end flag for the
    // persistent topology -- a persist slot's stale discipline is
    // drop-at-drain by id lookup (plan §5).
    delete slot;
    return;
  }
  // B5d (R9): the one-shot wake intent -- the same discipline as
  // EmbRpcPublishGreenCall. The intent registers under the dedicated
  // wake-intent leaf mutex WITH an active re-check (the fast gate above is
  // the common post-drive free path; this re-check is the sound pair), and
  // RunTasks drains the counter to zero after the flag flips false and
  // before it frees the drive scheduler / the bare gt descriptors -- the
  // drain observes the counter under the SAME mutex, so a publisher that
  // passed the fast gate can never outlive the pointers it wakes with. A
  // persist slot never takes an intent (its wake is the process-lifetime
  // descriptor).
  bool wake_intent = false;
  bool drop_slot = false;
  if (!slot->is_persist) {
    std::lock_guard<std::mutex> rk(g_emb_rpc_wake_intent_mtx);
    if (!g_async_drive_active.load(std::memory_order_acquire)) {
      // The drive ended between the fast gate and this section: free the
      // slot here (the reaction is the last owner; it was never queued).
      drop_slot = true;
    } else {
      g_emb_rpc_drive_wake_intents.fetch_add(1, std::memory_order_acq_rel);
      wake_intent = true;
    }
  }
  if (drop_slot) {
    delete slot;
    return;
  }
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
    g_emb_rpc_settled_queue.push_back(slot);
    g_emb_rpc_settled_len.fetch_add(1, std::memory_order_release);
  }
  if (slot->is_persist) {
    // Batch 4 P2 persist wake -- mirrors the LEGACY GreenEmbPromiseReaction
    // persistent branch: NEVER touch the slot's body-derived fields (gt/sched
    // name the owning body, which the worker may free any tick after a settle
    // -- and after a set close the body data is gone entirely), take NO
    // mutator lock, and wake through the process-lifetime wake descriptor +
    // the lock-free flag instead. The null checks cover the process-teardown
    // window (the scheduler + wake descriptor are deleted at AtExit AFTER the
    // worker joins; a settle firing after that leaves the slot queued for a
    // process that is exiting -- the accepted never-settling-promise class).
    g_persist_wake.store(true, std::memory_order_release);
    if (g_persistent_drive_scheduler != nullptr && g_persist_wake_gt != nullptr)
      g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt);
    return;
  }
  // Wake the owning worker (one-shot; any-thread, lock-free react_queue_; the
  // gt is valid under the g_async_drive_active contract -- same guarantee the
  // legacy one-shot reaction relies on). Outside the leaf lock.
  if (sched != nullptr && gt != nullptr) sched->ReactivateGreenThread(gt);
  if (wake_intent)
    g_emb_rpc_drive_wake_intents.fetch_sub(1, std::memory_order_acq_rel);
}

// Fulfill reaction: serialize args[0] ON EMB into the slot's wire, then hand
// off. A failed clone (DataCloneError class) records ok=false with the
// serializer's honest message -- the body sees a rejection, never a hang.
static void FnEmbRpcPromiseSettle(const FunctionCallbackInfo<Value>& args) {
  EmbRpcPromiseSlot* slot = static_cast<EmbRpcPromiseSlot*>(
      v8::External::Cast(*args.Data())->Value());
  v8::Isolate* emb = args.GetIsolate();
  v8::HandleScope hs(emb);
  v8::Local<v8::Context> ctx = emb->GetCurrentContext();
  v8::Local<v8::Value> value =
      args.Length() > 0 ? args[0] : v8::Undefined(emb);
  GreenQueuedMessage qm;
  std::string serr;
  bool ok = !ctx.IsEmpty() &&
            GreenSerializeValue(emb, ctx, value, &qm, &serr);
  slot->ok = ok;
  if (ok) {
    slot->wire.assign(reinterpret_cast<const char*>(qm.data.data()),
                      qm.data.size());
    slot->sabs = std::move(qm.shared_array_buffers);
    slot->error.clear();
  } else {
    slot->wire.clear();
    slot->error = serr.empty()
                     ? "green promise RPC: settle value is not cloneable"
                     : serr;
  }
  EmbRpcPublishSettledSlot(slot);
}

// Rejection reaction: same flow with ok=false. The honest message is the
// reason's `message` property when it is a string-carrying object (the fs
// ENOENT-class Error), else the stringified reason -- the drain step rebuilds
// a plain Error from it on the body's green ctx (the RPC-path convention).
static void FnEmbRpcPromiseReject(const FunctionCallbackInfo<Value>& args) {
  EmbRpcPromiseSlot* slot = static_cast<EmbRpcPromiseSlot*>(
      v8::External::Cast(*args.Data())->Value());
  v8::Isolate* emb = args.GetIsolate();
  v8::HandleScope hs(emb);
  v8::Local<v8::Context> ctx = emb->GetCurrentContext();
  v8::Local<v8::Value> reason =
      args.Length() > 0 ? args[0] : v8::Undefined(emb);
  std::string msg;
  if (!ctx.IsEmpty() && reason->IsObject()) {
    v8::Local<v8::Value> m;
    if (reason.As<v8::Object>()
            ->Get(ctx, v8::String::NewFromUtf8Literal(emb, "message"))
                .ToLocal(&m) &&
        m->IsString()) {
      v8::String::Utf8Value u(emb, m);
      if (*u != nullptr) msg.assign(*u, static_cast<size_t>(u.length()));
    }
  }
  if (msg.empty()) {
    v8::String::Utf8Value u(emb, reason);
    if (*u != nullptr) msg.assign(*u, static_cast<size_t>(u.length()));
  }
  slot->ok = false;
  slot->wire.clear();
  slot->sabs.clear();
  slot->error = msg.empty() ? "green promise RPC: embedding promise rejected"
                            : msg;
  EmbRpcPublishSettledSlot(slot);
}

// Worker-local bridge table: bridge id -> the green promise resolver (and the
// body's green ctx) the trampoline handed the body. OWNED BY THE OWNING WORKER
// THREAD ONLY (the green-heap Persistents root the resolver against GC; only
// that worker touches the map). Entries are freed on delivery or dropped at
// one-shot drive end (run_partition teardown) / persist body settle capture /
// persist set close; a late settle that finds no id is dropped at drain.
struct GreenEmbRpcBridgeEntry {
  Persistent<Promise::Resolver> resolver_p;
  Persistent<Context> ctx_p;  // the body's green ctx (resolve + deserialize)
  v8::Isolate* iso = nullptr;  // the body's green isolate (ctx_p's isolate)
  // Batch 4 P2: the owning persistent set (null for one-shot bodies). A set
  // close drops the entries whose owner_set matches it -- belt-and-suspenders:
  // the settle-capture drop already removed every entry of a settled body,
  // and every body of a set settles before the set closes.
  GreenResumeSet* owner_set = nullptr;
};

static std::unordered_map<uint64_t,
                          std::unique_ptr<GreenEmbRpcBridgeEntry>>&
EmbRpcBridgeTable() {
  static thread_local std::unordered_map<
      uint64_t, std::unique_ptr<GreenEmbRpcBridgeEntry>> table;
  return table;
}

// Batch 4 P2: reclaim DEAD persist bridge slots -- settled slots whose table
// entry is gone (the settle-capture drop or the set-close drop already removed
// it; the resolver will never be delivered). Runs on the persistent worker
// only (the table is worker-local): an in-place sweep of the settled queue
// under the leaf lock, so a stranded slot can never outlive the last set (no
// leak per settle). Live entries (table hit -- a pass owns their delivery)
// and one-shot slots (any !is_persist slot: its owning one-shot worker
// delivers it) are LEFT for their owners. Deleting a slot under the leaf lock
// follows the RunTasks teardown-drain precedent (plain delete, no V8 work).
static void EmbRpcReclaimDeadPersistSlots() {
  std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
  auto& table = EmbRpcBridgeTable();
  for (auto it = g_emb_rpc_settled_queue.begin();
       it != g_emb_rpc_settled_queue.end();) {
    EmbRpcPromiseSlot* slot = *it;
    if (slot->is_persist && table.find(slot->id) == table.end()) {
      it = g_emb_rpc_settled_queue.erase(it);
      g_emb_rpc_settled_len.fetch_sub(1, std::memory_order_release);
      delete slot;
    } else {
      ++it;
    }
  }
}

// ============================================================================
// Batch 5a: the green object bridge -- construct dispatch, the emb instance
// registry, green proxy objects, handler marshaling, and the B5c per-owner
// green-call inboxes.
//
// SURFACE MODEL (plan §2): a green body constructs a real emb object
// (`new events.EventEmitter()`), gets back a green PROXY (internal-field
// object, field[0] = instance id -- BuildWrapper idiom, no emb handle ever
// crosses), and calls its methods through kInstanceCall RPCs. Green functions
// passed as RPC args (proxy.on('x', greenFn)) become HANDLER MARKERS: the
// service post-binds an emb wrapper Function carrying ONLY the handler id;
// when the emb event fires (main or pump -- both emb owners) the wrapper
// serializes the event args on emb and routes a work entry DIRECTLY into the
// owning body's private FIFO inbox (B5c per-owner ordered routing); the
// owning drive worker drains its inboxes, deserializes in the body's green
// ctx, and invokes the green fn (its promise reactions run at the existing
// checkpoint).
//
// LOCK DISCIPLINE (hazards §5):
//   g_emb_rpc_service_mtx -> g_emb_rpc_queue_mtx (pop only) -> req->mtx
//   g_emb_rpc_object_mtx  -- registry mutex; one-way order UNDER service_mtx
//     (service paths nest it; the handler wrapper takes it ALONE -- it must
//     never take service_mtx, because a synchronously-invoked emit() fires
//     wrappers re-entrantly INSIDE a service drain). It is held across emb
//     V8 calls (identity walk + method-surface capture) -- accepted because
//     no other g_emb_rpc lock is ever taken under it and the captured
//     surfaces are plain method objects (accessor surfaces that emit mid-Get
//     are out of scope, R6).
//   The B5c green-call inbox locks (g_emb_rpc_green_inbox_mtx registry +
//     each EmbRpcGreenInbox::mtx + g_emb_rpc_persist_inbox_mtx) -- ALL LEAF
//     (settled_mtx discipline): never held across a V8 call, a uv_async_send,
//     or any other lock (the registry is never held while taking an inbox
//     lock and vice versa). Wakes happen OUTSIDE them.
//   Handler / instance-method / instance-cache tables are worker-local
//   thread_locals (green-heap Persistents only on their OWNING worker --
//   EmbRpcBridgeTable discipline). Emb objects live ONLY in the emb-heap
//   registry Globals; the green side carries ids in External/plain integers.
// ============================================================================

// --- emb instance registry (service-thread + emb-owner wrappers only) -------

struct GreenEmbRpcObject {
  v8::Global<v8::Object> obj;     // the REAL emb object (emb heap only)
  std::string ctor;               // constructor name (honest error strings)
  std::vector<std::string> names; // method surface captured at registration
  // B5b pending-error buffer (§2.7 / T3): a stream-shaped live result can
  // emit 'error' (fs.createReadStream ENOENT) BEFORE the green side's own
  // .on('error') subscription lands -- the green .on RPCs are sequential
  // round-trips and the emb stream flows off the FIRST .on('data'). The auto
  // 'error' notify listener snapshots the error-event args here (emb thread,
  // serialized once); a later .on('error', cb) for this instance replays the
  // snapshot to cb as a kHandler so the rejection is faithful (no silent
  // drop, no unhandled-error throw). Cleared on first replay.
  bool has_pending_error = false;
  std::string pending_error_wire;
  std::vector<std::shared_ptr<v8::BackingStore>> pending_error_sabs;
  // B5c pending-'end' buffer: the same registration race covers the OTHER
  // terminal event. 'end' fires once, with no args -- but a fully buffered
  // response drains within the ~1ms window between the green .on('data') RPC
  // (which starts flowing) and the .on('end') RPC landing, so 'end' can fire
  // with no listener yet: the resolve is silently dropped and the green await
  // strands forever (the multi-worker gate HANG signature). The auto 'end'
  // notify listener sets this flag (emb thread); a later .on('end', cb) for
  // this instance replays it to cb as a kHandler (empty argv). Cleared on
  // first replay.
  bool has_pending_end = false;
};

static std::mutex g_emb_rpc_object_mtx;

static std::unordered_map<uint64_t, std::unique_ptr<GreenEmbRpcObject>>&
EmbRpcObjectRegistry() {
  static auto* reg =
      new std::unordered_map<uint64_t, std::unique_ptr<GreenEmbRpcObject>>();
  return *reg;
}

// Registration cap for the captured method surface (function-valued keys;
// non-functions skipped -- getters/values are out of scope v1, R6). B5b:
// raised 32 -> 64 and the scan extended to the FULL prototype chain -- a
// factory result (fs.createReadStream -> ReadStream) carries 'on' four levels
// up (ReadStream -> Readable -> Stream -> EventEmitter) and B5b item 2
// requires the factory proxy surface to include on/pause/resume; an
// own+immediate-proto scan (B5a) misses them. The chain walk is capped
// (kEmbRpcProtoChainCap) and names dedup across levels (stream prototypes
// redeclare constructor/on/off/... several times).
static constexpr int kEmbRpcInstanceMethodCap = 64;
static constexpr int kEmbRpcProtoChainCap = 12;

// Capture the method surface ONCE at registration. Best-effort: a throwing
// key skips itself; the whole capture runs under a TryCatch so an exotic
// object truncates the surface instead of failing the registration.
static void EmbRpcCaptureMethodSurface(v8::Isolate* emb,
                                       v8::Local<v8::Context> ctx,
                                       v8::Local<v8::Object> obj,
                                       std::vector<std::string>* names_out) {
  v8::TryCatch tc(emb);
  auto scan = [&](v8::Local<v8::Object> scope) {
    // ALL_PROPERTIES + kOwnOnly: class methods (EventEmitter.prototype.on and
    // friends) are NON-enumerable -- the default enumerable-only filter would
    // find nothing on a prototype.
    v8::Local<v8::Array> keys;
    if (!scope
             ->GetPropertyNames(ctx, v8::KeyCollectionMode::kOwnOnly,
                                v8::ALL_PROPERTIES,
                                v8::IndexFilter::kIncludeIndices,
                                v8::KeyConversionMode::kConvertToString)
                 .ToLocal(&keys))
      return;
    for (uint32_t i = 0;
         i < keys->Length() &&
         static_cast<int>(names_out->size()) < kEmbRpcInstanceMethodCap;
         i++) {
      v8::Local<v8::Value> key, val;
      if (!keys->Get(ctx, i).ToLocal(&key)) continue;
      if (!scope->Get(ctx, key).ToLocal(&val)) continue;
      if (!val->IsFunction()) continue;
      v8::String::Utf8Value u(emb, key);
      if (*u == nullptr) continue;
      std::string name(*u, static_cast<size_t>(u.length()));
      // Dedup: the prototype chain redeclares names across levels
      // (constructor/on/off/pipe/...); the proxy surface keeps one entry.
      bool dup = false;
      for (const std::string& n : *names_out) {
        if (n == name) {
          dup = true;
          break;
        }
      }
      if (!dup) names_out->emplace_back(std::move(name));
    }
  };
  scan(obj);
  // B5b: walk the FULL prototype chain (C++ GetPrototypeV2 only -- no JS
  // invocations beyond the per-key Gets in scan). The terminal Object.prototype
  // is dropped (its members are not instance methods and would only waste cap
  // slots); a chain cut by kEmbRpcProtoChainCap has no null-prototype tail and
  // is kept whole.
  std::vector<v8::Local<v8::Object>> chain;
  v8::Local<v8::Value> proto_v = obj->GetPrototypeV2();
  while (!proto_v.IsEmpty() && proto_v->IsObject() &&
         static_cast<int>(chain.size()) < kEmbRpcProtoChainCap) {
    chain.push_back(proto_v.As<v8::Object>());
    proto_v = chain.back()->GetPrototypeV2();
  }
  if (!chain.empty() && chain.back()->GetPrototypeV2().IsEmpty())
    chain.pop_back();  // terminal Object.prototype -- not an instance surface
  for (v8::Local<v8::Object> scope : chain) scan(scope);
}

// --- worker-local tables (green-heap Persistents; owning worker only) -------

// Handler table: handler id -> the green function + the body's green ctx the
// RPC arg serializer handed it. Mirrors EmbRpcBridgeTable: thread_local,
// worker-local, entries dropped at settle capture / drive-end teardown / set
// close; a late fire that finds no id is a dead-id drop at drain (safe void
// free -- the emb wrapper outliving a handler is safe by design, H15).
struct GreenEmbRpcHandlerEntry {
  Persistent<Function> fn_p;
  Persistent<Context> ctx_p;  // the body's green ctx (deserialize + invoke)
  v8::Isolate* iso = nullptr;
  GreenEmbRpcBodyCtx affinity;  // stamped at registration (wake target)
};

static std::unordered_map<uint64_t, std::unique_ptr<GreenEmbRpcHandlerEntry>>&
EmbRpcHandlerTable() {
  static thread_local std::unordered_map<
      uint64_t, std::unique_ptr<GreenEmbRpcHandlerEntry>> table;
  return table;
}

// Instance method table: slot id -> {instance_id, method name}. The green
// proxy's per-method FunctionTemplate carries the slot in an External; slots
// are process-monotonic and entries are NEVER freed until worker teardown
// (bounded leak, R4 -- hardening adds one-way release).
struct GreenEmbRpcInstanceMethod {
  uint64_t instance_id;
  Persistent<String> name_p;  // green-heap string built from the descriptor
};

static std::unordered_map<uint64_t, std::unique_ptr<GreenEmbRpcInstanceMethod>>&
EmbRpcInstanceMethodTable() {
  static thread_local std::unordered_map<
      uint64_t, std::unique_ptr<GreenEmbRpcInstanceMethod>> table;
  return table;
}

// Instance cache: instance id -> the worker's green proxy (identity
// res===res within one worker). Entries are never evicted (bounded by instance
// count, R4); `inert` is set by an instance_closed/instance_error delivery --
// subsequent calls on an inert proxy throw the honest "is closed" error.
struct GreenEmbRpcInstanceCacheEntry {
  Persistent<Object> proxy_p;
  std::string ctor;
  bool inert = false;
};

static std::unordered_map<uint64_t,
                          std::unique_ptr<GreenEmbRpcInstanceCacheEntry>>&
EmbRpcInstanceCache() {
  static thread_local std::unordered_map<
      uint64_t, std::unique_ptr<GreenEmbRpcInstanceCacheEntry>> cache;
  return cache;
}

// --- emb wrapper payloads (heap structs; ids only, no green handles) --------

// Handler wrapper payload: the handler id + the wake affinity stamped at
// post-bind time (the body that PASSED the green fn). Heap-allocated and
// NEVER freed: the emb wrapper can outlive everything (H15 -- dead-id drops
// are safe by design), so freeing it at handler-table drop would UAF a late
// fire. One small struct per handler registration -- bounded leak (H16).
struct GreenEmbRpcHandlerBinding {
  uint64_t handler_id;
  GreenEmbRpcBodyCtx affinity;
};

// Handler wrapper cache (emb side): handler id -> the ONE emb wrapper Function
// ever created for it. off('evt', h) re-binds the same green fn to the same
// id, and EventEmitter removes listeners by FUNCTION IDENTITY -- a second
// wrapper per id would make off() a silent no-op (the registered listener
// stays, the post-off emit keeps firing it). First-bind affinity wins for a
// shared function across bodies (v1: one handler function per owning body).
// Guarded by a leaf mutex; taken only inside a service drain's post-bind
// (under service_mtx -- one-way order), never across another lock. Entries
// are never freed (H15/H16: the wrapper can outlive the handler; a late fire
// is a dead-id drop).
static std::mutex g_emb_rpc_wrapper_mtx;
static std::unordered_map<uint64_t, v8::Global<v8::Function>>&
EmbRpcHandlerWrapperCache() {
  static std::unordered_map<uint64_t, v8::Global<v8::Function>> cache;
  return cache;
}

// Auto close/error notify payload: the instance + the registration-context
// affinity. Same never-free discipline as the handler binding.
struct GreenEmbRpcNotifyBinding {
  uint64_t instance_id;
  std::string ctor;
  bool is_error;  // true = 'error' listener, false = 'close'
  bool is_end = false;  // B5c: true = 'end' listener (terminal-event snapshot)
  GreenEmbRpcBodyCtx affinity;
};

// --- B5d one-way-unsubscribe + close-hook registries (plain ids only) -------
//
// Both sets hold PROCESS-MONOTONIC ids as plain uint64 (Bug-B discipline: no
// counter move, no identity reuse) -- no V8 handle ever touches them, so they
// are safe on any thread (the settle-capture workers, the emb-owner wrappers,
// the green GC thread). Both are CLEARED at every drive start (RunTasks
// repopulation): a stale entry can never collide with a later drive's ids,
// and a missed mark is a safe void-free (the retire fence / stale gate /
// dead-id drops still cover it), never a misroute.

// Dead-handler-id set: the settle-capture one-way unsubscribe. A settling
// body's handler ids are recorded here so the emb wrapper
// (GreenEmbRpcHandlerCb) early-returns WITHOUT serializing or publishing: a
// late emit for a settled body's handler is a void free at the SOURCE (no
// work entry, no inbox churn, no wake). The registry retire would free such
// an entry at source anyway -- this skips the wasted emb-thread
// serialization and makes the unsubscribe exact. LEAF mutex, taken alone
// (the wrapper fires re-entrantly inside a service drain; it must never take
// a lock a service drain holds across this frame -- same discipline as the
// wrapper/object mutexes).
static std::mutex g_emb_rpc_dead_handler_mtx;
static std::unordered_set<uint64_t>& EmbRpcDeadHandlerIds() {
  static auto* s = new std::unordered_set<uint64_t>();
  return *s;
}

static void EmbRpcMarkHandlersDead(const std::vector<uint64_t>& ids) {
  if (ids.empty()) return;
  std::lock_guard<std::mutex> lk(g_emb_rpc_dead_handler_mtx);
  auto& s = EmbRpcDeadHandlerIds();
  for (uint64_t id : ids) s.insert(id);
}

static bool EmbRpcHandlerIsDead(uint64_t id) {
  std::lock_guard<std::mutex> lk(g_emb_rpc_dead_handler_mtx);
  return EmbRpcDeadHandlerIds().find(id) != EmbRpcDeadHandlerIds().end();
}

// Finalized-instance-id set: the FinalizationRegistry close hook. The green
// side records the ids of instance proxies that were collected after their
// worker's table teardown (GreenGtInstanceGone -- the registry callback,
// wired at proxy build). The emb-side auto notify listener
// (GreenEmbRpcInstanceNotifyCb) consults this set before PUBLISHING
// kInstanceClosed/kInstanceError: a late notify for an instance no green
// proxy references anymore is skipped entirely (no late notify; the
// notification kinds never wake anyway -- B5b). The pending-error/'end'
// snapshots in the notify cb still run BEFORE this consult -- a late
// subscriber on another worker must still be able to replay them.
// LIMITATION (documented, R4-adjacent): proxy collection is worker-local
// information -- another worker may still legitimately hold a proxy for the
// same identity-stable emb object. The consult is therefore confined to the
// ADVISORY inert-mark notification (a still-live proxy's method calls on a
// closed emb object fail honestly at the emb side); the RPC lookups
// (post-bind, kInstanceCall) NEVER consult this set.
static std::mutex g_emb_rpc_finalized_instance_mtx;
static std::unordered_set<uint64_t>& EmbRpcFinalizedInstanceIds() {
  static auto* s = new std::unordered_set<uint64_t>();
  return *s;
}

static void EmbRpcMarkInstanceFinalized(uint64_t id) {
  std::lock_guard<std::mutex> lk(g_emb_rpc_finalized_instance_mtx);
  EmbRpcFinalizedInstanceIds().insert(id);
}

static bool EmbRpcInstanceFinalized(uint64_t id) {
  std::lock_guard<std::mutex> lk(g_emb_rpc_finalized_instance_mtx);
  return EmbRpcFinalizedInstanceIds().find(id) !=
         EmbRpcFinalizedInstanceIds().end();
}

// Drive-start reset of both sets (RunTasks, right after the inbox registry
// repopulation -- leaf mutexes one at a time, never nested).
static void EmbRpcClearHardeningRegistries() {
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_dead_handler_mtx);
    EmbRpcDeadHandlerIds().clear();
  }
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_finalized_instance_mtx);
    EmbRpcFinalizedInstanceIds().clear();
  }
}

// --- the green-call inboxes (emb -> green event marshaling) -----------------

struct GreenEmbRpcCallWork {
  enum Kind : uint8_t {
    kHandler,          // invoke the green handler with the wire payload
    kSerializeError,   // emb-side serialization failed: deliver a synthetic
                       // Error to the handler (never a silent drop, R8)
    kInstanceClosed,   // mark the instance cache entry inert ('close' fired)
    kInstanceError     // mark the instance cache entry inert ('error' fired)
  };
  Kind kind;
  uint64_t handler_id = 0;   // kHandler / kSerializeError
  uint64_t instance_id = 0;  // kInstanceClosed / kInstanceError
  std::string ctor;          // instance notifications (inert error string)
  std::string error;         // kSerializeError: honest message
  std::string wire;          // kHandler: serialized event args
  std::vector<std::shared_ptr<v8::BackingStore>> sabs;
  GreenEmbRpcBodyCtx affinity;  // stamped at registration / post-bind
};

// B5c: PER-OWNER ORDERED INBOXES replace the legacy global green-calls
// queue. The legacy design had every drain worker pop the ENTIRE global
// deque and push_front-requeue entries whose owner was not one of its
// bodies -- which REVERSED the relative order of same-owner entries (a
// batch [A(owner X), B(owner Y), C(owner X)] drained by Y's worker ended
// [C, A]): X's 'end' kHandler could overtake X's own earlier 'data'
// kHandlers, so the green body's on('end', resolve) fired on a PARTIAL
// buffer (fetch truncation). Each one-shot body now owns a private FIFO
// inbox; publish routes DIRECTLY to the owner's inbox, so no cross-worker
// pop, no requeue, no churn and NO reordering is possible. The registry is
// repopulated at drive start (gt addresses are only stable within one
// drive; a stale pointer could false-match a reused address) and a publish
// to an unknown/retired gt frees at source -- the retired-gt drop, now a
// registry miss.
struct EmbRpcGreenInbox {
  // LEAF lock (settled_mtx discipline): the publisher pushes under it and
  // reactivates OUTSIDE it; the owner drains into a local vector under it
  // and does all V8 work outside. Never held across another lock, a V8
  // call, or a uv_async_send. Outside the service_mtx lock order (a
  // servicer never takes it while holding service_mtx).
  std::mutex mtx;
  std::deque<GreenEmbRpcCallWork*> q;
  // Queued-entry count -- the lock-free proxy the owner's park predicate
  // needs (the predicate runs under react_mutex_ and may touch ONLY
  // atomics; the worker caches the inbox shared_ptr at drive start, so the
  // predicate reads THIS atomic without the registry or the leaf lock).
  std::atomic<size_t> len{0};
  // B5d (R9) retire fence: set under the inbox leaf lock by the owner's
  // retire (the one-shot settle drop or the drive-end deregistration)
  // BEFORE its queued entries are drained. A publisher that copied this
  // inbox's shared_ptr before the registry erase but takes the inbox lock
  // after the retire sees this flag and frees the entry at source -- no
  // push into a settled/deregistered body's inbox, no wake of its
  // descriptor. Cleared never: the registry entry is gone by then, so a
  // fresh inbox for a reused gt address is a fresh object (the registry is
  // repopulated per drive).
  std::atomic<bool> retired{false};
};

// gt -> inbox registry (LEAF; values are shared_ptr so a publisher that
// copied the pointer outlives registry removal -- the inbox object cannot
// be freed under it). One-way lock order: the registry mutex is NEVER held
// while taking an inbox mutex and vice versa (a publisher takes the
// registry, releases, then takes ONE inbox lock; the drive-end teardown
// erases under the registry, releases, then drains each inbox).
static std::mutex g_emb_rpc_green_inbox_mtx;
static std::unordered_map<vi::GreenThread*, std::shared_ptr<EmbRpcGreenInbox>>
    g_emb_rpc_green_inboxes;

// The PERSIST inbox: a single global FIFO drained ONLY by the persistent
// worker (its worker-local handler table owns every persist bridge id), so
// a concurrent one-shot drain never touches persist entries -- they route
// here by affinity and stay here. Same leaf-lock discipline as an inbox.
static std::mutex g_emb_rpc_persist_inbox_mtx;
static std::deque<GreenEmbRpcCallWork*> g_emb_rpc_persist_inbox;
// Queued persist-affinity entry count -- the lock-free proxy the persistent
// worker's park predicate needs (atomics-only under react_mutex_). Moved at
// push, at the pass-drain pop, and at the worker-loop reclaim sweep.
static std::atomic<size_t> g_emb_rpc_persist_inbox_len{0};

// Common publish: stale-gate one-shot entries (the drive is gone -> free,
// mirrors the settled-slot discipline), route the entry DIRECTLY into its
// owner's private FIFO inbox (B5c per-owner ordered routing -- no shared
// queue, no requeue, no reordering possible), then wake OUTSIDE every lock.
// Runs on an emb-owner thread; takes NO mutator lock and touches NO green
// V8 handle (wire bytes only). Lock discipline: the wake-intent mutex, the
// registry mutex and ONE inbox mutex are taken one at a time (never nested);
// wakes happen outside.
static void EmbRpcPublishGreenCall(GreenEmbRpcCallWork* w) {
  const bool is_persist = w->affinity.is_persist;
  const bool needs_wake =
      w->kind == GreenEmbRpcCallWork::kHandler ||
      w->kind == GreenEmbRpcCallWork::kSerializeError;
  // Capture the wake fields BEFORE any queueing: a successful push hands the
  // entry to the owner's retire (settle drop / drive-end deregistration),
  // which frees it under the inbox leaf lock -- the publisher must never
  // touch `w` again after releasing that lock (the settled-slot publish's
  // capture-before-flag discipline). The captured gt/sched stay valid under
  // the wake-intent contract (RunTasks drains the intents before freeing
  // them); a retire that races the push leaves the entry freed but the wake
  // harmless (gt/sched live; a settled body's descriptor ignores it -- the
  // B5b no-resume class for a dead fiber).
  vi::GreenThread* wake_gt = w->affinity.gt;
  vi::GreenScheduler* wake_sched = w->affinity.sched;
  if (!is_persist &&
      !g_async_drive_active.load(std::memory_order_acquire)) {
    // Stale discipline: the one-shot drive already ended -- nothing will ever
    // drain the inbox. Free here (the firing thread is the last owner).
    delete w;
    return;
  }
  if (is_persist) {
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_persist_inbox_mtx);
      g_emb_rpc_persist_inbox.push_back(w);
      g_emb_rpc_persist_inbox_len.fetch_add(1, std::memory_order_release);
    }
    // Persist wake: NEVER touch body-derived fields, take NO mutator lock --
    // the process-lifetime wake descriptor + the lock-free flag (the settled-
    // slot persist branch idiom). Null checks cover the process-teardown
    // window.
    g_persist_wake.store(true, std::memory_order_release);
    if (g_persistent_drive_scheduler != nullptr && g_persist_wake_gt != nullptr)
      g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt);
    return;
  }
  // One-shot. B5d (R9): a WAKE-capable entry (kHandler/kSerializeError)
  // registers its drive-wake intent under the dedicated wake-intent leaf
  // mutex, in the SAME critical section that re-checks g_async_drive_active
  // (the fast gate above is the common post-drive free path; this re-check is
  // the sound pair -- RunTasks drains the intent counter to zero under this
  // mutex after the flag flips false and before it frees the drive scheduler
  // / the bare gt descriptors). Instance notifications never wake (B5b) and
  // take no intent.
  bool wake_intent = false;
  bool drive_gone = false;
  if (needs_wake) {
    std::lock_guard<std::mutex> ik(g_emb_rpc_wake_intent_mtx);
    if (!g_async_drive_active.load(std::memory_order_acquire)) {
      // The drive ended between the fast gate and this section -- free at
      // source (this thread is the last owner); never wake. The free runs
      // OUTSIDE the leaf (delete destroys the wire string + the SAB
      // shared_ptrs).
      drive_gone = true;
    } else {
      g_emb_rpc_drive_wake_intents.fetch_add(1, std::memory_order_acq_rel);
      wake_intent = true;
    }
  }
  if (drive_gone) {
    delete w;
    return;
  }
  // Look up the owner's inbox under the registry leaf lock, copy the
  // shared_ptr, RELEASE, then take the inbox lock. An unknown gt (the drive
  // ended, the owner worker deregistered at its drive end, or the body
  // settled -- the B5d settle-retire erased its entry) is UNDELIVERABLE --
  // free at source: no push into a settled body's inbox, no wake of a
  // settled body's descriptor. The shared_ptr copy outlives registry removal,
  // so the inbox object cannot be freed under the push; the retire fence
  // below fences the race where the owner retires BETWEEN this lookup and
  // the inbox lock (a pre-erase publisher then frees at source instead of
  // pushing into an inbox the owner already drained).
  std::shared_ptr<EmbRpcGreenInbox> inbox;
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_green_inbox_mtx);
    auto it = g_emb_rpc_green_inboxes.find(w->affinity.gt);
    if (it != g_emb_rpc_green_inboxes.end()) inbox = it->second;
  }
  if (inbox == nullptr) {
    if (wake_intent)
      g_emb_rpc_drive_wake_intents.fetch_sub(1, std::memory_order_acq_rel);
    delete w;
    return;
  }
  bool retired = false;
  {
    std::lock_guard<std::mutex> lk(inbox->mtx);
    retired = inbox->retired.load(std::memory_order_acquire);
    if (!retired) {
      inbox->q.push_back(w);
      inbox->len.fetch_add(1, std::memory_order_release);
    }
  }
  if (retired) {
    // The owner retired (settled / drive-end deregistration) between the
    // registry hit and this lock: the entry is undeliverable AND the wake
    // would target a settled body's descriptor -- free at source, never
    // wake.
    if (wake_intent)
      g_emb_rpc_drive_wake_intents.fetch_sub(1, std::memory_order_acq_rel);
    delete w;
    return;
  }
  // One-shot wake: the owning body's gt (stamped at handler registration /
  // post-bind; captured above -- valid under the g_async_drive_active +
  // wake-intent contract, same guarantee the settled-slot one-shot wake
  // relies on). Outside the leaf. B5b: instance notifications
  // (kInstanceClosed/kInstanceError) resume NO fiber -- they only mark a
  // worker-local cache entry inert, consumed lazily on the body's next drain
  // / method call. A stream-shaped live result can emit 'close'/'error' AFTER
  // its owning body settled (the body's green thread is gone; affinity.gt
  // dangles), so waking them is a UAF class (ReactivateGreenThread on a
  // freed gt -> mutex lock EINVAL abort). Skip the wake for instance
  // notifications; kHandler/kSerializeError still wake.
  if (needs_wake && wake_sched != nullptr && wake_gt != nullptr)
    wake_sched->ReactivateGreenThread(wake_gt);
  if (wake_intent)
    g_emb_rpc_drive_wake_intents.fetch_sub(1, std::memory_order_acq_rel);
}

// Reclaim DEAD persist green-call entries -- queued entries whose handler
// table entry is gone (settle-capture / set-close drops already removed it;
// the handler will never be invoked). Instance notifications have no handler
// id: they are dead when NO persistent set is live (no pass will ever run to
// drain them). Runs on the persistent worker only (the handler table is
// worker-local), mirroring EmbRpcReclaimDeadPersistSlots. B5c: sweeps the
// PERSIST inbox -- every entry there carries persist affinity by construction
// (publish routes on is_persist), so the sweep needs no affinity check.
static void EmbRpcReclaimDeadGreenCallSlots() {
  std::lock_guard<std::mutex> lk(g_emb_rpc_persist_inbox_mtx);
  auto& table = EmbRpcHandlerTable();
  const bool no_live_sets =
      g_emb_rpc_persist_set_count.load(std::memory_order_acquire) == 0;
  for (auto it = g_emb_rpc_persist_inbox.begin();
       it != g_emb_rpc_persist_inbox.end();) {
    GreenEmbRpcCallWork* w = *it;
    bool dead = false;
    if (w->kind == GreenEmbRpcCallWork::kHandler ||
        w->kind == GreenEmbRpcCallWork::kSerializeError) {
      dead = table.find(w->handler_id) == table.end();
    } else {
      dead = no_live_sets;
    }
    if (dead) {
      it = g_emb_rpc_persist_inbox.erase(it);
      g_emb_rpc_persist_inbox_len.fetch_sub(1, std::memory_order_release);
      delete w;
    } else {
      ++it;
    }
  }
}

// --- worker-side RPC arg serialization (markers; conduit untouched) ---------

// Register a green function as an RPC handler: worker-local table entry +
// the calling body's affinity + the body's pending_green_calls counter and
// settle-capture list. Runs on the owning drive worker (the trampoline's
// thread) -- the green-heap Persistents are safe here (EmbRpcBridgeTable
// discipline).
static uint64_t EmbRpcRegisterHandler(v8::Isolate* green,
                                      v8::Local<v8::Context> gctx,
                                      v8::Local<v8::Function> fn) {
  // Handler IDENTITY: the same green function must map to the SAME id across
  // binds -- off('evt', h) re-classifies h, and the service-side off() can
  // only remove the listener EventEmitter.on() installed if both binds
  // resolve to one emb wrapper (the emb-side cache keys on the id). An
  // identity hit reuses the entry: no re-registration, no counter move (the
  // registration's terminal-event decrement stays exactly-once via the
  // settle-capture list, which holds this id already).
  {
    auto& table = EmbRpcHandlerTable();
    for (auto& kv : table) {
      if (v8::Local<v8::Function>::New(green, kv.second->fn_p) == fn) {
        return kv.first;
      }
    }
  }
  const uint64_t id =
      g_emb_rpc_next_handler_id.fetch_add(1, std::memory_order_relaxed);
  auto e = std::make_unique<GreenEmbRpcHandlerEntry>();
  e->fn_p.Reset(green, fn);
  e->ctx_p.Reset(green, gctx);
  e->iso = green;
  e->affinity.gt = g_emb_rpc_body_ctx.gt;
  e->affinity.sched = g_emb_rpc_body_ctx.sched;
  e->affinity.is_persist = g_emb_rpc_body_ctx.is_persist;
  e->affinity.set = g_emb_rpc_body_ctx.set;
  EmbRpcHandlerTable().emplace(id, std::move(e));
  if (g_green_driving_body != nullptr) {
    g_green_driving_body->pending_green_calls.fetch_add(
        1, std::memory_order_release);
    g_green_driving_body->green_call_handler_ids.push_back(id);
  }
  return id;
}

// Classify ONE RPC arg on the green side: a green JSFunction -> {kind:
// 'handler', id} marker (registered in the worker-local table); a green
// instance proxy (internal-field re-validation like EndpointFrom: field[0]
// External id must be in THIS worker's instance cache) -> {kind:'instance',
// id} marker; anything else passes through unchanged (uncloneable non-
// functions keep the honest "args not cloneable" throw -- H14).
static v8::Local<v8::Value> EmbRpcClassifyArg(
    v8::Isolate* green, v8::Local<v8::Context> gctx, v8::Local<v8::Value> arg) {
  if (arg->IsFunction()) {
    const uint64_t id =
        EmbRpcRegisterHandler(green, gctx, arg.As<v8::Function>());
    v8::Local<v8::Object> marker = v8::Object::New(green);
    marker->Set(gctx, v8::String::NewFromUtf8Literal(green, "kind"),
                v8::String::NewFromUtf8Literal(green, "handler"));
    marker->Set(gctx, v8::String::NewFromUtf8Literal(green, "id"),
                v8::Number::New(green, static_cast<double>(id)));
    return marker;
  }
  if (arg->IsObject()) {
    v8::Local<v8::Object> obj = arg.As<v8::Object>();
    if (obj->InternalFieldCount() == 1) {
      // EP "Stale backref" idiom: cast first, then the real type check.
      v8::Local<v8::External> f0 =
          v8::Local<v8::External>::Cast(obj->GetInternalField(0));
      if (f0->IsExternal()) {
        const uint64_t id = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(
            f0->Value()));
        // Re-validate the raw id against the worker-local cache before
        // trusting it (EndpointFrom "Stale backref" discipline).
        if (EmbRpcInstanceCache().find(id) != EmbRpcInstanceCache().end()) {
          v8::Local<v8::Object> marker = v8::Object::New(green);
          marker->Set(gctx, v8::String::NewFromUtf8Literal(green, "kind"),
                      v8::String::NewFromUtf8Literal(green, "instance"));
          marker->Set(gctx, v8::String::NewFromUtf8Literal(green, "id"),
                      v8::Number::New(green, static_cast<double>(id)));
          return marker;
        }
      }
    }
  }
  return arg;
}

// RPC-side arg serialization: classify every element (handler/instance
// markers), then ship through TODAY's clone path (GreenSerializeValue -- the
// conduit serializer stays untouched).
static bool EmbRpcSerializeRpcArgs(v8::Isolate* green,
                                   v8::Local<v8::Context> gctx,
                                   v8::Local<v8::Array> raw_argv,
                                   GreenQueuedMessage* qm, std::string* err) {
  v8::Local<v8::Array> classified = v8::Array::New(green);
  for (uint32_t i = 0; i < raw_argv->Length(); i++) {
    v8::Local<v8::Value> a;
    if (!raw_argv->Get(gctx, i).ToLocal(&a)) a = v8::Undefined(green);
    classified->Set(gctx, i, EmbRpcClassifyArg(green, gctx, a));
  }
  return GreenSerializeValue(green, gctx, classified, qm, err);
}

// --- registration + service-side post-bind ---------------------------------

// Find the registry id of an emb object by identity (registry walk under the
// object mutex). Returns false when the object is not registered.
static bool EmbRpcFindRegisteredId(v8::Isolate* emb, v8::Local<v8::Object> obj,
                                   uint64_t* id_out) {
  std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
  auto& reg = EmbRpcObjectRegistry();
  for (auto& kv : reg) {
    if (v8::Local<v8::Object>::New(emb, kv.second->obj) == obj) {
      *id_out = kv.first;
      return true;
    }
  }
  return false;
}

// Auto close/error notify wrapper (emb thread; fires when the instance emits
// 'close'/'error'): queue the inert-ification work entry. The binding is
// never freed (H15/H16 discipline).
static void GreenEmbRpcInstanceNotifyCb(const FunctionCallbackInfo<Value>& args) {
  // The binding is the template's External DATA -- args[] holds the event's
  // own arguments, never the payload pointer (same idiom as the instance
  // trampoline).
  if (!args.Data()->IsExternal()) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  GreenEmbRpcNotifyBinding* b = static_cast<GreenEmbRpcNotifyBinding*>(
      v8::Local<v8::External>::Cast(args.Data())->Value());
  if (b == nullptr) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  if (b->is_end) {
    // B5c: 'end' fired with no args -- record the terminal event so a LATE
    // .on('end') subscriber (its registration RPC still in flight when the
    // buffered response drained) can replay it. Flag-only: no wire, no
    // publish (the replay at the .on('end') bind is the delivery; 'end' does
    // not inert-ify the instance -- 'close' does, via its own binding).
    std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
    auto it = EmbRpcObjectRegistry().find(b->instance_id);
    if (it != EmbRpcObjectRegistry().end()) it->second->has_pending_end = true;
  }
  if (b->is_error) {
    // B5b T3: snapshot the error-event args so a LATE .on('error') subscriber
    // can replay them. Serialize on the emb thread (outside any lock), store
    // under object_mtx in a tiny critical section, and release it BEFORE the
    // publish below (object_mtx is one-way-ordered; the green-calls mutex is
    // a leaf). A best-effort snapshot: a serialization failure leaves the
    // entry without a pending error (the inert-ification still fires).
    v8::Isolate* emb = args.GetIsolate();
    v8::Local<v8::Context> nctx = emb->GetCurrentContext();
    if (nctx.IsEmpty() && !g_green_emb_ctx_p.IsEmpty())
      nctx = v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
    if (!nctx.IsEmpty()) {
      v8::HandleScope hs(emb);
      v8::Local<v8::Array> classified = v8::Array::New(emb);
      for (uint32_t i = 0; i < args.Length(); i++)
        classified->Set(nctx, i, args[i]);
      GreenQueuedMessage qm;
      std::string serr;
      if (GreenSerializeValue(emb, nctx, classified, &qm, &serr)) {
        std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
        auto it = EmbRpcObjectRegistry().find(b->instance_id);
        if (it != EmbRpcObjectRegistry().end()) {
          it->second->has_pending_error = true;
          it->second->pending_error_wire.assign(
              reinterpret_cast<const char*>(qm.data.data()), qm.data.size());
          it->second->pending_error_sabs = std::move(qm.shared_array_buffers);
        }
      }
    }
  }
  if (b->is_end) {
    // Flag-only terminal snapshot: the delivery is the replay at the late
    // .on('end') bind (kHandler). No publish here -- 'end' must not inert-ify
    // the instance ('close' does, via its own binding) and there is no queued
    // work for an entry that has no handler yet.
    args.GetReturnValue().SetUndefined();
    return;
  }
  // B5d close hook: the green side recorded this instance's proxy as
  // COLLECTED (FinalizationRegistry -> GreenGtInstanceGone -- possible only
  // after the worker's table teardown, when the emb object outlives its
  // bodies). No green proxy references it anymore: skip the inert-ification
  // publish entirely (no late notify; the notification kinds never wake
  // anyway -- B5b). The pending-error/'end' snapshots above still ran -- a
  // late subscriber on another worker can still replay them. LIMITATION
  // (documented at the set): collection is worker-local information; the
  // consult is confined to the advisory inert-mark notification -- RPC
  // lookups never consult it.
  if (EmbRpcInstanceFinalized(b->instance_id)) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  auto* w = new GreenEmbRpcCallWork();
  w->kind = b->is_error ? GreenEmbRpcCallWork::kInstanceError
                        : GreenEmbRpcCallWork::kInstanceClosed;
  w->instance_id = b->instance_id;
  w->ctor = b->ctor;
  w->affinity = b->affinity;
  EmbRpcPublishGreenCall(w);
  args.GetReturnValue().SetUndefined();
}

// Registration options: the auto-'error' listener is OPT-IN (Node semantics:
// an EventEmitter with an 'error' listener does NOT throw on emit('error');
// adding one changes unhandled-error behavior, so B5a ships it OFF everywhere
// and documents the gate -- stream-shaped batches opt in per registration
// site). The auto-'close' listener is always best-effort (objects without a
// callable 'on' simply never fire).
struct GreenEmbRpcRegisterOpts {
  bool auto_error_listener = false;
  GreenEmbRpcBodyCtx affinity;  // wake target for the notify entries
};

// Register-or-find an emb object in the instance registry. NEW registration:
// capture the method surface (own + immediate prototype, capped), store the
// emb-heap Global, best-effort subscribe the auto 'close' (and opt-in
// 'error') notify wrapper. IDENTITY HIT: return the existing id (no
// re-registration, no duplicate listeners -- proxy identity stays stable).
// Runs on an emb-owner thread (service drain, handler wrapper, or the main
// thread during spawn-arg setup before the drive); NEVER on a green worker
// (hazard 5). *registered_new_out reports which path ran; B5c: *names_out /
// *ctor_out are filled on BOTH paths -- the spawn-arg classifier builds a
// FULL-surface marker for every body of a shared-object fan-out (each drive
// worker builds its own local proxy), while the result-classification path
// (EmbRpcClassifyLiveValue) keeps its id-only marker on an identity hit.
static uint64_t EmbRpcRegisterObject(
    v8::Isolate* emb, v8::Local<v8::Context> ctx, v8::Local<v8::Object> obj,
    const GreenEmbRpcRegisterOpts& opts, std::vector<std::string>* names_out,
    std::string* ctor_out, bool* registered_new_out) {
  names_out->clear();
  ctor_out->clear();
  *registered_new_out = false;
  uint64_t id = 0;
  std::string ctor_s;
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
    auto& reg = EmbRpcObjectRegistry();
    // Identity walk: the same emb object must never get two ids (construct +
    // event-payload registration of one emitter would split its proxy).
    // B5c: an identity hit ALSO hands back the captured surface -- the
    // spawn-arg classifier needs a FULL-surface marker for every body of a
    // shared-object fan-out; result classification ignores the outs.
    for (auto& kv : reg) {
      if (v8::Local<v8::Object>::New(emb, kv.second->obj) == obj) {
        *names_out = kv.second->names;
        *ctor_out = kv.second->ctor;
        return kv.first;
      }
    }
    id = g_emb_rpc_next_object_id.fetch_add(1, std::memory_order_relaxed);
    auto entry = std::make_unique<GreenEmbRpcObject>();
    entry->obj.Reset(emb, obj);
    v8::Local<v8::String> ctor_v = obj->GetConstructorName();
    {
      v8::String::Utf8Value u(emb, ctor_v);
      if (*u != nullptr)
        entry->ctor.assign(*u, static_cast<size_t>(u.length()));
    }
    EmbRpcCaptureMethodSurface(emb, ctx, obj, &entry->names);
    *names_out = entry->names;
    ctor_s = entry->ctor;
    reg.emplace(id, std::move(entry));
  }
  *registered_new_out = true;
  *ctor_out = ctor_s;

  // Best-effort auto notify listeners -- OUTSIDE the mutex: the subscribe
  // Call runs emb JS, and an exotic custom 'on' could re-enter registration
  // (a self-deadlock under a non-recursive mutex). Only the thread that ran
  // the NEW registration subscribes (identity hits returned above), so the
  // listeners are added exactly once per object, race-free. Best-effort: a
  // throwing 'on' skips the listener; the registration itself stands.
  v8::Local<v8::Value> on_v;
  if (obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "on"))
          .ToLocal(&on_v) &&
      on_v->IsFunction()) {
    auto subscribe = [&](const char* event, bool is_error, bool is_end) {
      auto* nb = new GreenEmbRpcNotifyBinding();
      nb->instance_id = id;
      nb->ctor = ctor_s;
      nb->is_error = is_error;
      nb->is_end = is_end;
      nb->affinity = opts.affinity;
      v8::Local<v8::External> ext =
          v8::External::New(emb, reinterpret_cast<void*>(nb));
      v8::Local<v8::Function> wrapper =
          v8::Function::New(ctx, GreenEmbRpcInstanceNotifyCb, ext)
              .ToLocalChecked();
      v8::TryCatch tc(emb);
      v8::Local<v8::Value> argv[2] = {
          v8::String::NewFromUtf8(emb, event, v8::NewStringType::kNormal)
              .ToLocalChecked(),
          wrapper};
      v8::Local<v8::Value> sub_ret;
      on_v.As<v8::Function>()->Call(ctx, obj, 2, argv).ToLocal(&sub_ret);
      // A failed subscribe (empty sub_ret / caught throw) leaves the binding
      // queued-but-unreachable: the notify simply never fires (best-effort,
      // documented). The scoped TryCatch keeps a throwing 'on' from leaking
      // a pending exception into the registration path.
    };
    subscribe("close", false, false);
    if (opts.auto_error_listener) {
      // Stream-shaped opt-in covers BOTH terminal events: 'error' snapshots
      // its args (B5b T3), 'end' snapshots the fact (B5c -- a buffered
      // response can drain 'end' inside the .on('data')->.on('end') RPC
      // window, stranding the green await forever without the replay).
      subscribe("error", true, false);
      subscribe("end", false, true);
    }
  }
  return id;
}

// --- B5b: RPC-side live classification (results + event payloads share it) ---

// Build the {kind:'instance'} RPC marker for a registered live object. NEW
// registrations carry the method surface + ctor (the FIRST delivery for an id
// builds the worker-local proxy -- §2.2); an identity hit carries the id only
// (the worker-local cache already resolves it; a cross-worker id-only delivery
// is the documented R5 honest-error case).
static v8::Local<v8::Object> EmbRpcMakeInstanceMarker(
    v8::Isolate* emb, v8::Local<v8::Context> ctx, uint64_t id,
    const std::string& ctor, const std::vector<std::string>& names,
    bool registered_new) {
  v8::Local<v8::Object> marker = v8::Object::New(emb);
  marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "instance"));
  marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "id"),
              v8::Number::New(emb, static_cast<double>(id)));
  if (registered_new) {
    marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "ctor"),
                v8::String::NewFromUtf8(emb, ctor.c_str(),
                                        v8::NewStringType::kNormal)
                    .ToLocalChecked());
    v8::Local<v8::Array> names_arr = v8::Array::New(emb);
    for (size_t i = 0; i < names.size(); i++)
      names_arr->Set(ctx, static_cast<uint32_t>(i),
                     v8::String::NewFromUtf8(
                         emb, names[i].c_str(), v8::NewStringType::kNormal)
                         .ToLocalChecked());
    marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "names"), names_arr);
  }
  return marker;
}

// Duck-type LIVE detection (§2.3 rule, applied to method results and event
// payloads alike): an object with a callable 'on' property is live -- every
// live Node object is event-emitting or stream-shaped with .on; plain data
// objects are not (H17). Live values register-or-find in the emb instance
// registry (identity-stable) and classify as {kind:'instance'}; everything
// else falls through (the caller keeps today's clone-first path). The affinity
// rides the registration so the auto notify listeners wake the right body.
static bool EmbRpcClassifyLiveValue(v8::Isolate* emb,
                                    v8::Local<v8::Context> ctx,
                                    v8::Local<v8::Value> value,
                                    const GreenEmbRpcBodyCtx& affinity,
                                    v8::Local<v8::Object>* marker_out) {
  if (value.IsEmpty() || !value->IsObject() || value->IsFunction())
    return false;
  v8::Local<v8::Object> obj = value.As<v8::Object>();
  v8::Local<v8::Value> on_v;
  if (!obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "on"))
           .ToLocal(&on_v) ||
      !on_v->IsFunction())
    return false;
  std::vector<std::string> names;
  std::string ctor;
  bool registered_new = false;
  // Stream-shaped opt-in (§2.3 / GreenEmbRpcRegisterOpts comment): a live
  // RPC result is event-emitting/stream-shaped, so an 'error' emit must notify
  // (inert-ify) instead of throwing an unhandled error on the emb thread --
  // a factory result can error (fs.createReadStream ENOENT) before the green
  // side's own .on('error') subscription lands. The auto 'error' listener is
  // an ADDITIONAL listener: EventEmitter still invokes the green side's own
  // .on('error') wrapper, so a faithful rejection still rides kHandler.
  const uint64_t id = EmbRpcRegisterObject(
      emb, ctx, obj, GreenEmbRpcRegisterOpts{true, affinity}, &names, &ctor,
      &registered_new);
  *marker_out =
      EmbRpcMakeInstanceMarker(emb, ctx, id, ctor, names, registered_new);
  return true;
}

// B5c: classify ONE emb spawn arg for the green-async boundary. A spawn arg
// that is an emb FUNCTION becomes a {kind:'fn'} RPC marker (registered in the
// process-lifetime method registry -- the body calls it through the method-id
// trampoline); an emb duck-LIVE object (callable 'on' -- a live Node handle
// such as the shared ServerResponse of a proxy fan-out) becomes a {kind:
// 'instance'} marker that ALWAYS carries the full method surface, because the
// fan-out bodies land on DIFFERENT drive workers and each worker builds its
// own local proxy from the marker (the instance cache is worker-local; an
// id-only marker would be the R5 cross-worker honest error). The marker is
// plain data and crosses the boundary through the same structured copy the
// other args use; the body resolves it with __rpcLive on its own worker.
// Everything else returns false (the caller keeps today's CopyValueAcross).
// Call context: SetupAndRunGreenAsyncBody on the MAIN thread before the drive
// -- the caller holds g_emb_rpc_service_mtx (the documented one-way order
// nests the object mutex under it); no other service context is live yet (the
// pump answers no request and the detached cb cannot fire while main is
// blocked in RunTasks). An exotic custom 'on' that re-enters registration
// from the auto-listener subscribe is out of scope (R6 spirit): standard
// Node event-emitting objects never re-enter.
static bool EmbRpcClassifySpawnArg(
    v8::Isolate* emb, v8::Local<v8::Context> ctx, v8::Local<v8::Value> value,
    const GreenEmbRpcBodyCtx& affinity, v8::Local<v8::Object>* marker_out) {
  if (value.IsEmpty()) return false;
  if (value->IsFunction()) {
    // recv stays UNSET: the service invokes a spawn-arg function with an
    // undefined receiver -- correct for standalone functions (http.get); a
    // detached method value loses its `this` (honest v1 limitation).
    const uint32_t id =
        EmbRpcRegisterFunction(emb, value, v8::Undefined(emb));
    v8::Local<v8::Object> marker = v8::Object::New(emb);
    marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
                v8::String::NewFromUtf8Literal(emb, "fn"));
    marker->Set(ctx, v8::String::NewFromUtf8Literal(emb, "id"),
                v8::Number::New(emb, static_cast<double>(id)));
    *marker_out = marker;
    return true;
  }
  if (!value->IsObject()) return false;
  v8::Local<v8::Object> obj = value.As<v8::Object>();
  v8::Local<v8::Value> on_v;
  if (!obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "on"))
           .ToLocal(&on_v) ||
      !on_v->IsFunction())
    return false;
  std::vector<std::string> names;
  std::string ctor;
  bool registered_new = false;
  const uint64_t id = EmbRpcRegisterObject(
      emb, ctx, obj, GreenEmbRpcRegisterOpts{true, affinity}, &names, &ctor,
      &registered_new);
  // FULL surface always (registered_new may be false on an identity hit --
  // EmbRpcRegisterObject hands the captured surface back on that path too).
  *marker_out = EmbRpcMakeInstanceMarker(emb, ctx, id, ctor, names, true);
  return true;
}

// Serialize a classified live-instance marker as an RPC result wire and finish
// the request. Shared by the kCall and kInstanceCall result paths (B5b).
static void EmbRpcFinishLiveResult(v8::Isolate* emb,
                                   v8::Local<v8::Context> ctx,
                                   GreenEmbRpcRequest* req,
                                   v8::Local<v8::Object> marker,
                                   const char* err_prefix) {
  GreenQueuedMessage rqm;
  std::string serr;
  if (!GreenSerializeValue(emb, ctx, marker, &rqm, &serr)) {
    req->ok = false;
    req->error = std::string(err_prefix) +
                 "instance marker serialization failed (" + serr + ")";
    return;
  }
  req->result_wire = std::move(rqm.data);
  req->result_sabs = std::move(rqm.shared_array_buffers);
  req->ok = true;
}

// --- emb-side event serialization (the wrapper's RPC serializer) ------------

// Classify ONE event payload value on emb via the shared B5b duck-live rule
// (EmbRpcClassifyLiveValue): a live object registers-or-finds + becomes the
// {kind:'instance'} marker. Functions and plain values pass through to the
// clone path (an emb function is NOT cloneable -> the whole serialization
// fails -> serialize_error, R8).
static v8::Local<v8::Value> EmbRpcEmbSideClassifyArg(
    v8::Isolate* emb, v8::Local<v8::Context> ctx, v8::Local<v8::Value> arg,
    const GreenEmbRpcBodyCtx& affinity) {
  v8::Local<v8::Object> marker;
  if (EmbRpcClassifyLiveValue(emb, ctx, arg, affinity, &marker))
    return marker;
  return arg;
}

// The handler wrapper (emb thread -- main loop or pump, both emb owners by
// construction; also fires re-entrantly inside a service drain when an emb
// method emits synchronously). Serializes the event args with the emb-side
// RPC serializer and queues the work entry; a serialization failure becomes a
// {kind:'serialize_error'} entry -- the worker delivers a synthetic Error to
// the handler (never a silent drop, R8). The wrapper NEVER throws into emb
// JS and takes NO lock that a service drain could hold across this frame
// (object_mtx is one-way-ordered; the green-calls mutex is a leaf).
static void GreenEmbRpcHandlerCb(const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* emb = args.GetIsolate();
  v8::HandleScope hs(emb);
  // The binding is the template's External DATA -- args[] holds the event's
  // own arguments, never the payload pointer (same idiom as the instance
  // trampoline).
  if (!args.Data()->IsExternal()) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  GreenEmbRpcHandlerBinding* b = static_cast<GreenEmbRpcHandlerBinding*>(
      v8::Local<v8::External>::Cast(args.Data())->Value());
  if (b == nullptr) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  // B5d one-way unsubscribe: the owning body settled and its settle-capture
  // marked this handler id dead -- a late emit is a void free at the SOURCE
  // (no serialization, no work entry, no publish, no wake). The inbox retire
  // would free such an entry at source anyway; this skips the wasted
  // emb-thread serialization and makes the unsubscribe exact. The binding
  // itself is never freed (H15), so b->handler_id stays valid here.
  if (EmbRpcHandlerIsDead(b->handler_id)) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  auto* w = new GreenEmbRpcCallWork();
  w->kind = GreenEmbRpcCallWork::kHandler;
  w->handler_id = b->handler_id;
  w->affinity = b->affinity;
  v8::Local<v8::Context> ctx = emb->GetCurrentContext();
  if (ctx.IsEmpty() && !g_green_emb_ctx_p.IsEmpty())
    ctx = v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
  if (ctx.IsEmpty()) {
    w->kind = GreenEmbRpcCallWork::kSerializeError;
    w->error = "green object RPC: handler fired without an embedding context";
    EmbRpcPublishGreenCall(w);
    args.GetReturnValue().SetUndefined();
    return;
  }
  v8::Local<v8::Array> classified = v8::Array::New(emb);
  for (int i = 0; i < args.Length(); i++)
    classified->Set(ctx, static_cast<uint32_t>(i),
                    EmbRpcEmbSideClassifyArg(emb, ctx, args[i], b->affinity));
  GreenQueuedMessage qm;
  std::string serr;
  if (GreenSerializeValue(emb, ctx, classified, &qm, &serr)) {
    w->wire.assign(reinterpret_cast<const char*>(qm.data.data()),
                   qm.data.size());
    w->sabs = std::move(qm.shared_array_buffers);
  } else {
    w->kind = GreenEmbRpcCallWork::kSerializeError;
    w->error = "green object RPC: event payload is not cloneable (" +
               (serr.empty() ? std::string("DataCloneError") : serr) + ")";
  }
  EmbRpcPublishGreenCall(w);
  args.GetReturnValue().SetUndefined();
}

// --- service-side post-bind (after ConduitDeserializeMsg on emb ctx) --------

// Walk a deserialized argv on emb and bind the RPC markers to real values:
// {kind:'handler', id} -> an emb wrapper Function carrying ONLY the handler
// id + the calling body's wake affinity (the heap binding is never freed --
// H15/H16); {kind:'instance', id} -> the registry lookup -> the REAL emb
// object (unknown id -> honest throw); plain values unchanged. Returns false
// with *err set on an unknown instance id.
static bool EmbRpcPostBindArgs(v8::Isolate* emb, v8::Local<v8::Context> ctx,
                               v8::Local<v8::Array> argv,
                               const GreenEmbRpcBodyCtx& affinity,
                               std::string* err) {
  for (uint32_t i = 0; i < argv->Length(); i++) {
    v8::Local<v8::Value> v;
    if (!argv->Get(ctx, i).ToLocal(&v)) continue;
    if (!v->IsObject()) continue;
    v8::Local<v8::Object> obj = v.As<v8::Object>();
    v8::Local<v8::Value> kind_v;
    if (!obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "kind"))
             .ToLocal(&kind_v) ||
        !kind_v->IsString())
      continue;
    v8::String::Utf8Value kind(emb, kind_v);
    const std::string kind_s(*kind, kind.length());
    if (kind_s == "handler") {
      v8::Local<v8::Value> id_v;
      if (!obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "id"))
               .ToLocal(&id_v))
        continue;
      const uint64_t hid =
          static_cast<uint64_t>(id_v->IntegerValue(ctx).ToChecked());
      v8::Local<v8::Function> wrapper;
      {
        std::lock_guard<std::mutex> lk(g_emb_rpc_wrapper_mtx);
        auto& wcache = EmbRpcHandlerWrapperCache();
        auto wit = wcache.find(hid);
        if (wit != wcache.end()) {
          wrapper = v8::Local<v8::Function>::New(emb, wit->second);
        } else {
          auto* binding = new GreenEmbRpcHandlerBinding();
          binding->handler_id = hid;
          binding->affinity = affinity;
          v8::Local<v8::External> ext =
              v8::External::New(emb, reinterpret_cast<void*>(binding));
          wrapper =
              v8::Function::New(ctx, GreenEmbRpcHandlerCb, ext)
                  .ToLocalChecked();
          wcache.emplace(hid, v8::Global<v8::Function>(emb, wrapper));
        }
      }
      argv->Set(ctx, i, wrapper);
    } else if (kind_s == "instance") {
      v8::Local<v8::Value> id_v;
      if (!obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "id"))
               .ToLocal(&id_v))
        continue;
      const uint64_t iid =
          static_cast<uint64_t>(id_v->IntegerValue(ctx).ToChecked());
      v8::Local<v8::Object> real;
      {
        std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
        auto it = EmbRpcObjectRegistry().find(iid);
        if (it == EmbRpcObjectRegistry().end() || it->second->obj.IsEmpty()) {
          *err = "green object RPC: instance " + std::to_string(iid) +
                 " not found";
          return false;
        }
        real = v8::Local<v8::Object>::New(emb, it->second->obj);
      }
      argv->Set(ctx, i, real);
    }
  }
  return true;
}

// Describe one export value as a wire descriptor:
//   {kind:'fn',   id}            -- a function: registered, called via RPC
//   {kind:'value', v}            -- a cloneable graph: shipped inline
//   {kind:'object', entries}     -- not cloneable but enumerable: per-key
//                                   descriptors (e.g. `fs.promises`)
//   {kind:'unsupported'}         -- neither (depth cap / non-enumerable)
// Clone-first: a plain-data graph ships inline in ONE serialization (cycles
// included); only a failed clone falls back to member enumeration, depth
// capped. The probe serialization is wasted work for cloneable objects --
// accepted v1 cost (module export graphs are small).
static constexpr int kEmbRpcDescribeDepth = 3;

static v8::Local<v8::Object> EmbRpcDescribe(v8::Isolate* emb,
                                            v8::Local<v8::Context> ctx,
                                            v8::Local<v8::Value> value,
                                            int depth,
                                            v8::Local<v8::Value> recv) {
  v8::Local<v8::Object> desc = v8::Object::New(emb);
  if (value->IsFunction()) {
    uint32_t id = EmbRpcRegisterFunction(emb, value, recv);
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "fn"));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "id"),
              v8::Number::New(emb, static_cast<double>(id)));
    return desc;
  }
  if (!value->IsObject() && !value->IsSymbol()) {
    // Primitives (except symbols, which do not clone) are always cloneable.
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "value"));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "v"), value);
    return desc;
  }
  GreenQueuedMessage qm;
  std::string err;
  if (GreenSerializeValue(emb, ctx, value, &qm, &err)) {
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "value"));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "v"), value);
    return desc;
  }
  if (depth >= kEmbRpcDescribeDepth || !value->IsObject()) {
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "unsupported"));
    return desc;
  }
  v8::Local<v8::Object> vobj = value.As<v8::Object>();
  v8::Local<v8::Array> names;
  if (!vobj->GetPropertyNames(ctx).ToLocal(&names)) {
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "unsupported"));
    return desc;
  }
  v8::Local<v8::Array> entries = v8::Array::New(emb);
  for (uint32_t i = 0; i < names->Length(); i++) {
    v8::Local<v8::Value> key, child;
    if (!names->Get(ctx, i).ToLocal(&key)) continue;
    // A throwing getter skips its own key rather than failing the whole module.
    if (!vobj->Get(ctx, key).ToLocal(&child)) continue;
    v8::Local<v8::Object> sub = EmbRpcDescribe(emb, ctx, child, depth + 1, vobj);
    if (sub.IsEmpty()) continue;
    v8::Local<v8::Object> entry = v8::Object::New(emb);
    entry->Set(ctx, v8::String::NewFromUtf8Literal(emb, "key"), key);
    entry->Set(ctx, v8::String::NewFromUtf8Literal(emb, "d"), sub);
    entries->Set(ctx, i, entry);
  }
  desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
            v8::String::NewFromUtf8Literal(emb, "object"));
  desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "entries"), entries);
  return desc;
}

static void EmbRpcServiceRequire(v8::Isolate* emb, v8::Local<v8::Context> ctx,
                                 GreenEmbRpcRequest* req) {
  auto& cache = EmbRpcModuleCache();
  auto cit = cache.find(req->module_name);
  if (cit != cache.end()) {
    req->result_wire = cit->second.data;
    req->result_sabs = cit->second.shared_array_buffers;
    req->ok = true;
    return;
  }
  if (g_green_emb_loader_p.IsEmpty()) {
    req->ok = false;
    req->error = "green require RPC: embedding loader unavailable";
    return;
  }
  if (!EmbRpcEnsureHelpers(emb, ctx)) {
    req->ok = false;
    req->error = "green require RPC: helper compilation failed";
    return;
  }
  v8::Local<v8::String> name = v8::String::NewFromUtf8(
      emb, req->module_name.c_str(), v8::NewStringType::kNormal,
      static_cast<int>(req->module_name.size())).ToLocalChecked();
  v8::Local<v8::Function> helper =
      v8::Local<v8::Function>::New(emb, g_emb_rpc_require_fn);
  v8::Local<v8::Value> loader_v =
      v8::Local<v8::Value>::New(emb, g_green_emb_loader_p);
  v8::Local<v8::Value> argv[2] = {loader_v, name};
  v8::Local<v8::Value> env_v;
  if (!helper->Call(ctx, ctx->Global(), 2, argv).ToLocal(&env_v)) {
    req->ok = false;
    req->error =
        "green require RPC: require('" + req->module_name + "') failed (helper)";
    return;
  }
  bool mod_ok = false;
  std::string mod_err;
  v8::Local<v8::Value> mod;
  if (!EmbRpcUnwrapEnvelope(emb, ctx, env_v, &mod_ok, &mod_err, &mod) || !mod_ok) {
    req->ok = false;
    req->error = "green require RPC: require('" + req->module_name + "') threw: " +
                 (mod_err.empty() ? "<no message>" : mod_err);
    return;
  }
  v8::Local<v8::Value> top_recv;
  if (mod->IsObject()) top_recv = mod.As<v8::Object>();
  v8::Local<v8::Object> desc;
  {
    v8::TryCatch tc(emb);
    desc = EmbRpcDescribe(emb, ctx, mod, 0, top_recv);
    if (desc.IsEmpty()) {
      req->ok = false;
      req->error = "green require RPC: module description failed";
      if (tc.HasCaught()) {
        v8::String::Utf8Value m(emb, tc.Exception());
        req->error += ": ";
        if (*m != nullptr) req->error.append(*m, static_cast<size_t>(m.length()));
      }
      return;
    }
  }
  GreenQueuedMessage qm;
  std::string serr;
  if (!GreenSerializeValue(emb, ctx, desc, &qm, &serr)) {
    req->ok = false;
    req->error = "green require RPC: descriptor serialization failed (" + serr + ")";
    return;
  }
  cache.emplace(req->module_name, qm);
  req->result_wire = std::move(qm.data);
  req->result_sabs = std::move(qm.shared_array_buffers);
  req->ok = true;
}

// Batch 4 P1/P2: promise-result bridge (one-shot AND persist/conduit drive
// topologies). The reaction is attached on emb AT SERVICE TIME (the fork's
// single idiom) and the request is marked done IMMEDIATELY with the
// promise-pending marker + bridge id -- the worker's cv.wait returns WITHOUT
// the settle; the green promise it awaits is resolved later from the settled
// queue. Batch 5a: factored out of EmbRpcServiceCall verbatim so the
// kInstanceCall path reuses the identical machinery.
static void EmbRpcAttachPromiseBridge(v8::Isolate* emb,
                                      v8::Local<v8::Context> ctx,
                                      GreenEmbRpcRequest* req,
                                      v8::Local<v8::Value> result) {
  // Affinity gate (Batch 4 P2): the bridge needs the calling body's pinned
  // context -- one-shot needs gt+sched (the owning worker's wake target,
  // valid under the g_async_drive_active contract); persist needs the set
  // back-reference (its reaction wakes through the process-lifetime
  // g_persist_wake_gt and never touches body data). NO context at all -- or
  // a persist body whose set pin is missing -- gets the honest error,
  // thrown via the service-side error path (req->ok=false -> the trampoline
  // throws on green; NEVER GetReturnValue().Set(Exception::...) here --
  // that returns instead of throwing, the Batch 3 lesson).
  if (req->gt == nullptr || req->sched == nullptr ||
      (req->is_persist && req->set == nullptr)) {
    req->ok = false;
    req->error = "green promise RPC: promise bridging requires a pinned "
                 "drive body context";
    return;
  }
  auto* slot = new EmbRpcPromiseSlot();
  slot->id =
      g_emb_rpc_next_bridge_id.fetch_add(1, std::memory_order_relaxed);
  slot->is_persist = req->is_persist;
  slot->gt = req->gt;
  slot->sched = req->sched;
  slot->settled.store(false, std::memory_order_relaxed);
  slot->ok = false;
  v8::Local<Promise> emb_p = v8::Local<Promise>::Cast(result);
  v8::Local<v8::External> es = v8::External::New(emb, slot);
  v8::Local<v8::Function> fulfill_fn =
      v8::Function::New(ctx, FnEmbRpcPromiseSettle, es).ToLocalChecked();
  v8::Local<v8::Function> reject_fn =
      v8::Function::New(ctx, FnEmbRpcPromiseReject, es).ToLocalChecked();
  v8::Local<Promise> attached;
  if (!emb_p->Then(ctx, fulfill_fn, reject_fn).ToLocal(&attached)) {
    // Honest failure beats both extremes: ToLocalChecked would FATAL the
    // process on an empty MaybeLocal, and ignoring the failure would hang
    // the body forever (no reaction -> no settle -> no wake). Free the
    // slot (it can never settle now) and let the trampoline throw this on
    // the body's green side via the existing round-trip-fail path.
    delete slot;
    req->ok = false;
    req->error =
        "green promise RPC: failed to attach the settle reaction";
    return;
  }
  req->ok = true;
  req->promise_pending = true;
  req->bridge_id = slot->id;
}

// The calling body's wake affinity (for handler-wrapper bindings + instance
// registration notifications), copied off the request.
static GreenEmbRpcBodyCtx EmbRpcRequestAffinity(const GreenEmbRpcRequest* req) {
  return GreenEmbRpcBodyCtx{req->gt, req->sched, req->is_persist, req->set};
}

static void EmbRpcServiceCall(v8::Isolate* emb, v8::Local<v8::Context> ctx,
                              GreenEmbRpcRequest* req) {
  auto& reg = EmbRpcMethodRegistry();
  auto it = reg.find(req->method_id);
  if (it == reg.end() || it->second->fn.IsEmpty()) {
    req->ok = false;
    req->error =
        "green require RPC: unknown method id " + std::to_string(req->method_id);
    return;
  }
  GreenQueuedMessage aqm;
  aqm.data = std::move(req->args_wire);
  aqm.shared_array_buffers = std::move(req->args_sabs);
  v8::Local<v8::Value> argv_v;
  if (!ConduitDeserializeMsg(emb, ctx, aqm, &argv_v) || !argv_v->IsArray()) {
    req->ok = false;
    req->error = "green require RPC: argument deserialization failed";
    return;
  }
  v8::Local<v8::Array> argv_arr = v8::Local<v8::Array>::Cast(argv_v);
  // Batch 5a: post-bind the RPC markers (handler/instance) onto real emb
  // values BEFORE the call -- {kind:'handler',id} -> the emb wrapper Function
  // (the green fn fires later through its owner's green-call inbox), {kind:'
  // instance',id} -> the registry's REAL emb object.
  std::string bind_err;
  if (!EmbRpcPostBindArgs(emb, ctx, argv_arr, EmbRpcRequestAffinity(req),
                          &bind_err)) {
    req->ok = false;
    req->error = bind_err;
    return;
  }
  if (!EmbRpcEnsureHelpers(emb, ctx)) {
    req->ok = false;
    req->error = "green require RPC: helper compilation failed";
    return;
  }
  v8::Local<v8::Function> fn = v8::Local<v8::Function>::Cast(
      v8::Local<v8::Value>::New(emb, it->second->fn));
  bool call_ok = false;
  std::string call_err;
  v8::Local<v8::Value> result;
  if (req->is_construct) {
    // Batch 5a: construct dispatch -- the compiled Reflect.construct helper
    // (a constructor IS a registered function; no new registry). The result
    // is ALWAYS a live object -> register it and return the instance
    // descriptor (never a value snapshot, §2.1/§2.3).
    v8::Local<v8::Function> helper =
        v8::Local<v8::Function>::New(emb, g_emb_rpc_construct_fn);
    v8::Local<v8::Value> hargv[2] = {fn, argv_arr};
    v8::Local<v8::Value> env_v;
    if (!helper->Call(ctx, ctx->Global(), 2, hargv).ToLocal(&env_v)) {
      req->ok = false;
      req->error = "green require RPC: construct helper failed";
      return;
    }
    if (!EmbRpcUnwrapEnvelope(emb, ctx, env_v, &call_ok, &call_err, &result) ||
        !call_ok) {
      req->ok = false;
      req->error = "green require RPC: construct threw" +
                   (call_err.empty() ? std::string(": <no message>")
                                     : ": " + call_err);
      return;
    }
    if (!result->IsObject()) {
      req->ok = false;
      req->error = "green require RPC: construct result is not an object";
      return;
    }
    std::vector<std::string> names;
    std::string ctor;
    bool registered_new = false;
    const uint64_t id = EmbRpcRegisterObject(
        emb, ctx, result.As<v8::Object>(),
        GreenEmbRpcRegisterOpts{false, EmbRpcRequestAffinity(req)}, &names,
        &ctor, &registered_new);
    v8::Local<v8::Object> desc = v8::Object::New(emb);
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "instance"));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "id"),
              v8::Number::New(emb, static_cast<double>(id)));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "ctor"),
              v8::String::NewFromUtf8(emb, ctor.c_str(),
                                      v8::NewStringType::kNormal)
                  .ToLocalChecked());
    v8::Local<v8::Array> names_arr = v8::Array::New(emb);
    for (size_t i = 0; i < names.size(); i++)
      names_arr->Set(ctx, static_cast<uint32_t>(i),
                     v8::String::NewFromUtf8(
                         emb, names[i].c_str(), v8::NewStringType::kNormal)
                         .ToLocalChecked());
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "names"), names_arr);
    GreenQueuedMessage rqm;
    std::string serr;
    if (!GreenSerializeValue(emb, ctx, desc, &rqm, &serr)) {
      req->ok = false;
      req->error =
          "green require RPC: instance descriptor serialization failed (" +
          serr + ")";
      return;
    }
    req->result_wire = std::move(rqm.data);
    req->result_sabs = std::move(rqm.shared_array_buffers);
    req->ok = true;
    return;
  }
  v8::Local<v8::Value> recv = v8::Undefined(emb);
  if (!it->second->recv.IsEmpty())
    recv = v8::Local<v8::Value>::New(emb, it->second->recv);
  v8::Local<v8::Function> helper =
      v8::Local<v8::Function>::New(emb, g_emb_rpc_invoke_fn);
  v8::Local<v8::Value> hargv[3] = {fn, recv, argv_arr};
  v8::Local<v8::Value> env_v;
  if (!helper->Call(ctx, ctx->Global(), 3, hargv).ToLocal(&env_v)) {
    req->ok = false;
    req->error = "green require RPC: invoke helper failed";
    return;
  }
  if (!EmbRpcUnwrapEnvelope(emb, ctx, env_v, &call_ok, &call_err, &result) ||
      !call_ok) {
    req->ok = false;
    req->error = "green require RPC: method threw" +
                 (call_err.empty() ? std::string(": <no message>")
                                   : ": " + call_err);
    return;
  }
  if (result->IsPromise()) {
    EmbRpcAttachPromiseBridge(emb, ctx, req, result);
    return;
  }
  // B5b (§2.3 result classification / §3 B5b item 1): duck-type LIVE
  // detection on method results -- a live result (callable 'on'; factories
  // like fs.createReadStream, stream-returning methods) registers-or-finds
  // and returns the {kind:'instance'} descriptor instead of a value-copy
  // snapshot. Plain results keep the clone-first path below (H17).
  v8::Local<v8::Object> live_marker;
  if (EmbRpcClassifyLiveValue(emb, ctx, result, EmbRpcRequestAffinity(req),
                              &live_marker)) {
    EmbRpcFinishLiveResult(emb, ctx, req, live_marker,
                           "green require RPC: ");
    return;
  }
  GreenQueuedMessage rqm;
  std::string serr;
  if (!GreenSerializeValue(emb, ctx, result, &rqm, &serr)) {
    req->ok = false;
    req->error = "green require RPC: result is not cloneable (" + serr + ")";
    return;
  }
  req->result_wire = std::move(rqm.data);
  req->result_sabs = std::move(rqm.shared_array_buffers);
  req->ok = true;
}

// Batch 5a: kInstanceCall service -- a green proxy method call. Registry
// lookup -> obj->Get(name) -> honest throw when absent/not callable ->
// envelope invoke via Reflect.apply(fn, obj, argv) (the invoke-helper idiom,
// post-bound argv). Result re-classification: promise -> the Batch-4
// promise-bridge machinery; registry-known object -> {kind:'instance', id}
// marker (id only -- the worker-local cache preserves identity); B5b: an
// UNKNOWN duck-live object (callable 'on') -> register-or-find + the
// {kind:'instance'} descriptor (a stream-returning method like pipe() hands
// back a live proxy); else the value wire (clone-first).
static void EmbRpcServiceInstanceCall(v8::Isolate* emb,
                                      v8::Local<v8::Context> ctx,
                                      GreenEmbRpcRequest* req) {
  v8::Local<v8::Object> obj;
  std::string ctor;
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
    auto it = EmbRpcObjectRegistry().find(req->instance_id);
    if (it == EmbRpcObjectRegistry().end() || it->second->obj.IsEmpty()) {
      req->ok = false;
      req->error = "green object RPC: instance " +
                   std::to_string(req->instance_id) + " not found";
      return;
    }
    obj = v8::Local<v8::Object>::New(emb, it->second->obj);
    ctor = it->second->ctor;
  }
  v8::Local<v8::String> name = v8::String::NewFromUtf8(
      emb, req->method_name.c_str(), v8::NewStringType::kNormal,
      static_cast<int>(req->method_name.size())).ToLocalChecked();
  v8::Local<v8::Value> method_v;
  if (!obj->Get(ctx, name).ToLocal(&method_v) || !method_v->IsFunction()) {
    req->ok = false;
    req->error = "green object RPC: instance " +
                 std::to_string(req->instance_id) + " (" + ctor +
                 ") has no callable method '" + req->method_name + "'";
    return;
  }
  GreenQueuedMessage aqm;
  aqm.data = std::move(req->args_wire);
  aqm.shared_array_buffers = std::move(req->args_sabs);
  v8::Local<v8::Value> argv_v;
  if (!ConduitDeserializeMsg(emb, ctx, aqm, &argv_v) || !argv_v->IsArray()) {
    req->ok = false;
    req->error = "green object RPC: argument deserialization failed";
    return;
  }
  v8::Local<v8::Array> argv_arr = v8::Local<v8::Array>::Cast(argv_v);
  // B5b T3: if this is an .on('error', cb) bind, remember cb's handler id so
  // the pending-error snapshot can be replayed to it after the subscription
  // lands (the stream may have emitted 'error' BEFORE this RPC arrived -- see
  // GreenEmbRpcInstanceNotifyCb). B5c: same for .on('end', cb) (the pending-
  // 'end' flag). Extract BEFORE PostBindArgs swaps the
  // {kind:'handler'} marker for the emb wrapper.
  uint64_t error_handler_id = 0;
  uint64_t end_handler_id = 0;
  if (req->method_name == "on" && argv_arr->Length() >= 2) {
    v8::Local<v8::Value> evt_v;
    if (argv_arr->Get(ctx, 0).ToLocal(&evt_v) && evt_v->IsString()) {
      v8::String::Utf8Value eu(emb, evt_v.As<v8::String>());
      std::string evt =
          (*eu != nullptr) ? std::string(*eu, eu.length()) : std::string();
      if (evt == "error" || evt == "end") {
        v8::Local<v8::Value> cb_v;
        if (argv_arr->Get(ctx, 1).ToLocal(&cb_v) && cb_v->IsObject()) {
          v8::Local<v8::Object> cb_obj = cb_v.As<v8::Object>();
          v8::Local<v8::Value> kind_v, id_v;
          if (cb_obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "kind"))
                   .ToLocal(&kind_v) &&
              kind_v->IsString()) {
            v8::String::Utf8Value ku(emb, kind_v.As<v8::String>());
            if (*ku != nullptr && std::string(*ku, ku.length()) == "handler" &&
                cb_obj->Get(ctx, v8::String::NewFromUtf8Literal(emb, "id"))
                    .ToLocal(&id_v)) {
              uint64_t hid =
                  static_cast<uint64_t>(id_v->IntegerValue(ctx).ToChecked());
              if (evt == "error")
                error_handler_id = hid;
              else
                end_handler_id = hid;
            }
          }
        }
      }
    }
  }
  std::string bind_err;
  if (!EmbRpcPostBindArgs(emb, ctx, argv_arr, EmbRpcRequestAffinity(req),
                          &bind_err)) {
    req->ok = false;
    req->error = bind_err;
    return;
  }
  if (!EmbRpcEnsureHelpers(emb, ctx)) {
    req->ok = false;
    req->error = "green object RPC: helper compilation failed";
    return;
  }
  v8::Local<v8::Function> helper =
      v8::Local<v8::Function>::New(emb, g_emb_rpc_invoke_fn);
  v8::Local<v8::Value> hargv[3] = {method_v.As<v8::Function>(), obj, argv_arr};
  v8::Local<v8::Value> env_v;
  if (!helper->Call(ctx, ctx->Global(), 3, hargv).ToLocal(&env_v)) {
    req->ok = false;
    req->error = "green object RPC: invoke helper failed";
    return;
  }
  bool call_ok = false;
  std::string call_err;
  v8::Local<v8::Value> result;
  if (!EmbRpcUnwrapEnvelope(emb, ctx, env_v, &call_ok, &call_err, &result) ||
      !call_ok) {
    req->ok = false;
    req->error = "green object RPC: method '" + req->method_name + "' threw" +
                 (call_err.empty() ? std::string(": <no message>")
                                   : ": " + call_err);
    return;
  }
  // B5b T3 replay: the .on('error', cb) subscription just landed. If the
  // stream had ALREADY emitted 'error' before this RPC arrived, the snapshot
  // is pending -- deliver it to cb as a kHandler so the rejection is faithful
  // even though the error raced ahead of the subscription. One-shot: clear
  // the pending flag under object_mtx, publish outside it (leaf green-calls).
  if (error_handler_id != 0) {
    std::string pend_wire;
    std::vector<std::shared_ptr<v8::BackingStore>> pend_sabs;
    bool has_pend = false;
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
      auto it = EmbRpcObjectRegistry().find(req->instance_id);
      if (it != EmbRpcObjectRegistry().end() &&
          it->second->has_pending_error) {
        has_pend = true;
        pend_wire = std::move(it->second->pending_error_wire);
        pend_sabs = std::move(it->second->pending_error_sabs);
        it->second->has_pending_error = false;
      }
    }
    if (has_pend) {
      auto* w = new GreenEmbRpcCallWork();
      w->kind = GreenEmbRpcCallWork::kHandler;
      w->handler_id = error_handler_id;
      w->wire = std::move(pend_wire);
      w->sabs = std::move(pend_sabs);
      w->affinity = EmbRpcRequestAffinity(req);
      EmbRpcPublishGreenCall(w);
    }
  }
  // B5c replay: the .on('end', cb) subscription just landed. If the stream
  // had ALREADY emitted 'end' before this RPC arrived (a fully buffered
  // response drains inside the .on('data')->.on('end') RPC window), deliver
  // the terminal event to cb as a kHandler with EMPTY argv -- 'end' fires
  // with no arguments. Without this the resolve is silently dropped and the
  // green await strands forever (R8: never a silent drop). One-shot: clear
  // the pending flag under object_mtx, publish outside it (leaf green-calls).
  if (end_handler_id != 0) {
    bool has_pend_end = false;
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_object_mtx);
      auto it = EmbRpcObjectRegistry().find(req->instance_id);
      if (it != EmbRpcObjectRegistry().end() &&
          it->second->has_pending_end) {
        has_pend_end = true;
        it->second->has_pending_end = false;
      }
    }
    if (has_pend_end) {
      v8::HandleScope hs(emb);
      GreenQueuedMessage qm;
      std::string serr;
      v8::Local<v8::Array> empty_argv = v8::Array::New(emb, 0);
      if (GreenSerializeValue(emb, ctx, empty_argv, &qm, &serr)) {
        auto* w = new GreenEmbRpcCallWork();
        w->kind = GreenEmbRpcCallWork::kHandler;
        w->handler_id = end_handler_id;
        w->wire.assign(reinterpret_cast<const char*>(qm.data.data()),
                       qm.data.size());
        w->affinity = EmbRpcRequestAffinity(req);
        EmbRpcPublishGreenCall(w);
      } else {
        // Honest failure (R8): the handler gets a synthetic Error instead of
        // a silent drop -- the await rejects with the honest message.
        auto* w = new GreenEmbRpcCallWork();
        w->kind = GreenEmbRpcCallWork::kSerializeError;
        w->handler_id = end_handler_id;
        w->error = "green object RPC: end-event replay wire serialization "
                   "failed (" +
                   serr + ")";
        w->affinity = EmbRpcRequestAffinity(req);
        EmbRpcPublishGreenCall(w);
      }
    }
  }
  if (result->IsPromise()) {
    EmbRpcAttachPromiseBridge(emb, ctx, req, result);
    return;
  }
  uint64_t known_id = 0;
  if (result->IsObject() &&
      EmbRpcFindRegisteredId(emb, result.As<v8::Object>(), &known_id)) {
    // Registry-known object -> instance marker (id only).
    v8::Local<v8::Object> desc = v8::Object::New(emb);
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "kind"),
              v8::String::NewFromUtf8Literal(emb, "instance"));
    desc->Set(ctx, v8::String::NewFromUtf8Literal(emb, "id"),
              v8::Number::New(emb, static_cast<double>(known_id)));
    GreenQueuedMessage rqm;
    std::string serr;
    if (!GreenSerializeValue(emb, ctx, desc, &rqm, &serr)) {
      req->ok = false;
      req->error = "green object RPC: instance marker serialization failed (" +
                   serr + ")";
      return;
    }
    req->result_wire = std::move(rqm.data);
    req->result_sabs = std::move(rqm.shared_array_buffers);
    req->ok = true;
    return;
  }
  // B5b (§2.3 / §3 B5b item 1): an UNKNOWN result that duck-types live
  // (callable 'on') registers-or-finds + returns the instance descriptor --
  // a stream-returning method (e.g. pipe(dest) with a fresh dest) hands the
  // body a live proxy instead of failing the clone.
  v8::Local<v8::Object> live_marker;
  if (EmbRpcClassifyLiveValue(emb, ctx, result, EmbRpcRequestAffinity(req),
                              &live_marker)) {
    EmbRpcFinishLiveResult(emb, ctx, req, live_marker, "green object RPC: ");
    return;
  }
  GreenQueuedMessage rqm;
  std::string serr;
  if (!GreenSerializeValue(emb, ctx, result, &rqm, &serr)) {
    req->ok = false;
    req->error =
        "green object RPC: result is not cloneable (" + serr + ")";
    return;
  }
  req->result_wire = std::move(rqm.data);
  req->result_sabs = std::move(rqm.shared_array_buffers);
  req->ok = true;
}

// Drain every queued RPC. The two service contexts -- the one-shot pump thread
// (pump-loop iteration, woken by g_emb_rpc_pump_cv) and the main-thread
// detached cb (Batch 3, woken by g_emb_rpc_detached_async) -- each run this
// inside an emb Isolate::Scope on the thread that legitimately owns emb, and
// serialize the whole drain on g_emb_rpc_service_mtx so they can never enter
// emb or mutate the registry/cache at the same time (interference scenario:
// both contexts live for one process). The drain is idempotent under the
// mutex: each pop takes g_emb_rpc_queue_mtx, so a serialized waiter simply
// finds the queue empty.
static void EmbRpcServiceQueue(v8::Isolate* emb) {
  if (g_green_emb_ctx_p.IsEmpty()) return;
  std::lock_guard<std::mutex> svc(g_emb_rpc_service_mtx);
  while (true) {
    GreenEmbRpcRequest* req = nullptr;
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_queue_mtx);
      if (g_emb_rpc_queue.empty()) break;
      req = g_emb_rpc_queue.front();
      g_emb_rpc_queue.pop_front();
      g_emb_rpc_queue_len.fetch_sub(1, std::memory_order_release);
    }
    v8::HandleScope hs(emb);
    v8::Local<v8::Context> ctx =
        v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
    v8::Context::Scope cs(ctx);
    if (req->kind == GreenEmbRpcRequest::kRequire)
      EmbRpcServiceRequire(emb, ctx, req);
    else if (req->kind == GreenEmbRpcRequest::kInstanceCall)
      EmbRpcServiceInstanceCall(emb, ctx, req);
    else
      EmbRpcServiceCall(emb, ctx, req);
    {
      std::lock_guard<std::mutex> lk(req->mtx);
      req->done = true;
    }
    req->cv.notify_all();
  }
}

// B5d (R10): guarded process._tickCallback drain. _tickCallback IS Node's
// runNextTicks, and processTicksAndRejections wraps each tick callback in
// try/FINALLY only (no catch -- verified against Node's task_queues.js): a
// throwing tick callback escapes the drain and leaves a PENDING exception on
// the isolate. The raw-Call sites (the one-shot pump loop + the detached cb)
// therefore route through this helper: a scoped catch captures the exception
// (HasCaught), reports it honestly on stderr (the "handler threw" idiom),
// and the exception is cleared when the scope exits. This V8's public API
// has no Isolate::GetAndClearException/ClearException, so the scoped catch
// IS the deterministic HasException/ClearException guard -- it is NOT an
// invoke/require envelope call (those keep the no-TryCatch envelope-helper
// discipline). The tick queue keeps the remaining items (runNextTicks
// aborts mid-loop but the queue survives; hasTickScheduled stays armed), so
// the next drain iteration finishes them. The async-id stack the throw would
// leave unbalanced is repaired AT THE SOURCE: processTicksAndRejections pops
// in its finally (lib/internal/process/task_queues.js), so every drain site
// -- this helper, the timer-phase runNextTicks in lib/internal/timers.js, and
// the InternalCallbackScope::Close tick drain -- stays balanced without a
// per-site repair (a helper-side pop would OVER-pop the now-balanced stack).
// Caller must hold an emb HandleScope + Context::Scope.
static void EmbRpcInvokeTickCallbackSafely(v8::Isolate* emb,
                                           v8::Local<v8::Context> nt_ctx,
                                           const char* site) {
  v8::Local<v8::Value> proc_v, tick_v;
  if (!nt_ctx->Global()
             ->Get(nt_ctx, v8::String::NewFromUtf8Literal(emb, "process"))
                 .ToLocal(&proc_v) ||
      !proc_v->IsObject() ||
      !proc_v.As<v8::Object>()
             ->Get(nt_ctx,
                   v8::String::NewFromUtf8Literal(emb, "_tickCallback"))
                 .ToLocal(&tick_v) ||
      !tick_v->IsFunction())
    return;
  v8::TryCatch tc(emb);
  tick_v.As<v8::Function>()->Call(nt_ctx, proc_v.As<v8::Object>(), 0,
                                  nullptr);
  if (tc.HasCaught()) {
    v8::String::Utf8Value m(emb, tc.Exception());
    fprintf(stderr, "[green-threads] %s: process._tickCallback threw: %s\n",
            site, (*m != nullptr) ? *m : "<no message>");
  }
}

// Detached-mode RPC service callback (Batch 3): fires on the Node loop's
// thread (uv_default_loop) when a persistent-drive-worker body blocks on an
// RPC while persistent sets are live and no one-shot pump exists. Main
// legitimately owns emb under the Node loop -- service here is a loop
// callback, not nested in user JS -- and it NEVER takes g_green_mutator_lock,
// so a worker blocked on req->cv while holding the mutator lock is answered
// without a cycle (§5). The Isolate::Scope is defensive and same-thread-safe:
// on the main path Node's loop machinery already entered emb (nesting is a
// no-op), and the cb can also fire on the PUMP thread while a one-shot drive
// coexists with live sets -- there the pump's own scope already covers it.
static void GreenEmbRpcDetachedCb(uv_async_t* handle) {
  if (!g_emb_rpc_service_active.load(std::memory_order_acquire)) return;
  if (g_emb_rpc_queue_len.load(std::memory_order_acquire) == 0) return;
  Isolate* emb = static_cast<Isolate*>(handle->data);
  if (emb == nullptr) return;
  v8::Isolate::Scope emb_scope(emb);
  EmbRpcServiceQueue(emb);
  // B5c (D): drain Node's process.nextTick queue after servicing -- the same
  // drain the one-shot pump performs after its uv_run (see the pump's B5b
  // nextTick-drain block). Node drains that queue ONLY from processTimers /
  // processImmediate; a uv_async service cb is neither, and node::MakeCallback
  // does not drain it either (verified: the D inversion persisted with a
  // MakeCallback-wrapped invoke). A serviced method like ClientRequest.destroy
  // queues process.nextTick(emitErrorCloseNT) (socket 'error' then 'close')
  // AND closes the handle (libuv cb_uv -> socket 'close'). Without this drain
  // the tick stays pending until the next timer/immediate phase while libuv
  // processes the closing handle first: socketCloseListener sees
  // _hadError=false and emits 'socket hang up' BEFORE the faithful destroy
  // Error -- inverting the event order the green await rejects on (the
  // hang-up wins the reject, the faithful Error arrives post-settle and is
  // dropped). Draining here runs emitErrorNT ('error', sets _hadError) +
  // emitCloseNT before the cb returns to libuv, matching plain-Node
  // (timer-phase destroy) ordering. runNextTicks loops until empty, so ticks
  // queued by the drain itself are covered.
  if (!g_green_emb_ctx_p.IsEmpty()) {
    v8::HandleScope nt_hs(emb);
    v8::Local<v8::Context> nt_ctx =
        v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
    v8::Context::Scope nt_cs(nt_ctx);
    // B5d (R10): guarded drain -- a throwing tick escapes runNextTicks
    // uncaught; the helper captures + reports + clears it (the remaining
    // ticks stay queued for the next drain).
    EmbRpcInvokeTickCallbackSafely(emb, nt_ctx, "detached-cb");
  }
}

// Enqueue one RPC and block until a service context answers it (the one-shot
// pump, or -- detached mode -- the main-thread cb). Runs inside a green
// native callback on a drive worker (see the deadlock-freedom note in the
// block header). The pump never blocks in uv_run, so it is woken directly
// through g_emb_rpc_pump_cv (its 1ms timed park bounds the wake latency even
// if a notify races the park); detached mode additionally uv_async_sends the
// main-loop service handle.
static bool EmbRpcRoundTrip(GreenEmbRpcRequest* req) {
  // Batch 4 P1/P2: capture the calling body's RPC affinity from THIS worker's
  // thread-local body context (pinned around each body iteration by the drive
  // loops -- run_partition one-shot, PersistentDriveSetPass persist). Null
  // when no body context is pinned -- the service side then fails promise RPCs
  // honestly. Written before the queue push; the queue mutex is the hand-off
  // edge to the servicer.
  req->gt = g_emb_rpc_body_ctx.gt;
  req->sched = g_emb_rpc_body_ctx.sched;
  req->is_persist = g_emb_rpc_body_ctx.is_persist;
  req->set = g_emb_rpc_body_ctx.set;
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_queue_mtx);
    g_emb_rpc_queue.push_back(req);
  }
  g_emb_rpc_queue_len.fetch_add(1, std::memory_order_release);
  {
    // Handshake with the pump's park: taking pump_mtx here means the pump is
    // either not yet between its predicate check and its wait (it will then
    // see len>0 and not park), or already waiting (notify_all wakes it).
    std::lock_guard<std::mutex> lk(g_emb_rpc_pump_mtx);
  }
  g_emb_rpc_pump_cv.notify_all();
  // Detached mode (Batch 3): wake the main-thread service cb. The handle is
  // armed once by the first PersistDrive and never closed, so the send is
  // always legal while armed; the cb's flag+len checks make a stray fire a
  // no-op. Ordering: the push + len increment above precede this send, so a
  // cb that already ran its empty-check re-fires on this send (standard
  // uv_async producer pattern) -- no lost wakeup against either servicer.
  if (g_emb_rpc_detached_armed.load(std::memory_order_acquire))
    uv_async_send(&g_emb_rpc_detached_async);
  std::unique_lock<std::mutex> lk(req->mtx);
  // Lost-wakeup hardening: the (req->mtx, req->cv, req->done) protocol is
  // textbook-correct, yet under multi-worker contention this platform was
  // observed to drop a broadcast to a REGISTERED waiter (~5e-6 of RPCs;
  // forensics: the servicer set done=true under req->mtx and called
  // notify_all while the waiter provably held no lock -- it was inside the
  // condvar wait -- and the waiter recovered ONLY via a timeout predicate
  // re-check, 5s later). A bare cv.wait turned that rare miss into a
  // permanent worker hang; the bounded timed re-check self-heals within one
  // tick with negligible cost (the normal path still wakes on the notify).
  while (!req->done) {
    if (req->cv.wait_for(lk, std::chrono::milliseconds(50),
                         [req] { return req->done; }))
      break;
  }
  return req->ok;
}

// ============================================================================
// Batch 5a: green instance proxies + the instance-call trampoline + the
// handler-delivery core (both drain steps share it).
// ============================================================================

static void GreenEmbRpcInstanceCallTrampoline(
    const FunctionCallbackInfo<Value>& args);

// B5d close hook callback (the FinalizationRegistry cleanup for a green
// instance proxy). Fires ONLY after the worker's instance-cache teardown
// dropped the proxy's last root -- the cache roots the proxy for the whole
// drive and AlwaysAllocate suppresses green GC during it -- i.e. exactly the
// window where the emb object outlives its bodies. Bug-A discipline: the
// held value is guarded IsExternal + length-checked before the cast (it was
// stamped External(instance_id) at Register time -- a plain uintptr, no V8
// handle crosses threads). Records the id in the finalized-id set (leaf
// mutex) so the emb-side auto notify listener skips the advisory inert-mark
// publish for an instance no green proxy references anymore. Context-free
// (Function::New with no data): runs on whichever green-isolate turn
// processes the cleanup.
static void GreenGtInstanceGone(const FunctionCallbackInfo<Value>& args) {
  if (args.Length() < 1 || !args[0]->IsExternal()) return;
  const uint64_t id = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(
      args[0].As<v8::External>()->Value()));
  EmbRpcMarkInstanceFinalized(id);
}

// Build the green proxy for an instance (worker side, BuildWrapper idiom):
// ObjectTemplate + 1 internal field (field[0] = the instance id in an
// External -- no emb handle crosses), per-method FunctionTemplates wired as
// plain function properties (the slot in an External indexes the worker-local
// instance method table). The proxy is cached for identity (res===res within
// one worker). Slots are process-monotonic and entries never freed until
// worker teardown (bounded leak, R4).
static v8::Local<v8::Object> EmbRpcBuildInstanceProxy(
    v8::Isolate* green, v8::Local<v8::Context> gctx, uint64_t instance_id,
    const std::vector<std::string>& names, const std::string& ctor) {
  v8::Local<v8::ObjectTemplate> tpl = v8::ObjectTemplate::New(green);
  tpl->SetInternalFieldCount(1);
  v8::Local<v8::Object> proxy;
  if (!tpl->NewInstance(gctx).ToLocal(&proxy)) return v8::Local<v8::Object>();
  proxy->SetInternalField(
      0, v8::External::New(
             green, reinterpret_cast<void*>(static_cast<uintptr_t>(instance_id))));
  for (const std::string& name : names) {
    const uint64_t slot =
        g_emb_rpc_next_instance_slot.fetch_add(1, std::memory_order_relaxed);
    auto m = std::make_unique<GreenEmbRpcInstanceMethod>();
    m->instance_id = instance_id;
    m->name_p.Reset(
        green,
        v8::String::NewFromUtf8(green, name.c_str(),
                                v8::NewStringType::kNormal)
            .ToLocalChecked());
    EmbRpcInstanceMethodTable().emplace(slot, std::move(m));
    v8::Local<v8::External> ext = v8::External::New(
        green, reinterpret_cast<void*>(static_cast<uintptr_t>(slot)));
    v8::Local<v8::Function> fn =
        v8::FunctionTemplate::New(green, GreenEmbRpcInstanceCallTrampoline, ext)
            ->GetFunction(gctx)
            .ToLocalChecked();
    proxy->Set(gctx,
               v8::String::NewFromUtf8(green, name.c_str(),
                                       v8::NewStringType::kNormal)
                   .ToLocalChecked(),
               fn);
  }
  auto entry = std::make_unique<GreenEmbRpcInstanceCacheEntry>();
  entry->proxy_p.Reset(green, proxy);
  entry->ctor = ctor;
  EmbRpcInstanceCache().emplace(instance_id, std::move(entry));
  // B5d close hook (best-effort): a per-ctx FinalizationRegistry
  // (globalThis.__gtInstanceFinalizer, lazily constructed with the native
  // GreenGtInstanceGone callback via Function::New -- no JS global function
  // needed), registering this proxy with the instance id as held value
  // (External -- the no-handle idiom). The cache entry above ROOTS the
  // proxy for the whole drive (and AlwaysAllocate suppresses green GC
  // during it), so the cleanup callback can only fire after the worker's
  // table teardown drops the root -- exactly the window where the emb
  // object outlives its bodies. The callback marks the id finalized -> the
  // emb-side auto notify listener skips the advisory inert-mark publish.
  // Exotic contexts without a FinalizationRegistry global simply skip the
  // hook (sound: the mark is advisory; late notifies are harmless without
  // it). The scoped catch keeps a pathological wiring failure from leaving
  // a pending exception on the drive -- best-effort by design, the hook is
  // an optimization, never a correctness dependency.
  {
    v8::TryCatch wire_tc(green);
    const v8::Local<v8::String> fr_key =
        v8::String::NewFromUtf8Literal(green, "__gtInstanceFinalizer");
    v8::Local<v8::Value> finreg_v;
    if (gctx->Global()->Get(gctx, fr_key).ToLocal(&finreg_v) &&
        finreg_v->IsObject()) {
      // Reuse the per-ctx registry.
    } else {
      v8::Local<v8::Value> fr_ctor_v;
      if (gctx->Global()
               ->Get(gctx, v8::String::NewFromUtf8Literal(
                               green, "FinalizationRegistry"))
               .ToLocal(&fr_ctor_v) &&
          fr_ctor_v->IsFunction()) {
        v8::Local<v8::Function> gone_cb;
        if (v8::Function::New(gctx, GreenGtInstanceGone)
                 .ToLocal(&gone_cb)) {
          v8::Local<v8::Value> ctor_argv[1] = { gone_cb };
          v8::Local<v8::Object> reg;
          if (fr_ctor_v.As<v8::Function>()
                   ->NewInstance(gctx, 1, ctor_argv)
                   .ToLocal(&reg) &&
              reg->IsObject() &&
              !gctx->Global()->Set(gctx, fr_key, reg).IsEmpty()) {
            finreg_v = reg;
          }
        }
      }
    }
    if (!finreg_v.IsEmpty() && finreg_v->IsObject()) {
      v8::Local<v8::Value> register_v;
      if (finreg_v.As<v8::Object>()
               ->Get(gctx,
                     v8::String::NewFromUtf8Literal(green, "Register"))
               .ToLocal(&register_v) &&
          register_v->IsFunction()) {
        v8::Local<v8::External> held = v8::External::New(
            green,
            reinterpret_cast<void*>(static_cast<uintptr_t>(instance_id)));
        v8::Local<v8::Value> reg_argv[2] = { proxy, held };
        register_v.As<v8::Function>()->Call(gctx, finreg_v, 2, reg_argv);
      }
    }
  }
  return proxy;
}

// Resolve one deserialized RPC value on the green side: an {kind:'instance'}
// marker becomes the worker-local cached proxy (identity preserved; the FIRST
// delivery for an id carries names+ctor and builds the proxy, later id-only
// markers hit the cache); an {kind:'handler'} marker is an honest error
// (green fns inside event payloads are out of scope v1); any other value
// passes through unchanged. EMPTY Local on an honest failure (*err carries
// the message).
static v8::Local<v8::Value> EmbRpcResolveInstanceMarker(
    v8::Isolate* green, v8::Local<v8::Context> gctx, v8::Local<v8::Value> v,
    std::string* err) {
  if (v.IsEmpty() || !v->IsObject()) return v;
  v8::Local<v8::Object> obj = v.As<v8::Object>();
  v8::Local<v8::Value> kind_v;
  if (!obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "kind"))
           .ToLocal(&kind_v) ||
      !kind_v->IsString())
    return v;
  v8::String::Utf8Value kind(green, kind_v);
  const std::string kind_s(*kind, kind.length());
  if (kind_s == "instance") {
    v8::Local<v8::Value> id_v;
    if (!obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "id"))
             .ToLocal(&id_v)) {
      *err = "green object RPC: instance marker without id";
      return v8::Local<v8::Value>();
    }
    const uint64_t id =
        static_cast<uint64_t>(id_v->IntegerValue(gctx).ToChecked());
    auto& cache = EmbRpcInstanceCache();
    auto it = cache.find(id);
    if (it != cache.end())
      return v8::Local<v8::Object>::New(green, it->second->proxy_p);
    // First delivery for this id: the marker MUST carry the method surface
    // (construct results + emb-side registrations always do). An id-only
    // marker for an unseen id is a protocol violation (cross-worker identity
    // is unsupported, R5) -> honest error, never a silent empty proxy.
    v8::Local<v8::Value> names_v;
    if (!obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "names"))
             .ToLocal(&names_v) ||
        !names_v->IsArray()) {
      *err = "green object RPC: instance " + std::to_string(id) +
             " marker without a method surface (cross-worker proxy identity "
             "is unsupported)";
      return v8::Local<v8::Value>();
    }
    v8::Local<v8::Array> names_arr = v8::Local<v8::Array>::Cast(names_v);
    std::vector<std::string> names;
    names.reserve(names_arr->Length());
    for (uint32_t i = 0; i < names_arr->Length(); i++) {
      v8::Local<v8::Value> n;
      if (!names_arr->Get(gctx, i).ToLocal(&n) || !n->IsString()) continue;
      v8::String::Utf8Value u(green, n);
      if (*u != nullptr)
        names.emplace_back(*u, static_cast<size_t>(u.length()));
    }
    std::string ctor;
    v8::Local<v8::Value> ctor_v;
    if (obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "ctor"))
             .ToLocal(&ctor_v) &&
        ctor_v->IsString()) {
      v8::String::Utf8Value u(green, ctor_v);
      if (*u != nullptr) ctor.assign(*u, static_cast<size_t>(u.length()));
    }
    return EmbRpcBuildInstanceProxy(green, gctx, id, names, ctor);
  }
  if (kind_s == "handler") {
    *err = "green object RPC: green functions inside event payloads are not "
           "supported (v1)";
    return v8::Local<v8::Value>();
  }
  return v;
}

// Deserialize an RPC result wire on the green side and resolve a top-level
// instance marker (construct results / registry-known instance results).
// Returns EMPTY on a deserialization or marker-resolution failure.
static v8::Local<v8::Value> EmbRpcDeserializeResult(
    v8::Isolate* green, v8::Local<v8::Context> gctx,
    std::vector<uint8_t>& wire,
    std::vector<std::shared_ptr<v8::BackingStore>>& sabs, std::string* err) {
  GreenQueuedMessage rqm;
  rqm.data = std::move(wire);
  rqm.shared_array_buffers = std::move(sabs);
  v8::Local<v8::Value> result;
  if (!ConduitDeserializeMsg(green, gctx, rqm, &result)) {
    *err = "result deserialization failed";
    return v8::Local<v8::Value>();
  }
  v8::Local<v8::Value> resolved =
      EmbRpcResolveInstanceMarker(green, gctx, result, err);
  return resolved;
}

// The instance-call trampoline (green proxy method call): decode the slot ->
// inert check -> serialize args with the handler-aware RPC serializer ->
// kInstanceCall round-trip -> promise-pending bridge machinery (the call
// trampoline's Batch-4 branch, verbatim shape) -> deserialize + marker
// resolution. The proxy's only heap payload is the slot integer in an
// External -- no emb handle crosses the boundary.
static void GreenEmbRpcInstanceCallTrampoline(
    const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  v8::Local<v8::Context> gctx = green->GetCurrentContext();
  // Same guards as the call trampoline (hazard-5 + prime).
  if (!g_emb_rpc_service_active.load(std::memory_order_acquire) ||
      g_green_no_rpc_servicer_thread) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green,
        "green object RPC: no embedding service thread (instance proxy used "
        "outside an async drive)",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  if (g_emb_rpc_on_main_thread) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green,
        "green object RPC: instance call during prime -- body must await "
        "first",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // The slot payload is the template's External DATA -- argv holds the
  // method's JS arguments (args[0] is NOT the payload). The call trampoline
  // decodes Data the same way; the mtable lookup below is the dead-slot
  // guard.
  void* d = v8::External::Cast(*args.Data())->Value();
  const uint64_t slot = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(d));
  auto& mtable = EmbRpcInstanceMethodTable();
  auto mit = mtable.find(slot);
  if (mit == mtable.end()) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, "green object RPC: unknown instance method slot",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  const uint64_t instance_id = mit->second->instance_id;
  // Inert-ification (item 10): a closed/errored instance rejects further
  // calls with the honest "is closed" error (the "not bound to an endpoint"
  // string class).
  {
    auto& cache = EmbRpcInstanceCache();
    auto cit = cache.find(instance_id);
    if (cit != cache.end() && cit->second->inert) {
      std::string msg = "green proxy instance " + std::to_string(instance_id) +
                        " (" + (cit->second->ctor.empty() ? "unknown"
                                                          : cit->second->ctor) +
                        ") is closed";
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
          green, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
      args.GetReturnValue().SetUndefined();
      return;
    }
  }
  v8::Local<v8::String> name_s =
      v8::Local<v8::String>::New(green, mit->second->name_p);
  std::string method_name;
  {
    v8::String::Utf8Value u(green, name_s);
    if (*u != nullptr) method_name.assign(*u, static_cast<size_t>(u.length()));
  }

  v8::Local<v8::Array> argv_arr = v8::Array::New(green);
  for (int i = 0; i < args.Length(); i++)
    argv_arr->Set(gctx, static_cast<uint32_t>(i),
                  args[static_cast<size_t>(i)]);
  auto* req = new GreenEmbRpcRequest();
  req->kind = GreenEmbRpcRequest::kInstanceCall;
  req->instance_id = instance_id;
  req->method_name = method_name;
  GreenQueuedMessage qm;
  std::string serr;
  if (!EmbRpcSerializeRpcArgs(green, gctx, argv_arr, &qm, &serr)) {
    delete req;
    std::string msg =
        "green object RPC: arguments are not cloneable (" + serr + ")";
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  req->args_wire = std::move(qm.data);
  req->args_sabs = std::move(qm.shared_array_buffers);
  if (!EmbRpcRoundTrip(req)) {
    std::string err = req->error;
    delete req;
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, err.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // Promise-pending round-trip: the call trampoline's Batch-4 branch,
  // verbatim shape (green resolver on the body ctx + worker-local bridge
  // table entry + pending_bridges / persist counters + settle-capture list).
  if (req->promise_pending) {
    const uint64_t bridge_id = req->bridge_id;
    GreenResumeSet* owner_set = req->set;
    delete req;
    v8::Local<v8::Promise::Resolver> gp_res;
    if (!v8::Promise::Resolver::New(gctx).ToLocal(&gp_res)) {
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
          green, "green promise RPC: cannot create green promise resolver",
          v8::NewStringType::kNormal).ToLocalChecked()));
      args.GetReturnValue().SetUndefined();
      return;
    }
    v8::Local<v8::Promise> gp = gp_res->GetPromise();
    auto entry = std::make_unique<GreenEmbRpcBridgeEntry>();
    entry->resolver_p.Reset(green, gp_res);
    entry->ctx_p.Reset(green, gctx);
    entry->iso = green;
    entry->owner_set = owner_set;
    EmbRpcBridgeTable().emplace(bridge_id, std::move(entry));
    if (g_green_driving_body != nullptr)
      g_green_driving_body->pending_bridges.fetch_add(
          1, std::memory_order_release);
    if (owner_set != nullptr) {
      g_emb_rpc_persist_bridges.fetch_add(1, std::memory_order_release);
      if (g_green_driving_body != nullptr)
        g_green_driving_body->bridge_ids.push_back(bridge_id);
    }
    args.GetReturnValue().Set(gp);
    return;
  }
  std::string derr;
  v8::Local<v8::Value> result = EmbRpcDeserializeResult(
      green, gctx, req->result_wire, req->result_sabs, &derr);
  delete req;
  if (result.IsEmpty()) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, ("green object RPC: " + derr).c_str(),
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  args.GetReturnValue().Set(result);
}

// Handler-delivery core (both green-calls drain steps): invoke the registered
// green handler with a work entry's payload. kSerializeError (or a marker /
// deserialization failure) delivers a synthetic Error to the handler (R8 --
// never a silent drop). A throwing handler is reported on stderr and the
// worker continues (fire-and-forget v1; a handler that must affect control
// flow returns a Promise -- its reactions run at the drain's checkpoint).
// Runs on the OWNING drive worker with the entry's body isolate reachable;
// the extra-isolate-scope idiom covers a body on another green isolate.
static void EmbRpcInvokeHandlerWork(GreenEmbRpcCallWork* w,
                                    GreenEmbRpcHandlerEntry* entry) {
  // Stamp the entry's wake affinity for the invocation window: a handler that
  // issues its own RPC round-trip (the call trampoline inside the callback)
  // must carry the OWNING body's identity, not the iterating body's. Restored
  // at every exit.
  const GreenEmbRpcBodyCtx prior_body_ctx = g_emb_rpc_body_ctx;
  g_emb_rpc_body_ctx = w->affinity;
  v8::Isolate* iso = entry->iso;
  v8::Local<v8::Context> rctx = v8::Local<v8::Context>::New(iso, entry->ctx_p);
  v8::Context::Scope cs(rctx);
  v8::Local<v8::Function> fn = v8::Local<v8::Function>::New(iso, entry->fn_p);
  auto make_error = [&](const std::string& msg) {
    return v8::Exception::Error(
        v8::String::NewFromUtf8(iso, msg.c_str(), v8::NewStringType::kNormal)
            .ToLocalChecked());
  };
  std::vector<v8::Local<v8::Value>> argv;
  if (w->kind == GreenEmbRpcCallWork::kSerializeError) {
    argv.push_back(make_error(w->error.empty()
                                  ? "green object RPC: event payload is not "
                                    "cloneable"
                                  : w->error));
  } else {
    GreenQueuedMessage qm;
    qm.data.assign(w->wire.begin(), w->wire.end());
    qm.shared_array_buffers = std::move(w->sabs);
    v8::Local<v8::Value> argv_v;
    if (!ConduitDeserializeMsg(iso, rctx, qm, &argv_v) || !argv_v->IsArray()) {
      argv.push_back(make_error(
          "green object RPC: handler args deserialization failed"));
    } else {
      v8::Local<v8::Array> arr = v8::Local<v8::Array>::Cast(argv_v);
      bool bad = false;
      for (uint32_t i = 0; i < arr->Length() && !bad; i++) {
        v8::Local<v8::Value> a;
        if (!arr->Get(rctx, i).ToLocal(&a)) a = v8::Undefined(iso);
        std::string merr;
        v8::Local<v8::Value> resolved =
            EmbRpcResolveInstanceMarker(iso, rctx, a, &merr);
        if (resolved.IsEmpty()) {
          argv.push_back(make_error(merr));
          bad = true;
          break;
        }
        argv.push_back(resolved);
      }
      if (!bad) {
        v8::TryCatch tc(iso);
        fn->Call(rctx, rctx->Global(), static_cast<int>(argv.size()),
                 argv.data());
        if (tc.HasCaught()) {
          v8::String::Utf8Value m(iso, tc.Exception());
          fprintf(stderr, "green object RPC: handler threw: %s\n",
                  (*m != nullptr) ? *m : "<no message>");
        }
        g_emb_rpc_body_ctx = prior_body_ctx;
        return;
      }
    }
  }
  // Error-delivery path (serialize_error / marker failure).
  v8::TryCatch tc(iso);
  fn->Call(rctx, rctx->Global(), static_cast<int>(argv.size()), argv.data());
  if (tc.HasCaught()) {
    v8::String::Utf8Value m(iso, tc.Exception());
    fprintf(stderr, "green object RPC: handler threw (error delivery): %s\n",
            (*m != nullptr) ? *m : "<no message>");
  }
  g_emb_rpc_body_ctx = prior_body_ctx;
}

// ============================================================================
// Handle-scope window / persistent-pass handshake (Batch 3 fix).
//
// SetIsolateHandleScopePerWorker is a per-ISOLATE flag, and in shared-heap
// mode it lives on the SHARED green isolate that the process-lifetime
// persistent-drive worker (Batch 2) also runs green JS on -- that worker never
// arms per-worker routing of its own. While a RunTasks/M2Probe window holds
// the flag ON, ANY thread creating a green-isolate handle is routed by
// Isolate::handle_scope_data / WorkerHandleScopeImpl (isolate.cc) to its OWN
// PTD HandleScopeImplementer -- which is sealed unless a HandleScope was
// opened on that same routing. A persistent pass whose HandleScope was opened
// while the flag was OFF (on the shared implementer), then flips mid-pass to
// ON, creates its next handle on the worker's sealed per-thread implementer ->
// HandleScope::Extend's ApiCheck (level == sealed_level, handles.cc) fires:
// "Cannot create a handle without a HandleScope" FATAL (the deterministic
// conduit-gate abort: PersistentDriveWorkerMain -> microtask resume ->
// GreenBridgeRequire -> ConduitDeserializeMsg -> ReadValue -> Extend).
//
// The flag is only stable for threads spawned inside a window, so window and
// persistent passes are made mutually exclusive instead:
//   open  (RunTasks/M2Probe, main, BEFORE the flag flips ON): mark the window
//         open, then drain registered passes. A pass blocked on an RPC is
//         serviced HERE by main re-entrantly -- main is the only thread that
//         can own emb during the drain (it is blocked inside the native call;
//         the drive pump is not armed yet and the detached cb cannot fire on a
//         blocked main).
//   close: the caller flips the flag OFF at the worker-join point, then lifts
//         pass deferral at the END of the call -- the result copy-back +
//         teardown allocate on the green heap single-threadedly (the CAS bump
//         pointer is disarmed at the flag-OFF point), so a pass must not
//         resume mid-copy-back.
//   pass  (GreenWindowPassGuard at PersistentDriveSetPass entry): register,
//         then defer on the cv WITHOUT g_green_mutator_lock -- drive workers
//         need that lock per body, so holding it while deferred would stall
//         their joins forever.
//
// Deadlock-freedom of the open-side drain: a registered pass either finishes
// on its own (the settle hand-off is an async uv_async_send; the pump_done
// spin waits on the gloop daemon thread) or blocks on req->cv -- and main's
// drain services the queue while NEVER taking g_green_mutator_lock (a blocked
// pass holds it) or waiting on a pass, so every registered pass unblocks and
// the count reaches 0. No second emb owner can exist during the drain: the
// pump only lives inside DriveGreenAsyncBodiesParallel (which starts after
// the window opens), and the detached cb fires on main only from the loop or
// on the pump thread; EmbRpcServiceQueue serializes on g_emb_rpc_service_mtx
// regardless. Registration is race-free against open because a pass checks
// the flag and increments the count in ONE g_green_window_mtx critical
// section, and the open side sets the flag and reads the count under the
// same mutex: a pass that wakes to a re-opened window re-checks the flag
// before registering, so it can never run green JS mid-window.
// ============================================================================
static std::atomic<bool> g_green_handle_window_open{false};
static std::mutex g_green_window_mtx;
static std::condition_variable g_green_window_cv;
static std::atomic<uint32_t> g_green_persistent_pass_count{0};

// Mark the window open and drain registered persistent passes (servicing any
// RPC one blocks on). Call on the main thread from RunTasks/M2Probe BEFORE
// SetIsolateHandleScopePerWorker(true). See the handshake block above.
static void GreenHandleWindowOpen(Isolate* emb) {
  std::unique_lock<std::mutex> lk(g_green_window_mtx);
  g_green_handle_window_open.store(true, std::memory_order_release);
  while (g_green_persistent_pass_count.load(std::memory_order_acquire) > 0) {
    // A registered pass may be blocked on an RPC. Main owns emb here (it is
    // inside the native call whose JS frame entered this isolate), so service
    // re-entrantly -- the same EmbRpcServiceQueue the pump thread and the
    // detached cb run, under the same service mutex. The Isolate::Scope is
    // defensive and same-thread-safe (nesting is a no-op), mirroring
    // GreenEmbRpcDetachedCb; it matters on the M2Probe path, where main also
    // holds a green Isolate::Scope across the fan-out.
    lk.unlock();
    {
      v8::Isolate::Scope emb_scope(emb);
      EmbRpcServiceQueue(emb);
    }
    lk.lock();
    g_green_window_cv.wait_for(lk, std::chrono::milliseconds(1), [&] {
      return g_green_persistent_pass_count.load(std::memory_order_acquire) == 0;
    });
  }
}

// Lift pass deferral (the routing flag is already OFF by the caller). Call on
// the main thread at the END of RunTasks/M2Probe, after the result copy-back
// and teardown -- see the handshake block above.
static void GreenHandleWindowClosePasses() {
  {
    std::lock_guard<std::mutex> lk(g_green_window_mtx);
    g_green_handle_window_open.store(false, std::memory_order_release);
  }
  g_green_window_cv.notify_all();
}

// Persistent-pass side of the handshake: register, then defer while a window
// is open. Constructed at PersistentDriveSetPass entry; the destructor
// deregisters and wakes the open-side drain.
struct GreenWindowPassGuard {
  GreenWindowPassGuard() {
    std::unique_lock<std::mutex> lk(g_green_window_mtx);
    while (g_green_handle_window_open.load(std::memory_order_acquire))
      g_green_window_cv.wait(lk);
    ++g_green_persistent_pass_count;
  }
  ~GreenWindowPassGuard() {
    {
      std::lock_guard<std::mutex> lk(g_green_window_mtx);
      --g_green_persistent_pass_count;
    }
    g_green_window_cv.notify_all();
  }
  GreenWindowPassGuard(const GreenWindowPassGuard&) = delete;
  GreenWindowPassGuard& operator=(const GreenWindowPassGuard&) = delete;
};

static void GreenEmbRpcUnsupportedStub(const FunctionCallbackInfo<Value>& args) {
  args.GetIsolate()->ThrowException(v8::Exception::Error(
      v8::String::NewFromUtf8(
          args.GetIsolate(),
          "green require RPC (v1): this export is not bridgeable (its graph "
          "contains functions/promises nested beyond the describe depth)",
          v8::NewStringType::kNormal).ToLocalChecked()));
  args.GetReturnValue().SetUndefined();
}

// Bridged method call: serialize argv on the green side, RPC, deserialize the
// result IN THE BODY'S OWN GREEN CONTEXT. The proxy's only heap payload is the
// method_id integer in an External -- no emb handle crosses the boundary.
static void GreenEmbRpcCallTrampoline(const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  v8::Local<v8::Context> gctx = green->GetCurrentContext();
  // Hazard-5 guard: a no-servicer one-shot worker (sync pool / M2Probe
  // fan-out) has no path to an answer while main is blocked in the drive --
  // treat it exactly like the no-service case (the pre-Batch-3 routing, when
  // the pump-only flag was false there). See g_green_no_rpc_servicer_thread.
  if (!g_emb_rpc_service_active.load(std::memory_order_acquire) ||
      g_green_no_rpc_servicer_thread) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green,
        "green require RPC: no embedding service thread (bridged proxy used "
        "outside an async drive)",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // Defensive prime check (Batch 3 item 2): enqueueing from the main-loop
  // thread would block on req->cv with no servicer -- unreachable under the
  // leading-await contract, so fail honestly instead of deadlocking.
  if (g_emb_rpc_on_main_thread) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green,
        "green require RPC: require during prime -- body must await first",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // Batch 5a: `new` on a bridged export IS the construct dispatch -- a
  // constructor is a registered function (kCall + is_construct); the service
  // side runs the Reflect.construct helper and the result always registers
  // as a live instance (§2.1). Non-class targets throw naturally inside the
  // helper -> the honest error envelope ("... is not a constructor").
  void* d = v8::External::Cast(*args.Data())->Value();
  const uint32_t method_id =
      static_cast<uint32_t>(reinterpret_cast<uintptr_t>(d));

  v8::Local<v8::Array> argv_arr = v8::Array::New(green);
  for (int i = 0; i < args.Length(); i++)
    argv_arr->Set(gctx, static_cast<uint32_t>(i),
                  args[static_cast<size_t>(i)]);
  auto* req = new GreenEmbRpcRequest();
  req->kind = GreenEmbRpcRequest::kCall;
  req->method_id = method_id;
  req->is_construct = args.IsConstructCall();
  GreenQueuedMessage qm;
  std::string serr;
  // Batch 5a: the handler-aware RPC serializer -- green JSFunction args take
  // the {kind:'handler'} marker path, green instance proxies the
  // {kind:'instance'} marker path, everything else keeps today's clone path
  // (uncloneable non-functions keep the honest throw -- H14).
  if (!EmbRpcSerializeRpcArgs(green, gctx, argv_arr, &qm, &serr)) {
    delete req;
    std::string msg =
        "green require RPC: arguments are not cloneable (" + serr + ")";
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  req->args_wire = std::move(qm.data);
  req->args_sabs = std::move(qm.shared_array_buffers);
  if (!EmbRpcRoundTrip(req)) {
    std::string err = req->error;
    delete req;
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, err.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // Batch 4 P1: promise-pending round-trip. The service attached the emb
  // settle reaction and marked the request done immediately; create the green
  // promise the body awaits HERE (on the body's own green ctx, this worker
  // thread -- the GreenBridgeMethodCallback resolver idiom), register it in
  // the worker-local bridge table, and return it. The body's await parks via
  // the existing scheduler machinery; the one-shot drain step resolves this
  // resolver when the settle lands on the settled queue. No cv.wait spans the
  // settle.
  if (req->promise_pending) {
    const uint64_t bridge_id = req->bridge_id;
    // Batch 4 P2: the owning persistent set (null for one-shot bodies) --
    // stamped onto the table entry so the settle-capture / set-close drops
    // can find this entry when the body or its set goes away.
    GreenResumeSet* owner_set = req->set;
    delete req;
    v8::Local<v8::Promise::Resolver> gp_res;
    if (!v8::Promise::Resolver::New(gctx).ToLocal(&gp_res)) {
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
          green, "green promise RPC: cannot create green promise resolver",
          v8::NewStringType::kNormal).ToLocalChecked()));
      args.GetReturnValue().SetUndefined();
      return;
    }
    v8::Local<v8::Promise> gp = gp_res->GetPromise();
    auto entry = std::make_unique<GreenEmbRpcBridgeEntry>();
    entry->resolver_p.Reset(green, gp_res);
    entry->ctx_p.Reset(green, gctx);
    entry->iso = green;
    entry->owner_set = owner_set;
    EmbRpcBridgeTable().emplace(bridge_id, std::move(entry));
    // Track the outstanding bridge on the driving body so the drive loop
    // blocks + parks it (instead of starving it on the idle counter) while its
    // settle is in flight. g_green_driving_body is pinned for the whole
    // per-body iteration the trampoline runs in; null here would only cost
    // the park efficiency (delivery is unaffected).
    if (g_green_driving_body != nullptr)
      g_green_driving_body->pending_bridges.fetch_add(
          1, std::memory_order_release);
    if (owner_set != nullptr) {
      // Batch 4 P2 persist bridge: count it for the worker's lock-free park
      // predicate, and record the id on the body so the pass drops the entry
      // AT SETTLE CAPTURE -- a post-settle delivery would enqueue reaction
      // jobs onto the body's destroyed microtask queue, so the entry must be
      // gone before the body settles (a fire-and-forget bridge then becomes a
      // dead-id drop at drain: no leak, no UAF).
      g_emb_rpc_persist_bridges.fetch_add(1, std::memory_order_release);
      if (g_green_driving_body != nullptr)
        g_green_driving_body->bridge_ids.push_back(bridge_id);
    }
    args.GetReturnValue().Set(gp);
    return;
  }
  // Batch 5a: deserialize + resolve a top-level instance marker (construct
  // results arrive as {kind:'instance', id, ctor, names}; plain results pass
  // through unchanged).
  std::string derr;
  v8::Local<v8::Value> result = EmbRpcDeserializeResult(
      green, gctx, req->result_wire, req->result_sabs, &derr);
  delete req;
  if (result.IsEmpty()) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, ("green require RPC: " + derr).c_str(),
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  args.GetReturnValue().Set(result);
}

// A green-side function proxy: its ONLY heap payload is the method_id integer
// in an External -- the legacy method_p-on-green-heap pattern is never used.
static v8::Local<v8::Function> EmbRpcMakeProxy(v8::Isolate* green,
                                               v8::Local<v8::Context> gctx,
                                               uint32_t method_id) {
  v8::Local<v8::External> ext = v8::External::New(
      green, reinterpret_cast<void*>(static_cast<uintptr_t>(method_id)));
  return v8::FunctionTemplate::New(green, GreenEmbRpcCallTrampoline, ext)
      ->GetFunction(gctx).ToLocalChecked();
}

// Rebuild the module's green-side export value from the pump's descriptor
// (already deserialized in the body's OWN green context): 'fn' -> RPC proxy;
// 'value' -> the inlined clone; 'object' -> green object with per-entry
// recursion; 'unsupported' -> a stub that throws an honest error instead of
// silently yielding undefined.
static v8::Local<v8::Value> EmbRpcBuildGreen(v8::Isolate* green,
                                             v8::Local<v8::Context> gctx,
                                             v8::Local<v8::Object> desc,
                                             const char* key_hint) {
  v8::Local<v8::Value> kind_v;
  if (!desc->Get(gctx, v8::String::NewFromUtf8Literal(green, "kind"))
           .ToLocal(&kind_v) ||
      !kind_v->IsString())
    return v8::Local<v8::Value>();
  v8::String::Utf8Value kind(green, kind_v);
  const std::string kind_s(*kind, kind.length());
  if (kind_s == "fn") {
    v8::Local<v8::Value> id_v;
    if (!desc->Get(gctx, v8::String::NewFromUtf8Literal(green, "id"))
             .ToLocal(&id_v))
      return v8::Local<v8::Value>();
    const uint32_t method_id =
        static_cast<uint32_t>(id_v->IntegerValue(gctx).ToChecked());
    return EmbRpcMakeProxy(green, gctx, method_id);
  }
  if (kind_s == "value") {
    v8::Local<v8::Value> v;
    if (!desc->Get(gctx, v8::String::NewFromUtf8Literal(green, "v"))
             .ToLocal(&v))
      return v8::Local<v8::Value>();
    return v;
  }
  if (kind_s == "unsupported") {
    (void)key_hint;
    return v8::FunctionTemplate::New(green, GreenEmbRpcUnsupportedStub)
        ->GetFunction(gctx).ToLocalChecked();
  }
  if (kind_s == "object") {
    v8::Local<v8::Object> obj = v8::Object::New(green);
    v8::Local<v8::Value> entries_v;
    if (!desc->Get(gctx, v8::String::NewFromUtf8Literal(green, "entries"))
             .ToLocal(&entries_v))
      return v8::Local<v8::Value>();
    if (!entries_v->IsArray()) return obj;
    v8::Local<v8::Array> entries = v8::Local<v8::Array>::Cast(entries_v);
    for (uint32_t i = 0; i < entries->Length(); i++) {
      v8::Local<v8::Value> entry_v;
      if (!entries->Get(gctx, i).ToLocal(&entry_v) || !entry_v->IsObject())
        continue;
      v8::Local<v8::Object> entry = v8::Local<v8::Object>::Cast(entry_v);
      v8::Local<v8::Value> key_v, sub_v;
      if (!entry->Get(gctx, v8::String::NewFromUtf8Literal(green, "key"))
               .ToLocal(&key_v))
        continue;
      if (!entry->Get(gctx, v8::String::NewFromUtf8Literal(green, "d"))
               .ToLocal(&sub_v) ||
          !sub_v->IsObject())
        continue;
      std::string key_s;
      {
        v8::String::Utf8Value k(green, key_v);
        if (*k != nullptr) key_s.assign(*k, static_cast<size_t>(k.length()));
      }
      v8::Local<v8::Value> child = EmbRpcBuildGreen(
          green, gctx, sub_v.As<v8::Object>(), key_s.c_str());
      if (child.IsEmpty()) return v8::Local<v8::Value>();
      obj->Set(gctx, key_v, child);
    }
    return obj;
  }
  return v8::Local<v8::Value>();  // unknown kind
}

// RPC-path `require`: the green worker NEVER enters emb. It ships the module
// name to the pump (which owns emb during the drive); the pump loads + describes
// the module into a neutral descriptor (functions -> registry ids, data ->
// inline clones); the worker rebuilds the green-side exports from it. Errors
// marshal back as plain strings -- no emb object, no emb persistent, and no emb
// handle ever touches the green heap.
static void GreenBridgeRequireRpc(const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  v8::Local<v8::Context> gctx = green->GetCurrentContext();
  if (args.Length() < 1 || !args[0]->IsString()) {
    green->ThrowException(v8::Exception::TypeError(v8::String::NewFromUtf8(
        green, "green_threads.require(specifier): specifier must be a string",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  // Defensive prime check (Batch 3 item 2): enqueueing from the main-loop
  // thread would block on req->cv with no servicer -- unreachable under the
  // leading-await contract, so fail honestly instead of deadlocking.
  if (g_emb_rpc_on_main_thread) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green,
        "green require RPC: require during prime -- body must await first",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  v8::String::Utf8Value u(green, args[0]);
  auto* req = new GreenEmbRpcRequest();
  req->kind = GreenEmbRpcRequest::kRequire;
  if (*u != nullptr) req->module_name.assign(*u, static_cast<size_t>(u.length()));
  if (!EmbRpcRoundTrip(req)) {
    std::string err = req->error;
    delete req;
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, err.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  GreenQueuedMessage qm;
  qm.data = std::move(req->result_wire);
  qm.shared_array_buffers = std::move(req->result_sabs);
  delete req;
  v8::Local<v8::Value> desc_v;
  if (!ConduitDeserializeMsg(green, gctx, qm, &desc_v) || !desc_v->IsObject()) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, "green require RPC: module descriptor deserialization failed",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  v8::Local<v8::Value> exports =
      EmbRpcBuildGreen(green, gctx, desc_v.As<v8::Object>(), nullptr);
  if (exports.IsEmpty()) {
    green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
        green, "green require RPC: failed to build green exports",
        v8::NewStringType::kNormal).ToLocalChecked()));
    args.GetReturnValue().SetUndefined();
    return;
  }
  args.GetReturnValue().Set(exports);
}

// Green global `require(specifier)` -- dispatch: RPC bridge while a service
// context is armed (one-shot pump OR a live persistent set -- Batch 3 adds
// main-thread detached service, so conduit bodies ride the RPC path too),
// legacy direct-entry otherwise (sound only on threads that are not green-armed
// -- see the legacy comment). Hazard-5 guard: a no-servicer one-shot worker
// (sync pool / M2Probe fan-out) that reaches here while service_active is true
// (Batch 3's union made it true via g_emb_rpc_persist_set_count) fails
// honestly: the RPC path would enqueue with nobody left to answer it (main is
// blocked in pool.Run / M2Probe, the detached cb cannot fire, no pump exists)
// and hang on req->cv, and the legacy path is NOT a sound fallback there --
// entering emb from a green-armed worker thread trips the shared emb
// thread_local_top_ / x25 execution-state mismatch and FATALs in
// GetRootForNonJSReceiver (the pre-existing class that motivated the RPC
// bridge; reproduced with service_active false, so it is independent of
// Batch 3). Same honest error as the trampoline's no-service branch. See
// g_green_no_rpc_servicer_thread.
static void GreenBridgeRequire(const FunctionCallbackInfo<Value>& args) {
  if (g_emb_rpc_service_active.load(std::memory_order_acquire)) {
    if (g_green_no_rpc_servicer_thread) {
      v8::Isolate* green = args.GetIsolate();
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
          green,
          "green require RPC: no embedding service thread for this body "
          "(one-shot worker without a pump; require is unavailable while a "
          "service context is armed)",
          v8::NewStringType::kNormal).ToLocalChecked()));
      args.GetReturnValue().SetUndefined();
      return;
    }
    GreenBridgeRequireRpc(args);
    return;
  }
  GreenBridgeRequireLegacy(args);
}

// Set (per-OS-thread) while a green body executes inside GreenJSEntry, so the
// crash diagnostic can tell a body run (green isolate) apart from embedding-
// isolate bookkeeping that might read a shared object. Declared here rather
// than inline to avoid capturing state across the C call.
static thread_local bool g_in_green_body = false;

static Isolate* AllocateWorkerGreenIsolate(Isolate* embedding);

static void DisposeWorkerGreenContext(Isolate* wiso) {
  auto it = g_worker_ctx_by_iso.find(wiso);
  if (it != g_worker_ctx_by_iso.end() && it->second) {
    it->second->Reset();
    g_worker_ctx_by_iso.erase(it);
  }
}

// Release a per-worker isolate: drop its rooted bridging MainContext, and dispose
// it. The GC-free window on each isolate is ALREADY released by the owning
// RunTasks teardown before this runs (this only fires at the start of a later
// run, on supersede or flag-off), so re-leaving here would underflow the
// refcounted always_allocate_scope_count_ and leave GC wrongly enabled -> torn
// map. Never called while the window is still armed (the Genesis error path
// disposes its freshly-armed isolates directly). Callers share the pointer with
// g_worker_isolate_cache (shallow copy), so a set is disposed via ONE path per
// generation -- never both.
static void DisposeWorkerGreenIsolate(Isolate* wiso) {
  if (wiso == nullptr) return;
  DisposeWorkerGreenContext(wiso);
  per_process::v8_platform.Platform()->DisposeIsolate(wiso);
}

// Free the entire cached per-worker isolate set (used on supersede when
// GT_NUM_WORKERS changes, and when GT_ASYNC_WORKER_ISOLATES is turned off).
// Preserves the per-round GC cadence: windows are disarmed so any in-flight
// collection stops, then the isolates + rooted contexts are torn down.
static void DisposeWorkerIsolateCache() {
  for (Isolate* wiso : g_worker_isolate_cache) DisposeWorkerGreenIsolate(wiso);
  g_worker_isolate_cache.clear();
  g_worker_isolate_cache_count = 0;
}

static void LiftEmbeddingGlobals(Isolate* embedding, Local<Context> emb_ctx,
                                 Local<Context> ctx, Isolate* wiso);
static void CreateWorkerGreenContext(Isolate* wiso, Isolate* embedding,
                                     Local<Context> emb_ctx);
// Create g_worker_isolate_count per-worker green isolates (if GT_ASYNC_WORKER
// _ISOLATES is set), each with a rooted MainContext holding the gtRead/require
// bridge + lifted embedding globals. Runs on the embedding thread before any
// body setup. When the flag is off this is a no-op and the baseline path (one
// shared green isolate) is untouched. Returns the count actually created.
static int EnsureWorkerIsolates(Isolate* embedding, Local<Context> emb_ctx,
                                int max_bodies) {
  const bool flag_on = AsyncWorkerIsolatesEnabled();
  // Reuse across rounds is opt-out via GT_NO_WORKER_ISOLATE_REUSE so the tester
  // can compare against the original per-round Genesis behaviour.
  const bool allow_reuse = (::getenv("GT_NO_WORKER_ISOLATE_REUSE") == nullptr);

  if (!flag_on) {
    // Per-worker isolates disabled: release any cached set so nothing dangles.
    DisposeWorkerIsolateCache();
    g_worker_isolate_count = 0;
    g_worker_isolates.clear();
    g_worker_ctx_by_iso.clear();
    return 0;
  }

  int hw = static_cast<int>(std::thread::hardware_concurrency());
  if (hw < 1) hw = 1;
  int count = GTNumWorkers(hw);
  if (count > hw) count = hw;
  if (count < 1) count = 1;
  // Only as many per-worker isolates as there are bodies to drive: the async
  // drive is already capped at async_bodies.size() (num_workers), and each body
  // selects its owning isolate by i % count (RunTasks), so more isolates than
  // bodies are never visited. Capping here keeps isolate creation O(min(bodies,
  // GT_NUM_WORKERS)) instead of O(GT_NUM_WORKERS), eliminating the anti-parallel
  // overhead of Genesis+context-lift+AlwaysAllocate on throwaway isolates every
  // round. max_bodies<=0 means "no bound" (flag off).
  if (max_bodies > 0 && count > max_bodies) count = max_bodies;
  g_worker_isolate_count = count;

  // REUSE a previously-built set for the same count: Genesis is the per-round
  // anti-parallel tax, so skip it. Re-arm the GC-free window for this round's
  // body setup + drive (bodies attach to the cached isolate via
  // SetupAndRunGreenAsyncBody, whose fresh Function/argument copies allocate on
  // the now-GC-free window); the rooted bridging contexts in g_worker_ctx_by_iso
  // persist untouched. On teardown the window is released again, so GC re-enables
  // every round exactly as before -- the only thing removed is the Genesis.
  if (allow_reuse && g_worker_isolate_cache_count == count && count > 0) {
    g_worker_isolates = g_worker_isolate_cache;
    for (Isolate* wiso : g_worker_isolates)
      node::GreenEnterAlwaysAllocation(wiso);
    return count;
  }

  // First build or superseded (GT_NUM_WORKERS changed): free the old cached set,
  // then Genesis a fresh one and persist it for subsequent rounds.
  DisposeWorkerIsolateCache();
  g_worker_isolate_count = 0;
  g_worker_isolates.clear();
  g_worker_ctx_by_iso.clear();

  g_worker_isolate_count = count;
  for (int w = 0; w < count; w++) {
    Isolate* wiso = AllocateWorkerGreenIsolate(embedding);
    if (wiso == nullptr) {
      // An isolate-alloc failure at iteration w>0 leaves iso0..iso(w-1) in
      // g_worker_isolates, each with its GC-free AlwaysAllocate window already
      // armed (GreenEnterAlwaysAllocation at :942, before the push). Disposing a
      // heap with always_allocate>0 is improper (it still thinks collection is
      // suspended), so RELEASE the window before Platform()->DisposeIsolate. This
      // path is the allocate-FAILURE branch only; the success path reuses the
      // window bookkeeping unchanged (armed at :942 / in the reuse branch,
      // released in RunTasks), keeping enter/leave balanced to 0 between rounds.
      for (Isolate* earlier : g_worker_isolates) {
        node::GreenLeaveAlwaysAllocation(earlier);
        per_process::v8_platform.Platform()->DisposeIsolate(earlier);
      }
      // Discard any previously-cached generation so a later successful reuse can
      // never resurrect these (now-disposed) isolates. The partial set above and
      // the cache are disjoint (cache = prior generation, still alive from its
      // prior teardown); DisposeWorkerIsolateCache tears the prior one down.
      DisposeWorkerIsolateCache();
      g_worker_isolate_count = 0;
      g_worker_isolates.clear();
      g_worker_ctx_by_iso.clear();
      return 0;
    }
    // Arm the GC-free window BEFORE Genesis (Context::New) so the bootstrap
    // Maps/functions can't be collected. The window is released in RunTasks
    // teardown and re-armed here / in the reuse branch each round.
    node::GreenEnterAlwaysAllocation(wiso);
    g_worker_isolates.push_back(wiso);
    CreateWorkerGreenContext(wiso, embedding, emb_ctx);
  }
  // Persist this freshly-built set for reuse on the next round (same count).
  g_worker_isolate_cache = g_worker_isolates;
  g_worker_isolate_cache_count = count;
  return g_worker_isolate_count;
}

// Same isolate-creation body as GetGreenIsolate, but uncached: returns a fresh
// per-worker green isolate that one async-drive OS worker owns for its whole
// drive. Green-thread mode is ON because both the embedding setup thread
// (SetupAndRunGreenAsyncBody) and the drive worker Enter this isolate, so each
// must route its EntryStackItem via its own PerIsolateThreadData.
static Isolate* AllocateWorkerGreenIsolate(Isolate* embedding) {
  Isolate* isolate = Isolate::Allocate(embedding->GetGroup());
  if (isolate == nullptr) return nullptr;

  // Platform register must happen BEFORE Initialize because Initialize calls the
  // platform (to allocate the call stack) via the newly created isolate.
  per_process::v8_platform.Platform()->RegisterIsolate(
      isolate, uv_default_loop());

  Isolate::CreateParams params;
  params.array_buffer_allocator =
      v8::ArrayBuffer::Allocator::NewDefaultAllocator();
  {
    Environment* env = Environment:: GetCurrent(embedding);
    const SnapshotData* snap =
        (env != nullptr) ? env->isolate_data()->snapshot_data() : nullptr;
    if (snap != nullptr && snap->v8_snapshot_blob_data.raw_size > 0)
      params.snapshot_blob = &snap->v8_snapshot_blob_data;
  }
  {
    const std::vector<intptr_t>& ext =
        node::SnapshotBuilder::CollectExternalReferences();
    if (!ext.empty()) params.external_references = ext.data();
  }
  params.cpp_heap =
      v8::CppHeap::Create(per_process::v8_platform.Platform(),
                          v8::CppHeapCreateParams{{}}).release();
  params.constraints.set_max_old_generation_size_in_bytes(256 * 1024 * 1024);
  params.constraints.set_max_young_generation_size_in_bytes(32 * 1024 * 1024);
  Isolate::Initialize(isolate, params);
  isolate->SetGreenThreadMode(true);
  return isolate;
}

// Root THIS worker isolate's MainContext in g_worker_ctx_by_iso so ContextFor
// (value-copy dst path) can resolve a green context for it. The per-body
// body_ctx created in SetupAndRunGreenAsyncBody stays a SEPARATE context; only
// the MainContext needs to be pre-rooted so a drive worker holding no current
// context can still find one to copy into. Installed during RunTasks setup.
static void CreateWorkerGreenContext(Isolate* wiso, Isolate* embedding,
                                     Local<Context> emb_ctx) {
  {
    v8::Isolate::Scope isolate_scope(wiso);
    v8::HandleScope hs(wiso);
    Local<Context> ctx = Context::New(wiso);
    {
      v8::Context::Scope cs(ctx);
      LiftEmbeddingGlobals(embedding, emb_ctx, ctx, wiso);
      InstallGreenAsyncGlobals(ctx, wiso);
    }
    auto pctx = std::make_unique<Persistent<Context>>();
    pctx->Reset(wiso, ctx);
    g_worker_ctx_by_iso[wiso] = std::move(pctx);
  }
}

static Isolate* GetGreenIsolate(Isolate* embedding) {
  if (g_green_isolate != nullptr) return g_green_isolate;

  // A raw v8::Isolate::New bypasses Node's platform registry: Isolate::Init ->
  // NodePlatform::GetForegroundTaskRunner -> ForIsolate hits a null-pointer
  // assertion because the isolate was never registered on the platform.
  // Reproduce Node's own isolate-creation ordering instead (see NewIsolate /
  // RAIIIsolateWithoutEntering in util.cc): allocate inside the embedding
  // isolate's group, register on the platform BEFORE Initialize (so the new
  // isolate can reach the platform during its own init), then Initialize.
  Isolate* isolate = Isolate::Allocate(embedding->GetGroup());
  if (isolate == nullptr) return nullptr;

  per_process::v8_platform.Platform()->RegisterIsolate(
      isolate, uv_default_loop());

  Isolate::CreateParams params;
  params.array_buffer_allocator =
      v8::ArrayBuffer::Allocator::NewDefaultAllocator();
  // The process runs with a shared read-only heap, and V8 requires every
  // isolate in the process to be initialized from the *same* snapshot blob --
  // Node copies first_params.snapshot_blob onto every isolate for exactly this
  // reason (see NewIsolate in environment.cc). A green isolate created with no
  // snapshot has no read-only-heap builtins or interpreter bytecode, so the
  // first body re-parse after any prior run produced a JSFunction whose
  // SharedFunctionInfo resolved to a bogus pointer inside PostInstantiation
  // (SIGABRT in SharedFunctionInfo::GetActiveBytecodeArray). Copy the embedding
  // isolate's V8 snapshot so the green isolate shares the readonly heap exactly
  // like every other Node isolate. SnapshotData is owned by IsolateData for the
  // whole process lifetime, matching the green isolate's own lifetime.
  {
    Environment* env = Environment::GetCurrent(embedding);
    const SnapshotData* snap =
        (env != nullptr) ? env->isolate_data()->snapshot_data() : nullptr;
    if (snap != nullptr && snap->v8_snapshot_blob_data.raw_size > 0) {
      params.snapshot_blob = &snap->v8_snapshot_blob_data;
    }
  }
  // A snapshotized isolate also needs its api_external_references populated:
  // during Isolate::Initialize V8 deserializes the read-only heap and, for every
  // embedded reference, checks the isolate's external-reference table is present
  // (Check failed: isolate->api_external_references() != nullptr) before it can
  // walk microtask-queue/global setup. Node sets this on every isolate from the
  // process-wide binding registry (SnapshotBuilder::CollectExternalReferences).
  // Node registers every binding it needs at startup, so by the time the green
  // isolate is created lazily on first spawn the table is fully populated and is
  // a superset of the entries the snapshot requires -- exactly what Node owns on
  // the main isolate.
  {
    const std::vector<intptr_t>& ext =
        node::SnapshotBuilder::CollectExternalReferences();
    if (!ext.empty()) {
      params.external_references = ext.data();
    }
  }
  // Green threads run cooperatively on the embedding (single) thread via
  // recursive Model-A entry, so the green heap marks and sweeps incrementally
  // on that same thread (no concurrent worker).
  v8::CppHeapCreateParams green_heap_params{{}};
  green_heap_params.marking_support = cppgc::Heap::MarkingType::kIncremental;
  green_heap_params.sweeping_support = cppgc::Heap::SweepingType::kIncremental;
  params.cpp_heap = v8::CppHeap::Create(per_process::v8_platform.Platform(),
                                        green_heap_params)
                        .release();
  // This fork's isolated green heap drives GC from plain allocation pressure
  // with no compile-time GC defer, so a factory allocation inside
  // Compiler::Compile can relocate/collect a JSFunction the compiler holds in
  // a non-rooting DirectHandle. Generous headroom stops compiling a body from
  // tripping the allocation limit; the GreenGCPause below pauses incremental
  // marking across the compile+run window to handle an in-progress cycle.
  params.constraints.set_max_old_generation_size_in_bytes(256 * 1024 * 1024);
  params.constraints.set_max_young_generation_size_in_bytes(32 * 1024 * 1024);
  Isolate::Initialize(isolate, params);

  g_green_isolate = isolate;
  // Several OS worker threads will Enter/Exit this isolate concurrently, so mark
  // it green-thread mode to route each worker's EntryStackItem chain onto its own
  // PerIsolateThreadData (see Isolate::Enter/Exit).
  g_green_isolate->SetGreenThreadMode(true);
  return isolate;
}

// Process-exit hook: release the green isolate before V8::Dispose() runs.
//
// The green isolate shares the embedding isolate's isolate group (so it shares
// the string table and other group-wide state). IsolateGroup::ReleaseDefault,
// reached from V8::Dispose() at teardown, asserts that the default group still
// has exactly one reference -- the main isolate's. Because the green isolate
// adds a second reference, it must be disposed before V8::Dispose() or that
// check fails with "group->reference_count_.load() == 1". V8 documents that
// V8::Dispose() must only be called after every isolate has been deleted, and
// Environment::AtExit callbacks run at FreeEnvironment, before
// TearDownOncePerProcess()/V8::Dispose().
static void DisposeGreenIsolate(void* /*arg*/) {
  if (g_green_isolate != nullptr) {
    if (!g_green_ctx.IsEmpty()) {
      g_green_ctx.Reset();
    }
    // Tear the green isolate down through the platform, not via a raw
    // Isolate::Dispose(). Isolate::Dispose() leaves the isolate registered on
    // the platform, so its PerIsolatePlatformData is destroyed at
    // NodePlatform::Shutdown()'s per_isolate_.clear() with flush_tasks_ still
    // set, tripping the ~PerIsolatePlatformData CHECK(!flush_tasks_). Routing
    // through DisposeIsolate runs UnregisterIsolate -> Shutdown, which nulls
    // flush_tasks_ first; Deinitialize + Isolate::Free replace the old Dispose.
    // The group-reference-count constraint still holds: this AtExit callback
    // runs at FreeEnvironment, before TearDownOncePerProcess()/V8::Dispose().
    per_process::v8_platform.Platform()->DisposeIsolate(g_green_isolate);
    g_green_isolate = nullptr;
  }
}

// Process-exit hook: dispose the cached per-worker isolate set before
// V8::Dispose() runs, mirroring DisposeGreenIsolate. With round-reuse the
// worker isolates are never Disposed between runs (only re-built on a GT_NUM_WORKERS
// change), so without this the shared IsolateGroup keeps N extra references and
// IsolateGroup::TearDownOncePerProcess() asserts "group->reference_count_.load() == 1".
// This AtExit runs at FreeEnvironment, before TearDownOncePerProcess()/V8::Dispose().
// The GC-free windows are already released by the last RunTasks teardown, so this
// only resets each rooted context and Disposes the isolate through the platform
// (same UnregisterIsolate->Shutdown path as DisposeGreenIsolate, to null
// flush_tasks_ first).
static void DisposeWorkerIsolatesOnExit(void* /*arg*/) {
  for (Isolate* wiso : g_worker_isolate_cache) DisposeWorkerGreenIsolate(wiso);
  g_worker_isolate_cache.clear();
  g_worker_isolate_cache_count = 0;
}

// GreenGCPause is defined in green_threads_gc.cc; see that file for the full
// rationale. It suspends the green isolate's incremental marking for the
// enclosing scope so the green heap cannot relocate/move the JSFunction the
// compiler holds in a non-rooting DirectHandle across the re-parse + run window.

static void LiftEmbeddingGlobals(Isolate* embedding,
                                  Local<Context> embedding_ctx,
                                  Local<Context> green_ctx,
                                  Isolate* green_iso) {
  // Split into two isolated passes because the embedding global cannot be read
  // while the green isolate is current (and vice versa): pass 1 reads each
  // embedding-global function's name + source into plain C++ while the
  // embedding isolate is current, and pass 2 re-parses and installs each one
  // under its original name on the green context while the green isolate is
  // current. The captured name/source strings are the only data carried
  // between the passes. Native bindings are skipped: the fresh green context
  // already has every standard builtin, and their [native code] source is not
  // compilable.
  struct FnSpec {
    std::string name;
    std::string src;
  };
  std::vector<FnSpec> fns;
  {
    v8::Isolate::Scope isolate_scope(embedding);
    HandleScope scope(embedding);
    Local<Context> emb_ctx = embedding->GetCurrentContext();
    Local<Object> emb_global = embedding_ctx->Global();
    Local<Array> keys = emb_global->GetPropertyNames(emb_ctx).ToLocalChecked();
    for (uint32_t i = 0; i < keys->Length(); i++) {
      Local<String> name_key =
          Local<String>::Cast(keys->Get(emb_ctx, i).ToLocalChecked());
      Local<Value> value;
      if (!emb_global->Get(emb_ctx, name_key).ToLocal(&value)) continue;
      if (!value->IsFunction()) continue;
      String::Utf8Value name_utf8(embedding, name_key);
      std::string name(*name_utf8, name_utf8.length());
      Local<String> fn_src =
          Local<Function>::Cast(value)->ToString(emb_ctx).ToLocalChecked();
      String::Utf8Value src_utf8(embedding, fn_src);
      std::string src(*src_utf8, src_utf8.length());
      if (src.find("[native code]") != std::string::npos) continue;
      fns.emplace_back(FnSpec{std::move(name), std::move(src)});
    }
  }
  {
    v8::Isolate::Scope isolate_scope(green_iso);
    HandleScope scope(green_iso);
    Context::Scope ctx_scope(green_ctx);
    // Suspend green-isolate marking across the re-parse + run so GC cannot move
    // a JSFunction the compiler roots only in a DirectHandle (see GreenGCPause).
    GreenGCPause gc(green_iso);
    for (const FnSpec& spec : fns) {
      std::string program = "(function(){ return " + spec.src + "; })();";
      MaybeLocal<Script> compiled = Script::Compile(
          green_ctx, String::NewFromUtf8(green_iso, program.c_str(),
                                         v8::NewStringType::kNormal)
                          .ToLocalChecked());
      if (compiled.IsEmpty()) continue;
      MaybeLocal<Value> lifted = compiled.ToLocalChecked()->Run(green_ctx);
      if (lifted.IsEmpty()) continue;
      Local<String> name_key = String::NewFromUtf8(
          green_iso, spec.name.c_str(), v8::NewStringType::kNormal,
          spec.name.length()).ToLocalChecked();
      green_ctx->Global()->Set(green_ctx, name_key, lifted.ToLocalChecked()).Check();
    }
  }
  // Provide the green `g` shell so a body that references the native binding as
  // a free variable resolves it (native/function-bearing bindings are skipped by
  // the closure lift -- see LiftCapturedValues -- because moving them across
  // isolates would share an embedding SFI, an F1 cross-heap hazard).
  InstallGreenGlobalsShell(green_ctx);
}

// Ensure the green context exists, creating it (and lifting embedding globals
// into it) on first use. The context is stored in the durable persistent
// g_green_ctx, so no returned handle can dangle: callers reference the context
// through a Persistent only. This function owns the create+lift window and roots
// the context in g_green_ctx before its own scope ends.
static void EnsureGreenContext(Isolate* embedding, Local<Context> embedding_ctx) {
  if (!g_green_ctx.IsEmpty()) return;
  v8::Isolate::Scope isolate_scope(g_green_isolate);
  HandleScope scope(g_green_isolate);
  Local<Context> ctx = Context::New(g_green_isolate);
  Context::Scope ctx_scope(ctx);
  LiftEmbeddingGlobals(embedding, embedding_ctx, ctx, g_green_isolate);
  // Install the green async I/O bridge (`gtRead`) on the green global so an
  // async body can `await` real embedding libuv I/O while it runs green.
  InstallGreenAsyncGlobals(ctx, g_green_isolate);
  g_green_ctx.Reset(g_green_isolate, ctx);
}

static void LiftCapturedValues(Isolate* emb_isolate,
                               Local<Function> emb_fn,
                               Local<Context> green_ctx,
                               Isolate* green_iso);

// Relocate an embedding-isolate function onto the green isolate by
// re-parsing its source, so a green body runs as green Code and free
// variables resolve against the lifted green global. `green_ctx` is the context
// the body's source is compiled against and its captured free variables are
// lifted onto: for a sync body this is the durable shared g_green_ctx; for a
// green-async body it is that body's own context (so the body's continuations
// run with its own lift + its own gtRead).
// Returns the relocated body rooted in a Persistent on the green isolate. The
// caller owns this durable handle; no caller handle scope is required because
// the function is rooted inside this function before its own scope ends.
static std::unique_ptr<Persistent<Function>> RelocateFunction(Isolate* emb_isolate,
                                                              Local<Function> emb_fn,
                                                              Local<Context> green_ctx,
                                                              Isolate* green_iso) {
  // Capture the source on the embedding isolate.
  std::string src;
  {
    v8::Isolate::Scope isolate_scope(emb_isolate);
    HandleScope scope(emb_isolate);
    Local<Context> emb_ctx = emb_isolate->GetCurrentContext();
    Local<String> fn_src = emb_fn->ToString(emb_ctx).ToLocalChecked();
    String::Utf8Value src_utf8(emb_isolate, fn_src);
    src.assign(*src_utf8, src_utf8.length());
  }
  std::string program = "(function(){ return " + src + "; })();";
  // Compile + run on the green isolate in green_ctx. For a sync body this is the
  // durable shared g_green_ctx; for a green-async body it is that body's OWN
  // context (SetupAndRunGreenAsyncBody hands it in), so the body's captured free
  // variables lift onto its own realm and its continuations run from its own
  // microtask queue. Free variables in the body therefore resolve against those
  // lifted globals. The result is rooted in a Persistent before this scope ends,
  // so no Local dangles.
  GreenGCPause gc(green_iso);
  v8::Isolate::Scope isolate_scope(green_iso);
  HandleScope scope(green_iso);
  Context::Scope ctx_scope(green_ctx);
  // Lift captured closure values (module-scope `const`s like `vals`; native
  // bindings like `g` are skipped) onto the green global by name, so the
  // reparsed body's free variables resolve. Runs inside the ambient
  // GreenGCPause above; pass 1 reads the embedding closure context, pass 2
  // GreenRebuilds structured values onto green.
  //
  // The embedding heap is frozen for this read with always-allocate so a
  // concurrent embedding collection cannot relocate or reclaim a closure object
  // (e.g. the `green_threads` exports) mid-enumeration -- which leaves its Map's
  // native backing (DescriptorArray / FunctionTemplateInfo rare-data) as freed
  // high-bit garbage that GetPropertyNames/ToString then dereference ->
  // EXC_BAD_ACCESS at green_threads.cc:1644 / :1678. GreenGCPause(green_iso)
  // only stops green's incremental marking; always-allocate also suppresses
  // scavenge + mark-compact on the embedding side (the same guard M2Probe uses
  // at green_threads.cc:4508). Both scopes release before the green compile.
  {
    node::GreenAlwaysAllocateScope emb_gc_guard(emb_isolate);
    LiftCapturedValues(emb_isolate, emb_fn, green_ctx, green_iso);
  }
  Local<Script> script = Script::Compile(
      green_ctx, String::NewFromUtf8(green_iso, program.c_str(),
                                     v8::NewStringType::kNormal)
                    .ToLocalChecked())
                              .ToLocalChecked();
  Local<Function> relocated =
      Local<Function>::Cast(script->Run(green_ctx).ToLocalChecked());
  return std::make_unique<Persistent<Function>>(green_iso, relocated);
}

// ====================================================================
// Value round-trip across isolates
// --------------------------------------------------------------------
// A value produced on the green isolate (a body's return) or consumed on it
// (a spawn argument) cannot keep a handle on the other isolate, so it is
// moved in two steps: GreenCapture reads the source-isolate value into an
// allocation-free-of-8 (plain C++) GreenIR tree, and GreenRebuild rebuilds it
// on the destination isolate with neither isolate required to be current while
// the other is read. Cyclic structures are not round-tripped (the scenarios in
// this workspace are acyclic); a repeated reference simply re-captures the
// subtree.
// ====================================================================
struct GreenIR {
  enum Kind { kPrim, kArray, kObject } kind = kPrim;
  uint64_t addr = 0;  // Source-isolate address (structured values only).
  bool prim_is_undef_null = false;
  bool prim_is_null = false;   // distinct from undefined: null must survive as Null
  bool prim_is_boolean = false;
  bool prim_is_number = false;
  bool prim_is_string = false;
  bool prim_is_bigint = false;
  bool prim_bool = false;
  double prim_num = 0.0;
  std::string prim_str;     // prim_is_string
  int bigint_sign = 0;      // prim_is_bigint
  std::vector<uint64_t> bigint_words;  // prim_is_bigint (base-2^64 magnitude)
  std::vector<GreenIR> children;  // kArray: one per element; kObject: [key,val,...] pairs
};

// Recursively read `value` (on the isolate that owns `ctx`) into a GreenIR
// tree, caching structured values by source address so a repeated reference to
// the same object reuses its captured subtree.
static GreenIR* GreenCapture(Isolate* src, Local<Context> ctx, Local<Value> value,
                             std::unordered_map<uint64_t, GreenIR*>& by_addr) {
  if (value->IsUndefined())
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_undef_null = true};
  if (value->IsNull())
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_undef_null = true,
                       .prim_is_null = true};
  if (value->IsBoolean())
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_boolean = true,
                       .prim_bool = value->IsTrue()};
  if (value->IsNumber())
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_number = true,
                       .prim_num = Local<Number>::Cast(value)->Value()};
  if (value->IsString()) {
    String::Utf8Value utf8(src, value);
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_string = true,
                       .prim_str = *utf8};
  }
  if (value->IsBigInt()) {
    Local<BigInt> bi = value.As<BigInt>();
    int sign_bit = 0;
    int word_count = bi->WordCount();
    std::vector<uint64_t> words(static_cast<size_t>(word_count));
    bi->ToWordsArray(&sign_bit, &word_count, words.data());
    return new GreenIR{.kind = GreenIR::kPrim, .prim_is_bigint = true,
                       .bigint_sign = sign_bit, .bigint_words = std::move(words)};
  }

  Address addr = UntaggedObjectAddress(Local<Object>::Cast(value));
  uint64_t key = static_cast<uint64_t>(addr);
  auto it = by_addr.find(key);
  if (it != by_addr.end()) return it->second;

  GreenIR* ir;
  // Register the node in `by_addr` BEFORE recursing into children. A cyclic
  // graph (e.g. a spawn argument holding res.req <-> req.res, or a live stream
  // object) would otherwise recurse forever: the entry check above never hits
  // while the first visit is still filling its own children, and the native
  // stack overflows ("Check failed: isolate_->IsOnCentralStack()", exit 133).
  // With early registration, a back-reference copies the in-progress node's
  // current children snapshot instead -- the cycle becomes a hole, the IR tree
  // is acyclic, and GreenRebuild (which walks the completed tree) needs no
  // cycle handling. Cyclic arguments are flattened, not preserved: a v1 limit
  // (tests/green-threads-conduit/gt_cyclic_arg.js pins the no-crash contract).
  if (value->IsArray()) {
    ir = new GreenIR{.kind = GreenIR::kArray, .addr = key};
    by_addr[key] = ir;
    Local<Array> arr = Local<Array>::Cast(value);
    const uint32_t len = arr->Length();
    ir->children.reserve(len);
    for (uint32_t i = 0; i < len; i++) {
      ir->children.push_back(
          *GreenCapture(src, ctx, arr->Get(ctx, i).ToLocalChecked(), by_addr));
    }
  } else {
    ir = new GreenIR{.kind = GreenIR::kObject, .addr = key};
    by_addr[key] = ir;
    Local<Object> obj = Local<Object>::Cast(value);
    Local<Array> keys = obj->GetPropertyNames(ctx).ToLocalChecked();
    const uint32_t len = keys->Length();
    ir->children.reserve(len * 2);
    for (uint32_t i = 0; i < len; i++) {
      Local<String> key_str =
          Local<String>::Cast(keys->Get(ctx, i).ToLocalChecked());
      String::Utf8Value key_utf8(src, key_str);
      std::string key_value(*key_utf8, key_utf8.length());
      ir->children.push_back(
          GreenIR{.kind = GreenIR::kPrim, .prim_is_string = true, .prim_str = key_value});
      ir->children.push_back(
          *GreenCapture(src, ctx, obj->Get(ctx, key_str).ToLocalChecked(), by_addr));
    }
  }
  return ir;
}

// Recreate a value on `dst` from a GreenIR tree on `ctx`.
static Local<Value> GreenRebuild(Isolate* dst, const GreenIR* ir, Local<Context> ctx) {
  switch (ir->kind) {
    case GreenIR::kArray: {
      Local<Array> arr = Array::New(dst, static_cast<uint32_t>(ir->children.size()));
      for (size_t i = 0; i < ir->children.size(); i++) {
        // These writes target freshly created arrays, so Set cannot fail; the
        // check is only there to satisfy warn_unused_result and surface a real
        // failure as a thrown V8 error rather than a silent truncation.
        arr->Set(ctx, static_cast<uint32_t>(i),
                 GreenRebuild(dst, &ir->children[i], ctx)).Check();
      }
      return arr;
    }
    case GreenIR::kObject: {
      Local<Object> obj = Object::New(dst);
      for (size_t i = 0; i + 1 < ir->children.size(); i += 2) {
        const GreenIR& key_ir = ir->children[i];
        const GreenIR& val_ir = ir->children[i + 1];
        Local<String> key = String::NewFromUtf8(
            dst, key_ir.prim_str.c_str(), v8::NewStringType::kNormal).ToLocalChecked();
        obj->Set(ctx, key, GreenRebuild(dst, &val_ir, ctx)).Check();
      }
      return obj;
    }
    case GreenIR::kPrim: {
      if (ir->prim_is_undef_null)
        return ir->prim_is_null ? v8::Null(dst) : Undefined(dst);
      if (ir->prim_is_boolean) return Boolean::New(dst, ir->prim_bool);
      if (ir->prim_is_number) return Number::New(dst, ir->prim_num);
      if (ir->prim_is_string)
        return String::NewFromUtf8(dst, ir->prim_str.c_str(),
                                   v8::NewStringType::kNormal).ToLocalChecked();
      if (ir->prim_is_bigint)
        return BigInt::NewFromWords(ctx, ir->bigint_sign,
                                    static_cast<int>(ir->bigint_words.size()),
                                    ir->bigint_words.data()).ToLocalChecked();
      return Undefined(dst);
    }
  }
  return Undefined(dst);
}
// Retrieve (creating it if necessary) the context to read a value on the given
// isolate. In shared-heap mode the green isolate owns a green context; other
// isolates use their current context. NOTE: this returns a handle only -- it
// does NOT make the context current on the isolate. Callers that build values
// on `iso` must enter it themselves (CopyValueAcross installs a Context::Scope),
// because single-arg V8 API constructors resolve their state from the isolate's
// current context. Isolate::Scope below only switches the current isolate so the
// returned handle belongs to the correct one.
static Local<Context> ContextFor(Isolate* iso) {
  if (iso == g_green_isolate) {
    v8::Isolate::Scope isolate_scope(iso);
    // No inner HandleScope: the Local is created in the caller's handle scope,
    // which stays open while the caller reads the context. Returning from an
    // inner scope would dangle the Local (the bug this removes).
    return Local<Context>::New(iso, g_green_ctx);
  }
  // Stage 1 per-worker isolates: their MainContext is rooted in
  // g_worker_ctx_by_iso, so value copies onto a worker isolate resolve that
  // isolate's main context instead of hitting GetCurrentContext()==null.
  auto it = g_worker_ctx_by_iso.find(iso);
  if (it != g_worker_ctx_by_iso.end() && it->second != nullptr)
    return Local<Context>::New(iso, *it->second);
  return iso->GetCurrentContext();
}

// Copy a value from `copier.src`'s heap to `copier.dst`'s heap. Reads the value
// into a GreenIR tree while the source isolate is current, then rebuilds it
// while the destination isolate is current.
// Returns the rebuilt value rooted in a Persistent on the destination isolate.
// Self-contained: the value is rooted here before this function's scope ends, so
// no caller handle scope is required and the durable handle is simply moved into
// the caller's storage.
static std::unique_ptr<Persistent<Value>> CopyValueAcross(const GreenValueCopier& copier,
                                                          Local<Value> value) {
  // Phase 1: read the value into a GreenIR tree while the source isolate is
  // current.
  {
    v8::Isolate::Scope isolate_src(copier.src);
    HandleScope scope_src(copier.src);
    Local<Context> ctx = ContextFor(copier.src);
    // Enter the source context as current on the source isolate before
    // GreenCapture walks the value. GreenCapture reads string-valued and
    // property-key members via `String::Utf8Value`, which resolves the
    // isolate's *current* context (it takes no context argument); with no
    // context entered on the green isolate that read resolves a null context
    // whose map word is 0xffffffffffffffff and the value->ToString() below
    // SEGVs. This mirrors Phase 2 (rebuild), which already enters `dst_ctx`
    // for the same reason. For a non-green source `ctx` is already current, so
    // the nested Context::Scope is a harmless no-op there.
    v8::Context::Scope ctx_scope(ctx);
    std::unordered_map<uint64_t, GreenIR*> by_addr;
    GreenIR* ir = GreenCapture(copier.src, ctx, value, by_addr);
    // Phase 2: rebuild on the destination isolate and root it in a Persistent.
    {
      v8::Isolate::Scope isolate_dst(copier.dst);
      HandleScope scope_dst(copier.dst);
      // Enter the destination context as current on the destination isolate
      // BEFORE any API constructor runs. GreenRebuild calls single-arg
      // constructors (Object::New, Undefined, Boolean, Number, String) that
      // resolve their backing state from the isolate's *current* context, not
      // from the `ctx` argument they are handed. With no context entered on the
      // green isolate those reads resolve a null/garbage context -- its map
      // word is 0xffffffffffffffff -- and SEGV. This is the crash behind an
      // object argument to spawnAll/spawn and the M2 concurrency probe
      // (stressBody's `parent` object), which copy values onto the green
      // isolate. `dst_ctx` is rooted in scope_dst above, so it stays live for
      // the whole rebuild and across this scope's teardown.
      Local<Context> dst_ctx = ContextFor(copier.dst);
      v8::Context::Scope ctx_scope(dst_ctx);
      Local<Value> rebuilt = GreenRebuild(copier.dst, ir, dst_ctx);
      delete ir;
      return std::make_unique<Persistent<Value>>(copier.dst, rebuilt);
    }
  }
}

// Rebuild a thrown Error on the embedding isolate as a real instance of its
// original class (Error, TypeError, ...). The class name and message are read
// from the original exception in GreenJSEntry (the structured copy carries no
// Error prototype and drops its non-enumerable message), so reconstruct from
// those. Unknown class names fall back to a plain Error carrying the message.
static Local<Value> ReconstructError(Isolate* isolate,
                                     const std::string& name,
                                     const std::string& msg) {
  Local<String> msg_str =
      v8::String::NewFromUtf8(isolate, msg.c_str(),
                              v8::NewStringType::kNormal).ToLocalChecked();
  if (name == "Error") return v8::Exception::Error(msg_str);
  if (name == "TypeError") return v8::Exception::TypeError(msg_str);
  if (name == "RangeError") return v8::Exception::RangeError(msg_str);
  if (name == "ReferenceError") return v8::Exception::ReferenceError(msg_str);
  if (name == "SyntaxError") return v8::Exception::SyntaxError(msg_str);
  return v8::Exception::Error(msg_str);
}
// Lift the embedding function's captured (free-variable) values onto the green
// global by name, so the body reparsed by RelocateFunction resolves them. This
// mirrors LiftEmbeddingGlobals: pass 1 runs on the embedding isolate and walks
// emb_fn's closure-context chain to read each captured value; pass 2 runs on the
// green isolate (inside the GreenGCPause RelocateFunction left suspended) and
// GreenRebuilds the structured values onto green. Native bindings are skipped:
// functions and bindings shaped like the `green_threads` exports can't be
// structured-captured and are resolved on green via the green `g` shell.
//
// Both the captured free-variable NAMES and VALUES come from the closure-context
// chain (JSFunction::context() -> Context::previous(), ScopeInfo::ContextInlined
// LocalName -> Context::Get at the same slot). That walk needs V8's js-function.h
// / scope-info.h / contexts.h, which drag heap.h + V8's tracing/trace-event.h in
// -- so the walk lives in green_threads_gc.cc (the TU allowed to include V8's
// heap headers, see green_threads_gc.h), which keeps green_threads.cc on the
// public API. CaptureGreenClosureValues returns the captured values by name,
// bridged to public Local<Value> on the embedding isolate, so green_threads.cc
// never touches a vi:: pointer. Captures carried between passes are plain C++
// (heap-owned GreenIR pointers keyed by source address), so no handle crosses the
// isolate boundary.
static void LiftCapturedValues(Isolate* emb_isolate,
                               Local<Function> emb_fn,
                               Local<Context> green_ctx,
                               Isolate* green_iso) {
  // LiftSpec: one captured free variable, ready to install on the green global.
  struct LiftSpec {
    std::string name;  // install under this name on the green global.
    GreenIR* ir = nullptr;      // plain-data structured capture (heap-owned; freed in pass 2).
    std::string fn_src;         // captured JSFunction source, re-parsed into green code in pass 2.
    bool is_fn = false;         // true when `ir` is null and `fn_src` holds a function body.
  };
  std::vector<LiftSpec> specs;  // captured values, rebuilt/installed in pass 2.
  //
  // Pass 1 -- embedding isolate current. Capture each free var's value, read
  // directly from the closure-context slot (an internal read), structured into a
  // GreenIR tree. The value-local bridge to a public handle happens inside
  // CaptureGreenClosureValues (green_threads_gc.cc); here we only GreenCapture the
  // value while the embedding isolate is current. Values (numbers, arrays, plain
  // objects, ...) are structured-captured so a body that mutates one (e.g. `++count`)
  // writes its private green copy, not the embedding value -- preserving CoW isolation.
  {
    v8::Isolate::Scope isolate_scope(emb_isolate);
    HandleScope scope(emb_isolate);
    Local<Context> emb_ctx = emb_isolate->GetCurrentContext();
    // True when `value` (or any nested property) is a JSFunction: such a value
    // is a native/function-bearing binding (e.g. the `green_threads` exports
    // `g`, or a Node module namespace like `assert`/`performance`) whose function
    // members live on the embedding isolate and cannot be copied into green.
    auto contains_function = [&](Local<Value> value) -> bool {
      if (value->IsFunction()) return true;
      if (!value->IsObject()) return false;
      std::vector<Local<Value>> work;
      work.push_back(value);
      while (!work.empty()) {
        Local<Value> v = work.back();
        work.pop_back();
        if (!v->IsObject() || v->IsArray()) continue;
        Local<Array> keys =
            v.As<Object>()->GetPropertyNames(emb_ctx).ToLocalChecked();
        for (uint32_t i = 0; i < keys->Length(); i++) {
          // Resolve the property by NAME: the integer `i` is an indexed
          // lookup (`Object::Get(context, index)`) that misses named properties,
          // so it cannot see the exports' function methods and would wrongly
          // return false for `g`, letting GreenCapture choke on the binding.
          Local<Value> key = keys->Get(emb_ctx, i).ToLocalChecked();
          if (!key->IsString()) continue;
          v8::Local<v8::String> key_s = key.As<v8::String>();
          Local<Value> p = v.As<Object>()->Get(emb_ctx, key_s).ToLocalChecked();
          if (p->IsFunction()) return true;
          if (p->IsObject()) work.push_back(p);
        }
      }
      return false;
    };
    // CaptureGreenClosureValues yields each captured (name, value) pair while the
    // value is rooted in the scope above -- GreenCapture consumes it into a
    // heap-owned GreenIR within the callback, so no Local escapes this scope.
    CaptureGreenClosureValues(emb_isolate, emb_fn,
                              [&](const std::string& name, Local<Value> value) {
                                if (value->IsFunction()) {
                                  // A plain captured JSFunction carries no embedding
                                  // handle to move, so rather than skip it we re-parse
                                  // its source into fresh green code with its own SFI
                                  // (the same move LiftEmbeddingGlobals makes for
                                  // top-level functions). Re-parsing never shares an
                                  // embedding SFI -- which is what made the old code
                                  // skip functions in the first place -- so this is both
                                  // safe and faithful for functions without an external
                                  // closure. Its free variables resolve against the
                                  // green globals installed in pass 2.
                                  HandleScope hs(emb_isolate);
                                  Local<String> fn_src =
                                      value->ToString(emb_ctx).ToLocalChecked().As<String>();
                                  String::Utf8Value utf8(emb_isolate, fn_src);
                                  specs.push_back(LiftSpec{
                                      name, nullptr,
                                      std::string(*utf8, utf8.length()), true});
                                  return;
                                }
                                if (contains_function(value)) {
                                  // Object/array holding native/function members (the
                                  // `green_threads` binding, an `assert` or
                                  // `performance` namespace, ...) can't be structurally
                                  // copied. Resolve the free variable on green via the
                                  // matching pre-installed global -- the native-binding
                                  // shell (installed under `g`/`green_threads`/`gt`) or a
                                  // module shim -- of the same name. Left undefined if no
                                  // such green global exists: document the limitation.
                                  return;
                                }
                                std::unordered_map<uint64_t, GreenIR*> by_addr;  // fresh per name.
                                specs.push_back(LiftSpec{
                                    name, GreenCapture(emb_isolate, emb_ctx, value, by_addr), std::string{}, false});
                              });
  }
  //
  // Pass 2 -- green isolate current (RelocateFunction installed it inside its
  // GreenGCPause, so allocations here are GC-protected). Rebuild each structured
  // capture on green and install it under its original name, so the reparsed body
  // resolves the free variable against that green global. Each GreenIR is heap-owned
  // and deleted after rebuild.
  {
    v8::Isolate::Scope isolate_scope(green_iso);
    HandleScope scope(green_iso);
    Context::Scope ctx_scope(green_ctx);
    // 2a: plain-data structured captures first, so the function bodies re-parsed in
    // 2b resolve their captured data against these green globals.
    for (const LiftSpec& spec : specs) {
      if (spec.is_fn) continue;
      Local<Value> rebuilt = GreenRebuild(green_iso, spec.ir, green_ctx);
      Local<String> name_key = String::NewFromUtf8(
          green_iso, spec.name.c_str(), v8::NewStringType::kNormal,
          spec.name.length()).ToLocalChecked();
      green_ctx->Global()->Set(green_ctx, name_key, rebuilt).Check();
      delete spec.ir;
    }
    // 2b: re-parse each captured JSFunction into fresh green code and install it
    // under its name. The ambient GreenGCPause (from RelocateFunction) roots the new
    // JSFunction so GC cannot move it mid-install.
    for (const LiftSpec& spec : specs) {
      if (!spec.is_fn) continue;
      std::string program = "(function(){ return " + spec.fn_src + "; })();";
      MaybeLocal<Script> compiled = Script::Compile(
          green_ctx, String::NewFromUtf8(green_iso, program.c_str(),
                                         v8::NewStringType::kNormal)
                         .ToLocalChecked());
      if (compiled.IsEmpty()) continue;
      MaybeLocal<Value> lifted = compiled.ToLocalChecked()->Run(green_ctx);
      if (lifted.IsEmpty() || !lifted.ToLocalChecked()->IsFunction()) continue;
      Local<String> name_key = String::NewFromUtf8(
          green_iso, spec.name.c_str(), v8::NewStringType::kNormal,
          spec.name.length()).ToLocalChecked();
      green_ctx->Global()->Set(green_ctx, name_key, lifted.ToLocalChecked()).Check();
    }
  }
}

// Prime ONE body's maglev -> optimized OSR on the green isolate WITHOUT going
// through the scheduler entry point (GreenJSEntry) or its iteration_count_ state
// machine. GreenJSEntry drives the recursive Model-A entry and bumps the pool
// gt's non-atomic iteration_count_, which corrupted dispatch. Direct fn->Call
// primes compilation for the shared SFI without touching any pool gt.
static void PrimeBody(GreenCallData* data) {
  if (data == nullptr) return;
  v8::Isolate::Scope isolate_scope(data->isolate);
  HandleScope scope(data->isolate);
  Local<Context> ctx = Local<Context>::New(data->isolate, data->context_p);
  Context::Scope context_scope(ctx);
  Local<Function> fn = Local<Function>::New(data->fn_isolate, data->fn_p);
  Local<Value> recv = ctx->Global();

  std::vector<Local<Value>> argv;
  argv.reserve(data->args_p.size());
  for (auto& arg : data->args_p)
    argv.push_back(Local<Value>::New(data->isolate, *arg));
  v8::TryCatch tc(data->isolate);
  const bool was_in_body = g_in_green_body;
  g_in_green_body = true;
  fn->Call(ctx, recv, argv.size(), argv.data());
  g_in_green_body = was_in_body;
}

// ====================================================================
// Async green bodies (await): run on the embedding isolate, Promise bridge
// --------------------------------------------------------------------
// A body that is an async function (async fn / async arrow / async generator /
// async concise method) is detected by its SharedFunctionInfo FunctionKind
// (GTIsAsyncFunction, in green_threads_gc.cc) and runs on the EMBEDDING isolate,
// not the fresh green realm. Node's async I/O bindings (setTimeout /
// setImmediate / process / require) live on the embedding realm; the green
// realm's lifted setTimeout calls the Node-internal validateFunction, which is
// not a global there, so async I/O on green ReferenceErrors. Sync bodies keep
// running green so genuine compute still parallelizes on the green isolate.
//
// On the embedding isolate the async body returns a pending Promise from
// fn->Call. We build the caller-facing Promise+Resolver here and hang
// fulfill/reject reactions on the body promise via Promise::Then; the caller
// Promise is set as the task's result row. When Node's event loop settles the
// body (async I/O completes) the reactions fire ON the embedding isolate and
// resolve/reject the caller resolver -- no green parking, drain, or resumer, so
// nothing performs V8 handle work off the embedding thread. The reactions are
// driven by the normal Node event loop (the JS caller awaits the returned
// Promise(s)), so no extra scheduling handle is required.
static void GreenAsyncResolveFulfilled(const FunctionCallbackInfo<Value>& args) {
  GreenCallData* data = static_cast<GreenCallData*>(
      v8::External::Cast(*args.Data())->Value());
  v8::Local<v8::Context> rctx =
      v8::Local<v8::Context>::New(data->isolate, data->caller_ctx_p);
  v8::Local<v8::Promise::Resolver> resolver =
      v8::Local<v8::Promise::Resolver>::New(data->isolate, data->caller_resolver_p);
  resolver->Resolve(rctx, args[0]);
  // The body promise has settled and disowned this reaction, so nothing else
  // references data now: release the rooted handles and free the call data.
  data->caller_resolver_p.Reset();
  data->caller_ctx_p.Reset();
  delete data;
}
static void GreenAsyncResolveRejected(const FunctionCallbackInfo<Value>& args) {
  GreenCallData* data = static_cast<GreenCallData*>(
      v8::External::Cast(*args.Data())->Value());
  v8::Local<v8::Context> rctx =
      v8::Local<v8::Context>::New(data->isolate, data->caller_ctx_p);
  v8::Local<v8::Promise::Resolver> resolver =
      v8::Local<v8::Promise::Resolver>::New(data->isolate, data->caller_resolver_p);
  resolver->Reject(rctx, args[0]);
  data->caller_resolver_p.Reset();
  data->caller_ctx_p.Reset();
  delete data;
}

// ====================================================================
// Green async I/O bridge (Option C: async body runs GREEN)
// --------------------------------------------------------------------
// A green async body runs on the GREEN isolate, so its control flow and CPU
// stay green. To await real async I/O -- which only exists on the embedding
// isolate's libuv -- it awaits the green global gtRead(path, encoding). The
// call returns a green promise immediately (the body parks) while the bytes are
// read on the libuv thread pool; on completion the result is resolved back onto
// that green promise, resuming the parked body via a green microtask.
//
// The dedicated green I/O loop is separate from Node's main libuv loop so
// pumping it inside g.spawnAll() never perturbs Node's event-loop state. The
// drive loop in RunTasks alternates pumping it with the green microtask
// checkpoint, so while one green body is parked on gtRead the others keep
// running -- Go-goroutine-style cooperative parking.
// ====================================================================

// Dedicated libuv loop for the green I/O bridge. Created lazily on first use
// -- always inside EnsureGloopDaemon's call_once below, so creation is
// race-free -- and pumped EXCLUSIVELY by the gloop daemon thread (see
// GloopDaemonRun): libuv's one-caller-per-loop rule. No other thread may
// uv_run it.
uv_loop_t* GreenIOLoop() {
  static uv_loop_t* loop = nullptr;
  if (loop == nullptr) {
    loop = new uv_loop_t;
    uv_loop_init(loop);
  }
  return loop;
}

// --- gloop daemon pump: the single uv_run caller of GreenIOLoop --------------
// libuv's one-caller-per-loop rule: GreenIOLoop must have EXACTLY ONE thread
// running uv_run for the whole process life. Before this daemon two callers
// could run concurrently -- the one-shot drive's pump thread (uv_run
// UV_RUN_DEFAULT) and the persistent conduit drive's main-thread pass (uv_run
// UV_RUN_NOWAIT inside DriveResumePass) -- whenever a one-shot spawn overlapped
// parked conduit sets in one process. That overlap is the prime suspect for the
// conduit->one-shot interference hang (plans/conduit-pump-worker-unification-
// plan.md section 1). The daemon is now the SOLE caller in every mode: the
// one-shot pump and DriveResumePass no longer uv_run gloop at all.
//
// Lifecycle: created lazily on the first gtRead submission (EnsureGloopDaemon,
// call_once -- race-free start). The REF'd stop handle keeps uv_run blocked on
// an idle loop (an unref'd handle would return immediately and spin the
// daemon); the handle lives on gloop, NOT uv_default_loop, so it cannot keep
// the Node process alive. Stopped from the env AtExit hook
// (StopGloopDaemonOnExit): flag + uv_async_send (thread-safe) -> the daemon
// services the stop on its own thread (the loop's thread, where uv_close is
// legal) -> uv_run returns -> the loop sees the flag -> join.
static std::once_flag g_gloop_daemon_once;
static std::thread g_gloop_daemon;
static uv_async_t g_gloop_daemon_stop = {};
static std::atomic<bool> g_gloop_daemon_started{false};
static std::atomic<bool> g_gloop_daemon_stop_requested{false};

static void GloopDaemonStopCb(uv_async_t* handle) {
  // Runs on the daemon thread (gloop's own thread): closing the ref'd stop
  // handle drops the active-handle count once libuv finalizes it, so the
  // in-flight uv_run(UV_RUN_DEFAULT) returns and GloopDaemonRun exits.
  uv_close(reinterpret_cast<uv_handle_t*>(handle), nullptr);
}

static void EnsureGloopDaemon() {
  std::call_once(g_gloop_daemon_once, [] {
    uv_loop_t* gloop = GreenIOLoop();
    if (uv_async_init(gloop, &g_gloop_daemon_stop, GloopDaemonStopCb) != 0) {
      // Effectively impossible (OOM-level). Without the stop handle the daemon
      // could not be woken to exit; proceed undaemonized rather than fail the
      // submission -- gtRead completions would then go undrained and the
      // pump_done handoff wait would surface the failure as a hang.
      return;
    }
    g_gloop_daemon_started.store(true, std::memory_order_release);
    g_gloop_daemon = std::thread([] {
      uv_loop_t* gloop = GreenIOLoop();
      while (!g_gloop_daemon_stop_requested.load(std::memory_order_acquire)) {
        uv_run(gloop, UV_RUN_DEFAULT);
      }
    });
  });
}

static void StopGloopDaemonOnExit(void* /*arg*/) {
  // env->AtExit hook, registered last -> runs FIRST of the green AtExit hooks
  // (LIFO), before DisposeWorkerIsolatesOnExit / DisposeGreenIsolate. The daemon
  // touches no V8 state (its callbacks only flip atomics), so the order is not
  // load-bearing -- joining here just guarantees no green thread is inside
  // uv_run when the process tears down statics.
  if (!g_gloop_daemon_started.load(std::memory_order_acquire)) return;
  g_gloop_daemon_stop_requested.store(true, std::memory_order_release);
  uv_async_send(&g_gloop_daemon_stop);
  if (g_gloop_daemon.joinable()) g_gloop_daemon.join();
}

// Outstanding green I/O requests, so the drive loop knows when external work is
// pending (block on it) versus idle (drain non-I/O awaits without blocking).
static std::atomic<int> g_green_io_active{0};

// Per-outstanding-read work passed to the libuv thread pool: the path, the
// green resolver to resolve on completion, and the bytes read. uv_work_t has no
// user-data field, but it is the first (and only) member of this heap struct,
// so execute/complete reinterpret_cast the req back here.
struct GreenIoWork {
  uv_work_t req;
  std::string path;
  std::string encoding;
  Persistent<Promise::Resolver> green_resolver_p;  // resolved by the owning worker
  // Owner the moment this read finishes: the body's GreenThread* + the shared
  // async-drive scheduler it reactivates. GreenIoExecute (a libuv pool thread)
  // calls owner_sched->ReactivateGreenThread(owner_gt) here -- not in the
  // owning worker -- so the worker wakes the instant I/O completes instead of
  // polling. Null for the non-owned fallback path (never used for a real body).
  vi::GreenThread* owner_gt = nullptr;
  vi::GreenScheduler* owner_sched = nullptr;
  // Ownership + completion flags. `owned` is set when GreenGtRead hands the read
  // to the body's owning worker (data->pending_reads); a non-owned read is
  // resolved + freed here on GreenIoComplete (a fallback, unreachable for a real
  // async body). `finished` is set (release) by GreenIoExecute once buf/err are
  // valid, so the owning worker that reads it (acquire) observes a stable result.
  // `consumed` is set (release) by the owning driver AFTER it Resolves the
  // promise and Resets the green resolver Persistent (so it no longer owns any
  // handle root in rd). `pump_done` is set (release) by GreenIoComplete, the
  // libuv after-callback, which runs strictly AFTER the pool worker's
  // post-execute bookkeeping on w. consumed marks "the driver is done touching
  // rd"; pump_done marks "the pump has released w and never owns its free" --
  // after which the driver is the sole owner of the free and must wait for
  // pump_done before it deletes w (avoids freeing while the pump thread is still
  // inside GreenIoComplete).
  bool owned = false;
  std::atomic<bool> finished{false};
  std::atomic<bool> consumed{false};
  std::atomic<bool> pump_done{false};
  char* buf = nullptr;
  size_t len = 0;
  int err = 0;
};

static void GreenIoExecute(uv_work_t* req) {
  GreenIoWork* w = reinterpret_cast<GreenIoWork*>(req);
  // Wake the owning body's drive worker now that this read has a terminal result
  // (success OR failure). Must run after finished.store(true) above (or just
  // before, below) so the worker's acquire observes a stable buf/err. Guarded:
  // the non-owned fallback path never binds an owner.
  auto reactivate = [](GreenIoWork* w) {
    // Persistent drive (Batch 2): the read's owner binding IS the persistent
    // scheduler -- wake the global worker directly through the dedicated wake
    // descriptor + lock-free predicate flag. No arm broadcast: the worker's
    // pass re-checks every live set itself (plan §4 item 4).
    if (w->owner_sched != nullptr &&
        w->owner_sched == g_persistent_drive_scheduler) {
      g_persist_wake.store(true, std::memory_order_release);
      w->owner_sched->ReactivateGreenThread(g_persist_wake_gt);
      return;
    }
    if (w->owner_gt != nullptr && w->owner_sched != nullptr) {
      w->owner_sched->ReactivateGreenThread(w->owner_gt);
      return;
    }
    // No owner binding (fallback path: GreenIoComplete resolves inline on the
    // daemon thread). If a persistent drive is live, broadcast anyway so any
    // parked set re-checks on a later tick -- defensive; body-submitted reads
    // always bind an owner above. No react_mutex_ is held here, so the brief
    // arm-list lock cannot violate the scheduler lock-ordering rule.
    if (g_persistent_drive_count.load(std::memory_order_relaxed) > 0)
      PersistSendArms();
  };
  int fd = ::open(w->path.c_str(), O_RDONLY);
  if (fd < 0) { w->err = errno; w->len = 0; w->buf = nullptr; w->finished.store(true, std::memory_order_release); reactivate(w); g_green_io_active.fetch_sub(1, std::memory_order_relaxed); return; }
  long sz = 0;
  struct stat st;
  if (::fstat(fd, &st) == 0) sz = st.st_size;
  char* buf = static_cast<char*>(::malloc(sz > 0 ? sz : 1));
  if (buf == nullptr) { ::close(fd); w->err = ENOMEM; w->len = 0; w->buf = nullptr; w->finished.store(true, std::memory_order_release); reactivate(w); g_green_io_active.fetch_sub(1, std::memory_order_relaxed); return; }
  size_t off = 0;
  ssize_t r;
  while (off < static_cast<size_t>(sz) &&
         (r = ::read(fd, buf + off, static_cast<size_t>(sz) - off)) > 0)
    off += static_cast<size_t>(r);
  ::close(fd);
  w->buf = buf;
  w->len = off;
  w->err = 0;
  w->finished.store(true, std::memory_order_release);
  reactivate(w);
  g_green_io_active.fetch_sub(1, std::memory_order_relaxed);
}

static void GreenIoComplete(uv_work_t* req, int status) {
  GreenIoWork* w = reinterpret_cast<GreenIoWork*>(req);
  if (w->owned) {
    // Single-owner handoff: GreenIoComplete runs EXACTLY ONCE per req on the libuv
    // pump thread, and ONLY after the pool worker finished all post-execute
    // bookkeeping on this req (moving w->wq into the loop, uv_async_send). It no
    // longer frees w here -- the owning driver is now the sole owner of the free.
    // It only records pump_done (release), signalling "the pump has released w".
    // If this callback fires BEFORE the driver drained/resolved the read, it still
    // just records pump_done and returns, so the driver's later drain+free is the
    // only free (no leak); if it fires AFTER, the driver waits on pump_done before
    // deleting w, so it never frees while the pump thread may still be in here.
    //
    // buf is malloc'd and w is a plain heap struct -- neither touches the green
    // heap, so the green-isolate Persistent resolver was moved off here and is
    // Reset by the driver (Resolves, then Resets). GreenIoComplete touches nothing
    // but the pump_done flag, so it is safe off the drive workers' lock.
    w->pump_done.store(true, std::memory_order_release);
    return;
  }
  // Non-owned fallback (unreachable for a real green-async body -- the setup and
  // drive paths always set g_green_driving_body before any gtRead resolves).
  // Resolve inline and free here, matching the pre-fan-out serial behaviour.
  {
    v8::Isolate::Scope iso_scope(g_green_isolate);
    v8::HandleScope hs(g_green_isolate);
    v8::Local<v8::Context> ctx =
        v8::Local<v8::Context>::New(g_green_isolate, g_green_ctx);
    v8::Context::Scope ctx_scope(ctx);
    v8::Local<v8::Promise::Resolver> res =
        v8::Local<v8::Promise::Resolver>::New(g_green_isolate, w->green_resolver_p);
    if (status != 0 || w->err != 0) {
      int code = w->err != 0 ? w->err : status;
      std::string msg = std::string("green_threads gtRead: ") + std::string(strerror(code));
      res->Reject(ctx, v8::Exception::Error(
          v8::String::NewFromUtf8(g_green_isolate, msg.c_str(),
                                  v8::NewStringType::kNormal).ToLocalChecked()));
    } else {
      std::string contents(w->buf, w->len);
      res->Resolve(ctx, v8::String::NewFromUtf8(g_green_isolate, contents.c_str(),
                                                v8::NewStringType::kNormal).ToLocalChecked());
    }
  }
  ::free(w->buf);
  delete w;
}

// gtRead(path, encoding) -- the green global an async body awaits. Runs green;
// returns a green promise that resolves (or rejects) when the file read, done on
// the embedding libuv pool, completes.
static void GreenGtRead(const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  v8::Local<v8::Context> ctx = green->GetCurrentContext();
  v8::Local<v8::Promise::Resolver> res;
  if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return;

  GreenIoWork* w = new GreenIoWork();
  w->buf = nullptr;
  w->len = 0;
  w->err = 0;
  if (args[0]->IsString()) {
    v8::String::Utf8Value p(green, args[0]);
    w->path.assign(*p, p.length());
  }
  if (args[1]->IsString()) {
    v8::String::Utf8Value e(green, args[1]);
    w->encoding.assign(*e, e.length());
  }
  g_green_io_active.fetch_add(1, std::memory_order_relaxed);
  w->green_resolver_p.Reset(green, res);
  // Bind this read to its owning body + that body's drive scheduler so
  // GreenIoExecute (a libuv pool thread) can reactivate the right driver the
  // instant the read finishes -- the body does not run on this pool thread, it
  // runs on a drive worker (one-shot round worker or the global persistent
  // worker) that parks until the Reactivate wakes it. g_green_driving_body
  // is set by the setup thread (first read) and by each drive worker (later
  // continuations); drive_sched was bound at body creation (one-shot scheduler
  // during RunTasks, the persistent scheduler on the __drive_persist path), so
  // concurrent one-shot + persistent drives never cross-bind wakes.
  if (g_green_driving_body != nullptr) {
    w->owned = true;
    w->owner_gt = g_green_driving_body->gt;
    w->owner_sched = g_green_driving_body->drive_sched;
  }
  // First submission starts the gloop daemon (call_once): the process-lifetime
  // sole uv_run caller of GreenIOLoop, draining gtRead completion callbacks
  // (GreenIoComplete records pump_done for the owning driver's handoff wait).
  EnsureGloopDaemon();
  uv_queue_work(GreenIOLoop(), &w->req, GreenIoExecute, GreenIoComplete);
  if (g_green_driving_body != nullptr) {
    // Hand the read to the body's OWN drive worker: it owns both the resolution
    // (into the body's own queue -- same thread that checkpoints that queue, so
    // the lock-free MicrotaskQueue never sees a concurrent enqueue here and a
    // drain elsewhere) and the freeing. w->owned stays false for the fallback
    // path, where GreenIoComplete resolves + frees it.
    g_green_driving_body->pending_reads.push_back(
        std::unique_ptr<GreenIoWork>(w));
  }
  args.GetReturnValue().Set(res->GetPromise());
}




// Install the green async I/O globals on the green context's global object so a
// relocated async body's gtRead(...) free variable resolves here.
// B5c: __rpcLive(v) -- resolve a spawn-arg RPC marker INSIDE the body, on the
// body's own worker thread: {kind:'fn'} -> the bridged-call proxy (the
// method-id trampoline; the method registry it indexes is process-global),
// {kind:'instance'} -> the worker-local instance proxy (built HERE because
// the instance method table and proxy cache are worker-local thread_locals --
// the helper runs inside the body, so the calling thread IS the owning
// worker). Any other value passes through unchanged, which also makes
// __rpcLive idempotent on an already-resolved proxy/function.
static void GreenRpcLive(const FunctionCallbackInfo<Value>& args) {
  v8::Isolate* green = args.GetIsolate();
  v8::HandleScope hs(green);
  v8::Local<v8::Context> gctx = green->GetCurrentContext();
  v8::Local<v8::Value> v = args[0];
  if (v.IsEmpty() || !v->IsObject()) {
    args.GetReturnValue().Set(v);
    return;
  }
  v8::Local<v8::Object> obj = v.As<v8::Object>();
  v8::Local<v8::Value> kind_v;
  if (!obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "kind"))
           .ToLocal(&kind_v) ||
      !kind_v->IsString()) {
    args.GetReturnValue().Set(v);
    return;
  }
  v8::String::Utf8Value kind(green, kind_v);
  const std::string kind_s(*kind, kind.length());
  if (kind_s == "fn") {
    v8::Local<v8::Value> id_v;
    if (!obj->Get(gctx, v8::String::NewFromUtf8Literal(green, "id"))
             .ToLocal(&id_v) ||
        !id_v->IsNumber()) {
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8Literal(
          green, "green RPC: fn marker without an id")));
      return;
    }
    const uint32_t method_id =
        static_cast<uint32_t>(id_v->IntegerValue(gctx).ToChecked());
    args.GetReturnValue().Set(EmbRpcMakeProxy(green, gctx, method_id));
    return;
  }
  if (kind_s == "instance") {
    std::string err;
    v8::Local<v8::Value> out =
        EmbRpcResolveInstanceMarker(green, gctx, v, &err);
    if (out.IsEmpty()) {
      green->ThrowException(v8::Exception::Error(v8::String::NewFromUtf8(
          green, err.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
      return;
    }
    args.GetReturnValue().Set(out);
    return;
  }
  args.GetReturnValue().Set(v);
}

static void InstallGreenAsyncGlobals(Local<Context> green_ctx, Isolate* green_iso) {
  // Install the green async I/O bridge on green_ctx's realm. green_iso is the
   // calling isolate (the shared green isolate baseline, or one of the 
   // per-worker isolates in Stage 1) so installed functions bind to the
  // same isolate the body runs on.
  v8::Isolate::Scope isolate_scope(green_iso);
  HandleScope scope(green_iso);
  Context::Scope ctx_scope(green_ctx);
  GreenGCPause gc(green_iso);  // protect the freshly-installed global
  Local<Function> gt =
      FunctionTemplate::New(green_iso, GreenGtRead)->GetFunction(green_ctx)
          .ToLocalChecked();
  Local<String> key = String::NewFromUtf8(
      green_iso, "gtRead", v8::NewStringType::kNormal).ToLocalChecked();
  green_ctx->Global()->Set(green_ctx, key, gt).Check();
  // Green `require(name)`: load a Node module on the embedding realm and return
  // its exports as a green proxy, so a green async body can `require('node:*')`.
  {
    Local<Function> req =
        FunctionTemplate::New(green_iso, GreenBridgeRequire)
            ->GetFunction(green_ctx)
            .ToLocalChecked();
    Local<String> req_key = String::NewFromUtf8(
        green_iso, "require", v8::NewStringType::kNormal).ToLocalChecked();
    green_ctx->Global()->Set(green_ctx, req_key, req).Check();
  }
  // B5c: __rpcLive(v) -- resolve a spawn-arg RPC marker ({kind:'fn'} /
  // {kind:'instance'}) into the live handle the body calls; see
  // GreenRpcLive. Installed on every body ctx / worker isolate / shared ctx
  // exactly like gtRead + require.
  {
    Local<Function> rpc =
        FunctionTemplate::New(green_iso, GreenRpcLive)->GetFunction(green_ctx)
            .ToLocalChecked();
    Local<String> rpc_key = String::NewFromUtf8(
        green_iso, "__rpcLive", v8::NewStringType::kNormal).ToLocalChecked();
    green_ctx->Global()->Set(green_ctx, rpc_key, rpc).Check();
  }
  // Green free-variable factory so a body rebuilds its conduit wrapper from an
  // endpoint id (only the id crosses CoW; the endpoint itself is native state
  // outside the heap and is never duplicated by spawn).
  InstallGreenConduitGlobals(green_ctx, green_iso);
}

// The reaction chained onto the green-async body promise (installed as BOTH the
// fulfilled and the rejected handler). It fires ON the green isolate when the
// body settles, capturing args[0] -- the green-isolate value the body settled
// with, i.e. its return value if fulfilled or the rejection reason otherwise --
// into a green Persistent. It deliberately does NOT switch isolate scope or
// touch the embedding caller resolver: a body settle reaction must stay on the
// green isolate so the drive loop's green Isolate::Scope stays balanced and so
// the (green) value handle is read on its own isolate. RunTasks copies the
// captured value to the embedding isolate and resolves the caller resolver.
static void GreenGreenCaptureSettle(const FunctionCallbackInfo<Value>& args) {
  GreenCallData* data = static_cast<GreenCallData*>(
      v8::External::Cast(*args.Data())->Value());
  data->settle_value_p.Reset(data->isolate, args[0]);
}

// Build the data + caller Promise for a green-async body, run it green to its
// first await (fn->Call returns the pending body promise), and chain the green
// reactions that resolve the embedding caller Promise on settlement.
// drive_sched is the scheduler this body's reads/reactions wake through: the
// one-shot drive scheduler during a RunTasks round, or the global persistent-
// drive scheduler on the __drive_persist path (Batch 2).
static GreenCallData* SetupAndRunGreenAsyncBody(Isolate* emb, Local<Context> emb_ctx,
                                                Isolate* green, Local<Function> fn,
                                                Local<Array> task,
                                                vi::GreenScheduler* drive_sched) {
  GreenCallData* data = new GreenCallData();
  data->awaiting = true;
  data->async_green = true;
  data->caller_isolate = emb;
  data->isolate = green;
  data->fn_isolate = green;
  data->drive_sched = drive_sched;

  // A GreenThread* descriptor for cooperative I/O block/resume. It is NOT run by
  // the scheduler (async bodies are driven directly here) and holds no arch stack
  // or COW view -- it only carries the kBlocked state + reactivation flag that
  // the async-drive parks against. Created here, before the first gtRead below,
  // so the read (and thus this body's completion Reactivate) can target it.
  data->gt = new vi::GreenThread(reinterpret_cast<vi::Isolate*>(green));

  // Create THIS body's own green context + microtask queue. Each green-async
  // body gets a private context (not the shared g_green_ctx) so a per-worker
  // drive can resume one body's continuations from its own queue with no race
  // on a shared context/queue. The microtask queue is owned by data->body_mq_p
  // and must outlive the context (struct-destruction order disposes the
  // context first, then this). gtRead is installed so the body's `await
  // gtRead(...)` free variable resolves; embedding globals like setTimeout are
  // intentionally NOT lifted -- a green-async body bridges I/O through gtRead.
  std::unique_ptr<Persistent<Function>> relocated;
  {
    v8::Isolate::Scope iso_scope(green);
    HandleScope hs(green);
    Local<Context> body_ctx = Context::New(green);
    // kExplicit: this per-body queue is driven only by the owning
    // drive worker's PerformCheckpoint. On the default kAuto,
    // V8's per-API-call auto-run (CallDepthScope ->
    // FireCallCompletedCallback, gated on policy==kAuto) would
    // checkpoint it on the embedding/main thread right after
    // phase-1's gfn->Call returns -- so the await continuation
    // would run serially before the workers exist.
    data->body_mq_p =
        v8::MicrotaskQueue::New(green, v8::MicrotasksPolicy::kExplicit);
    body_ctx->SetMicrotaskQueue(data->body_mq_p.get());
    InstallGreenAsyncGlobals(body_ctx, green);
    data->context_p.Reset(green, body_ctx);
    // Relocate the function onto THIS body's context and lift its captured free
    // variables there, so the body runs green with its own lift + gtRead.
    relocated = RelocateFunction(emb, fn, body_ctx, green);
  }

  // Caller-facing Promise (embedding): handed to the JS caller, resolved once
  // the green body settles.
  {
    v8::Isolate::Scope iso_scope(emb);
    HandleScope hs(emb);
    Local<Promise::Resolver> resolver =
        Promise::Resolver::New(emb_ctx).ToLocalChecked();
    data->caller_resolver_p.Reset(emb, resolver);
    data->caller_ctx_p.Reset(emb, emb_ctx);
  }

  data->fn_p.Reset(green, *relocated);
  GreenValueCopier args_copier;
  args_copier.src = emb;
  args_copier.dst = green;
  // B5c: RPC-aware spawn-arg classification -- an emb function or duck-live
  // object arg becomes its RPC marker ({kind:'fn'} / {kind:'instance', full
  // surface}) instead of a structured clone; the body resolves the marker
  // with __rpcLive on its own worker. Plain data args keep today's copy. The
  // affinity rides the registration so the auto close/error notify listeners
  // wake (or inert-mark) THIS body's gt. Setup runs on the main thread before
  // the drive: the pump answers nothing yet and the detached cb cannot fire
  // while main is blocked here, so the service mutex is uncontended.
  const GreenEmbRpcBodyCtx spawn_affinity{
      data->gt, drive_sched, drive_sched == g_persistent_drive_scheduler,
      nullptr};
  const uint32_t argc = task->Length();
  for (uint32_t a = 1; a < argc; a++) {
    Local<Value> arg = task->Get(emb_ctx, a).ToLocalChecked();
    Local<Value> wire_arg = arg;
    if (arg->IsFunction() || arg->IsObject()) {
      std::lock_guard<std::mutex> svc(g_emb_rpc_service_mtx);
      Local<Object> marker;
      if (EmbRpcClassifySpawnArg(emb, emb_ctx, arg, spawn_affinity, &marker))
        wire_arg = marker;
    }
    data->args_p.push_back(CopyValueAcross(args_copier, wire_arg));
  }

  // Run the body green up to its first await (or to completion if it has none).
  // An async function always returns a promise, so out is a promise here.
  {
    v8::Isolate::Scope iso_scope(green);
    GreenGCPause gc(green);
    HandleScope hs(green);
    Local<Context> gctx = Local<Context>::New(green, data->context_p);
    Context::Scope ctx_scope(gctx);
    Local<Function> gfn = Local<Function>::New(green, data->fn_p);
    // Install this body as the driving body so its first gtRead (phase 1)
    // registers into data->pending_reads for its owning drive worker to resolve
    // later. Restored below the body's first await has been captured.
    GreenCallData* const prior_driving = g_green_driving_body;
    g_green_driving_body = data;
    std::vector<Local<Value>> argv;
    for (auto& arg : data->args_p) argv.push_back(Local<Value>::New(green, *arg));
    Local<Value> out;
    if (!gfn->Call(gctx, gctx->Global(), argv.size(), argv.data()).ToLocal(&out) ||
        !out->IsPromise()) {
      // Not actually async: reject the caller with a clear error.
      v8::Isolate::Scope iso_scope2(emb);
      HandleScope hs2(emb);
      Local<Promise::Resolver> resolver =
          Local<Promise::Resolver>::New(emb, data->caller_resolver_p);
      Local<Context> rctx = Local<Context>::New(emb, data->caller_ctx_p);
      Local<Value> ty = v8::Exception::TypeError(String::NewFromUtf8(
          emb, "green_threads body must be an async function",
          v8::NewStringType::kNormal).ToLocalChecked());
      resolver->Reject(rctx, ty);
      return data;
    }
    g_green_driving_body = prior_driving;
    data->async_promise_p.Reset(green, Local<Promise>::Cast(out));
    // Chain the green reaction that captures the body's settle value. The same
    // function is installed as both the fulfilled and rejected handler: in
    // either case args[0] is the value the body settled with and RunTasks must
    // copy it into the embedding caller resolver.
    Local<Value> ext = v8::External::New(green, data);
    Local<Function> settle =
        Function::New(gctx, GreenGreenCaptureSettle, ext).ToLocalChecked();
    (void)Local<Promise>::Cast(out)
        ->Then(gctx, settle, settle)
        .ToLocalChecked();
  }
  return data;
}

// Drive every queued green-async body to settlement across an OS worker pool.
//
// Each body owns a private green context + MicrotaskQueue (installed in
// SetupAndRunGreenAsyncBody). A body is resumed by resolving its outstanding
// gtRead promises -- which enqueue that body's awaited continuation into the
// body's OWN queue -- then checkpointing that same queue. Because the V8
// MicrotaskQueue is lock-free, these two steps MUST happen on the SAME thread,
// so each body is owned by exactly one drive worker that both resolves its
// finished reads and checkpoints its queue; distinct workers drive disjoint
// bodies (round-robin partition), so no per-body queue is ever touched by two
// threads at once.
//
// An async worker runs on its own OS thread with a fresh PerIsolateThreadData
// and never sets CurrentGreenThread(), so CowEnabledThread() returns null and
// the CoW write barrier is a no-op during the drive -- async bodies allocate
// only fresh objects, kept disjoint by the CAS bump pointer while RunTasks holds
// the AlwaysAllocate window (now covering all-async). N workers each holding
// v8::Isolate::Scope + HandleScope on the green isolate reuses the proven sync
// true-parallel recipe; per-worker handle-scope routing (SetIsolateHandleScope
// PerWorker) is armed around the whole window so handle-scope / entered-context
// state is per-OS-thread.
//
// Returns false if the stall limit was hit (a body waits on I/O that never
// completes).
//
// g_green_mutator_lock: coarse green-mutator lock (M2a baseline). Serializes the
// concurrent green workers so at most ONE OS worker touches the green heap's
// shared execution-state (the isolate-independent JS-entry microtask runner
// re-arms x25 from the shared execution_state_base_ mirror; without this guard a
// sibling worker's refresh clobbers it mid-arm -> cross-worker context desync
// -> SIGSEGV). True all-mutator parallelism is the later milestone; this is the
// "mutex-protected" phase N workers run behind. Defined here (near its async
// driver) though referenced below by the M2Probe pool too.
static std::mutex g_green_mutator_lock;

// Per-worker-isolate mode drives each green isolate on exactly one OS thread, so
// no drive worker touches another worker's isolate's mutable state -- the coarse
// green-mutator lock is unnecessary there. The lock below is taken per-body
// iteration unconditionally, but a std::lock_guard on ANY shared std::mutex (the
// stand-in included) still serializes the workers: empirically that made the four
// continuations run strictly one-after-another (~173ms each, zero overlap). The
// ScopeMut guard below therefore takes the lock ONLY in the shared-isolate path;
// in per-worker mode it locks nothing, letting every partition run its own
// isolate concurrently.
struct ScopeMut {
  std::mutex* m;
  explicit ScopeMut(std::mutex* mm) : m(mm) {
    if (m) m->lock();
  }
  ~ScopeMut() {
    if (m) m->unlock();
  }
};

// RAII that holds an AlwaysAllocate (GC-free) window on a single isolate's heap
// for as long as the object lives. Each async-drive partition drives exactly one
// green isolate on one OS worker, so that isolate's heap has a single mutator;
// arming AlwaysAllocate stops that isolate's OWN nursery from self-triggering a
// concurrent Scavenger (and its mark-compact) while the partition allocates and
// checkpoints the parked async bodies. Without it, the per-worker isolate under
// GT_ASYNC_WORKER_ISOLATES + GT_SHARED_HEAP is never under the GC-free window
// (RunTasks/DriveGreenAsyncBodiesParallel arm it only on green_isolate_ret, which
// the per-worker bodies do NOT allocate on) -- so its nursery fills during the
// drive, a platform Scavenger job task then scans young objects that this worker
// is mid-writing, and reads a torn Map (a Smi in the map slot, or a non-canonical
// map base) -> EXC_BAD_ACCESS/SIGSEGV/SIGBUS inside Scavenger::EvacuateObject.
// Each Enter/Leave is balanced (always_allocate_scope_count_ is refcounted), so
// nesting over the RunTasks-level window is harmless.
struct GreenPartitionGCPause {
  v8::Isolate* iso;
  explicit GreenPartitionGCPause(v8::Isolate* i) : iso(i) {
    if (iso != nullptr) node::GreenEnterAlwaysAllocation(iso);
  }
  ~GreenPartitionGCPause() {
    if (iso != nullptr) node::GreenLeaveAlwaysAllocation(iso);
  }
  GreenPartitionGCPause(const GreenPartitionGCPause&) = delete;
  GreenPartitionGCPause& operator=(const GreenPartitionGCPause&) = delete;
};

static bool DriveGreenAsyncBodiesParallel(Isolate* green,
                                           Isolate* emb,
                                           std::vector<GreenCallData*>& datas,
                                           bool per_worker_isolates) {
  // Batch 3 defensive marker: this drive entry point runs on the Node
  // main-loop thread (RunTasks blocks here until the drive completes) -- mark
  // it so the RPC enqueue paths can reject a prime-time require honestly
  // instead of deadlocking on req->cv.
  g_emb_rpc_on_main_thread = true;
  // Halt incremental marking for the whole drive: parked async bodies keep their
  // JS stack inside their async closure (rooted by data->async_promise_p), every
  // gtRead resolver is a green Persistent, and the settle reaction captures a
  // green value -- a collection could otherwise relocate/reclaim any of these.
  // The AlwaysAllocate window armed by RunTasks (now covering all-async too)
  // already holds marking stopped here; GreenGCPause is the belt-and-suspenders
  // guard for the all-async case where no window was armed in the mixed path.
  GreenGCPause gc(green);

  // Async bodies (async_green) are driven directly here (never through the
  // scheduler's RunGreenThread). Each holds a bare GreenThread* descriptor
  // (created in SetupAndRunGreenAsyncBody) that the cooperative block/resume
  // uses to free the OS core while the body is parked on I/O -- the descriptor
  // is NOT a runnable green thread; its continuations run in this drive loop,
  // blocked via GreenScheduler::BlockGreenThread and woken via
  // ReactivateGreenThread. Sync bodies (awaiting) are driven by the pool and
  // have no reads/queue to drive.
  std::vector<GreenCallData*> async_bodies;
  async_bodies.reserve(datas.size());
  for (GreenCallData* d : datas)
    if (d->async_green) async_bodies.push_back(d);
  if (async_bodies.empty()) return true;

  int num_workers = GTNumWorkers(static_cast<int>(std::thread::hardware_concurrency()));
  if (num_workers > static_cast<int>(async_bodies.size()))
    num_workers = static_cast<int>(async_bodies.size());
  if (num_workers < 1) num_workers = 1;

  // Round-robin partition: body i is owned by worker (i % num_workers).
  std::vector<std::vector<GreenCallData*>> partitions;
  if (per_worker_isolates) {
    std::unordered_map<Isolate*, std::vector<GreenCallData*>> by_iso;
    for (GreenCallData* d : async_bodies) by_iso[d->isolate].push_back(d);
    for (auto& kv : by_iso) partitions.push_back(std::move(kv.second));
  } else {
    partitions.resize(num_workers);
    for (size_t i = 0; i < async_bodies.size(); i++)
      partitions[i % num_workers].push_back(async_bodies[i]);
  }

  const int max_idle = 2000000;
  std::vector<std::thread> workers;
  workers.reserve(partitions.size());

  auto run_partition = [&](std::vector<GreenCallData*> bodies) {
    // This partition's bodies all live on ONE green isolate. When per_worker,
    // partitions are grouped by isolate above, so this worker drives a single
    // isolate's bodies and keeps all green-isolate state (GlobalHandles,
    // microtask queue, promise roots) single-owner. When not per_worker, the one
    // green isolate (green_isolate_ret) is shared across workers and the coarse
    // lock below serializes their PerformCheckpoint/resolve against each other.
    // Derive iso from the partition's bodies so the drive runs green on the
    // correct isolate.
    Isolate* iso = bodies.empty() ? green : bodies[0]->isolate;
    // Hold a GC-free window on THIS partition's isolate heap for the whole drive.
    // This partition owns only iso (per-worker isolates are grouped by isolate
    // above), so its single mutator + suppressed concurrent Scavenger prevents the
    // torn-young-map SIGSEGV. Nesting over the RunTasks-level window is refcounted.
    GreenPartitionGCPause gc_free(iso);
    // Activate the green isolate on THIS OS worker + per-worker handle scope.
    // The per-thread CurrentGreenThread() slot left null here (no gt for async),
    // which is what makes the CoW barrier a no-op for async-allocated objects.
    v8::Isolate::Scope iso_scope(iso);
    v8::HandleScope handle_scope(iso);
    // Shared async-drive scheduler (created in RunTasks, alive for this run).
    // Every drive worker blocks against and is reactivated through this ONE
    // coordinator, so a read submitted during setup -- before any worker existed
    // -- still has a valid scheduler to Reactivate against on completion.
    vi::GreenScheduler* sched = g_async_drive_scheduler;
    int idle = 0;
    // Batch 4 P1: the drive outcome flag -- the max_idle safety bound breaks
    // out (instead of returning mid-body) so the bridge-table teardown below
    // runs on every exit path.
    bool drive_ok = true;
    // B5c: cache this partition's per-owner green-call inboxes. The registry
    // was repopulated drive-wide in RunTasks BEFORE g_async_drive_active
    // flipped, so every body with a gt has an inbox by now; the shared_ptr
    // keeps each inbox alive for the whole drive (a late publisher that
    // raced the drive-end deregistration holds its own reference). The
    // cached len atomics feed the park predicate lock-free (atomics-only
    // under react_mutex_: no registry, no leaf lock).
    std::vector<std::pair<GreenCallData*, std::shared_ptr<EmbRpcGreenInbox>>>
        my_inboxes;
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_green_inbox_mtx);
      for (GreenCallData* bd : bodies)
        if (bd->gt != nullptr) {
          auto it = g_emb_rpc_green_inboxes.find(bd->gt);
          if (it != g_emb_rpc_green_inboxes.end())
            my_inboxes.emplace_back(bd, it->second);
        }
    }
    for (;;) {
      // Consume Reactivate signals that arrived while we were parked or working,
      // BEFORE re-testing the predicate and re-parking -- otherwise a leftover
      // entry would keep this worker awake. ReactivateGreenThread sets the body's
      // react_pending flag before pushing to the shared react_queue_, so draining
      // here resets that flag (Reactivate skips an already-pending body) and keeps
      // the queue from growing unbounded: without it a body's SECOND read could
      // never be reactivated. This is the standard condition-variable contract --
      // drain the wakeners, then re-check the predicate. Drain is a no-op when the
      // queue is empty (the common per-iteration case) and is race-safe: it only
      // clears react_pending / unlinks blocked bodies; THIS worker's own readiness
      // is decided by the finished-read predicate below, not this queue.
      if (sched != nullptr) sched->DrainReactivations();
      bool all_settled = true;
      bool progressed = false;
      for (GreenCallData* d : bodies) {
        if (d->async_settled) continue;
        all_settled = false;

        // Serialize this worker's microtask execution against the other workers
        // sharing this green isolate (lock held for the whole per-body
        // iteration). PerformCheckpoint runs the bodies' promise microtasks,
        // which touch the ISOLATE-GLOBAL GlobalHandles table (MakeWeak/Release
        // of the green result roots) and shared promise/task bookkeeping that is
        // NOT worker-safe: without this guard N workers drive their bodies'
        // reactions concurrently and corrupt global handle nodes -> "Check
        // failed: node->IsInUse()" FATAL (reproduced ~100% under GT_NUM_WORKERS>=8
        // in the parallel gate). js-entry x25 arming is per-worker (Stage 1) and
        // the mirror write is gated (Stage 2), but microtask-execution shared
        // state still requires per-iteration serialization, so the async drive is
        // correctly SERIAL here; true-parallel I/O drive needs the GlobalHandles/
        // microtask path made worker-safe (a separate co-design).
        ScopeMut mutator_lock(per_worker_isolates ? nullptr : &g_green_mutator_lock);

        // Take ownership of this thread's driving slot for the whole iteration.
        // A finished read's resolve may RESUME the body's continuation inline
        // (its awaited reaction runs during res->Resolve); that continuation's
        // next gtRead must then route into THIS body's pending_reads and Reactivate
        // THIS body's gt. g_green_driving_body is per-OS-thread thread_local, and
        // the value the setup thread stashed is invisible on this worker, so pin it
        // to d here and restore it after PerformCheckpoint below.
        GreenCallData* const prior_driving = g_green_driving_body;
        g_green_driving_body = d;
        // Batch 4 P1: pin THIS body's RPC affinity for the whole iteration so
        // any bridged call the body issues (inline resume, the bridge drain
        // below, or the checkpoint) carries the right worker/gt wake target.
        // Restored next to g_green_driving_body after PerformCheckpoint.
        // Batch 4 P2: one-shot bodies carry no set back-reference (null).
        const GreenEmbRpcBodyCtx prior_body_ctx = g_emb_rpc_body_ctx;
        g_emb_rpc_body_ctx =
            GreenEmbRpcBodyCtx{d->gt, d->drive_sched, false, nullptr};

        // Drain FINISHED gtReads OUT of pending_reads BEFORE resolving them.
        // Resolving a finished read may inline-resume the body, which then pushes
        // its next read into pending_reads -- mutating the vector we would be
        // iterating, so empty the finished ones first. pending_reads then holds
        // only unfinished reads (possibly empty). `finished` holds raw pointers;
        // the driver frees each rd after the pump hands off (it waits pump_done) --
        // it is the single owner of the free now -- so the vector must not delete
        // them (the driver's free already ran, which would otherwise double-free).
        std::vector<std::unique_ptr<GreenIoWork>> still;
        std::vector<GreenIoWork*> finished;
        still.reserve(d->pending_reads.size());
        for (auto& rd : d->pending_reads) {
          if (rd->finished.load(std::memory_order_acquire))
            finished.push_back(rd.release());
          else
            still.push_back(std::move(rd));
        }
        d->pending_reads.swap(still);

        // Resolve the finished reads. Resolve runs with the body's own context
        // current so the awaited reaction enqueues into THIS body's queue. A
        // synchronous resume here pushes the next read into the just-drained
        // pending_reads; we iterate the local `finished` vector, not pending_reads,
        // so that re-entry is safe.
        for (auto& rd : finished) {
          v8::Local<v8::Context> bctx =
              v8::Local<v8::Context>::New(iso, d->context_p);
          {
            v8::Context::Scope ctx_scope(bctx);
            v8::Local<v8::Promise::Resolver> res =
                v8::Local<v8::Promise::Resolver>::New(iso, rd->green_resolver_p);
            if (rd->err != 0) {
              std::string msg =
                  std::string("green_threads gtRead: ") +
                  std::string(strerror(rd->err));
              res->Reject(bctx, v8::Exception::Error(
                  v8::String::NewFromUtf8(iso, msg.c_str(),
                                          v8::NewStringType::kNormal)
                                              .ToLocalChecked()));
            } else {
              std::string contents(rd->buf, rd->len);
              res->Resolve(bctx, v8::String::NewFromUtf8(
                  iso, contents.c_str(), v8::NewStringType::kNormal)
                                      .ToLocalChecked());
            }
          }
          // Publish `consumed` (the driver is done touching rd's resolver root).
          // GreenIoComplete no longer frees rd -- it only records pump_done -- so the
          // driver becomes the single owner of the free. Wait for the pump to finish
          // GreenIoComplete (pump_done) before freeing: the pump runs strictly after
          // the pool worker's post-execute bookkeeping on this req, so until pump_done
          // is set the pump thread may still be inside GreenIoComplete and freeing w
          // early would race. buf was already copied into the resolver string above,
          // so freeing it now is safe (and free(nullptr) is a no-op on the error path).
          rd->green_resolver_p.Reset();
          rd->consumed.store(true, std::memory_order_release);
          while (!rd->pump_done.load(std::memory_order_acquire))
            std::this_thread::yield();
          ::free(rd->buf);
          delete rd;
          progressed = true;
        }

        // Resolve bridged emb-Promise settles: GreenEmbPromiseReaction (running
        // on the embedding realm) set emb_settled and Reactivated this worker.
        // Drain settled entries and resolve the body's awaited GP with the emb
        // settle value (marshaled emb->green), mirroring the gtRead
        // resolve-then-checkpoint pattern so the body's await continuation runs
        // at the PerformCheckpoint below.
        {
          std::vector<std::unique_ptr<GreenEmbReact>> kept;
          std::vector<GreenEmbReact*> done;
          for (auto& re : d->pending_emb)
            if (re->emb_settled.load(std::memory_order_acquire))
              done.push_back(re.release());
            else
              kept.push_back(std::move(re));
          d->pending_emb.swap(kept);
          if (!done.empty()) {
            Isolate* emb = d->caller_isolate;
            GreenValueCopier copier;
            copier.src = emb;
            copier.dst = iso;
            for (auto re : done) {
              Local<Promise::Resolver> res =
                  Local<Promise::Resolver>::New(iso, re->gp_res_p);
              Local<Value> emb_val = Local<Value>::New(emb, re->settle_val_p);
              auto p = CopyValueAcross(copier, emb_val);
              {
                Local<Context> rctx =
                    Local<Context>::New(iso, d->context_p);
                Context::Scope cs(rctx);
                Local<Value> gval = Local<Value>::New(iso, *p);
                if (re->is_error)
                  res->Reject(rctx, gval);
                else
                  res->Resolve(rctx, gval);
              }
              progressed = true;
              // Owns this react on the normal path: the reaction handed it off
              // (drive was active) and will not fire again. released guards a
              // race with the stall-path late reaction free.
              if (!re->released.exchange(true)) delete re;
            }
          }
        }

        // Batch 4 P1: drain the settled promise-bridge queue. The settle
        // reaction (emb-owner thread) serialized the value to wire bytes,
        // queued the slot, and Reactivated this body's gt. Pop into a local
        // vector under the LEAF lock, then do all V8 work OUTSIDE it (the
        // msgs_mtx discipline). Delivery is worker-local: the bridge id must
        // be in THIS worker's resolver table (the trampoline that registered
        // it ran on this thread). An entry whose id is absent but whose gt is
        // one of MY bodies is stale (its resolver was already delivered or
        // dropped) -> free it; an entry for another worker's body is REQUEUED
        // for its owner (every parked worker was woken by the same notify_all,
        // and each queued slot's body has pending_bridges > 0, so some worker
        // always delivers it -- bounded churn, no livelock).
        {
          std::vector<EmbRpcPromiseSlot*> local;
          {
            std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
            while (!g_emb_rpc_settled_queue.empty()) {
              local.push_back(g_emb_rpc_settled_queue.front());
              g_emb_rpc_settled_queue.pop_front();
              g_emb_rpc_settled_len.fetch_sub(1, std::memory_order_release);
            }
          }
          for (EmbRpcPromiseSlot* slot : local) {
            // Batch 4 P2: a persist slot is delivered ONLY by the persistent
            // worker (its worker-local table owns every persist bridge id).
            // A one-shot worker that woke on a queued settle requeues it for
            // that worker -- the P1 requeue rule generalized; the non-persist
            // path below is byte-identical to P1.
            if (slot->is_persist) {
              std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
              g_emb_rpc_settled_queue.push_front(slot);
              g_emb_rpc_settled_len.fetch_add(1, std::memory_order_release);
              continue;
            }
            auto& table = EmbRpcBridgeTable();
            auto it = table.find(slot->id);
            if (it == table.end()) {
              bool mine = false;
              for (GreenCallData* bd : bodies)
                if (bd->gt == slot->gt) {
                  mine = true;
                  break;
                }
              if (!mine) {
                // Another worker's body: hand it back for the owner to drain.
                std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
                g_emb_rpc_settled_queue.push_front(slot);
                g_emb_rpc_settled_len.fetch_add(1, std::memory_order_release);
                continue;
              }
              // My body but no resolver: already delivered or dropped -- free.
              for (GreenCallData* bd : bodies)
                if (bd->gt == slot->gt)
                  bd->pending_bridges.fetch_sub(1, std::memory_order_release);
              delete slot;
              continue;
            }
            std::unique_ptr<GreenEmbRpcBridgeEntry> entry =
                std::move(it->second);
            table.erase(it);
            // Deliver in the body's OWN green ctx: deserialize the wire (the
            // trampoline's exact result-deserialization call) and resolve /
            // reject the green promise the body awaits. The await continuation
            // runs at the PerformCheckpoint below (existing scheduler
            // machinery -- no new park/wait).
            v8::Local<v8::Context> rctx =
                v8::Local<v8::Context>::New(iso, entry->ctx_p);
            v8::Local<v8::Promise::Resolver> res =
                v8::Local<v8::Promise::Resolver>::New(iso, entry->resolver_p);
            {
              v8::Context::Scope cs(rctx);
              if (slot->ok) {
                GreenQueuedMessage qm;
                qm.data.assign(slot->wire.begin(), slot->wire.end());
                qm.shared_array_buffers = std::move(slot->sabs);
                v8::Local<v8::Value> out;
                if (ConduitDeserializeMsg(iso, rctx, qm, &out)) {
                  res->Resolve(rctx, out);
                } else {
                  res->Reject(
                      rctx,
                      v8::Exception::Error(v8::String::NewFromUtf8(
                          iso,
                          "green promise RPC: result deserialization failed",
                          v8::NewStringType::kNormal).ToLocalChecked()));
                }
              } else {
                // Faithful-Error convention of the RPC surface: a plain Error
                // carrying the honest message (the trampoline's error idiom).
                const std::string msg = slot->error.empty()
                                            ? "green promise RPC: embedding "
                                              "promise rejected"
                                            : slot->error;
                res->Reject(
                    rctx,
                    v8::Exception::Error(v8::String::NewFromUtf8(
                        iso, msg.c_str(), v8::NewStringType::kNormal)
                                             .ToLocalChecked()));
              }
            }
            entry->resolver_p.Reset();
            entry->ctx_p.Reset();
            for (GreenCallData* bd : bodies)
              if (bd->gt == slot->gt) {
                bd->pending_bridges.fetch_sub(1, std::memory_order_release);
                break;
              }
            delete slot;
            progressed = true;
          }
        }

        // Batch 5a / B5c: drain THIS worker's per-owner green-call inboxes
        // (emb -> green event marshaling). Publish routes each entry
        // DIRECTLY into its owner's private inbox under that inbox's leaf
        // lock, so each inbox is a per-owner FIFO with NO cross-worker pops,
        // NO requeues and NO possible reordering (the legacy global pop-all +
        // push_front requeue inverted same-owner batches: [A(X), B(Y), C(X)]
        // drained by Y's worker ended [C, A] -- X's 'end' kHandler could
        // overtake X's own earlier 'data' kHandlers and resolve a fetch on a
        // partial buffer). Delivery is owner-local by construction: the
        // inbox key IS the owner gt, so the paired body is the owner --
        // persist entries never land here (publish routes them to the persist
        // inbox) and a foreign-gt entry cannot exist (the registry only
        // holds this drive's partitioned gts; a publish to a deregistered gt
        // frees at source). Same pop-into-local / deliver-outside-the-leaf
        // discipline as the settled-bridge drain above. The handler wrapper
        // Reactivated the owner gt at publish; the park predicate's inbox-len
        // clause is the steal-proof backstop.
        for (auto& pr : my_inboxes) {
          GreenCallData* owner = pr.first;
          std::vector<GreenEmbRpcCallWork*> local;
          {
            std::lock_guard<std::mutex> lk(pr.second->mtx);
            while (!pr.second->q.empty()) {
              local.push_back(pr.second->q.front());
              pr.second->q.pop_front();
              pr.second->len.fetch_sub(1, std::memory_order_release);
            }
          }
          for (GreenEmbRpcCallWork* w : local) {
            if (w->kind == GreenEmbRpcCallWork::kHandler ||
                w->kind == GreenEmbRpcCallWork::kSerializeError) {
              auto& htable = EmbRpcHandlerTable();
              auto hit = htable.find(w->handler_id);
              if (hit == htable.end()) {
                // Dead-id drop: the owner body settled and its settle drop
                // already removed the entry AND decremented
                // pending_green_calls -- no counter move here. Safe by design
                // (H15): the emb wrapper outliving a handler is a void free.
                delete w;
                continue;
              }
              // Invoke in the handler's OWN body ctx (its promise reactions
              // run at the PerformCheckpoint below). Pin g_green_driving_body
              // to the OWNER body for the window: a handler that registers
              // another handler or bridges a Promise attributes to the body
              // that owns it, not the iterating one.
              v8::Isolate* eiso = hit->second->iso;
              auto deliver = [&]() {
                GreenCallData* const prior_drv = g_green_driving_body;
                g_green_driving_body = owner;
                EmbRpcInvokeHandlerWork(w, hit->second.get());
                g_green_driving_body = prior_drv;
              };
              if (eiso != iso) {
                v8::Isolate::Scope extra_iso(eiso);
                v8::HandleScope extra_hs(eiso);
                deliver();
              } else {
                deliver();
              }
            } else {
              // kInstanceClosed / kInstanceError: mark the worker-local cache
              // entry inert (subsequent proxy method calls throw the honest
              // "is closed" error). An unseen id is a no-op.
              auto& cache = EmbRpcInstanceCache();
              auto cit = cache.find(w->instance_id);
              if (cit != cache.end()) cit->second->inert = true;
            }
            delete w;
            progressed = true;
          }
        }

        // Resume continuations now enqueued in THIS body's own queue and run
        // them under the SAME lock. The microtask execution (PerformCheckpoint)
        // below shares isolate-global handle/promise state (GlobalHandles,
        // promise reaction jobs) with the other workers' PerformCheckpoint, so it
        // stays serialized (see the top comment). The per-entry mirror-resync
        // scaffolding was removed earlier because it was obsolete once arming
        // became per-worker (Stage 1) -- but that scaffolding was only ever
        // exercised under this same lock, so removing it does not change the
        // serialization.
        v8::Local<v8::Context> bctx2 =
            v8::Local<v8::Context>::New(iso, d->context_p);
        bctx2->GetMicrotaskQueue()->PerformCheckpoint(iso);
        // The just-enqueued reads are picked up by the libuv thread pool; their
        // completion callbacks (GreenIoComplete) drain on the dedicated pump
        // thread (P1), not here, so this worker never calls uv_run. The reads
        // already have finished+consumed set by the driver's resolve loop above, so
        // the pump's free is race-free. g_green_driving_body stays pinned to this
        // body's descriptor while its continuation runs (see the top comment).
        g_green_driving_body = prior_driving;
        g_emb_rpc_body_ctx = prior_body_ctx;

        // Mark settled once the body promise leaves kPending; its reaction then
        // captured the settle value, and RunTasks resolves the caller Promise.
        if (!d->async_settled && !d->async_promise_p.IsEmpty()) {
          v8::Local<v8::Promise> p =
              v8::Local<v8::Promise>::New(iso, d->async_promise_p);
          if (p->State() != v8::Promise::PromiseState::kPending) {
            d->async_settled = true;
            // Batch 5a settle drop: the body settled -- it can never observe a
            // handler invocation. Drop its handler registrations NOW (the
            // one-shot mirror of the persist settle-capture drop): a queued
            // green-calls entry for a dropped id is a dead-id drop at the next
            // drain (or the RunTasks-level drive-end free). Each drop is the
            // handler's terminal event -> decrement pending_green_calls exactly
            // once (the park predicate's lock-free proxy). Resetting the
            // green Persistents needs no extra scope (the worker's isolate/
            // handle scopes are still live here).
            // B5d one-way unsubscribe: mark the ids dead FIRST (the emb
            // wrapper consults the set before serializing -- a late emit for
            // this body's handler is a void free at the source).
            EmbRpcMarkHandlersDead(d->green_call_handler_ids);
            if (!d->green_call_handler_ids.empty()) {
              auto& htable = EmbRpcHandlerTable();
              for (uint64_t hid : d->green_call_handler_ids) {
                auto it = htable.find(hid);
                if (it != htable.end()) {
                  it->second->fn_p.Reset();
                  it->second->ctx_p.Reset();
                  htable.erase(it);
                  d->pending_green_calls.fetch_sub(
                      1, std::memory_order_release);
                }
              }
              d->green_call_handler_ids.clear();
            }
            // B5d (R9) settle-retire: the body settled -- deregister its gt
            // from the green-call inbox registry and drain its queued entries
            // under the retire fence. From the erase on, a late publish for
            // this gt misses the registry and frees at source (no push, no
            // wake -- the residual dangling-gt class closed at the source);
            // the retire flag fences a publisher that copied the inbox
            // shared_ptr before the erase (it then sees retired under the
            // inbox lock and frees at source instead of waking a settled
            // body's descriptor). Lock discipline: the registry leaf lock is
            // released BEFORE the inbox leaf lock (registry -> inbox is never
            // nested -- the drive-end deregistration pattern). The mutator
            // lock may be held here (per-body iteration scope): leaf mutexes
            // under the mutator follow the FIX1 precedent (no reverse path --
            // publish/teardown never take the mutator lock).
            if (d->gt != nullptr) {
              std::shared_ptr<EmbRpcGreenInbox> ib;
              {
                std::lock_guard<std::mutex> rk(g_emb_rpc_green_inbox_mtx);
                auto it = g_emb_rpc_green_inboxes.find(d->gt);
                if (it != g_emb_rpc_green_inboxes.end()) {
                  ib = std::move(it->second);
                  g_emb_rpc_green_inboxes.erase(it);
                }
              }
              if (ib) {
                std::lock_guard<std::mutex> lk(ib->mtx);
                ib->retired.store(true, std::memory_order_release);
                while (!ib->q.empty()) {
                  delete ib->q.front();
                  ib->q.pop_front();
                  ib->len.fetch_sub(1, std::memory_order_release);
                }
              }
            }
          }
        }
        if (d->async_settled) progressed = true;
      }
      if (all_settled) {
        break;
      }
      if (++idle > max_idle) {
        drive_ok = false;
        break;
      }
      // No read was resolvable and nothing advanced this pass: every remaining
      // body is parked on an in-flight I/O. Cooperatively block each body
      // (stamping kBlocked so the OS core is freed) and park THIS worker until a
      // libuv pool thread reactivates one of them -- replacing the old
      // sleep_for(50us)/max_idle busy-poll that burned a core per parked body.
      // Reactivate fires from GreenIoExecute (after finished.store(true)), so the
      // worker wakes the instant an I/O finishes rather than every 50us.
      if (!progressed) {
        bool any_starved = false;
        for (GreenCallData* d : bodies) {
          if (d->async_settled) continue;
          // A body with no outstanding read cannot be reactivated (nothing will
          // call Reactivate for it); block only bodies parked on real I/O, so a
          // genuinely starved body keeps the idle counter spinning to the safety
          // bound instead of parking on a CV that never fires. A body with an
          // outstanding promise bridge CAN be reactivated (the settle reaction
          // Reactivates its gt), so it joins the blockable set. Batch 5a: a
          // body with outstanding handler registrations can also be
          // reactivated (the green-calls wake Reactivates the owner gt).
          if (d->pending_reads.empty() && d->pending_emb.empty() &&
              d->pending_bridges.load(std::memory_order_acquire) == 0 &&
              d->pending_green_calls.load(std::memory_order_acquire) == 0) {
            any_starved = true;
            continue;
          }
          if (d->gt != nullptr && sched != nullptr)
            sched->BlockGreenThread(d->gt);
        }
        // Park only when every parked body has an outstanding read whose
        // completion will Reactivate it -- otherwise never block and let the
        // idle counter bound the run. Park on a predicate that checks THIS
        // worker's OWN finished reads, not the shared react_queue_: under the
        // single drive scheduler another worker may DrainReactivations and clear
        // this worker's reactivation, stranding it in the predicate wait forever
        // while its own completed read never drains. A read's finished flag is set
        // (before Reactivate) and stays visible to its owner, so this predicate is
        // steal-proof and still frees the core.
        auto park_pred = [&] {
          for (GreenCallData* d : bodies) {
            if (d->async_settled) continue;
            for (auto& rd : d->pending_reads)
              if (rd->finished.load(std::memory_order_acquire)) return true;
            // A bridged emb-Promise may have settled (its reaction set
            // emb_settled + Reactivated); include it so this worker
            // self-wakes even if the Reactivate notify was drained elsewhere.
            for (auto& re : d->pending_emb)
              if (re->emb_settled.load(std::memory_order_acquire)) return true;
            // Batch 4 P1: a settled promise-bridge slot may be queued for one
            // of THIS worker's bodies. The global settled-queue length is the
            // lock-free proxy (the predicate runs under react_mutex_ and must
            // touch only atomics): a worker with outstanding bridges wakes on
            // ANY queued settle, delivers its own slots, and requeues the rest
            // for their owners -- which are awake on the same notify_all and
            // carry pending_bridges > 0 for every queued slot's body, so the
            // churn is bounded and no settle can strand.
            if (g_emb_rpc_settled_len.load(std::memory_order_acquire) > 0) {
              for (GreenCallData* bd : bodies)
                if (bd->pending_bridges.load(std::memory_order_acquire) > 0)
                  return true;
            }
          }
          // Batch 5a / B5c: a green-calls entry queued in one of THIS
          // worker's OWN per-owner inboxes wakes it (direct routing: an
          // entry for a body of this worker is ONLY in that body's inbox;
          // the publish Reactivate is the primary signal, this clause is the
          // steal-proof backstop). Atomics-only under react_mutex_: the
          // worker cached the inbox shared_ptrs at drive start, so this
          // reads plain len atomics -- no registry, no leaf lock.
          for (const auto& pr : my_inboxes)
            if (pr.second->len.load(std::memory_order_acquire) > 0)
              return true;
          return false;
        };
        if (!any_starved && sched != nullptr) {
          sched->WaitForReactivationWithPred(park_pred);
        } else if (any_starved) {
        }
      }
    }
    // B5c: deregister this worker's bodies' gts at drive end (both exits --
    // ALL_SETTLED and stall bail converge here) and free their inboxes'
    // queued entries: they are undeliverable (the body settled or its drive
    // stalled -- no worker will ever drive that body again). From the erase
    // on, a late publish for one of these gts misses the registry and frees
    // at source -- the retired-gt drop, subsumed by the inbox registry. The
    // registry leaf lock is held across plain map erases only and released
    // BEFORE the inbox leaf locks are taken (registry -> inbox is NEVER
    // nested; a racing publisher that copied the shared_ptr keeps the inbox
    // object alive -- B5d: the retire fence below turns its late entry into
    // a free-at-source instead of an orphan leak). No mutator lock is held
    // here (the drive loop's per-iteration scope released it).
    {
      std::vector<std::shared_ptr<EmbRpcGreenInbox>> freed;
      {
        std::lock_guard<std::mutex> rk(g_emb_rpc_green_inbox_mtx);
        for (GreenCallData* d : bodies)
          if (d->gt != nullptr) {
            auto it = g_emb_rpc_green_inboxes.find(d->gt);
            if (it != g_emb_rpc_green_inboxes.end()) {
              freed.push_back(std::move(it->second));
              g_emb_rpc_green_inboxes.erase(it);
            }
          }
      }
      for (auto& ib : freed) {
        std::lock_guard<std::mutex> lk(ib->mtx);
        // B5d (R9) retire fence: a publisher that raced the registry erase
        // above sees retired under this lock and frees at source -- no push
        // into a deregistered body's inbox, no wake of its descriptor.
        ib->retired.store(true, std::memory_order_release);
        while (!ib->q.empty()) {
          delete ib->q.front();
          ib->q.pop_front();
          ib->len.fetch_sub(1, std::memory_order_release);
        }
      }
    }
    // Batch 4 P1 bridge teardown (this worker's drive end): drop every
    // stranded worker-local resolver entry -- a body that settled with a
    // bridge still pending leaves its resolver rooted here; nothing will await
    // it, so reset the green Persistents and drop the entry (the one-shot
    // mirror of the stranded-react discipline). Slots already on the settled
    // queue are freed by the RunTasks-level drain after g_async_drive_active
    // flips false: bridge ids are DEAD after this table teardown, so a late
    // settle that finds no id is dropped there. A never-settling emb promise
    // leaks its slot for the process lifetime -- ACCEPTED, the same class as
    // the legacy pending_emb v1 leak. Runs inside the worker's isolate/handle
    // scopes (still live here), on the thread that owns the Persistents.
    {
      auto& table = EmbRpcBridgeTable();
      for (auto& kv : table) {
        kv.second->resolver_p.Reset();
        kv.second->ctx_p.Reset();
      }
      table.clear();
      // Batch 5a: the same teardown for the B5a worker-local tables -- every
      // green-heap Persistent they root dies HERE (on the owning worker, inside
      // the still-live isolate/handle scopes). Queued one-shot green-call
      // entries were already freed by the inbox deregistration drain above;
      // handler ids and instance ids are DEAD
      // after this teardown, so a late green-calls entry is a dead-id drop and
      // a stale proxy method slot finds no entry (honest throw).
      auto& htable = EmbRpcHandlerTable();
      for (auto& kv : htable) {
        kv.second->fn_p.Reset();
        kv.second->ctx_p.Reset();
      }
      htable.clear();
      auto& icache = EmbRpcInstanceCache();
      for (auto& kv : icache) kv.second->proxy_p.Reset();
      icache.clear();
      auto& mtable = EmbRpcInstanceMethodTable();
      for (auto& kv : mtable) kv.second->name_p.Reset();
      mtable.clear();
    }
    return drive_ok;
  };

  // P1: dedicated libuv pump thread -- emloop ONLY. GreenIOLoop is no longer
  // pumped here: the process-lifetime gloop daemon (EnsureGloopDaemon /
  // GloopDaemonRun) is its single uv_run caller in every mode, which is what
  // keeps a one-shot drive from racing a parked conduit set's main-thread pass
  // over gloop (libuv one-caller-per-loop; the old dual-caller overlap was the
  // prime suspect for the conduit->one-shot interference hang). GreenIoComplete
  // still only records pump_done (release) on the daemon thread -- it touches
  // nothing but the flag, no green-isolate state -- so it stays safe concurrent
  // with the workers' green JS. The owning drive worker is the sole owner of the
  // free: after it Resolves the read it waits on pump_done for the daemon's
  // handoff, then frees buf + GreenIoWork exactly once. Workers keep
  // uv_queue_work (thread-safe) to submit reads, then park until Reactivate.
  // Green require RPC bridge service window: arm BEFORE any worker starts so
  // the first require()/bridged call from a green body finds the service live.
  // The pump never blocks in uv_run (see its loop), so RPC wakes ride
  // g_emb_rpc_pump_cv (EmbRpcRoundTrip notifies after enqueue); no uv_async
  // handles are needed for the synchronous drive. The defensive per-iteration
  // drain covers any enqueue that races the pump's park check. Batch 3: the
  // flag is the UNION of both service contexts, so this arm counts the pump
  // instead of overwriting a live persistent set's detached-mode service.
  g_emb_rpc_pump_running.fetch_add(1, std::memory_order_release);
  EmbRpcRefreshServiceActive();

  std::atomic<bool> pump_stop{false};
  std::thread pump;
  {
    // This pump owns ONLY the embedding main loop. Bridged emb async I/O (e.g.
    // `await fs.writeFile`) submits to uv_default_loop (the same loop the green
    // isolates are registered on, src:AllocateWorkerGreenIsolate/GetGreenIsolate
    // RegisterIsolate(isolate, uv_default_loop())), so its completion +
    // emb-Promise reactions only fire when that loop is drained. gloop (gtRead
    // completions) is drained by the process-lifetime gloop daemon instead --
    // this drive must not be a second uv_run caller (libuv one-caller-per-loop).
    // Drive workers never call uv_run (they only uv_queue_work, thread-safe).
    uv_loop_t* emloop = uv_default_loop();
    pump = std::thread([emloop, emb, &pump_stop]() {
      while (!pump_stop.load(std::memory_order_acquire)) {
        // The embedding main loop (uv_default_loop) hosts Node's main Environment,
        // whose immediate-check callback (Environment::CheckImmediate, env.cc) is
        // always registered (env.cc:1107) and unconditionally enters Node's realm
        // (env.cc:1587 -> env->context() -> principal_realm() -> Context::Enter())
        // on every pump tick to drain setImmediate/process.emit immediates. That
        // realm access needs a valid i::Isolate::Current(); the pump thread has none
        // unless we scope the embedding isolate here. Without it the check callback
        // dereferences a null isolate (Isolate::thread_local_top(this=NULL)) and
        // SIGSEGVs -- the deterministic crash on pure-compute async bodies under
        // GT_ASYNC_WORKER_ISOLATES (micro_ok.js). Hold the scope around the uv_run
        // call so the pump is the sole, correctly-attributed owner of the embedding
        // loop it drains; the emb PerformCheckpoint below is therefore also
        // attribution-safe.
        v8::Isolate::Scope emb_scope(emb);
        // UV_RUN_NOWAIT, NEVER UV_RUN_DEFAULT: a blocking uv_run(emloop) only
        // returns once the loop's active-handle count drains to zero -- and a
        // live conduit endpoint keeps a REF'd uv_async arm on uv_default_loop
        // for its whole (potentially unbounded) lifetime by design. The first
        // one-shot drive after any open conduit endpoint would then wedge in
        // this uv_run forever: main blocks on pump.join(), the caller promise
        // never settles (the conduit->one-shot interference hang, root-caused
        // 2026-12 via plans/conduit-pump-worker-unification-plan.md). NOWAIT
        // drains pending emb events without blocking; the timed park at the
        // bottom of the iteration bounds idle CPU instead. Bridged emb-I/O
        // completion latency becomes <= the park bound (1ms) -- immaterial
        // next to the I/O itself.
        uv_run(emloop, UV_RUN_NOWAIT);   // emb async I/O + emb-Promise reactions
        // RPC drain: covers any enqueue that raced the pump's park check below
        // (and keeps latency at one iteration while the queue stays non-empty,
        // since the park predicate skips waiting on len>0). The queue is
        // mutex-protected, so service calls cannot double-process a request.
        // B5c ORDERING: service MUST run BEFORE the tick drain below. A
        // service call that destroys an emb stream (ClientRequest.destroy(err)
        // -> socket.destroy(err)) queues emitErrorCloseNT through
        // process.nextTick and schedules the socket handle close; if the tick
        // drain already ran this iteration, the NEXT uv_run fires the close
        // callback first (socket 'close' -> ClientRequest 'socket hang up')
        // before the queued 'error' tick — inverting Node's faithful
        // error-before-close order (the D-facet root cause). Draining the tick
        // queue right after service restores it: the destroy's error/close
        // ticks run before any handle-close callback of the next uv_run.
        if (g_emb_rpc_service_active.load(std::memory_order_acquire))
          EmbRpcServiceQueue(emb);
        // B5b: drain Node's process.nextTick queue on emb. Stream-shaped emb
        // operations (zlib.gzip, fs streams) advance their continuation hops
        // through process.nextTick, but Node drains that queue only from
        // processTimers (the per-Environment timer handle -- fires solely for
        // scheduled timers) and processImmediate (the check handle -- only
        // while setImmediates are pending). A stream that schedules only
        // nextTicks triggers neither, so without this drain it never
        // progresses on the pump (fs's single-uv-work callback path calls the
        // cb directly via MakeCallback and is unaffected). process._tickCallback
        // IS runNextTicks (node bootstrap), which loops the queue until empty.
        if (emb != nullptr && !g_green_emb_ctx_p.IsEmpty()) {
          v8::HandleScope nt_hs(emb);
          v8::Local<v8::Context> nt_ctx =
              v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
          v8::Context::Scope nt_cs(nt_ctx);
          // B5d (R10): guarded drain -- a throwing tick escapes
          // runNextTicks uncaught; the helper captures + reports + clears
          // it (the remaining ticks stay queued for the next iteration).
          EmbRpcInvokeTickCallbackSafely(emb, nt_ctx, "pump");
        }
        // Drain emb microtasks queued by the loop tick above so a bridged emb
        // Promise reaction (GreenEmbPromiseReaction) fires immediately (it
        // Reactivates the owning drive worker). The emb isolate scope above already
        // makes CurrentIsolate valid, so the per-thread-thread-local PerformCheckpoint
        // below works on the pump thread (Node's embedding-thread ThreadLocalEnvironment
        // is not required). Guarded: no emb work to do unless a loader was captured.
        if (emb != nullptr && !g_green_emb_loader_p.IsEmpty()) {
          v8::HandleScope hs(emb);
          v8::Local<v8::Context> emb_ctx =
              v8::Local<v8::Context>::New(emb, g_green_emb_ctx_p);
          v8::Context::Scope ecs(emb_ctx);
          emb_ctx->GetMicrotaskQueue()->PerformCheckpoint(emb);
        }
        // Timed park: wake immediately on a new RPC (EmbRpcRoundTrip's
        // notify) or on pump_stop; otherwise re-tick after 1ms. Never blocks
        // on the loops themselves -- that is the whole point of this pump.
        {
          std::unique_lock<std::mutex> lk(g_emb_rpc_pump_mtx);
          if (!pump_stop.load(std::memory_order_acquire) &&
              g_emb_rpc_queue_len.load(std::memory_order_acquire) == 0) {
            g_emb_rpc_pump_cv.wait_for(lk, std::chrono::milliseconds(1), [&] {
              return pump_stop.load(std::memory_order_acquire) ||
                     g_emb_rpc_queue_len.load(std::memory_order_acquire) > 0;
            });
          }
        }
      }
    });
  }

  for (int i = 0; i < static_cast<int>(partitions.size()); i++)
    workers.emplace_back(run_partition, std::move(partitions[i]));
  for (std::thread& w : workers) w.join();

  // Release the pump cleanly: it stops between iterations (never inside a
  // blocking uv_run -- see the NOWAIT comment above), so the stop flag + cv
  // notify retire it promptly. gloop completion handoff belongs to the daemon
  // (sole uv_run caller) and needs no drive-scoped teardown. No uv_stop
  // anywhere (it would discard a pending free instead of running it).
  pump_stop.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(g_emb_rpc_pump_mtx);
  }
  g_emb_rpc_pump_cv.notify_all();
  if (pump.joinable()) pump.join();

  // Pump service window closed. Every drive worker joined, so no one-shot RPC
  // can still be in flight; a live persistent set keeps the service flag armed
  // for its own detached-mode service (Batch 3), otherwise a stray require()
  // from here on takes the legacy fallback like any other non-drive caller.
  g_emb_rpc_pump_running.fetch_sub(1, std::memory_order_release);
  EmbRpcRefreshServiceActive();

  return true;
}

// Build the GreenCallData for an async body and run it on the embedding isolate.
// The caller-facing Promise is recovered from data->caller_resolver_p at result
// time. An async function never throws or returns a non-promise, so a failed or
// non-promise Call here means a non-async Function slipped past GTIsAsyncFunction;
// we bridge a rejected caller Promise with a clear TypeError instead of leaving
// the caller with a hanging promise.
static GreenCallData* SetupAndRunAsyncBody(Isolate* emb, Local<Context> ctx,
                                           Local<Function> fn, Local<Array> task) {
  GreenCallData* data = new GreenCallData();
  data->awaiting = true;
  data->isolate = emb;
  data->fn_isolate = emb;
  data->context_p.Reset(emb, ctx);
  data->fn_p.Reset(emb, fn);
  const uint32_t argc = task->Length();
  for (uint32_t a = 1; a < argc; a++) {
    data->args_p.push_back(
        std::make_unique<Persistent<Value>>(emb, task->Get(ctx, a).ToLocalChecked()));
  }
  Local<Function> body_fn = Local<Function>::New(emb, data->fn_p);
  std::vector<Local<Value>> argv;
  argv.reserve(data->args_p.size());
  for (auto& arg : data->args_p) argv.push_back(Local<Value>::New(emb, *arg));
  Local<Value> body_out;
  if (!body_fn->Call(ctx, ctx->Global(), argv.size(), argv.data()).ToLocal(&body_out) ||
      !body_out->IsPromise()) {
    Local<Promise::Resolver> resolver = Promise::Resolver::New(ctx).ToLocalChecked();
    data->caller_resolver_p.Reset(emb, resolver);
    data->caller_ctx_p.Reset(emb, ctx);
    Local<Value> ty = v8::Exception::TypeError(
        String::NewFromUtf8(emb,
            "green_threads body must be an async function",
            v8::NewStringType::kNormal).ToLocalChecked());
    Local<Context> rctx = Local<Context>::New(emb, data->caller_ctx_p);
    Local<Promise::Resolver>::New(emb, data->caller_resolver_p)->Reject(rctx, ty);
    return data;
  }
  // Chain fulfill/reject reactions onto the body promise so its settled
  // value/reason resolves/rejects the caller resolver on the embedding isolate.
  Local<Promise::Resolver> resolver = Promise::Resolver::New(ctx).ToLocalChecked();
  data->caller_resolver_p.Reset(emb, resolver);
  data->caller_ctx_p.Reset(emb, ctx);
  Local<Value> ext = v8::External::New(emb, data);
  Local<Function> fulfill =
      Function::New(ctx, GreenAsyncResolveFulfilled, ext).ToLocalChecked();
  Local<Function> reject =
      Function::New(ctx, GreenAsyncResolveRejected, ext).ToLocalChecked();
  (void)Local<Promise>::Cast(body_out)
      ->Then(ctx, fulfill, reject)
      .ToLocalChecked();
  return data;
}

// True when `fn`'s own closure scope actually references a bridled module -- an
// OBJECT or ARRAY whose members are native/function-bearing (the `os`/`path`/
// `crypto`/`fs` namespaces, the `green_threads` binding, a captured Node module,
// ...). Such a value's members live on the embedding isolate and cannot be copied
// into a green realm: a green-async body that captures one would resolve the free
// variable against the fresh green realm, whose native-context root is null, so
// ANY property/method access (os.pid, fs.writeFile, crypto.randomBytes) FATALs
// with GetRootForNonJSReceiver. The fix (per the doc block above this section) is
// to run those bodies on the embedding realm where the modules have valid native
// contexts. A bare captured function (is_fn: re-parsed into fresh green code) and
// a bare primitive captured value (is_fn=false plain lift) are BOTH green-safe, so
// only the object/array-with-function-members case flags the embedding realm.
//
// The fork FLATTENS nested functions, so the body's closure context is the
// enclosing module scope -- which would over-capture unreferenced `os`/`fs`/`g`
// (a gtRead-only body would inherit them and be wrongly routed). Rather than walk
// scope info, the body's own SOURCE is used as the ground-truth for what it
// actually references: only a bridled module used with member/index access (or
// via `require('os')`) forces routing. Route async bodies that genuinely reference
// a bridled Node core module
// (os/path/crypto/fs/assert) to the embedding realm, where those modules have
// valid native contexts. Pure-compute async bodies stay green for parallel
// drive. Per-body detection (compile-free scope info, accounting for the fork
// flatten + lazy bodies) lives in DetectEmbeddingRealm (green_threads_gc.cc).
static bool BodyNeedsEmbeddingRealm(Isolate* emb, Local<Context> ctx,
                                    Local<Function> fn) {
  // Lever-1 opt-in: GT_FORCE_GREEN_REQUIRE routes require-ing bodies to the
  // GREEN realm, where the RPC bridge (GreenBridgeRequireRpc) services
  // require()/bridged calls through the pump thread instead of entering emb
  // from the drive worker. The default (emb-realm routing) stays until
  // promise-result bridging lands; flipping it is a later phase.
  //
  // v1 limits of the forced-green combo (unsupported, documented):
  //   - The RPC surface is VALUE-COPY only: live embedding objects (streams,
  //     `res`, sockets) cannot cross to the green body meaningfully -- they
  //     arrive as property snapshots (cyclic refs flattened by the GreenCapture
  //     cycle fix), and green functions passed as call args throw
  //     "args not cloneable". gt_parallel_proxy.js (bodies write a live `res`)
  //     is an emb-routing harness: running it with the hatch hits its watchdog,
  //     by design. Acceptance runs WITHOUT the hatch (shipping configuration);
  //     the RPC gate self-skips there.
  //   - Promise-returning methods surface the v1 honest RPC error (T6 of
  //     gt_green_require_bridge.js), not a bridged await.
  if (getenv("GT_FORCE_GREEN_REQUIRE") != nullptr) return false;
  return DetectEmbeddingRealm(emb, fn);
}

// Green scheduler entry point: drives a single green thread's JavaScript body.
//
// @param isolate The V8 internal isolate the green thread was created with.
// @param arg Pointer to the GreenThread the scheduler is currently running.
//
// Runs the body on the first iteration and records its return value, then marks
// the green thread complete. Later iterations are no-ops because the body has
// already finished. If the body throws, the exception is left pending on the
// isolate; because Model A drives entries recursively (no setjmp/longjmp), that
// pending exception propagates up through RunGreenThread and ScheduleLoop to the
// JS caller when RunTasks returns. This stripped V8 exposes no way to read the
// pending exception back, so we do not try to capture a distinct object.
void GreenJSEntry(vi::Isolate* vi_isolate, void* arg) {
  (void)vi_isolate;  // V8 API work below uses the captured public isolate.
  vi::GreenThread* gt = static_cast<vi::GreenThread*>(arg);
  auto it = g_gt_registry.find(gt);
  if (it == g_gt_registry.end()) return;
  GreenCallData* data = it->second;

  // Phase machine: iteration 1 runs the body; anything else has already run.
  // In the recursive Model A, ScheduleLoop calls RunGreenThread once per GT and
  // Yield() drives the rest via recursion, so the body always runs at iter 1.
  // CurrentGreenThread() is already set to this GT by the caller before entry.
  // Phase gate: run the body exactly once. iteration_count_ is non-atomic and
  // torn under concurrent multi-worker drive (root cause of the SIGSEGV), so it
  // can no longer be the gate. Claim the body atomically instead so exactly one
  // draw runs it and every concurrent duplicate draw simply skips. A genuinely
  // re-driven (phase-2 / yield) draw now skips on the claim, which is identical
  // observable behavior, race-free. GreenThread::claim_body() performs the CAS,
  // so GreenJSEntry needs no access to the private body_claimed_ member.
  if (!gt->claim_body()) {
    return;   // another worker already owns this body's execution
  }

  // Multiple OS workers drive bodies concurrently inside ONE shared green heap.
  // Per-worker scope state (handle-scope phase) is what makes overlap correct:
  //   - the live handle cursor + handle blocks live in THIS worker's
  //     HandleScopeImplementer (per-OS-thread, allocated in
  //     FindOrAllocatePerThreadDataForThisThread under green_thread_mode_),
  //   - entered_contexts_ is a member of that same per-worker impl, and both
  //     Context::Enter and Context::Exit route through the per-worker
  //     handle_scope_implementer() accessor under the opt-in flag held true for
  //     the whole dispatch window (see RunTasks / M2Probe); set_context() sets
  //     the per-worker ThreadLocalTop::context_ via x25.
  // Because entered-context / cursor / set_context are per-worker, two workers
  // can now Enter/Exit their own contexts without the "Cannot exit
  // non-entered context" abort that hit the old shared per-isolate impl.
  // (Verified: the disjoint test runs 4 concurrent workers with the serializer
  // released and is clean -- the parallel form of Stage-2-1 root routing.)
  //
  // What STILL serializes the body (so GreenThreadCowSharedWriterScope guards
  // the whole body here):
  //   1. Isolate activation + JS-invoke permission: the v8::Isolate::Scope below
  //      activates THIS green isolate on every OS worker at once, and
  //      JS-invoke permission is an isolate-level flag -- concurrent
  //      activation/invoke trips "Invoke in DisallowJavascriptExecutionScope"
  //      (SIGABRT) and torn state (SIGSEGV). Isolate::Activate/Deactivate and
  //      the invoke-disallow flag are not yet per-worker.
  //   2. Shared compilation state: map tiering, feedback vectors, and the
  //      JSDispatchTable are process-global and mutated by concurrent bodies
  //      (e.g. Runtime_CompileOptimizedOSRFromMaglev OSR). Narrowing the writer
  //      scope to these ops instead of the whole body is the follow-up.
  // Releasing this scope is Stage 3, gated on (1) made per-worker and (2) the
  // narrow compilation-state guard kept.
  vi::GreenThreadCowSharedWriterScope shared_writer_scope;

  // Enter the green thread's own isolate so its body runs on that heap.
  // The pool drives bodies on real OS workers, so absent this the current
  // isolate would be whichever worker last entered it; GreenJSEntry must
  // switch to data->isolate (the green isolate in shared-heap mode) for the
  // whole body execution. Constructed before the HandleScope so it is the last
  // to go, restoring the embedding isolate once the body has fully returned.
  v8::Isolate::Scope isolate_scope(data->isolate);
  HandleScope scope(data->isolate);
  Local<Context> ctx = Local<Context>::New(data->isolate, data->context_p);
  Context::Scope context_scope(ctx);

  // fn_p lives on fn_isolate, which is the same isolate as data->isolate in
  // every current mode (green in shared-heap / M2 modes, embedding otherwise),
  // so recovering it here is equivalent to reading it on data->isolate; the
  // field documents ownership and future-proofs a split ownership.
  Local<Function> fn = Local<Function>::New(data->fn_isolate, data->fn_p);
  Local<Value> recv = ctx->Global();
  std::vector<Local<Value>> argv;
  argv.reserve(data->args_p.size());
  for (auto& arg : data->args_p) {
    argv.push_back(Local<Value>::New(data->isolate, *arg));
  }

  Local<Value> out;
  v8::TryCatch body_tc(data->isolate);
  const bool was_in_body = g_in_green_body;
  g_in_green_body = true;
  const bool called = fn->Call(ctx, recv, argv.size(), argv.data()).ToLocal(&out);
  g_in_green_body = was_in_body;
  if (!called) {
    // The body threw: TryCatch has already captured the exception and its
    // message. Root it in exc_p (on the executing isolate) while the TryCatch
    // is still in scope, then let it return. Its Exit() restores the isolate's
    // pending exception to what it was before the body ran -- null for a clean
    // task -- which clears the leak the previous code left: a sibling task on
    // the shared green heap would otherwise inherit this exception, and the
    // isolate would report it as "Uncaught" (caught exceptions are not reported
    // unless SetVerbose(true)).
    if (!body_tc.Exception().IsEmpty()) {
      data->exc_p.Reset(data->isolate, body_tc.Exception());
      // An Error carries `name` on its prototype and `message` as a
      // non-enumerable own prop. The structured copy (no prototype, dropped
      // attributes) cannot move those faithfully, so capture the RESOLVED
      // values here -- while the real object still has its prototype -- and
      // rebuild the exact error class on the embedding isolate in RunTasks.
      // Non-array Error-like objects only; arrays/primitives copy through
      // exc_p as before.
      Local<Value> exc = body_tc.Exception();
      if (exc->IsObject() && !exc->IsArray()) {
        Local<String> name_key =
            String::NewFromUtf8(data->isolate, "name",
                                v8::NewStringType::kNormal)
                .ToLocalChecked();
        Local<Value> name_v;
        if (Local<Object>::Cast(exc)
                ->Get(ctx, name_key)
                .ToLocal(&name_v) &&
            name_v->IsString()) {
          String::Utf8Value nv(data->isolate, name_v);
          data->exc_name.assign(*nv, nv.length());
          Local<String> msg_key =
              String::NewFromUtf8(data->isolate, "message",
                                  v8::NewStringType::kNormal)
                  .ToLocalChecked();
          Local<Value> msg_v;
          if (Local<Object>::Cast(exc)
                  ->Get(ctx, msg_key)
                  .ToLocal(&msg_v) &&
              msg_v->IsString()) {
            String::Utf8Value mv(data->isolate, msg_v);
            data->exc_msg.assign(*mv, mv.length());
            data->exc_is_error = true;
          }
        }
      }
    }
    data->threw = true;
    gt->set_state(vi::GreenThreadState::kComplete);
    return;
  }
   if (out->IsPromise()) {
     data->threw = true;
     data->exc_is_error = true;
     data->exc_name = "TypeError";
     data->exc_msg = "green_threads body that awaits must be an async function";
     gt->set_state(vi::GreenThreadState::kComplete);
     return;
   }
   data->result_p.Reset(data->isolate, out);
   gt->set_state(vi::GreenThreadState::kComplete);
}

// Throws a TypeError and returns from the binding.
void ThrowTypeError(const Isolate* isolate, const char* message) {
  HandleScope scope(const_cast<Isolate*>(isolate));
  Local<Value> exception = v8::Exception::TypeError(String::NewFromUtf8(
      const_cast<Isolate*>(isolate), message,
      v8::NewStringType::kNormal).ToLocalChecked());
  const_cast<Isolate*>(isolate)->ThrowException(exception);
}

// Builds a green thread that runs a JavaScript body.
//
// Model A drives entries recursively on the embedding thread and never
// switches to the per-thread stack, so unlike v8's GreenScheduler::CreateThread
// we do not mmap a stack here -- only the descriptor, the entry point, and the
// COW view need setting up. See green-thread-hello-world.cc for the same shape.
//
// `Initialize` allocates the per-GT ref table, records the thread as its owner,
// marks COW on, and increments the active-thread count. The write barrier gates
// on that count, so this is what makes copy-on-write actually fire.
// `GreenThreadCow::Teardown` (called per thread after scheduling) balances it.
vi::GreenThread* CreateGreenThread(vi::Isolate* isolate) {
  vi::GreenThread* gt = new vi::GreenThread(isolate);
  gt->set_pc_raw(reinterpret_cast<Address>(&GreenJSEntry));
  gt->set_state(vi::GreenThreadState::kRunnable);
  vi::GreenThreadCow::Initialize(gt);
  return gt;
}

// Scheduler bound to the OS thread running a pool worker. Read by Yield() to
// drive that worker's recursive interleave. Null outside a pool worker (so
// yield() from the embedding thread is a no-op, matching the pre-pool contract).
static thread_local vi::GreenScheduler* g_current_pool_scheduler = nullptr;

// Real-OS-thread worker pool. Each worker owns its own GreenScheduler (per
// worker global runqueue + processor), so bodies are pinned to a worker and
// the recursive interleave that implements yield() never crosses an OS-thread
// boundary -- a body's continuation lives on the stack of the worker that
// started it. Bodies are distributed round-robin; a body that never yields runs
// straight through, so N workers give N-way parallelism for independent bodies.
class GreenThreadPool {
 public:
  void Run(std::vector<vi::GreenThread*> gts, vi::Isolate* vi_isolate_for_gt,
           int num_workers);
 private:
  static void WorkerEntry(GreenThreadPool* self, int worker_id);

  std::vector<std::unique_ptr<vi::GreenScheduler>> schedulers_;
  std::vector<std::thread> workers_;
};

void GreenThreadPool::WorkerEntry(GreenThreadPool* self, int worker_id) {
  // Hazard-5 guard: this worker only ever runs sync-pool bodies while main is
  // blocked in pool.Run -- no RPC servicer exists (the detached cb needs the
  // loop, the pump is not armed). Mark the thread so require()/bridged calls
  // fail honestly even while a persistent set is live (the RPC path would
  // hang; legacy emb entry from a green-armed worker FATALs); see
  // g_green_no_rpc_servicer_thread.
  g_green_no_rpc_servicer_thread = true;
  vi::GreenScheduler* sched = self->schedulers_[worker_id].get();
  // Serialized guards (CoW writer scope, one body at a time) never set
  // ParallelBodyDispatchActive, so no scope is held here and the shared-global
  // slot is exactly what the CoW machinery relies on -- that path stays
  // byte-for-byte the pre-pool behavior.
  // Serialized guards (CoW writer scope, one body at a time) never set
  // ParallelBodyDispatchActive, so no scope is held here and the shared-global
  // slot is exactly what the CoW machinery relies on -- that path stays
  // byte-for-byte the pre-pool behavior.
  const bool hold_scope = vi::GreenThreadCow::ParallelBodyDispatchActive();
  g_current_pool_scheduler = sched;
  if (hold_scope && g_green_isolate != nullptr) {
    v8::Isolate::Scope iso_scope(g_green_isolate);
    sched->ScheduleLoop();
  } else {
    sched->ScheduleLoop();
  }
  g_current_pool_scheduler = nullptr;
}

void GreenThreadPool::Run(std::vector<vi::GreenThread*> gts,
                          vi::Isolate* vi_isolate_for_gt, int num_workers) {
  if (num_workers < 1) num_workers = 1;
  if (static_cast<int>(gts.size()) < num_workers)
    num_workers = static_cast<int>(gts.size());

  // One GreenScheduler per worker, each initialized to a single processor.
  schedulers_.reserve(num_workers);
  for (int i = 0; i < num_workers; i++) {
    schedulers_.push_back(std::make_unique<vi::GreenScheduler>(vi_isolate_for_gt));
    schedulers_.back()->Initialize(1);
  }

  // Round-robin partition: body i runs on worker (i % num_workers).
  for (uint32_t i = 0; i < gts.size(); i++) {
    schedulers_[i % num_workers]->EnqueueGlobal(gts[i]);
  }

  for (int i = 0; i < num_workers; i++)
    workers_.emplace_back(&GreenThreadPool::WorkerEntry, this, i);
  for (std::thread& w : workers_) w.join();

  for (auto& s : schedulers_) s->Shutdown();
}

// Shared core: schedule every task in `tasks` ([[fn, ...args]]) and run all of
// their green threads to completion. Returns the per-task results array.
//
// If a body throws, its exception is left pending on the isolate and *threw_out
// is set so the caller avoids returning a value and lets that exception surface.
// A malformed `tasks` argument throws before any green thread is scheduled.
Local<Array> RunTasks(Isolate* isolate, Local<Context> ctx, Local<Array> tasks,
                      bool* threw_out) {
  EscapableHandleScope scope(isolate);
  const uint32_t n = tasks->Length();
  *threw_out = false;

  vi::Isolate* vi_isolate = reinterpret_cast<vi::Isolate*>(isolate);

  // In shared-heap mode the green threads, their COW clones, and their run
  // state all live on the dedicated green isolate; vi_isolate_for_gt is the
  // one handed to CreateGreenThread (its COW clones onto that isolate's heap,
  // which is what keeps green bodies off the embedding heap). green_isolate_ret
  // is the public green isolate, used to copy results back out.
  vi::Isolate* vi_isolate_for_gt = vi_isolate;
  Isolate* green_isolate_ret = isolate;

  // Phase 1: validate every task before allocating any per-thread state, so a
  // malformed task aborts the whole call without leaving allocations behind.
  // Task bodies and their argument arrays are remembered here and reused in
  // Phase 2, avoiding a second lookup and re-narrowing.
  std::vector<Local<Function>> fns;
  std::vector<Local<Array>> task_arrays;
  fns.reserve(n);
  task_arrays.reserve(n);
  for (uint32_t i = 0; i < n; i++) {
    Local<Value> item;
    if (!tasks->Get(ctx, i).ToLocal(&item) || !item->IsArray()) {
      *threw_out = true;
      ThrowTypeError(isolate, "green_threads.spawnAll(tasks): "
                                   "each task must be an array [fn, ...args]");
      return scope.Escape(Array::New(isolate, 0));
    }
    Local<Array> task = Local<Array>::Cast(item);
    // Narrowing Value -> Function needs As<S>() here: this stripped V8's
    // ToLocal() performs same-type assignment only and cannot assign a
    // Local<Value> into a Local<Function>*.
    Local<Function> fn;
    if (!task->Get(ctx, 0).As<Function>().ToLocal(&fn) || !fn->IsFunction()) {
      *threw_out = true;
      ThrowTypeError(isolate, "green_threads.spawnAll(tasks): "
                                   "task[0] must be a function");
      return scope.Escape(Array::New(isolate, 0));
    }
    fns.push_back(fn);
    task_arrays.push_back(task);
  }

  // Phase 2: allocate per-thread state for the now-known-valid tasks. datas[i]
  // maps to task i so the results array keeps task order. In shared-heap mode a
  // green async body runs GREEN on the green isolate (Option C) -- its control
  // flow stays green and `await` parks it cooperatively -- so it is set up by
  // SetupAndRunGreenAsyncBody and driven by the async drive loop; a sync body
  // also runs green here for parallelism. In serial mode there is no green
  // isolate, so an async body runs on the embedding isolate (SetupAndRunAsyncBody)
  // where Node's async bindings live.
  //
  // Handle-scope window handshake (Batch 3 fix) -- opened BEFORE any green-heap
  // work below, not just before the routing flag. Two hazards share one fix:
  //   1. SetIsolateHandleScopePerWorker is a per-ISOLATE flag, but the
  //      process-lifetime persistent-drive worker also runs green JS on this
  //      same shared green isolate (Batch 2). A pass -- or a microtask it
  //      resumes, e.g. an RPC-result deserialization -- creating a handle
  //      while a window holds the flag ON gets routed to that worker's OWN PTD
  //      HandleScopeImplementer, which is sealed unless a HandleScope was
  //      opened on that same routing -> the "Cannot create a handle without a
  //      HandleScope" ApiCheck FATAL (the deterministic conduit-gate abort).
  //   2. The setup below (CoW clones, body setup, warm primes) and the result
  //      copy-back write the green heap with no mutator lock of their own -- a
  //      concurrent persistent pass would race those writes (torn-state SEGV).
  //      PersistDrive already serializes its setup against passes with the
  //      mutator lock; the window deferral gives RunTasks/M2Probe the same
  //      exclusivity.
  // So: mark the window open and drain registered persistent passes (servicing
  // any RPC one blocks on -- main is the only thread that can own emb here)
  // BEFORE setup, flip the flag ON only around the concurrent fan-out, and keep
  // passes deferred until the end of this call (the copy-back + teardown
  // allocate on the green heap single-threadedly -- the CAS bump pointer is
  // disarmed at the flag-OFF point). No early return exists between here and
  // the close at the end of the function. See GreenHandleWindowOpen for the
  // full deadlock analysis.
  GreenHandleWindowOpen(isolate);
  std::vector<GreenCallData*> datas(n);
  const bool shared_heap = GreenHeapEnabled();
  // Whether any task is a sync body. The green isolate and the always-allocation
  // (GC-free) window are only meaningful when a sync body will run on it; an
  // all-async dispatch runs purely on the embedding isolate and must not touch
  // the green heap or arm always-allocation on the embedding isolate.
  bool has_sync = false;
  bool has_async = false;
  for (uint32_t i = 0; i < n; i++) {
    if (GTIsAsyncFunction(isolate, fns[i]))
      has_async = true;
    else
      has_sync = true;
  }
  if (shared_heap) {
    // Create the green isolate + context when a sync body OR an async body
    // needs it. An async body runs green (Option C) and needs the green context
    // -- which hosts the gtRead I/O bridge global -- and its heap; a body that
    // is purely async still routes onto the green isolate. Sync bodies and
    // their argument copies each root their outputs in a Persistent, so nothing
    // dangles across the isolate switch.
    if (has_sync || has_async) {
      green_isolate_ret = GetGreenIsolate(isolate);
      vi_isolate_for_gt = reinterpret_cast<vi::Isolate*>(green_isolate_ret);
      // Arm the GC-free (AlwaysAllocate) window BEFORE any green-heap context
      // allocation. SetupAndRunGreenAsyncBody below (and EnsureGreenContext) call
      // Context::New(green), which runs the Genesis bootstrapper and allocates
      // Maps/functions; with GC enabled a collection could reclaim a bootstrap
      // Map still referenced mid-bootstrapping -> SIGSEGV in
      // JSObject::MigrateToMap (observed: deterministic once the green heap has
      // grown across several spawnAll rounds). Sync-body setup runs here too, so
      // the window must cover all of it. Released at the existing Leave site.
      node::GreenEnterAlwaysAllocation(green_isolate_ret);
      // Ensure the green context lives in the durable persistent g_green_ctx
      // (creating it + lifting embedding globals on first use).
      EnsureGreenContext(isolate, ctx);
      // Stage 1 per-worker isolates (GT_ASYNC_WORKER_ISOLATES): create N isolated
      // green isolates, each armed with its own GC-free window + MainContext.
      // Returns 0 when the flag is unset, leaving the shared-green baseline path.
      EnsureWorkerIsolates(isolate, ctx, static_cast<int>(n));
    }

    // The shared green-async drive reactivates bodies through this scheduler.
    // It must exist before any SetupAndRunGreenAsyncBody runs -- a body's first
    // gtRead is submitted during setup and binds this scheduler as its Reactivate
    // target. Live for the whole RunTasks; destroyed once the drive completes.
    g_async_drive_scheduler = new vi::GreenScheduler(vi_isolate_for_gt);

    // FIX A (eager embedding-loader capture): capture ONE working embedding
    // loader from the EMBEDDING realm (isolate+ctx are the embedding realm here,
    // where `process.mainModule.require` exists) up front. The green `require`
    // bridge (GreenBridgeRequire) and GreenEmbWrapValue read this on every call,
    // so a body that bridges `require('os'|'fs'|'path'|'crypto')` always finds a
    // working loader. This is the ONLY capture site -- GreenBridgeRequire no
    // longer falls back to the (process-less) green realm (FIX A, step 2).
    GreenCaptureEmbLoader(isolate, ctx);

    GreenValueCopier args_copier;
    args_copier.src = isolate;
    args_copier.dst = green_isolate_ret;
    for (uint32_t i = 0; i < n; i++) {
      if (GTIsAsyncFunction(isolate, fns[i])) {
        // Async body: if it captures a bridled embedding module (os/path/crypto/
        // fs/...), the fresh green realm's native-context root is null and ANY
        // property/method access on that module FATALs (GetRootForNonJSReceiver).
        // Run THOSE bodies on the embedding realm (SetupAndRunAsyncBody), where
        // the modules are real -- fs.writeFile, crypto.randomBytes, etc. work
        // there. Pure-compute async bodies (no bridled closure) stay green for
        // parallel drive on the green isolate.
        if (BodyNeedsEmbeddingRealm(isolate, ctx, fns[i])) {
          datas[i] = SetupAndRunAsyncBody(isolate, ctx, fns[i], task_arrays[i]);
          continue;
        }
        // Async body runs GREEN on the green isolate (Option C): its control
        // flow stays green and `await` parks it cooperatively; the async drive
        // loop below resumes it. Arguments are copied green (like sync bodies)
        // so the body touches only the green heap.
        // Stage 1 per-worker isolates: with GT_ASYNC_WORKER_ISOLATES, round-robin
        // body i onto its owning worker isolate so the drive loop processes each
        // isolate's bodies in one partition (see DriveGreenAsyncBodiesParallel).
        // Without the flag, g_worker_isolate_count == 0 and bodies run on the
        // shared green isolate (baseline).
        Isolate* body_green = green_isolate_ret;
        if (g_worker_isolate_count > 0) {
          int idx = static_cast<int>(i) % g_worker_isolate_count;
          body_green =
              g_worker_isolates[idx < 0 ? idx + g_worker_isolate_count : idx];
        }
        datas[i] = SetupAndRunGreenAsyncBody(isolate, ctx, body_green,
                                             fns[i], task_arrays[i],
                                             g_async_drive_scheduler);
        continue;
      }
      // A green body: relocate the embedding Function onto the green isolate
      // (kept rooted on the embedding isolate so its captured closure survives)
      // and copy its arguments so bodies mutate private copies and the shared
      // `parent` in the harness is never corrupted. COW clones land on the
      // green heap too.
      Local<Array> task = task_arrays[i];
      GreenCallData* data = new GreenCallData();
      data->isolate = green_isolate_ret;
      // context_p is rooted from the durable persistent g_green_ctx -- no green
      // handle scope is needed.
      data->context_p.Reset(green_isolate_ret, g_green_ctx);
      // RelocateFunction returns a durable Persistent rooted inside itself, so
      // no caller handle scope is needed; Reset copies that handle into
      // data->fn_p. fn_isolate is green, so GreenJSEntry recovers the handle on
      // the green isolate.
      // RelocateFunction wants the green body context as a Local. Construct it
      // inside a green Isolate::Scope + HandleScope: at this point the embedding
      // thread holds no active HandleScope on the green isolate (EnsureGreenContext's
      // local HandleScope ended on return), so an unrooted Local<Context>::New(green)
      // would hit V8's "Cannot create a handle without a HandleScope" fatal -- this
      // was introduced when RelocateFunction's context argument was changed from a
      // context it created internally to one the caller builds. RelocateFunction
      // switches to green again internally; the returned Persistent is durable.
      std::unique_ptr<Persistent<Function>> relocated;
      {
        v8::Isolate::Scope green_iso_scope(green_isolate_ret);
        HandleScope green_scope(green_isolate_ret);
        relocated = RelocateFunction(
            isolate, fns[i],
            Local<Context>::New(green_isolate_ret, g_green_ctx),
             green_isolate_ret);
      }
      data->fn_isolate = green_isolate_ret;
      data->fn_p.Reset(green_isolate_ret, *relocated);
      const uint32_t argc = task->Length();
      for (uint32_t a = 1; a < argc; a++) {
        // The argument is read on the embedding isolate; its Local is rooted in
        // RunTasks's embedding scope, which stays open for the whole call.
        Local<Value> arg = task->Get(ctx, a).ToLocalChecked();
        // CopyValueAcross returns a durable Persistent rooted on the green
        // isolate; move that handle into the argument vector.
        data->args_p.push_back(CopyValueAcross(args_copier, arg));
      }
      datas[i] = data;
    }
  } else {
    for (uint32_t i = 0; i < n; i++) {
      if (GTIsAsyncFunction(isolate, fns[i])) {
        // Async body: runs on the embedding isolate (no green isolate in this
        // mode), bridged to the caller Promise.
        datas[i] = SetupAndRunAsyncBody(isolate, ctx, fns[i], task_arrays[i]);
        continue;
      }
      Local<Array> task = task_arrays[i];
      GreenCallData* data = new GreenCallData();
      data->isolate = isolate;
      data->fn_isolate = isolate;
      data->context_p.Reset(isolate, ctx);
      data->fn_p.Reset(isolate, fns[i]);
      const uint32_t argc = task->Length();
      for (uint32_t a = 1; a < argc; a++) {
        data->args_p.push_back(
            std::make_unique<Persistent<Value>>(isolate, task->Get(ctx, a).ToLocalChecked()));
      }
      datas[i] = data;
    }
  }

  const uint32_t m = datas.size();

  // Create a green thread for each SYNC body only. Async bodies (data->awaiting)
  // hold no RUNNABLE green thread -- in serial mode they run on the embedding
  // isolate via SetupAndRunAsyncBody; in shared-heap mode they run GREEN via
  // SetupAndRunGreenAsyncBody and are driven by the async drive loop below. They
  // DO hold a bare GreenThread* descriptor (created in SetupAndRunGreenAsyncBody)
  // used only for cooperative block/resume, never scheduled by this pool. Gating
  // CreateGreenThread on !awaiting keeps g_gt_registry, the worker pool, and the
  // teardown loop below green-only.
  std::vector<vi::GreenThread*> gts;
  gts.reserve(datas.size());
  for (GreenCallData* data : datas) {
    if (data->awaiting) continue;
    vi::GreenThread* gt = CreateGreenThread(vi_isolate_for_gt);
    data->gt = gt;
    g_gt_registry[gt] = data;
    gts.push_back(gt);
  }

  // Drive every green thread to completion on the real-OS-thread worker pool.
  //
  // Per-OS-thread attribution: CurrentGreenThread() routes to each worker's
  // PerIsolateThreadData only in green-thread mode; in serial mode it falls
  // back to the process-global slot. Bodies here are driven by the real OS
  // worker pool: off-CoW (ActiveCount()==0, i.e. the serial path) no CoW
  // write-barrier ever reads CurrentGreenThread, so one worker-at-a-time
  // attribution slot is sufficient and no flip is required. When a CoW view is
  // active (shared-heap) the GreenThreadCowSharedWriterScope body lock serializes
  // execution, so again only one body drives the scheduler at a time and the
  // per-worker green isolate (already in green_thread_mode) routes attribution
  // safely. Flipping the embedding isolate's green_thread_mode here would only
  // expose it to PerIsolateThreadData that is not green-mode initialized.
  Isolate* working_isolate = GreenHeapEnabled() ? green_isolate_ret : isolate;

  // Concurrent CAS bump-pointer reservation: N workers hand out disjoint
  // young-gen pointers from ONE green heap instead of racing the plain bump
  // write (which would hand two workers the same address). Restored to the
  // serial fast path once the workers join; the single-threaded result
  // copy-back + teardown below must not pay CAS overhead.
  const bool enable_cas = shared_heap && (has_sync || has_async);
  // GC-free allocation window armed BEFORE the workers spawn so thread creation
  // and every body's first allocation happen-before any collection. While the
  // count is non-zero the heap grows instead of collecting (young scavenger,
  // mark-compact, and incremental marking all skip), so no concurrent collection
  // can relocate or reclaim the green-isolate context or objects a worker still
  // holds mid-body. Without it, g.spawnAll() driving two or more green threads on
  // the shared green isolate tore the second body's green-isolate native context
  // out from under it (SIGSEGV, ~5% of runs under GT_NUM_WORKERS>1) -- the same
  // torn-context class the __m2_probe dispatcher fixes by holding this window
  // around its own concurrent fan-out. Held only in shared-heap mode, where
  // bodies run on the green isolate concurrently; serial Model-A execution never
  // needs it. The `(has_sync || has_async)` gate means an all-async dispatch
  // (no green threads, but N workers still allocating + checkpointing parked
  // async bodies on the shared green heap) gets this same GC-free window -- its
  // parked closures, gtRead resolvers, and settle values must be protected just
  // as sync bodies' are.
  const bool gt_shared = shared_heap && (has_sync || has_async);
  // The CAS bump-pointer flag stays here: it only matters once the N workers
  // allocate concurrently (after AlwaysAllocate is armed above).
  if (enable_cas) vi::GreenThreadCow::SetGreenHeapConcurrentAllocationEnabled(working_isolate, true);
  // Handle-scope phase: this is the ONLY window where N OS workers run bodies
  // concurrently on the green heap, so opt into per-worker handle-state routing
  // here (and only here). Set before the workers spawn (thread create is a
  // happens-before) and cleared after the join (happens-after), so it is stable
  // true for every body and false throughout setup/teardown. The window
  // handshake above (opened at Phase 2 entry, closed at the end of this
  // function) guarantees no persistent pass runs green JS while this flag is
  // ON -- see GreenHandleWindowOpen.
  vi::SetIsolateHandleScopePerWorker(reinterpret_cast<vi::Isolate*>(working_isolate), true);

  {
    // Pin the green-thread worker pool to GT_NUM_WORKERS (default 2) to control
    // parallelism regardless of the host core count. Raise it to force more
    // workers (e.g. GT_NUM_WORKERS=4) for deterministic multi-core GT runs.
    int num_workers = GTNumWorkers(static_cast<int>(std::thread::hardware_concurrency()));
    if (num_workers < 1) num_workers = 1;
    // A concurrent pool drive (num_workers > 1) on the SHARED green heap runs N
    // bodies' first baseline/OSR compilation at once. That compilation mutates
    // process-global compile state (map tiering, feedback vectors, the
    // JSDispatchTable) off the whole-body CoW writer scope -- which only guards
    // CoW heap writes, not V8's shared JIT tables -- so workers racing Compile
    // clobber a shared Map and the green isolate's native_context reads a torn
    // map (MapWord 0xffffffffffffffff) -> SIGSEGV in RunTasks (test-green-
    // threads-concurrency, ~13% of runs under GT_SHARED_HEAP=1). The same two
    // protections the GT_TRUE_PARALLEL path takes -- suspend concurrent
    // compilation and prime ONE body on the embedding thread so every worker
    // reads already-optimized Code instead of compiling -- apply here too, but
    // WITHOUT ParallelBodyDispatchActive() so the whole-body writer scope stays
    // engaged for bodies that write shared captured objects (unlike GT_TRUE_
    // PARALLEL, whose un-serialized writer path is unsafe for those).
    const bool true_parallel = ::getenv("GT_TRUE_PARALLEL") != nullptr;
    const bool concurrent_drive = num_workers > 1;
    if (true_parallel) {
      vi::GreenThreadCow::SetParallelBodyDispatchActive(true);
      // M2Probe's parallel path keeps every body entry serial with respect to
      // shared compile state by warming each body up ONCE on this embedding
      // thread (with concurrent compilation suspended) before any worker runs.
      // Doing the same here means the N OS workers never trigger Compile ->
      // Code/Map/feedback-vector mutation concurrently; by the pool runs the
      // optimized Code already exists and workers only READ it. Without this the
      // first concurrent body entry compiles on N workers at once, corrupting
      // shared compile state and tearing the JS-entry execution state (the
      // StackFrame::iteration_depth(this=0) / InterruptsScope SEGVs seen here).
      vi::GreenThreadCow::SetConcurrentCompilationSuspended(true);
      // All bodies of this dispatch share the same JS functions (the
      // discriminator hands every green thread the identical `body`/`work`),
      // whose SharedFunctionInfos live on the green isolate's compile cache.
      // Warm up ONE body: it runs work() past its maglev tier-up budget, which
      // triggers the maglev->optimized OSR compilation synchronously (compilation
      // is suspended here, so it runs inline on this embedding thread) and leaves
      // work() optimized for every worker -- so the pool run never compiles and
      // the concurrent-OSR frame-iterator race that SEGV'd here cannot occur.
      // Re-running all N bodies would cost a full serial baseline inside
      // green_ms and destroy the speedup metric, so prime just the first.
      if (!g_gt_registry.empty())
        PrimeBody(g_gt_registry.begin()->second);
    } else if (concurrent_drive) {
      vi::GreenThreadCow::SetConcurrentCompilationSuspended(true);
      if (!g_gt_registry.empty())
        PrimeBody(g_gt_registry.begin()->second);
    }

    GreenThreadPool pool;
    if (!gts.empty()) pool.Run(gts, vi_isolate_for_gt, num_workers);

    if (true_parallel) {
      vi::GreenThreadCow::SetParallelBodyDispatchActive(false);
      vi::GreenThreadCow::SetConcurrentCompilationSuspended(false);
    } else if (concurrent_drive) {
      vi::GreenThreadCow::SetConcurrentCompilationSuspended(false);
    }
  }

  // Drive every green-async body to settlement INSIDE the AlwaysAllocate+CAS+
  // handle-scope-per-worker window (still armed above; released just below).
  // Their caller-facing Promises must be resolved (by the green settle reaction)
  // before results are gathered. Runs on the green isolate; a no-op when there
  // are no green-async bodies. N OS workers fan the bodies out across the pool,
  // so the window -- AlwaysAllocate (GC-free) + the CAS bump pointer (disjoint
  // concurrent allocation) + per-worker handle-scope routing -- must still be
  // held here. Concurrent compilation is suspended so the workers never compile
  // the green isolate's code paths at once; each async body has its own relocated
  // SFI, so CPU work still parallelizes (the bodies run phase-2 bytecode
  // unoptimized -- a documented perf note; warming them up is impractical since
  // each awaits I/O). The drive's own GreenGCPause is the belt-and-suspenders GC
  // guard for the parked bodies' promises and resolvers.
  if (shared_heap && has_async) {
    vi::GreenThreadCow::SetConcurrentCompilationSuspended(true);
    // B5c: fresh per-owner green-call inbox registry per drive -- gt addresses
    // are only stable within one drive, and a stale pointer from a previous
    // drive could false-match a reused address and misroute a late entry
    // into a live body's inbox. Every body's gt gets a private inbox BEFORE
    // g_async_drive_active flips, so the drive's first publish already finds
    // its owner (a publish before the flip takes the stale path and frees at
    // source). The owning worker deregisters its gts at its drive end; the
    // drive-end drain below frees whatever is left.
    {
      std::lock_guard<std::mutex> rk(g_emb_rpc_green_inbox_mtx);
      g_emb_rpc_green_inboxes.clear();
      for (GreenCallData* d : datas)
        if (d->gt != nullptr)
          g_emb_rpc_green_inboxes[d->gt] =
              std::make_shared<EmbRpcGreenInbox>();
    }
    // B5d: reset the one-way-unsubscribe + close-hook id sets at drive start
    // (both bounded per drive; ids are process-monotonic, so a stale entry can
    // never collide with this drive's ids -- and a missed mark is a safe
    // void-free via the retire fence / stale gates / dead-id drops, never a
    // misroute). Leaf mutexes one at a time, never nested.
    EmbRpcClearHardeningRegistries();
    // Flag the drive active so bridged emb-Promise reactions (which may settle
    // late, on the embedding realm after this returns) know the workers still
    // own + free their GreenEmbReact and data/sched are valid. Cleared before
    // teardown frees data, so a late reaction takes the safe "drive gone" path.
    g_async_drive_active.store(true, std::memory_order_release);
    DriveGreenAsyncBodiesParallel(green_isolate_ret, isolate, datas,
                                  g_worker_isolate_count > 0);
    g_async_drive_active.store(false, std::memory_order_release);
    // B5d (R9): drain in-flight one-shot wake intents BEFORE anything below
    // frees the drive's raw pointers (the settled-queue drain, the drive
    // scheduler Shutdown/delete, and the teardown's bare gt deletes). A
    // publisher that registered its intent checked active==true under the
    // wake-intent leaf mutex; the flag flip above is ordered before this
    // drain, and the drain OBSERVES the counter under that same mutex -- so
    // every such publisher completes its push + wake against the still-live
    // scheduler/gt and releases its intent here, while a publisher arriving
    // after the flip takes the stale path (no intent, free at source). The
    // spin is bounded by the publishers' short leaf-lock sections (no V8
    // call, no uv_async, no mutator lock between increment and decrement).
    for (;;) {
      {
        std::lock_guard<std::mutex> ik(g_emb_rpc_wake_intent_mtx);
        if (g_emb_rpc_drive_wake_intents.load(std::memory_order_acquire) == 0)
          break;
      }
      std::this_thread::yield();
    }
    // Batch 4 P1/P2 bridge teardown (drive end): every one-shot drive worker
    // has joined, so the one-shot resolver tables are gone and one-shot bridge
    // ids are dead -- free every remaining settled ONE-SHOT slot. A settle that
    // raced the drive end queued itself just before the flag flip (the pump was
    // joined inside DriveGreenAsyncBodiesParallel before this point); one-shot
    // reactions arriving from here on take the reaction's stale path and free
    // their own slot (g_async_drive_active is false). P2: PERSIST slots STAY --
    // a live conduit body can still observe its bridge's settle, and from here
    // the persistent worker owns them (its pass drain delivers live ids; the
    // worker-loop reclaim sweep frees dead ones; a persist settle has no
    // stale-free path -- drop-at-drain by id lookup is its stale discipline).
    // Deleting a persist slot here would lose a conduit body's settle and hang
    // its await (the set could then never close). Never-settling emb promises
    // leak their slots for the process lifetime -- ACCEPTED (legacy pending_emb
    // v1 leak class). The leaf lock is held only across plain deletes.
    {
      std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
      auto it = g_emb_rpc_settled_queue.begin();
      while (it != g_emb_rpc_settled_queue.end()) {
        if ((*it)->is_persist) {
          ++it;
          continue;
        }
        delete *it;
        it = g_emb_rpc_settled_queue.erase(it);
      }
      g_emb_rpc_settled_len.store(
          g_emb_rpc_settled_queue.size(), std::memory_order_release);
    }
    // Batch 5a / B5c: free every remaining one-shot green-call inbox entry
    // (drive end: the worker-local handler tables are gone, so every queued
    // one-shot handler id is dead -- a late emit that raced the drive end
    // routed into its owner's inbox just before the flag flip and is freed
    // here; one-shot emissions from here on take EmbRpcPublishGreenCall's
    // stale path or miss the registry and free at source). Each owning
    // worker already deregistered its gts at its own drive end, so what is
    // LEFT here belongs to a non-async body or raced a deregistration.
    // Deregister everything, release the registry lock, THEN drain each
    // inbox under its leaf lock (registry -> inbox is never nested).
    // PERSIST entries are NOT here -- they live in the process-lifetime
    // persist inbox, owned by the persistent worker (its pass drain delivers
    // live ids; its worker-loop reclaim sweep frees dead ones).
    {
      std::vector<std::shared_ptr<EmbRpcGreenInbox>> left;
      {
        std::lock_guard<std::mutex> lk(g_emb_rpc_green_inbox_mtx);
        for (auto& kv : g_emb_rpc_green_inboxes) left.push_back(kv.second);
        g_emb_rpc_green_inboxes.clear();
      }
      for (auto& ib : left) {
        std::lock_guard<std::mutex> lk(ib->mtx);
        while (!ib->q.empty()) {
          delete ib->q.front();
          ib->q.pop_front();
          ib->len.fetch_sub(1, std::memory_order_release);
        }
      }
    }
    vi::GreenThreadCow::SetConcurrentCompilationSuspended(false);
  }

  // The drive owns all Reactivate targets. It normally returns true only once
  // every body has settled (no outstanding reads, no libuv pool thread will
  // Reactivate again) -- BUT it can return false on the stall path, where a body
  // parked on I/O that never completes in bound: that body's bridged emb-Promise
  // (emb_p) is still pending and its GreenEmbReact is still in data->pending_emb.
  // Those stranded reactions are deliberately kept alive (ownership transferred to
  // GreenEmbPromiseReaction in the async teardown below) so a late emb-Promise
  // settle can never read a freed react -- see that loop and the reaction. Tear
  // the shared scheduler down so any later Reactivate hits stopping_ rather than a
  // freed object, matching Shutdown's guard elsewhere.
  if (has_async && g_async_drive_scheduler != nullptr) {
    g_async_drive_scheduler->Shutdown();
    delete g_async_drive_scheduler;
    g_async_drive_scheduler = nullptr;
  }

  vi::SetIsolateHandleScopePerWorker(reinterpret_cast<vi::Isolate*>(working_isolate), false);
  if (enable_cas) vi::GreenThreadCow::SetGreenHeapConcurrentAllocationEnabled(working_isolate, false);

  // Gather results. A body that threw had its exception captured and cleared
  // by GreenJSEntry (see there); we stop populating as soon as we notice so the
  // caller can propagate the original exception rather than construct a
  // replacement. Because we must not Set a return value once an exception is
  // pending, we surface the fact through *threw_out and, at the end, re-throw
  // the captured exception on this isolate.
  //
  // The GC-free (AlwaysAllocate) window is still held here (armed above and
  // released only just before return, below). The green-heap copy path runs
  // CopyValueAcross, which allocates rebuilt objects onto the shared green heap;
  // with collection re-enabled those allocations tripped the heap's
  // young_gc_during_full_gc_sweeping_ invariant (a FATAL) and, more subtly,
  // let a collection relocate/reclaim the young green objects the task results
  // and the Persistent handles reference -- so a result Persistent read back in
  // the loop came up empty (null Local<Value> -> SIGSEGV in GreenCapture).
  // __m2_probe proves this holds: it arms the window before the fan-out and
  // disarms only after gathering all results. Not armed off-CT mode, where
  // bodies never share the green heap and nothing here allocates on it.
  Local<Array> results = Array::New(isolate, m);
  bool threw = false;
  // The first thrown body's exception, copied onto the embedding isolate so it
  // survives the per-task teardown below and can be re-thrown at the API
  // boundary. Copied here (before teardown disposes the green exc_p), not in
  // GreenJSEntry, so it is rooted on the embedding isolate RunTasks already
  // owns. When the body threw an Error-like value, ReconstructError instead
  // rebuilds the exact error class from the name/message captured in
  // GreenJSEntry; recon_error flags that case and recon_name/recon_msg hold the
  // captured values.
  std::unique_ptr<Persistent<Value>> thrown_exc;
  bool recon_error = false;
  std::string recon_name;
  std::string recon_msg;
  if (GreenHeapEnabled()) {
    // Set the async rows first: their caller-facing Promises live on the
    // embedding isolate, so they must be built OUTSIDE the green Isolate::Scope
    // below. A green async body settled during the drive loop and captured its
    // settle value on the green heap; copy that value in here (on the embedding
    // isolate, whose context is current) into the caller resolver and resolve
    // it, so GetPromise() then returns the settled caller Promise to the JS
    // caller. A serial-mode async body's resolver was created in
    // SetupAndRunAsyncBody and is already resolved by its own reaction.
    for (uint32_t i = 0; i < m; i++) {
      if (!datas[i]->awaiting) continue;
      // The green async body settled during the drive loop; its reaction
      // captured the settle value as a green Persistent. Copy it to the
      // embedding isolate and resolve the caller-facing Promise so GetPromise()
      // returns a settled promise to the JS caller. Runs on the embedding
      // isolate with its context current (the JS context) -- exactly like the
      // sync result copy below -- so GreenRebuild lands objects in a valid
      // realm.
      Local<Promise::Resolver> resolver =
          Local<Promise::Resolver>::New(isolate, datas[i]->caller_resolver_p);
      std::unique_ptr<Persistent<Value>> emb_val;
      if (!datas[i]->settle_value_p.IsEmpty()) {
        GreenValueCopier copier;
        copier.src = green_isolate_ret;
        copier.dst = isolate;
        // Root green_val in a handle scope held ACROSS the copy. green_val is a
        // Local backed by a handle-stack slot; once that scope closes, the slot is
        // free and CopyValueAcross's own nested HandleScope reclaims it, clobbering
        // the value mid-copy (observed: a green number rebuilt into an embedding
        // object). Keep green_scope/green_hs live through CopyValueAcross so the
        // source handle stays valid.
        v8::Isolate::Scope green_scope(green_isolate_ret);
        HandleScope green_hs(green_isolate_ret);
        Local<Value> green_val =
            Local<Value>::New(green_isolate_ret, datas[i]->settle_value_p);
        emb_val = CopyValueAcross(copier, green_val);
        // Only resolve once the settle value was captured. If the drive loop
        // stalled (returned false before this body settled), leave the caller
        // promise pending -- the documented "valid, unsettled" outcome -- and
        // avoid dereferencing an empty emb_val (a null read).
        Local<Context> rctx = Local<Context>::New(isolate, datas[i]->caller_ctx_p);
        Local<Value> resolved_val = Local<Value>::New(isolate, *emb_val);
        // Reject the caller Promise when the body REJECTED (not merely resolved
        // with its error): a thrown body must surface as a rejection so the JS
        // caller's await throws the real error instead of resolving with it. The
        // body promise is rooted on the body's own green isolate (a per-worker
        // isolate under GT_ASYNC_WORKER_ISOLATES), so read its state there.
        bool rejected = false;
        {
          v8::Isolate::Scope iso_scope(datas[i]->isolate);
          HandleScope hs(datas[i]->isolate);
          if (!datas[i]->async_promise_p.IsEmpty()) {
            Local<Promise> body_p =
                Local<Promise>::New(datas[i]->isolate, datas[i]->async_promise_p);
            rejected = body_p->State() == v8::Promise::PromiseState::kRejected;
          }
        }
        if (rejected)
          resolver->Reject(rctx, resolved_val);
        else
          resolver->Resolve(rctx, resolved_val);
      }
      results->Set(ctx, i, resolver->GetPromise()).Check();
    }
    // Results live on the green heap. Hold the green Isolate::Scope +
    // HandleScope for the whole loop so green result handles can be created;
    // CopyValueAcross moves each one into the embedding isolate. The copied
    // value is rooted in a Persistent on the embedding isolate so it survives
    // the green scope's teardown before it is Set on results.
    v8::Isolate::Scope green_scope(green_isolate_ret);
    HandleScope green_handle_scope(green_isolate_ret);
    GreenValueCopier out_copier;
    out_copier.src = green_isolate_ret;
    out_copier.dst = isolate;
    for (uint32_t i = 0; i < m; i++) {
      // Async bodies' caller Promises were already Set outside the green scope
      // above; skip them here (they hold no green result_p).
      if (datas[i]->awaiting) continue;
      if (datas[i]->threw) {
        threw = true;
        if (datas[i]->exc_is_error) {
          // Error-like throw: rebuild the exact class on the embedding isolate
          // from the captured name/message (the structured copy cannot carry an
          // Error's prototype or its non-enumerable message). No cross-isolate
          // copy is needed.
          recon_error = true;
          recon_name = datas[i]->exc_name;
          recon_msg = datas[i]->exc_msg;
        } else {
          // Carry the captured exception onto the embedding isolate before
          // teardown below disposes the green exc_p.
          Local<Value> green_exc =
              Local<Value>::New(green_isolate_ret, datas[i]->exc_p);
          if (!green_exc.IsEmpty()) {
            thrown_exc = CopyValueAcross(out_copier, green_exc);
          }
        }
        break;
      }
      Local<Value> green_result =
          Local<Value>::New(green_isolate_ret, datas[i]->result_p);
      // CopyValueAcross returns a durable Persistent rooted on the embedding
      // isolate; root the result row directly from it.
      std::unique_ptr<Persistent<Value>> emb_result_p =
          CopyValueAcross(out_copier, green_result);
      results->Set(ctx, i, Local<Value>::New(isolate, *emb_result_p)).Check();
    }
  } else {
    for (uint32_t i = 0; i < m; i++) {
      // Async bodies' caller Promises are Set below inline (embedding isolate).
      if (datas[i]->awaiting) {
        Local<Promise::Resolver> resolver =
            Local<Promise::Resolver>::New(isolate, datas[i]->caller_resolver_p);
        results->Set(ctx, i, resolver->GetPromise()).Check();
        continue;
      }
      if (datas[i]->threw) {
        threw = true;
        if (datas[i]->exc_is_error) {
          recon_error = true;
          recon_name = datas[i]->exc_name;
          recon_msg = datas[i]->exc_msg;
        } else {
          // exc_p is already rooted on the embedding isolate in this mode.
          Local<Value> emb_exc = Local<Value>::New(isolate, datas[i]->exc_p);
          if (!emb_exc.IsEmpty()) {
            thrown_exc = std::make_unique<Persistent<Value>>(isolate, emb_exc);
          }
        }
        break;
      }
      results->Set(ctx, i, Local<Value>::New(isolate, datas[i]->result_p)).Check();
    }
  }
  if (threw) {
    *threw_out = true;
  }

  // Release green threads and call data.
  for (GreenCallData* data : datas) {
    // Async bodies are owned by their own settle reaction (GreenAsyncResolveFulfilled/
    // Rejected), which disposes the call data once the caller Promise settles;
    // deleting them here would use-after-free that pointer. Sync bodies always have
    // a green thread (shared and serial models alike) to tear down below.
    if (data->awaiting) continue;
    vi::GreenThreadCow::Teardown(data->gt);
    delete data->gt;
    // clear() destroys each unique_ptr, which Disposes its rooted Persistent.
    data->args_p.clear();
    data->result_p.Reset();
    data->fn_p.Reset();
    g_gt_registry.erase(data->gt);
    delete data;
  }

  // Teardown green-async bodies. The pool never created a RUNNABLE green thread
  // for them -- only a bare GreenThread* descriptor (created in
  // SetupAndRunGreenAsyncBody, freed below) used for cooperative block/resume.
  // The green settle reaction (GreenGreenCaptureSettle) only captured the body's
  // settle value on the green heap; RunTasks copied it into the embedding caller
  // resolver in the results loop above. So dispose the green body promise, the
  // captured settle value, the embedding caller resolvers, the bare descriptor,
  // and the copied green args/fn here. This runs after results gathered the
  // (now settled) caller Promises above.
  for (GreenCallData* data : datas) {
    if (!data->async_green) continue;
    data->async_promise_p.Reset();
    data->settle_value_p.Reset();
    data->caller_resolver_p.Reset();
    data->caller_ctx_p.Reset();
    data->args_p.clear();
    data->fn_p.Reset();
    // Hand any STILL-PENDING bridged emb-Promise reactions out of data's
    // ownership BEFORE deleting data below. On the normal path pending_emb is
    // already empty (the drive worker drained + freed each settled react), so
    // this is a no-op. On the drive-stall path the body never settled and its
    // bridged emb-Promise (emb_p) may settle on the embedding realm's loop AFTER
    // RunTasks returns -- firing GreenEmbPromiseReaction, which reads this
    // GreenEmbReact. If teardown freed it here, that late reaction would be a
    // use-after-free. Transferring ownership to the reaction (its emb-Promise
    // reaction job holds the External wrapping the react) keeps the react valid
    // until that reaction fires and frees it, so no reaction outlives a freed
    // react and nothing leaks. re.release() drops the unique_ptr without deleting
    // (the react is owned by the reaction from here on).
    for (std::unique_ptr<GreenEmbReact>& re : data->pending_emb) re.release();
    // The pool never ran this descriptor through RunGreenThread/COW, so it needs
    // no GreenThreadCow::Teardown -- just free the bare GreenThread* created in
    // SetupAndRunGreenAsyncBody (its destructor is a no-op: no stack, no COW view).
    if (data->gt != nullptr) {
      delete data->gt;
      data->gt = nullptr;
    }
    delete data;
  }

  // Re-throw the first thrown body's exception on the embedding isolate so it
  // reaches the JS caller's try/catch. ThrowException leaves it pending;
  // Spawn/SpawnAll return without Set-ing a return value once *threw_out is
  // true, surfacing the exception verbatim instead of the swallowed undefined a
  // thrown body previously yielded. recon_error rebuilds a faithful Error
  // (recon_name/recon_msg captured in GreenJSEntry); thrown_exc was copied here
  // (before the teardown loop above disposed the green exc_p) for the
  // non-error copy path.
  if (recon_error) {
    isolate->ThrowException(
        ReconstructError(isolate, recon_name, recon_msg));
  } else if (thrown_exc) {
    isolate->ThrowException(Local<Value>::New(isolate, *thrown_exc));
  }
  if (gt_shared) node::GreenLeaveAlwaysAllocation(working_isolate);
  // Stage 1 per-worker isolates: release their GC-free windows so GC re-enables
  // and the previous round's garbage on a reused isolate is reclaimable (the
  // per-round GC cadence is UNCHANGED -- we only skip Genesis). The isolates
  // themselves + their rooted bridging MainContexts are cached for reuse across
  // rounds (EnsureWorkerIsolates), so we do NOT dispose or reset them here; that
  // happens only when the cached set is superseded (GT_NUM_WORKERS changes) or
  // the flag is turned off. g_worker_ctx_by_iso is left intact for the next
  // round. No-op when the flag is unset (g_worker_isolates empty).
  for (size_t w = 0; w < g_worker_isolates.size(); w++) {
    Isolate* wiso = g_worker_isolates[w];
    if (wiso == nullptr) continue;
    node::GreenLeaveAlwaysAllocation(wiso);
  }
  // Window close (deferral half): the routing flag is already OFF (at the
  // worker join, above), so green handle creation is back on the shared
  // implementer. Keep persistent passes deferred until HERE -- the result
  // copy-back and the teardown above allocate on the green heap
  // single-threadedly (the CAS bump pointer was disarmed at the flag-OFF
  // point), so a pass resuming mid-copy-back would race the bump pointer.
  GreenHandleWindowClosePasses();
  g_worker_isolate_count = 0;
  g_worker_isolates.clear();
  return scope.Escape(results);
}

// ====================================================================
// Phase 0 — Persistent, GC-safe async drive (park/resume across ticks)
// --------------------------------------------------------------------
// The one-shot driver (DriveGreenAsyncBodiesParallel / RunTasks) drives every
// async body to settlement inside a single synchronous call: RunTasks joins the
// drive workers, and its pump uv_run's the embedding loop, before returning -- so
// a body cannot be parked and later resumed across separate main-loop ticks, and
// the whole drive blocks the event loop.
//
// The persistent path (Batch 2) moves the drive OFF the main loop onto ONE
// global persistent-drive worker (g_persist_worker_thread):
//   * __drive_persist(tasks) runs each body to its first await (the leading
//     await prime -- the ONLY green JS the main loop ever runs for a persistent
//     body), then returns a row of caller-facing Promises IMMEDIATELY while the
//     body is parked, and publishes the set to the worker.
//   * The worker owns every parked body from then on: it resolves finished
//     reads, dequeues conduit inbound/messages/outbound, checkpoints each body's
//     private microtask queue, and detects settlement -- all off the main loop.
//   * Wake sources (read completion on a libuv pool thread, feed/drain/close/
//     abort arm callbacks on the main loop, bridged-Promise reactions) store the
//     lock-free g_persist_wake flag and Reactivate the dedicated process-
//     lifetime wake descriptor, un-parking the worker's
//     WaitForReactivationWithPred.
//   * Settle hand-off: on settlement the worker captures the body's settle value
//     into a thread-crossable GreenIR tree (+ faithful-Error name/message) on
//     the green isolate, releases the green-side Persistents, and uv_async_sends
//     the set's settle handle. The MAIN loop rebuilds the value on the embedding
//     isolate (PersistResolveCallerFromIR) and resolves the caller Promise, then
//     acks via d->caller_resolved. The worker observes the ack and frees the
//     body data. Main never re-enters the green isolate; the worker never enters
//     the embedding isolate.
//   * Set-done: when every body is resolved and freed, the worker signals
//     all_done; the settle cb runs PersistReleaseSet (drive-count, arm-list
//     bookkeeping) and closes both uv handles. The last close cb deletes the set.
//     When the last set is gone the worker parks; it is joined at process
//     teardown (StopPersistentDriveWorkerOnExit) and never keeps the process
//     alive by itself (plain std::thread parked on the scheduler cv; only the
//     per-set ref'd uv handles -- preserved as before -- can).
//   * GC-safe between turns: AlwaysAllocate is armed only around a single pass
//     and released while bodies are parked (no body is mid-write then), so the
//     green heap collects between ticks. Every parked-body root is a durable
//     Persistent -- the body promise (data->async_promise_p), the awaited
//     resolver (each read's green_resolver_p), the async closure (data->fn_p),
//     and the context/microtask queue (data->context_p / data->body_mq_p) -- so
//     they survive the GC window.
//   * Serial-vs-parallel is preserved structurally: the persistent path drives
//     serially on the ONE worker; the coarse g_green_mutator_lock serializes it
//     against the main loop's prime (and against one-shot drive workers, which
//     take the same lock per body in shared-heap mode), so at most one mutator
//     ever touches the green heap.
// ====================================================================

// Per-set persistent state, kept alive across the ticks a body is parked until
// every body has settled, its caller Promise resolved, and set-done teardown ran.
// Lifetime: created by PersistDrive (main), published to the worker mirror list
// (g_persist_worker_mtx) AND registered in g_persist_sets (main); freed by the
// final handle close callback once BOTH uv handles are closed on the main loop.
// Ownership after publish: parked/handed/resolve_q and the accounting counters
// are WORKER-only; the main loop touches only the two uv handles (their cbs) and
// the g_persist_sets registry for bookkeeping.
struct GreenResumeSet {
  std::vector<GreenCallData*> parked;   // worker-only: bodies still awaiting a resume
  std::vector<GreenCallData*> handed;   // worker-only: settled bodies awaiting caller resolve + free
  std::vector<Isolate*> gc_isos;        // isolates whose GC-free window each pass toggles
  uv_async_t arm;                        // main-loop wake handle (feed/drain/close/abort -> worker)
  uv_async_t settle;                     // main-loop settle hand-off (caller resolve + set-done)
  bool armed = false;
  bool settle_armed = false;
  // Worker->main settle hand-off queue. The worker pushes settled bodies here
  // and sends the settle handle; main swaps the queue out under this mutex and
  // resolves each caller Promise from the worker-captured GreenIR. settle_sent
  // dedups the uv_async_send; both sides mutate it under this mutex so a push
  // racing the cb's swap+clear can never lose its notification.
  std::mutex handoff_mtx;
  std::vector<GreenCallData*> resolve_q;
  std::atomic<bool> settle_sent{false};
  // Worker sets true when every body is resolved AND freed (set-done); the
  // settle cb then runs PersistReleaseSet + closes both handles.
  std::atomic<bool> all_done{false};
  // Both handles closed -> the last close cb deletes the set.
  std::atomic<int> close_count{2};
  // Worker-only completion accounting.
  int total_bodies = 0;
  int completed_count = 0;
};

// Live persistent sets, in insertion order (main-loop bookkeeping: set-done
// erases here; the final handle close cb deletes). Raw pointers -- the worker
// mirror list (g_persist_sets_worker) holds the same pointers; a set outlives
// both until close_count hits 0. PersistSendArms (pool thread) touches
// g_persist_arms, not this.
static std::vector<GreenResumeSet*> g_persist_sets;

// Broadcast an async wake to every drive still registered to receive one. Called
// from a libuv pool thread on read completion (GreenIoExecute); briefly takes
// g_persist_arms_mtx, but never while holding react_mutex_, so the scheduler's
// lock-ordering rule is preserved.
static void PersistSendArms() {
  // Hold the lock across the whole snapshot+send so a main-thread teardown
  // (PersistRelease erase, then uv_close) -- which also takes this lock --
  // cannot erase and close an arm that a pool thread captured into its send
  // snapshot between lock release and send. A uv_close'd arm has loop==NULL, so
  // uv_async_send on it EXC_BAD_ACCESSs (the Phase 0 SIGSEGV). uv_async_send is
  // asynchronous (it only wakes the loop later), so holding the lock here is not
  // re-entrant and never risks the react_mutex_ lock-ordering rule.
  std::lock_guard<std::mutex> lk(g_persist_arms_mtx);
  if (g_persist_arms.empty()) return;
  for (uv_async_t* h : g_persist_arms) uv_async_send(h);
}


// Resolve/reject a settled body's caller-facing Promise on the embedding
// isolate from the worker-captured settle data (Batch 2 settle hand-off). The
// persistent worker captured the body's settle value into a thread-crossable
// GreenIR tree (+ faithful-Error reconstruction metadata) on the green isolate
// and released the green-side Persistents BEFORE handing off; the main loop
// rebuilds the value here on the embedding isolate and resolves the caller
// Promise. The green isolate is never re-entered on the main thread after
// prime -- the ownership invariant that keeps each isolate's JS on one thread.
// A body that threw rejects its body promise; its caller then rejects with the
// reason -- the harness's `await` throws the real value instead of resolving
// with it. A thrown Error-like reason is rebuilt via ReconstructError (its
// name/message are non-enumerable and would otherwise be dropped by the
// structural copy, turning the rejection into {}); a non-error reason
// (primitive/array/plain object) is structurally rebuilt from the IR tree.
static void PersistResolveCallerFromIR(GreenCallData* d) {
  Isolate* emb = d->caller_isolate;
  {
    v8::Isolate::Scope emb_scope(emb);
    HandleScope emb_hs(emb);
    Local<Context> rctx = Local<Context>::New(emb, d->caller_ctx_p);
    // Enter the caller context as current: GreenRebuild's single-arg API
    // constructors (Object::New, Undefined, Boolean, Number, String) resolve
    // their backing state from the isolate's CURRENT context (same rule
    // CopyValueAcross's rebuild phase follows).
    v8::Context::Scope rctx_scope(rctx);
    Local<Promise::Resolver> resolver =
        Local<Promise::Resolver>::New(emb, d->caller_resolver_p);
    Local<Value> ev;
    if (d->settle_err_recon) {
      // Error-like rejection: rebuild the exact class from the name/message the
      // worker read on the green isolate at settle time.
      ev = ReconstructError(emb, d->settle_err_name, d->settle_err_msg);
    } else if (d->settle_ir != nullptr) {
      ev = GreenRebuild(emb, d->settle_ir, rctx);
      delete d->settle_ir;  // the IR tree is self-contained (children by value)
      d->settle_ir = nullptr;
    } else {
      ev = Undefined(emb);
    }
    if (d->settle_is_error) resolver->Reject(rctx, ev);
    else resolver->Resolve(rctx, ev);
  }
  // Emb-side root release happens HERE (main owns the emb handles); the
  // worker's final `delete d` then disposes only already-empty Persistents.
  d->caller_resolver_p.Reset();
  d->caller_ctx_p.Reset();
  d->caller_resolved.store(true, std::memory_order_release);
}

// Live reentrancy depth of the cooperative drive pass and its historical max.
// The pass runs on the persistent-drive worker (Batch 2) and is structurally
// never nested (one worker, sequential passes); the probe stays a liveness
// assertion that the drive layer exists and does not re-enter. Atomic because
// the worker increments it while the main loop reads it off __drive_depth_probe.
static std::atomic<int> g_green_drive_depth{0};
static std::atomic<int> g_green_drive_max_depth{0};

// One drive pass over a parked set, run on the GLOBAL persistent-drive worker
// (Batch 2): resolve every finished gtRead into its body's own queue, dequeue
// conduit inbound/messages/outbound, and checkpoint each body's private queue to
// run the resumed continuations. A body that settles is captured into its
// GreenIR settle hand-off and moved to the set's handed list; the rest stay
// parked. AlwaysAllocate is held only for this pass and released afterwards so
// GC runs while bodies are parked (no mutator is live then). Returns true when
// the pass did work -- the worker loop re-parks only on a no-progress pass with
// no wake flag set.
static bool PersistentDriveSetPass(GreenResumeSet* rs) {
  if (rs->parked.empty() && rs->handed.empty()) return false;
  // Handle-scope window defer (Batch 3 fix): a pass must never run green JS
  // while a RunTasks/M2Probe window may hold the per-worker handle-scope flag
  // ON -- see GreenHandleWindowOpen. The guard waits WITHOUT
  // g_green_mutator_lock (drive workers need that lock per body; holding it
  // while deferred would stall their joins forever) and registers the pass so
  // an open window drains it instead.
  GreenWindowPassGuard window_guard;
  // Reentrancy probe: the worker runs passes sequentially, so depth must stay
  // exactly 1; >1 would mean a nested drive (structurally impossible now).
  {
    int depth = g_green_drive_depth.fetch_add(1, std::memory_order_relaxed) + 1;
    int prev_max = g_green_drive_max_depth.load(std::memory_order_relaxed);
    if (depth > prev_max)
      g_green_drive_max_depth.store(depth, std::memory_order_relaxed);
  }
  bool progressed = false;
  for (Isolate* iso : rs->gc_isos) node::GreenEnterAlwaysAllocation(iso);
  std::vector<GreenCallData*> still;
  for (GreenCallData* d : rs->parked) {
    if (d->async_settled) continue;
    // Serialize green JS against the main loop's prime and one-shot drive
    // workers: at most one mutator ever touches the green heap.
    ScopeMut mutator(&g_green_mutator_lock);
    Isolate* iso = d->isolate;
    bool settled = false;
    bool rejected = false;
    {
      v8::Isolate::Scope iso_scope(iso);
      HandleScope handle_scope(iso);
      Local<Context> bctx = Local<Context>::New(iso, d->context_p);
      Context::Scope ctx_scope(bctx);
      // gloop is pumped by the process-lifetime daemon (the sole uv_run caller
      // in every mode) -- this pass never uv_runs it. Finished reads hand off
      // via the pump_done wait below.
      v8::TryCatch tc(iso);
      GreenCallData* const prior = g_green_driving_body;
      g_green_driving_body = d;
      // Batch 4 P2: pin THIS body's RPC affinity for the whole iteration so
      // any bridged call the body issues (the checkpoint resume below, or the
      // bridge drain) carries the right identity. Coherent scheme -- mirrors
      // the LEGACY persistent reaction branch: gt/sched are pinned for
      // completeness, but the persist settle reaction IGNORES them and wakes
      // through the process-lifetime g_persist_wake_gt (body data may be
      // freed any tick after a settle; the wake descriptor never is). The set
      // back-reference rides along for the trampoline's table-entry stamp.
      // Restored after the checkpoint, next to g_green_driving_body.
      const GreenEmbRpcBodyCtx prior_body_ctx = g_emb_rpc_body_ctx;
      g_emb_rpc_body_ctx =
          GreenEmbRpcBodyCtx{d->gt, d->drive_sched, true, rs};

      std::vector<GreenIoWork*> finished;
      std::vector<std::unique_ptr<GreenIoWork>> still_reads;
      for (auto& rd : d->pending_reads)
        if (rd->finished.load(std::memory_order_acquire)) finished.push_back(rd.release());
        else still_reads.push_back(std::move(rd));
      d->pending_reads.swap(still_reads);
      if (!finished.empty()) progressed = true;

      // Resolve finished reads: resolving the awaited resolver enqueues the body's
      // continuation into its OWN queue (same thread checkpoints that queue).
      for (GreenIoWork* rd : finished) {
        Local<Promise::Resolver> res = Local<Promise::Resolver>::New(iso, rd->green_resolver_p);
        if (rd->err != 0) {
          std::string msg = std::string("green_threads gtRead: ") + std::string(strerror(rd->err));
          res->Reject(bctx, v8::Exception::Error(
              String::NewFromUtf8(iso, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
        } else {
          std::string contents(rd->buf, rd->len);
          res->Resolve(bctx, String::NewFromUtf8(iso, contents.c_str(),
                                               v8::NewStringType::kNormal).ToLocalChecked());
        }
        rd->green_resolver_p.Reset();
        rd->consumed.store(true, std::memory_order_release);
        // Handoff wait: the gloop daemon runs GreenIoComplete (flag-only, no
        // green-isolate state) which records pump_done; spin until it hands off,
        // then free exactly once (the one-shot driver's identical pattern).
        while (!rd->pump_done.load(std::memory_order_acquire))
          std::this_thread::yield();
        ::free(rd->buf);
        delete rd;
      }

      // Phase 3 inbound: resolve any conn.read()s the main loop has fed into the
      // endpoint's in_pipe. Pulling the plain chunk here and building a fresh
      // green string at resolve time is the single CoW copy-in of inbound data --
      // no live inbound Handle ever crosses an isolate. A real chunk resolves as a
      // string; EOF (a delivered disconnect) resolves as null, which the body
      // treats as its stream end. Resolving enqueues the continuation the
      // checkpoint below runs -- the same park/resume hand-off as gtRead, on the
      // same main-loop thread that owns the parked body.
      {
        struct Ready { GreenInboundWork* w; std::string payload; bool eof; bool reject; bool aborted; };
        std::vector<Ready> ready;
        std::vector<std::unique_ptr<GreenInboundWork>> in_kept;
        for (auto& w : d->pending_inbound) {
          std::string payload; bool eof = false; bool reject = false; bool aborted = false;
          if (ConduitTryDequeueInbound(w->endpoint_id, payload, &eof, &reject, &aborted))
            ready.push_back({w.release(), std::move(payload), eof, reject, aborted});
          else
            in_kept.push_back(std::move(w));
        }
        d->pending_inbound.swap(in_kept);
        if (!ready.empty()) progressed = true;
        for (auto& rd : ready) {
          v8::Local<v8::Promise::Resolver> res =
              v8::Local<v8::Promise::Resolver>::New(iso, rd.w->green_resolver_p);
          {
            v8::Context::Scope cs(bctx);
            if (rd.reject) {
              if (rd.aborted) {
                // ABORT/CANCEL: reject the parked read with a REAL Error(msg) so
                // the body's await throws, its body Promise rejects, and the
                // caller's Promise.all/spawn settles instead of hanging. The Error
                // keeps its prototype on the green isolate, so PersistResolveCaller
                // (green_threads.cc:3765) rebuilds it faithfully across the
                // isolate via ReconstructError -- real name + message, not {}.
                // Opposite of EOF (which resolves null so the read loop breaks).
                res->Reject(bctx, v8::Exception::Error(v8::String::NewFromUtf8(
                    iso, rd.payload.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
              } else {
                // Graceful close: reject with a plain-data STRING (not an Error):
                // the green->embedding CopyValueAcross structured copy drops an
                // Error's non-enumerable name/message, but plain strings survive
                // byte-for-byte, so the caller's await throws the exact reason.
                res->Reject(bctx, v8::String::NewFromUtf8(
                    iso, "conduit endpoint closed while conn.read() was parked",
                    v8::NewStringType::kNormal).ToLocalChecked());
              }
            } else if (rd.eof) {
              res->Resolve(bctx, v8::Null(iso));
            } else {
              res->Resolve(bctx, v8::String::NewFromUtf8(
                  iso, rd.payload.c_str(), v8::NewStringType::kNormal).ToLocalChecked());
            }
          }
          rd.w->green_resolver_p.Reset();
          delete rd.w;
        }
      }

      // Batch 4 P2: drain the settled promise-bridge queue (the persist mirror
      // of the one-shot drain step). CHOSEN DRAIN POINT (§3.6/§3.7): the
      // pass's fixed order is finished reads -> inbound -> BRIDGES -> in_msgs
      // -> outbound -> PerformCheckpoint, so a settle resolution and a feed
      // delivery that both landed while the body was parked are BOTH resolved
      // before this body's checkpoint resumes it -- deterministic per-pass
      // semantics, NOT cross-queue arrival-order interleaving. Pop under the
      // LEAF lock into a local vector, all V8 work outside it (msgs_mtx
      // discipline; this pass already holds the mutator lock and settled_mtx
      // stays a leaf -- it never takes the mutator lock or any other lock --
      // so the mutator->settled order stays acyclic). Delivery is worker-local:
      // this ONE worker drives every persist body, so every live persist
      // bridge id is in THIS worker's table; a one-shot slot (!is_persist) is
      // requeued for its owner (P1's rule), and a dead persist slot -- whose
      // entry the settle-capture or set-close drop already removed -- is freed
      // here (the global persist-bridge counter moved at the entry's terminal
      // event, not here). The await continuation runs at the checkpoint below
      // (existing scheduler machinery -- no new park/wait).
      {
        std::vector<EmbRpcPromiseSlot*> local;
        {
          std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
          while (!g_emb_rpc_settled_queue.empty()) {
            local.push_back(g_emb_rpc_settled_queue.front());
            g_emb_rpc_settled_queue.pop_front();
            g_emb_rpc_settled_len.fetch_sub(1, std::memory_order_release);
          }
        }
        for (EmbRpcPromiseSlot* slot : local) {
          auto& table = EmbRpcBridgeTable();
          auto it = table.find(slot->id);
          if (it == table.end()) {
            if (!slot->is_persist) {
              // One-shot slot: requeue at the front for its owner.
              std::lock_guard<std::mutex> lk(g_emb_rpc_settled_mtx);
              g_emb_rpc_settled_queue.push_front(slot);
              g_emb_rpc_settled_len.fetch_add(1, std::memory_order_release);
              continue;
            }
            // Dead persist slot (entry dropped at settle capture / set
            // close): free it. No counter move -- the entry's terminal event
            // already decremented g_emb_rpc_persist_bridges.
            delete slot;
            continue;
          }
          std::unique_ptr<GreenEmbRpcBridgeEntry> entry =
              std::move(it->second);
          table.erase(it);
          // Deliver in the body's OWN green ctx (the P1 delivery code): the
          // entry's isolate -- normally the pass's own (shared-heap
          // configuration); the conditional extra scope covers the
          // per-worker-isolate configuration where the bridged body lives on
          // a different green isolate than the body being iterated. (The V8
          // scope objects are stack-only -- private operator new -- so the
          // two branches are explicit rather than heap-managed.)
          v8::Isolate* eiso = entry->iso;
          auto deliver = [&](v8::Isolate* eiso) {
            v8::Local<v8::Context> rctx =
                v8::Local<v8::Context>::New(eiso, entry->ctx_p);
            v8::Local<v8::Promise::Resolver> res =
                v8::Local<v8::Promise::Resolver>::New(eiso, entry->resolver_p);
            v8::Context::Scope cs(rctx);
            if (slot->ok) {
              GreenQueuedMessage qm;
              qm.data.assign(slot->wire.begin(), slot->wire.end());
              qm.shared_array_buffers = std::move(slot->sabs);
              v8::Local<v8::Value> out;
              if (ConduitDeserializeMsg(eiso, rctx, qm, &out)) {
                res->Resolve(rctx, out);
              } else {
                res->Reject(
                    rctx,
                    v8::Exception::Error(v8::String::NewFromUtf8(
                        eiso,
                        "green promise RPC: result deserialization failed",
                        v8::NewStringType::kNormal).ToLocalChecked()));
              }
            } else {
              // Faithful-Error convention of the RPC surface: a plain Error
              // carrying the honest message (the trampoline's error idiom).
              const std::string msg = slot->error.empty()
                                          ? "green promise RPC: embedding "
                                            "promise rejected"
                                          : slot->error;
              res->Reject(
                  rctx,
                  v8::Exception::Error(v8::String::NewFromUtf8(
                      eiso, msg.c_str(), v8::NewStringType::kNormal)
                                           .ToLocalChecked()));
            }
          };
          if (eiso != iso) {
            v8::Isolate::Scope extra_iso(eiso);
            v8::HandleScope extra_hs(eiso);
            deliver(eiso);
          } else {
            deliver(eiso);
          }
          entry->resolver_p.Reset();
          entry->ctx_p.Reset();
          // The entry's terminal event: drop it from the lock-free predicate
          // counter (exactly-once: delivery OR settle-capture/set-close drop).
          g_emb_rpc_persist_bridges.fetch_sub(1, std::memory_order_release);
          delete slot;
          progressed = true;
        }
      }

      // Phase B main->body messages: resolve any conn.recv() the main loop has
      // posted onto the endpoint's pending_in_msgs. Dequeue + deserialize HERE,
      // on the body's own green isolate/context (g_green_driving_body pinned
      // above, AlwaysAllocate held for the whole pass) -- the neutral wire
      // bytes are the only thing that crossed the boundary; no V8 handle does.
      // Resolving enqueues the continuation the checkpoint below runs -- the
      // same park/resume hand-off as the inbound block above, on the same
      // main-loop thread that owns the parked body.
      {
        struct Ready { GreenInMsgWork* w; GreenQueuedMessage qm; std::string abort_msg; bool reject; bool aborted; };
        std::vector<Ready> ready;
        std::vector<std::unique_ptr<GreenInMsgWork>> in_kept;
        for (auto& w : d->pending_in_msgs) {
          GreenQueuedMessage qm; std::string abort_msg; bool reject = false; bool aborted = false;
          if (ConduitTryDequeueInMsg(w->endpoint_id, qm, abort_msg, &reject, &aborted))
            ready.push_back({w.release(), std::move(qm), std::move(abort_msg), reject, aborted});
          else
            in_kept.push_back(std::move(w));
        }
        d->pending_in_msgs.swap(in_kept);
        if (!ready.empty()) progressed = true;
        for (auto& rd : ready) {
          v8::Local<v8::Promise::Resolver> res =
              v8::Local<v8::Promise::Resolver>::New(iso, rd.w->green_resolver_p);
          {
            v8::Context::Scope cs(bctx);
            if (rd.reject) {
              if (rd.aborted) {
                // ABORT/CANCEL: reject with a REAL Error(msg) so the body's
                // await throws faithfully (same contract as the inbound abort).
                res->Reject(bctx, v8::Exception::Error(v8::String::NewFromUtf8(
                    iso, rd.abort_msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
              } else {
                // Graceful close: reject with a plain-data STRING (mirrors the
                // inbound closed branch).
                res->Reject(bctx, v8::String::NewFromUtf8(
                    iso, "conduit endpoint closed while conn.recv() was pending",
                    v8::NewStringType::kNormal).ToLocalChecked());
              }
            } else {
              v8::Local<v8::Value> msg;
              if (ConduitDeserializeMsg(iso, bctx, rd.qm, &msg)) {
                res->Resolve(bctx, msg);
              } else {
                res->Reject(bctx, v8::Exception::Error(v8::String::NewFromUtf8(
                    iso, "green_threads: failed to deserialize posted message",
                    v8::NewStringType::kNormal).ToLocalChecked()));
              }
            }
          }
          rd.w->green_resolver_p.Reset();
          delete rd.w;
        }
      }

      // Batch 5a / B5c: drain the PERSIST inbox (the persist mirror of the
      // one-shot drain step; §2.5 fixed order: reads -> inbound -> bridges ->
      // in_msgs -> GREEN_CALLS -> outbound -> checkpoint). This ONE worker
      // drives every persist body, so every live persist handler id is in
      // THIS worker's table, and the inbox carries ONLY persist-affinity
      // entries by construction (publish routes on is_persist) -- no requeue
      // branch, no foreign entries to hand back. A dead persist entry --
      // whose handler the settle-capture or set-close drop already removed --
      // is freed here. The inbox len atomic is the queue count: moved at
      // push, at this pop, and at the worker-loop reclaim sweep -- exactly
      // once per entry's journey out of the inbox (the pass drain and the
      // reclaim sweep are the only two freeing sites, each deleting its
      // entry exactly once). Leaf-lock pop, all V8 work outside it: the pass
      // holds the mutator lock and nothing ever takes the mutator lock under
      // the leaf (the mutator->inbox-leaf order stays acyclic).
      {
        std::vector<GreenEmbRpcCallWork*> local;
        {
          std::lock_guard<std::mutex> lk(g_emb_rpc_persist_inbox_mtx);
          while (!g_emb_rpc_persist_inbox.empty()) {
            local.push_back(g_emb_rpc_persist_inbox.front());
            g_emb_rpc_persist_inbox.pop_front();
            g_emb_rpc_persist_inbox_len.fetch_sub(1,
                                                  std::memory_order_release);
          }
        }
        for (GreenEmbRpcCallWork* w : local) {
          if (w->kind == GreenEmbRpcCallWork::kHandler ||
              w->kind == GreenEmbRpcCallWork::kSerializeError) {
            auto& htable = EmbRpcHandlerTable();
            auto hit = htable.find(w->handler_id);
            if (hit == htable.end()) {
              // Dead persist handler (settle-capture / set-close drop already
              // removed it): free. No body counter move -- pending_green_calls
              // is the settle drop's to decrement; the inbox len already moved
              // at the pop above.
              delete w;
              continue;
            }
            // Pin g_green_driving_body to the OWNER body for the invocation
            // window (a handler that registers another handler or bridges a
            // Promise attributes to the body that owns it). The owner is in
            // rs->parked while its handler entry is live (the settle-capture
            // drop removed the entry at settle); a missing owner still
            // delivers -- the entry's own ctx rides the handler entry.
            GreenCallData* owner = nullptr;
            for (GreenCallData* bd : rs->parked)
              if (bd->gt == w->affinity.gt) {
                owner = bd;
                break;
              }
            v8::Isolate* eiso = hit->second->iso;
            auto deliver = [&]() {
              GreenCallData* const prior_drv = g_green_driving_body;
              if (owner != nullptr) g_green_driving_body = owner;
              EmbRpcInvokeHandlerWork(w, hit->second.get());
              g_green_driving_body = prior_drv;
            };
            if (eiso != iso) {
              v8::Isolate::Scope extra_iso(eiso);
              v8::HandleScope extra_hs(eiso);
              deliver();
            } else {
              deliver();
            }
          } else {
            // kInstanceClosed / kInstanceError: inert-ify the worker-local
            // cache entry (subsequent proxy method calls throw the honest
            // "is closed" error). An unseen id is a no-op.
            auto& cache = EmbRpcInstanceCache();
            auto cit = cache.find(w->instance_id);
            if (cit != cache.end()) cit->second->inert = true;
          }
          // Terminal event of the queued entry (the inbox len already moved
          // at the pop above -- no second counter move).
          delete w;
          progressed = true;
        }
      }

      // Advance the body: run queued continuations. It may await again (-> parked)
      // or settle (its settle reaction captures settle_value_p here).
      // Phase 4 outbound backpressure: resolve the conn.write()s the driving body
      // parked on. This pass was armed off the res 'drain' event (the only wake
      // signal, from lib/green_threads.js), so downstream capacity is free --
      // resolving each parked write lets the body's `await conn.write()` return so
      // its loop writes the next chunk into the freed out_pipe slot. Mirror the
      // pending_read handling above: drain the works into a local, resolve each,
      // then free them. The body re-parks automatically if its retry still
      // overflows (write() re-checks budget), so resolving unconditionally is safe
      // and mirrors inbound. The parked chunk is already in the main loop's
      // out_overflow and is relayed to res independently, so no chunk drops here.
      {
         std::vector<std::unique_ptr<GreenOutboundWork>> done;
         done.swap(d->pending_outbound);
         if (!done.empty()) progressed = true;
         for (auto& w : done) {
           v8::Local<v8::Promise::Resolver> res =
               v8::Local<v8::Promise::Resolver>::New(iso, w->green_resolver_p);
           // ABORT/CANCEL: reject the parked write so the body's await throws
           // (mirrors the inbound abort branch + PersistResolveCaller fidelity);
           // a normal res 'drain' resolve still resolves it. Match by the reserved
           // endpoint_id; ConduitEndpointAborted reads main-loop-only state.
           std::string amsg;
           if (ConduitEndpointAborted(w->endpoint_id, amsg)) {
             res->Reject(bctx, v8::Exception::Error(v8::String::NewFromUtf8(
                 iso, amsg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
           } else {
             res->Resolve(bctx, v8::Undefined(iso));
           }
           w->green_resolver_p.Reset();
         }
      }

      d->body_mq_p->PerformCheckpoint(iso);
      g_green_driving_body = prior;
      g_emb_rpc_body_ctx = prior_body_ctx;

      if (!d->async_settled && !d->async_promise_p.IsEmpty()) {
        Local<Promise> p = Local<Promise>::New(iso, d->async_promise_p);
        const Promise::PromiseState state = p->State();
        if (state != Promise::PromiseState::kPending) {
          d->async_settled = true;
          settled = true;
          rejected = (state == Promise::PromiseState::kRejected);
        }
      }

      if (settled) {
        // --- Settle hand-off capture (worker/green side; Batch 2) -------------
        // Read the settle value into a thread-crossable GreenIR tree while the
        // green isolate is current, plus faithful-Error reconstruction metadata
        // (an Error's name/message are non-enumerable -- the structural copy
        // drops them and the caller would reject with {}). Main rebuilds the
        // value on the embedding isolate in PersistResolveCallerFromIR; the
        // green isolate is never re-entered on the main thread after this.
        d->settle_is_error = rejected;
        if (!d->settle_value_p.IsEmpty()) {
          Local<Value> gval = Local<Value>::New(iso, d->settle_value_p);
          if (rejected && gval->IsObject() && !gval->IsArray()) {
            Local<String> name_key = String::NewFromUtf8(
                iso, "name", v8::NewStringType::kNormal).ToLocalChecked();
            Local<String> msg_key = String::NewFromUtf8(
                iso, "message", v8::NewStringType::kNormal).ToLocalChecked();
            Local<Value> name_v, msg_v;
            if (Local<Object>::Cast(gval)->Get(bctx, name_key).ToLocal(&name_v) &&
                name_v->IsString() &&
                Local<Object>::Cast(gval)->Get(bctx, msg_key).ToLocal(&msg_v) &&
                msg_v->IsString()) {
              String::Utf8Value nv(iso, name_v);
              d->settle_err_name.assign(*nv, nv.length());
              String::Utf8Value mv(iso, msg_v);
              d->settle_err_msg.assign(*mv, mv.length());
              d->settle_err_recon = true;
            }
          }
          if (!d->settle_err_recon) {
            std::unordered_map<uint64_t, GreenIR*> by_addr;
            d->settle_ir = GreenCapture(iso, bctx, gval, by_addr);
          }
        }
        // Green-side release: every green-rooted member dies HERE (the worker
        // owns the green isolate). The emb-rooted caller handles die on main in
        // PersistResolveCallerFromIR; the worker's final `delete d` (handed
        // accounting, after the caller_resolved ack) then disposes only empty
        // Persistents. context_p before body_mq_p mirrors the struct-declaration
        // destruction order (the queue must outlive its context).
        d->async_promise_p.Reset();
        d->settle_value_p.Reset();
        d->fn_p.Reset();
        d->args_p.clear();
        d->context_p.Reset();
        d->body_mq_p.reset();
        // Batch 4 P2: drop this body's undelivered bridge entries alongside
        // the green-side release above. A body that settled can never observe
        // a bridge result: its private microtask queue (body_mq_p, just
        // reset) is going away, so delivering a late settle to its resolver
        // would enqueue reaction jobs onto a dead queue. Resetting the entry
        // Persistents here (inside this body's isolate/handle scope, still
        // live, on the worker-owned green heap) makes every later settle a
        // dead-id drop (the pass drain / worker-loop sweep free the slot).
        // Each drop is the entry's terminal event -> decrement the predicate
        // counter exactly once (delivery already erased + decremented
        // delivered entries, so they are simply absent here).
        if (!d->bridge_ids.empty()) {
          auto& table = EmbRpcBridgeTable();
          for (uint64_t bid : d->bridge_ids) {
            auto it = table.find(bid);
            if (it != table.end()) {
              it->second->resolver_p.Reset();
              it->second->ctx_p.Reset();
              table.erase(it);
              g_emb_rpc_persist_bridges.fetch_sub(
                  1, std::memory_order_release);
            }
          }
          d->bridge_ids.clear();
        }
        // Batch 5a: drop this body's undelivered handler registrations (the
        // settle-capture mirror of bridge_ids above). A settled body can
        // never observe a handler invocation; queued persist-inbox entries for
        // the dropped ids are dead-id drops at the pass drain / worker-loop
        // sweep (which free the work entry; the inbox len atomic already moved
        // at the pop / sweep erase -- it counts QUEUED entries, not
        // registrations).
        // Each drop is the handler's terminal event -> decrement the body's
        // pending_green_calls exactly once.
        // B5d one-way unsubscribe: mark the ids dead so the emb wrapper
        // (GreenEmbRpcHandlerCb) void-frees a late emit at the source instead
        // of serializing + queuing it for a dead-id drop. No gt retire here:
        // persist affinity never wakes a body gt (the publish persist branch
        // wakes the process-lifetime descriptor).
        EmbRpcMarkHandlersDead(d->green_call_handler_ids);
        if (!d->green_call_handler_ids.empty()) {
          auto& htable = EmbRpcHandlerTable();
          for (uint64_t hid : d->green_call_handler_ids) {
            auto it = htable.find(hid);
            if (it != htable.end()) {
              it->second->fn_p.Reset();
              it->second->ctx_p.Reset();
              htable.erase(it);
              d->pending_green_calls.fetch_sub(
                  1, std::memory_order_release);
            }
          }
          d->green_call_handler_ids.clear();
        }
        // Bridged emb-Promise reactions (pending_emb): v1 LEAKS them by design
        // (the same re.release() convention PersistFreeBody used). Draining one
        // would require the worker to enter the emb isolate (CopyValueAcross
        // src=emb) while the main loop runs concurrently -- forbidden by the
        // ownership matrix -- and no Batch 2 surface produces a reaction (a
        // conduit body cannot bridge an emb Promise yet). A late reaction's
        // persistent branch wakes the worker (a harmless spurious pass) and
        // never touches r->data, so the leak is UAF-free. Batch 3 moves
        // emb-side marshalling behind the RPC pump, which owns the drain point.
        for (std::unique_ptr<GreenEmbReact>& re : d->pending_emb) re.release();
        d->pending_emb.clear();
      }
    }
    if (settled) {
      // Hand off to main under the set's handoff mutex: push the body onto
      // resolve_q and dedup the settle send. Both this push and the settle cb's
      // swap+clear run under handoff_mtx, so a push racing the cb can never lose
      // its notification.
      rs->handed.push_back(d);
      bool need_send = false;
      {
        std::lock_guard<std::mutex> lk(rs->handoff_mtx);
        rs->resolve_q.push_back(d);
        if (!rs->settle_sent.exchange(true, std::memory_order_acq_rel))
          need_send = true;
      }
      if (need_send) uv_async_send(&rs->settle);
      progressed = true;
    } else {
      still.push_back(d);
    }
  }
  rs->parked.swap(still);
  // Burst re-drain: a parked body whose conn.read() endpoint still holds
  // buffered chunks (fed faster than consumed, so several feeds coalesced into
  // one wake) is re-passed on the next worker iteration -- one chunk batch per
  // iteration, FIFO, no spin (each re-pass dequeues at least one chunk, so the
  // flag keeps the worker looping instead of parking).
  if (!progressed) {
    for (GreenCallData* d : rs->parked) {
      if (d->async_settled) continue;
      for (auto& w : d->pending_inbound)
        if (ConduitPeekInbound(w->endpoint_id)) { progressed = true; break; }
      if (progressed) break;
    }
  }

  // Handed accounting: free finished orphan reads, then delete each body once
  // main has resolved its caller Promise (the caller_resolved ack). No V8 API
  // runs here -- flag reads, frees, and worker-side Persistent disposal only --
  // so no mutator lock or isolate scope is taken.
  {
    std::vector<GreenCallData*> kept;
    for (GreenCallData* d : rs->handed) {
      // Orphan reads (a fire-and-forget gtRead submitted before settle): the
      // body is gone, so a finished read is freed WITHOUT resolving (its
      // resolver is dead); an unfinished read stays queued until its completion
      // lands -- GreenIoComplete's pump_done write always targets a live
      // GreenIoWork, so freeing here can never race an in-flight completion.
      if (!d->pending_reads.empty()) {
        std::vector<std::unique_ptr<GreenIoWork>> kept_reads;
        for (auto& rd : d->pending_reads) {
          if (rd->finished.load(std::memory_order_acquire) &&
              rd->pump_done.load(std::memory_order_acquire)) {
            ::free(rd->buf);
            continue;  // the unique_ptr frees the work (green-side disposal)
          }
          kept_reads.push_back(std::move(rd));
        }
        d->pending_reads.swap(kept_reads);
      }
      if (d->pending_reads.empty() &&
          d->caller_resolved.load(std::memory_order_acquire)) {
        if (d->gt != nullptr) { delete d->gt; d->gt = nullptr; }
        delete d;  // every remaining member is already Reset (green by the
                   // worker at settle, emb by main in the settle cb)
        rs->completed_count++;
        progressed = true;
      } else {
        kept.push_back(d);
      }
    }
    rs->handed.swap(kept);
  }

  // Set-done: every body resolved AND freed -> drop the set from the worker
  // mirror FIRST (the worker's last touch of it), then signal main. The settle
  // cb runs PersistReleaseSet (drive-count + arm-list bookkeeping) and closes
  // both handles; the final close cb deletes the set.
  if (rs->completed_count >= rs->total_bodies &&
      !rs->all_done.load(std::memory_order_acquire)) {
    {
      std::lock_guard<std::mutex> lk(g_persist_worker_mtx);
      for (auto it = g_persist_sets_worker.begin();
           it != g_persist_sets_worker.end(); ++it)
        if (*it == rs) { g_persist_sets_worker.erase(it); break; }
    }
    // Batch 4 P2 set-close bridge drop (option (a), belt-and-suspenders):
    // the settle-capture drop already removed EVERY entry of a settled body,
    // and every body of this set settled before set-done -- so this sweep is
    // normally a no-op. It guarantees the invariant that no table entry
    // outlives its set on this worker: a late settle then finds no id and is
    // dropped at drain (the pass drain / worker-loop sweep free the slot --
    // no leak per settle, no UAF, no hang). Resetting the Persistents needs
    // no isolate scope here, matching the handed-accounting `delete d`
    // disposal just above (worker-owned green heap; the pass's
    // AlwaysAllocate window is still held).
    {
      auto& table = EmbRpcBridgeTable();
      for (auto it = table.begin(); it != table.end();) {
        if (it->second->owner_set == rs) {
          it->second->resolver_p.Reset();
          it->second->ctx_p.Reset();
          it = table.erase(it);
          g_emb_rpc_persist_bridges.fetch_sub(1, std::memory_order_release);
        } else {
          ++it;
        }
      }
    }
    // Batch 5a set-close handler drop (belt-and-suspenders mirror of the
    // bridge sweep above): the settle-capture drop already removed EVERY
    // handler of every settled body of this set -- normally a no-op. It
    // guarantees no handler table entry outlives its set on this worker: a
    // late green-calls entry then finds no id and is a dead-id drop at the
    // pass drain / worker-loop sweep.
    {
      auto& htable = EmbRpcHandlerTable();
      for (auto it = htable.begin(); it != htable.end();) {
        if (it->second->affinity.set == rs) {
          it->second->fn_p.Reset();
          it->second->ctx_p.Reset();
          it = htable.erase(it);
        } else {
          ++it;
        }
      }
    }
    rs->all_done.store(true, std::memory_order_release);
    uv_async_send(&rs->settle);
  }

  for (Isolate* iso : rs->gc_isos) node::GreenLeaveAlwaysAllocation(iso);
  g_green_drive_depth.fetch_sub(1, std::memory_order_relaxed);
  return progressed;
}

// Final-handle callback: when BOTH uv handles are closed, delete the set. The
// set holds both handles and uv_close is async -- rs must outlive libuv's close
// processing of each. libuv does not re-touch handle memory after a close cb
// returns (the same contract the old single-handle arm cb relied on when it
// erased + freed rs from inside it). close_count starts at 2 (arm + settle).
static void GreenPersistSetCloseCb(uv_handle_t* h) {
  GreenResumeSet* rs = static_cast<GreenResumeSet*>(h->data);
  if (rs->close_count.fetch_sub(1, std::memory_order_acq_rel) == 1) delete rs;
}

// Set-done teardown (main loop, from the settle cb): drop the set out of the
// broadcast/arm lists and close both uv handles; the final close cb frees rs.
// The worker has ALREADY removed the set from its mirror list and freed every
// body before setting all_done, so nothing else touches the bodies here. The
// GC-free windows were released by the worker's final pass, and the shared
// isolate cache is process-lifetime now (Risk 2: per-set teardown must NOT
// reset it -- only supersede/dispose paths do).
static void PersistReleaseSet(GreenResumeSet* rs) {
  {
    std::lock_guard<std::mutex> lk(g_persist_arms_mtx);
    for (auto it = g_persist_arms.begin(); it != g_persist_arms.end(); ++it)
      if (*it == &rs->arm) { g_persist_arms.erase(it); break; }
  }
  if (g_persistent_drive_count.load(std::memory_order_acquire) > 0)
    g_persistent_drive_count.fetch_sub(1, std::memory_order_release);
  for (auto it = g_persist_sets.begin(); it != g_persist_sets.end(); ++it)
    if (*it == rs) { g_persist_sets.erase(it); break; }
  // Batch 3: this set no longer needs RPC service. Set-done means every body
  // settled and was freed by the worker BEFORE it signalled, so no RPC from
  // this set can still be in flight; the detached async handle stays armed
  // but inert (unref'd, never closed -- see its declaration).
  g_emb_rpc_persist_set_count.fetch_sub(1, std::memory_order_release);
  EmbRpcRefreshServiceActive();
  uv_close(reinterpret_cast<uv_handle_t*>(&rs->arm), GreenPersistSetCloseCb);
  uv_close(reinterpret_cast<uv_handle_t*>(&rs->settle), GreenPersistSetCloseCb);
}

// Settle hand-off callback (main loop): resolve every caller Promise the worker
// handed off -- rebuilding each value from the worker-captured GreenIR on the
// embedding isolate, NEVER touching the green isolate -- then, if the worker
// signalled set-done, tear the set down. When callers were resolved but the set
// is not done (orphan reads still in flight), wake the worker so its handed
// accounting can free the bodies and re-check completion.
static void GreenPersistSettleCallback(uv_async_t* handle) {
  GreenResumeSet* rs = static_cast<GreenResumeSet*>(handle->data);
  std::vector<GreenCallData*> batch;
  {
    std::lock_guard<std::mutex> lk(rs->handoff_mtx);
    batch.swap(rs->resolve_q);
    rs->settle_sent.store(false, std::memory_order_release);
  }
  for (GreenCallData* d : batch) PersistResolveCallerFromIR(d);
  if (rs->all_done.load(std::memory_order_acquire)) {
    PersistReleaseSet(rs);
    return;
  }
  if (!batch.empty()) {
    // The caller_resolved acks are visible to the worker now; wake it through
    // the same flag+descriptor protocol as every other wake source.
    g_persist_wake.store(true, std::memory_order_release);
    if (g_persistent_drive_scheduler != nullptr && g_persist_wake_gt != nullptr)
      g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt);
  }
}

static void GreenPersistArmCallback(uv_async_t* handle) {
  // Feed/drain/close/abort wake (Batch 2): the arm handle is the main-loop
  // relay for every persistent wake source -- set the lock-free predicate flag
  // and Reactivate the dedicated process-lifetime wake descriptor, so the
  // global worker's WaitForReactivationWithPred returns and its next pass
  // re-checks every live set. The pass itself (reads/conduit dequeue +
  // checkpoint + settle hand-off) runs on the worker, never on the main loop.
  // rs (handle->data) stays valid until its set-done close cbs run; the worker
  // mirror list keeps the worker's own view in sync at set-done.
  (void)handle;
  g_persist_wake.store(true, std::memory_order_release);
  if (g_persistent_drive_scheduler != nullptr && g_persist_wake_gt != nullptr)
    g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt);
}

// --- The global persistent-drive worker (Batch 2) ----------------------------

// The worker loop: consume the wake flag, drain reactivations (clearing the
// wake descriptor's dedup gate), snapshot the live sets under the mirror mutex,
// and run one pass per set. Park only on a no-progress pass with no wake flag
// set; the park predicate is atomics-only (WaitForReactivationWithPred evaluates
// it under react_mutex_, so it must touch no other lock).
static void PersistentDriveWorkerMain() {
  g_persistent_drive_active.store(true, std::memory_order_release);
  while (!g_persistent_worker_stop.load(std::memory_order_acquire)) {
    g_persist_wake.store(false, std::memory_order_release);
    if (g_persistent_drive_scheduler != nullptr)
      g_persistent_drive_scheduler->DrainReactivations();
    std::vector<GreenResumeSet*> sets;
    {
      std::lock_guard<std::mutex> lk(g_persist_worker_mtx);
      sets = g_persist_sets_worker;
    }
    bool progressed = false;
    for (GreenResumeSet* rs : sets)
      if (PersistentDriveSetPass(rs)) progressed = true;
    // Batch 4 P2: reclaim dead persist bridge slots (a settle that landed
    // after its body's table entry was dropped -- settle capture or set
    // close). Runs even when no set is live, so a stranded slot can never
    // outlive the last set (no leak per settle).
    EmbRpcReclaimDeadPersistSlots();
    // Batch 5a: reclaim dead persist green-call entries (queued entries whose
    // handler the settle-capture / set-close drop already removed; instance
    // notifications are dead when no persistent set is live). Same
    // runs-even-when-no-set discipline as the bridge sweep above.
    EmbRpcReclaimDeadGreenCallSlots();
    // A wake that arrived during the passes (flag set after the consume) keeps
    // the worker looping without parking.
    if (progressed || g_persist_wake.load(std::memory_order_acquire)) continue;
    if (g_persistent_worker_stop.load(std::memory_order_acquire)) break;
    if (g_persistent_drive_scheduler != nullptr)
      g_persistent_drive_scheduler->WaitForReactivationWithPred([] {
        return g_persist_wake.load(std::memory_order_acquire) ||
               g_persistent_worker_stop.load(std::memory_order_acquire) ||
               // Batch 4 P2: a settled persist bridge slot may be queued for
               // a body of a live set (the persist mirror of the P1 one-shot
               // predicate extension). The predicate runs under react_mutex_
               // and may touch ONLY atomics, so "any body in a live set has
               // an undelivered bridge" is the process-global
               // g_emb_rpc_persist_bridges count (the per-body counters live
               // behind the set/parked vectors, which the predicate must not
               // take). g_persist_wake stays coherent: every persist wake
               // source stores it true BEFORE Reactivating the wake
               // descriptor, and the worker clears it at the top of each
               // iteration; the reaction's direct wake is the primary signal,
               // this clause is the steal-proof backstop (a settle that raced
               // the park can never strand: the queued slot keeps both
               // counters up until the pass drain delivers or frees it).
               (g_emb_rpc_settled_len.load(std::memory_order_acquire) > 0 &&
                g_emb_rpc_persist_bridges.load(std::memory_order_acquire) >
                    0) ||
               // Batch 5a / B5c: a queued persist-affinity entry may be
               // waiting for a live set's body (the handler wrapper fired on
               // an emb owner and woke through g_persist_wake_gt, but this
               // clause is the steal-proof backstop -- the persist inbox len
               // stays up until the pass drain pops or the reclaim sweep
               // frees the entry). Atomics-only, like every clause here.
               g_emb_rpc_persist_inbox_len.load(std::memory_order_acquire) > 0;
      });
  }
  g_persistent_drive_active.store(false, std::memory_order_release);
}

// Create the process-lifetime scheduler + wake descriptor + worker thread on
// first use (main thread, from PersistDrive -- before any body primes, so every
// body's drive_sched binding targets a live scheduler). The worker is a plain
// std::thread parked on the scheduler's react cv: it never keeps the process
// alive by itself and is joined at process teardown
// (StopPersistentDriveWorkerOnExit). Only the per-set ref'd uv handles can keep
// the loop alive -- preserved as before (Risk 7).
static void EnsurePersistentDriveWorker(Isolate* green) {
  std::call_once(g_persist_worker_once, [&] {
    vi::Isolate* vi_green = reinterpret_cast<vi::Isolate*>(green);
    g_persistent_drive_scheduler = new vi::GreenScheduler(vi_green);
    g_persist_wake_gt = new vi::GreenThread(vi_green);
    g_persist_worker_thread = std::thread(PersistentDriveWorkerMain);
  });
}

// env->AtExit hook (registered BEFORE StopGloopDaemonOnExit -> runs AFTER the
// gloop daemon has stopped -- in-flight reads drain through it first, so the
// worker's pump_done handoff waits can never spin on a dead daemon -- and
// BEFORE DisposeWorkerIsolatesOnExit / DisposeGreenIsolate, since the worker
// drives green JS on those isolates). The stop flag + Shutdown's notify_all
// un-park the worker; Reactivate calls after Shutdown are skipped (stopping_
// guard -- no resurrection). Join, then free the process-lifetime objects.
static void StopPersistentDriveWorkerOnExit(void* /*arg*/) {
  if (g_persistent_drive_scheduler == nullptr) return;  // worker never started
  g_persistent_worker_stop.store(true, std::memory_order_release);
  g_persist_wake.store(true, std::memory_order_release);
  g_persistent_drive_scheduler->Shutdown();
  if (g_persist_worker_thread.joinable()) g_persist_worker_thread.join();
  delete g_persistent_drive_scheduler;
  g_persistent_drive_scheduler = nullptr;
  if (g_persist_wake_gt != nullptr) {
    delete g_persist_wake_gt;
    g_persist_wake_gt = nullptr;
  }
}

// green_threads.__drive_persist(tasks): run async bodies persistently. Returns
// an array of caller-facing Promises (one per body) immediately; the green-async
// bodies are published to the GLOBAL persistent-drive worker (Batch 2), which
// resumes them across ticks when their reads/feeds complete and settles their
// Promises through the settle hand-off (worker captures the GreenIR, main
// resolves the caller). A body with no outstanding I/O settles within a worker
// pass shortly after this call -- there is no first pass on the main loop.
static void PersistDrive(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  // Batch 3 defensive marker: this entry point runs on the Node main-loop
  // thread (the prime below executes here) -- see g_emb_rpc_on_main_thread.
  g_emb_rpc_on_main_thread = true;
  HandleScope scope(isolate);
  Local<Context> ctx = isolate->GetCurrentContext();
  if (!args[0]->IsArray()) {
    ThrowTypeError(isolate, "green_threads.__drive_persist(tasks): tasks must be an array of [fn, ...args]");
    return;
  }
  Local<Array> tasks = Local<Array>::Cast(args[0]);
  const uint32_t n = tasks->Length();

  std::vector<Local<Function>> fns;
  std::vector<Local<Array>> task_arrays;
  fns.reserve(n); task_arrays.reserve(n);
  for (uint32_t i = 0; i < n; i++) {
    Local<Value> item;
    if (!tasks->Get(ctx, i).ToLocal(&item) || !item->IsArray()) {
      ThrowTypeError(isolate, "green_threads.__drive_persist(tasks): each task must be an array [fn, ...args]");
      return;
    }
    Local<Array> task = Local<Array>::Cast(item);
    Local<Function> fn;
    if (!task->Get(ctx, 0).As<Function>().ToLocal(&fn) || !GTIsAsyncFunction(isolate, fn)) {
      ThrowTypeError(isolate, "green_threads.__drive_persist(tasks): each body must be an async function");
      return;
    }
    fns.push_back(fn); task_arrays.push_back(task);
  }

  if (!GreenHeapEnabled()) {
    // Phase 0 persists only on the green shared-heap path; serial mode has no
    // green isolate to park/resume a body on.
    ThrowTypeError(isolate, "green_threads.__drive_persist(tasks): requires GT_SHARED_HEAP=1");
    return;
  }

  g_persistent_drive_count.fetch_add(1, std::memory_order_acq_rel);
  // The persistent path re-arms via uv_async, not Reactivate: pin the shared
  // drive scheduler null so a read submitted during setup binds no owner.
  // (Batch 2: reads instead bind the BODY's drive_sched -- the persistent
  // scheduler ensured below -- at body creation.)
  g_async_drive_scheduler = nullptr;

  Isolate* green = GetGreenIsolate(isolate);
  // Create the process-lifetime worker + scheduler + wake descriptor BEFORE any
  // prime: every body's drive_sched binding targets this scheduler, and read
  // completions must find it live to wake the worker.
  EnsurePersistentDriveWorker(green);
  // Batch 3 detached-mode RPC service: arm the main-thread service async once
  // (PersistDrive is main-thread only, so the lazy arm needs no lock). It is
  // UNREF'd -- the per-set ref'd arms created below stay the loop-alive
  // anchors while a body can be blocked on an RPC (Risk 7); see the handle's
  // declaration for why it is never closed.
  if (!g_emb_rpc_detached_armed.load(std::memory_order_acquire)) {
    if (uv_async_init(uv_default_loop(), &g_emb_rpc_detached_async,
                      GreenEmbRpcDetachedCb) != 0) {
      g_persistent_drive_count.fetch_sub(1, std::memory_order_release);
      ThrowTypeError(isolate,
                     "green_threads.__drive_persist: uv_async_init failed "
                     "(RPC service handle)");
      return;
    }
    g_emb_rpc_detached_async.data = isolate;
    uv_unref(reinterpret_cast<uv_handle_t*>(&g_emb_rpc_detached_async));
    g_emb_rpc_detached_armed.store(true, std::memory_order_release);
  }
  node::GreenEnterAlwaysAllocation(green);
  EnsureGreenContext(isolate, ctx);
  const bool per_worker = AsyncWorkerIsolatesEnabled();
  if (per_worker) {
    EnsureWorkerIsolates(isolate, ctx, static_cast<int>(n));
  }
  GreenCaptureEmbLoader(isolate, ctx);
  // Release the Genesis-time windows; the drive pass re-arms them each turn so GC
  // can run while bodies are parked.
  node::GreenLeaveAlwaysAllocation(green);
  for (Isolate* wiso : g_worker_isolates) node::GreenLeaveAlwaysAllocation(wiso);
  g_worker_isolate_count = 0;

  // Build each body, running it green to its first await. The prime is the ONLY
  // green JS the main loop ever runs for a persistent body (Batch 2): it holds
  // the coarse mutator lock so it cannot interleave with the worker driving an
  // earlier set -- or a one-shot round's workers -- on the shared green heap.
  std::vector<GreenCallData*> datas(n);
  std::vector<Isolate*> gc_isos{green};
  for (Isolate* wiso : g_worker_isolates) gc_isos.push_back(wiso);
  {
    ScopeMut mutator(&g_green_mutator_lock);
    for (uint32_t i = 0; i < n; i++) {
      // A body that captures a bridled Node core module (os/path/crypto/fs/...)
      // resolves its members against the green realm, whose native-context root is
      // null -> any member access FATALs, so route those onto the embedding realm
      // (SetupAndRunAsyncBody), where Node's async bindings live; they settle through
      // Node's loop and are not persisted. Pure gtRead bodies stay green and are
      // driven persistently below.
      if (BodyNeedsEmbeddingRealm(isolate, ctx, fns[i])) {
        datas[i] = SetupAndRunAsyncBody(isolate, ctx, fns[i], task_arrays[i]);
        continue;
      }
      Isolate* body_green = green;
      if (per_worker && g_worker_isolate_count > 0) {
        int idx = static_cast<int>(i) % g_worker_isolate_count;
        body_green = g_worker_isolates[idx < 0 ? idx + g_worker_isolate_count : idx];
      }
      datas[i] = SetupAndRunGreenAsyncBody(isolate, ctx, body_green, fns[i],
                                           task_arrays[i],
                                           g_persistent_drive_scheduler);
    }
  }

  std::vector<GreenCallData*> parked;
  for (uint32_t i = 0; i < n; i++)
    if (datas[i]->async_green) parked.push_back(datas[i]);

  // Caller-facing Promises (one per body) -- settle on later worker passes via
  // the settle hand-off (the worker captures the GreenIR; main resolves).
  Local<Array> rows = Array::New(isolate, n);
  for (uint32_t i = 0; i < n; i++) {
    GreenCallData* d = datas[i];
    {
      v8::Isolate::Scope iso_scope(d->caller_isolate);
      HandleScope hs(d->caller_isolate);
      Local<Promise::Resolver> resolver =
          Local<Promise::Resolver>::New(d->caller_isolate, d->caller_resolver_p);
      rows->Set(ctx, i, resolver->GetPromise()).Check();
    }
  }

  if (parked.empty()) {
    // No green-async bodies (every task routed to the embedding realm): nothing
    // to publish -- the emb-realm bodies settle through their own reactions on
    // the normal Node loop.
    if (g_persistent_drive_count.load(std::memory_order_acquire) > 0)
      g_persistent_drive_count.fetch_sub(1, std::memory_order_release);
    args.GetReturnValue().Set(rows);
    return;
  }

  auto rs = std::make_unique<GreenResumeSet>();
  rs->gc_isos = std::move(gc_isos);
  rs->parked = std::move(parked);
  rs->total_bodies = static_cast<int>(rs->parked.size());
  if (uv_async_init(uv_default_loop(), &rs->arm, GreenPersistArmCallback) != 0) {
    g_persistent_drive_count.fetch_sub(1, std::memory_order_release);
    ThrowTypeError(isolate, "green_threads.__drive_persist: uv_async_init failed");
    return;
  }
  rs->arm.data = rs.get();
  rs->armed = true;
  if (uv_async_init(uv_default_loop(), &rs->settle, GreenPersistSettleCallback) != 0) {
    // The arm is open but the set was never registered: hand rs to the arm's
    // close_cb (uv_close defers the cb, so rs must outlive this frame -- the
    // dangling-closing-handles SIGABRT the old code documented) and unwind the
    // drive count.
    g_persistent_drive_count.fetch_sub(1, std::memory_order_release);
    uv_close(reinterpret_cast<uv_handle_t*>(&rs->arm), [](uv_handle_t* h) {
      delete static_cast<GreenResumeSet*>(h->data);
    });
    rs.release();
    ThrowTypeError(isolate, "green_threads.__drive_persist: uv_async_init failed");
    return;
  }
  rs->settle.data = rs.get();
  rs->settle_armed = true;

  {
    std::lock_guard<std::mutex> lk(g_persist_arms_mtx);
    g_persist_arms.push_back(&rs->arm);
  }
  g_persist_sets.push_back(rs.get());
  // Batch 3: the set is live -> RPC service must be armed so a resumed body's
  // require()/bridged call enqueues AND gets answered (main-thread detached
  // service; a one-shot pump may also be live -- both serialize on
  // g_emb_rpc_service_mtx). Increment BEFORE publishing to the worker: the
  // worker's first pass can resume a body into its first require() the
  // instant it wakes.
  g_emb_rpc_persist_set_count.fetch_add(1, std::memory_order_release);
  EmbRpcRefreshServiceActive();
  // Publish to the worker (mirror list), then wake it: the worker's first pass
  // checkpoints the freshly primed bodies (settling any that need no I/O) and
  // drives reads already finished during setup -- there is NO first pass on the
  // main loop anymore. Ownership of rs passes to the close-cb chain: it is
  // deleted once BOTH handles are closed at set-done.
  {
    std::lock_guard<std::mutex> lk(g_persist_worker_mtx);
    g_persist_sets_worker.push_back(rs.get());
  }
  rs.release();  // unique_ptr must not also free rs; the close chain owns it.
  g_persist_wake.store(true, std::memory_order_release);
  g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt);
  args.GetReturnValue().Set(rows);
}

}  // namespace

// Public API
// ====================================================================

// green_threads.spawnAll(tasks)
// tasks: array of [fn, ...args] entries.
// Returns: array of each body's return value, in task order. Bodies run
// cooperatively to completion; a body that calls green_threads.yield() lets the
// others run in between.
void SpawnAll(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);

  if (!args[0]->IsArray()) {
    ThrowTypeError(isolate, "green_threads.spawnAll(tasks): "
                                "first argument must be an array of [fn, ...args]");
    return;
  }
  Local<Array> tasks = Local<Array>::Cast(args[0]);
  bool threw = false;
  Local<Array> results =
      RunTasks(isolate, isolate->GetCurrentContext(), tasks, &threw);
  // A body or task threw: the pending exception propagates to the JS caller, so
  // do not Set a return value (doing so would clear it).
  if (threw) return;
  args.GetReturnValue().Set(results);
}

// green_threads.spawn(fn, ...args)
// Convenience wrapper spawning a single green thread. Returns the body result.
void Spawn(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);

  if (!args[0]->IsFunction()) {
    ThrowTypeError(isolate, "green_threads.spawn(fn, ...args): "
                                "first argument must be a function");
    return;
  }

  const uint32_t argc = args.Length();
  Local<Context> ctx = isolate->GetCurrentContext();
  Local<Array> tasks = Array::New(isolate, 1);
  Local<Array> task = Array::New(isolate, argc);
  task->Set(ctx, 0, args[0]).Check();
  for (uint32_t i = 1; i < argc; i++) {
    task->Set(ctx, i, args[i]).Check();
  }
  tasks->Set(ctx, 0, task).Check();

  bool threw = false;
  Local<Array> results = RunTasks(isolate, ctx, tasks, &threw);
  // A body threw: the pending exception propagates to the JS caller.
  if (threw) return;
  if (results->Length() == 0) {
    args.GetReturnValue().SetUndefined();
  } else {
    args.GetReturnValue().Set(results->Get(ctx, 0).ToLocalChecked());
  }
}

// green_threads.__concurrent_entry(n) -> { count, concurrent, results_ok }
//
// M1 architecture probe: proves that `n` OS worker threads can Enter the SAME
// green isolate *simultaneously*, each holding a green entry frame. This
// exercises the green_thread_mode_ entry path in Isolate::Enter/Exit -- per
// worker keeps its own EntryStackItem chain in its PerIsolateThreadData, so the
// change that makes concurrent multi-mutator entry possible (see
// GT-OS-WORKER-POOL-PLAN.md).
//
// Each worker thread:
//   1. Enters the green isolate (v8::Isolate::Scope), exercising Enter/Exit in
//      green_thread_mode_. It records that GetCurrent()==green on this OS
//      thread, i.e. the green entry frame (the per-thread entry_stack_ chain)
//      is live.
//   2. Reaches a rendezvous barrier and waits until all n workers have arrived.
//      Serial (single-OS-thread) execution deadlocks at the barrier and the
//      native side times out -> `concurrent` is false. Only n real OS threads
//      arrive together, so `concurrent` is true.
//   3. Exits (green_thread_mode_ path), keeping its own chain intact.
//
// This probe proves simultaneous ENTRY only. The barrier and the entry-frame
// check touch no green-heap objects, so they cannot race the CoW machinery
// (which is built around a single active JS mutator). Concurrent general-JS
// execution -- heap access via inline caches, feedback vectors, and object
// migration -- is an M2 / all-mutator-GC concern (invariants I3/I4) and is
// deliberately not part of this bounded probe. Incremental marking is paused
// (GreenGCPause) across setup + probe as an extra guard.
void ConcurrentEntry(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);
  Local<Context> ctx = isolate->GetCurrentContext();

  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowTypeError(isolate,
                   "green_threads.__concurrent_entry(n): the first argument "
                   "must be a number");
    return;
  }
  const int n = static_cast<int>(args[0]->NumberValue(ctx).ToChecked());
  if (n < 1 || n > 64) {
    ThrowTypeError(isolate,
                   "green_threads.__concurrent_entry(n): n must be in [1, 64]");
    return;
  }

  // Create (and mark green-thread mode) the shared green isolate + context on
  // the embedding thread, before any worker runs.
  Isolate* green = GetGreenIsolate(isolate);
  EnsureGreenContext(isolate, ctx);

  // Shared rendezvous state, referenced by every worker through pointers.
  std::atomic<int> arrived{0};
  std::atomic<bool> timed_out{false};
  // char (not std::vector<bool>): vector<bool> is a bitfield whose
  // read-modify-write is not safe for concurrent access to distinct elements,
  // so each worker writes its own byte.
  std::vector<char> got_result(static_cast<size_t>(n), 0);
  std::vector<char> entry_live(static_cast<size_t>(n), 0);
  const long long deadline_ns =
      std::chrono::steady_clock::now().time_since_epoch().count() +
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::milliseconds(5000))
          .count();
  std::atomic<int>* arrived_p = &arrived;
  std::atomic<bool>* timed_out_p = &timed_out;
  std::vector<char>* got_p = &got_result;
  std::vector<char>* live_p = &entry_live;

  // Pause incremental marking across the whole probe as an extra guard so the
  // barrier cannot observe a concurrent collection. This probe holds no green
  // heap objects, so nothing else needs pausing.
  {
    v8::Isolate::Scope isolate_scope(green);
    GreenGCPause gc(green);

    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
      const int idx = i;
      workers.emplace_back([=]() {
        // (1) Enter the green isolate: green_thread_mode_ keeps this worker's
        // EntryStackItem chain on its own PerIsolateThreadData, so it cannot
        // clobber a sibling worker's.
        v8::Isolate::Scope scope(green);

        // The green entry frame is live on this OS thread: Current() is the
        // green isolate (its per-thread entry_stack_ chain was pushed by Enter).
        (*live_p)[static_cast<size_t>(idx)] =
            static_cast<char>(v8::Isolate::GetCurrent() == green);

        // (2) Rendezvous barrier: every worker must arrive before any proceeds.
        // Serial (single-OS-thread) execution deadlocks here -- worker 0 spins
        // waiting for threads that can never be scheduled -- so the timeout
        // fires and timed_out is set -> concurrent comes back false. Only n
        // real OS threads arrive together, so concurrent is true.
        (void)arrived_p->fetch_add(1, std::memory_order_seq_cst);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(5000);
        while (arrived_p->load(std::memory_order_seq_cst) < n) {
          if (std::chrono::steady_clock::now() >= deadline) {
            timed_out_p->store(true, std::memory_order_seq_cst);
            return;
          }
          std::this_thread::yield();
        }
        (*got_p)[static_cast<size_t>(idx)] = 1;

        // scope destructor: Exit the green isolate (green_thread_mode_ path),
        // popping this worker's own entry_stack_ chain.
      });
    }
    for (std::thread& w : workers) w.join();
  }
  // Green scope exited + GC resumed; the embedding isolate is current again.

  // Build the report on the embedding isolate.
  bool all_reached = true;  // every worker reached the rendezvous
  bool all_live = true;     // every worker held a live green entry frame
  for (int i = 0; i < n; ++i) {
    if (!got_result[static_cast<size_t>(i)]) all_reached = false;
    if (!entry_live[static_cast<size_t>(i)]) all_live = false;
  }
  const bool concurrent = !timed_out.load(std::memory_order_seq_cst);
  Local<Object> report = Object::New(isolate);
  report->Set(ctx, String::NewFromUtf8(isolate, "count").ToLocalChecked(),
              Number::New(isolate, static_cast<double>(n)));
  report->Set(ctx, String::NewFromUtf8(isolate, "concurrent").ToLocalChecked(),
              Boolean::New(isolate, concurrent));
  report->Set(ctx,
              String::NewFromUtf8(isolate, "results_ok").ToLocalChecked(),
              Boolean::New(isolate, concurrent && all_reached && all_live));
  args.GetReturnValue().Set(report);
}

// Coarse green-mutator lock (M2a baseline). See the declaration near the async
// driver (DriveGreenAsyncBodiesParallel) for the full rationale. It serializes
// concurrent body execution so at most ONE OS worker mutates the green heap's
// shared state (bump-pointer allocator, cached Maps, and any GC) at a time.
// Concurrent object-literal creation races here: 8 threads create objects of the
// same shape, resolve the single cached Map, and mutate it via
// Map::InobjectSlackTrackingStep while their young-space bump pointers collide
// -> EXC_BAD_ACCESS in Factory/Map stores.
// True all-mutator parallelism (I3 stop-the-world GC + I4 serialized allocation)
// is the later milestone; this lock is the "mutex-protected" phase the plan
// anticipates and the safe correctness baseline N workers run behind. Kept
// process-global: there is exactly one green isolate per process.
// (Defined next to the async driver; the field below is the declaration site's
//  companion usage context, not a second definition.)

// One unit of work for the M2Probe worker pool: a green thread and its call
// data, claimed by an OS worker that runs its body to completion. `idx` is the
// worker's position in the probe's result vector (also the id baked into its
// Item-2 forced-GC marker), so a worker records its success under its own slot.
struct Work {
  vi::GreenThread* gt;
  GreenCallData* data;
  int idx;
};

// A tiny thread-safe claim queue driving the M2Probe fan-out. Unlike
// GreenScheduler's global runqueue (accessed only from the embedding thread, so
// green-thread-scheduler.h declares it needs no sync), this pool is driven by n
// real OS threads that must claim work concurrently -- hence the mutex +
// condition variable. Each queued item is handed to exactly one worker via a
// monotonic claim index, so no item is double-claimed and none is lost. The work
// items themselves live in the caller's vector for the whole run; the queue only
// hands them out. The recursive GreenScheduler::Yield entry() is deliberately not
// used here -- each worker runs its claimed body to completion.
class M2ProbeWorkQueue {
 public:
  explicit M2ProbeWorkQueue(std::vector<Work>* works) : works_(works) {}

  // Block until the next unclaimed work item is available, then claim it by
  // index. Returns false once every item has been claimed (queue exhausted).
  bool WaitAndClaim(Work* out) {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [&] { return next_ >= works_->size() || shutdown_; });
    if (next_ >= works_->size()) return false;
    *out = (*works_)[next_];
    ++next_;
    return true;
  }

  // Release any worker parked in WaitAndClaim during teardown.
  void Shutdown() {
    std::lock_guard<std::mutex> lock(mu_);
    shutdown_ = true;
    cv_.notify_all();
  }

 private:
  std::vector<Work>* works_;
  std::mutex mu_;
  std::condition_variable cv_;
  size_t next_ = 0;
  bool shutdown_ = false;
};

// green_threads.__m2_probe(n, fn0, ..., fn_{n-1}) -> { results: [..], all_ok: bool }
//
// M2 foundational probe: `n` OS worker threads run `n` self-contained allocating
// CoW bodies SIMULTANEOUSLY in ONE green isolate. This is the first slice of the
// all-mutator-GC work (GT-OS-WORKER-POOL-PLAN.md M2) and exercises two invariants
// under real concurrent JS execution:
//
//   I1 (worker-local GT attribution). Each worker sets its own GT as the current
//   green thread BEFORE running its body, so the CoW write barrier attributes
//   every store to THIS worker's Thread -- not the process-global slot a sibling
//   worker would clobber. Before M2 this slot was process-global (single
//   embedding thread); see SetCurrentGreenThread/CurrentGreenThread.
//
//   I4 (per-GT CoW ownership). Each body allocates disjoint objects, so the only
//   shared state is the green heap itself. A crash or wrong result here is a
//   multi-mutator race, not a test bug.
//
// Bodies are self-contained (no embedding-scope closure): closure capture cannot
// cross the isolate boundary, so a dependency-bearing body would fail for an
// orthogonal reason. Forced GC while workers are active (I3) is a later slice;
// this pass leaves allocation-driven (serial) GC alone so the I1/I4 signals are
// isolated.
void M2Probe(const FunctionCallbackInfo<Value>& args) {
#ifdef V8_ENABLE_GREEN_THREADS
  GTFaultGuard gt_fault_guard;
#endif
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);
  Local<Context> ctx = isolate->GetCurrentContext();

  if (args.Length() < 2 || !args[0]->IsNumber()) {
    ThrowTypeError(isolate,
                   "green_threads.__m2_probe(n, ...bodies): the first argument "
                   "must be a worker count");
    return;
  }
  const int n = static_cast<int>(args[0]->NumberValue(ctx).ToChecked());
  if (n < 1 || n > 64) {
    ThrowTypeError(isolate,
                   "green_threads.__m2_probe(n, ...): n must be in [1, 64]");
    return;
  }
  // A probe run is allowed either a full set of n distinct bodies or a single
  // body replicated across all n workers. The shared-heap probe only needs to
  // prove that n OS workers allocate concurrently from ONE green heap, so a
  // lone body is filled out to the full worker count (see the setup loop below).
  if (args.Length() - 1 < 1) {
    ThrowTypeError(isolate,
                   "green_threads.__m2_probe(n, ...): expected at least one "
                   "body function");
    return;
  }

  // Handle-scope window handshake -- same protocol as RunTasks (see
  // GreenHandleWindowOpen): drain registered persistent passes (servicing
  // their RPCs on this thread) and defer them for the WHOLE call -- the setup
  // below (RelocateFunction / CoW registration / warmup) writes the green
  // heap with no mutator lock of its own, exactly like RunTasks' Phase 2, and
  // the routing flag below must not go ON while any pass runs green JS.
  GreenHandleWindowOpen(isolate);

  // 1. Shared green isolate + context. Relocate + register every body on the
  //    embedding thread (single writer, so g_gt_registry has no concurrent
  //    writes); only after all setup do workers run.
  Isolate* green = GetGreenIsolate(isolate);
  EnsureGreenContext(isolate, ctx);
  // EnsureGreenContext above opens AND closes its own green HandleScope, so on
  // return the green shared cursor is left empty (level == sealed_level). Every
  // green handle created below -- Local<Context>::New at the loop, the
  // Persistent::Reset calls, and the marker block -- would then run on an
  // unentered green cursor and abort in HandleScope::Extend with "Cannot create
  // a handle without a HandleScope" (the M2Probe crash). GreenJSEntry (the
  // working green-body drive path, ~:2822) opens a green HandleScope before any
  // green handle; mirror that here: keep a live green HandleScope open for the
  // whole setup + warmup so the green cursor never goes empty. The explicit-
  // isolate HandleScope ctor routes to green's own cursor via the passed
  // isolate (handles-inl.h:178), so the embedding isolate stays current and the
  // embedding HandleScope from line 4412 is unaffected.
  v8::HandleScope green_handle_scope(green);

   // Item 2 (acceptance gate for item 1): an env-gated forced-GC knob.
   // Unset = current behavior (byte-for-byte unchanged). "young"|"full"|"both"
   // forces the corresponding collection(s) while the N workers are active.
   const M2ForcedGCMode force_gc_mode = M2ParseForcedGCEnv();
  std::vector<Work> works;
  works.reserve(static_cast<size_t>(n));
  for (int i = 0; i < n; ++i) {
    // Use args[i+1] when present; otherwise replicate the first body so a
    // single-argument probe still spawns n independent workers on the same
    // green heap.
    const int body_arg =
        (static_cast<int>(args.Length()) - 1 > i) ? (i + 1) : 1;
    Local<Function> emb_fn = Local<Function>::Cast(args[body_arg]);
    std::unique_ptr<Persistent<Function>> relocated = RelocateFunction(isolate, emb_fn, Local<Context>::New(green, g_green_ctx),
             green);

    GreenCallData* data = new GreenCallData();
    data->isolate = green;
    // RelocateFunction returns a green-isolate Persistent, so GreenJSEntry must
    // recover the handle on the green isolate here (unlike RunTasks, which roots
    // the embedding Function on the embedding isolate to preserve closures).
    data->fn_isolate = green;
    data->context_p.Reset(green, g_green_ctx);
    data->fn_p.Reset(green, *relocated);

    vi::GreenThread* gt = CreateGreenThread(reinterpret_cast<vi::Isolate*>(green));
    data->gt = gt;
    g_gt_registry[gt] = data;
    works.push_back(Work{gt, data, i});
     // Item 2: allocate a disjoint per-worker allocation marker on the green
     // heap, rooted via a Persistent handle so the forced GC (which runs while
     // this worker is parked) cannot reclaim it. post_gc_consistent verifies
     // it survived the collection intact. Only built when the knob is set.
     if (force_gc_mode != M2ForcedGCMode::kNone) {
       v8::Isolate::Scope marker_scope(green);
       v8::HandleScope marker_hs(green);
       Local<Context> marker_ctx = Local<Context>::New(green, data->context_p);
       Context::Scope marker_ctx_scope(marker_ctx);
       Local<Object> marker = Object::New(green);
       marker->Set(marker_ctx,
                   String::NewFromUtf8(green, "id").ToLocalChecked(),
                   v8::Integer::New(green, i)).Check();
       data->marker_p.Reset(green, marker);
     }
  }

  // Warm up each body ONCE on this (single embedding) thread before any worker
  // is spawned. First execution triggers JIT compilation: Compiler::Compile ->
  // JSFunction::UpdateCode writes shared Code objects and the Code::flags_
  // atomic. Concurrent workers hitting that exact path is the first M2 race
  // (observed: multiple OS threads EXC_BAD_ACCESS in UpdateCode/Code::flags),
  // because 8 threads cannot safely write Code state at once. After warmup the
  // optimized Code is already set, so a worker's Builtins_CompileLazy only
  // READS Code flags (safe concurrently) and never calls UpdateCode again.
  // Bodies here are pure (allocate-local, return), so the discarded warmup
  // run does not affect the concurrent results.
  const bool skip_warmup = (::getenv("GT_M2_WARMUP") != nullptr);
  // Warmup compiles each body (first call triggers Compile -> Maglev/Turboshaft).
  // Suspend concurrent (background) compilation HERE, before warmup, so that
  // compilation runs synchronously on THIS embedding thread inside GreenJSEntry's
  // green Isolate::Scope -- producing Code linked to the green isolate/context.
  // If warmup compiled on a background compiler thread (embedding isolate), the
  // resulting Code embeds emb-derived pointers, and a worker running it on the
  // green heap faults (EXC_BAD_ACCESS at 0x3ff / 0xbeeddead). Disarmed after the
  // workers join, below.
  vi::GreenThreadCow::SetConcurrentCompilationSuspended(true);
  // Suppress EMBEDDING's own collection for the whole probe window, not just
  // green's. The green isolate has its own heap (objects on it fail the
  // embedding heap's Contains check), yet a green object is reachable from an
  // embedding GC root, so embedding's background mark-compact can walk it. In
  // true-parallel mode (GT_M2_PARALLEL) no CoW view is active, so
  // ShouldUseBackgroundThreads()==true and that concurrent GC runs while
  // workers mutate the heap in place -> torn-state SEGV. Always-allocate makes
  // the heap grow instead of collecting; arming it here (before warmup) means
  // no embedding collection is ever in flight while a body runs. Restored after
  // the workers join, below. This is the "safe access in ALL cases" guarantee:
  // while the shared heap is live no other isolate collects it.
  node::GreenEnterAlwaysAllocation(isolate);
  if (!skip_warmup) {
    for (Work& w : works) {
      vi::SetCurrentGreenThread(w.gt);
      GreenJSEntry(reinterpret_cast<vi::Isolate*>(green), w.gt);
    }
  }

  // 2. Run n workers concurrently. `ok` is written by every worker, so each
  //    worker gets a private pointer into it (captured by value) to avoid the
  //    [=} capture making a per-worker copy.
  std::vector<char> ok(static_cast<size_t>(n), 0);
  char* ok_p = ok.data();
  // Item 4: enable the atomic CAS bump-pointer for the duration of the
  // concurrent fan-out so the N workers reserve disjoint young-gen pointers
  // from the SAME green heap instead of racing the plain bump write (top_ +=
  // bytes), which would hand two workers the same address. Reset to the serial
  // fast path once the workers join; the result-copy and teardown below are
  // single-threaded and must not pay CAS overhead. The serializer below
  // (g_green_mutator_lock) is released only when GT_M2_PARALLEL is set, so that
  // flag alone turns "serialized CAS" into "real parallel CAS"; the lock stays
  // the correctness baseline for GT_NUM_WORKERS==1 / legacy serial compare.
  const bool parallel = (::getenv("GT_M2_PARALLEL") != nullptr);
  vi::GreenThreadCow::SetGreenHeapConcurrentAllocationEnabled(green, true);
  // TRUE-PARALLEL bodies mutate the shared heap in place, so no CoW view is
  // active (ActiveCount()==0); workers reserve disjoint young-gen pointers (CAS
  // alloc via SetGreenHeapConcurrentAllocationEnabled) and write their own
  // objects.
  // Concurrent-JIT-compiler suspension for TRUE-PARALLEL body execution
  // (GT_M2_PARALLEL=1). In this mode no CoW view is active (ActiveCount()==0),
  // so GreenThreadCOWSuspendedConcurrentGC() is false and V8's concurrent
  // Turbofan / Maglev / baseline-batch compilers would compile on background OS
  // workers against the heap the mutating workers rewrite in place -- torn
  // SharedFunctionInfo / feedback-vector / Map reads that land on a dead pointer
  // (EXC_BAD_ACCESS at 0xbeeddead) on the next deopt. Force those compilation
  // paths synchronous (no background compiler thread touches the heap) for the
  // whole concurrent body window; GC stays concurrent (Heap::ShouldUseBackground
  // Threads is untouched) so the parallel allocation window never runs out of
  // heap. Complements SetGreenHeapConcurrentAllocationEnabled, which makes the
  // young-gen pointers disjoint. Disarmed after the workers join, below.
  vi::GreenThreadCow::SetConcurrentCompilationSuspended(true);
  // Item 1 (I3) / item 2: announce the stop-the-world GC BEFORE spawning the
  // workers, so their entry safepoints observe the request and park before
  // allocating. This quiescence (not the old
  // GreenThreadCOWSuspendedConcurrentGC suppression) is what makes the
  // synchronous collection below safe: the collector walks only published,
  // reported, quiescent roots.
  if (force_gc_mode != M2ForcedGCMode::kNone) {
    vi::GreenThreadCow::RequestAllMutatorsStop(nullptr, nullptr);
  }
  {
    v8::Isolate::Scope green_scope(green);

    // GC-free allocation window for the concurrent body execution below.
    // While this count is non-zero the heap grows instead of collecting (young
    // scavenger, mark-compact, and incremental marking all skip), so no
    // worker-triggered GC can reclaim or relocate an object that another
    // worker still references mid-body -- making every fast-path map /
    // dictionary-fallback / heap-object-field read in a JIT body observe a
    // consistent heap. Without this, a concurrent collection leaves a freed
    // pointer (faulting x5==0x400 on a reclaimed object) in a live body -- the
    // SIGSEGV the 8-worker parallel allocation hit. Armed BEFORE the workers
    // spawn so thread creation happens-before each body's first allocation;
    // the forced collection below is taken OUTSIDE this window and re-arms it,
    // and GC resumes after the workers join (all bodies finished, no live
    // mid-body reference).
    node::GreenEnterAlwaysAllocation(green);

    // Item 4: a thread-safe claim queue drives the fan-out. Unlike the
    // GreenScheduler global runqueue (accessed only from the embedding thread,
    // so it needs no sync), this pool is driven by n real OS threads that must
    // claim work concurrently, so it is mutex + condition-variable protected.
    // Each worker runs its claimed body to completion -- the recursive
    // GreenScheduler::Yield entry() is deliberately not used here (prohibited in
    // parallel mode).
    M2ProbeWorkQueue pool(&works);

    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(n));
    // Handle-scope phase: N OS workers run bodies concurrently here, so opt into
    // per-worker handle-state routing on the green isolate (and only here). Set
    // before the workers spawn (thread create is a happens-before) and cleared
    // after the join, so the single-threaded M2Probe setup sequence that ran
    // above keeps the shared IsolateData handle cursor unchanged. The window
    // handshake above guarantees no persistent pass runs green JS while this
    // flag is ON -- see GreenHandleWindowOpen.
    vi::SetIsolateHandleScopePerWorker(reinterpret_cast<vi::Isolate*>(green), true);
    for (int i = 0; i < n; ++i) {
      workers.emplace_back([&]() {
        // Hazard-5 guard: an M2Probe fan-out worker is a one-shot body runner
        // with no RPC servicer (main is blocked in the probe; the pump only
        // exists inside the async drive) -- require()/bridged calls fail
        // honestly even while a persistent set is live (the RPC path would
        // hang; legacy emb entry from a green-armed worker FATALs). See
        // g_green_no_rpc_servicer_thread.
        g_green_no_rpc_servicer_thread = true;
        Work w;
        // Claim exactly one body; a worker exits without running only if the
        // queue is already drained (never happens here -- n bodies for n
        // workers -- but keeps the claim contract sound for lopsided pools).
        if (!pool.WaitAndClaim(&w)) return;
        // (a) Enter the green isolate: green_thread_mode_ keeps this worker's
        // entry chain on its own PerIsolateThreadData (M1).
        // Item 1 (I3) / item 2: the single per-worker safepoint on this path.
        // If a forced GC is in progress, PollForGCRequest publishes this
        // worker's roots and parks it here (before the mutator lock + body)
        // until the coordinator resumes it; otherwise it returns immediately.
        // Either way we fall through to the body, which runs only after the
        // coordinator has collected and resumed.
        if (force_gc_mode != M2ForcedGCMode::kNone) {
          vi::GreenThreadCow::PollForGCRequest(
              w.gt, reinterpret_cast<vi::Isolate*>(green));
        }
        // Item 4: when GT_M2_PARALLEL is set the CAS above already guarantees
        // disjoint young-gen pointers, so release the serializer and let the N
        // workers allocate -- and mutate shared-writer state (serialized by the
        // Item 3 GreenThreadCowSharedWriterScope) -- concurrently. Otherwise
        // hold the lock across the whole body so at most one OS worker mutates
        // the green heap at a time (the serial correctness baseline). The park
        // above happens before this lock, so a forced-GC worker never holds it
        // while parked at its safepoint.
        std::unique_lock<std::mutex> mutator_guard(
            g_green_mutator_lock, std::defer_lock);
        if (!parallel) mutator_guard.lock();
        // (a) Enter the green isolate: green_thread_mode_ keeps this worker's
        // entry chain on its own PerIsolateThreadData (M1). The isolate scope is
        // taken INSIDE the mutator lock on purpose: SetIsolateThreadLocals writes
        // the shared isolate_data_.execution_state_base_ mirror that the green JS
        // entry arm loads x25 (thread_local_top base) from, and a sibling worker
        // still draining out of its parked state (its scope would otherwise run
        // here, OUTSIDE the lock) clobbers that mirror mid-body, arming the
        // running worker's re-entries x25 to a not-yet-context-entered block ->
        // SEGV reading a freed context(). Holding the lock serializes every
        // mirror write to the one running worker's own block.
        v8::Isolate::Scope worker_scope(w.data->isolate);
        // (b) Worker-local attribution (I1): set BEFORE the body so the CoW
        // barrier attributes every store to THIS worker's GT.
        vi::SetCurrentGreenThread(w.gt);
        // (c) Run the body: GreenJSEntry switches to the green isolate and calls
        // the body, setting data->result_p / data->threw.
        GreenJSEntry(reinterpret_cast<vi::Isolate*>(green), w.gt);
        ok_p[w.idx] =
            static_cast<char>(!w.data->threw && !w.data->result_p.IsEmpty());
        if (mutator_guard.owns_lock()) mutator_guard.unlock();
      });
    }
    // Item 1 (I3) / item 2: quiescence barrier -- spin-join every spawned
    // worker until it has published + parked at its entry safepoint, so the
    // collection below runs only when no mutator is mid-body. This is the
    // step that REPLACES GreenThreadCOWSuspendedConcurrentGC: without it the
    // collector could start before the workers park and observe torn state.
    if (force_gc_mode != M2ForcedGCMode::kNone) {
      vi::GreenThreadCow::WaitForAllMutatorsParked(2000);
    }

  // Item 1 (I3) / item 2: run the forced young + full collection now that
  // every worker is parked at its entry safepoint (published + quiescent),
  // so no mutator is mid-body. This is the acceptance gate for the handshake.
  if (force_gc_mode != M2ForcedGCMode::kNone) {
    // The GC-free window above would make this collection a no-op -- with
    // always_allocate active the heap only grows, so M2ForceGC could never
    // reclaim the parked markers. Turn it OFF for the collection, then re-arm
    // it BEFORE the workers resume and run their bodies: the bodies, not the
    // collection, are the concurrent window that must observe a consistent heap.
    node::GreenLeaveAlwaysAllocation(green);
    M2ForceGC(green, force_gc_mode);
    node::GreenEnterAlwaysAllocation(green);
  }
   // Resume the parked workers so the joined bodies can run and finish.
   if (force_gc_mode != M2ForcedGCMode::kNone) {
     vi::GreenThreadCow::ResumeAllMutators();
   }
   // Release any worker still parked in WaitAndClaim, then join the pool.
   pool.Shutdown();
   for (std::thread& wt : workers) wt.join();
   // Bodies are done and no OS worker is executing a green body on the green
   // isolate anymore, so restore the shared handle-scope routing for any
   // post-join teardown on the embedding thread.
   vi::SetIsolateHandleScopePerWorker(reinterpret_cast<vi::Isolate*>(green), false);
    vi::GreenThreadCow::SetConcurrentCompilationSuspended(false);
    // Bodies are done and every mid-body worker reference is now dead, so end
    // the GC-free window here: ordinary GC may reclaim/relocate freely again.
    node::GreenLeaveAlwaysAllocation(green);
  }

  // Release the embedding-heap suppression now that all workers have joined and
  // no body is still mutating the heap, so embedding may reclaim normally again.
  node::GreenLeaveAlwaysAllocation(isolate);

  vi::GreenThreadCow::SetGreenHeapConcurrentAllocationEnabled(green, false);


  // 3. Copy results back to the embedding isolate.
  Local<Array> results = Array::New(isolate, n);
  bool all_ok = true;
  {
    v8::Isolate::Scope green_scope(green);
    HandleScope green_handle_scope(green);
    GreenValueCopier out_copier{green, isolate};  // green -> embedding
    for (int i = 0; i < n; ++i) {
      if (!ok_p[i]) {
        all_ok = false;
        continue;
      }
      Local<Value> green_result = Local<Value>::New(green, works[i].data->result_p);
      std::unique_ptr<Persistent<Value>> emb = CopyValueAcross(out_copier, green_result);
      results->Set(ctx, i, Local<Value>::New(isolate, *emb)).Check();
    }
  }

   // Item 2: every rooted per-worker marker must have survived the forced GC
   // (still allocated, still carrying its original id). This MUST be checked
   // before teardown below, which resets marker_p -- the assertion only holds
   // on the forced-GC path, so it is false when the knob is unset.
   bool post_gc_consistent = (force_gc_mode == M2ForcedGCMode::kNone);
   if (force_gc_mode != M2ForcedGCMode::kNone) {
     post_gc_consistent = true;
     for (int i = 0; i < n; ++i) {
       if (works[i].data->marker_p.IsEmpty()) {
         post_gc_consistent = false;
         break;
       }
       v8::Isolate::Scope marker_scope(green);
       v8::HandleScope marker_hs(green);
       Local<Context> marker_ctx =
           Local<Context>::New(green, works[i].data->context_p);
       // marker_p roots an Object on the green heap (see the allocation above):
       // { id: <worker index> }. The per-worker marker must survive the forced
       // collection intact -- still allocated AND still carrying its original id.
       // (This is the I3 acceptance assertion: a rooted marker must not be swept.
       // Only meaningful on the forced-GC path, so it is false when unset.)
       Local<Value> marker_val = works[i].data->marker_p.Get(green);
       if (marker_val.IsEmpty() || !marker_val->IsObject()) {
         post_gc_consistent = false;
         break;
       }
       Local<Value> id_val = marker_val.As<Object>()->Get(
           marker_ctx, String::NewFromUtf8(green, "id").ToLocalChecked())
         .ToLocalChecked();
       if (!id_val->IsNumber() ||
           id_val->NumberValue(marker_ctx).ToChecked() !=
               static_cast<double>(i)) {
         post_gc_consistent = false;
         break;
       }
     }
   }

  // 4. Teardown CoW + free per-worker state (mirrors RunTasks' cleanup).
  for (Work& w : works) {
    vi::GreenThreadCow::Teardown(w.gt);
    g_gt_registry.erase(w.gt);
    w.data->args_p.clear();
    w.data->result_p.Reset();
    w.data->fn_p.Reset();
     w.data->marker_p.Reset();
    delete w.data;
    delete w.gt;
  }

  // Window close (deferral half): the routing flag is already OFF at the
  // worker join (above); keep persistent passes deferred through the result
  // copy-back and the teardown, which allocate on the green heap
  // single-threadedly. See RunTasks' close for the full rationale.
  GreenHandleWindowClosePasses();

  Local<Object> report = Object::New(isolate);
  report->Set(ctx, String::NewFromUtf8(isolate, "results").ToLocalChecked(), results).Check();
  report->Set(ctx, String::NewFromUtf8(isolate, "all_ok").ToLocalChecked(),
              Boolean::New(isolate, all_ok)).Check();
   report->Set(ctx, String::NewFromUtf8(isolate, "post_gc_consistent").ToLocalChecked(),
               Boolean::New(isolate, post_gc_consistent)).Check();
  args.GetReturnValue().Set(report);
}
// Cooperative checkpoint: hands control to the next green thread and returns
// when scheduling returns here. No-op when called outside a running green
// thread (there is nothing to yield to).
void Yield(const FunctionCallbackInfo<Value>& args) {
  vi::GreenThread* gt = vi::CurrentGreenThread();
  if (gt == nullptr) return;  // Not inside a green thread; nothing to yield.
  // Cooperative interleave runs on the same OS worker that the body is pinned
  // to; g_current_pool_scheduler is null outside a pool worker.
  vi::GreenScheduler* scheduler = g_current_pool_scheduler;
  if (scheduler == nullptr) return;
  scheduler->Yield();
  args.GetReturnValue().SetUndefined();
}

// green_threads.addrOf(obj) -> BigInt
// Returns the untagged heap address of a heap object handle. Used to record the
// main-heap view of a shared object before a green thread copies it.
void AddrOf(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);
  if (args.Length() < 1 || !args[0]->IsObject()) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  Address addr = UntaggedObjectAddress(Local<Object>::Cast(args[0]));
  args.GetReturnValue().Set(
      BigInt::NewFromUnsigned(isolate, static_cast<uint64_t>(addr)));
}

// green_threads.cowCloneOf(obj) -> BigInt | undefined
// Returns the current green thread's private copy of `obj` once it has been
// cloned on write, or undefined while `obj` remains shared. Lets JavaScript
// prove copy-on-write isolation by comparing shared vs. local addresses.
void CowCloneOf(const FunctionCallbackInfo<Value>& args) {
  Isolate* isolate = args.GetIsolate();
  HandleScope scope(isolate);
  if (args.Length() < 1 || !args[0]->IsObject()) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  vi::GreenThread* gt = vi::CurrentGreenThread();
  if (gt == nullptr || !gt->cow_enabled() || !gt->cow_ref_table()) {
    args.GetReturnValue().SetUndefined();
    return;
  }
  Address addr = UntaggedObjectAddress(Local<Object>::Cast(args[0]));
  Address copy = vi::kNullAddress;
  if (gt->cow_ref_table()->FindCopy(addr, &copy)) {
    args.GetReturnValue().Set(
        BigInt::NewFromUnsigned(isolate, static_cast<uint64_t>(copy)));
  } else {
    args.GetReturnValue().SetUndefined();
  }
}

// Build the green `g` shell: a green-isolate-bound object exposing the same
// native methods as the embedding `green_threads` module, so a green body's free
// variable `g` resolves to a callable binding instead of throwing ReferenceError.
//
// Each method is a fresh JS function bound to the shared C++ callback, so when
// the body calls g.<method> while executing on the green isolate, args.GetIsolate()
// returns the green isolate and the callback operates on the current green
// thread's own state (CoW ref table, scheduler, ...). The object is installed on
// the green context's global, so it resolves as a free variable in any body
// reparsed onto this context.
// Green `performance.now()` shim (see InstallGreenGlobalsShell). The green
// isolate has no Node perf_hooks, so a captured `performance` namespace -- which
// carries the native `now` that cannot be copied across isolates -- resolves to
// this object instead, backed by a process-monotonic millisecond clock. Enough
// for the CPU-timing harnesses that run inside bodies.
static void GreenPerformanceNow(const FunctionCallbackInfo<Value>& args) {
  Isolate* iso = args.GetIsolate();
  std::chrono::duration<double, std::milli> ns =
      std::chrono::steady_clock::now().time_since_epoch();
  args.GetReturnValue().Set(Number::New(iso, ns.count()));
}


// Green assert shims. A body that captures the `assert` namespace resolves it to
// this object (assert's native methods cannot be copied across isolates). Each
// throws a TypeError when the assertion fails, mirroring node:assert's contract.
static void GreenAssertOk(const FunctionCallbackInfo<Value>& args) {
  Isolate* iso = args.GetIsolate();
  if (args[0]->IsUndefined() || args[0]->IsNull() || args[0]->IsFalse()) {
    std::string msg = "assert.ok failed";
    if (args.Length() >= 2 && args[1]->IsString()) {
      String::Utf8Value m(iso, args[1]);
      if (*m) msg = *m;
    }
    iso->ThrowException(v8::Exception::TypeError(String::NewFromUtf8(
        iso, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
  }
}

static void GreenAssertEqual(const FunctionCallbackInfo<Value>& args) {
  Isolate* iso = args.GetIsolate();
  if (!args[0]->StrictEquals(args[1])) {
    std::string msg = "assert.equal failed";
    if (args.Length() >= 3 && args[2]->IsString()) {
      String::Utf8Value m(iso, args[2]);
      if (*m) msg = *m;
    }
    iso->ThrowException(v8::Exception::TypeError(String::NewFromUtf8(
        iso, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
  }
}

static void GreenAssertNotEqual(const FunctionCallbackInfo<Value>& args) {
  Isolate* iso = args.GetIsolate();
  if (args[0]->StrictEquals(args[1])) {
    std::string msg = "assert.notEqual failed";
    if (args.Length() >= 3 && args[2]->IsString()) {
      String::Utf8Value m(iso, args[2]);
      if (*m) msg = *m;
    }
    iso->ThrowException(v8::Exception::TypeError(String::NewFromUtf8(
        iso, msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked()));
  }
}

static void InstallGreenGlobalsShell(Local<Context> green_ctx) {
  v8::Isolate::Scope isolate_scope(g_green_isolate);
  HandleScope scope(g_green_isolate);
  // Suspend green-isolate marking across the allocate + install window so GC
  // cannot move the freshly-created object and its functions while we root them.
  GreenGCPause gc(g_green_isolate);
  Context::Scope ctx_scope(green_ctx);
  Local<Object> g_shell = Object::New(g_green_isolate);
  auto set_method = [&](const char* name,
                        void (*cb)(const FunctionCallbackInfo<Value>&)) {
    Local<Function> f =
        FunctionTemplate::New(g_green_isolate, cb)
            ->GetFunction(green_ctx)
            .ToLocalChecked();
    Local<String> key = String::NewFromUtf8(g_green_isolate, name,
                                            v8::NewStringType::kNormal)
                            .ToLocalChecked();
    g_shell->Set(green_ctx, key, f).Check();
  };
  set_method("spawn", Spawn);
  set_method("spawnAll", SpawnAll);
  set_method("yield", Yield);
  set_method("addrOf", AddrOf);
  set_method("cowCloneOf", CowCloneOf);

  g_shell->Set(
      green_ctx,
      String::NewFromUtf8(g_green_isolate, "version",
                          v8::NewStringType::kNormal)
          .ToLocalChecked(),
      String::NewFromUtf8(g_green_isolate, "1",
                          v8::NewStringType::kNormal)
          .ToLocalChecked())
      .Check();
  // A body that references the green_threads binding as a free variable resolves
  // it against a green global. The captured name is arbitrary (here `g`, but
  // examples name it `green_threads`), so install the shell under every alias;
  // the closure lift deliberately skips function-bearing captured values because
  // their native methods can't be copied into green without reusing an embedding
  // SFI (an F1 hazard). The shell provides working green implementations.
  auto set_global = [&](const char* gname, Local<Object> gobj) {
    green_ctx->Global()->Set(
        green_ctx,
        String::NewFromUtf8(g_green_isolate, gname,
                            v8::NewStringType::kNormal)
            .ToLocalChecked(),
        gobj).Check();
  };
  set_global("g", g_shell);
  set_global("green_threads", g_shell);
  set_global("gt", g_shell);
  // Green `require(name)` global (sync bodies share this context). Async bodies
  // also get it via InstallGreenAsyncGlobals. Loads a Node module on the
  // embedding realm and returns its exports as a green proxy.
  {
    Local<Function> req =
        FunctionTemplate::New(g_green_isolate, GreenBridgeRequire)
            ->GetFunction(green_ctx)
            .ToLocalChecked();
    set_global("require", req);
  }
  // Green shims for the Node namespaces bodies commonly capture that carry native
  // methods (performance, assert). Without these a body using, say,
  // `assert.notEqual(...)` would hit "assert is not defined". Built as plain
  // Objects (matching the `g` shell above) so their function members install via
  // Object::Set, which accepts instantiated Functions.
  {
    HandleScope ho(g_green_isolate);
    Local<Object> perf = Object::New(g_green_isolate);
    Local<Function> now_fn =
        FunctionTemplate::New(g_green_isolate, GreenPerformanceNow)
            ->GetFunction(green_ctx)
            .ToLocalChecked();
    perf->Set(
        green_ctx,
        String::NewFromUtf8(g_green_isolate, "now",
                            v8::NewStringType::kNormal)
            .ToLocalChecked(),
        now_fn).Check();
    set_global("performance", perf);
  }
  {
    HandleScope ho(g_green_isolate);
    Local<Object> assert_obj = Object::New(g_green_isolate);
    auto am = [&](const char* m,
                  void (*cb)(const FunctionCallbackInfo<Value>&)) {
      Local<Function> fn =
          FunctionTemplate::New(g_green_isolate, cb)
              ->GetFunction(green_ctx)
              .ToLocalChecked();
      assert_obj->Set(
          green_ctx,
          String::NewFromUtf8(g_green_isolate, m,
                              v8::NewStringType::kNormal)
              .ToLocalChecked(),
          fn).Check();
    };
    am("ok", GreenAssertOk);
    am("equal", GreenAssertEqual);
    am("notEqual", GreenAssertNotEqual);
    set_global("assert", assert_obj);
  }
  // Green free-variable factory so a sync body rebuilds its conduit wrapper from
  // an endpoint id (only the id crosses CoW; the endpoint is native state
  // outside the heap and is never duplicated by spawn). Nested under the
  // GreenGCPause above, which is safe (a second Stop() is a no-op).
  InstallGreenConduitGlobals(green_ctx, g_green_isolate);
}

// ====================================================================
// Binding registration
// ====================================================================

// green_threads.__drive_depth_probe() -> { depth, max_depth }.
////
// Exposes the cooperative drive pass's current reentrancy depth and the highest
//// it has reached. Inbound feed (FnConduitFeed) and outbound drain
//// (FnConduitArmCb) are separate uv_async arms, so a resume pass is invoked only
//// off its own arm callback and depth stays 1; max_depth lets a full-duplex
//// harness assert that inbound bursts + outbound drains never nested a drive.
static void DriveDepthProbe(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  v8::Local<v8::Object> o = v8::Object::New(iso);
  o->Set(ctx, v8::String::NewFromUtf8(iso, "depth", v8::NewStringType::kNormal).ToLocalChecked(),
         v8::Number::New(iso, static_cast<double>(g_green_drive_depth.load(std::memory_order_relaxed)))).Check();
  o->Set(ctx, v8::String::NewFromUtf8(iso, "max_depth", v8::NewStringType::kNormal).ToLocalChecked(),
         v8::Number::New(iso, static_cast<double>(g_green_drive_max_depth.load(std::memory_order_relaxed)))).Check();
  args.GetReturnValue().Set(o);
}

void InitGreenThreads(Local<Object> exports,
                       Local<Value> module,
                       Local<Context> context,
                       void* priv) {
  Isolate* isolate = Isolate::GetCurrent();
  HandleScope scope(isolate);
  // Register the green-isolate disposal so it runs before V8::Dispose() at
  // process exit (see DisposeGreenIsolate). Environment::GetCurrent is safe
  // here: the module is loaded inside an Environment's realm.
  Environment* env = Environment::GetCurrent(context);
  if (env != nullptr) {
    env->AtExit(DisposeGreenIsolate, nullptr);
    // Dispose the reused per-worker isolate set at process exit too, so the
    // shared group reference returns to 1 before V8::Dispose() (see
    // DisposeWorkerIsolatesOnExit). Registered after DisposeGreenIsolate so it
    // runs first (AtExit hooks are LIFO).
    env->AtExit(DisposeWorkerIsolatesOnExit, nullptr);
    // Stop + join the global persistent-drive worker before any V8 disposal
    // (registered AFTER DisposeWorkerIsolatesOnExit and BEFORE
    // StopGloopDaemonOnExit -> runs after the gloop daemon has stopped -- its
    // uv_run drains in-flight reads first -- and before the worker-isolate /
    // green-isolate disposal, since the worker drives green JS on those
    // isolates).
    env->AtExit(StopPersistentDriveWorkerOnExit, nullptr);
    // Stop + join the gloop daemon pump before any V8 disposal (registered last
    // -> runs first, LIFO). The daemon touches no V8 state; joining here just
    // guarantees no green thread is inside uv_run when the process tears down
    // statics.
    env->AtExit(StopGloopDaemonOnExit, nullptr);
  }
  node::SetMethod(context, exports, "spawn", Spawn);
  node::SetMethod(context, exports, "spawnAll", SpawnAll);
  node::SetMethod(context, exports, "yield", Yield);
  node::SetMethod(context, exports, "addrOf", AddrOf);
  node::SetMethod(context, exports, "cowCloneOf", CowCloneOf);
  node::SetMethod(context, exports, "__concurrent_entry", ConcurrentEntry);
  node::SetMethod(context, exports, "__m2_probe", M2Probe);
  node::SetMethod(context, exports, "__drive_persist", PersistDrive);
  node::SetMethod(context, exports, "__drive_depth_probe", DriveDepthProbe);
  // Phase 4 outbound backpressure wake (main-loop event-loop thread only). The
  // res 'drain' event (downstream freeing capacity) relays out_onto res, then
  // re-arms every persistent drive set here -- the ONLY signal that drives
  // DriveResumePass to resolve green bodies parked on conn.write(). Mirrors how
  // the inbound feed (native.__conduit_feed -> GreenPersistArmAll) re-arms on a
  // feed. This keeps the arm originating on the main loop (no new spawn arg).
  node::SetMethod(context, exports, "__drive_rearm",
      [](const FunctionCallbackInfo<Value>& args) {
        GreenPersistArmAll();
        args.GetReturnValue().SetUndefined();
      });
  RegisterGreenConduitBindings(exports);

  node::SetMethod(context, exports, "version",
                  [](const FunctionCallbackInfo<Value>& args) {
                    args.GetReturnValue().Set(String::NewFromUtf8(
                        args.GetIsolate(), "1",
                        v8::NewStringType::kNormal).ToLocalChecked());
                  });
}

// ====================================================================
// Phase 3 inbound bridge (external linkage). green_conduit_endpoint.cc in the
// same native module calls these across translation units, so they MUST have
// external linkage -- defined here at namespace-node scope, outside the
// anonymous-namespace driver block, so they are exported and not
// dead-code-eliminated. Their bodies still reference the anonymous-namespace
// driver state (g_green_driving_body, GreenInboundWork, GreenCallData,
// PersistSendArms) which is visible in this same translation unit.
// ====================================================================

// conn.read() -- the green-body entry for Phase 3 inbound. Runs green (called
// from a conduit wrapper's read() method while the body executes), returns a
// fresh green Promise immediately so the body parks, and registers the pending
// read on the driving body's own pending_inbound so the owning DriveResumePass
// resolves it once the main loop feeds the endpoint. Mirrors GreenGtRead: the
// awaited resolver is a green Persistent, the value is marshalled in at resolve
// time, and no Handle crosses an isolate. g_green_driving_body is pinned by the
// setup run and by DriveResumePass's per-body pin, so conn.read() inside a body
// always routes to the correct owner. A body with no driving body is a misuse
// (conn.read() is only callable from inside a green body) -- fail loudly.
v8::Local<v8::Promise> GreenStartInboundRead(v8::Isolate* green, int64_t id) {
  v8::HandleScope hs(green);
  v8::Local<v8::Context> ctx = green->GetCurrentContext();
  v8::Local<v8::Promise::Resolver> res;
  if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return v8::Local<v8::Promise>();
  auto w = std::make_unique<GreenInboundWork>();
  w->endpoint_id = id;
  w->green_resolver_p.Reset(green, res);
  if (g_green_driving_body == nullptr) {
    green->ThrowException(v8::Exception::Error(
        v8::String::NewFromUtf8(green,
            "green_threads: conn.read() called outside a green body",
            v8::NewStringType::kNormal).ToLocalChecked()));
    return v8::Local<v8::Promise>();
  }
  g_green_driving_body->pending_inbound.push_back(std::move(w));
  return res->GetPromise();
}

// conn.recv() park -- the Phase B main->body message receive. Runs green (called
// from the conduit wrapper's recv() method while the body executes, when
// pending_in_msgs was empty), returns a fresh green Promise immediately so the
// body parks, and registers the pending recv on the driving body's own
// pending_in_msgs so the owning DriveResumePass dequeues + deserializes the next
// main-posted message into its own queue once __conduit_post_to_body re-arms the
// drive set. Mirrors GreenStartInboundRead exactly: a recv OUTSIDE a body is a
// misuse and throws (there is no driving body to suspend, so the Promise would
// never settle); g_green_driving_body is pinned by the setup run and by
// DriveResumePass's per-body pin, so conn.recv() inside a body always routes to
// the correct owner. No double-park guard is needed, exactly as inbound has
// none: a green body evaluates `await conn.recv()` sequentially.
v8::Local<v8::Promise> GreenStartInMsgRecv(v8::Isolate* green, int64_t id) {
  v8::HandleScope hs(green);
  v8::Local<v8::Context> ctx = green->GetCurrentContext();
  v8::Local<v8::Promise::Resolver> res;
  if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return v8::Local<v8::Promise>();
  auto w = std::make_unique<GreenInMsgWork>();
  w->endpoint_id = id;
  w->green_resolver_p.Reset(green, res);
  if (g_green_driving_body == nullptr) {
    green->ThrowException(v8::Exception::Error(
        v8::String::NewFromUtf8(green,
            "green_threads: conn.recv() called outside a green body",
            v8::NewStringType::kNormal).ToLocalChecked()));
    return v8::Local<v8::Promise>();
  }
  g_green_driving_body->pending_in_msgs.push_back(std::move(w));
  return res->GetPromise();
}

// conn.write() -- the green-body entry for Phase 4 outbound backpressure. Runs
// green (called from a conduit wrapper's write() method while the body executes),
// returns a fresh green Promise immediately so the body parks, and registers the
// pending write on the driving body's own pending_outbound so the owning
// DriveResumePass resolves it once downstream (res) frees capacity. Mirrors
// GreenStartInboundRead. Distinction: an inbound read OUTSIDE a body is a misuse
// and throws, but an over-budget write OUTSIDE a body is normal (a non-body
// write, or a body's write() whose result is ignored), so GreenStartOutboundWrite
// returns an EMPTY Promise (no throw) in that case -- the caller then keeps the
// passive enqueue-and-return-true path, so existing behavior is unchanged.
//
// No double-park: a green body evaluates conn.write() as a single expression
// before each await, so it suspends on at most one outbound write at a time --
// the same sequential-await structure that guards the inbound path (there is no
// green_thread_suspension_state is_suspended check here, exactly as inbound has
// none). g_green_driving_body is pinned by the setup run and by DriveResumePass's
// per-body pin, so conn.write() inside a body always routes to the correct owner.
v8::Local<v8::Promise> GreenStartOutboundWrite(v8::Isolate* green, int64_t id) {
  v8::HandleScope hs(green);
  v8::Local<v8::Promise::Resolver> res;
  if (!v8::Promise::Resolver::New(green->GetCurrentContext()).ToLocal(&res))
    return v8::Local<v8::Promise>();
  auto w = std::make_unique<GreenOutboundWork>();
  w->endpoint_id = id;
  w->green_resolver_p.Reset(green, res);
  if (g_green_driving_body == nullptr) {
    // No driving green body (non-body write / ignored write()): EMPTY promise so
    // the caller falls back to the passive enqueue-and-return-true path.
    return v8::Local<v8::Promise>();
  }
  g_green_driving_body->pending_outbound.push_back(std::move(w));
  return res->GetPromise();
}

// Arm every persistent drive set so its drive pass re-checks inbound. The
// conduit feed calls this (main-loop thread only) after pushing a chunk onto an
// endpoint's in_pipe; the arm callbacks wake the GLOBAL persistent-drive worker
// (Batch 2), whose pass resolves the parked body on the worker thread -- the
// main loop never runs a drive pass, it only relays wakes and resolves caller
// Promises from the worker-captured settle data.
void GreenPersistArmAll() {
  PersistSendArms();
}

}  // namespace node

NODE_BINDING_CONTEXT_AWARE_INTERNAL(green_threads, node::InitGreenThreads)
