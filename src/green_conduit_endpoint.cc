// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

#include "node_internals.h"
#include "green_threads_gc.h"
#include "green_conduit_endpoint.h"

#include <atomic>
#include <cstdlib>
#include <deque>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <string>
#include <vector>

#include "v8.h"
#include "uv.h"

namespace node {

// Bound on the native outbound overflow backlog (bytes). The overflow queue is
// the safety net for chunks produced while the body is over the drain budget;
// for a COOPERATIVE body (awaits each conn.write) it stays at ~1 chunk because
// the main-loop relay repopulates out_pipe as soon as budget frees. A body
// that never awaits its writes never parks (the park promise is only honored
// when awaited), so the backlog would grow without bound -- the documented
// 4.3GB-FATAL OOM class. Past this cap a further overflow write is rejected
// with a descriptive named Error thrown into the calling body (honest failure,
// chunk NOT queued). A single chunk larger than the cap with EMPTY overflow
// still queues: rejecting it would break legitimate large writes, and the
// cooperative park path still applies when the body awaits.
static constexpr uint64_t kOutOverflowCapBytes = 64ull * 1024 * 1024;

// --- Forward declarations (wrappers referenced by address in BuildWrapper) ---
struct GreenConduitEndpoint;
v8::Local<v8::Object> BuildWrapper(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                                   int64_t id, GreenConduitEndpoint* ep);
void FnConduitWrite(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitDrain(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitClose(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitSetBudget(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitQuery(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitInstallRun(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitRead(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitRecv(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitFeed(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitFeedEof(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitAbort(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitPostMessage(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitPostToBody(const v8::FunctionCallbackInfo<v8::Value>& args);
void FnConduitBindMsgs(const v8::FunctionCallbackInfo<v8::Value>& args);

// uv_close() completion callback for the endpoint's re-arm handle: erase the
// endpoint from the process-global table (freeing its native state) and clear
// arm_ok so no further uv_async_send fires on the terminated handle. Runs on
// the MAIN loop only, so it never races with the pool-thread FnConduitWrite.
void FnConduitArmCloseCb(uv_handle_t* h);

// ---------------------------------------------------------------------------
// The endpoint: native reference-counted state OUTSIDE any V8 isolate heap.
//
// It holds NO v8::Handle of its own. The CoW machinery deep-copies the green
// heap at spawn, so there is nothing there to clone/migrate. A wrapper on any
// isolate addresses the endpoint purely through its id, resolved from the
// process-global table. This is the single documented shared-state exception in
// an otherwise copy model (plan §6): tightly bounded, ref-counted, outside the
// heap. Only the id crosses CoW; the native endpoint is never duplicated.
//
// The outbound pipe is bounded: `out_pipe` holds at most `budget` bytes actively
// backed to res (drained on the MAIN LOOP only, since the socket/res is
// single-owner, plan invariant #3 / libuv affinity). `out_overflow` holds the
// body's further production, drained onto out_pipe as res write-space frees.
// res.write(false) pauses draining; the res 'drain' event resumes it. That
// pause/resume, plus the byte budget, is the Phase 2 byte-credit model: it
// bounds queued + pending-write memory (plan §7).
//
// BpMode selects the PARK authority (which check force-parks the body at
// conn.write()):
//   kBudgetDepth (default) -- the only mandatory hard force-park, evaluated
//     synchronously on the body's fiber in FnConduitWrite (the sole race-free
//     way to stop a runaway body; cannot be removed).
//   kResWrite            -- the same depth floor PLUS a tighter gate driven by
//     the main-thread res.write() boolean (ep->downserver_paused), so the body
//     re-checks against actual socket accept instead of a byte count. The depth
//     floor is kept; the flag only tightens timing, never replaces the park.
enum BpMode { kBudgetDepth = 0, kResWrite = 1 };

// --- Phase C: SharedArrayBuffer structured-clone support --------------------
//
// The conduit message channel serializes into a NEUTRAL byte buffer with
// v8::ValueSerializer, whose DEFAULT delegate REJECTS SharedArrayBuffer with a
// DataCloneError: V8 keeps no SAB in the value-serializer byte stream. Node
// works around this entirely OUTSIDE the byte stream (src/node_messaging.cc):
// the serializer delegate's GetSharedArrayBufferId extracts each SAB's backing
// store and returns a clone id; the deserializer delegate's
// GetSharedArrayBufferFromId hands the backing store back, and Message::Deserialize
// recreates the SAB with SharedArrayBuffer::New(iso, bs) (the loop at ~:192).
// Those backing stores are std::shared_ptr<BackingStore> -- plain C++ handles,
// NOT V8 handles -- so they cross the isolate boundary exactly like Phase A/B's
// transferred ArrayBuffers. The SAB itself is never detached: both isolates
// reference the same shared memory, which is valid here because the green body
// shares the embedding heap group (Isolate::Allocate(embedding->GetGroup())),
// so a backing store allocated on one isolate is reconstructable on the other.

namespace {

// Build a DataCloneError (falling back to a plain Error so the isolate is never
// left with a pending exception but no throw) for the conduit serializers.
void ThrowGreenConduitDataCloneError(v8::Isolate* iso, const char* msg) {
  v8::HandleScope scope(iso);
  v8::Local<v8::Context> context = iso->GetCurrentContext();
  v8::Local<v8::Value> ctor_val;
  if (!context->Global()
          ->Get(context, v8::String::NewFromUtf8(
                             iso, "DOMException",
                             v8::NewStringType::kNormal).ToLocalChecked())
              .ToLocal(&ctor_val) ||
      !ctor_val->IsFunction()) {
    iso->ThrowException(v8::Exception::Error(
        v8::String::NewFromUtf8(iso, msg, v8::NewStringType::kNormal)
            .ToLocalChecked()));
    return;
  }
  v8::Local<v8::Value> argv[2] = {
      v8::String::NewFromUtf8(iso, msg, v8::NewStringType::kNormal)
          .ToLocalChecked(),
      v8::String::NewFromUtf8(iso, "DataCloneError",
                              v8::NewStringType::kNormal)
          .ToLocalChecked()};
  v8::Local<v8::Value> exception;
  if (!ctor_val.As<v8::Function>()
          ->NewInstance(context, 2, argv)
          .ToLocal(&exception)) {
    iso->ThrowException(v8::Exception::Error(
        v8::String::NewFromUtf8(iso, msg, v8::NewStringType::kNormal)
            .ToLocalChecked()));
    return;
  }
  iso->ThrowException(exception.As<v8::Value>());
}

// Serialize side: record every SharedArrayBuffer ValueSerializer walks into,
// assigning each a stable clone id (deduplicated) and stashing its backing store
// for out-of-band transport. Mirrors node_messaging.cc SerializerDelegate.
class GreenSABSerializerDelegate : public v8::ValueSerializer::Delegate {
 public:
  explicit GreenSABSerializerDelegate(
      std::vector<std::shared_ptr<v8::BackingStore>>* backs)
      : backs_(backs) {}

  void ThrowDataCloneError(v8::Local<v8::String> message) override {
    v8::Isolate* iso = v8::Isolate::GetCurrent();
    v8::HandleScope scope(iso);
    node::Utf8Value msg(iso, message);
    ThrowGreenConduitDataCloneError(
        iso, *msg ? *msg : "A value of this type could not be cloned");
  }

  // Give ValueSerializer an id for this SAB. Identical SABs (same object seen
  // more than once in the graph) reuse their first id; a detached SAB is not
  // shareable and is rejected with a DataCloneError.
  v8::Maybe<uint32_t> GetSharedArrayBufferId(
      v8::Isolate* iso, v8::Local<v8::SharedArrayBuffer> sab) override {
    for (uint32_t i = 0; i < seen_.size(); ++i) {
      if (node::PersistentToLocal::Strong(seen_[i]) == sab)
        return v8::Just<uint32_t>(i);
    }
    std::shared_ptr<v8::BackingStore> bs = sab->GetBackingStore();
    if (bs == nullptr) {
      ThrowGreenConduitDataCloneError(iso, "Cannot clone a detached SharedArrayBuffer");
      return v8::Nothing<uint32_t>();
    }
    seen_.emplace_back(iso, sab);
    backs_->push_back(std::move(bs));
    return v8::Just<uint32_t>(backs_->size() - 1);
  }

 private:
  std::vector<std::shared_ptr<v8::BackingStore>>* backs_;
  std::vector<v8::Global<v8::SharedArrayBuffer>> seen_;
};

// Deserialize side: recreate each SharedArrayBuffer on the receiving isolate
// from the out-of-band backing store ValueSerializer wrote. Mirrors
// node_messaging.cc DeserializerDelegate + the recreate loop. The backing store
// is shared, so the new SAB references the SAME memory -- not a copy, never
// detached. The cache maps a clone id back to its object so repeated references
// in one graph resolve to the same SAB.
class GreenSABDeserializerDelegate : public v8::ValueDeserializer::Delegate {
 public:
  explicit GreenSABDeserializerDelegate(
      std::vector<std::shared_ptr<v8::BackingStore>>* backs)
      : backs_(backs) {}

  v8::MaybeLocal<v8::SharedArrayBuffer> GetSharedArrayBufferFromId(
      v8::Isolate* iso, uint32_t clone_id) override {
    if (clone_id >= backs_->size()) return v8::MaybeLocal<v8::SharedArrayBuffer>();
    if (clone_id >= sabs_.size()) {
      v8::Local<v8::SharedArrayBuffer> sab =
          v8::SharedArrayBuffer::New(iso, (*backs_)[clone_id]);
      if (sab.IsEmpty()) return v8::MaybeLocal<v8::SharedArrayBuffer>();
      sabs_.emplace_back(iso, sab);
    }
    return sabs_[clone_id].Get(iso);
  }

 private:
  std::vector<std::shared_ptr<v8::BackingStore>>* backs_;
  std::vector<v8::Global<v8::SharedArrayBuffer>> sabs_;
};

}  // anonymous namespace

// One queued green->main message (Phase A message channel): see
// GreenQueuedMessage in green_conduit_endpoint.h (the struct moved to the
// header so green_threads.cc's DriveResumePass can dequeue Phase B
// main->body messages through the same wire format).

struct GreenConduitEndpoint {
  int64_t id = 0;
  // Cross-thread state flags (Batch 2): the persistent-drive WORKER reads these
  // lock-free in its pass (ConduitTryDequeueInbound / ConduitEndpointAborted /
  // ConduitTryDequeueInMsg run on the worker thread), while the main loop writes
  // them (FnConduitClose / FnConduitAbort). Atomic acquire/release pairs give the
  // worker a stable view without holding out_mtx under the dequeue paths (and
  // without ever taking a conduit lock under the scheduler's react_mutex_).
  std::atomic<bool> closed{false};
  // Hard-abort flag (abort/cancel). Set by FnConduitAbort on the main loop
  // BEFORE it arms the drive set, so the worker's pass rejects the body's
  // parked read()/write() with a faithful Error instead of the graceful null
  // (EOF) or drain-resolve. Opposite of closed: closed rejects parked reads
  // with a plain 'closed' string; aborted rejects with the caller's msg as a
  // real Error. abort_msg protocol: written ONCE under out_mtx BEFORE
  // aborted.store(release) (FnConduitAbort is idempotent -- the first reason
  // wins), so a reader that observes aborted==true via acquire may read
  // abort_msg without a lock (no concurrent writer can exist).
  std::atomic<bool> aborted{false};
  std::string abort_msg;  // reason carried across the boundary on abort (no Handle)
  bool stream_active = false;  // bound to a res on the main loop (Phase 2)
  uint64_t budget = 65536;     // max bytes actively backed to res (hard force-park floor in BOTH modes)
  BpMode mode = kBudgetDepth;  // park authority (plan): kBudgetDepth = depth floor only; kResWrite = depth floor + downserver_paused (res.write-driven) gate
  bool downserver_paused = false;  // set by the main loop directly off res.write()===false (kResWrite tighter gate); read by the body in FnConduitWrite under out_mtx
  uint64_t out_bytes = 0;      // bytes currently in out_pipe
  uint64_t overflow_bytes = 0; // bytes produced but waiting for write-space
  uint64_t delivered = 0;      // bytes accepted into res (write returned true)


  uv_async_t arm;
  bool arm_ok = false;

  std::mutex out_mtx;
  std::deque<std::string> out_pipe;      // actively backed, out_bytes <= budget
  std::deque<std::string> out_overflow;  // produced, waiting for space

  // Inbound (main loop -> body): pushed ONLY by the main loop and pulled ONLY by
  // the owning DriveResumePass (both the main-loop thread), so in_mtx serializes
  // those two against each other and is never held while taking the scheduler's
  // react_mutex_ (the persist path leaves g_async_drive_scheduler null). A fed
  // chunk is a marshalled plain string; EOF is an in_eof flag resolved as JS
  // null so the body can end its read loop.
  std::mutex in_mtx;
  std::deque<std::string> in_pipe;  // buffered inbound chunks, FIFO
  bool in_eof = false;               // pending EOF -> resolve the next read null

  // Green->main message channel (Phase A): structured-cloned messages queued
  // by postMessage on whichever isolate owns the wrapper, delivered ONLY by
  // the main-loop arm callback (FnConduitArmCb -> DeliverPendingMessages).
  // msgs_mtx serializes producer (postMessage) against consumer (main loop)
  // and is never held across uv_async_send or any V8 call.
  std::mutex msgs_mtx;
  std::deque<GreenQueuedMessage> pending_msgs;
  // Main->body message channel (Phase B): messages serialized ON THE EMB ISOLATE
  // by __conduit_post_to_body (main loop only), queued here under the SAME
  // msgs_mtx, and consumed ONLY by the body side -- FnConduitRecv's fast path
  // (body executing) or the owning DriveResumePass (parked recv). Deserialization
  // happens in the BODY's green context; only the neutral wire bytes cross.
  std::deque<GreenQueuedMessage> pending_in_msgs;
  // Main-isolate message deliverer, persisted by __conduit_bind_msgs (main
  // loop only, mirroring drain_fn). Invoked as deliver_fn(id, message) for
  // every deserialized queued message.
  v8::Persistent<v8::Function> msg_deliver_fn;

  // Main-isolate drain runner, set by the main loop (conduit_bind). The arm
  // callback invokes it on the MAIN LOOP thread only.
  v8::Persistent<v8::Function> drain_fn;

  ~GreenConduitEndpoint() {
    if (!drain_fn.IsEmpty()) drain_fn.Reset();
    if (!msg_deliver_fn.IsEmpty()) msg_deliver_fn.Reset();
    // Terminate the arm if it is still live. uv_close is async and the endpoint
    // is erased from the table by FnConduitArmCloseCb BEFORE this dtor runs
    // (arm_ok guards re-entrancy), so h->data stays valid in the close cb.
    if (arm_ok) uv_close(reinterpret_cast<uv_handle_t*>(&arm), FnConduitArmCloseCb);
  }
};

// Error helper. ThrowTypeError lives in green_threads.cc; keep this local so the
// module stays self-contained.
static void ThrowConduitError(v8::Isolate* iso, const char* msg) {
  iso->ThrowException(v8::Exception::TypeError(
      v8::String::NewFromUtf8(iso, msg, v8::NewStringType::kNormal)
          .ToLocalChecked()));
}

// Process-global id->endpoint table, living entirely outside V8. One native
// destruction per endpoint happens at process exit when this static dies; each
// wrapper only releases its local reference, never the native endpoint.
namespace {
std::mutex g_tbl_mtx;
std::unordered_map<int64_t, std::shared_ptr<GreenConduitEndpoint>> g_tbl;
std::atomic<int64_t> g_next_id{1000};
}  // namespace

// The embedding main thread, captured ONCE at static-init time -- the same
// owning-boundary capture as g_emb_main_thread in src/green_threads.cc (full
// soundness argument there: C++ dynamic initializers of namespace-scope
// statics run at process load, before main(), on the process's initial
// thread, and no worker/Environment thread can exist before main()).
// FnCreateEndpoint's arm initializes on uv_default_loop() and its callback
// services the CALLER's conduit RPC, so a foreign-thread (worker-realm)
// caller must be rejected before it races the main loop's uv_run or makes the
// main thread service a foreign Environment's emb RPC (plan §4.5 Row 2b).
// pthread_t is an opaque id stable for a thread's lifetime; pthread_equal is
// the portable compare. Hot-path cost: one pthread_self read + one compare,
// no lock.
static const pthread_t g_emb_main_thread = pthread_self();

std::shared_ptr<GreenConduitEndpoint> LookupEndpoint(int64_t id) {
  std::lock_guard<std::mutex> lk(g_tbl_mtx);
  auto it = g_tbl.find(id);
  return it == g_tbl.end() ? nullptr : it->second;
}

// The endpoint a wrapper addresses: internal-field backref first (O(1), the
// plan's "backref to the shared endpoint"), falling back to an id table lookup
// (durable key) when the backref is absent. Both resolve to the one native
// endpoint the table owns.
static GreenConduitEndpoint* EndpointFrom(v8::Local<v8::Object> obj) {
  const int kIdField = 0;
  const int kBackrefField = 1;
  if (obj->InternalFieldCount() <= kBackrefField) return nullptr;

  v8::Local<v8::External> backref =
      v8::Local<v8::External>::Cast(obj->GetInternalField(kBackrefField));
  if (backref->IsExternal() && backref->Value() != nullptr) {
    // Re-validate the raw backref before trusting it. close() schedules an
    // async uv_close(); on completion FnConduitArmCloseCb() erases the endpoint
    // from g_tbl, which frees the GreenConduitEndpoint -- but the JS wrapper
    // keeps its stale raw backref. A late ep.write/drain/close/read on the freed
    // instance would then defer a freed pointer: FnConduitClose locks
    // ep->out_mtx on freed memory -> std::mutex lock() aborts (SIGABRT 134), and
    // the idempotency guard (ep->closed) is unreachable because the crash is in
    // the lock, not on a reachable ep. Only honor the backref while g_tbl still
    // owns that exact instance (matched by the id in field 0). If the table has
    // erased it, return nullptr so the caller's existing null-guard runs.
    v8::Local<v8::External> id_ext =
        v8::Local<v8::External>::Cast(obj->GetInternalField(kIdField));
    if (id_ext->IsExternal()) {
      const int64_t id = static_cast<int64_t>(
          reinterpret_cast<uintptr_t>(id_ext->Value()));
      const auto still = LookupEndpoint(id);  // shared_ptr: holds ep alive here
      if (still &&
          static_cast<GreenConduitEndpoint*>(backref->Value()) == still.get())
        return still.get();
      // Stale backref: endpoint already erased+freed -> dereferencing it is a
      // use-after-free; treat the wrapper as not bound (nullptr).
      return nullptr;
    }
    return nullptr;
  }
  v8::Local<v8::External> id_ext2 =
      v8::Local<v8::External>::Cast(obj->GetInternalField(kIdField));
  if (id_ext2->IsExternal()) {
    int64_t id = static_cast<int64_t>(
        reinterpret_cast<uintptr_t>(id_ext2->Value()));
    auto ep = LookupEndpoint(id);
    return ep ? ep.get() : nullptr;
  }
  return nullptr;
}

// Build a per-isolate wrapper for an endpoint. The wrapper carries only an id +
// a backref in its internal fields; it owns no V8 heap state of its own and is
// trivially reconstructible on any isolate from those two fields.
v8::Local<v8::Object> BuildWrapper(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                                   int64_t id, GreenConduitEndpoint* ep) {
  v8::HandleScope scope(iso);
  // The wrapper's two internal fields (id + endpoint backref) only exist once the
  // instance is created from a template that declares the count; a bare
  // Object::New has zero fields and SetInternalField aborts "out of bounds".
  v8::Local<v8::ObjectTemplate> tpl = v8::ObjectTemplate::New(iso);
  tpl->SetInternalFieldCount(2);
  v8::Local<v8::Object> obj = tpl->NewInstance(ctx).ToLocalChecked();
  obj->SetInternalField(0,
                        v8::External::New(iso, reinterpret_cast<void*>(id)));
  obj->SetInternalField(1, v8::External::New(iso, reinterpret_cast<void*>(ep)));
  obj->Set(ctx,
           v8::String::NewFromUtf8(iso, "id", v8::NewStringType::kNormal)
               .ToLocalChecked(),
           v8::Number::New(iso, static_cast<double>(id))).Check();
  auto wire = [&](const char* name,
                  void (*cb)(const v8::FunctionCallbackInfo<v8::Value>&)) {
    v8::Local<v8::Function> f =
        v8::FunctionTemplate::New(iso, cb)
            ->GetFunction(ctx)
            .ToLocalChecked();
    obj->Set(ctx,
             v8::String::NewFromUtf8(iso, name, v8::NewStringType::kNormal)
                 .ToLocalChecked(),
             f).Check();
  };
  wire("write", &FnConduitWrite);
  wire("drain", &FnConduitDrain);
  wire("read", &FnConduitRead);
  wire("recv", &FnConduitRecv);
  wire("close", &FnConduitClose);
  wire("postMessage", &FnConduitPostMessage);
  return obj;
}

// ---------------------------------------------------------------------------
// Main-loop drain plumbing.
//
// The res/socket is single-owner (plan invariant #3): every res.write must run
// on the main event-loop thread. Conduit writes may be issued from a green body
// on a worker/isolate thread, so they never touch res directly. Instead each
// write uv_async_sends the endpoint's arm (thread-safe); the arm callback runs
// on the MAIN LOOP and invokes the persisted JS drain runner, which resolves the
// endpoint's id, drains the bounded out_pipe, and writes to res -- pausing on
// res.write(false) and resuming on res 'drain'. This mirrors Phase 0's
// uv_async re-arm mechanism and keeps the body from ever holding res.
// ---------------------------------------------------------------------------

// Main-loop delivery of queued green->main messages (Phase A channel). Pops
// every pending serialized message under msgs_mtx, deserializes each on the
// EMBEDDING isolate (full structured clone; transferred ArrayBuffers are
// re-attached from their out-of-band BackingStore via
// ValueDeserializer::TransferArrayBuffer), and invokes the persisted JS
// deliverer deliver_fn(id, message). Runs on the main loop only (the arm
// callback thread). A message that fails to deserialize is dropped -- the arm
// callback cannot propagate a JS exception back to the posting body. The
// ep->closed check stops delivery if user JS inside the deliverer closed the
// endpoint mid-burst (FnConduitClose only schedules the async uv_close, so ep
// stays alive -- g_tbl still owns it -- until ArmCloseCb erases it after this
// callback returns).
static void DeliverPendingMessages(GreenConduitEndpoint* ep, v8::Isolate* iso) {
  if (ep->msg_deliver_fn.IsEmpty()) {
    // No consumer bound: drop queued messages. Phase A binds the deliverer
    // before __drive_persist, so this only happens on misuse.
    std::lock_guard<std::mutex> lk(ep->msgs_mtx);
    ep->pending_msgs.clear();
    return;
  }
  std::deque<GreenQueuedMessage> items;
  {
    std::lock_guard<std::mutex> lk(ep->msgs_mtx);
    items.swap(ep->pending_msgs);
  }
  if (items.empty()) return;
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  v8::Local<v8::Function> fn =
      v8::Local<v8::Function>::New(iso, ep->msg_deliver_fn);
  for (GreenQueuedMessage& item : items) {
    if (ep->closed.load(std::memory_order_acquire)) break;
    v8::Local<v8::Value> msg;
    {
      // Phase C: recreate any SharedArrayBuffers from their out-of-band backing
      // stores before the byte stream is read, so ReadValue can resolve the SAB
      // placeholders it contains (mirrors node_messaging.cc Deserialize). The
      // enclosing HandleScope (FnConduitArmCb) roots the recreated SABs and msg.
      GreenSABDeserializerDelegate sab_delegate(&item.shared_array_buffers);
      v8::ValueDeserializer deserializer(iso, item.data.data(),
                                         item.data.size(), &sab_delegate);
      for (uint32_t i = 0; i < item.transfers.size(); ++i) {
        v8::Local<v8::ArrayBuffer> ab =
            v8::ArrayBuffer::New(iso, std::move(item.transfers[i]));
        deserializer.TransferArrayBuffer(i, ab);
      }
      if (deserializer.ReadHeader(ctx).IsNothing()) continue;
      if (!deserializer.ReadValue(ctx).ToLocal(&msg)) continue;
    }
    v8::Local<v8::Value> argv[2] = {
        v8::Number::New(iso, static_cast<double>(ep->id)), msg};
    fn->Call(ctx, v8::Null(iso), 2, argv).FromMaybe(v8::Local<v8::Value>());
  }
}

static void FnConduitArmCb(uv_async_t* h) {
  auto* ep = static_cast<GreenConduitEndpoint*>(h->data);
  if (ep == nullptr || !ep->arm_ok)
    return;
  // Runs on the main loop thread == main isolate that persisted drain_fn.
  v8::Isolate* iso = v8::Isolate::GetCurrent();
  v8::HandleScope scope(iso);
  v8::Context::Scope ctx_scope(iso->GetCurrentContext());
  if (!ep->drain_fn.IsEmpty() && ep->stream_active) {
    v8::Local<v8::Function> fn = v8::Local<v8::Function>::New(iso, ep->drain_fn);
    v8::Local<v8::Value> argv[1] = {v8::Number::New(iso, static_cast<double>(ep->id))};
    fn->Call(iso->GetCurrentContext(), v8::Null(iso), 1, argv).FromMaybe(v8::Local<v8::Value>());
  }
  // Phase A message channel: deliver any queued green->main messages (works
  // even when no res is bound -- stream_active only gates the res drain path).
  DeliverPendingMessages(ep, iso);
}

// __conduit_bind(id, drainFn): mark the endpoint stream-active and persist the
// main-loop drain runner. Runs on the main loop. The drain runner pops out_pipe
// via native.__conduit_drain and writes each chunk to res, handling pause/drain.
void FnConduitBind(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 2 || !args[0]->IsNumber() || !args[1]->IsFunction()) {
    ThrowConduitError(iso, "__conduit_bind(id, drainFn): id must be number, drainFn a function");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) {
    iso->ThrowException(v8::Exception::RangeError(
        v8::String::NewFromUtf8(iso, "unknown conduit endpoint id",
                                v8::NewStringType::kNormal)
            .ToLocalChecked()));
    return;
  }
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    ep->stream_active = true;
  }
  v8::Local<v8::Function> f = v8::Local<v8::Function>::Cast(args[1]);
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    if (!ep->drain_fn.IsEmpty()) ep->drain_fn.Reset();
    ep->drain_fn.Reset(iso, f);
  }
  args.GetReturnValue().SetUndefined();
}

// __conduit_drain(id): pop out_pipe (and repopulate from overflow up to budget),
// advance byte bookkeeping, RETURN the popped chunks as a JS array. Called by
// the main-loop drain runner from the embedding loop.
static void FnConduitDrainInternal(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_drain(id): id must be a number");
    return;
  }
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  std::deque<std::string> items;
  auto ep = LookupEndpoint(id);
  if (ep) {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    if (!ep->closed.load(std::memory_order_acquire) && ep->stream_active) {
      items.swap(ep->out_pipe);
      ep->out_bytes = 0;
      while (!ep->out_overflow.empty() &&
             ep->out_bytes + ep->out_overflow.front().size() <= ep->budget) {
        // Copy the chunk by VALUE before pop_front(): std::deque::pop_front()
        // invalidates references (C++ standard), so holding a const& c across
        // pop_front() was a dangling read (UB) that produced empty/zero-length
        // placeholders and dropped real outbound chunks under budget-pressure
        // backpressure. Copy first, then pop.
        const std::string c = ep->out_overflow.front();
        ep->out_overflow.pop_front();
        ep->overflow_bytes -= c.size();
        ep->out_pipe.push_back(c);
        ep->out_bytes += c.size();
      }
    }
  }
  v8::Local<v8::Array> arr = v8::Array::New(iso, static_cast<uint32_t>(items.size()));
  for (size_t i = 0; i < items.size(); i++) {
    arr->Set(ctx, static_cast<uint32_t>(i),
             v8::String::NewFromUtf8(iso, items[i].c_str(),
                                     v8::NewStringType::kNormal)
                 .ToLocalChecked())
        .Check();
  }
  args.GetReturnValue().Set(arr);
}

// write(chunk): marshal a plain string chunk onto the shared endpoint. Runs on
// whichever isolate owns the wrapper (main or green). Takes out_mtx ONLY --
// never while the scheduler holds react_mutex_ (the scheduler wait predicate,
// green-thread-scheduler.cc:490, is the other lock and this path never runs
// under it). That ordering is what keeps the conduit from deadlocking the
// green-thread scheduler.
void FnConduitWrite(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    // Late write on a freed endpoint: report not-writable (safe no-op). The
    // abort path locked a freed out_mtx mutex; never touch ep here.
    args.GetReturnValue().SetFalse();
    return;
  }
  if (args.Length() < 1 || !args[0]->IsString()) {
    ThrowConduitError(iso, "conduit.write(chunk): chunk must be a string");
    return;
  }
  v8::String::Utf8Value chunk(iso, args[0]);
  const std::string s(*chunk, chunk.length());
  const size_t len = s.size();
  bool over_budget = false;
  bool over_cap = false;
  uint64_t over_cap_bytes = 0;
  uint64_t drain_gen_at_park = 0;
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    // Snapshot the outbound drain generation INSIDE the same critical section
    // as the park decision. The drain sequence on the main loop is
    // __conduit_drain -> set_paused(false) -> __drive_rearm (gen note + arm):
    // the first two take out_mtx, so a drain that completed before this lock
    // is reflected here (its relay reset out_bytes under this same mutex),
    // and a drain that lands after takes the gen note after the snapshot and
    // re-arms the worker -- the pass then always sees the advance. There is no
    // interleaving where a freed capacity is missed by both sides.
    drain_gen_at_park = ConduitOutboundDrainGen();
    if (ep->closed.load(std::memory_order_acquire)) {
      args.GetReturnValue().SetFalse();
      return;
    }
    // Park authority (plan §2.2): the depth floor is the MANDATORY hard force-park
    // in BOTH modes. In kResWrite it is SUPPLEMENTED by ep->downserver_paused, the
    // main-thread res.write()===false signal read here under out_mtx (never
    // lock-free) so the body re-checks against actual socket accept. The depth
    // floor is never removed -- it is the only synchronous, race-free way to stop
    // a runaway body; downserver_paused only tightens timing.
    const bool over_depth = (ep->out_bytes + len > ep->budget);
    const bool park =
        (ep->mode == kBudgetDepth) ? over_depth : (ep->downserver_paused || over_depth);
    if (!park) {
      ep->out_pipe.push_back(s);
      ep->out_bytes += len;
    } else {
      // Out of active capacity: hand the chunk to the main loop's overflow relay
      // (it repopulates out_pipe from out_overflow onto res as res drains) so the
      // chunk is still delivered even while the body parks on it below.
      //
      // Runaway-overflow guard (kOutOverflowCapBytes): only once overflow is
      // ALREADY backed up does the cap apply -- a single oversized chunk on an
      // empty overflow queue still goes through (legitimate large writes; the
      // cooperative park still applies when the body awaits it). Past the cap
      // the write is rejected with a descriptive named Error AFTER the lock
      // scope (never raise a V8 exception under out_mtx); the chunk is not
      // queued and no arm fires. Cooperative bodies keep overflow at ~1 chunk
      // so the cap never fires for them.
      if (ep->overflow_bytes > 0 &&
          ep->overflow_bytes + len > kOutOverflowCapBytes) {
        over_cap = true;
        over_cap_bytes = ep->overflow_bytes + len;
      } else {
        ep->out_overflow.push_back(s);
        ep->overflow_bytes += len;
        over_budget = true;
      }
    }
  }
  if (over_cap) {
    const std::string msg =
        "conduit.write: outbound overflow cap exceeded (" +
        std::to_string(over_cap_bytes) + " bytes > " +
        std::to_string(kOutOverflowCapBytes) +
        " bytes): the body is producing faster than res drains and is NOT "
        "awaiting conn.write(), so nothing parks it. Await each write (the "
        "park resolves as res 'drain' frees capacity) or stop producing.";
    ThrowConduitError(iso, msg.c_str());
    return;
  }
  // Wake the main loop so the chunk is relayed to res on the next tick. The arm
  // callback runs on the main loop only (socket single-owner). Guard on arm_ok:
  // a closed endpoint has terminated its arm; sending on a closed/terminating
  // arm is the double-close that fired SIGABRT.
  if (ep->arm_ok)
    uv_async_send(reinterpret_cast<uv_async_t*>(&ep->arm));
  // Active outbound backpressure (Phase 4): when the write overflowed the budget
  // AND a green body is driving, park the body on a green Promise -- mirroring
  // how inbound read() suspends the body -- so `await conn.write()` yields the
  // green thread until downstream (res 'drain') frees capacity. GreenStartOutboundWrite
  // returns an EMPTY Local<Promise> when there is NO driving green body (a
  // non-body write, or a write() whose result is ignored): the body then takes
  // the passive path and this returns true, so existing behavior is unchanged.
  if (over_budget) {
    v8::Local<v8::Promise> p =
        GreenStartOutboundWrite(iso, ep->id, drain_gen_at_park);
    if (!p.IsEmpty()) {
      args.GetReturnValue().Set(p);
      return;
    }
  }
  args.GetReturnValue().Set(true);
}

// drain(): return and clear EVERYTHING in the pipe + overflow, as a JS array of
// strings. Phase-1 shared-identity evidence accessor (main loop only).
void FnConduitDrain(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    // Late drain on a freed endpoint: safe no-op (empty array / undefined).
    args.GetReturnValue().SetUndefined();
    return;
  }
  std::deque<std::string> items;
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    items.swap(ep->out_pipe);
    for (auto& o : ep->out_overflow) items.push_back(std::move(o));
    ep->out_overflow.clear();
    ep->out_bytes = 0;
    ep->overflow_bytes = 0;
  }
  v8::Local<v8::Array> arr = v8::Array::New(iso, static_cast<uint32_t>(items.size()));
  for (size_t i = 0; i < items.size(); i++) {
    arr->Set(ctx, static_cast<uint32_t>(i),
             v8::String::NewFromUtf8(iso, items[i].c_str(),
                                     v8::NewStringType::kNormal)
                 .ToLocalChecked())
        .Check();
  }
  args.GetReturnValue().Set(arr);
}

// uv_close() completion: erase the endpoint from the table and clear arm_ok.
// Must run on the main loop after the arm is fully closed.
void FnConduitArmCloseCb(uv_handle_t* h) {
  GreenConduitEndpoint* ep = static_cast<GreenConduitEndpoint*>(h->data);
  if (ep == nullptr) return;
  // Keep the endpoint alive across the whole callback. g_tbl is the endpoint's
  // sole owner, so the erase below frees it; the write to ep->arm_ok that
  // followed would then be a use-after-free (a backref to ep may still be live
  // in a JS wrapper until EndpointFrom re-validation drops it). Holding a
  // shared_ptr until the end closes that window (STRONGER FIX; the primary fix
  // makes EndpointFrom return nullptr for a freed endpoint).
  std::shared_ptr<GreenConduitEndpoint> keep;
  {
    std::lock_guard<std::mutex> lk(g_tbl_mtx);
    auto it = g_tbl.find(ep->id);
    if (it == g_tbl.end()) return;  // already gone (defensive): don't touch freed ep
    keep = it->second;              // shared ownership -> defer the free until here
    g_tbl.erase(it);
  }
  ep->arm_ok = false;
  // keep destroyed here; arm_ok is already false (set by FnConduitClose before
  // uv_close), so the dtor does NOT schedule a second uv_close (no recursion).
}

void FnConduitClose(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    // Late close on a freed endpoint: safe no-op (the EXIT=134 surface). Do NOT
    // touch ep -- FnConduitArmCloseCb already freed it; locking ep->out_mtx here
    // is what aborted. Just return.
    args.GetReturnValue().SetUndefined();
    return;
  }
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    // Idempotent: if the arm is already closing, do not close it twice (the
    // double-close that fired SIGABRT). Closing is async; the arm stays live
    // for the pending close to finish.
    if (ep->closed.load(std::memory_order_acquire)) {
      args.GetReturnValue().SetUndefined();
      return;
    }
    ep->closed.store(true, std::memory_order_release);
    ep->arm_ok = false;
    uv_close(reinterpret_cast<uv_handle_t*>(&ep->arm), FnConduitArmCloseCb);
  }
  // Cancellation: a read parked on this endpoint (or any endpoint) now sees
  // ep->closed (atomic) on the worker's next drive pass and rejects instead of
  // blocking on EOF. Arm every persistent drive set so the worker wakes and
  // runs that pass. Runs on the main loop; the arm cb only sets the wake flag +
  // Reactivates the wake descriptor, so nothing nests into the drive and no
  // scheduler react_mutex_ is taken here.
  GreenPersistArmAll();
  args.GetReturnValue().SetUndefined();
}

// __conduit_set_budget(id, bytes): cap bytes actively backed to res.
void FnConduitSetBudget(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_set_budget(id, bytes): bad args");
    return;
  }
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(iso->GetCurrentContext()).ToChecked()));
  const uint64_t b = args.Length() > 1 && args[1]->IsNumber()
                         ? static_cast<uint64_t>(
                               static_cast<double>(args[1]->NumberValue(iso->GetCurrentContext()).ToChecked()))
                         : 65536;
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return;
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    ep->budget = b;
  }
  args.GetReturnValue().SetUndefined();
}

// __conduit_set_paused(id, bool): set ep->downserver_paused on the main loop,
// driven DIRECTLY by res.write()===false (kResWrite tighter gate). Holds ep->out_mtx
// exactly like every endpoint state read by FnConduitWrite (never lock-free), and
// must NOT hold it across GreenPersistArmAll (set under lock, return, then re-arm)
// -- mirror FnConduitAbort's set-under-lock-then-arm pattern (green_threads.cc close).
void FnConduitSetPaused(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_set_paused(id, bool): bad args");
    return;
  }
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(iso->GetCurrentContext()).ToChecked()));
  const bool paused = args.Length() >= 2 && args[1]->IsBoolean()
                           ? args[1]->BooleanValue(iso)
                           : false;
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return;
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    ep->downserver_paused = paused;
  }
  args.GetReturnValue().SetUndefined();
}

// __conduit_query(id): return {id, budget, out_pipe_bytes, overflow_bytes,
// delivered_bytes, stream_active, closed, mode, downserver_paused} for
// harness assertions.
void FnConduitQuery(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_query(id): id must be a number");
    return;
  }
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  uint64_t out_bytes = 0, overflow_bytes = 0, delivered = 0;
  bool stream_active = false, closed = false;
  uint64_t budget = 65536;
  BpMode mode = kBudgetDepth;
  bool downserver_paused = false;
  if (ep) {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    out_bytes = ep->out_bytes;
    overflow_bytes = ep->overflow_bytes;
    delivered = ep->delivered;
    stream_active = ep->stream_active;
    closed = ep->closed.load(std::memory_order_acquire);
    budget = ep->budget;
    mode = ep->mode;
    downserver_paused = ep->downserver_paused;
  }
  v8::Local<v8::Object> o = v8::Object::New(iso);
  auto seti = [&](const char* n, uint64_t v) {
    o->Set(ctx, v8::String::NewFromUtf8(iso, n).ToLocalChecked(),
           v8::Number::New(iso, static_cast<double>(v))).Check();
  };
  seti("id", static_cast<uint64_t>(id));
  seti("budget", budget);
  seti("out_pipe_bytes", out_bytes);
  seti("overflow_bytes", overflow_bytes);
  seti("delivered_bytes", delivered);
  seti("stream_active", stream_active ? 1u : 0u);
  seti("closed", closed ? 1u : 0u);
  seti("mode", mode == kBudgetDepth ? 0u : 1u);
  seti("downserver_paused", downserver_paused ? 1u : 0u);
  args.GetReturnValue().Set(o);
}

void FnCreateEndpoint(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  // Owning-boundary guard (plan §4.5 Row 2b teardown-exclusivity hard gate):
  // the arm below initializes on uv_default_loop() and its callback services
  // the CALLER's conduit RPC, so a foreign-thread (worker-realm) caller would
  // race the main loop's uv_run AND make the main thread service a foreign
  // Environment's emb RPC after that Environment may already be draining its
  // cleanup queue -- the same owning-boundary class as PersistDrive's guard
  // in src/green_threads.cc. Reject before ANY state mutation (id fetch,
  // endpoint allocation, arm init, table insert). The captured thread is
  // provably the embedding main thread -- see g_emb_main_thread.
  if (!pthread_equal(pthread_self(), g_emb_main_thread)) {
    ThrowConduitError(
        iso,
        "green_threads.create_conduit_endpoint: must be called on the "
        "embedding main thread; worker-thread conduit endpoints are not "
        "supported");
    return;
  }
  int64_t id = g_next_id.fetch_add(1, std::memory_order_relaxed);
  auto ep = std::make_shared<GreenConduitEndpoint>();
  ep->id = id;
  ep->closed.store(false, std::memory_order_release);
  // Mode is a construction-time property (plan §3.1): endpoint creation runs on
  // the main loop single-threaded, so a plain assignment is race-free. Default
  // kBudgetDepth keeps every existing caller/test/example byte-for-byte unchanged.
  ep->mode = (args.Length() >= 1 && args[0]->IsNumber() &&
              static_cast<int64_t>(
                  static_cast<double>(args[0]->NumberValue(iso->GetCurrentContext()).ToChecked())) != 0)
                 ? kResWrite
                 : kBudgetDepth;
  GreenConduitEndpoint* ep_raw = ep.get();
  // The arm is created on the embedding (main) loop; endpoint creation is
  // main-thread-only -- enforced by the entry guard against g_emb_main_thread
  // -- so this is safe. uv_async_send from any thread then just wakes the
  // loop; the callback runs on the main loop only.
  if (uv_async_init(uv_default_loop(), reinterpret_cast<uv_async_t*>(&ep->arm),
                    FnConduitArmCb) == 0) {
    ep->arm.data = ep_raw;
    ep->arm_ok = true;
  }
  {
    std::lock_guard<std::mutex> lk(g_tbl_mtx);
    g_tbl.emplace(id, std::move(ep));
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  args.GetReturnValue().Set(BuildWrapper(iso, ctx, id, ep_raw));
}

void FnWrapEndpoint(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (!args[0]->IsNumber()) {
    ThrowConduitError(
        iso, "green_threads.__wrap_conduit_endpoint(id): id must be a number");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) {
    // Unknown/erased id: build a DEAD wrapper (null backref, id field only)
    // instead of throwing. The endpoint is (or was) terminal-closed, and every
    // method on this wrapper resolves EndpointFrom to null and takes the
    // terminal-close path (read/recv reject with the close string; write and
    // friends report not-bound). This keeps the drive worker's body first-run
    // deterministic when main-loop close+erase lands between __drive_persist
    // and the body's first statement: the body observes the same terminal
    // rejection either way, instead of a WRAP-time RangeError that races the
    // erase.
    args.GetReturnValue().Set(BuildWrapper(iso, ctx, id, nullptr));
    return;
  }
  args.GetReturnValue().Set(BuildWrapper(iso, ctx, id, ep.get()));
}

// --- Phase 3 inbound delivery (main-loop thread only) ------------------------
//
// The main loop owns the inbound side: it pushes plain-data chunks (+ an EOF)
// onto the endpoint's in_pipe and re-arms the parked body's drive set. The
// owning DriveResumePass (main-loop arm callback) then pulls the next chunk and
// resolves the body's awaited conn.read() into its own queue -- the same
// owner-local park/resume hand-off as gtRead. No live inbound Handle is ever
// carried across an isolate; only marshalled plain strings move.

// Pull the next buffered inbound read for `id`. Returns true when a read is
// ready: *out is the chunk payload (empty string) and *eof marks EOF. Checks the
// real chunks first (FIFO), then a pending EOF, so a burst of fed chunks is
// consumed in order and only drained chunks later surface EOF. Locks in_mtx --
// never under the scheduler react_mutex_.
bool ConduitTryDequeueInbound(int64_t id, std::string& out, bool* eof, bool* reject, bool* aborted) {
  auto ep = LookupEndpoint(id);
  // Endpoint GONE from the table == terminal closed: the only erase site is
  // FnConduitArmCloseCb, which runs after FnConduitClose scheduled uv_close.
  // The worker's pass can run AFTER that erase (the main-loop close cb and the
  // worker's wake race with no ordering guarantee -- the old main-thread pass
  // won that race by construction; the worker does not), so a missing endpoint
  // must reject the parked read exactly like the closed branch below, never
  // return false (which would leave the body parked on a dead connection
  // forever).
  if (ep == nullptr) {
    *reject = true;
    *eof = false;
    *aborted = false;
    out = "conduit endpoint closed while conn.read() was parked";
    return true;
  }
  // Abort/cancel takes precedence over everything: the connection was torn down
  // hard mid-read, so the parked read() must REJECT (throw), not resolve. The
  // caller's message is carried across via *out so the worker's pass can rebuild
  // a faithful Error. ep->aborted/abort_msg are written on the main loop by
  // FnConduitAbort (idempotent; msg first, then aborted.store(release) under
  // out_mtx) and read HERE on the persistent-drive worker: the acquire load of
  // aborted orders the msg write before the lock-free read, no conduit lock is
  // needed, and no lock is ever taken under react_mutex_.
  if (ep->aborted.load(std::memory_order_acquire)) {
    *reject = true;
    *eof = false;
    *aborted = true;
    out = ep->abort_msg;
    return true;
  }
  // Cancellation: a read parked on an endpoint that has since been closed must
  // reject rather than block on EOF -- the connection was torn down mid-read.
  // ep->closed is written on the main loop (FnConduitClose) and read HERE on
  // the persistent-drive worker: the atomic acquire load is race-free without
  // taking out_mtx (and avoids holding in_mtx + out_mtx together, preserving
  // lock order).
  if (ep->closed.load(std::memory_order_acquire)) {
    *reject = true;
    *eof = false;
    *aborted = false;
    out = "conduit endpoint closed while conn.read() was parked";
    return true;
  }
  std::lock_guard<std::mutex> lk(ep->in_mtx);
  *reject = false;
  *aborted = false;
  if (!ep->in_pipe.empty()) {
    out = std::move(ep->in_pipe.front());
    ep->in_pipe.pop_front();
    return true;
  }
  if (ep->in_eof) {
    ep->in_eof = false;
    *eof = true;
    out.clear();
    return true;
  }
  return false;
}

// Non-blocking abort peek: true when `id`'s endpoint was hard-aborted, and *out
// carries the caller's abort reason. Runs on the persistent-drive worker (the
// pass's outbound loop), no conduit lock -- ep->aborted is atomic (acquire load
// orders the main loop's msg write before this lock-free read; FnConduitAbort
// is idempotent, so no concurrent writer can exist).
bool ConduitEndpointAborted(int64_t id, std::string& out) {
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return false;
  if (ep->aborted.load(std::memory_order_acquire)) { out = ep->abort_msg; return true; }
  return false;
}

// Global outbound-drain generation -- the capacity-free signal for parked
// conn.write()s (see green_conduit_endpoint.h). Monotonic, atomics-only:
// noted by native __drive_rearm on the main loop (the res 'drain' relay wake
// and the harnesses' manual stand-in), snapshotted by FnConduitWrite under
// out_mtx at park time, consumed by the worker's drive pass. Deliberately
// NOT noted by the inbound feed / abort / close arms (GreenPersistArmAll) and
// NOT by __conduit_drain: a drain call is capacity consumption/observation
// (ph4_outbound_park.js phase (a) proves a parked write must stay parked
// across one), and an abort rejects at the pass instead.
static std::atomic<uint64_t> g_out_drain_gen{0};

uint64_t ConduitOutboundDrainGen() {
  return g_out_drain_gen.load(std::memory_order_acquire);
}

void ConduitNoteOutboundDrain() {
  g_out_drain_gen.fetch_add(1, std::memory_order_release);
}

// Terminal-state peek for the drive pass's outbound resolve. A closed (or
// table-gone) endpoint can never see another drain event, so a write parked
// on it resolves terminally -- the body's next write then observes the closed
// endpoint (FnConduitWrite -> SetFalse) and unwinds gracefully, which is the
// pre-gating behavior for this state. LookupEndpoint from the worker pass is
// the same pattern ConduitEndpointAborted already uses.
bool ConduitEndpointClosedOrGone(int64_t id) {
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return true;  // gone: terminal (freed only via the arm close cb)
  return ep->closed.load(std::memory_order_acquire);
}

// Non-blocking check whether `id` has a buffered chunk or a pending EOF. Used by
// DriveResumePass to decide whether to re-arm the set (burst draining).
bool ConduitPeekInbound(int64_t id) {
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return false;
  std::lock_guard<std::mutex> lk(ep->in_mtx);
  return !ep->in_pipe.empty() || ep->in_eof;
}

// conn.read() -- the green-body entry. Runs on whichever isolate owns the
// wrapper; when called from inside a green body (args_this addresses a live
// endpoint) it returns a green Promise that parks the body until the main loop
// feeds the endpoint, via GreenStartInboundRead. Called OUTSIDE a body (e.g. the
// main loop re-wrapping an id) there is no driving body to suspend, so it reports
// a clear error rather than silently returning a promise that never settles.
void FnConduitRead(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    // Terminal-closed read. EndpointFrom returns null in two cases: the
    // receiver is not a wrapper (no id field), or the wrapper's endpoint is
    // GONE from the table -- erased by FnConduitArmCloseCb after close(),
    // the same terminal state the drive pass's dequeue reports as "closed
    // while parked". The persistent drive worker now runs body statements
    // concurrently with main-loop close+erase, so a read() landing after the
    // erase is a normal terminal outcome, not a programming error: for a
    // wrapper that still carries its id, return an ALREADY-REJECTED promise
    // with the exact close string (plain-data string -- the pass's graceful
    // reject uses the same value, and strings survive the settle-value copy
    // byte-for-byte). Rejecting immediately rather than queuing a park is
    // deliberate: the endpoint is gone, so no feed/close/abort can ever wake
    // the worker to dequeue this read -- a parked read would hang forever.
    v8::Local<v8::Object> self = v8::Local<v8::Object>::Cast(args.This());
    if (self->InternalFieldCount() > 0) {
      v8::Local<v8::External> id_ext =
          v8::Local<v8::External>::Cast(self->GetInternalField(0));
      if (id_ext->IsExternal()) {
        v8::Local<v8::Context> ctx = iso->GetCurrentContext();
        v8::Local<v8::Promise::Resolver> res;
        if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return;
        res->Reject(ctx, v8::String::NewFromUtf8(
            iso, "conduit endpoint closed while conn.read() was parked",
            v8::NewStringType::kNormal).ToLocalChecked()).FromMaybe(false);
        args.GetReturnValue().Set(res->GetPromise());
        return;
      }
    }
    ThrowConduitError(iso, "conduit endpoint wrapper is not bound to an endpoint");
    return;
  }
  int64_t id = ep->id;
  v8::Local<v8::Promise> p = GreenStartInboundRead(iso, id);
  if (p.IsEmpty()) return;  // GreenStartInboundRead already threw the reason.
  args.GetReturnValue().Set(p);
}

// __conduit_feed(id, payload): main-loop delivery of one inbound chunk. Pushes
// the plain string onto the endpoint's in_pipe (in_mtx) and re-arms every
// persistent drive set so each owning DriveResumePass can resolve the next
// conn.read(). Runs on the event-loop thread only -- never from a worker/IO path.
void FnConduitFeed(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 2 || !args[0]->IsNumber() || !args[1]->IsString()) {
    ThrowConduitError(iso,
        "__conduit_feed(id, payload): id must be number, payload a string");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  v8::String::Utf8Value payload(iso, args[1]);
  const std::string s(*payload, payload.length());
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return;  // unknown/closed endpoint: nothing to deliver to.
  {
    std::lock_guard<std::mutex> lk(ep->in_mtx);
    ep->in_pipe.push_back(s);
  }
  GreenPersistArmAll();
  args.GetReturnValue().SetUndefined();
}

// __conduit_feed_eof(id): main-loop delivery of an EOF (the connection closed).
// Resolves the body's next conn.read() as JS null, letting the co-process end its
// read loop cleanly. Same main-loop-only, arm-the-set delivery as __conduit_feed.
void FnConduitFeedEof(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_feed_eof(id): id must be a number");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return;
  {
    std::lock_guard<std::mutex> lk(ep->in_mtx);
    ep->in_eof = true;
  }
  GreenPersistArmAll();
  args.GetReturnValue().SetUndefined();
}

// __conduit_abort(id, msg): main-loop hard abort/cancel of endpoint `id`. Marks
// the endpoint aborted (ep->aborted, with the caller's reason in ep->abort_msg)
// BEFORE arming, so the next DriveResumePass REJECTS the body's parked read()
// (via ConduitTryDequeueInbound -> reject) and parked write() (via the outbound
// loop -> ConduitEndpointAborted) with a faithful Error(msg) -- the opposite of
// graceful EOF, which resolves null so the read loop breaks. Rejected parked
// promises make the body's await throw, its body Promise reject, and the caller's
// Promise.all/spawn settle instead of hanging.
//
// Runs on the main loop only (mirrors __conduit_feed/__conduit_feed_eof); a body
// never calls it. Sets ep->aborted inside out_mtx to match FnConduitClose's
// idempotency/closed-write convention, then arms the drive set outside any
// conduit lock -- so no conduit lock is ever held under the scheduler's
// react_mutex_.
void FnConduitAbort(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 1 || !args[0]->IsNumber()) {
    ThrowConduitError(iso, "__conduit_abort(id, msg): id must be a number");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  std::string msg;
  if (args.Length() >= 2 && args[1]->IsString()) {
    v8::String::Utf8Value m(iso, args[1]);
    msg.assign(*m, m.length());
  }
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) return;  // unknown/closed endpoint: nothing to abort.
  // Mark aborted (and cache the reason) BEFORE arming so the armed drive pass
  // sees it and rejects parked bodies. Set under out_mtx, same convention as
  // FnConduitClose writes closed -- never held across GreenPersistArmAll.
  // Idempotent: the first reason wins -- abort_msg is written BEFORE the
  // release store of aborted, so lock-free readers (the worker's dequeue paths)
  // can never observe a half-updated state, and a second abort cannot race a
  // reader by overwriting the msg.
  {
    std::lock_guard<std::mutex> lk(ep->out_mtx);
    if (!ep->aborted.load(std::memory_order_acquire)) {
      ep->abort_msg = msg;
      ep->aborted.store(true, std::memory_order_release);
    }
  }
  GreenPersistArmAll();
  args.GetReturnValue().SetUndefined();
}

// postMessage(message, [transferList]) -- the Phase A green->main message
// channel entry (wired on the endpoint wrapper, so a green body calls
// conn.postMessage(...)). Runs on whichever isolate owns the wrapper. From a
// green body it serializes `message` on the GREEN isolate with
// v8::ValueSerializer into a NEUTRAL BYTE BUFFER (no V8 handle crosses the
// boundary), queues it under msgs_mtx, and uv_async_sends the endpoint's arm
// -- the SAME wake conduit writes use -- so the main-loop deliverer
// (FnConduitArmCb -> DeliverPendingMessages) deserializes and emits it.
//
// Transfer-list rules mirror Message::Serialize (node_messaging.cc): entries
// must be detachable, un-detached ArrayBuffers with no duplicates. After a
// successful serialize each source buffer is DETACHED and its BackingStore
// moves out of band (ownership transfer, not copy).
//
// SharedArrayBuffer (Phase C): an SAB placed anywhere in the message object
// graph is picked up automatically by the delegate below -- its BackingStore is
// extracted out of band (NOT detached; shared, never moved) and recreated on the
// main isolate. This is exactly how node_messaging.cc handles SAB, and unlike
// ArrayBuffer the source SAB stays live so both sides share one memory.
void FnConduitPostMessage(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    ThrowConduitError(iso, "conduit endpoint wrapper is not bound to an endpoint");
    return;
  }
  if (args.Length() < 1) {
    ThrowConduitError(iso, "postMessage(message, [transferList]): message is required");
    return;
  }
  // Validate the transfer list up front (before any detachable side effect).
  std::vector<v8::Local<v8::ArrayBuffer>> transfer_abs;
  if (args.Length() >= 2 && !args[1]->IsUndefined() && !args[1]->IsNull()) {
    if (!args[1]->IsArray()) {
      ThrowConduitError(iso,
          "postMessage(message, transferList): transferList must be an array");
      return;
    }
    v8::Local<v8::Array> list = v8::Local<v8::Array>::Cast(args[1]);
    for (uint32_t i = 0; i < list->Length(); ++i) {
      v8::Local<v8::Value> entry;
      if (!list->Get(iso->GetCurrentContext(), i).ToLocal(&entry)) return;
      if (!entry->IsArrayBuffer()) {
        ThrowConduitError(iso,
            "postMessage: transfer list entries must be ArrayBuffers");
        return;
      }
      v8::Local<v8::ArrayBuffer> ab = v8::Local<v8::ArrayBuffer>::Cast(entry);
      if (!ab->IsDetachable() || ab->WasDetached()) {
        ThrowConduitError(iso,
            "postMessage: ArrayBuffer is not detachable or already detached");
        return;
      }
      for (v8::Local<v8::ArrayBuffer> seen : transfer_abs) {
        if (seen == ab) {
          ThrowConduitError(iso,
              "postMessage: transfer list contains duplicate ArrayBuffer");
          return;
        }
      }
      transfer_abs.push_back(ab);
    }
  }
  // Serialize on THIS isolate into a neutral byte buffer. The whole run is
  // inside a GC-free always-allocate window (GreenAlwaysAllocateScope, the
  // LiftCapturedValues guard): on the green 8t CoW heap an in-flight
  // collection mid-serialize would relocate the values being walked. No
  // Delegate is passed -- plain structured clone + ArrayBuffer transfer need
  // none (V8's default delegate rejects host objects / wasm).
  // Phase C: a shared-array-buffer delegate extracts any SAB's backing store
  // out of band (never detached -- shared) as WriteValue walks the graph.
  std::vector<std::shared_ptr<v8::BackingStore>> sab_stores;
  GreenSABSerializerDelegate sab_delegate(&sab_stores);
  v8::ValueSerializer serializer(iso, &sab_delegate);
  for (uint32_t i = 0; i < transfer_abs.size(); ++i)
    serializer.TransferArrayBuffer(i, transfer_abs[i]);
  std::vector<std::shared_ptr<v8::BackingStore>> stores;
  {
    GreenAlwaysAllocateScope gc_guard(iso);
    serializer.WriteHeader();
    if (serializer.WriteValue(iso->GetCurrentContext(), args[0]).IsNothing())
      return;  // V8 already threw (DataCloneError class); surface it as-is.
    // Serialization succeeded: move ownership of each transferred buffer out
    // of this isolate -- keep its BackingStore, then detach the source
    // (Message::Serialize does the same; the detached source is the evidence
    // the transfer is an ownership move, not a copy).
    stores.reserve(transfer_abs.size());
    for (v8::Local<v8::ArrayBuffer> ab : transfer_abs) {
      std::shared_ptr<v8::BackingStore> bs = ab->GetBackingStore();
      if (ab->Detach(v8::Local<v8::Value>()).IsNothing()) return;
      stores.push_back(std::move(bs));
    }
  }
  std::pair<uint8_t*, size_t> out = serializer.Release();
  GreenQueuedMessage qm;
  qm.data.assign(out.first, out.first + out.second);
  // Release() hands over the wire buffer, which the serializer grew with
  // base::Realloc -- base::Free is plain free() on every platform Node builds
  // for (deps/v8/src/base/platform/memory.h), so std::free is the matched
  // deallocation.
  std::free(out.first);
  qm.transfers = std::move(stores);
  // Phase C: hand the out-of-band SAB backing stores across the boundary with
  // the wire bytes; DeliverPendingMessages recreates the SABs from them so both
  // isolates share one backing store.
  qm.shared_array_buffers = std::move(sab_stores);
  {
    std::lock_guard<std::mutex> lk(ep->msgs_mtx);
    if (ep->closed.load(std::memory_order_acquire)) return;  // endpoint closed mid-post: drop the message.
    ep->pending_msgs.push_back(std::move(qm));
  }
  // Wake the main loop through the SAME conduit wake path FnConduitWrite
  // uses. Guard on arm_ok: a closed endpoint has terminated its arm (sending
  // on a closed/terminating arm is the double-close that fired SIGABRT).
  if (ep->arm_ok)
    uv_async_send(reinterpret_cast<uv_async_t*>(&ep->arm));
  args.GetReturnValue().SetUndefined();
}

// ---------------------------------------------------------------------------
// Phase B: main->body message channel (the reversal of Phase A).
//
// The main loop serializes a message ON THE EMBEDDING isolate into the same
// neutral wire format (FnConduitPostToBody), queues it on pending_in_msgs, and
// re-arms the persistent drive sets (GreenPersistArmAll). The body receives it
// via conn.recv(): either the FnConduitRecv fast path (a message is already
// queued -- dequeue + deserialize IN THE BODY'S GREEN CONTEXT + resolve) or a
// cooperative park (GreenStartInMsgRecv) that the owning DriveResumePass
// resolves on the next arm wake, mirroring the conn.read() inbound path.
// ---------------------------------------------------------------------------

// Deserialize one queued message's neutral wire bytes on `iso` (declared in the
// header; used by both the FnConduitRecv fast path here and DriveResumePass in
// green_threads.cc). Transferred ArrayBuffers are re-attached from their
// out-of-band BackingStores via ValueDeserializer::TransferArrayBuffer -- the
// ownership move completed at post time (source detached), the bytes are simply
// re-homed on the receiving isolate. Returns false on an unreadable wire format.
bool ConduitDeserializeMsg(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                           GreenQueuedMessage& qm, v8::Local<v8::Value>* out) {
  // Phase C: recreate any SharedArrayBuffers from their out-of-band backing
  // stores before the byte stream is read, so ReadValue can resolve the SAB
  // placeholders (mirrors node_messaging.cc Deserialize). The caller already
  // holds a live HandleScope, which roots these recreated SABs and the returned
  // value -- adding an inner scope here would unroot `out` on return.
  GreenSABDeserializerDelegate sab_delegate(&qm.shared_array_buffers);
  v8::ValueDeserializer deserializer(iso, qm.data.data(), qm.data.size(),
                                     &sab_delegate);
  for (uint32_t i = 0; i < qm.transfers.size(); ++i) {
    v8::Local<v8::ArrayBuffer> ab =
        v8::ArrayBuffer::New(iso, std::move(qm.transfers[i]));
    deserializer.TransferArrayBuffer(i, ab);
  }
  if (deserializer.ReadHeader(ctx).IsNothing()) return false;
  return deserializer.ReadValue(ctx).ToLocal(out);
}

// Serialize `value` into the neutral Phase A/B wire format (declared in the
// header; used by the green require RPC bridge in green_threads.cc). Mirrors
// the FnConduitPostMessage serializer core minus the transfer list (copy
// semantics -- the RPC bridge has no transfer channel in v1). Unlike
// FnConduitPostMessage (which lets a DataCloneError surface to the JS caller
// as-is), this helper CAPTURES the failure into *err and leaves the isolate
// clean: the scoped TryCatch's destructor runs Reset() ->
// clear_internal_exception() (deps/v8/src/api/api.cc), so the pump-side
// enumerator can continue with the next export after one fails to clone.
bool GreenSerializeValue(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                         v8::Local<v8::Value> value, GreenQueuedMessage* qm,
                         std::string* err) {
  // Phase C parity: an SAB anywhere in the graph has its BackingStore extracted
  // out of band (shared, never detached) and is recreated on the reading side.
  std::vector<std::shared_ptr<v8::BackingStore>> sab_stores;
  GreenSABSerializerDelegate sab_delegate(&sab_stores);
  v8::ValueSerializer serializer(iso, &sab_delegate);
  {
    // Same GC-free always-allocate window FnConduitPostMessage uses: on the
    // green 8t CoW heap an in-flight collection mid-serialize would relocate
    // the values being walked.
    GreenAlwaysAllocateScope gc_guard(iso);
    v8::TryCatch tc(iso);
    serializer.WriteHeader();
    if (serializer.WriteValue(ctx, value).IsNothing()) {
      if (tc.HasCaught()) {
        v8::String::Utf8Value m(iso, tc.Exception());
        if (err != nullptr) err->assign(*m, m.length());
      } else if (err != nullptr) {
        err->assign("ValueSerializer::WriteValue failed");
      }
      return false;
    }
  }
  std::pair<uint8_t*, size_t> out = serializer.Release();
  qm->data.assign(out.first, out.first + out.second);
  // Release() hands over the wire buffer grown with base::Realloc -- base::Free
  // is plain free() on every platform Node builds for, so std::free is the
  // matched deallocation (same as FnConduitPostMessage).
  std::free(out.first);
  qm->shared_array_buffers = std::move(sab_stores);
  return true;
}

// Pull the next main-posted message for `id` off pending_in_msgs. Returns true
// when a recv is ready: *out carries the neutral wire bytes, or *reject marks a
// terminal state (a hard abort -- *abort_msg carries the reason -- or a closed
// endpoint). ep->aborted/ep->closed are atomic: the main loop writes them
// (FnConduitAbort idempotent / FnConduitClose), the persistent-drive worker
// reads them here lock-free (acquire loads order the writes); msgs_mtx
// serializes the dequeues (main-loop poster vs. body-side consumer) and is
// never held across any V8 call or uv_async_send.
bool ConduitTryDequeueInMsg(int64_t id, GreenQueuedMessage& out,
                            std::string& abort_msg, bool* reject, bool* aborted) {
  auto ep = LookupEndpoint(id);
  // Endpoint GONE == terminal closed (same erase-after-close race as
  // ConduitTryDequeueInbound): reject the parked recv instead of leaving the
  // body parked on a dead connection.
  if (ep == nullptr) {
    *reject = true;
    *aborted = false;
    return true;
  }
  // Abort/cancel takes precedence (mirror of the inbound read): the parked
  // recv() must REJECT with a faithful Error, not resolve.
  if (ep->aborted.load(std::memory_order_acquire)) {
    *reject = true;
    *aborted = true;
    abort_msg = ep->abort_msg;
    return true;
  }
  // Graceful close: reject (mirror of the inbound read's closed branch).
  if (ep->closed.load(std::memory_order_acquire)) {
    *reject = true;
    *aborted = false;
    return true;
  }
  std::lock_guard<std::mutex> lk(ep->msgs_mtx);
  *reject = false;
  *aborted = false;
  if (!ep->pending_in_msgs.empty()) {
    out = std::move(ep->pending_in_msgs.front());
    ep->pending_in_msgs.pop_front();
    return true;
  }
  return false;
}

// conn.recv() -- the Phase B body-side receive entry, wired on the endpoint
// wrapper (a green body calls `await conn.recv()`). Runs on whichever isolate
// owns the wrapper. Fast path: a main-posted message is already queued --
// dequeue it, deserialize IN THIS (green) context, and return an already-
// resolved Promise (no park). Otherwise park the body on a fresh green Promise
// via GreenStartInMsgRecv -- the same cooperative park/resume hand-off the
// inbound conn.read() uses (GreenStartInboundRead); the owning DriveResumePass
// dequeues + deserializes on the next main-loop arm wake. Called OUTSIDE a
// green body with an empty queue there is no driving body to suspend, so it
// reports a clear error rather than returning a Promise that never settles.
void FnConduitRecv(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  GreenConduitEndpoint* ep =
      EndpointFrom(v8::Local<v8::Object>::Cast(args.This()));
  if (ep == nullptr) {
    // Terminal-closed recv (mirror of FnConduitRead's dead branch): the
    // endpoint was erased after close -- reject immediately with the exact
    // close string the pass's msgs dequeue uses, never queue a park that no
    // wake can ever drain. A receiver with no id field is genuine misuse.
    v8::Local<v8::Object> self = v8::Local<v8::Object>::Cast(args.This());
    if (self->InternalFieldCount() > 0) {
      v8::Local<v8::External> id_ext =
          v8::Local<v8::External>::Cast(self->GetInternalField(0));
      if (id_ext->IsExternal()) {
        v8::Local<v8::Context> ctx = iso->GetCurrentContext();
        v8::Local<v8::Promise::Resolver> res;
        if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return;
        res->Reject(ctx, v8::String::NewFromUtf8(
            iso, "conduit endpoint closed while conn.recv() was pending",
            v8::NewStringType::kNormal).ToLocalChecked()).FromMaybe(false);
        args.GetReturnValue().Set(res->GetPromise());
        return;
      }
    }
    ThrowConduitError(iso, "conduit endpoint wrapper is not bound to an endpoint");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  // Fast path: dequeue + deserialize here, resolve immediately.
  GreenQueuedMessage qm;
  std::string abort_msg;
  bool reject = false, aborted = false;
  if (ConduitTryDequeueInMsg(ep->id, qm, abort_msg, &reject, &aborted)) {
    v8::Local<v8::Promise::Resolver> res;
    if (!v8::Promise::Resolver::New(ctx).ToLocal(&res)) return;
    if (reject) {
      if (aborted) {
        // Hard abort: reject with a REAL Error(msg) so the body's await throws
        // faithfully (same fidelity contract as the inbound abort branch).
        res->Reject(ctx, v8::Exception::Error(v8::String::NewFromUtf8(
            iso, abort_msg.c_str(), v8::NewStringType::kNormal).ToLocalChecked())).FromMaybe(false);
      } else {
        // Graceful close: reject with a plain-data STRING (mirrors the inbound
        // closed branch -- strings survive the settle-value copy byte-for-byte).
        res->Reject(ctx, v8::String::NewFromUtf8(
            iso, "conduit endpoint closed while conn.recv() was pending",
            v8::NewStringType::kNormal).ToLocalChecked()).FromMaybe(false);
      }
    } else {
      v8::Local<v8::Value> msg;
      if (ConduitDeserializeMsg(iso, ctx, qm, &msg)) {
        res->Resolve(ctx, msg).FromMaybe(false);
      } else {
        res->Reject(ctx, v8::Exception::Error(v8::String::NewFromUtf8(
            iso, "green_threads: failed to deserialize posted message",
            v8::NewStringType::kNormal).ToLocalChecked())).FromMaybe(false);
      }
    }
    args.GetReturnValue().Set(res->GetPromise());
    return;
  }
  // Nothing queued: park the body (GreenStartInMsgRecv throws the misuse reason
  // when called outside a green body).
  v8::Local<v8::Promise> p = GreenStartInMsgRecv(iso, ep->id);
  if (p.IsEmpty()) return;
  args.GetReturnValue().Set(p);
}

// __conduit_post_to_body(id, message, [transferList]) -- the Phase B main-side
// send. Runs on the MAIN loop (the embedding isolate) only: serializes `message`
// with the same v8::ValueSerializer Phase A uses (delegate added for SharedArray-
// Buffer support in Phase C), into the same NEUTRAL byte buffer -- whole
// serialize+detach inside a GreenAlwaysAllocateScope gc guard, mirroring
// FnConduitPostMessage. Any SAB in the message object graph has its backing store
// extracted out of band (never detached -- shared). Moves each transferred
// ArrayBuffer's ownership out of the main isolate (keep BackingStore, detach
// source), queues the wire bytes on pending_in_msgs under msgs_mtx, and re-arms
// every persistent drive set (GreenPersistArmAll) so the owning DriveResumePass
// resolves the body's parked conn.recv() -- the same wake __conduit_feed uses
// for inbound reads. Transfer-list rules mirror FnConduitPostMessage /
// node_messaging.cc: detachable, un-detached, duplicate-free ArrayBuffers.
void FnConduitPostToBody(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 2 || !args[0]->IsNumber()) {
    ThrowConduitError(iso,
        "__conduit_post_to_body(id, message, [transferList]): id must be number");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  const int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) {
    iso->ThrowException(v8::Exception::RangeError(
        v8::String::NewFromUtf8(iso, "unknown conduit endpoint id",
                                v8::NewStringType::kNormal)
            .ToLocalChecked()));
    return;
  }
  // Validate the transfer list up front (before any detachable side effect),
  // byte-for-byte the Phase A rules.
  std::vector<v8::Local<v8::ArrayBuffer>> transfer_abs;
  if (args.Length() >= 3 && !args[2]->IsUndefined() && !args[2]->IsNull()) {
    if (!args[2]->IsArray()) {
      ThrowConduitError(iso,
          "__conduit_post_to_body: transferList must be an array");
      return;
    }
    v8::Local<v8::Array> list = v8::Local<v8::Array>::Cast(args[2]);
    for (uint32_t i = 0; i < list->Length(); ++i) {
      v8::Local<v8::Value> entry;
      if (!list->Get(ctx, i).ToLocal(&entry)) return;
      if (!entry->IsArrayBuffer()) {
        ThrowConduitError(iso,
            "__conduit_post_to_body: transfer list entries must be ArrayBuffers");
        return;
      }
      v8::Local<v8::ArrayBuffer> ab = v8::Local<v8::ArrayBuffer>::Cast(entry);
      if (!ab->IsDetachable() || ab->WasDetached()) {
        ThrowConduitError(iso,
            "__conduit_post_to_body: ArrayBuffer is not detachable or already detached");
        return;
      }
      for (v8::Local<v8::ArrayBuffer> seen : transfer_abs) {
        if (seen == ab) {
          ThrowConduitError(iso,
              "__conduit_post_to_body: transfer list contains duplicate ArrayBuffer");
          return;
        }
      }
      transfer_abs.push_back(ab);
    }
  }
  // Serialize ON THE EMB ISOLATE into the neutral wire format, inside the same
  // GC-free always-allocate window FnConduitPostMessage uses.
  // Phase C: a shared-array-buffer delegate extracts any SAB's backing store
  // out of band (never detached -- shared) as WriteValue walks the graph.
  std::vector<std::shared_ptr<v8::BackingStore>> sab_stores;
  GreenSABSerializerDelegate sab_delegate(&sab_stores);
  v8::ValueSerializer serializer(iso, &sab_delegate);
  for (uint32_t i = 0; i < transfer_abs.size(); ++i)
    serializer.TransferArrayBuffer(i, transfer_abs[i]);
  std::vector<std::shared_ptr<v8::BackingStore>> stores;
  {
    GreenAlwaysAllocateScope gc_guard(iso);
    serializer.WriteHeader();
    if (serializer.WriteValue(ctx, args[1]).IsNothing())
      return;  // V8 already threw (DataCloneError class); surface it as-is.
    stores.reserve(transfer_abs.size());
    for (v8::Local<v8::ArrayBuffer> ab : transfer_abs) {
      std::shared_ptr<v8::BackingStore> bs = ab->GetBackingStore();
      if (ab->Detach(v8::Local<v8::Value>()).IsNothing()) return;
      stores.push_back(std::move(bs));
    }
  }
  std::pair<uint8_t*, size_t> out = serializer.Release();
  GreenQueuedMessage qm;
  qm.data.assign(out.first, out.first + out.second);
  std::free(out.first);  // matched deallocation (see FnConduitPostMessage).
  qm.transfers = std::move(stores);
  // Phase C: hand the out-of-band SAB backing stores across the boundary with
  // the wire bytes; ConduitDeserializeMsg recreates the SABs on the body side so
  // both isolates share one backing store.
  qm.shared_array_buffers = std::move(sab_stores);
  {
    std::lock_guard<std::mutex> lk(ep->msgs_mtx);
    if (ep->closed.load(std::memory_order_acquire)) return;  // endpoint closed mid-post: drop the message.
    ep->pending_in_msgs.push_back(std::move(qm));
  }
  // Wake the parked body: the owning DriveResumePass (main-loop arm callback)
  // dequeues pending_in_msgs and resolves the body's parked conn.recv(). Same
  // broadcast wake __conduit_feed / __conduit_feed_eof use; runs AFTER the
  // queue push and outside any conduit lock (FnConduitAbort's pattern).
  GreenPersistArmAll();
  args.GetReturnValue().SetUndefined();
}

// __conduit_bind_msgs(id, deliverFn): persist the main-loop message deliverer
// for endpoint `id` -- the message-channel mirror of __conduit_bind's drain
// runner. deliverFn(id, message) is invoked from the arm callback on the
// EMBEDDING isolate for every deserialized queued message. Runs on the main
// loop only (a body never binds it). Any messages already queued are woken
// for delivery immediately.
void FnConduitBindMsgs(const v8::FunctionCallbackInfo<v8::Value>& args) {
  v8::Isolate* iso = args.GetIsolate();
  v8::HandleScope scope(iso);
  if (args.Length() < 2 || !args[0]->IsNumber() || !args[1]->IsFunction()) {
    ThrowConduitError(iso,
        "__conduit_bind_msgs(id, deliverFn): id must be number, deliverFn a function");
    return;
  }
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  int64_t id = static_cast<int64_t>(
      static_cast<double>(args[0]->NumberValue(ctx).ToChecked()));
  auto ep = LookupEndpoint(id);
  if (ep == nullptr) {
    iso->ThrowException(v8::Exception::RangeError(
        v8::String::NewFromUtf8(iso, "unknown conduit endpoint id",
                                v8::NewStringType::kNormal)
            .ToLocalChecked()));
    return;
  }
  v8::Local<v8::Function> f = v8::Local<v8::Function>::Cast(args[1]);
  {
    std::lock_guard<std::mutex> lk(ep->msgs_mtx);
    if (!ep->msg_deliver_fn.IsEmpty()) ep->msg_deliver_fn.Reset();
    ep->msg_deliver_fn.Reset(iso, f);
  }
  // Messages queued before the deliverer was bound are deliverable now.
  if (ep->arm_ok)
    uv_async_send(reinterpret_cast<uv_async_t*>(&ep->arm));
  args.GetReturnValue().SetUndefined();
}

void RegisterGreenConduitBindings(v8::Local<v8::Object> exports) {
  v8::Isolate* iso = v8::Isolate::GetCurrent();
  v8::Local<v8::Context> ctx = iso->GetCurrentContext();
  node::SetMethod(ctx, exports, "create_conduit_endpoint", &FnCreateEndpoint);
  node::SetMethod(ctx, exports, "__wrap_conduit_endpoint", &FnWrapEndpoint);
  // Phase 2 internal surface (main-loop drain plumbing + introspection).
  node::SetMethod(ctx, exports, "__conduit_bind", &FnConduitBind);
  node::SetMethod(ctx, exports, "__conduit_drain", &FnConduitDrainInternal);
  node::SetMethod(ctx, exports, "__conduit_set_budget", &FnConduitSetBudget);
  node::SetMethod(ctx, exports, "__conduit_set_paused", &FnConduitSetPaused);
  node::SetMethod(ctx, exports, "__conduit_query", &FnConduitQuery);
  node::SetMethod(ctx, exports, "close_conduit_endpoint", &FnConduitClose);
  // Phase 3 inbound delivery: main-loop pushes plain-data chunks (+ EOF) onto an
  // endpoint's in_pipe and re-arms the parked body's drive set.
  node::SetMethod(ctx, exports, "__conduit_feed", &FnConduitFeed);
  node::SetMethod(ctx, exports, "__conduit_feed_eof", &FnConduitFeedEof);
  // Phase 3/abort: main-loop hard abort/cancel of an endpoint -- rejects a
  // body's parked conn.read()/conn.write() with a faithful Error (not the
  // graceful EOF null-resolve). Registered like feed/feed_eof.
  node::SetMethod(ctx, exports, "__conduit_abort", &FnConduitAbort);
  // Phase A message channel: main-loop persists the 'message' deliverer for
  // an endpoint (deliverFn(id, message) per structured-cloned message a green
  // body postMessage'd).
  node::SetMethod(ctx, exports, "__conduit_bind_msgs", &FnConduitBindMsgs);
  // Phase B main->body message channel: the main loop posts a structured-cloned
  // message (neutral wire bytes + out-of-band ArrayBuffer transfers) onto the
  // endpoint's pending_in_msgs and re-arms the parked body's conn.recv().
  node::SetMethod(ctx, exports, "__conduit_post_to_body", &FnConduitPostToBody);
}

void InstallGreenConduitGlobals(v8::Local<v8::Context> green_ctx,
                                v8::Isolate* green_iso) {
  // Match InstallGreenAsyncGlobals: bind the factory to the calling green
  // isolate so the body's free-variable `__wrap_conduit_endpoint` resolves and
  // runs on the isolate the body executes on. GreenGCPause guards the freshly
  // installed free variable across the allocate window.
  v8::Isolate::Scope isolate_scope(green_iso);
  v8::HandleScope scope(green_iso);
  v8::Context::Scope ctx_scope(green_ctx);
  GreenGCPause gc(green_iso);
  v8::Local<v8::Function> f =
      v8::FunctionTemplate::New(green_iso, &FnWrapEndpoint)
          ->GetFunction(green_ctx)
          .ToLocalChecked();
  v8::Local<v8::String> key =
      v8::String::NewFromUtf8(green_iso, "__wrap_conduit_endpoint",
                              v8::NewStringType::kNormal)
          .ToLocalChecked();
  green_ctx->Global()->Set(green_ctx, key, f).Check();
}

}  // namespace node
