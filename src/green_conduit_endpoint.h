// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

// Phase 1 of the green-thread conduit plan: the conduit *endpoint* -- native
// reference-counted state that lives OUTSIDE every V8 isolate's heap, plus the
// thin per-isolate JS wrappers that address it by a validated endpoint id.
//
// The endpoint is the single documented shared-state exception in an otherwise
// copy model (see plans/green-thread-conduit-streaming-plan.md §6). It is owned
// by a process-global id->endpoint table, so a green body and the main loop can
// each hold a local wrapper that addresses ONE and the same endpoint: the body
// never carries a live cross-isolate object, only an id. The outbound/inbound
// pipe plumbing (Phase 2/3) is intentionally NOT part of this module.
#ifndef GREEN_CONDUIT_ENDPOINT_H_
#define GREEN_CONDUIT_ENDPOINT_H_

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "node_internals.h"
#include "green_threads_gc.h"

namespace node {

// One queued structured-clone message on the green<->main message channel
// (Phase A green->main, Phase B main->body -- the same wire format both ways).
// `data` is the ValueSerializer wire format -- a NEUTRAL byte buffer, so no
// V8 handle ever crosses the isolate boundary. `transfers` carries the
// out-of-band half of any ArrayBuffer ownership transfers, indexed by transfer
// id (the source buffer was detached on the posting side; the BackingStore
// moves here). `shared_array_buffers` carries the out-of-band SharedArrayBuffer
// backing stores (Phase C): each was extracted via the serializer delegate's
// GetSharedArrayBufferId, indexed by the clone id the serializer wrote. They are
// shared, never detached -- recreated on the receiving side with
// SharedArrayBuffer::New(iso, bs) so both isolates reference the SAME memory.
struct GreenQueuedMessage {
  std::vector<uint8_t> data;
  std::vector<std::shared_ptr<v8::BackingStore>> transfers;
  std::vector<std::shared_ptr<v8::BackingStore>> shared_array_buffers;
};

// Create the endpoint and return a main-isolate wrapper for it. Registration in
// the process-global id->endpoint table happens inside the native callback.
void FnCreateEndpoint(const v8::FunctionCallbackInfo<v8::Value>& args);

// Reconstruct a per-isolate wrapper for an existing endpoint id. Works on any
// isolate (main or green), which is how a body re-links an id it was handed.
void FnWrapEndpoint(const v8::FunctionCallbackInfo<v8::Value>& args);

// Register the conduit binding surface on `native` exports.
void RegisterGreenConduitBindings(v8::Local<v8::Object> exports);

// Install the green free-variable factory `__wrap_conduit_endpoint(id)` on a
// green context's global, so a green body can rebuild its wrapper from an id.
void InstallGreenConduitGlobals(v8::Local<v8::Context> green_ctx,
                                v8::Isolate* green_iso);

// --- Phase 3 inbound read bridge (defined in green_conduit_endpoint.cc) -------
// Called from the persistent-drive worker's pass (Batch 2). Consume one buffered
// inbound chunk for `id`: returns true when a read is ready and fills *out with
// the payload (possibly empty) and *eof with whether this is an EOF delivery
// (empty *out + *eof == true). Returns false when the endpoint has nothing
// buffered (the parked body stays parked). ep->aborted/ep->closed are atomic:
// the main loop writes them, the worker reads them lock-free (acquire).
bool ConduitTryDequeueInbound(int64_t id, std::string& out, bool* eof, bool* reject, bool* aborted);
// Non-blocking abort peek: true when `id`'s endpoint was hard-aborted, and *out
// carries the abort reason. Runs on the worker, no conduit lock (ep->aborted is
// atomic; FnConduitAbort is idempotent so the msg read is race-free).
bool ConduitEndpointAborted(int64_t id, std::string& out);
// Non-blocking peek: true when `id` holds a buffered chunk or a pending EOF.
bool ConduitPeekInbound(int64_t id);

// --- Phase B main->body message bridge ---------------------------------------
// Consume one main-posted message for `id` from the endpoint's pending_in_msgs:
// returns true when a message (or a terminal reject) is ready. *out receives the
// neutral wire bytes (+ out-of-band BackingStores) for the receiving side to
// deserialize in ITS OWN green context. Mirror of ConduitTryDequeueInbound:
// ep->aborted/ep->closed are atomic (main-loop writer, worker lock-free reader),
// msgs_mtx serializes the dequeues against the main-loop poster.
bool ConduitTryDequeueInMsg(int64_t id, GreenQueuedMessage& out,
                            std::string& abort_msg, bool* reject, bool* aborted);
// Deserialize one queued message's neutral wire bytes into `out` ON THE CALLING
// isolate (the body's green isolate for a recv resolve, the embedding isolate
// for the Phase A main-side deliverer). Re-attaches transferred ArrayBuffers
// from their out-of-band BackingStores. Returns false when the wire format is
// unreadable (caller rejects / drops -- never throws here).
bool ConduitDeserializeMsg(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                           GreenQueuedMessage& qm, v8::Local<v8::Value>* out);

// --- Green require RPC bridge (lever-1) -------------------------------------
// Serialize `value` on the CALLING isolate into the same neutral wire format
// ConduitDeserializeMsg reads (Phase A/B wire format). Copy semantics: no
// transfer list. SharedArrayBuffers anywhere in the graph are picked up out of
// band by the serializer delegate (shared, never detached). Returns false when
// the value is not cloneable (functions, promises, symbols, host objects) --
// *err then receives the DataCloneError-class message and the isolate is left
// CLEAN (the scoped TryCatch's destructor clears the pending internal
// exception), so the pump-side module enumerator can keep walking the
// remaining exports after one fails to clone (e.g. `fs.promises`).
bool GreenSerializeValue(v8::Isolate* iso, v8::Local<v8::Context> ctx,
                         v8::Local<v8::Value> value, GreenQueuedMessage* qm,
                         std::string* err);

// --- Phase B inbound message drive bridge (defined in green_threads.cc) ------
// Create + register a green recv for a green body awaiting conn.recv() when no
// main-posted message is queued yet. Runs green (called from the conduit
// wrapper's recv() method while the body executes): returns a fresh green
// Promise that parks the body until the main loop posts to the endpoint and
// re-arms the drive set; the worker's drive pass dequeues + deserializes and
// resolves it into the body's own queue. Mirrors GreenStartInboundRead.
v8::Local<v8::Promise> GreenStartInMsgRecv(v8::Isolate* green, int64_t id);

// --- Phase 3 inbound drive bridge (defined in green_threads.cc) --------------
// Create + register a green inbound read for a green body awaiting conn.read().
// Runs green (called from the conduit wrapper's read() method while the body
// executes): returns a fresh green Promise that parks the body until the main
// loop feeds the endpoint.
v8::Local<v8::Promise> GreenStartInboundRead(v8::Isolate* green, int64_t id);

// --- Phase 4 outbound backpressure drive bridge (defined in green_threads.cc) --
// Create + register a green outbound write for a green body awaiting conn.write()
// that has exceeded the endpoint's outbound budget. Runs green (called from the
// conduit wrapper's write() method while the body executes): returns a fresh
// green Promise that parks the body until the main loop relays out_pipe onto res
// (res 'drain' frees capacity) and re-arms the drive set; the worker's drive pass
// resolves it and the body proceeds. Mirrors GreenStartInboundRead. Returns an
// EMPTY Local<Promise> (no park) when there is no driving green body -- the
// caller then falls back to the passive enqueue-and-return-true path, so
// non-body writes (and non-awaited write() results) are unchanged.
// parked_drain_gen: the outbound drain generation snapshotted by FnConduitWrite
// under out_mtx at park time. The drive pass resolves the parked write only
// when the generation has advanced since the snapshot (a real drain/capacity-
// free event) or the endpoint reached a terminal state (abort rejects; close
// resolves). Registration self-wakes run passes with NO capacity information
// and must never resolve -- see ConduitOutboundDrainGen.
v8::Local<v8::Promise> GreenStartOutboundWrite(v8::Isolate* green, int64_t id,
                                              uint64_t parked_drain_gen);

// Global outbound-drain generation (conduit-level, monotonic). The capacity-
// free signal for parked conn.write()s: native __drive_rearm() -- the res
// 'drain' relay wake in lib/green_threads.js and the harnesses' manual
// stand-in -- notes a drain (ConduitNoteOutboundDrain, main-loop thread);
// FnConduitWrite snapshots the generation under out_mtx at park time; the
// drive pass resolves a parked write only when the generation advanced since
// the snapshot. Inbound feed / abort / close arms do NOT note a drain (an
// abort rejects at the pass; a close resolves terminally).
uint64_t ConduitOutboundDrainGen();
void ConduitNoteOutboundDrain();

// Terminal-state peek for the drive pass's outbound resolve: true when the
// endpoint is closed, or gone from the table (terminal either way -- no
// future drain/abort event can ever wake a parked write on it).
bool ConduitEndpointClosedOrGone(int64_t id);
// Arm every persistent drive set so the worker's drive pass re-checks inbound.
// The conduit feed calls this (main-loop thread only) after pushing a chunk onto
// an endpoint's in_pipe; the arm callback wakes the global persistent-drive
// worker (Batch 2), whose pass resolves the parked body on the worker thread --
// the main loop never runs a drive pass.
void GreenPersistArmAll();

}  // namespace node

#endif  // GREEN_CONDUIT_ENDPOINT_H_
