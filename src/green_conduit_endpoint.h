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

#include "node_internals.h"
#include "green_threads_gc.h"

namespace node {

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
// Main-loop only. Consume one buffered inbound chunk for `id`: returns true when
// a read is ready and fills *out with the payload (possibly empty) and *eof with
// whether this is an EOF delivery (empty *out + *eof == true). Returns false when
// the endpoint has nothing buffered (the parked body stays parked).
bool ConduitTryDequeueInbound(int64_t id, std::string& out, bool* eof, bool* reject, bool* aborted);
// Non-blocking abort peek: true when `id`'s endpoint was hard-aborted, and *out
// carries the abort reason. Read on the main loop only, no conduit lock.
bool ConduitEndpointAborted(int64_t id, std::string& out);
// Non-blocking peek: true when `id` holds a buffered chunk or a pending EOF.
bool ConduitPeekInbound(int64_t id);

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
// (res 'drain' frees capacity) and re-arms the drive set; DriveResumePass resolves
// it and the body proceeds. Mirrors GreenStartInboundRead. Returns an EMPTY
// Local<Promise> (no park) when there is no driving green body -- the caller then
// falls back to the passive enqueue-and-return-true path, so non-body writes (and
// non-awaited write() results) are unchanged.
v8::Local<v8::Promise> GreenStartOutboundWrite(v8::Isolate* green, int64_t id);
// Arm every persistent drive set so its DriveResumePass re-checks inbound. The
// conduit feed calls this (main-loop thread only) after pushing a chunk onto an
// endpoint's in_pipe; the actual resolve + checkpoint still run on each set's
// owning main-loop arm callback, so inbound resume stays owner-local.
void GreenPersistArmAll();

}  // namespace node

#endif  // GREEN_CONDUIT_ENDPOINT_H_
