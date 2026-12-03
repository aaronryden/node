// Copyright 2025 the Node.js authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

#include <cstdio>

#include "green_threads_gc.h"

// This is the single translation unit that includes V8's heap/incremental-
// marking internals, so it alone pulls V8's tracing/trace-event.h (via
// gc-tracer.h) and never node's tracing/trace_event.h. See green_threads_gc.h
// for the full rationale for keeping these headers out of green_threads.cc.
#include "src/execution/isolate.h"
#include "src/heap/heap.h"
#include "src/heap/incremental-marking.h"
#include "src/objects/js-function.h"
#include "src/objects/js-function-inl.h"
#include "src/objects/scope-info.h"
#include "src/objects/scope-info-inl.h"
#include "src/objects/contexts.h"
#include "src/objects/contexts-inl.h"
#include "src/objects/string.h"
#include "src/objects/string-inl.h"
#include "src/api/api.h"
#include "src/api/api-inl.h"
#include "src/codegen/compiler.h"

namespace node {
namespace vi = v8::internal;

// Read the GT_M2_FORCE_GC environment variable. A single getenv() compare over
// the disabled path is negligible and race-free (M2Probe may run with workers on
// multiple OS threads), and when unset the caller performs no GC at all, so the
// existing probe path is unchanged.
M2ForcedGCMode M2ParseForcedGCEnv() {
  const char* val = ::getenv("GT_M2_FORCE_GC");
  if (val == nullptr) return M2ForcedGCMode::kNone;
  std::string s(val);
  if (s == "young") return M2ForcedGCMode::kYoung;
  if (s == "full") return M2ForcedGCMode::kFull;
  if (s == "both") return M2ForcedGCMode::kBoth;
  // Unknown value: behave as unset rather than aborting the whole probe.
  return M2ForcedGCMode::kNone;
}

// Whether `emb_fn` is a JavaScript async function (async function, async arrow,
// async generator, or async concise method). Detected from the SharedFunctionInfo's
// FunctionKind so an async body can be routed to the embedding realm -- where
// Node's async I/O bindings (setTimeout / process / require) actually live --
// WITHOUT running it. Running the head just to observe a returned Promise would
// double-execute the synchronous prefix and steal green-isolate parallelism from
// genuinely synchronous bodies, so the check is a static FunctionKind read.
bool GTIsAsyncFunction(v8::Isolate* /*emb_isolate*/,
                       v8::Local<v8::Function> emb_fn) {
  v8::Function* emb_fn_ptr = *emb_fn;
  vi::Tagged<vi::JSFunction> fn_tag =
      vi::Cast<vi::JSFunction>(*v8::Utils::OpenHandle(emb_fn_ptr));
  vi::Tagged<vi::SharedFunctionInfo> sfi_tag = fn_tag->shared();
  if (sfi_tag.is_null()) return false;
  return vi::IsAsyncFunction(sfi_tag->kind());
}

// Force a young and/or full collection on the green isolate, gated by `mode`.
// See green_threads_gc.h for the full rationale. The caller guarantees the active
// COW green threads are parked + rooted, so a synchronous collection on the green
// heap walks only reported, quiescent state.
void M2ForceGC(v8::Isolate* green_isolate, M2ForcedGCMode mode) {
  if (mode == M2ForcedGCMode::kNone || green_isolate == nullptr) return;
  vi::Isolate* vi_iso = reinterpret_cast<vi::Isolate*>(green_isolate);
  vi::Heap* heap = vi_iso->heap();
  if (heap == nullptr) return;

  const vi::GCFlag kNoFlags = vi::GCFlag::kNoFlags;
  const vi::GarbageCollectionReason kReason = vi::GarbageCollectionReason::kTesting;
  const v8::GCCallbackFlags kForced = v8::GCCallbackFlags::kGCCallbackFlagForced;

  // A single full (mark-compact) forced collection. It is run while the green
  // views are parked + rooted (see M2Probe), so it walks only their published,
  // quiescent roots -- exactly what the I3 handshake guarantees.
  //
  // A forced full collection is *forced* (the kForced callback flag sets
  // Heap::is_current_gc_forced_), so SelectMarkingType() picks atomic marking:
  // the cppgc concurrent-marking task is never started, which keeps the marker
  // cleanly torn down. The green isolate's incremental marking is stopped by
  // GreenGCPause across the probe (RelocateFunction re-parse + warmup must run
  // with GC frozen), and a non-forced young collection here would start a
  // concurrent marker that races the stopped marking during teardown. A full
  // mark-compact evacuates the nursery too (all roots are marked), so the single
  // full collection safely subsumes a young + full sequence for any mode.
  if (mode != M2ForcedGCMode::kNone) {
    heap->CollectAllGarbage(kNoFlags, kReason, kForced);
  }
}

// Enter the GC-free allocation window on the green isolate. See green_threads_gc.h:
// with always_allocate non-zero the heap grows instead of collecting, so no
// concurrent collection can reclaim or relocate an object a live worker still
// references mid-body (the parallel-allocation SIGSEGV fix). Called around the
// concurrent body window from M2Probe in green_threads.cc.
void GreenEnterAlwaysAllocation(v8::Isolate* green_isolate) {
  if (green_isolate == nullptr) return;
  vi::Heap* heap = reinterpret_cast<vi::Isolate*>(green_isolate)->heap();
  if (heap == nullptr) return;
  heap->EnterAlwaysAllocation();
}

void GreenLeaveAlwaysAllocation(v8::Isolate* green_isolate) {
  if (green_isolate == nullptr) return;
  vi::Heap* heap = reinterpret_cast<vi::Isolate*>(green_isolate)->heap();
  if (heap == nullptr) return;
  heap->LeaveAlwaysAllocation();
}

// Constructing GreenGCPause snapshots the current incremental-marking state and
// stops marking; the destructor resumes it only if it had been running. This
// freezes the green heap across the green body's re-parse + execution (see
// RelocateFunction in green_threads.cc) so a factory allocation inside
// Compiler::Compile cannot relocate/move the JSFunction the compiler holds in a
// DirectHandle / EnsureClosureFeedbackCellArray, which would leave a dangling
// pointer that aborts in SharedFunctionInfo::GetActiveBytecodeArray. Green
// bodies only ever run on the embedding thread, so no worker is waiting to
// resume marking once this scope exits.
GreenGCPause::GreenGCPause(v8::Isolate* iso)
    : heap_(reinterpret_cast<vi::Isolate*>(iso)->heap()),
      was_running_(heap_ != nullptr &&
                    heap_->incremental_marking()->Stop()) {}

GreenGCPause::~GreenGCPause() {
  if (heap_ != nullptr && was_running_) {
    heap_->StartIncrementalMarkingOnInterrupt();
  }
}

GreenAlwaysAllocateScope::GreenAlwaysAllocateScope(v8::Isolate* iso)
    : isolate_(iso) {
  node::GreenEnterAlwaysAllocation(iso);
}

GreenAlwaysAllocateScope::~GreenAlwaysAllocateScope() {
  node::GreenLeaveAlwaysAllocation(isolate_);
}

// Discover the names of the variables the green body `emb_fn` captures from its
// enclosing lexical scopes (its free variables), innermost-first.
//
// Defined here -- not in green_threads.cc -- because the walk reads the internal
// scope-info / context chain (js-function.h -> Context::previous(),
// ScopeInfo::ContextInlinedLocalName), and those headers drag V8's heap.h +
// V8 tracing/trace-event.h in. Keeping that here (the single TU allowed to
// include V8's heap headers) leaves heap.h, and therefore V8's trace-event.h,
// out of green_threads.cc, which must keep node's tracing/trace_event.h (see
// GreenGCPause above). Returns plain std::string names only: every V8-internal
// operation -- reinterpretting the public handle, the context walk, and String
// decoding -- happens inside this TU, so the caller keeps its public-API surface.
std::vector<std::string> CaptureGreenClosureVars(v8::Isolate* emb_isolate,
                                                 v8::Local<v8::Function> emb_fn) {
  std::vector<std::string> names;
  std::unordered_set<std::string> visited;  // a name is captured once.
  // CommonJS wrapper bindings are module/embedding infrastructure, not captured
  // user state -- skip them so only genuine free vars reach the green global.
  auto is_commonjs_builtin = [](const std::string& n) {
    return n == "__dirname" || n == "__filename" || n == "__paths" ||
           n == "exports" || n == "module" || n == "require";
  };
  {
    v8::Isolate::Scope isolate_scope(emb_isolate);
    v8::HandleScope scope(emb_isolate);  // root the closure-context chain.
    // Bridge the public Function to the internal JSFunction. V8's own
    // OpenHandle handles the !V8_ENABLE_DIRECT_HANDLE slot indirection (and any
    // pointer compression) exactly as the handle machinery intends, yielding a
    // typed Handle<JSReceiver>; Cast downcasts to JSFunction. A raw "deref the
    // handle slot then strip the tag" pointer instead lands on the arrow's Map
    // (its first word), where context() is not a Context -- so OpenHandle is
    // required, not merely the tag strip. This is the one TU permitted to
    // include V8's api headers, so none leak into green_threads.cc.
    v8::Function* emb_fn_ptr = *emb_fn;
    vi::Tagged<vi::JSFunction> fn_tag =
        vi::Cast<vi::JSFunction>(*v8::Utils::OpenHandle(emb_fn_ptr));
    // Access through the Tagged, not a raw JSFunction*: in this pointer-
    // compressed build the accessors need the cage base the Tagged carries,
    // so a reinterpret_cast<JSFunction*>(fn_tag.ptr()) reads unmapped memory.
    vi::Tagged<vi::Context> ctx = fn_tag->context();
    while (!ctx.is_null()) {
      vi::Tagged<vi::ScopeInfo> si = ctx->scope_info();
      if (!vi::Is<vi::ScopeInfo>(si)) break;  // dangling scope_info: stop safely.
      if (si->IsEmpty()) break;  // native/global empty-scope info: stop the walk.
      if (si->HasInlinedLocalNames()) {  // forward name enumeration is available.
        const int count = si->ContextLocalCount();
        for (int var = 0; var < count; var++) {
          vi::Tagged<vi::String> name_tag = si->ContextInlinedLocalName(var);
          if (vi::ScopeInfo::VariableIsSynthetic(name_tag)) continue;  // `this` / temporaries.
          vi::DirectHandle<vi::String> name_direct(name_tag,
                reinterpret_cast<vi::Isolate*>(emb_isolate));
          size_t utf8_len =
              vi::String::Utf8Length(reinterpret_cast<vi::Isolate*>(emb_isolate),
                                     name_direct);
          std::string name(utf8_len + 1, '\0');
          vi::String::WriteUtf8(reinterpret_cast<vi::Isolate*>(emb_isolate),
                                name_direct, &name[0], name.size(),
                                vi::String::Utf8EncodingFlag::kNullTerminate);
          name.resize(utf8_len);
          if (visited.count(name) || is_commonjs_builtin(name)) continue;
          visited.insert(name);
          names.push_back(name);
        }
      }
      ctx = ctx->previous();
    }
  }
  return names;
}

// Read the current values of `emb_fn`'s captured free variables. Walks the
// closure-context chain exactly like CaptureGreenClosureVars; for each inlined
// local `var` of a context, ScopeInfo::ContextInlinedLocalName(var) names it and
// Context::Get(ctx, ContextHeaderLength() + var, isolate) reads the value bound
// at that SAME slot (the ScopeInfo name index `var` maps to the context slot
// ContextHeaderLength() + var; see ScopeInfo::ContextSlotIndex). The
// context-cell unwrapping in Context::Get turns a kConst/kSmi/kInt32/kFloat64
// slot into the actual bound value. Each value is bridged to a public
// Local<Value> with Utils::Convert (the one internal->public bridge, and it is
// a plain slot reinterpretation, so it is safe for any tagged value). The value
// is yielded while the enclosing HandleScope keeps it rooted -- the caller must
// consume it inside the callback (e.g. structured-capture it) since no Local is
// returned to the caller's own scope. TheHole slots (a name with no live binding)
// are skipped. Names, order, and the CommonJS/synthetic/dedup filters match
// CaptureGreenClosureVars, so a value is yielded for every name that helper
// returned. This TU owns every V8-internal operation, so the caller (which stays
// on the public API) just receives (name, value) pairs.
void CaptureGreenClosureValues(
    v8::Isolate* emb_isolate, v8::Local<v8::Function> emb_fn,
    const std::function<void(const std::string&, v8::Local<v8::Value>)>& yield) {
  auto is_commonjs_builtin = [](const std::string& n) {
    return n == "__dirname" || n == "__filename" || n == "__paths" ||
           n == "exports" || n == "module" || n == "require";
  };
  std::unordered_set<std::string> visited;  // a name is captured once.
  {
    v8::Isolate::Scope isolate_scope(emb_isolate);
    v8::HandleScope scope(emb_isolate);  // root the closure-context chain.
    vi::Isolate* vi_iso = reinterpret_cast<vi::Isolate*>(emb_isolate);
    v8::Function* emb_fn_ptr = *emb_fn;
    vi::Tagged<vi::JSFunction> fn_tag =
        vi::Cast<vi::JSFunction>(*v8::Utils::OpenHandle(emb_fn_ptr));
    vi::Tagged<vi::Context> ctx = fn_tag->context();
    while (!ctx.is_null()) {
      vi::Tagged<vi::ScopeInfo> si = ctx->scope_info();
      if (!vi::Is<vi::ScopeInfo>(si)) break;
      if (si->IsEmpty()) break;  // native/global empty-scope info: stop the walk.
      if (si->HasInlinedLocalNames()) {  // forward name enumeration is available.
        vi::DirectHandle<vi::Context> ctx_dh(ctx, vi_iso);
        const int count = si->ContextLocalCount();
        for (int var = 0; var < count; var++) {
          vi::Tagged<vi::String> name_tag = si->ContextInlinedLocalName(var);
          if (vi::ScopeInfo::VariableIsSynthetic(name_tag)) continue;  // `this` / temporaries.
          vi::DirectHandle<vi::String> name_direct(name_tag, vi_iso);
          size_t utf8_len = vi::String::Utf8Length(vi_iso, name_direct);
          std::string name(utf8_len + 1, '\0');
          vi::String::WriteUtf8(vi_iso, name_direct, &name[0], name.size(),
                                vi::String::Utf8EncodingFlag::kNullTerminate);
          name.resize(utf8_len);
          if (visited.count(name) || is_commonjs_builtin(name)) continue;
          visited.insert(name);
          // The value bound at this same context slot. Context::Get unwraps the
          // context cell (kConst/kSmi/kInt32/kFloat64) to the real bound value.
          // The ScopeInfo local `var` is a *name* index; its binding lives in the
          // context slot ContextHeaderLength() + var (scope-info.cc: ContextSlotIndex
          // maps name->ContextHeaderLength()+index), so read THAT slot, not `var`.
          vi::DirectHandle<vi::Object> value_dh =
              vi::Context::Get(ctx_dh, si->ContextHeaderLength() + var, vi_iso);
          if (vi::IsTheHole(*value_dh)) continue;  // no live binding at this slot.
          v8::Local<v8::Value> value =
              v8::Utils::Convert<vi::Object, v8::Value>(value_dh);
          yield(name, value);
        }
      }
      ctx = ctx->previous();
    }
  }
}

// BodyNeedsEmbeddingRealm routes an async-drive body to the embedding realm only
// when its source genuinely touches a bridled Node core module (os/path/crypto/
// fs/assert, process, http, ...) whose members (os.tmpdir, path.join,
// crypto.randomBytes, fs.writeFile, process.env, ...) live on the embedding
// realm and would FATAL (native-context root null -> GetRootForNonJSReceiver
// null-root) if resolved green. Pure-compute async bodies (gtRead-only, plain
// objects, numbers) are not routed and stay green for parallel drive.
//
// The fork FLATTENS nested functions, so a body's closure context is the
// enclosing module scope -- which over-captures unreferenced os/path/fs and would
// wrongly flag even a gtRead-only body. The stripped V8 build has no accessible
// ScriptData / bytecode-symbol / FunctionScope free-var API for the uncompiled
// (lazy) async body, so the body's own SOURCE is the ground-truth for what it
// actually references. A bare `return os` load already resolves green, so only a
// bridled module used with member/index access (`.x` / `[x]`) or a call, or via
// `require('os')`, forces the emb routing.
static const std::vector<std::string>& BridgedModuleNames() {
  static const std::vector<std::string> names = {
      "os", "path", "crypto", "fs", "assert", "process", "performance",
      "http", "https", "net", "stream", "util", "events", "readline",
      "zlib", "dgram", "tls", "child_process", "buffer", "url", "vm", "worker_threads"};
  return names;
}

// Strip strings, template literals and comments, then scan tokens for a bridged
// module name used with member/index access or a call (`.x`, `[x]`, `(args)`).
// A bare `return os` load already resolves green, so it is NOT routed. Also
// flags `require('os')` so bodies that grab a bridled module and stash it before
// use still reach the embedding realm. Skips single/double quotes, template
// back-ticks, // and /* */ comments, and line continuations inside strings.
static bool BodyUsesBridgedModule(const std::string& source) {
  const std::vector<std::string>& bridges = BridgedModuleNames();
  const size_t n = source.size();
  bool in_single = false, in_double = false, in_template = false,
       in_line_comment = false, in_block_comment = false;
  for (size_t i = 0; i < n; ++i) {
    char c = source[i];
    char d = (i + 1 < n) ? source[i + 1] : '\0';
    if (in_line_comment) {
      if (c == '\n') in_line_comment = false;
      continue;
    }
    if (in_block_comment) {
      if (c == '*' && d == '/') { in_block_comment = false; ++i; }
      continue;
    }
    if (in_single) { if (c == '\\') { ++i; continue; } if (c == '\n') in_single = false; continue; }
    if (in_double) { if (c == '\\') { ++i; continue; } if (c == '\n') in_double = false; continue; }
    if (in_template) { if (c == '\\') { ++i; continue; } if (c == '`') in_template = false; continue; }
    if (c == '/' && d == '/') { in_line_comment = true; continue; }
    if (c == '/' && d == '*') { in_block_comment = true; ++i; continue; }
    if (c == '\'') { in_single = true; continue; }
    if (c == '"') { in_double = true; continue; }
    if (c == '`') { in_template = true; continue; }
    bool is_ident = (c == '_' || c == '$' ||
                     (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                     (c >= '0' && c <= '9'));
    if (!is_ident) continue;
    size_t j = i;
    while (j < n && (source[j] == '_' || source[j] == '$' ||
                     (source[j] >= 'a' && source[j] <= 'z') ||
                     (source[j] >= 'A' && source[j] <= 'Z') ||
                     (source[j] >= '0' && source[j] <= '9')))
      ++j;
    std::string ident = source.substr(i, j - i);
    bool is_call_or_member = false;
    bool is_require_call = false;
    // Peek past whitespace for a member/index/call operator (test the char
    // immediately following the identifier, not only whitespace-separated ones).
    {
      size_t k = j;
      while (k < n && (source[k] == ' ' || source[k] == '\t' ||
                       source[k] == '\n' || source[k] == '\r'))
        ++k;
      if (k < n && (source[k] == '.' || source[k] == '(' || source[k] == '['))
        is_call_or_member = true;
      // require must be followed by '(' (NOT d, which is source[i+1] -- the
      // identifier's 2nd char, so a 'require(' check there is dead code).
      is_require_call = (k < n && source[k] == '(');
    }
    // require('os') / require("os") / require(`os`)
    bool is_require = (ident == "require");
    if (is_require && is_require_call) {
      bool found_literal = false, found_bridged = false;
      for (size_t k = i + 1; k < n && source[k] != ')'; ++k) {
        if ((source[k] == '\'' || source[k] == '"' || source[k] == '`')) {
          found_literal = true;
          char q = source[k];
          size_t m = k + 1;
          for (; m < n && source[m] != q; ++m)
            if (source[m] == '\\') ++m;
          std::string mod = source.substr(k + 1, m - k - 1);
          for (const std::string& b : bridges)
            if (mod == b || mod.rfind(b + "/", 0) == 0 || mod.rfind("node:" + b + "/", 0) == 0) {
              found_bridged = true;
              break;
            }
        }
      }
      if (found_bridged) return true;
      // A require() call with a NON-literal argument (require(kind),
      // require(cache[key]), require(process.argv[2]), ...) can resolve to ANY
      // bridled Node core module at run time. Such a body must route to the
      // embedding realm where Node modules have a valid native context -- a
      // plain green require would FATAL on the null native-context root. A
      // require() with a literal that is a non-bridged module stays green.
      if (!found_literal) return true;
    }
    if (is_call_or_member) {
      for (const std::string& b : bridges)
        if (ident == b) return true;
    }
    i = j - 1;
  }
  return false;
}

bool DetectEmbeddingRealm(v8::Isolate* emb, v8::Local<v8::Function> fn) {
  // Fork FLATTENS nested functions: the body's free variables live in the
  // enclosing/module scope, so the body's own ScopeInfo reports no inlined free
  // vars (ContextLocalCount==0) and cannot tell a body that *uses* a bridged
  // module from one that merely *inherits* its module scope. The body's own
  // SOURCE is the ground truth for what it actually references: strip
  // strings/comments, then flag any bridled module used with member/index access
  // or called (a bare load already resolves green). Pure-compute bodies (e.g.
  // gtRead-only) reference no bridled module and stay green for parallel drive;
  // bodies that touch an embedding core module are routed to the embedding realm
  // where those modules have a valid native context.
  v8::HandleScope _hs(emb);
  v8::Local<v8::Context> ectx = emb->GetCurrentContext();
  std::string source;
  // Prefer the ORIGINAL body source preserved by the JS wrapper (wrapped.
  // __gtOriginalSource): the generic greenBody/greenConduitBody wrapper's own
  // toString() omits require() / bridled-module references that live in the user
  // body, which would misroute native-module-using bodies to the green realm
  // (null native-context root -> FATAL). The wrapper sets this own property; read
  // it if present, otherwise fall back to the wrapper's own source.
  {
    v8::Local<v8::String> key =
        v8::String::NewFromUtf8(emb, "__gtOriginalSource",
                                v8::NewStringType::kNormal).ToLocalChecked();
    if (v8::Local<v8::Value> orig;
        fn->Get(ectx, key).ToLocal(&orig) && orig->IsString()) {
      v8::String::Utf8Value utf8(emb, orig);
      source.assign(*utf8, utf8.length());
    }
  }
  if (source.empty()) {
    v8::Local<v8::String> fn_src =
        fn->ToString(ectx).ToLocalChecked().As<v8::String>();
    v8::String::Utf8Value utf8(emb, fn_src);
    source.assign(*utf8, utf8.length());
  }
  return BodyUsesBridgedModule(source);
}
}  // namespace node
