# Plan: native spawn on own-heap Node isolates + MessagePort bridge (Design A)

**Status:** Approved (user, 2026-12-03). Direction = **Design A**.
**Owner scope:** `src/green_threads.cc`, `src/green_threads_gc.cc`, `src/node_worker.cc`
(reference), `lib/green_threads.js`. Conduit lives on top — see §6.

---

## 0. Implementation status (as of 2026-12-04)

**Design A's own-heap path is BLOCKED.** `IsolateGroup::CanCreateNewGroups()`
returns `false` under this build (pointer compression disabled —
`src/green_threads.cc:1135`), so the `node_worker.cc:180-195` recipe (own heap +
`SetIsolateUpForNode` + registered externals) cannot be duplicated for green
bodies. User decision (2026-12-03): **Path 1** — make require-ing bodies
cooperative-persisted on the existing shared-heap green isolates, rather than
falling back to Design B (raw `node:worker_threads`, which drops cooperative
yield). The message-channel requirements (#1) were then delivered on the
shared-heap path as gated phases:

| Phase | Commit | What shipped | Gate |
|---|---|---|---|
| Phase 1 | `da8414fa60e` | `BodyUsesBridgedModule` detection fix (`src/green_threads_gc.cc`): the require branch gated on `d == '('` where `d` was `source[i+1]` (2nd char of the identifier), so `require(` was never detected. Now detects `require(` and treats dynamic `require(non-literal)` as bridged. | `gt_p0_require_fatal.js` → RESOLVED |
| Phase A | `487e18faa10` | green→main message channel, full structured clone incl. ArrayBuffer **transfer** (ownership move, source byteLength 8→0). Body API `conn.postMessage(msg, [transferList])`; queue lives on `GreenConduitEndpoint` so it outlives body settlement. | `gt_message_channel_body.js` → MSG_CHANNEL_BODY_OK failures=0 |
| Phase B | `bb1163f103f` | main→body delivery: `port.postMessage` → `__conduit_post_to_body` → `pending_in_msgs` deque → `GreenPersistArmAll()` wake → `DriveResumePass` deserializes **in the body's green context** → resolves `conn.recv()`. | `gt_message_channel.js` → MSG_CHANNEL_OK failures=0 |
| Phase C | `4e586a79049` | SharedArrayBuffer in the channel: `GreenSABSerializerDelegate` / `GreenSABDeserializerDelegate` extract/recreate backing stores out-of-band (`GreenQueuedMessage::shared_array_buffers`); both isolates reference the SAME shared memory; source SAB never detached (unlike ArrayBuffer). | `gt_shared_array_buffer.js` |
| gates | `25142cfe379`, `a46887af953` | conduit spawn gate + inbound-read example committed; 4-body parallel HTTP proxy e2e (668/668 lines in order, start-delta 1ms <150ms, writeFalse=8 handled via 'drain'). | `GT_PARALLEL_PROXY_OK` failures=0; `conduit_acceptance.sh` ALL_GREEN 7/7 |

**Requirement #3 — lever 1 SHIPPED: green-require RPC bridge (opt-in hatch).**
Investigation established the true root cause of the force-green crash: the drive
worker entered the emb isolate (`GreenBridgeRequire` → `loader->Call`) and ran emb
JS **on the worker thread** while the PUMP thread concurrently owned emb via
`uv_run(emloop)` under `Isolate::Scope` — two threads in one isolate sharing emb's
single `thread_local_top_` (per-worker routing applies only under
`is_green_thread_mode()`; emb is `is_green=0`) → corrupted state →
`GetRootForNonJSReceiver` FATAL. V8 isolates are strictly single-threaded, so the
only sound design is **RPC-to-pump**: the green worker never enters emb.
require()/method calls enqueue a request, a `uv_async` wakes the pump, the pump
(the legitimate emb owner) services the queue under its own scope, and results
cross as neutral wire bytes. Green proxies hold ONLY plain data (method_id in
`External::Data`) — no emb persistent lives on the green heap, eliminating the
`GreenBridgeMethod.method_p` GC-FATAL class.

Shipped (this commit):
- RPC machinery in `src/green_threads.cc`: `GreenEmbRpcRequest`, queue, service
  flag, two unref'd `uv_async` handles (emb loop + GreenIOLoop), pump-thread-only
  method registry + module cache, `EmbRpcDescribe` descriptor wire format
  (fn/value/object/unsupported, depth cap 3), `GreenEmbRpcCallTrampoline`,
  `GreenBridgeRequireRpc`.
- Error capture at the **JS level** (envelope helpers `g_emb_rpc_invoke_fn` /
  `g_emb_rpc_require_fn`, compiled into the emb ctx on the pump thread): C++
  `v8::TryCatch` misreports `HasCaught()` in the pump's alternating-emb-ownership
  context (`TopExceptionHandlerType` compares thread-local handler addresses), so
  thrown ENOENT/MODULE_NOT_FOUND lost their messages; the `{ok,v}`/`{ok:false,e}`
  envelope is robust.
- `GreenSerializeValue` (`src/green_conduit_endpoint.cc`): the Phase-A serializer
  core minus transfer lists (v1 copy semantics).
- Opt-in hatch `GT_FORCE_GREEN_REQUIRE` in `BodyNeedsEmbeddingRealm`: forces
  require-ing bodies green, where the RPC bridge services them. Default routing
  (emb realm) unchanged until promise-result bridging lands.
- Legacy direct-entry bridge kept as `GreenBridgeRequireLegacy` — a TRANSITIONAL
  FALLBACK for pump-less paths (sync pool, conduit `__drive_persist`); deletion is
  a later phase.
- Fixed: **GreenCapture cyclic-graph stack overflow** (pre-existing latent bug):
  `by_addr` registration happened AFTER child recursion, so a cyclic spawn arg
  (`res.req ↔ req.res`, self-referencing object/array) recursed forever →
  `Check failed: isolate_->IsOnCentralStack()` exit 133. Nodes now register before
  children fill: back-references copy the in-progress snapshot, cycles become
  holes, the IR tree is acyclic (`GreenRebuild` untouched). Cyclic args are
  **flattened, not preserved** (v1 limit).

Gates (final binary):
- `gt_green_require_bridge.js` + `GT_FORCE_GREEN_REQUIRE=1`:
  GT_GREEN_REQUIRE_BRIDGE_OK failures=0 (10 checks: realm proof, fs round-trip +
  ENOENT marshaling, os values, park/resume persistence, 50k-alloc GC pressure,
  promise→v1 honest error [RPC-path proof], construct guard, missing-module error,
  crypto buffer values). Self-skips without the hatch (acceptance token
  `GT_GREEN_REQUIRE_BRIDGE_(OK|SKIPPED)`).
- `gt_cyclic_arg.js`: GT_CYCLIC_ARG_OK failures=0 (self-cycle, two-node cycle,
  array cycle, acyclic unchanged). Pre-fix this crashed exit 133.
- `gt_p0_require_fatal.js` + hatch: RESOLVED (was FATAL exit=133 pre-bridge).
- Shipping-config regression (no hatch): `conduit_acceptance.sh` ALL_GREEN 10/10
  (8 prior harnesses + cyclic + rpc-skip), MSG_CHANNEL_OK, MSG_CHANNEL_BODY_OK,
  SAB_OK, FA_TRIVIAL_OK, SPAWN_CONDUIT_OK — all failures=0.

v1 limits / known gaps (later phases):
1. Promise results → honest RPC error (no bridged await yet).
2. Value-copy only: live emb objects (streams/`res`/sockets) do not cross
   meaningfully; green function args throw "args not cloneable".
   `gt_parallel_proxy.js` + hatch = unsupported combo (watchdog by design;
   acceptance runs WITHOUT the hatch).
3. Conduit path (`__drive_persist`, no pump): require still takes the legacy
   fallback; a require-ing conduit body FATALs (pre-existing, reproduced on
   committed HEAD). Needs its own service or routing.
4. Legacy bridge's emb-persistent-on-green-heap remains a latent GC hazard on the
   sync-pool path (empirically works; deletion = later phase).

**Pre-existing bugs found while building lever 1** (reproduced on committed HEAD
via `git stash` + rebuild — NOT introduced by the RPC bridge; tracked for later):
- **Conduit→one-shot interference**: a conduit spawn followed by a one-shot spawn
  in the SAME process hangs the one-shot (the conduit's persistent drive set wedges
  the next async drive). Clean-shape repro: conduit body resolves, then a plain
  one-shot never settles.
- **`isConduitOptions` array trap** (`lib/green_threads.js:117-119`): no
  `Array.isArray` guard — a trailing ARRAY arg (with `args.length >= 2`) silently
  switches `g.spawn` to conduit mode. Multi-arg one-shot calls must end with a
  non-plain-object tail (gt_cyclic_arg.js documents this in-gate).

**Remaining levers for requirement #3** (next phases):
1. Promise-result bridging (GreenEmbReact) — unblocks the default routing flip.
2. Conduit-path service/routing so `__drive_persist` bodies require without the
   legacy fallback.
3. Delete the legacy direct-entry bridge once 1–2 land; flip default routing.
4. Fix the conduit→one-shot interference + `isConduitOptions` guard (independent).

---

## 1. Why (the three non-negotiable requirements)

These govern all future green-threads work. See `agents.md` §"Green spawn — the three
non-negotiable requirements". Restated here for the plan:

1. **MUST have a message channel between native green `spawn` threads and the main Node
   event-loop thread** — modelled on `node:worker_threads`: a `MessagePort` per body,
   `MessagePort::Entangle`d to the main-loop thread, bridged through the EventEmitter
   `postMessage` / `'message'` pattern (structured clone, no shared memory).
2. **MUST NOT split the surface.** Exactly one mechanism for async parallel work = **native
   spawn**. Conduit / `__drive_persist` streaming is a *feature layered on top of native
   spawn* (backpressure via the port), never a second green-drive path.
3. **Native spawn MUST `require` any system lib** (`fs`/`http`/`os`/`crypto`/…) **and run
   async with suspend/resume on its OWN SEPARATE isolate.**

### 1.1 Root cause (must be fixed, everything else is downstream of it)

Green worker isolates are currently built with

```
Isolate::Allocate(embedding->GetGroup());   // green_threads.cc:1050 / 1115
```

`.GetGroup()` **shares the embedding heap.** On a shared heap, Node's native-module objects
keep their native context registered only on the *embedding* isolate, so in the green
isolate their native-context root is **null** → the 8t GC traces it →

```
FATAL GetRootForNonJSReceiver  (map_type=0xe4 kCode, native-context root null)
```

This is the `require('fs')` green-body FATAL (see `plans/conduit-capacity-predicate-park-plan.md`).
The `GreenBridgeRequire` → `GreenEmbWrapValue` proxy-and-wrap path (green_threads.cc:646, 761,
854) is a *patch*, not the design: the green 8t GC traces a `Persistent<emb Function>` held by a
`GreenBridgeMethod` on the green heap (green_threads.cc:778 `m->method_p.Reset(emb, v)`) → FATAL.
We proved it is deeper than GC-window granularity (always-allocate emb-only / emb+green /
GreenGCPause+AlwaysAllocate, m0876) and that `require` only works today via detection-routing to
`SetupAndRunAsyncBody` (emb realm) — which settles through Node's loop and is **not persisted**
(green_threads.cc:4178), so it loses backpressure (`__drive_persist` gate at green_threads.cc:4199,
the `__gtOriginalSource` opt-in at lib/green_threads.js:78-86).

### 1.2 The fix — Node's own recipe, not a bridge

Node's real Worker (`src/node_worker.cc`) gets an **own heap + full Node env**, which is why its
`require` works natively:

- `Isolate::CreateParams params; SetIsolateCreateParamsForNode(&params);`
  `params.array_buffer_allocator_shared = allocator;`
  `Isolate* isolate = NewIsolate(&params, &loop_, platform, snapshot);`   (node_worker.cc:180-195)
- `SetIsolateUpForNode(isolate);` registers external references so native-module C++ objects get
  **valid native-context roots** in this isolate (no null root → no 8t-GC FATAL).
- `isolate_data_->CreateIsolateData(...)` + `set_worker_context(w_)` → full Node env per isolate.
- Each worker thread runs its **own event loop** (`SpinEventLoopInternal`).
- Per body: `MessagePort* child_port = MessagePort::New(env, env->context(), ...)` +
  `MessagePort::Entangle(parent_port, ...)` → the `postMessage`/`'message'` bridge (node_worker.cc:90,
  439-452).

**Design A = run the cooperative green scheduler *inside* such an own-heap Node isolate.** This
keeps cooperative suspend/resume, fixes `require`, and gives the MessagePort channel for free.

---

## 2. Design A — the three layers

```
┌─ main event-loop thread (embedding isolate) ─────────────────────────┐
│  caller: v.spawn(body, args)                                          │
│   ├─ spawn WITHOUT native-module use → own-heap green Node isolate   │
│   │    (cooperative green scheduler + resume over port)              │
│   ├─ spawn WITH native-module use (require fs/http/os/…) → own-heap   │
│   │    green Node isolate; body runs there; only I/O crosses the port │
│   └─ MessagePort[body] ═══ postMessage / 'message' (structural clone) ══► res / results
└──────────────────────────────────────────────────────────────────────┘
   ┌─ body OS thread (own-heap green Node isolate) ─────────────────────┐
   │  cooperative green scheduler: BlockGreenThread / Reactivate       │
   │  suspend at await, resume over port (pause/drain)                 │
   └───────────────────────────────────────────────────────────────────┘
```

- **Own heap per body isolate** → native-module C++ objects root correctly → `require` works
  natively (rule #3). No `GreenBridgeRequire`/wrap needed.
- **Cooperative green scheduler inside the isolate** → suspend/resume stays cooperative (not
  libuv), preserving the perf model.
- **MessagePort to main loop** → data + control (backpressure / abort / results) over one bridge
  (rule #1). This **is** the conduit data plane.
- **Conduit / streaming** is a thin layer on top (rule #2): it does **not** have its own drive
  path.

---

## 3. Conduit on top of the port (§6 detail)

Conduit channel semantics are re-mapped onto the MessagePort (no new `__drive_persist` path):

| Conduit concept | Port transfer |
|---|---|
| body → res data | `port.postMessage(chunk)` (main loop writes `res.write()`) |
| backpressure `res.write()===false` | `port.postMessage({type:'pause'})` → green scheduler parks body fiber |
| res drains → resume | `port.postMessage({type:'drain'})` → green scheduler reactivates parked fiber |
| inbound `conn.read()` | `port.postMessage({type:'data', …})` → body resumes with value |
| abort / close | `port.postMessage({type:'abort'})` → body unwinds + rejects |

Data plane (chunks) + control plane (pause/drain/abort) are both `postMessage`/`'message'`. Backpressure
resume is still the cooperative green scheduler, just woken from the port rather than a direct
`DriveResumePass` call. Conduit streaming = native spawn + port; one path.

---

## 4. Phased build (one focused commit per phase; rebuild with `-j20`)

**Phase 0 — reproduce + prove (no driver change).**
- Re-run the green-body `require('fs')` FATAL (`tests/green-threads-conduit/h_conduit_spawn.js`-style
  native require harness) under the current shared-heap build to re-establish the baseline crash and
  stack (`GetRootForNonJSReceiver`, `map_type=0xe4 kCode`, `is_green=0`).
- Confirm the crash disappears when the same module loads in an own-heap Node isolate with externals
  registered (build a throwaway Node `Worker` that `require('fs')` and drive it from the harness).
  **Gate to proceed.**

**Phase 1 — own-heap Node isolate for spawn bodies.**
- Replace `Isolate::Allocate(embedding->GetGroup())` path (green_threads.cc:1050/1115,
  `AllocateWorkerGreenIsolate`) with Node's recipe: own heap + `SetIsolateUpForNode` +
  registered external references (`CreateIsolateData` / `set_worker_context`), matching
  node_worker.cc:180-195.
- Keep the cooperative green scheduler (`vi::GreenThread` / `BlockGreenThread` /
  `ReactivateGreenThread`) running *inside* the new isolate on its OS thread.
- Re-run `require` harness → expect `require('fs'|'http'|'os'|…)` to load natively green, no wrap.

**Phase 2 — MessagePort bridge (main-loop ↔ body isolate).**
- Per body: `MessagePort::New(env, ctx)` + `MessagePort::Entangle` to a main-loop port; expose
  `postMessage` / `'message'` (EventEmitter) on both ends (node_worker.cc:439-452).
- Main-loop side: subscribe on the event loop (`port.on('message', cb)`); body side: `port.postMessage`
  across threads. Ensure proper ownership/lifetime (the green driver currently `delete`s its scheduler
  on return — must NOT free the port while a body is parked).

**Phase 3 — drive backpressure + conduit over the port.**
- `res.write()===false` → `port.postMessage({type:'pause'})`; body cooperative scheduler parks.
- res-drains → `port.postMessage({type:'drain'})`; scheduler reactivates parked fiber; resume
  `conn.write()` when budget available.
- Remove `__drive_persist`/conduit as a *separate* green-drive path; route all conduit streaming
  through Phase 2/3 port transfers (rule #2).

**Phase 4 — cleanup / unify.**
- Delete `GreenBridgeRequire`/`GreenEmbWrapValue` proxy-wrap and the `gtRead` async-read hack — they
  were compensations for the shared-heap root-cause. Single `require` path, own-heap.
- Verify no `__gtOriginalSource` detection routing is needed for native modules anymore
  (green isolate now has real Node env) — keep it only as a safety fallback until removed.

---

## 5. Verification matrix (must stay green)

| Test | Phase | Pass condition |
|---|---|---|
| `require('fs'|'http'|'os'|'crypto')` green-body FATAL | 0,1 | No FATAL; `writeFileSync`+`readFileSync` round-trip; native module loaded |
| Native require regression (was 20/20 via emb routing) | 1 | 20/20 green (no emb routing needed) |
| `h_conduit_spawn.js` H1–H5 + `SPAWN_CONDUIT_OK failures=0` | 1,3 | Failures=0 in both budget + res-write modes |
| Backpressure: body parks on `conn.write()` over budget, resumes on drain | 3 | Parks≥1, `writeFalse≥1`, all chunks delivered, **cooperative resume** (not libuv) |
| Inbound `conn.read()` over port | 3 | Reads arrive via port, body resumes with value |
| Abort / close | 3 | Body unwinds + rejects; no leak/hang |
| `fa_trivial` / `fa_for_await` / pure-glyph async | all | Unchanged |
| Memory (no leak of ports/`GreenResumeSet`) | 3,4 | Clean after N spawn/resume cycles |

---

## 6. Risks & mitigations

- **Isolate lifetime / port teardown race:** a parked body must not outlive its port or its isolate.
  Borrow the ownership rules node_worker.cc uses (port held until body done; enqueue teardown after
  event loop drains). The current green driver frees its scheduler on return (green_threads.cc:3426) —
  must not run while a port message is in flight.
- **Cooperative scheduler on a real Node env:** confirm `RequireResolve`/`Isolate::SetGreenThreadMode`
  (green_threads.cc:1079) still flips green mode correctly on the new own-heap isolate; the env setup
  must not clobber green-thread mode.
- **Structured-clone cost:** large chunk streams over `postMessage` pay clone cost — size/benchmark vs
  the old in-pass `DriveResumePass` (Phase 5 perf).
- **Worker count vs bodies:** keep the `i % count` per-worker routing (green_threads.cc:3131) but each
  routed isolate is now own-heap + env'd.

---

## 7. Rollback / fallback

If an own-heap Node isolate cannot host the cooperative green scheduler in reasonable time, fall back
to **Design B** (reuse raw `node:worker_threads`, cooperative yield on the worker thread, bridge via
`worker.on('message')`) — but this drops cooperative yield for Node's async loop. A is preferred;
B is acceptable only if cooperative yield is not required.

## 8. References

- Own-heap isolate + env: `src/node_worker.cc:180-195`, `439-452` (MessagePort), `90` (Entangle).
- Current shared-heap green isolate: `src/green_threads.cc:1050`, `1115`, `953-1060`, `189-203`.
- Native-module require wrap: `GreenBridgeRequire` :854, `GreenEmbWrapValue` :761, `GreenBridgeMethod` :646
  (`m->method_p.Reset(emb, v)` :778), `DetectEmbeddingRealm` gc.cc:383/393, `BodyUsesBridgedModule`.
- Persist/backpressure: `DriveResumePass` :3868, `__drive_persist` :4178 (not-persisted gate),
  conduit backpressure `plans/conduit-capacity-predicate-park-plan.md`.
- Committed `cecf8bef47c` (require detection-routing) is the interim bridge; superseded by Phase 4.
