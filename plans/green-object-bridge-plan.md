# Green Object-Bridge Design (Batch 5) — live emb-object semantics over the RPC spine

Status: SHIPPED (B5a–B5d + Batch-6 flip landed; post-flip chores SHIPPED — spawn-arg shape guard, spawnAll value unwrap, leaked-statics teardown rc=139 fix). Cleanup-campaign items 1-2 SHIPPED — settle-boundary Error fidelity + recursive closure lift (concurrency & closure tests green; acceptance 19 harnesses). Cleanup-campaign item 3 SHIPPED — h_conduit_spawn lost-wake hang cure (0 hangs across 256 stress + 76+ sequential; gate untouched; rc=1 stress-family rate shift disclosed as item 3b). Cleanup-campaign item 3b SHIPPED — capacity-gated outbound resolve via drain generation (rc=1 family cured: 0/160 diag + 80/80 stress; rare extreme-load FATAL filed as item 3c). Cleanup-campaign item 4 SHIPPED — second-drive settled-slot wedge cured (V8 per-queue microtask re-entrancy guard; private kExplicit bridge queue at Context::New + generation gate; r9_min 10/10; new settle:second-drive gate -> 20 harnesses). Cleanup-campaign item 3c SHIPPED — green-isolate foreground-drain gate cures the extreme-load DisallowJS-scope FATAL (0 across ~1120 post-fix diag trials; new first-occurrence class-definition FATAL disclosed as item 3d). Cleanup-campaign item 3d SHIPPED — prime-window AlwaysAllocate GC-free window cures the class-definition UAF FATAL + sibling GCTracer signature (0/1200 heavy post-fix vs 8/8 pre-fix; 1/160 regression() gate flake disclosed, hardening shipped in item 5). Cleanup-campaign item 5 SHIPPED — deps/v8 debug-residue removal (17 files), sfi-inl.h [GT-STK] perf-dead-code deletion, H1+regression() gate hardening, :6219 GUARDED verdict (acceptance 20/20, heavy 1200/1200, stress2 80/80). Cleanup-campaign item 6 SHIPPED — DX polish (starter example, example fixes, docs/messages; behavior-preserving proof reviewed) + P4 filed as item 7 (relay over-landing under throttled client, byte-exact repro confirmed). Cleanup-campaign item 8 SHIPPED — relay under-landing cured (named-function shadow eliminated; terminal forcePending at close; parallel byte-exact gate relay:parallel-byte-exact → 22 harnesses). Prerequisite was the Batch-6 default Cleanup-campaign item 9 SHIPPED — P2 group: module-scope honest named rejection (InstallModuleScopeReject :5141) + console guard (InstallGreenConsoleGuard :5205) + late-consumer no-drop close (stream.drainAll riding FnConduitDrain) + 64MiB bounded overflow; gates 23-25; acceptance ALL_GREEN 25/25; stress2 transient disclosed (regression() guard artifact 2/~480, re-run 80/80).
routing flip (user decision 81e438155ba: NO opt-in marker, one unified path,
full access). Worktree /Users/aryden/dev/node-v26, branch feature/green-threads,
HEAD 81e438155ba. All anchors below verified against this HEAD by the P0
mapping subagent (ses_dbcd1e61bffeLmHh4ZJ6o75hPt); locate code by SYMBOL —
line numbers in older plan docs are stale.

GT = src/green_threads.cc · EP = src/green_conduit_endpoint.cc ·
EPH = src/green_conduit_endpoint.h · GC = green_threads_gc.cc ·
SCHED = deps/v8/src/execution/green-thread-scheduler.{h,cc}

## 1. Surface map (authoritative, from the P0 mapping report)

### 1.1 RPC bridge current state (GT)
- `GreenEmbRpcRequest` :1085-1129 — Kind{kRequire,kCall}; module_name;
  method_id; args_wire/args_sabs; completion mtx/cv/done/ok/error/
  result_wire/result_sabs; Batch-4 affinity gt/sched/is_persist/set (filled
  by `EmbRpcRoundTrip` :1927-1961 from thread-local `g_emb_rpc_body_ctx`
  :1233-1245); `promise_pending`+`bridge_id` :1127-1128 (servicer writes
  under req->mtx before done=true).
- Queue/service: `g_emb_rpc_queue`/`_mtx` :1131; `g_emb_rpc_service_active`
  :1133; pump wake cv `g_emb_rpc_pump_mtx/cv` :1139-1140 (condvar, NOT
  uv_async — pump never blocks in uv_run :1134-1138); `g_emb_rpc_queue_len`
  :1141; id counters :1142/:1147.
- Service-active union: `g_emb_rpc_pump_running` :1156 +
  `g_emb_rpc_persist_set_count` :1157 → `EmbRpcRefreshServiceActive`
  :1158-1163; both counters move on MAIN thread only (RunTasks arm/disarm
  :4416/:4516; PersistDrive/PersistReleaseSet).
- Registries (leaking function-local statics, process lifetime,
  service-thread-only under `g_emb_rpc_service_mtx`): `EmbRpcMethodRegistry`
  :1258-1263 (uint32 id → `GreenEmbRpcMethod{Global<Value> fn, recv}`
  :1253-1256 — EMB-heap Globals); `EmbRpcModuleCache` :1265-1269 (wire
  bytes only); register `EmbRpcRegisterFunction` :1348-1358.
- Envelope helpers `g_emb_rpc_invoke_fn`/`g_emb_rpc_require_fn` :1281-1282;
  `kEmbRpcInvokeSrc` (Reflect.apply in try/catch → {ok,v}/{ok:false,e})
  :1284-1288; `kEmbRpcRequireSrc` :1290-1294; compiled `EmbRpcCompileHelper`
  :1296, `EmbRpcEnsureHelpers` :1310, `EmbRpcUnwrapEnvelope` :1324 (C++
  TryCatch unreliable across pump/main emb-ownership alternation :1271-1280).
- `EmbRpcDescribe` :1612-1670 — kinds fn/value/object/unsupported; depth cap
  3 :1610; clone-first via GreenSerializeValue :1626; throwing getters
  skipped :1657. A JS class is IsFunction()==true → registers as plain `fn`
  today (:1618-1624).
- Service: `EmbRpcServiceRequire` :1672-1744; `EmbRpcServiceCall`
  :1746-1862 (argv deserialize :1756-1764; Reflect.apply :1776-1784;
  promise branch :1803-1851 attaches Promise::Then with
  `FnEmbRpcPromiseSettle` :1488/`FnEmbRpcPromiseReject` :~1518 +
  External(slot), marks done immediately with promise_pending+bridge_id,
  affinity gate :1813-1818; sync result → GreenSerializeValue :1852-1861).
  `EmbRpcServiceQueue` :1873-1899 (service_mtx drain, one pop per queue_mtx
  critical section, done under req->mtx, notify after release).
- Trampoline `GreenEmbRpcCallTrampoline` :2090-2224 — no-service + hazard-5
  honest throw :2098-2107; prime guard :2111; **IsConstructCall → v1
  TypeError :2119-2126**; External method_id decode :2127-2129; argv
  serialize :2131-2150; `EmbRpcRoundTrip` :2151; promise-pending branch
  :2167-2210 (green Promise::Resolver on body ctx; `GreenEmbRpcBridgeEntry`
  in worker-local table :2183-2188; pending_bridges++ :2194-2196; persist:
  g_emb_rpc_persist_bridges++ + d->bridge_ids.push_back :2204-2206); sync
  result → ConduitDeserializeMsg in body ctx :2211-2223.
- `EmbRpcMakeProxy` :2228-2235 — proxy payload = method_id in External
  (FunctionTemplate::New(green, trampoline, ext)); no emb handle crosses.
  `EmbRpcBuildGreen` :2242-2308; unsupported stub :2077-2085.
- Dispatch `GreenBridgeRequireRpc` :2316-2372; `GreenBridgeRequire` :2390-2407
  (RPC when service active else legacy; hazard-5 honest error :2392-2402).
- Worker-side bridge table `EmbRpcBridgeTable` :1567-1573 (thread_local,
  worker-local green-heap Persistents :1550-1555); entries :1556-1565;
  `EmbRpcReclaimDeadPersistSlots` :1584-1598.
- Service contexts: pump arm/disarm :4416/:4516; pump loop uv_run(NOWAIT)
  :4459 + emb checkpoint :4466-4472 + defensive service :4477 + 1ms park
  :4482-4491; detached cb `GreenEmbRpcDetachedCb` :1911-1918 (uv_async on
  uv_default_loop, unref'd :1180-1190, armed once by PersistDrive); window
  handshake `GreenHandleWindowOpen` :2022-2043 (main services blocked passes
  re-entrantly), `GreenHandleWindowClosePasses` :2048-2054,
  `GreenWindowPassGuard` :2059-2075 (constructed at PersistentDriveSetPass
  entry :5791, waits WITHOUT mutator lock), state :2014-2017.

### 1.2 Green-side object idioms
- `InstallGreenAsyncGlobals` :3669-3699 (FunctionTemplate::New +
  Global()->Set; no interceptors/SetNativeDataProperty in green code).
- **Template + internal-field wrap idiom**: `BuildWrapper` EP:359-393 —
  ObjectTemplate::New + SetInternalFieldCount(2) + NewInstance; fields =
  External(id) + External(endpoint*); methods as plain function properties
  :375-392. `EndpointFrom` EP:312-354 re-validates raw backref against
  g_tbl before trusting (:317-343 "Stale backref"). THE model for green
  proxy objects.
- GREEN-heap Persistents (safe on owning worker): GreenCallData :274-461
  (context_p, args_p, result_p, exc_p, settle_value_p, async_promise_p,
  caller_resolver_p/caller_ctx_p emb :395-398); GreenEmbReact :205-227;
  GreenInbound/Outbound/InMsgWork :237-269; bridge table entries :1556-1565.
- EMB-heap: method registry :1253-1269; envelope helpers :1281;
  g_green_emb_loader_p/ctx_p/isolate :562-568 (GreenCaptureEmbLoader
  :576-609); ep drain_fn/msg_deliver_fn (main-loop only, EP:269-273);
  legacy GreenBridgeMethod.method_p/receiver_p :717-720 — THE FATAL CLASS.
- CRITICAL CLASS (verified comments): emb handles touched from green-armed
  workers, or emb Persistents resolved on green heap → x25/thread_local_top_
  mismatch → GetRootForNonJSReceiver FATAL (GT:1213-1221, :2383-2389;
  GC:282-297 null-native-context-root). SAFE: plain data/integer ids in
  External; green-heap Persistents on owning worker; emb Persistents on
  emb-owner threads only (main/pump/detached/window).

### 1.3 Delivery surfaces (emb→green)
- Settled queue: `EmbRpcPromiseSlot` :1397-1414 (wire bytes + affinity, no
  V8 handles); `EmbRpcPublishSettledSlot` :1441-1483 (release-store
  settled; stale-free one-shot when !g_async_drive_active :1448-1458; push
  under LEAF `g_emb_rpc_settled_mtx` :1459-1463; wake OUTSIDE leaf: persist
  → g_persist_wake + ReactivateGreenThread(g_persist_wake_gt) :1474-1477;
  one-shot → sched->ReactivateGreenThread(gt) :1482).
- Drain order one-shot run_partition :3972+: (1) pending_reads :4054-4115
  (pump_done spin handoff :4110); (2) legacy pending_emb :4117-4158
  (CopyValueAcross); (3) settled bridges :4161-4271 (persist requeue
  :4189-4194; foreign-id/gt requeue :4204-4209; own-gt dead-id freed
  :4211-4216; delivery deserialize+resolve :4226-4260); (4) checkpoint
  :4283-4285. NO conduit inbound step in one-shot (single call site
  :5881).
- Drain order PersistentDriveSetPass :5783+ (documented :5926-5928 "finished
  reads → inbound → BRIDGES → in_msgs → outbound → checkpoint"): reads
  :5835-5865; inbound :5875-5923; bridges :5943-6031 (extra isolate scope
  :5973-6022; persist_bridges-- :6027); in_msgs :6041-6086; outbound
  :6100-6120; checkpoint :6122; settle-capture drops :6181-6202.
- Conduit inbound: pending_in_msgs behind msgs_mtx (EP:256-265);
  `ConduitTryDequeueInMsg` EP:1338-1370 (atomic closed/aborted checked
  lock-free first); producer `__conduit_post_to_body` (main only) EP:1461+.
- Wakes: ReactivateGreenThread any-thread, lock-free react_queue_
  (SCHED:103-120, .cc:502 WaitForReactivationWithPred); g_persist_wake/
  g_persist_wake_gt :636-646; g_async_drive_active :611-617; persistent
  worker park predicate :6422-6467 — ATOMICS-ONLY under react_mutex_
  (:6446-6465); one-shot predicate :4344-4371. GreenPersistArmCallback
  :6400-6413 (main-loop relay; never runs a pass on main). GreenPersistArmAll
  :7824; per-set arm init :6660.

### 1.4 Lifetime/close/inert idioms
- NO SetFinalizer in this fork (zero matches in deps/v8/include + src —
  verified). Available: `Persistent::SetWeak` (v8-persistent-handle.h
  :152-161/:484-500; used src/async_wrap.cc:268) + JS WeakRef/
  FinalizationRegistry. Shared-heap build: emb+green share IsolateGroup →
  weak-callback firing thread is wherever GC ran → marshal through queues,
  never touch emb directly from a weak callback.
- Close idiom: `FnConduitClose` EP:692-725 (idempotent closed.store under
  out_mtx; uv_close(arm, FnConduitArmCloseCb); GreenPersistArmAll to reject
  parked reads); `FnConduitArmCloseCb` :670-690 (erase from g_tbl while
  holding shared_ptr keep). abort_msg WRITE-ONCE protocol EP:216-226
  (written once under out_mtx before aborted.store(release); acquire readers
  may read lock-free) — the reusable "emb object died" pattern.
- Inert-ification: EndpointFrom re-validation → "conduit endpoint wrapper is
  not bound to an endpoint" (EP:1020/:1153/:1409); late close on freed
  endpoint = safe no-op (:697-703); unknown id → DEAD wrapper (:868).

### 1.5 Backpressure model (EP)
- Fields :207-283: budget=65536 :228; BpMode{kBudgetDepth,kResWrite} :229;
  downserver_paused :230; out_bytes/overflow_bytes/delivered :231-233;
  out_mtx + out_pipe/out_overflow :239-241; in_mtx + in_pipe/in_eof
  :249-251; arm uv_async :236.
- `FnConduitWrite` park predicate :584-633 (over_depth = out_bytes+len >
  budget; authority kBudgetDepth ? over_depth : (downserver_paused ||
  over_depth) :597-599; overflow chunk + GreenStartOutboundWrite park
  :604-625); `__conduit_drain` :514-556 (main-loop only, repopulates up to
  budget); FnConduitSetBudget :727-748; FnConduitSetPaused :750-774;
  __conduit_query :776+. NOTE: conduit-capacity-predicate-park-plan.md
  header says "Not implemented" — STALE, kResWrite shipped.

### 1.6 Liveness acceptance criteria (gt_parallel_proxy.js)
- 4 concurrent green bodies via g.spawn(srcBody, res, idx, srcURL,
  numbered, handleStart) (:266 — `res` non-trailing → Persistent emb arg
  today). Body semantics: require('http') :88; http.get with
  res.setEncoding + **res.on('data'/'end'/'error')** :47-56; res.write with
  **write()===false → await new Promise(d => res.once('drain', d))**
  :96-111; server-side res.end() :274; slow client driving real socket
  backpressure via **res.pause()/resume()** :144-148; many ticks (3000-line
  upstream). Tokens GT_PARALLEL_PROXY_OK/FAIL/HANG/CRASH (:231/:300/:303);
  acceptance line conduit_acceptance.sh:76.
- Header :14-24 states bodies are EMB-ROUTED today (BodyUsesBridgedModule
  GC:312 via DetectEmbeddingRealm GC:399-436 → SetupAndRunAsyncBody
  GT:4528); hatch read GT:4618; GT:4607-4615 documents the force-flag
  watchdog by design (live res cannot cross; green fn args throw "args not
  cloneable").
- Batch-6 non-regression criteria ON THE GREEN PATH: (a) res.write +
  write()===false + res.once('drain') with LIVE emb res proxy; (b) http.get
  response 'data'/'end'/'error' marshaling across ticks; (c) 4-body
  parallelism + integrity + backpressure (start-delta <150ms, fetch-span
  <2×single, writeFalse>0, per-body line order); (d) req.setTimeout/destroy
  error paths reject green awaits faithfully; (e) res.end lifetime; (f) no
  leak/UAF when bodies settle before emb sockets close (inert proxies).

### 1.7 Construct-call V8 surface
- Emb constructors are JS classes in lib/ (events.js EventEmitter,
  streams.js Duplex/Readable/Writable/Transform, internal/http_server
  Server) → require('events').EventEmitter is an emb JS function →
  registers as {kind:'fn'} today; `new` hits trampoline TypeError
  :2119-2126.
- API available: FunctionTemplate::HasInstance (v8-template.h:629),
  Function::NewInstance (:872/:1017); Node HasInstance idioms
  (node_blob.cc:168, node_sockaddr.cc:687/:742, node_messaging.cc:95/:181/
  :338); JS Reflect.construct works on emb (invoke helper already uses
  Reflect.apply :1286).

## 2. Design

### 2.1 Construct dispatch
- `GreenEmbRpcRequest` gains `bool is_construct` (kCall reused — a
  constructor IS a registered function; no new registry).
- New compiled helper `kEmbRpcConstructSrc` beside kEmbRpcInvokeSrc:
  `try { return {ok:true, v: Reflect.construct(fn, args, fn)} } catch (e)
  { return {ok:false, e: String(e && e.message || e)} }`. Non-class
  targets throw naturally → honest error envelope. No descriptor change
  (classes are already {kind:'fn'}).
- Trampoline: replace the IsConstructCall TypeError branch :2119-2126 with
  the normal serialize→round-trip flow stamping is_construct.
- Construct results are ALWAYS live objects → instance path (§2.3), never
  value-snAPSHOT.

### 2.2 RPC-side value classification (new serializer/deserializer rules)
The conduit serializer stays strict (GreenSerializeValue unchanged — conduit
postMessage semantics preserved). A NEW RPC-side pair adds two markers:
- **Serialize (worker side, trampoline args + event payloads)**:
  - green JSFunction → `{kind:'handler', id}` marker; worker-local
    `EmbRpcHandlerTable` (thread_local, mirrors EmbRpcBridgeTable :1567):
    entry {Persistent<Function> fn, body green ctx, affinity gt/sched/
    is_persist, id}; ids from g_emb_rpc_next_handler_id.
  - green proxy object (internal-field re-validation like EndpointFrom) →
    `{kind:'instance', id}` marker.
  - everything else → today's clone path; uncloneable non-function →
    existing honest "args not cloneable" error.
- **Deserialize + post-bind (service side, after ConduitDeserializeMsg on
  emb ctx)**: walk deserialized argv; `{kind:'handler',id}` → emb wrapper
  `Function::New(emb, GreenEmbRpcHandlerCb, External::New(emb, id))`;
  `{kind:'instance',id}` → EmbRpcObjectRegistry lookup → the REAL emb
  object (unknown id → honest "instance not found" throw); plain values
  unchanged. Same post-bind for event/result payloads on the emb side.
- **Deserialize (worker side, results + event args)**: `{kind:'instance',
  id, names?}` → proxy build (§2.4) with worker-local
  `EmbRpcInstanceCache` (id → Persistent<JSObject> green proxy; identity
  res===res within one worker); first delivery for an id carries the
  method-name list, later markers carry id only. `{kind:'handler'}` in a
  payload → unsupported marker → honest error (green fns inside event
  payloads are out of scope v1).

### 2.3 Emb object-instance registry + live-object detection
- `EmbRpcObjectRegistry()` — leaking function-local static (method-registry
  idiom :1258-1263): unordered_map<uint64, EmbRpcObjectEntry{Global<Object>
  obj}>; ids from g_emb_rpc_next_object_id; MUTATED/READ ONLY on service
  threads under g_emb_rpc_service_mtx (never a green worker — hazard 5).
- `EmbRpcRegisterObject(emb_obj)` called on the service thread whenever a
  result/payload/construct value classifies as LIVE:
  - construct results: always;
  - method results / event payloads: **duck-type rule v1** — object with a
    callable `on` property → live (all live Node objects are
    event-emitting or stream-shaped with .on; plain data objects are not).
    Clone-first probe only for objects WITHOUT .on (today's behavior for
    plain graphs preserved). Heuristic limits documented (R1).
- Registration captures the method surface ONCE (service thread, emb):
  function-valued keys over own + immediate prototype chain (cap
  kEmbRpcDescribeDepth-like bound; getters/values out of scope v1 — R6) →
  descriptor {kind:'instance', id, ctor_name?, names[]}.
- Result classification order in EmbRpcServiceCall (and event serialization):
  construct? → instance. .on-duck? → instance. else clone-first → value;
  clone failure → unsupported (today's behavior).
- Instance METHODS dispatch via a new request Kind `kInstanceCall`
  {instance_id, name, args_wire...} — no per-method registry entries:
  service does registry lookup → Get(name) → Reflect.apply(fn, obj, args)
  through the envelope idiom; promise results reuse the Batch-4 promise
  branch; results re-classify (instance marker / value / promise-pending).
  Proxy methods are therefore dynamic without enumeration churn.

### 2.4 Green proxy objects
- Build shape = BuildWrapper idiom (EP:359-393): ObjectTemplate::New(green
  ctx) + SetInternalFieldCount(1) + NewInstance; field[0] = SmallInteger/
  External(instance_id). Per-method FunctionTemplate::New(green,
  GreenEmbRpcInstanceCallTrampoline, External(method_slot)) where slot
  indexes a worker-local `EmbRpcInstanceMethodTable`
  (thread_local; entry {uint64 instance_id; Global<String> name} — name is
  a GREEN-heap String built from the descriptor wire; slots process-
  monotonic, entries never freed until worker teardown — bounded leak, R4;
  settle-capture records slots for best-effort drop in hardening).
- Trampoline (instance call): decode slot → serialize args (§2.2 rules) →
  kInstanceCall round-trip → result classify/deserialize (§2.2 worker
  side); promise-pending reuses the bridge-entry machinery.
- Chainability: `on`/`once`/`write` etc. return whatever emb returns —
  instance result → cached proxy (identity preserved); boolean/value →
  value (write()===false works — harness criterion (a)).
- Proxy inert-ification: worker-local cache entry gains atomic-style state
  via a per-entry flag; set when an `instance_closed`/`instance_error`
  notification arrives (§2.7) → subsequent method calls throw honest
  "green proxy instance <id> (<ctor>) is closed" (mirrors the
  "not bound to an endpoint" string class).

### 2.5 Event marshaling (emb → green handlers)
- Subscription: `proxy.on('data', greenFn)` → instance-call trampoline →
  kInstanceCall RPC → service post-binds greenFn to the emb wrapper →
  calls instance.on('data', wrapper) on emb. The wrapper carries ONLY the
  handler id (External integer — no green handle on emb).
- Wrapper fires (emb thread — main or pump; both are emb owners by
  construction): `GreenEmbRpcHandlerCb(info)` serializes info args via the
  RPC serializer (§2.2 — live objects in payloads become instance markers,
  registered at serialization time) → pushes `GreenCallWork{kind,
  handler_id|instance_id, wire, sabs, affinity}` onto the NEW
  `g_emb_rpc_green_calls` queue (leaf mutex g_emb_green_calls_mtx +
  atomic len g_emb_green_calls_len) → wakes the OWNER: one-shot affinity →
  sched->ReactivateGreenThread(gt) (stale gate !g_async_drive_active →
  free, mirrors slot stale discipline :1448-1458); persist → g_persist_wake
  + ReactivateGreenThread(g_persist_wake_gt) (never body data/mutator
  lock — hazard 7 discipline).
- Serialization failure on the emb side (uncloneable payload): push
  `{kind:'serialize_error'}` work entry → worker delivers a synthetic
  Error to the handler (honest, R8) — never a silent drop.
- Worker drain step (NEW) in BOTH loops, fixed order:
  - one-shot: reads → pending_emb → bridges → **GREEN_CALLS** → checkpoint;
  - persist: reads → inbound → bridges → in_msgs → **GREEN_CALLS** →
    outbound → checkpoint. (conduit data keeps precedence; per-queue FIFO.)
- Delivery: pop → handler table lookup → DEAD ID → free entry (no crash,
  no UAF — the emb wrapper outliving a handler is safe by design; emb
  listener leak until close is documented, R4) → deserialize args in body
  ctx → build/cache instance proxies → invoke green fn in body ctx →
  PerformCheckpoint runs its promise reactions (existing machinery).
  Handler-internal RPCs (trampoline blocking round-trips inside the
  callback) ride the EXISTING service contexts + window guard — same
  guarantee as today's sync calls from body code.
- Park/starve predicates (atomics-only, hazard 6): persist predicate adds
  `|| (g_emb_green_calls_len > 0 && g_emb_rpc_persist_green_calls > 0)`;
  one-shot predicate adds the per-body pending-green count × finished-reads
  pattern already at :4344-4371. Every wake source stores its flag BEFORE
  Reactivate.
- Settle-capture extension: GreenCallData gains green_call/handler id
  lists + owner back-refs (mirrors bridge_ids :6181-6202) — undelivered
  entries for a settling body are dropped at capture; late settles become
  dead-id drops.

### 2.6 Argument marshaling (green → emb, beyond values)
- Green function passed as an arg (http.get(url, cb) shape): handler
  marker (§2.2) → emb wrapper → fires later on emb thread → green-call
  queue → worker invokes cb(proxy...) — the body's continuation runs
  inside the worker's drain, NOT inside a blocked RoundTrip (the original
  call already returned; http.get itself returned its request instance).
- Return values of green handlers are DISCARDED v1 (fire-and-forget event
  semantics). A SYNCHRONOUS callback-result requirement (emb blocks on
  green return) is IMPOSSIBLE across threads without deadlocking the
  worker — documented hard limit; bodies use await instead.
- Green proxies passed as args → instance markers → emb real objects
  (cross-thread identity via registry ids; the green proxy OBJECT itself
  never crosses isolates — cross-worker proxy identity unsupported, R5).

### 2.7 Lifetime, close, inert-ification
- Registration side-effect (service thread, emb): every registered instance
  gets built-in `close`+`error` listeners (streams/sockets/responses emit
  these; EventEmitter-style objects without them simply never fire) →
  wrapper marshals `{kind:'instance_closed'|'instance_error', id}` through
  the green-calls queue → worker marks the cache entry inert + rejects any
  parked await bound to it faithfully (harness criteria (d)/(f)).
- Body settles before emb object closes: settle-capture drops worker-side
  entries (§2.5); emb listeners fire into the void → dead-id drops (safe);
  emb object lifetime is its own (closed by the emb side or process exit).
  Leak until close documented (R4).
- Explicit close: proxy.destroy()/proxy.end() = normal instance calls →
  emb method ✓ (harness criterion (e)).
- Hardening (NOT v1): JS FinalizationRegistry best-effort close hook on
  green side (callback posts a ONE-WAY RPC — needs a fire-and-forget
  enqueue variant of EmbRpcRoundTrip that never blocks: EmbRpcPostOneWay);
  one-way unsubscribe-all at settle-capture; Persistent::SetWeak on emb
  instances with queue-marshaled notification (firing thread unknown →
  marshal-only discipline).
- Teardown: registry is process-lifetime (leaking static) — emb objects die
  with the isolates at V8::Dispose; AtExit LIFO order (StopGloopDaemon
  :3457 → StopPersistentDriveWorker :6494 → DisposeWorkerIsolates :2733 →
  DisposeGreenIsolate :2704) means nothing touches the registry after
  isolate disposal ✓ — no new AtExit hook required (documented).

### 2.8 Backpressure (v1 = explicit, harness-driven)
- v1: NO auto-pause. Event queues are bounded by production rate; the
  harness drives real backpressure explicitly (res.pause()/resume() +
  write()===false + 'drain' — all ordinary instance calls/events ✓).
- Hardening (R3): high-water mark on g_emb_rpc_green_calls → one-way
  pause RPC to stream-shaped instances (read/pause duck), resume on
  drain-low; mirrors the conduit depth-floor + tighten-gate split
  (§1.5 model).

## 3. Batch split

- **B5a — construct + instances + proxies + events (core spine)**:
  is_construct flag + kEmbRpcConstructSrc helper; EmbRpcObjectRegistry +
  register/describe; RPC serializer/deserializer markers + post-bind;
  kInstanceCall + instance trampoline + method table; handler table +
  GreenEmbRpcHandlerCb + green-calls queue + both drain steps + predicates
  + settle-capture extension; close/error auto-listeners + inert-ification.
  GATE gt_green_object_bridge.js: T1 new events.EventEmitter() →
  on('x', h)/emit('x', {value}) round-trip (handler invoked with value);
  T2 off() stops delivery; T3 multiple handlers both fire; T4 construct a
  non-class → honest TypeError; T5 emit with uncloneable-in-emb payload →
  serialize_error delivered as Error (no silent drop); T6 body settles,
  late emit → dead-id drop, clean exit (no crash/UAF); T7 instance method
  with args + return value classification (boolean write-shape); T8 proxy
  identity (on returns proxy; chained calls).
- **B5a — SHIPPED + verified (coordinator)**: the spine exactly as specced
  above, plus two root-cause bug fixes found while debugging (three
  subagent runs: #1 died on shallow compile errors, #2 left a clean build
  but a wedged gate, #3 root-caused and fixed both bugs):
  - Bug A (the wedge): GreenEmbRpcHandlerCb and GreenEmbRpcInstanceNotifyCb
    read their heap binding from args[0] (the first event payload arg)
    instead of the FunctionTemplate DATA (args.Data()). Missing/garbage
    binding -> green-calls publish silently dropped -> park-predicate
    clauses never true -> deterministic wedge on the FIRST one-shot spawn
    (4/4 rc=124; unref'd watchdog never fired — main blocked in
    workers.join()). Fix: both callbacks cast args.Data() with IsExternal +
    null-binding guards.
  - Bug B (handler identity): off('evt', h) re-classified the green fn ->
    minted a NEW handler id -> post-bind created a SECOND emb wrapper ->
    EventEmitter.off removes by FUNCTION IDENTITY -> silent no-op ->
    post-off emit kept firing. Fix: EmbRpcRegisterHandler identity-walks
    the worker-local EmbRpcHandlerTable and reuses the id on a hit (no
    counter move — settle-drop stays exactly-once); emb-side
    EmbRpcHandlerWrapperCache holds ONE wrapper per handler id (leaf
    g_emb_rpc_wrapper_mtx, one-way lock order service_mtx->wrapper_mtx;
    entries never freed, late fires drop as dead-id per H15/H16).
  - gt_green_require_bridge.js T7 contract flipped honestly: the v1
    `new`-to-TypeError guard became a real construct-dispatch assertion
    (typeof 'object' + exact listenerCount 0->1 through the proxy's
    captured method surface) — stronger, not weakened.
  - Gate T1-T8 as specced (gt_green_object_bridge.js, ~400 lines);
    acceptance -> 15 harnesses (run_one object-bridge, token
    GT_GREEN_OBJECT_BRIDGE_OK; hatch set in-process -> acceptance-safe).
  - v1 limits (documented in code): handler-wrapper first-bind affinity
    (one green fn shared across two bodies -> first body owns the wake);
    no sync callback results; methods-only surface (no getters); .on
    duck-type live detection = B5b.
  - Verification (final binary, coordinator re-runs): gate 3/3
    failures=0 (subagent 5/5); acceptance ALL_GREEN 15/15 rc=0; RPC gate
    w/ hatch failures=0; p0 RESOLVED; MSG_CHANNEL_OK; MSG_CHANNEL_BODY_OK;
    SAB_OK; SPAWN_CONDUIT_OK; FA_TRIVIAL_OK; 0 B5A3 trace residues;
    ninja no-op; no zombie nodes. Logs /tmp/b5a4_coord_*.log.

- **B5b — live returns + factories + callbacks-as-args — SHIPPED**: duck-type live
  detection on method results; factory results (fs.createReadStream,
  zlib.gzip cb-shape); nested instances in event payloads; instance cache
  identity across deliveries. GATE gt_green_live_objects.js: T1
  zlib.gzip(buf, cb) — green cb as arg, err+result delivered (cb-marshaling
  proof without network); T2 fs.createReadStream → 'data' events assemble
  file content byte-exact + 'end'; T3 createReadStream(missing) → 'error'
  event → green catch (faithful rejection); T4 two factories → distinct
  instances; same instance twice → identical proxy; T5 stream pause/resume
  explicit backpressure (highWaterMark small; count data events across a
  pause window).

  **— As-built (SHIPPED, verified):**
  - Detection (§2.3 rule): `EmbRpcClassifyLiveValue` = IsObject && !IsFunction &&
    callable 'on'; shared by the kCall + kInstanceCall result paths and the event-payload
    classification (`EmbRpcEmbSideClassifyArg` refactored onto it); register-or-find
    (identity-stable); live results register with `auto_error_listener=true`; markers via
    `EmbRpcMakeInstanceMarker` + `EmbRpcFinishLiveResult` (honest error prefixes).
  - Method surface: `EmbRpcCaptureMethodSurface` cap 32→64 + FULL prototype-chain walk
    (`kEmbRpcProtoChainCap`=12, GetPrototypeV2 only, terminal Object.prototype dropped,
    names deduped across levels) — factory proxies carry on/pause/resume four levels up
    (ReadStream→Readable→Stream→EventEmitter).
  - T3 pending-error buffer: `GreenEmbRpcObject.{has_pending_error, pending_error_wire,
    pending_error_sabs}`; `GreenEmbRpcInstanceNotifyCb` snapshots the error args (serialized
    once on the emb thread; object_mtx critical section released BEFORE publish — leaf
    discipline); `EmbRpcServiceInstanceCall` extracts `error_handler_id` BEFORE PostBindArgs
    swaps the {kind:'handler'} marker for the wrapper, then replays the snapshot as a
    kHandler when the late `.on('error', cb)` lands — one-shot clear; faithful ENOENT
    rejection even when the stream errored before the subscription.
  - Pump nextTick drain: the pump calls emb `process._tickCallback` (= runNextTicks) after
    `uv_run(emloop, UV_RUN_NOWAIT)` each iteration — stream-shaped emb ops advance through
    process.nextTick, which Node drains only from timer/check handles; a nextTick-only
    stream stalled the pump forever (gzip hung; readFile unaffected via MakeCallback).
    Coordinator probe (/tmp/b5b_tick_probe.js, rc=0): a green handler that throws is
    captured on the green-side drain ("handler threw" envelope) — the pump's raw tick Call
    has no reachable unguarded throw source; B5d hardening: deterministic HasException
    guard (R10).
  - Dead-gt wake fix: `EmbRpcPublishGreenCall` skips the one-shot ReactivateGreenThread for
    kInstanceClosed/kInstanceError (inert-marking only, consumed lazily; a stream closing
    after its body settled woke a freed gt → EINVAL abort/SIGSEGV class); kHandler/
    kSerializeError still wake; the one-shot stale guard (!g_async_drive_active → free, no
    wake) is unchanged. The one-shot drain FREES dead-owner instance-notification entries
    (requeue churned forever and perturbed a live sibling's backpressure timing); dead-owner
    kHandler/kSerializeError keep the P1 requeue rule (drive-end drain frees).
  - Residual (documented → B5d, R9): a kHandler wrapper firing while the drive is ACTIVE
    but after a sibling body settled can still wake a dangling affinity.gt — needs a
    gt-lifetime/generation fix; not exercised by any gate or the full suite.
  - T5 assertion relaxation is honest: pause() is an async RPC so in-flight reads complete
    before it applies (measured working-pause 3 isolated / 4 two-body warm; no-op baseline
    15); the [3,8] bound plus the second-stream clock (10 data events bound the pause
    window) still discriminates a no-op pause; documented in the gate header.
  - Verification: gate standalone 5/5 (subagent) + 1/1 (coordinator) GT_GREEN_LIVE_OBJECTS_OK
    failures=0; acceptance 16/16 ALL_GREEN rc=0; regressions all green (object-bridge,
    conduit-require, interference, worker-drive, MSG x2, SAB, SPAWN_CONDUIT, FA_TRIVIAL,
    RPC gate w/ hatch, promise gate w/ hatch, p0 RESOLVED); preflight clean (files exactly
    as reported, 0 B5BT traces, binary newer than sources, ninja no-op); no zombies.

- **B5c — proxy harness on the green path (Batch-6 readiness) — **SHIPPED**: port
  gt_parallel_proxy.js OFF emb routing (delete its emb-realm assumptions;
  it runs WITHOUT the hatch); all §1.6 criteria (a)-(f) verified; existing
  tokens preserved; 5x flake. This gate IS the flip's acceptance test.
  - As-built: harness rewritten — live emb objects (http.get, res, sockets,
    servers) passed as SPAWN ARGS; body has no bridged requires → routes GREEN
    without the hatch; __rpcLive resolves spawn-arg markers on the worker
    ({kind:'fn'} → handler proxy; {kind:'instance'} → instance proxy). C++:
    EmbRpcClassifySpawnArg in SetupAndRunAsyncBody-adjacent setup (emb fn →
    EmbRpcRegisterFunction — recv UNSET, honest v1 limit: detached method loses
    `this`; duck-live → EmbRpcRegisterObject + FULL-surface marker; else
    CopyValueAcross), under g_emb_rpc_service_mtx on MAIN before the drive
    (uncontended); GreenRpcLive/__rpcLive installed in InstallGreenAsyncGlobals.
  - Delivery-order bug (found by the coordinator's strengthened fetch-truncated
    check, 2/5 failures): the global green-calls queue's pop-all + push_front
    requeue REVERSED same-owner entry order → 'end' kHandler jumped ahead of
    data → early resolve(buf) → fetch truncation. FIX: per-owner ordered
    inboxes — EmbRpcGreenInbox{mtx,q,len}; gt→shared_ptr registry (leaf
    g_emb_rpc_green_inbox_mtx); separate persist inbox; publish routes DIRECTLY
    to the owner inbox, wakes outside leaves; unknown/retired gt → drop at
    source (FIX1 semantics); g_emb_rpc_green_calls fully gone (0 hits); FIX2
    requeue wake removed as dead code; FIX3 'end' replay + FIX5 pump ordering
    STAY.
  - Hang fix (2/10 GT_PARALLEL_PROXY_HANG): EmbRpcRoundTrip bare cv.wait →
    bounded timed recheck wait_for(lk, 50ms, pred) — normal path wakes
    instantly; a rare dropped broadcast self-heals in one tick. Subagent claimed
    platform dropped-cv forensics (~5e-6 under multi-worker load); coordinator
    SKEPTICAL of the platform-quirk claim — recorded as defensive hardening
    either way (integrity checks stayed true throughout).
  - Harness: numbered upstream UPSTREAM_LINES=6000/body (~1.7MB > ~836KB
    boundary); fetch-truncated assertion STAYS; slowClient CRUSH phase (B);
    GT_PROXY_GOOGLE=1 egress opt-in (documented: cannot pass B by design).
  - Verification (coordinator, independent): gate 10/10 consecutive OK
    failures=0; acceptance ALL_GREEN 16/16 rc=0; regressions no-hatch 10/10 +
    hatch 3/3 (p0 RESOLVED); 0 trace residues; ninja no-op (binary current);
    no zombies.
- **B5d — hardening (optional, last) — **SHIPPED**: FinalizationRegistry close hook +
  EmbRpcPostOneWay; settle-capture one-way unsubscribes; getters
  (statusCode-class); high-water auto-pause; docs.
- **Batch 6 — the flip — SHIPPED** (as-built below): remove hatch (BodyNeedsEmbeddingRealm :4599-4620
  → false for async bodies); suite re-runs with NO hatch anywhere;
  SetupAndRunAsyncBody + emb-realm routing become dead for async bodies →
  deletion candidate with the §8 endgame (legacy bridge serves sync-pool
  until the sync-pool service lands).
  - As-built (coordinator-verified): `BodyNeedsEmbeddingRealm` DELETED (fn +
    BOTH call sites — RunTasks shared-heap async branch + PersistDrive;
    call-site comments document RPC-bridge servicing via the eagerly captured
    embedding loader). Hatch `GT_FORCE_GREEN_REQUIRE` removed everywhere
    (grep src/lib/test/tests/docs → 0). Dead cascade deleted:
    `DetectEmbeddingRealm` + `BodyUsesBridgedModule` + `BridgedModuleNames`
    (green_threads_gc.cc/.h — sole consumer was the gate) and the
    lib/green_threads.js `__gtOriginalSource` assignment (sole reader was the
    gate). `SetupAndRunAsyncBody` KEPT — live caller in the serial-mode
    branch (GT_SHARED_HEAP=0: no green isolate exists; async bodies run on
    emb). `GreenBridgeRequireLegacy` untouched (sync-pool; §8 endgame).
    `GreenCaptureEmbLoader` calls kept (RPC bridge needs them);
    `parked.empty()` branch kept (empty tasks array reachable). Gates: env
    setters stripped (promise/object/live-objects/conduit-require);
    gt_green_require_bridge self-skip removed (always runs; acceptance token
    tightened `(OK|SKIPPED)` → `OK`); comments rephrased (cyclic, proxy, ph1,
    ph3, conduit-require, acceptance). ONE build (/tmp/build_batch6.log, 0
    errors, LINK node_mksnapshot + node). Verification (coordinator,
    independent): acceptance ALL_GREEN 17/17 rc=0; 14 standalone gates
    env-free green (p0 RESOLVED); proxy 5/5; h_conduit_spawn 10/10 after
    quantifying a PRE-EXISTING low-rate flake (2 hangs/14 runs at H2
    arm-test / H3 inbound-feed — gate bodies are conduit-shaped with no
    require in bodies, never touch routing → not flip-related; residual for
    §8-endgame hardening).
- **§8 endgame — SHIPPED (verified + committed)**: the sync spawn path was DELETED outright, not serviced (user chose Option B, "remove syncSpawn"). Deleted: GreenThreadPool (class/WorkerEntry/Run/g_current_pool_scheduler/PrimeBody) + the GT_TRUE_PARALLEL pre-pool block; the RunTasks sync dispatch (has_sync/has_async → `any_body = n > 0`; non-async bodies at the native boundary now get an honest TypeError "each body must be an async function" — no public sync-spawn JS API ever existed: every surface wraps async via greenBody/greenConduitBody); the legacy require path (GreenBridgeRequireLegacy, GreenEmbWrapValue, GreenBridgeMethod/GreenBridgeMethodCallback, GreenEmbPromiseReaction) → **RPC is the ONLY require path** (dispatcher: service-active → hazard-5 guard | RPC; service-inactive → honest "no embedding service thread" error). KEPT with reasons: hazard-5 guard g_green_no_rpc_servicer_thread (M2Probe fan-out setter live — probe workers are servicer-less; deleting → cv hang); vestigial GreenEmbReact/pending_emb cluster (no producer remains; drains inert; removal deferred — touches 6 core-drive sites); SetupAndRunAsyncBody serial-mode branch (GT_SHARED_HEAP=0, by design); GreenHandleWindowOpen/Close handshake. Reachability proof: all public JS spawns wrap async; __m2_probe is diagnostic-only (test-green-threads-forced-gc.js + parallel-disjoint.js depend on it). Verification: acceptance ALL_GREEN 18/18 rc=0; 13 standalone gates env-free failures=0; p0 RESOLVED; proxy 5/5; h_conduit_spawn 3/3 (flake did not reproduce); spawnall-n2 rc=0; greps: legacy symbols comment-only hits, GT_FORCE_GREEN_REQUIRE 0, traces 0. Residuals after endgame: vestigial-cluster cleanup, second-drive settled-slot wedge, h_conduit_spawn H2/H3 flake, BigInt {} rejection.

- **B5d as-built (SHIPPED — verified + committed)**:
  - Item 1 (R9): dead-handler registry (EmbRpcDeadHandlerIds + EmbRpcMarkHandlersDead, leaf mutex) + drive wake-intent accounting (g_emb_rpc_drive_wake_intents atomic; publish checks intents/retired gts before the one-shot ReactivateGreenThread) + settle-capture ONE-WAY UNSUBSCRIBES: settled bodies' handlers/instances marked dead emb-side (late events neither publish nor wake; registry growth bounded).
  - Item 2 (R10): EmbRpcInvokeTickCallbackSafely wraps process._tickCallback in TryCatch with the permanent marker "[green-threads] %s: process._tickCallback threw" (:3573); sites: pump (:6982) + detached-cb (:3620).
  - ROOT-CAUSE FIX (Node lib, required — found by the hardening gate via a single throwing process.nextTick): lib/internal/process/task_queues.js — emitAfter + AsyncContextFrame.set moved INSIDE the finally. A throwing tick used to skip the async-id pop (emitAfter sat after try/finally) → imbalanced aliased async stack → FailWithCorruptedAsyncStack (actual: 9, expected: 1) abort at the next InternalCallbackScope close; the leak drained on the green PUMP thread (uv_run NOWAIT fires timer machinery → runNextTicks). Vanilla uncaught-exception semantics unchanged (throw still propagates); mksnapshot re-snapshots for the lib change.
  - Item 3 (close hook): EmbRpcFinalizedInstanceIds + green-side FinalizationRegistry/WeakRef auto-inerts dropped instance proxies (this fork has NO Persistent::SetFinalizer — SetWeak/WeakRef only). EmbRpcClearHardeningRegistries at drive teardown.
  - Gate: gt_green_hardening.js (T-R9 sibling-settle race pairs; T-R10 throwing tick guarded; T-unsub settled-body late event → no publish/wake; T-close-hook GC'd proxy → instance inert) — NO hatch; acceptance → 17 harnesses.
  - Wedge NOTE verdict: the gate's one-drive design is CORRECT — /tmp/r9_min.js on the final binary: round 1 completes, round 2 never does (pre-existing settled-slot wedge at HEAD; documented, not chased).
  - Residual (pre-existing, documented): M2-shaped repro (throwing tick + 3 bodies) hangs on rows-settle (same settled-slot class); rc=139 via __cxa_finalize → ~EmbRpcHandlerWrapperCache static map after isolate disposal on the main-returns path (gates exit via process.exit → unaffected; leaked-pointer-map idiom = future one-line fix).
  - Verification (coordinator, independent): hardening gate 5/5 GT_GREEN_HARDENING_OK failures=0; proxy gate 5/5 OK; acceptance ALL_GREEN 17/17 rc=0; regressions 10 no-hatch + 3 w/ hatch (p0 RESOLVED); no zombies; 1 new fprintf in diff = the permanent R10 marker; lib diff = the honest 12/4-line finally move.

## 4. Deadlock & ordering analysis
- Wrapper fires on main or pump (emb owners by construction): during a
  one-shot drive main is blocked in join → emb JS runs on pump only →
  wrapper fires on pump ✓; during persist, main runs emloop ✓; inside a
  RunTasks/M2Probe window main is inside a native call — emb JS cannot run
  there (microtasks deferred to checkpoints) — window service is the only
  main-side emb execution and it drains queues, it does not fire wrappers
  mid-service (a wrapper firing DURING window service would re-enter — the
  green-calls push is queue+atomics only, never emb JS → safe).
- Worker blocks inside a handler-invoked callback doing an RPC round-trip:
  service contexts are alive (pump running / detached armed / window
  re-entrant); GreenWindowPassGuard defers persist pass entry WITHOUT the
  mutator lock (Batch-3 machinery unchanged).
- Lock order additions: g_emb_green_calls_mtx is a LEAF (settled_mtx
  discipline :1416-1422 — never across a V8 call, uv_async_send, or another
  lock). Service_mtx chain unchanged. Green-calls push never takes
  mutator lock (hazard 3).
- Handler/instance tables are worker-local thread_local (hazard 4); cross
  worker access never happens (ids cross, objects don't).
- Settle-capture ordering: capture-drop runs BEFORE the microtask queue
  dies (same window as bridge drops :6181-6202) — no delivery into a dead
  queue (UAF class avoided by construction).

## 5. Hazards (inherited 1-13 from the mapping report govern; new ones:)
- H14: green function args are uncloneable — they now take the handler
  marker path; ALL other uncloneables keep the honest throw.
- H15: emb listeners outlive handlers by design (dead-id drops are safe;
  leak-until-close documented; hardening unsubscribes).
- H16: instance registry + method-slot tables are process/worker-lifetime
  leaks — bounded by instance count; hardening adds one-way release.
- H17: duck-type .on heuristic can misclassify (R1) — plain data objects
  without .on keep clone semantics; documented escape: hardening
  class-registry detection.
- H18: getters/values on instances unsupported v1 (R6) — method surface
  only; proxy.statusCode-class reads return undefined until hardening.
- H19: synchronous callback-result requirement is a hard impossibility
  across threads (§2.6) — documented; await is the supported shape.

## 6. Gates & verification matrix (per batch)
- Each batch: ONE build (ninja -j20, tee /tmp/build_b5x.log, verify LINK
  node); new gate standalone 5x; acceptance suite (16 harnesses after B5b; B5c ports
  the proxy harness → it must pass WITHOUT hatch); RPC gate w/ hatch
  failures=0; p0 RESOLVED; MSG_CHANNEL x2; SAB; h_conduit_spawn;
  fa_trivial; interference; worker-drive; conduit-require; promise gate.
- B5c STATUS: SHIPPED — coordinator gate 10/10 consecutive failures=0;
  acceptance ALL_GREEN 16/16 rc=0; regressions no-hatch 10/10 + hatch 3/3
  (p0 RESOLVED); 0 traces; g_emb_rpc_green_calls 0 hits.
- Batch 6: FULL suite with NO hatch anywhere (GT_FORCE_GREEN_REQUIRE unset
  and unread); proxy harness on green path = liveness acceptance.
- Batch 6 STATUS: SHIPPED — full suite green with NO hatch anywhere
  (acceptance 17/17 ALL_GREEN rc=0; 14 standalone gates env-free incl.
  p0 RESOLVED; proxy 5/5; h_conduit_spawn 10/10); hatch grep → 0;
  coordinator-verified (logs /tmp/b6_coord_*).

- B5a STATUS: SHIPPED — gate standalone 5/5 failures=0 (subagent) +
  3/3 (coordinator re-run); acceptance 15/15 ALL_GREEN rc=0; regressions
  all green (RPC gate w/ hatch, p0 RESOLVED, MSG x2, SAB, h_conduit_spawn,
  fa_trivial, interference, worker-drive, conduit-require, promise).

- B5b STATUS: SHIPPED — gate standalone 5/5 failures=0 (subagent) + 1/1
  (coordinator re-run); acceptance 16/16 ALL_GREEN rc=0; regressions all
  green (RPC gate w/ hatch, promise gate w/ hatch, p0 RESOLVED, MSG x2,
  SAB, h_conduit_spawn, fa_trivial, interference, worker-drive,
  conduit-require, object-bridge).

- B5d STATUS: SHIPPED — gt_green_hardening.js added (acceptance 17 harnesses); hardening gate 5x + proxy 5x + full regression matrix green on the committed binary (coordinator-verified; logs /tmp/b5d_coord_*).

## 7. Risks
- R1 duck-type misclassification → documented; hardening class-registry.
- R2 handler reentrancy (callback RPCs into the same body) → existing
  service contexts + window guard cover; T6-style tests exercise it.
- R3 event-storm memory (no auto-pause v1) → bounded by production rate;
  harness drives explicit pause/resume; hardening high-water.
- R4 registry/slot leaks → bounded; hardening one-way release +
  FinalizationRegistry.
- R5 cross-worker proxy identity confusion → unsupported; documented.
- R6 getter surface gaps → v1 methods only; hardening phase.
- R7 flip regression on non-harness live bodies → B5c criteria + no-hatch
  suite are the gate; §8 endgame removes the emb path entirely.
- R8 serialize_error honesty → synthetic Error delivery, never silent drop.
- R9 (B5d — RESOLVED by the as-built block above) residual dangling-gt wake window: a kHandler publish while the drive
  is ACTIVE but after a sibling body settled can wake a freed affinity.gt (B5b
  fixed the instance-notification class); needs gt-lifetime/generation
  stamping. Not exercised by the suite.
- R10 (B5d — RESOLVED; root cause turned out to be the JS-level task_queues.js async-stack imbalance) pump tick drain calls process._tickCallback with a raw
  Function::Call; reachable throw sources are internally guarded
  (probe-verified), but add a deterministic HasException/ClearException
  guard for isolate hygiene.

## 8. Status checklist
- [x] P0 mapping report (ses_dbcd1e61bffeLmHh4ZJ6o75hPt, HEAD 81e438155ba)
      — anchors embedded in §1 above (the report is superseded by this doc).
- [x] USER APPROVED — design accepted ('yes do it'); B5a delegated.
- [x] B5a shipped + verified + committed (§3 as-built block; §6 STATUS).
- [x] B5b shipped + verified + committed (§3 as-built block; §6 STATUS; R9/R10 → B5d).
- [x] B5c shipped + verified + committed (proxy harness on green path; per-owner inbox + bounded RPC recheck).
- [x] B5d shipped + verified + committed (R9/R10 closed; task_queues.js async-stack balance fix; one-way unsubscribes; close hook; acceptance 17 harnesses).
- [x] Batch 6 flip: hatch removed; no-hatch suite green; committed (THE FLIP —
      require()-ing async bodies green by default; SetupAndRunAsyncBody kept for
      serial mode; legacy bridge = §8 endgame; h_conduit_spawn pre-existing
      low-rate H2/H3 flake documented as residual).
- [x] §8 endgame: SHIPPED — sync path deleted, legacy bridge deleted, RPC is the single require path (see endgame block above; user chose B "remove syncSpawn").


## Chores (post-flip) — SHIPPED

- **isConduitOptions trap**: `!Array.isArray(o)` guard (lib/green_threads.js) — trailing arrays stay POSITIONAL (one-shot spawn); object tails are conduit handles. New gate `gt_spawn_arg_shape.js` + acceptance line → 18 harnesses. Call-site survey: no existing trailing-array spawn calls anywhere → zero behavior change for existing sites.
- **spawnAll hollowing**: root cause JS-side, not native — `greenBody` auto-parks every body as async, so each native row is a caller Promise the wrapper never unwrapped (await yielded `[Promise]` → hollow `[{}]`). Fix: `spawnAll(...).then((rows) => Promise.all(rows))`; JSDoc updated. `test-green-threads-spawnall-n2.js` now green (was RED at HEAD); a rejected row rejects the outer; a never-settling body leaves the outer pending (documented).
- **Teardown rc=139**: root cause deeper than the wrapper cache — FIVE process-lifetime statics holding V8 handles ran `Global::~Global` under `__cxa_finalize` after `V8::Dispose` on main-returns paths (.ips frame: NodeSpace::Release ← exit). All five converted to the leaked-pointer idiom (storage pointer + reference; every use site unchanged; matches EmbRpcObjectRegistry idiom + H15/H16 doctrine): EmbRpcHandlerWrapperCache map, g_emb_rpc_invoke/require/construct_fn envelope helpers, g_green_emb_loader_p/ctx_p, g_worker_ctx_by_iso. Repro rc=139 3/3 pre-fix → rc=0 5/5 post-fix (wrapper-only intermediate build still 139 3/3 — the helpers were co-culprits).
- **Verified (coordinator-independent)**: acceptance ALL_GREEN 18/18 rc=0; 14 standalone gates + p0 RESOLVED env-free; proxy 5/5; h_conduit_spawn green (flake did not reproduce); spawnall-n2 rc=0; concurrency test red = documented pre-existing BigInt/object-rejection residual (bisected; untouched path); no zombies.
- **Remaining (pre-existing, documented)**: green bodies returning BigInt reject with `{}` (one-shot g.spawn path; keeps test-green-threads-concurrency.js red before AND after chores) — future cycle. Second-drive settled-slot wedge; h_conduit_spawn H2/H3 low-rate flake (~2/14). §8 endgame fork awaiting the user decision.

## Cleanup campaign — items 1-2: settle-boundary fidelity + free-var lift — SHIPPED

- **Error->{} root cause**: the one-shot RunTasks copy site lacked the faithful-Error recon the persist path already had; the structural cross-isolate copy drops an Error's non-enumerable name/message.
- **Fix 1 (settle recon)**: the RunTasks one-shot copy site reads the rejected state + Error name/message ON THE BODY'S OWN GREEN ISOLATE/CONTEXT (heuristic identical to the persist settle capture) and rebuilds via ReconstructError on the embedding isolate; non-Error rejections (plain objects, arrays, strings, primitives) keep crossing structurally verbatim; a stalled drive leaves the caller promise pending (documented "valid, unsettled" outcome). Limitation documented in-code: recon carries name+message only — a cross-isolate stack is never fabricated, and own enumerable props of a thrown Error do not cross.
- **Fix 2 (recursive lift, depth-gated)**: CaptureGreenClosureValues now yields (name, value, depth); LiftCapturedValues walks a captured function's OWN closure chain ONE level from depth-0 (the body's own frame), with a `[native code]` guard and TryCatch silent-skip on failed re-parse. Heals `ReferenceError: fib is not defined` inside green bodies without dragging Node internal module frames into the lift (deeper walk would install broken half-resolved globals).
- **Fix 3 (node -e global-scope lift)**: `-e`/`--eval` top-level decls are globalThis properties (invisible to the closure walk); a cached global-name enumeration + whole-token `mentions_identifier` scan lifts every mentioned embedding global through the same handler, fail-closed against pre-installed green globals (shell/RPC stay authoritative). No green-scope re-entry at this site — re-entering RelocateFunction's scopes SIGSEGVs Isolate::Enter under execution-state arming (bisected; documented).
- **Fix 4 (per-body binding shell)**: InstallGreenBindingShell extracted and called for EVERY per-body async context, not just the shared green context — async bodies run in their own realm, so the shared-context-only shell left a body's `g` free variable unresolvable (heals the closure-test scenario).
- **Gate**: tests/green-threads-conduit/gt_settle_fidelity.js (T1–T5: Error/TypeError/RangeError recon, plain-object + string rejection faithfulness, resolve values incl. BigInt, interleaved no-cross-contamination; 20s watchdog, NO hatch) wired into conduit_acceptance.sh -> 19 harnesses.
- **Targets**: test-green-threads-concurrency.js rc=1 -> rc=0 (the `{}` unhandled rejection WAS the Error bug); test-green-threads-closure.js rc=1 -> rc=0 (bonus heal, same root-cause family).
- **RETRACTED**: the chores-block residual "green bodies returning BigInt reject with `{}`" was a PROBE ARTIFACT — the probe's own success-path JSON.stringify threw on BigInt and its try/catch mislabeled it. BigInt values cross fine, in order and after rejections, with no contamination (/tmp/e5_after_plain.js).
- **Free-var lift (item 2) HEALED by fixes 2-4**: /tmp/freevar_probe.js I1 typeof NN -> "number", I2 return NN -> 9, I3 CFG.a -> 1, I4 concat -> "9:1", I5 -> 42 — all OK on the final binary.
- **Verified (coordinator-independent)**: settle gate 5/5 GT_SETTLE_FIDELITY_OK failures=0; acceptance ALL_GREEN 19/19 rc=0; proxy 5/5 GT_PARALLEL_PROXY_OK failures=0; hardening GT_GREEN_HARDENING_OK failures=0; p0 RESOLVED (plain + GT_M2_FORCE_GC hatch); no-hatch standalone x10 all OK markers (h_conduit_spawn first-try); hatch x3 OK; concurrency rc=0; closure rc=0; freevar probe I1-I5 OK. Pre-commit comment hygiene (duplicated fail-closed comment block; stale "skips function-bearing" wording in InstallGreenBindingShell) fixed, then ONE incremental rebuild: LINK node, 0 errors; gate + concurrency re-smoked green on the final binary.
- **Remaining risks (documented)**: two-level helper chains break at the inner helper (one-level lift, in-code note); functions whose source cannot re-parse stay silently uninstalled (shell fallback or genuine ReferenceError); Error own-enumerable props do not cross the recon.

## Cleanup campaign — item 3: h_conduit_spawn lost-wake hang cure — SHIPPED

- **Reproduction (pre-fix, original unmodified gate):** natural sequential 1/16 hang (rc=124 @60s stalled at '-- H2 forced-backpressure (arm test) --'); stress 8-par+4-hog 3/40, 6/80, 5/96 (7.5% class, stalled after '-- H4 abort --'). lldb blocked in this env (attach denied, debugserver denied, sample hangs) → forensics via temporary env-gated GT_TRACE_PERSIST=1 stderr traces (W-OPEN/W-OPEN-DRAIN; fully removed before finish, grep → 0) + stress A/B. Hang signature captured at /tmp/stresstrace_HANG_r9_p1.out:215-234.
- **Root cause — two distinct strand mechanisms:**
  1. **H4-class (registration-after-scan):** the greenConduitBody wrapper (lib/green_threads.js:154-171) suspends on `await Promise.resolve()` during prime → the set is published with an empty pending_inbound → a pass scans (empty) → the checkpoint resumes the body → conn.read() registers on pending_inbound AFTER that pass's scan → pass ends progressed=false → worker parks. The wake that drove the pass (conduit abort arm) was one-shot and consumed; react_pending dedup suppresses re-notify (DrainReactivations cannot run while parked) → the item on the aborted endpoint is never scanned → permanent strand. Traced in all 5 stress hangs.
  2. **H2-class (lost notify):** the platform drops a notify_all to a registered react_cv_ waiter under multi-worker contention (the committed B5c forensics class); the predicate only re-evaluates on wakeup and dedup suppresses re-notify → same permanent strand.
- **Fix (2 files, +57/-1, gate untouched, no commits by worker):**
  * src/green_threads.cc (+33): GreenWakePersistentWorker() = g_persist_wake.store(true, release) ONLY, called after push_back at all three green-side park registrations (GreenStartInboundRead, GreenStartInMsgRecv, GreenStartOutboundWrite). The persistent worker loop consumes the flag at top, re-checks after passes (`progressed || g_persist_wake → continue` = deterministic re-pass scanning the late item), and the park predicate consults the same flag. CRITICAL isolation finding: an earlier iteration also called ReactivateGreenThread(g_persist_wake_gt) — but registration runs ON the worker thread mid-pass, so that reactivation enqueued its own non-blocked wake GT as a bogus runnable task → gt_parallel_proxy `condition_variable timed_wait failed: Invalid argument` aborts (isolation: 0/10 flag-only vs 1/5-3/5 with reactivation vs react_cv-revert 1/5 → Reactivate was the cause, never the bounded wait). Flag-only fixed it while preserving the hang cure.
  * deps/v8/src/execution/green-thread-scheduler.cc (+24/-1): WaitForReactivationWithPred (:502) — unbounded react_cv_.wait → bounded wait_for(50ms) re-check loop (B5c EmbRpcRoundTrip pattern): self-heals a dropped notify within one tick; notify path unchanged; predicate atomics-only; idle re-park = 20Hz poll. Timed waits on platform cvs proven safe under load (same paths as the 1ms window/pump waits).
- **Build:** ninja -C out/Release node -j20 → [20/20] LINK node, 0 errors (/tmp/build_both.log; earlier flag-only isolation build /tmp/build_flagonly.log).
- **Worker verification:** h_conduit_spawn ×14 consecutive rc=0 + SPAWN_CONDUIT_OK (batch #4; batches #1-#3 disclosed 13/14 each with the single rc=1 classified into the documented out-of-scope family — 0 hangs in EVERY batch); acceptance ALL_GREEN 19/19 rc=0; gt_parallel_proxy ×10 with 0 EINVAL; hardening OK failures=0; p0 RESOLVED; settle gate OK failures=0; stress 10×8+4=80 hang=0. Post-fix cumulative 0 hangs across 256 stress + 76+ sequential runs.
- **Coordinator verification (independent, 2282ccd99ae):** preflight + diff forensics (+57/-1 exactly as reported; trace strings grep → 0; binary fresh, ninja no-op; consumer sites :8552/:8575/:8579 confirmed pre-existing); OWN runs — h_conduit_spawn ×14: 14/14 PASS 0 hangs 0 rc=1; acceptance ALL_GREEN 19/19 rc=0 ([ ok ]×19, 0 FAIL); proxy ×5 rc=0 markers with 0 EINVAL lines; hardening rc=0 failures=0 OK; settle rc=0 failures=0 OK; p0 RESOLVED; concurrency rc=0; closure rc=0; zombie-bracket clean before/after every batch.
- **Disclosed residual → queue item 3b:** the pre-existing gate-side rc=1 family (FAIL-H2 writeFalse / FAIL-H4b abort-parked-write, same-ms settle races in gate logic) shifted rate under extreme stress: ~2.5% (1/40) pre-fix → ~10-14% post-fix (the deterministic re-pass resolves writes one pass earlier, shrinking the parked window these races depend on). Sequential runs clean. Independent of the hang cure; NOT weakened (gate untouched). Fix = harden the gate's same-ms assertions or the underlying settle race.
- **Other disclosed notes:** bounded wait adds a 20Hz idle re-poll per parked drive worker (negligible CPU); src/green_conduit_endpoint.cc untouched (traces reverted); fix 2 lives in deps/v8 where the cv wait lives (source-of-truth per AGENTS.md).

## Cleanup campaign — item 4: second-drive settled-slot wedge — SHIPPED

- **Root cause (worker, confirmed via GT_TRACE_WEDGE traces + sample, traces fully removed grep → 0):** round 2's spawnAll runs from a microtask resumption, so the main thread blocks in the drive's worker join while INSIDE `MicrotaskQueue::RunMicrotasks` on the embedding context's queue q. V8's per-queue re-entrancy guard (`ShouldPerfomCheckpoint`, deps/v8/src/execution/microtask-queue.h:46-54, purely per-queue) makes every other checkpoint of q a silent no-op → the settle reaction (handler created in the service ctx, rides q) never runs → the slot never publishes → the worker parks `settled_len=0` → main joins forever. Round 1 works because the tick drain runs while `running=0`. Repro: /tmp/r9_min.js ROUND 2 wedge; /tmp/r9_variants.js MODE=sync (already-resolved promise, no timer) wedges identically; require path clean in both rounds (/tmp/r9_loader_probe.js) → wedge = second drive + awaited-promise bridge, not the loader.
- **Fix (src/green_threads.cc, +152/-5, uncommitted-by-worker):** dedicated hidden bridge Context + private kExplicit MicrotaskQueue for one-shot settle reactions only (persist keeps the service ctx). V8 enqueues reaction jobs on the HANDLER's context queue, so handlers created in the hidden ctx pin jobs to the private queue — drained by the pump iteration + the drive-end main-thread drain while main is blocked inside RunMicrotasks on q. Queue attached at context creation via Context::New's microtask_queue param (bootstrapper.cc:7108 internal set_microtask_queue, no entered-context guard); the public Context::SetMicrotaskQueue's ApiCheck(EnteredContextCount==0) is unsatisfiable on ANY thread touching emb during a drive (the pump shares emb's shared HandleScopeImplementer with main; emb isn't green_thread_mode so there's no per-thread impl routing — two FATALs proved this; creation relocated accordingly). Generation gate: slot->drive_gen vs g_emb_rpc_drive_gen (bumped before the active flip); stale-path publish frees the slot at source — no use-after-free for post-drive-end reactions. Drains: pump-thread bridge-queue drain each iteration; drive-end main-thread drain after the settled-queue drain (reads after pump.join(), happens-before). One-shot attaches happen only on the pump thread — no cross-thread Persistent reads.
- **New regression gate (coordinator, bfcea6c3eee):** tests/green-threads-conduit/gt_second_drive.js — T1 five consecutive one-shot drives with two bridged delayed RPCs per body + a microtask canary right before round 2's drive (the exact resumption context that triggered the wedge); T2 sync-resolved RPC rounds (the variant that wedged identically pre-fix); T3 throw-then-clean-drive (rejected slot must not strand the next drive's settle hand-off); T4 two-body multi-slot drive after a single-body drive. No hatch, 15s watchdog. Wired as harness 20 (settle:second-drive) → acceptance 20 harnesses. Coordinator fixed a gate bug pre-commit: T3's rejection surfaces at the spawnAll await itself (spawnAll resolves via its own Promise.all) — both awaits now inside the try.
- **Worker verification (as reported):** r9_min ×10 10/10 rc=0; h_conduit_spawn ×5 5/5 SPAWN_CONDUIT_OK; gt_parallel_proxy ×5 0 EINVAL; hardening + settle + p0 rc=0; concurrency + closure rc=0; acceptance ALL_GREEN rc=0 (19 harnesses at the time); r9_variants MODE=sync/timer/nobridge rc=0 ALL_ROUNDS_DONE; final build [9/9] LINK node 0 errors; all GT_TRACE_WEDGE instrumentation removed (grep GT_TW/GTTraceWedgeOn/FnGtwCanary/canary → 0).
- **Coordinator verification (independent, bfcea6c3eee):** preflight (single file +152/-5 as reported, trace grep → 0, binary fresh via ninja no-op, binary 17:00:02 > source 16:59:49, no builds/zombies); OWN matrix — r9_min ×10: 10/10 rc=0 ALL_ROUNDS_DONE; r9_variants sync/timer/nobridge: rc=0 ALL_ROUNDS_DONE; gt_second_drive.js rc=0 GT_SECOND_DRIVE_OK failures=0; acceptance ALL_GREEN rc=0 ok=20 fail=0 (second-drive wired); proxy ×5: 5/5 GT_PARALLEL_PROXY_OK failures=0, 0 EINVAL lines; hardening rc=0 GT_GREEN_HARDENING_OK failures=0; settle rc=0 GT_SETTLE_FIDELITY_OK failures=0; p0 RESOLVED; h_conduit_spawn ×5: 5/5 SPAWN_CONDUIT_OK; concurrency rc=0; closure rc=0; zombie-bracket clean.
- **Flagged for item 5 (hygiene sweep), NOT touched by the worker:** deps/v8 carries committed pre-existing debug residue — `GT_DEBUG_ENTCTX` getenv hooks at api.cc:905/940/968/7171-7173, `[SETMQ-LEAKED]` backtrace printing near Context::SetMicrotaskQueue (api.cc ~:7158-7215), `[DBGE]`/`[CTX-ENTER]` traces in api-inl.h (api.h is clean). deps/v8 git-clean at verification time.
- **Disclosed:** item 3b (gate-side rc=1 family under extreme stress) NOT chased — separate queue item, distinct root cause (worker confirmed no shared evidence).

## Cleanup campaign — item 3b: capacity-gated outbound resolve (rc=1 family cure) — SHIPPED

- **TRUE root cause (worker, coordinator-corroborated):** the item-3 hang fix's flag-only self-wake at GreenStartOutboundWrite invalidated the pending_outbound resolve block's precondition ("armed off the res drain event = capacity free"). Registration self-wakes run passes with no capacity information; the unconditional resolve let bodies blur through the entire outbound stream, dropping the forced-backpressure floor → caller promise settled before abort('boom') landed → FAIL-H4b (all 15 pre-fix rc=1; FAIL-H2 writeFalse co-occurred 4/21 as the same-family timing distortion). The worker also found its own harness bug (stale $o in the stress copy line) and disbanded a phantom "OK-yet-rc1" class.
- **Fix (+136/−27, 3 files, gate untouched):** outbound drain generation. src/green_conduit_endpoint.cc/.h: g_out_drain_gen monotonic atomic; ConduitOutboundDrainGen/ConduitNoteOutboundDrain; ConduitEndpointClosedOrGone (terminal peek via LookupEndpoint); GreenStartOutboundWrite(iso, id, parked_drain_gen). FnConduitWrite snapshots the gen UNDER out_mtx in the same critical section as the park decision (no missed-capacity interleaving — drain sequence __conduit_drain → set_paused(false) → __drive_rearm takes out_mtx for the first two). src/green_threads.cc: GreenOutboundWork.parked_drain_gen; PersistentDriveSetPass outbound block (~:8334-8395) resolves ONLY on abort (reject, precedence) / closed-or-gone (terminal resolve — body's next write observes SetFalse and unwinds, the pre-gating behavior for that state) / cur_gen > parked_drain_gen (real drain); else the write is KEPT parked (re-queued, resolver stays alive, no progress counted → worker parks instead of hot-looping; hang-safe via g_persist_wake + bounded react_cv recheck). ConduitNoteOutboundDrain called EXACTLY ONCE — native __drive_rearm (:10050; product drainRelay lib/green_threads.js:538/:162/:687 + ph4 manual stand-in all route through it). Feed/abort/close arms + __conduit_drain deliberately do NOT note (a drain call is capacity consumption/observation — ph4 phase (a) proves a parked write must stay parked across one; an abort rejects at the pass).
- **Isolation facts:** ReactivateGreenThread from inside the worker's own pass = EINVAL class (0/10 flag-only vs 1/5–3/5 with reactivation) — unchanged by this fix. Build: /tmp/build_rc1.log [10/10] LINK node 0 errors.
- **Worker verification:** pre-fix 15/160 rc=1 (0 hangs) → post-fix 0/160 stress (2×80) + diag BAD 25/160 → 0/160 (all REJECTED msg="boom" inst=true); h_conduit ×14 14/14; acceptance 20/20; ph4 ×3 delivered=40 steps=7-8; proxy ×5 0 EINVAL; hardening/settle/second-drive OK; p0 RESOLVED; concurrency+closure rc=0.
- **Coordinator verification (independent, 4e6220bb71e):** preflight exact match (3 files +136/−27, trace greps → 0, binary 17:16:44 > sources, ninja no-op, no builds/zombies); full diff review (hunks coherent, comments accurate); note-site grep = exactly 1 (:10050). OWN runs: stress2 10×8+4 → 80/80 ok rc1=0 hang=0; h4b_diag 8×20×4 → 154 ok + 0 BAD + 0 other-status; h_conduit ×14 → 14/14; acceptance ALL_GREEN 20/20 rc=0; proxy ×5 5/5 0 EINVAL; p0 RESOLVED sinkLen:1200000; concurrency rc=0; closure rc=0; no zombies after batches.
- **DISCLOSED — new item 3c filed:** during the coordinator's diag verification a rare extreme-load FATAL surfaced: 2 of 18 processes crashed (~2/~630 trials ≈ 0.3–0.4%; worker's 160/160 batch clean): `Fatal error: Invoke in DisallowJavascriptExecutionScope` at PersistentDriveSetPass → MicrotaskQueue::PerformCheckpoint (:8398, per-body kExplicit queue, green isolate) → RunMicrotasks → Invoke (execution.cc:363-364). V8's javascript_execution_assert is PER-ISOLATE (assert-scope.h:81); setter candidates: VisitStack (isolate.cc:1443) / ReportStackOverflow (isolate.cc:2245). Class documented at src/green_threads.cc:7013 (isolate-level invoke permission; one-shot path serializes bodies under GreenThreadCowSharedWriterScope). Both crashes at trials 14–16 of 20. Logs /tmp/h4b_vv1/p8.out + /tmp/h4b_vv2/p6.out; repro `zsh /tmp/h4b_diag_run.sh 8 20 4 <tag>`. The gen-gate adds no new JS-invoke paths → plausible timing perturbation of a pre-existing race, causation unproven — A/B vs bfcea6c3eee is the crash worker's first step. Sequential gates + acceptance fully clean; extreme-load only.

## Cleanup campaign — item 3c: DisallowJS-scope FATAL cure (foreground-drain gate) — SHIPPED

- **Root cause (symbolicated ring-buffer forensics, /tmp/crash_notes.md:100-150):** main-thread `Heap::CollectGarbage` (deps/v8/src/heap/heap.cc:1628 — `DisallowJavascriptExecutionScope` for the whole GC, taken WITHOUT `g_green_mutator_lock`) ran on a green isolate while a persistent-drive worker checkpointed JS on the same isolate (ring seq=452 DIS-open MAIN → seq=453 CKPT-probe WORKER allowed=0 → FATAL at PerformCheckpoint green_threads.cc:8398 → execution.cc:363-364; the assert flag is PER-ISOLATE, assert-scope.h:81). Main-thread green-isolate work inventory: GC ×3, FinalizeSingleUnoptimizedCompilationJob ×122, CaptureSimpleStackTrace ×49, NoSideEffectsToString ×34 — all lockless vs the worker pass. lldb blocked in env; forensics via env-gated GT_TRACE_CRASH ring buffer (fully removed, greps → 0 across src + deps/v8/src incl. helper names).
- **Fix (+101/-0, 2 files, no test weakened):** `GreenForegroundDrainGate(isolate)` / `GreenForegroundDrainUnlock(state)` (src/green_threads.cc, node:: scope): non-green → ungated(1); thread already owns the lock (g_tls_green_mutator_held, tracked by ScopeMut) → ungated(1), no re-entrant try_lock (UB); green + lock free → try_lock → proceed(2) + RAII unlock (drain fully serialized vs worker); green + pass holds lock → defer(0). `PerIsolatePlatformData::FlushForegroundTasksInternal` (src/node_platform.cc) gated with RAII BEFORE `foreground_delayed_tasks_.PopAll()` → deferred tasks stay queued, retried at the next lock-free flush (no task loss; verified from source). Main never blocks on the lock — it is the sole RPC servicer and a pass blocks awaiting RPC service (deadlock-free by construction). No-starvation backstop: the synchronous allocation-failure GC on the allocating worker runs under the lock.
- **Design questions answered from source:** (1) coverage — `PersistentDriveSetPass` takes `ScopeMut(&g_green_mutator_lock)` unconditionally per parked-body iteration (:7988, same function as the :8398 checkpoint) in ALL isolate modes; prime :8944 likewise; the gate's green check covers g_green_isolate + g_worker_isolates membership. Residual (documented, for item 5): the lockless serial async drive (:6219, per_worker_isolates default-ON path) is a theoretical sibling window — never observed in any crash data. (2) defer semantics — return false happens before PopAll; V8 retries at the next flush.
- **Verification (clean trace-free binary; worker full matrix + coordinator independent):** diag ×3 worker 480/480 + fixb series 480/480 + coordinator batch 160 trials — DisallowJS Fatal 0 everywhere (pre-fix ~2/18 procs, trials 14-16 pattern); stress2 80/80 rc1=0 hang=0; h_conduit ×14 + ×5; acceptance ALL_GREEN 20/20; proxy 5/5 + 2/2 0 EINVAL; hardening/settle/second-drive failures=0; p0 RESOLVED; concurrency + closure rc=0; nm gate symbols present; binary fresh; no zombies.
- **DISCLOSED (→ CEO.md item 3d):** the coordinator's own verification diag batch crashed 1 of 8 procs (p7, after 17 clean trials) with a DIFFERENT first-occurrence signature: main-thread V8_Fatal `Check failed: 0 <= value.` in Factory::InitializeMap during `Runtime_DefineClass` (Map::CopyDropDescriptors → RawCopy → NewMap). No `class` in lib/green_threads.js or the harness → lazily-evaluated Node-internal JS; 0 DisallowJS crashes in the same batch (the 3c cure holds). A/B causation (revert the 2 fix files vs gate) + check-site identification = the 3d triage worker's first steps. Evidence: /tmp/h4b_vv3c/p7.out.

## Cleanup campaign — item 3d: class-definition UAF FATAL cure (prime-window GC-free window) — SHIPPED

- **Root cause (proven; worker ses_db731b9afffe5JCj9r5qgOnGBc, /tmp/crash3d_notes.md 21KB):** a concurrent platform `ScavengerJobTask` background worker scanned/evacuated the green per-worker heap while the main-thread prime allocated fresh class maps — Node-internal `Timeout`/`Immediate` classes re-parsed every trial via the item 1-2 recursive closure lift, hitting `Runtime_DefineClass` on the green isolate. Prime ran without an AlwaysAllocate GC-free window (drive pass arms it at :7993; prime did not) and the CoW suspension barrier does not bail for async conduit bodies (no active CoW view) → scavenge freed/relocated the fresh prototype/constructor maps → stale map pointers (UAF; BAD dump `type=60484 size=0 iop=-209` + garbage metamap) → `CHECK_LE(0, inobject_properties)` at deps/v8/src/objects/map-inl.h:461 via Factory::InitializeMap ← Map::CopyDropDescriptors ← Runtime_DefineClass. Sibling signature `young_gc_during_full_gc_sweeping_` (GreenGCPause's IncrementalMarking::Stop() never closes the GCTracer cycle) = same root gap: per-body green execution lacks full GC suppression.
- **Fix (+15/-0, src/green_threads.cc, PersistDrive):** `GreenEnterAlwaysAllocation` over ALL `gc_isos` (shared g_green_isolate + every g_worker_isolate — both isolate modes) for the whole prime loop, inside the existing `ScopeMut(&g_green_mutator_lock)` block, released after the dispatch loop (mirrors the drive-pass pattern). Heap grows instead of collecting during prime → no concurrent GC can reclaim/relocate fresh maps; incremental marking suppressed → GreenGCPause's Stop() stays a no-op (sibling signature fixed by the same window). No new locks; release restores GC while bodies are parked.
- **Decisive A/B (worker, heavy config 8×150×4 = 1200 trials, identical config):** WITH fix (head3d6): 0 crashes, 1200/1200 ok all-complete, 0 scavenges inside any of the 1200 prime ENTER/EXIT windows (direct suppression proof; 90 background scavenges all outside windows). WITHOUT fix (head3d5): 8/8 procs crashed the sibling signature, 636 ok (~80 trials/proc before timeout), 0 item-3d that round.
- **Coordinator independent verification (clean patched binary, /tmp/build_3d.log LINK node 0 errors):** heavy batch vv3d (8×150×4) → 1200/1200 ok, 8/8 DONE, 0 crashes across ALL FOUR signatures (`Check failed: 0 <= value`, `young_gc_during_full_gc_sweeping`, `DisallowJavascriptExecution`, any `Fatal error`), 0 BAD (/tmp/h4b_vv3d, /tmp/diag_vv3d.log); stress2 ×2 → 80/80 + 79/80 (/tmp/rc1_vv3ds, /tmp/rc1_vv3dt); h_conduit sequential ×5 → 5/5; acceptance ALL_GREEN 20/20 rc=0 (/tmp/acc_vv3d.log); proxy ×2 → 2/2 0 EINVAL; hardening/settle/second-drive rc=0 failures=0; p0 RESOLVED; concurrency + closure rc=0; GT_TRACE3D greps → 0; no zombies.
- **DISCLOSED residual (→ item 5):** 1 of 160 extreme-stress calls failed the gate's `regression()` spawn-arg-boundary check with a clean FAIL verdict (no crash). Mechanism: the check's drain loop is a busy-spin with NO yield (5000 synchronous iterations), so under 8-par+4-hog load the green worker's writes can land after the spin ends (`delivered < 4`). Sequential clean; pre-3d stress history 0/~400; rate 1/160 post-fix — one occurrence cannot separate a residual ~0.6% gate flake from GC-pacing perturbation. Hardening queued under item 5: add an event-loop yield inside the guard loop (strengthens the check; does not weaken any assertion).
- **Artifacts:** /tmp/crash3d_notes.md (21KB full log), /tmp/item3d_fix_only.patch (2KB, applied+committed), /tmp/item3d_all_changes.patch (10.8KB, fix+traces reference), /tmp/h4b_vv3d + /tmp/h4b_head3d2..6 (evidence dirs), /tmp/h4b_vv3c/p7.out (original 3d crash evidence).

## Cleanup campaign — item 5: hygiene sweep + final matrix — SHIPPED

- **Residue removal (deps/v8/src, 17 files, pure deletions):** GT_DEBUG_ENTCTX (api.cc Enter/Exit + SetMicrotaskQueue ×2; api.h Save/Restore/LeaveContext; api-inl.h EnterContext ×3), [WSI]/[PCTJ] (isolate.cc/objects.cc), GT_DEBUG_BIND (api.cc/compiler.cc/factory.cc), GT_ENTER_DEBUG (isolate.cc ×2), GT_GT_DEBUG/dbg_phase/GT_PHASE + [FATAL] dump block (lookup.cc — GT_PHASE set nowhere = dead; PushStackTraceAndDie kept), GT_HEAP_DIAG family (compiler.cc ×3, green-thread-cow.cc ×2, heap-ref-table.cc, tiering-manager.cc, linear-allocation-area.h GT_GT_DUMP ×3), GT_GC_DIAG (mark-compact.cc, marking-visitor-inl.h, shared-function-info-inl.h), GT_DEBUG_PI (js-function.cc ×4), GT_CRASH_DEBUG (green-thread-execution.cc, green-thread-scheduler.cc ×2), GT_COW_DEBUG (green-thread-execution.cc), GT_DEBUG/GTANCHOR (frames.cc ×2), [SETMQ-LEAKED]/[DBGE]/[CTX-ENTER] (api.cc/api-inl.h). ALL residue greps → 0 across deps/v8/src + src + lib.
- **Kept with reasons:** GreenThreadDiag (V8_GREEN_THREADS_DEBUG — self-documented "permanent, zero-cost-until-set diagnostic subsystem", green-thread-cow.cc:120/144); GT_NO_WORKER_ISOLATE_REUSE (green_threads.cc:4416) + GT_M2_WARMUP (:9516) functional A/B knobs; PrintGreenThreadConfig (node.cc:1587+ documented build/flag regression catcher); sandbox LD_BIND_NOW/GLIBC_TUNABLES + isolate.cc stdlib.h + SetMicrotaskQueue ApiCheck(EnteredContextCount==0) = upstream V8 / functional mechanism (item-4 wedge cure depends on the ApiCheck contract), not fork residue.
- **sfi-inl.h −261:** deleted the ungated [GT-STK] native-backtrace block that executed on EVERY GetActiveBytecodeArray call (real perf cost) + GtCaptureNativeBacktrace/g_gt_bt infra + dead includes (frames.h/dlfcn.h/unwind.h); GetActiveBytecodeArray functional logic intact. Dead includes (api.h cstdio/cstdlib/execinfo.h, api-inl.h execinfo/cstring/cstdlib), dangling #if/#endif wrappers (frames.cc, heap-ref-table.cc, cow.cc ×2), dead GtTypeName helper removed. TODO/FIXME/HACK/XXX sweep → 0; GreenEmbReact/pending_emb/syncSpawn/hatch → 0; __drive_persist/GreenBridgeRequire KEPT (live public API — removal would be behavioral).
- **Gate hardening (h_conduit_spawn.js, +18/−6 the only insertions in the diff):** H1 (delivered<8) and regression() (delivered<4) drain loops now `await tick()` inside the guard when the bound is not yet reached — same guard bound (5000), SAME final assertions, rationale comments added. Deviation disclosed: H1 hardened beyond the literal regression() scope because stress2 run2 exposed the identical artifact there (79/80; delivered<8 under 12-proc saturation while written===8 passed). Test-only; no product code touched.
- **:6219 verdict — GUARDED (no change):** per_worker_isolates partitions the group BY ISOLATE (:6123-6128) → one mutator per worker isolate; run_partition arms GreenPartitionGCPause AlwaysAllocate (:6152) for the whole drive (doc :6061-6073 names the torn-Map Scavenger race); worker isolates get own AlwaysAllocate at creation (:4492) + reuse re-arm (:4452); GreenGCPause halts marking drive-wide (:6102); GreenForegroundDrainGate (:9097) covers all g_worker_isolates — lockless proceed is benign because AlwaysAllocate suppresses collection (3d-proven). Evidence: /tmp/hygiene_notes.md.
- **Build:** ninja -C out/Release node -j20 → [1060/1060] LINK node, POSTBUILDS; error: → 0 (/tmp/build_hygiene.log).
- **Worker matrix:** acceptance ALL_GREEN 20/20 rc=0; heavy 8×150×4 → 1200/1200 ok 0 BAD 0 Fatal; stress2 run1 79/80 (r4_p3 rc=124 hung in H2 — one-off transient, 48/48 targeted repro clean, max 1s; gate loop only, no conduit C++ touched), run2 79/80 (H1 sampling artifact → hardened), run3 80/80 hang=0; h_conduit ×5 5/5; proxy ×2 0 EINVAL; hardening/settle/second_drive failures=0; p0 RESOLVED sinkLen:1200000; concurrency+closure rc=0.
- **Coordinator independent verification (own runs on the committed binary):** preflight exact (20 files +18/−869; residue greps → 0 incl. GT-STK/GtCaptureNativeBacktrace; ninja no-op = binary fresh); full-diff review (18 insertions = gate hardening only; V8 side pure deletion; sfi-inl GetActiveBytecodeArray intact ×2; GreenThreadDiag self-documented permanent); acceptance ALL_GREEN 20/20 rc=0 (/tmp/vv5_acc.log); h_conduit ×5 5/5; proxy ×2 2/2 0 EINVAL; hardening/settle/second-drive rc=0 failures=0; p0 RESOLVED; concurrency + closure rc=0; heavy 8×150×4 → 1200/1200 ok 8/8 DONE 0 Fatal 0 BAD (/tmp/h4b_vv5h, /tmp/diag_vv5h.log); stress2 → 80/80 hang=0 other=0 (/tmp/rc1_vv5s); zombies 0.
- **Process note:** an early scripted-removal bug wrongly touched 12 files; worker git-restored and redone with asserts — final diff verified clean (coordinator confirmed via numstat + insertion review).

## Cleanup campaign — item 6: DX polish — SHIPPED (+ item 7 filed from P4)

- **lib/green_threads.js (behavior-preserving; +docs/messages only):** header execution-model rewrite; spawn doc rewrite (gtRead leak mention removed); new gotContext(v) message helper (null/array-length/typeof); `.entries()` loop headers in the three drive loops (index-in-message only, same iteration); ~27 guard messages upgraded with operation+value context (e.g. `spawnAll(5)` → "tasks must be an array of [fn, ...args], got number"; `conduitDrive([[fn]])` → "task 0: ... got an array of 1"); JSDoc on spawnDrive/conduit/conduitDrive/makeMessagePort/close_conduit_endpoint/threadId; stale plan-file refs replaced; TEMP-probe wording → permanent-gate. Coordinator diff-proof: 15 non-comment non-throw changed lines = gotContext (5) + 3 loop headers + 4 message-continuation strings; MECH grep (postMessage/Entangle/MessagePort/__drive/__conduit/.then/await) → comment-only matches; binary ninja-no-op.
- **examples/green_threads_starter.js (NEW):** 3 acts (require-RPC via conduit spawn, MessagePort messaging, conduit backpressure with fast-consumer shape), watchdog + crash guard, STARTER_OK rc=0 (coordinator-run).
- **Pre-existing broken examples fixed (example-level only, no mechanics):** gt_partial_stream_example.js (phantom consume()/wrap_conduit_endpoint → real __wrap_conduit_endpoint read-loop); green_threads.js (Promise-as-array + `process` in green body); green_threads_timing.js (nonexistent os.hardwareConcurrency, performance in body, Promise-as-array); green_threads_http.js (Promise leaked as response body; module-scope refs → self-contained body + main-loop I/O). Header/note staleness fixed across 5 more.
- **examples/green_threads_README.md:** starter five-minutes intro; two-shapes model; API table (+4 rows, conduit overload, `__`-internal note); phantom consume()/for-await sections → probe-verified read-loop shape (consumeType/asyncIter empirically undefined); broken link → gt_conduit_real_http_example.js; require()-RPC claim scoped to what the gates prove; Pitfall 6 real message quote; Testing → real gates.
- **Probe-verified green-realm findings:** `process`/`performance` undefined in bodies; `console` exists but is a SILENT STUB; module-scope function declarations lift, require'd consts do NOT; inline require() works in one-shot bodies (p0 gate shape: `const m = require(kind)` inside a g.spawn body) and conduit-driven bodies.
- **Verified (worker + coordinator independent):** build [12/12] LINK node 0 errors (/tmp/build_dx.log); acceptance ALL_GREEN 20/20 rc=0 (/tmp/vv6_acc.log); h_conduit ×3 3/3; proxy ×2 2/2 0 EINVAL; hardening/settle/second_drive failures=0; p0 RESOLVED; concurrency+closure rc=0; starter STARTER_OK rc=0, green_threads.js done. rc=0, timing rc=0, real-http RESULT PASS (4,096,000 B, real-backpressure=yes) — coordinator own runs; worker additionally ran http+load pair (10/10 files correct, 10 req/35ms), partial-stream pair (8 chunks in order), conduit-http server (1000 chunks, 349 parks). Zombies 0.
- **ITEM 7 FILED (from P4, coordinator byte-exact repro CONFIRMED):** conduit relay OVER-LANDING under throttled client — gt_conduit_http_server_example nominal 1000×4096B=4,096,000; server log "body done (1000 chunks, 371 parks)"; `curl --limit-rate 1M -o /tmp/vv6_body.bin` → **4,124,672 B = exactly 1007 chunks** (28,672 B over-landed between conn.write and socket; worker: 1007@2M, 1011@1M; same lineage as /tmp/gt_act3_e.js 182/104B). Real duplication in the relay under backpressure (byte-exact, not a counting artifact; wc -l=0 — pad is binary). Suite lacks a byte-exact relay check under --limit-rate. Blocks product-bar item 6. Suspects: outbound drain re-arm / item-3b gen-gate resolve, or relay re-delivery after resume — bisect first (A/B vs 4e6220bb71e^, 6d131eb5ebc^ if lineage suggests). Fix requirement: nominal N×B lands exactly N×B under ANY throttling + byte-exact relay harness added (acceptance → 21).
- **Proposals (logged, not queued):** P1 module-scope require'd consts don't lift (inline require PROVEN by p0 — bar item 2 green as written); P2 silent console stub; P3 cow_regression example stale vs CoW semantics (left broken, needs semantics decision); P5 late-consumer shapes wedge/OOM (exotic; suite covers real-socket shapes); P6 [GT-CONFIG] noise → gate/verbose.
- **Minor:** h_conduit_spawn.js:2 stale plan ref → plans/green-object-bridge-plan.md (comment-only, coordinator inline fix).

## Cleanup campaign — item 7: relay byte-exact under throttling — SHIPPED

- **Root cause:** `lib/green_threads.js` `writePending()` retained `res.write()===false` chunks via `pending.slice(i)` — false is a backpressure HINT (the Node Writable already buffered the chunk), so the next `'drain'` re-wrote those bytes → over-landing (1007×4096B wire vs 1000 nominal; +24K–+53K observed under throttling). C-side suspects (item-3b gen-gate resolve, relay re-delivery) were NOT the cause. Fix: `pending.slice(i + 1)` — advance past the buffered chunk, retain only the truly-un-written remainder (break-on-false loop semantics coordinator-verified).
- **New gate:** `tests/green-threads-conduit/gt_relay_exact.js` — acceptance harness 21 `relay:byte-exact`; curl-based RAW-wire oracle (never re-reads → confound-free) across fast/1M/2M throttling; env knobs GT_RELAY_CHUNKS/GT_RELAY_BYTES; non-vacuity proven by revert→rebuild→restore (buggy binary: gate FAILED +53248/+20480; restored: PASSED).
- **Mock corrections (3 files):** ph4_conduit_backpressure.js / h_conduit_modes.js / h_conduit_spawn.js used reject-on-false mocks — a contract no real Node stream implements, exactly what masked the bug — corrected to faithful buffer-on-false (always buffer, return `!overHwm` as hint). Assertions UNTOUCHED; duplication still caught (re-write double-counts `written` → FIFO probes fail).
- **Verification (coordinator own runs):** gate ×3 rc=0; acceptance ALL_GREEN **21/21**; h_conduit ×3 + ph4 + modes rc=0; hardening/settle/second_drive failures=0; p0 RESOLVED; proxy ×2 0 EINVAL; concurrency+closure rc=0; starter STARTER_OK; real-http integrity EXACT (rawBytes=4096000 unique=1000 dupes=0 missing=0, bytes +0); stress2 80/80 rc1=0 hang=0; heavy 8×150×4 → 1200/1200 ok, 8/8 DONE, 0 Fatal 0 BAD; trace greps → 0; no zombies. **Product-bar item 6 (byte-exact under throttling) GREEN.**
- **Disclosed residuals:** (a) ad-hoc 6-parallel-curl stress shows UNDER-landing (~698/1000 chunks) — proven NOT a regression (lost chunks never reached res.write, upstream of the fix; writePending provably never drops un-written chunks); mechanism un-root-caused, extreme-load family if pursued; (b) h_real_async_read.js rc=1 pre-existing inbound-path TypeError (channel.feed got an object, :66 vs guard :272) — separate code path, outside the acceptance suite and matrix, left untouched.

## Cleanup campaign — item 8: conduit relay under-landing (P1) — SHIPPED

- **Root cause:** lib/green_threads.js `stream.pending = function pending() {...}` — a named function expression whose own name binding shadows the closure `pending` array → pending() returned the function arity (0). The drain-until-empty pump closed while chunks retained behind res backpressure (__bp) never flushed; the global g_out_drain_gen let other streams' res-'drain' rearms blur a throttled body to completion; ≥3 concurrent streams required. Native layer proven innocent by trace (enq=drn=1000, drop counters 0).
- **Causation:** introduced by 851cd5d0aec ('two-mode backpressure park authority'); predates all campaign fixes (32ae157a14b / 4e6220bb71e / 1b58606250a / 1204a362eb3); item-7 relay fix innocent.
- **Fix (+24−2, lib only):** pendingCount() rename (shadow eliminated, trap comment); stream.forcePending() terminal force-delivery (res buffers; res.end() flushes before FIN; never mid-stream); wired into makeChannel.close() + stream.close() (drain → writePending → forcePending → res.end) — no-drop contract honored.
- **Gate 22:** gt_parallel_relay_exact.js — 6 concurrent curl@1M raw-byte oracle, 3.3s/run, watchdog + honest FAIL markers; non-vacuity proven (revert → FAIL 3/3, losses = exact 4096 multiples → restore → PASS 3/3).
- **Matrix:** acceptance ALL_GREEN 22/22; gate ×5+2 default+3 coordinator; repro ×10; traced stress EXACT ×6 (pend=0 bp=0); h_conduit 5/5; proxy 5/5 0 EINVAL; hardening/settle/second-drive failures=0; p0 RESOLVED; concurrency+closure rc=0; real-http EXACT; starter OK; stress2 80/80; heavy 1200/1200 0 BAD 0 Fatal. Traces removed (GT_TRACE_UL → 0).

## Cleanup campaign — item 9: P2 group — SHIPPED

- **(a) Module-scope rejection:** function-bearing module-scope names cannot be structured-lifted (Node module namespaces share embedding SFIs — cross-heap hazard) → pass 2 installs an honest named-rejection Proxy (InstallModuleScopeReject src/green_threads.cc :5141; throwing callback GreenModuleScopeReject :5116): first call AND property gets throw an Error naming the binding and pointing at the inline-require RPC; Has()-protected globals; process/console fallback skipped silently (realm proofs preserved).
- **(b) Console guard:** green-realm console is a V8 bootstrap silent no-op (no public delegate API — builtins-console.cc) → InstallGreenConsoleGuard (:5205, installed at the end of InstallGreenAsyncGlobals :5992+) throws on every property get naming console.<prop> + supported channels; typeof console stays 'object' (plain-object-target Proxy).
- **(c) Late-consumer cures:** no-drop close via stream.drainAll() (lib :842) riding the pre-existing full-drain FnConduitDrain (endpoint :689-718, moves ALL out_overflow under out_mtx), wired into makeChannel.close (:322) + stream.close (:877 → drainAll → forcePending → res.end); bounded overflow kOutOverflowCapBytes = 64MiB (:33), FnConduitWrite guard (:630-660) throws AFTER lock scope, chunk not queued, no arm; single oversized chunk on EMPTY overflow still queues.
- **Gates 23-25:** gt_module_scope_reject.js / gt_console_guard.js / gt_late_consume.js — all non-vacuous by construction (assertions fail on old code; late-consume reproduces the old SHORT-landing ~79.8MB@80MB, overflow 688128→622592; T3 70MB rejects /overflow cap/ with no-hang close); acceptance ALL_GREEN 25/25.
- **Matrix:** worker full matrix + coordinator own runs (quick matrix green: acceptance 25/25, gates ×3 each, h_conduit ×3, proxy ×2 0 EINVAL, hardening/settle/second-drive failures=0, p0 RESOLVED, conc+closure rc=0, starter, real-http EXACT; heavy 8×150×4 1200/1200 0 Fatal tag p2vvc; stress2 re-run 80/80). Disclosed stress2 transient: regression() bounded-guard artifact under 8-par+4-hog — 2/~480 trials across the item-8/9 lineage, clean verdicts, no crashes, item-9 paths uninvolved (128B ≪ cap; drainAll close-only; proxies off write path).
- **Commit:** 0f0752579fa.

## P3 residuals (user-directed "fix p3") — SHIPPED

- **Scope:** the three logged P3 extras (h_real_async_read harness, cow_regression example, [GT-CONFIG] noise) + the CoW test failure triaged during the work (`test/parallel/test-green-threads-cow.js` scenario 5 — fails on the campaign binary; never in any campaign matrix).
- **h_real_async_read.js (4 latent bugs + 1 deadlock):** (1) feed-contract violation — the stream-error path fed an OBJECT past the string-only channel guard (the documented rc=1); the error marker now rides the contract as a JSON string (`JSON.stringify({__err__:true,msg})`, body decodes via stable prefix check). (2) Stale header claim "Green bodies CANNOT require('fs')" — false since the RPC bridge (p0 gate proves inline require). (3) Missing input — /tmp/conduit_stream_input.txt was harness-owned but nothing created it → self-generated when missing (TARGET_WRITES+200000 deterministic lines). (4) Argument-shape bug — the conduit API injects conn LAST, but the body was `(conn, cap)` with `[null, CAP]` positional → conn bound to null (masked pre-fix by the missing-file feed TypeError firing first); corrected to `(cap, conn)` + `[CAP]`. (5) Deadlock — breaking at TARGET_WRITES abandoned the body mid-stream; the next backpressured conn.write() parks with no pump → `await promise` wedges (0% CPU, reproduced). Cure: target-window feedEof (unblocks parked reads) + pump-keeps-draining (unblocks parked writes) + break-on-settled.
- **cow_regression example — FULL REWRITE:** old example used the deleted sync spawn API ([1]–[3] Promise-property-access failures, [4] map.set-is-not-a-function, rc=124). New: async API; history header (CoW deep-clone Map corruption → IsCowCloneableRootType filter → barrier documented no-op under async drive → isolation is ARGUMENT RELOCATION); [1] plain-object relocation isolation + cowCloneOf-undefined, [2] array isolation (variadic spawn), [3] nested-structure isolation, [4] Map-arrives-degraded probe (old Map sections architecturally dead), [5] spawnAll 20 fib bodies with inline require('fs'/'os'/'path'/'crypto') temp-file writes + main read/rmSync 20/20.
- **[GT-CONFIG] gating (P6):** PrintGreenThreadConfig (src/node.cc:1587+) had no consumers (grep: node.cc + CEO.md only); Start() call site gated `if (::getenv("GT_CONFIG") != nullptr)`; doc comment rewritten for opt-in.
- **CoW test triage — verdict B (stale expectations, NOT a product regression):** g.cowCloneOf inside an async body returns undefined BY DESIGN — src/green_threads.cc:6175-6179 ("An async worker ... never sets CurrentGreenThread(), so CowEnabledThread() returns null and the CoW write barrier is a no-op during the drive") + :6327-6328; the no-op async drive arrived with fa0cb385c2a (Nov 25); the test was created in the sync era (1058947db10, Nov 17 — scenario 5 passed then), mechanically adapted to await (832fb6488b3) without adapting scenario 5; the endgame (643824e758c) deleted the sync path that made the barrier live. Isolation today = argument relocation (probe-proven: body args are relocated copies on the dedicated green isolate; body mutation never touches main; addrOf(body arg) != addrOf(main obj)). Scenario 5 rewritten to pin the real contract: integer addrs, mainAddr != bodyAddr, cowCloneOf === undefined (documented no-op), main untouched, body copy mutated. Restoring the barrier = arch reversal reintroducing the x25-mirror-clobber SIGSEGV class (AGENTS.md playbook) — out of P3 scope, disclosed. HONEST CORRECTION: the earlier "MISSION COMPLETE" claim predates this test's discovery.
- **Disclosed (not fixed, by design):** the `node -e` eval quirk — bodies referencing `require` under `node -e` hit a named rejection ('mod' module-scope binding is reject-eligible via the closure walk); file-based bodies unaffected. regression() bounded-guard transient (2/~480 stress2 trials, clean verdicts) remains documented.
- **Verification (coordinator own runs):** build ninja -C out/Release node -j20 → [9/9] LINK node 0 errors (/tmp/build_p3.log); GT-CONFIG silent default + banner with GT_CONFIG=1; CoW test rc=0 all 6 scenarios (/tmp/p3_cowtest_verify.log); example rc=0 12/12 checks 20/20 files REGRESSION PASS (/tmp/p3_example_verify.log); h_real_async_read rc=0 ×3 — quick 50K/250K (parks=13 writeFalse=13 max_inflight=68050), full 1M target/1.2M self-generated lines 49.3MB (written=1200000 parks=89 writeFalse=89 max_inflight=69126), error-marker dir-input (err=EISDIR); acceptance ALL_GREEN 25/25 rc=0 fail=0 (/tmp/p3_acceptance.log); concurrency rc=0; closure rc=0; starter STARTER_OK rc=0; zombie-bracket clean.
- **Commit:** (this commit).
