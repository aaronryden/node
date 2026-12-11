# Green Promise-Result Bridge — Design & Plan (Batch 4)

Status: **P0 APPROVED — P1 SHIPPED (one-shot drive bridging)**. Surface map (§2)
from the explore subagent report (session ses_dbd015fb2ffeZHwGS2qlkEtyfL, HEAD
68c362ab9eb). P1 implemented by subagent ses_dbcf9ec0cffeS4EX9zrjvdad4t and
independently re-verified by the coordinator (gate 5x, acceptance 13/13, full
regression green; two review fixes folded into the verification build — §4 P1). Baseline: acceptance ALL_GREEN 13/13,
all standalone gates green. `GT` = src/green_threads.cc below.

## 0. Goal & requirement link

Requirement #3 (AGENTS.md green-spawn non-negotiables): native spawn bodies
MUST `require()` any system lib **and run async with suspend/resume**. Batch 3
delivered the sync half (cooperative `require()` + sync method calls via the
RPC bridge). The async half is missing: any Promise-returning method
(`fs.promises.readFile`, `http.get`, timer promises, …) throws the honest v1
error (GT:1481-1489), so a green body cannot `await` real Node async I/O.

This batch (Batch 4) closes the gap: a green body calls an embedding method
that returns an embedding Promise → the body receives a **green promise**,
suspends cooperatively (existing park machinery), and resumes when the
embedding promise settles — on every topology (one-shot pump drive,
persistent/conduit worker, M2Probe) — without any service thread touching the
green heap.

Ordering constraint: the **default routing flip is Batch 5, AFTER this batch**.
Flipping first would regress every require-ing async body that uses promise
methods (they work today via embedding routing, GT:4010-4028).

## 1. Current state (what exists to build on)

- **RPC bridge (Batch 3 + fix)**: green `require()` → descriptor wire
  ({kind:'fn',id} | value | object | unsupported, GT:1285-1355); method call
  → `GreenEmbRpcCallTrampoline` (GT:1718-1800, worker) → `EmbRpcRoundTrip`
  (GT:1565-1589, enqueue + wake + **blocking cv.wait GT:1586-1588**) →
  service context (`EmbRpcServiceCall` GT:1431-1500, emb-owner thread: pump
  in one-shot drive, main in detached mode via `GreenEmbRpcDetachedCb`
  GT:1549-1556) invokes via the compiled JS envelope helper
  `kEmbRpcInvokeSrc` (GT:1209-1219; rationale: C++ TryCatch unreliable across
  emb-ownership alternation, GT:1196-1205) → result serialized to wire
  (`GreenSerializeValue`, copy semantics) → worker deserializes in the body's
  green ctx (`ConduitDeserializeMsg`, GT:1787-1799) → return.
- **`GreenEmbReact` machinery EXISTS but is legacy-only**: struct GT:205-227
  {data, sched, green_ctx_p, gp_res_p, settle_val_p, emb_settled, is_error,
  released}; reaction `GreenEmbPromiseReaction` GT:649-690 attached via
  `emb_p->Then(emb_ctx, fulfill, reject)` GT:843-847; creation ONLY in
  `GreenBridgeMethodCallback` GT:831-851 (legacy path). The RPC surface never
  creates reacts today. See §2.1-2.2 for why this path is DORMANT under RPC
  routing and why its payload side is deliberately NOT reused.
- **Proven cross-thread patterns to reuse**: Phase B inbound delivery
  (main → `pending_in_msgs` msgs_mtx FIFO → wake → worker deserializes +
  resolves); Batch 2 settle handoff (GreenIR + resolve_q + settle uv_async,
  GT:5395-5466/5589-5609); Batch 3 detached service; Batch 1/3 handle-scope
  window (GT:1642-1703); envelope-helper compile idiom (GT:1221-1245);
  `Promise::Then` + `Function::New` + `External` reaction idiom (GT:843-847);
  green resolver creation (GT:802-811); `ReactivateGreenThread` any-thread
  wake (green-thread-scheduler.h:99-109; one-shot branch GT:662-669,
  persistent branch GT:671-680).
- **Sync-only surface guards that stay**: prime guard (GT:1150), hazard-5
  guard (GT:1170 → honest 'no embedding service thread' throw), legacy bridge
  for sync pools with no live sets.
- **Naming correction**: `DriveResumePass` NO LONGER EXISTS as a function
  (stale comments only: GT:231/294, green_conduit_endpoint.cc:204/887/1555).
  Its role is `PersistentDriveSetPass` (GT:5163-5544) on the persistent
  worker. Stale comments = cleanup candidate for a later phase (§8).

## 2. Surface map (facts, file:line; GT = src/green_threads.cc)

### 2.1 GreenEmbReact / GreenEmbPromiseReaction
- Struct GT:205-227: `data` (owning body, MAY be freed before settle),
  `sched` (valid only while g_async_drive_active), `green_ctx_p`,
  `gp_res_p` (the GREEN promise the body awaits), `settle_val_p` (emb-rooted
  settle value/reason), `emb_settled` atomic, `is_error`, `released` atomic
  (single-free guard).
- Reaction GT:649-690: stores args[0] into settle_val_p, sets emb_settled,
  then: one-shot (g_async_drive_active) → `sched->ReactivateGreenThread(r->
  data->gt)` GT:662-669 (reading data->gt allowed ONLY because
  g_async_drive_active guarantees data outlives the drive); persistent
  (g_persistent_drive_active && sched == g_persistent_drive_scheduler) →
  `g_persist_wake` + Reactivate `g_persist_wake_gt`, NEVER touches r->data
  GT:671-680; late/stall → reaction is last owner, frees via
  `released.exchange` GT:682-689.
- Runs ON THE EMB REALM: pump runs emb microtasks GT:3868-3881; detached
  mode on main GT:1549-1556. Green resolve happens LATER on the drive worker.
- GP creation idiom (worker thread, green ctx): `Promise::Resolver::New(bctx)`
  + `GetPromise()` GT:802-811, resolver stored in gp_res_p GT:836.

### 2.2 pending_emb lifecycle — DORMANT under RPC routing
- `GreenCallData::pending_emb` GT:291 (`vector<unique_ptr<GreenEmbReact>>`);
  appended only by the body's setup/driving thread, drained only by its
  owning drive worker, NO lock (GT:286-291).
- Drain GT:3687-3723 (one-shot worker loop): partition by emb_settled →
  `CopyValueAcross(emb→green)` GT:3697-3705 → `res->Resolve/Reject(rctx,
  gval)` GT:3707-3715 → free via `released.exchange(true)` GT:3720. Park
  predicate includes pending_emb settle checks GT:3773/3791-3795.
- g_async_drive_active: true around drive GT:4693, false before teardown
  GT:4696; contract comment GT:592-598. Stall path: RunTasks teardown
  `re.release()`s stranded reacts GT:4935 so the late reaction is the last
  owner and frees once GT:682-689. Persistent path v1 LEAKS them by design
  GT:5440-5450 ("Batch 3 moves emb-side marshalling behind the RPC pump,
  which owns the drain point").
- **Enqueue site is legacy-only (GT:848-851)** and the legacy path only runs
  when service_active is FALSE — during one-shot drives the pump makes the
  service active, so RPC handles every call and pending_emb stays EMPTY.
  Consequence: the worker-side `CopyValueAcross(emb→green)` drain idiom is
  UNTESTED in the current world (emb isolate concurrently owned by the pump
  during the drive). This design therefore does NOT reuse the payload side —
  see §3.5 wire-bytes invariant.

### 2.3 Embedding-routed body settle (SetupAndRunAsyncBody)
GT:3937-3982: body runs on emb; caller resolver created GT:3970,
`GreenAsyncResolveFulfilled/Rejected` GT:2923-2948 attached via
`->Then(ctx, fulfill, reject)` GT:3978-3980; they fire on emb when Node's
loop settles the body. NO late-wake machinery exists here — emb-realm route
"settles through Node's loop and is not persisted" (GT:5799-5801,
GT:5836-5839). The only "emb promise settles later → wake" paths are
GreenEmbReact (§2.1).

### 2.4 Persist/spawnDrive path
- `GreenResumeSet` GT:5046-5070: parked, handed, gc_isos, `uv_async_t arm`
  (feed/drain/close/abort wake), `uv_async_t settle` (settle handoff),
  `handoff_mtx`, `resolve_q`, `settle_sent` atomic, all_done,
  `close_count{2}`, total_bodies, completed_count.
- `PersistDrive` GT:5704-5898: emb-realm bodies → SetupAndRunAsyncBody
  GT:5802-5804; green bodies → SetupAndRunGreenAsyncBody(...,
  g_persistent_drive_scheduler) GT:5811-5813; caller rows =
  `resolver->GetPromise()` GT:5823-5833; arms on uv_default_loop
  GT:5849-5870; registers g_persist_sets/g_persist_arms, bumps
  g_emb_rpc_persist_set_count + EmbRpcRefreshServiceActive GT:5872-5884;
  publishes + wakes worker GT:5890-5896. Detached async armed once here
  GT:5760-5772 (decl GT:1128-1139).
- `data->drive_sched` set at GT:3308 (comment GT:825-829); reactions bind
  the BODY's drive_sched.
- Settle handoff: worker captures settle value into GreenIR + faithful-Error
  name/msg GT:5395-5427, resets green Persistents GT:5428-5439, pushes onto
  `rs->resolve_q` under handoff_mtx with settle_sent dedup,
  `uv_async_send(&rs->settle)` GT:5453-5466.
  `GreenPersistSettleCallback` (main loop) GT:5589-5609: swaps resolve_q,
  settle_sent=false, PersistResolveCallerFromIR per body (GT:5111-5144:
  GreenRebuild/ReconstructError on emb → resolve caller → caller_resolved
  ack); all_done → PersistReleaseSet GT:5563-5581; else wakes worker.
  Worker frees `d` after the ack GT:5491-5523. GreenIR GT:2489-2504.
- Wake mechanics: `g_persist_wake` (atomic) + `g_persist_wake_gt`
  (process-lifetime bare vi::GreenThread GT:613-627) +
  `g_persistent_drive_scheduler->ReactivateGreenThread(g_persist_wake_gt)` —
  goes through the scheduler's thread-safe react_queue_/cv, NOT a condvar
  directly; worker parks in WaitForReactivationWithPred on
  {g_persist_wake || stop} GT:5633-5658 (EnsurePersistentDriveWorker
  GT:5667-5674).

### 2.5 Worker queues + drain points
- **No single queue**: five per-body vectors on GreenCallData —
  pending_reads GT:285, pending_emb GT:291, pending_inbound GT:298,
  pending_outbound GT:307, pending_in_msgs GT:315 (structs GT:237-269).
- PersistentDriveSetPass drain order: finished reads GT:5203-5233 → inbound
  reads GT:5243-5291 → in_msgs GT:5301-5346 → PerformCheckpoint GT:5382 →
  outbound backpressure GT:5360-5380 → settle detection GT:5385-5393.
- One-shot worker loop order: finished reads GT:3626-3679 → pending_emb
  drain GT:3687-3723 → `bctx2->GetMicrotaskQueue()->PerformCheckpoint(iso)`
  GT:3737 → settle check GT:3748-3754.
- Pump runs emb microtasks: `emb_ctx->GetMicrotaskQueue()->PerformCheckpoint`
  GT:3880.
- Scheduler (deps/v8/src/execution/green-thread-scheduler.h):
  BlockGreenThread :108; ReactivateGreenThread ANY-THREAD, records on
  thread-safe react_queue_ and wakes a worker :99-109; DrainReactivations
  :110; WaitForReactivationWithPred :111-120 (predicate evaluated under
  react_mutex_ — atomics only, steal-proof rationale).

### 2.6 C++ promise-reaction idiom (THE fork's single idiom)
`v8::Promise::Then(context, Local<Function>, Local<Function>)` with
`Function::New(ctx, callback, v8::External::New(iso, ptr))`:
emb reaction attach GT:843-847; emb body→caller GT:3978-3980 (handlers
GT:2923-2948); green body→capture `->Then(gctx, settle, settle)`
GT:3405-3410 (handler GreenGreenCaptureSettle GT:3286-3290).
Public API (deps/v8/include/v8-promise.h): Resolver::New :37-38,
GetPromise :43, Resolve/Reject :49-53, Then :87-90, State/PromiseState
:30/:109, MarkAsHandled/MarkAsSilent :114-120. No Thenable class in this
stripped header.

### 2.7 Green/emb resolver creation sites
GP on body's green ctx GT:802-811 (+ resolver persist GT:836); caller
promises GT:3352-3355 / GT:3957-3972; conduit park promises
green_conduit_endpoint.cc:1012-1016 (feed park), :1401-1443 (recv
fast/park, GreenStartInMsgRecv :1448); PersistDrive rows GT:5829-5831.

### 2.8 Handle-scope window
- State GT:1642-1645. `GreenHandleWindowOpen(emb)` GT:1650-1671: mark open
  under g_green_window_mtx, then drain passes while RE-ENTRANTLY running
  `EmbRpcServiceQueue(emb)` (main owns emb during the drain).
  `GreenHandleWindowClosePasses` GT:1676-1682. `GreenWindowPassGuard`
  GT:1687-1703: waits (NO mutator lock) while open, then increments pass
  count; dtor decrements + notifies. Constructed at PersistentDriveSetPass
  entry GT:5171.
- Open/close: RunTasks open GT:4378 (before setup); flag OFF at GT:4716 with
  close at end of call (contract GT:1609-1640, GT:1673-1675). M2Probe arms
  the same flag GT:6403, disarms GT:6495 (handshake refs GT:6396-6402).
- `SetIsolateHandleScopePerWorker(true)`: RunTasks GT:4609 (working_isolate
  = green isolate in shared-heap mode), false at join GT:4716; M2Probe
  GT:6403/GT:6495.
- **The persistent drive worker is NEVER armed** — in shared-heap mode the
  flag lives on the shared green isolate it also runs on (GT:1594-1608).
  Creating a V8 handle while a window holds the flag ON → routing sends it to
  its own sealed PTD HandleScopeImplementer → HandleScope::Extend ApiCheck
  FATAL (GT:1599-1607). Hence mutual exclusion: the window defers persistent
  passes → **mid-window deserialization cannot happen** (design assumption
  (d) CONFIRMED).

### 2.9 Conduit inbound FIFO (pending_in_msgs)
- `std::deque<GreenQueuedMessage> pending_in_msgs`
  green_conduit_endpoint.cc:260-265, shares `msgs_mtx` (:258) with the
  green→main `pending_msgs` (:259); "serialized ON THE EMB ISOLATE by
  `__conduit_post_to_body` (main loop only)" (:260-264); neutral wire bytes
  only; deserialization in the body's green context.
- Enqueue (main-loop post): :1550-1559 — push under msgs_mtx (closed check
  drops), then `GreenPersistArmAll()` broadcast OUTSIDE any lock.
  Abort/close touch the deque under msgs_mtx (:1237, :1590); terminal states
  read lock-free via atomics ep->aborted/closed (:215-226).
- Drain: `ConduitTryDequeueInMsg` :1338-1372 (endpoint-gone/aborted/closed
  → terminal reject; else pop_front under msgs_mtx); called by the persistent
  worker in PersistentDriveSetPass (green_threads.cc:5307). msgs_mtx is
  NEVER held across a V8 call or uv_async_send (:1336-1337).

### 2.10 Green body settle → caller crossing
- One-shot: `GreenGreenCaptureSettle` GT:3286-3290 roots settle_value_p on
  the green heap; RunTasks gather loop GT:4760-4814 copies it with
  `CopyValueAcross(green→emb)` GT:4782-4786, picks Resolve vs Reject from
  body-promise state GT:4798-4811, resolves caller_resolver_p, sets
  GetPromise() as result row GT:4813; teardown resets Persistents and hands
  stranded pending_emb reacts to their reactions GT:4915-4943.
- Persistent: GreenIR capture GT:5403-5426 → resolve_q/settle uv_async
  GT:5453-5466 → PersistResolveCallerFromIR GT:5111-5144 → caller_resolved
  ack → worker frees d GT:5491-5523. CopyValueAcross = two-step
  GreenCapture/GreenRebuild structured copy GT:2482-2504, GT:2667-2705.

### 2.11 RPC surface facts (extension points)
- `GreenEmbRpcRequest` GT:1066-1082: kind {kRequire,kCall}, method_id,
  args_wire/args_sabs, completion {mtx, cv, done, ok, error, result_wire,
  result_sabs}.
- Queue/service state GT:1084-1126: g_emb_rpc_queue, queue_mtx,
  service_active = union(g_emb_rpc_pump_running,
  g_emb_rpc_persist_set_count) via EmbRpcRefreshServiceActive GT:1106-1111;
  pump wake g_emb_rpc_pump_mtx/cv GT:1092-1093; g_emb_rpc_service_mtx +
  documented lock order GT:1113-1126; detached async GT:1138; main-thread
  marker GT:1150; no-servicer marker GT:1170.
- Registry GT:1178-1194 (GreenEmbRpcMethod{fn,recv}; leak-by-design map;
  EmbRpcRegisterFunction mints ids GT:1273-1283; EmbRpcModuleCache per name).
- Helpers GT:1196-1271 (kEmbRpcInvokeSrc/kEmbRpcRequireSrc GT:1209-1219;
  EmbRpcCompileHelper GT:1221-1233; EmbRpcEnsureHelpers GT:1235-1245;
  EmbRpcUnwrapEnvelope GT:1249-1271).
- EmbRpcDescribe GT:1285-1355 ('fn'{id} / 'value'{v} clone-first /
  'object'{entries} depth cap kEmbRpcDescribeDepth=3 GT:1295 /
  'unsupported').
- EmbRpcServiceCall GT:1431-1500: registry lookup, ConduitDeserializeMsg
  argv, helper invoke, envelope unwrap, **Promise = honest v1 error
  GT:1481-1489**, else GreenSerializeValue → result_wire, ok=true.
  EmbRpcServiceRequire GT:1357-1429. EmbRpcServiceQueue GT:1511-1537
  (service_mtx → pop under queue_mtx → service in emb ctx → done + cv.notify
  GT:1531-1535).
- EmbRpcRoundTrip GT:1565-1589: push, queue_len++, pump handshake (pump_mtx
  lock), notify_all, detached uv_async_send if armed, then
  `req->cv.wait(lk, [req]{ return req->done; })` GT:1586-1588 (blocking —
  assumption (a) CONFIRMED).
- Trampoline GT:1718-1800: no-service / main-thread / `new` guards, argv →
  GreenSerializeValue, round-trip, deserialize result in the body's green
  ctx GT:1787-1799. Proxy GT:1804-1811 (External(method_id));
  EmbRpcBuildGreen GT:1818+; unsupported stub GT:1705-1713; dispatchers
  GT:1892-1948 (Rpc) / GT:1966+ (legacy-vs-RPC).

## 3. Target design

### 3.1 Envelope extension (additive; sync path untouched)
`EmbRpcServiceCall` result gains one envelope kind. Sync results keep the
existing wire format BYTE-IDENTICAL (R4). Promise result → request marked
done immediately with `{kind:'promise', id:<bridge_id>}` — the worker's
round-trip does NOT wait for the settle (this is the structural change vs
the sync path).

### 3.2 Service side: self-contained promise slot + settle reaction
- On `v->IsPromise()` in EmbRpcServiceCall (replacing the v1 error at
  GT:1481-1489): allocate a heap `EmbRpcPromiseSlot` —
  `{uint64 id; affinity; atomic<bool> settled; bool ok; std::string wire;}`
  where affinity = what the reaction needs to wake the right worker:
  one-shot → {gt descriptor, sched} (valid under the g_async_drive_active
  contract GT:592-598, same guarantee the legacy reaction relies on
  GT:662-669); persistent → {persist flag} (wake is via the process-lifetime
  g_persist_wake_gt, GT:671-680 pattern — never touches body data).
- **Affinity capture**: extend `GreenEmbRpcRequest` with the affinity fields;
  `EmbRpcRoundTrip` fills them from a thread-local "current body context"
  (gt descriptor + sched + persist flag) that the drive worker loops set
  before running bodies (run_partition one-shot loop; PersistentDriveSetPass
  for persistent) — same thread-local pattern as `g_emb_rpc_on_main_thread`
  (GT:1150) / `g_green_no_rpc_servicer_thread` (GT:1170). P1 work item with
  a review checkpoint (R8).
- Reaction attached on emb AT SERVICE TIME via the fork's single idiom
  (§2.6): `promise->Then(emb_ctx, FnEmbRpcPromiseSettle,
  FnEmbRpcPromiseReject)` with `Function::New(emb_ctx, cb,
  External::New(emb, slot))` (GT:843-847 idiom). NO long-lived registry:
  the slot is self-contained through the External; ids come from the existing
  `g_emb_rpc_next_method_id`-style atomic counter (separate counter).
- `FnEmbRpcPromiseSettle/Reject` run wherever the emb promise settles (Node
  loop → main; pump-owned timers → pump; both emb-owner contexts — mapping
  confirms reactions run on the emb realm, §2.1). They: (1) serialize
  args[0] via `GreenSerializeValue` ON EMB (the proven serializer path
  EmbRpcServiceCall already uses); DataCloneError → ok=false envelope with
  the message; (2) store {ok, wire} in the slot, `settled.store(true)`;
  (3) push the slot onto `g_emb_rpc_settled_queue` (NEW mutex-protected
  deque, leaf lock); (4) reactivate the affinity: one-shot →
  `ReactivateGreenThread(gt)` (GT:662-669 idiom, only if
  g_async_drive_active — late/stale discipline §3.8/R7); persistent →
  `g_persist_wake=true` + `ReactivateGreenThread(g_persist_wake_gt)`
  (GT:671-680 idiom). They perform NO V8 operations on any green isolate.

### 3.3 Trampoline restructure (worker side, non-blocking deferred)
`GreenEmbRpcCallTrampoline` (GT:1718-1800) keeps every guard and the sync
path byte-identical. New branch after the round-trip returns:
1. Envelope kind 'promise' → `Promise::Resolver::New(bctx)` + `GetPromise()`
   (GP idiom GT:802-811) on the body's green ctx.
2. Register {id → resolver Persistent} in the WORKER-LOCAL bridge table
   (§3.4).
3. Return the green promise. The body's `await` suspends the green fiber via
   the EXISTING park machinery (same as gtRead park / leading-await park;
   park predicate already waits on reactivation, §2.5). No new suspension
   mechanism, no cv.wait across the settle.

### 3.4 Worker-local resolver table
Per worker: `{id → Persistent<Promise::Resolver>}` on the green heap
(rooted against GC, R2). Entries freed on delivery. Stale ids (body settled
first, or drive ended) → dropped silently; the matching settled-queue entry
is freed by the drainer (§3.6). One-shot teardown drops stranded entries
(mirroring the stranded-react discipline GT:4915-4943); persistent: entries
die with set close — a late settle then finds no id and drops (§3.8).

### 3.5 Wire-bytes-only invariant (the load-bearing rule)
**Service threads serialize on emb at settle time; only the owning worker
deserializes on the green isolate.** Between settle and delivery a result is
plain bytes — no V8 handle crosses threads for promise results. This:
- makes settle-during-window safe (worker deferred by GreenWindowPassGuard
  until close; the settle callback itself creates no green handles — §2.8
  confirms mid-window deserialization cannot happen);
- AVOIDS the untested legacy drain idiom: the design deliberately does NOT
  reuse `CopyValueAcross(emb→green)` on a worker (§2.2 — dormant/untested
  under RPC routing, emb concurrently pump-owned). Both serializer
  (GreenSerializeValue on emb) and deserializer (ConduitDeserializeMsg in
  the body's green ctx, GT:1787-1799) are proven RPC-path code.

### 3.6 Drain points + wake
- **One-shot worker loop**: new drain step adjacent to the pending_emb drain
  (GT:3687-3723 region), BEFORE the checkpoint (GT:3737): pop settled slots
  (under settled_mtx, V8 work OUTSIDE the lock — msgs_mtx discipline
  green_conduit_endpoint.cc:1336-1337), look up id in the worker table,
  `ConduitDeserializeMsg` → Resolve/Reject → free slot.
- **PersistentDriveSetPass**: new drain step before the in_msgs drain
  (GT:5301-5346 region) — settle resolutions and feed deliveries both land
  before the checkpoint (GT:5382). Chosen order documented; T3 asserts the
  actual semantics (§3.7).
- **Wake**: one-shot — ReactivateGreenThread(gt) (§3.2); persistent —
  g_persist_wake + g_persist_wake_gt (§3.2) and the worker park predicate
  extended to `{g_persist_wake || stop || g_emb_rpc_settled_len > 0}` with
  `g_emb_rpc_settled_len` an atomic<size_t> mirroring the
  g_emb_rpc_queue_len pattern (GT:1092-1093) — predicate runs under
  react_mutex_ and stays lock-free (§2.5).
- Stale/idempotent wake tolerance: unknown-id entries are dropped at drain
  (same pattern as the Batch-1 service-flag gate on stale async fires).

### 3.7 Ordering rule (honest v1 semantics)
There is NO single arrival FIFO across queues (§2.5: five per-body vectors +
endpoint FIFO with FIXED drain orders). Bridge deliveries join the fixed
drain order: all pre-checkpoint drains (reads, in_msgs, bridges) complete →
PerformCheckpoint runs the reaction jobs → the body resumes. A conduit body
awaiting a promise while feeds interleave gets: both delivered before resume,
deterministically per pass, no loss/corruption — NOT strict arrival-order
interleaving. T3 asserts exactly that. Strict cross-queue FIFO, if ever
needed, is a later-phase change (§8).

### 3.8 Lifetime / leak discipline
- Slot: allocated by the service, freed by the drainer (delivery OR stale
  drop). Reaction holds it via External only.
- Resolver Persistents: rooted; freed on delivery or teardown.
- **Never-settling emb promise** (leaked by user code): slot + queue entry
  persist for process lifetime — documented, same class as the legacy
  pending_emb v1 leak (GT:5440-5450).
- Body settles with a bridge pending: resolver stays rooted until delivery
  (harmless resolve, no awaiter) or teardown drop; late settle finds no id →
  drop + free (T8).
- Late settle after drive end (one-shot): reaction checks
  g_async_drive_active at settle time; a settle that races teardown follows
  the legacy contract (GT:592-598 + GT:4915-4943 stall discipline) — P1 must
  mirror it exactly (R7). Persistent affinity is process-lifetime (safe by
  construction).
- No timeouts/cancellation in v1 (consistent with Phase B) — §8.

### 3.9 Locking & ownership invariants
- `g_emb_rpc_settled_mtx` = LEAF lock (never held across V8 calls or
  uv_async_send; reaction pushes under it, drainer pops under it, then works
  outside). No nesting with service_mtx/queue_mtx (Batch 3 lock order
  GT:1113-1126 unchanged — the settled queue lives outside it).
- Reaction/settle callbacks take NO mutator lock (workers never stalled by a
  settle).
- Reactivation is lock-free (scheduler react_queue_ is thread-safe,
  §2.5).
- Worker-local resolver table: owning worker thread only.
- Slot/affinity data: written by the service thread at registration (before
  the worker can observe the envelope), read by the settle callback
  (emb-owner) and the drainer (owning worker) — hand-off via the settled
  queue + atomics (settled flag published with the queue push).

### 3.10 Legacy pending_emb path
Untouched (dormant under RPC routing). Cleanup candidate for a later phase
along with the stale DriveResumePass comments (§8).

## 4. Batches

- **P1 — one-shot drive** (src/green_threads.cc): **SHIPPED** — slot struct + settle
  reaction callbacks (FnEmbRpcPromiseSettle/Reject attached per bridge via
  `Function::New(emb_ctx, cb, External::New(emb, slot))`, GT:843-847 idiom)
  + settled queue +
  affinity thread-local (drive loop sets; trampoline reads) + trampoline
  promise branch + worker-local resolver table + one-shot drain step +
  Reactivate wake + late-settle discipline mirroring GT:592-598/4915-4943.
  Gate: `tests/green-threads-conduit/gt_green_promise_bridge.js` — shipped
  with checks T1 (readFile round-trip), T2 (ENOENT marshaling), T3 (late
  settle / multi-await sequence = doc T6), T4 (Promise.all), T5 (GC
  pressure), T6 (fire-and-forget = doc T8), T7 (sync regressions); one-shot
  shapes, hatch on, standalone 5x green (the acceptance line lands with P2).

  **As-built deltas (P1, coordinator-verified)**:
  - Promise-pending marker = additive fields on the request completion
    (`promise_pending` + `bridge_id`), written by the servicer under req->mtx
    before done=true (existing mutex happens-before edge); sync wire path
    byte-identical.
  - `GreenCallData::pending_bridges` atomic + park/starve extension:
    bridge-awaiting bodies join the blockable set and the steal-proof park
    predicate wakes them on `g_emb_rpc_settled_len > 0` (atomic-only under
    react_mutex_). Without it a bridging body busy-spins to max_idle and the
    settle strands — this EXTENDS the existing block/park machinery (no new
    mechanism; deviation from the brief's letter, same spirit).
  - Non-owner requeue at drain: the settled queue is global but delivery is
    worker-local; a woken non-owner requeues foreign entries at the front for
    their owners. Owners are Reactivated SPECIFICALLY by the settle reaction,
    so delivery never depends on broadcast; churn is bounded (every queued
    slot's body carries pending_bridges > 0).
  - Affinity thread-local `g_emb_rpc_body_ctx{gt, sched, is_persist}` pinned
    by run_partition around each body iteration (with g_green_driving_body),
    restored after PerformCheckpoint; EmbRpcRoundTrip copies it into the
    request (queue mutex = hand-off edge).
  - Teardown: worker table dropped at run_partition end on ALL exit paths
    (max_idle breaks to teardown instead of returning mid-body); RunTasks
    drains the settled queue after g_async_drive_active=false and after the
    worker joins (main is the only emb-owner thread there — no concurrent
    pushes; later settles take the reaction's stale-free path).
  - REVIEW FIX (coordinator, in the verification build): the `Then` attach
    changed from `(void)….ToLocalChecked()` (FATAL on empty MaybeLocal; a
    silent attach failure would hang the body forever) to an honest `ToLocal`
    check → free the slot → req->ok=false → the trampoline throws on the
    green side. Also corrected a gt_conduit_require.js comment that
    misclaimed 'no orphaned emb-side Promise' on the persist-error path (the
    invoke's Promise IS orphaned; it FULFILLS — rejecting orphans are the
    crash class).
  - Gate expectation updates forced by the replaced v1 error:
    gt_green_require_bridge.js T6 now asserts the bridged ENOENT rejection
    (RPC-path proof moves to T7's construct-guard TypeError, still
    RPC-path-only); gt_conduit_require.js persist-body checks assert the
    honest P1 error, the one-shot check asserts the call is BRIDGED
    (promiseErr === ''), the concurrent check asserts the P1 persist error.
- **P2 — persist/conduit** (src/green_threads.cc only; green_conduit_endpoint.*
  unchanged): **SHIPPED** — persist/conduit promise bridge.

  **As-built deltas (P2, coordinator-verified)**:
  - Service side: the honest P1 'lands in P2' error replaced with the bridge;
    an honest error remains only when NO body context is pinned at all, or a
    persist body's set pin is missing (`req->set == nullptr`).
    `slot->is_persist = req->is_persist`.
  - Reaction publish (`EmbRpcPublishSettledSlot`): the persist branch mirrors
    the LEGACY GreenEmbPromiseReaction persistent idiom — `g_persist_wake`
    store + `ReactivateGreenThread(g_persist_wake_gt)` (process-lifetime wake
    descriptor), NEVER the slot's body-derived gt/sched, NEVER the mutator
    lock, null-checked against the AtExit teardown window. Persist slots have
    NO stale-free at publish (the stale gate is `!slot->is_persist &&
    !g_async_drive_active`): drop-at-drain by id lookup is their discipline.
    Enqueue-then-wake order kept; one-shot path byte-identical.
  - Affinity: `PersistentDriveSetPass` pins `g_emb_rpc_body_ctx = {d->gt,
    d->drive_sched, true, rs}` per body iteration (next to
    g_green_driving_body, restored after PerformCheckpoint).
    `GreenEmbRpcBodyCtx`/`GreenEmbRpcRequest` carry a `GreenResumeSet* set`;
    `EmbRpcRoundTrip` stamps it; the trampoline stamps `entry->owner_set` +
    `entry->iso`.
  - Drain point (chosen, commented in code): pass order finished reads →
    inbound(conn.read) → BRIDGES → in_msgs(conn.recv) → outbound →
    PerformCheckpoint — a settle resolution and a feed delivery that both
    landed while the body parked are BOTH resolved before the resume
    checkpoint (§3.6/§3.7 deterministic per-pass semantics). Pop under the
    leaf lock, all V8 outside; live persist entries delivered via
    ConduitDeserializeMsg in the entry's OWN green ctx (two explicit scope
    branches for `eiso != iso` — V8 scope objects are stack-only);
    `!is_persist` slots requeue at the front for their one-shot owner; dead
    persist slots free (no counter move — the entry's terminal event already
    moved it). The one-shot drain gained the generalized `slot->is_persist`
    → unconditional requeue guard.
  - Set-close semantics — option (a) REFINED to drop at BODY SETTLE-CAPTURE:
    entries carry `owner_set`; the body records its ids in
    `GreenCallData::bridge_ids`; the pass drops the body's undelivered entries
    AT SETTLE CAPTURE (alongside the green-side release, inside the body's
    still-live isolate/handle scope) because a settled body's private
    microtask queue is destroyed in the same branch — delivering a late
    settle would enqueue reaction jobs onto a dead queue (UAF class). The
    all_done set-close sweep (`owner_set == rs`) is kept as belt-and-
    suspenders (normally a no-op; guarantees no entry outlives its set).
  - `g_emb_rpc_persist_bridges` atomic: the lock-free proxy for the
    persistent worker's park predicate (`settled_len > 0 && persist_bridges
    > 0`, atomics-only under react_mutex_); decremented EXACTLY ONCE per
    table-entry terminal event (delivery OR settle-capture drop OR set-close
    drop); queue-side frees never touch it. Per-body `pending_bridges` is NOT
    decremented on the persist path (nothing on that path reads it — the
    atomic dies with the body; documented deviation).
  - `EmbRpcReclaimDeadPersistSlots` worker-loop sweep: runs EVERY iteration
    even with zero live sets — a stranded persist slot can never outlive the
    last set (no leak per settle).
  - REVIEW FIX (coordinator, in the verification build): the RunTasks
    teardown drain freed ALL settled slots unconditionally (P1 semantics —
    persist slots could not exist then). P2 persist reactions enqueue
    unconditionally (no stale-free) and the pump services conduit RPCs
    DURING a one-shot drive, so a persist settle can be queued when the drive
    ends — the old drain would lose it and hang the conduit body's await (the
    set could then never close). The drain now SKIPS persist slots (frees
    one-shot only); from drive end the persistent worker's drain/sweep owns
    them. The stale 'main is the only emb-owner / later settles take the
    stale path' comment corrected.
  - Gates: gt_green_promise_bridge.js extended with the persist shapes — T3
    (bridge+feed interleave, delivery exact), T3b (mid-flight close, clean
    exit), T4p (Promise.all in a conduit body), T5p (GC pressure) — 11
    CHECK-OKs total. gt_conduit_require.js persist checks flipped from the
    P1 error to BRIDGED assertions (fs.promises.stat size/mode exact via the
    detached-mode service; the interference block asserts promiseErr === ''
    bridged across a concurrent one-shot drive). Acceptance run_one added →
    14 harnesses.
  - Verification (final binary incl. the coordinator fix): gate standalone
    5/5 `GT_GREEN_PROMISE_BRIDGE_OK failures=0` (/tmp/p2c_gate_1..5.log);
    acceptance ALL_GREEN 14/14 (/tmp/p2c_acceptance.log); RPC gate w/ hatch
    failures=0; p0 RESOLVED; conduit-require failures=0; MSG×2 / SAB /
    SPAWN_CONDUIT / FA_TRIVIAL green; builds 0 errors + LINK
    (/tmp/build_p2.log subagent, /tmp/build_p2_coordfix.log coordinator
    fix); no zombies.
- **P3 — hardening + regression**: full matrix (§6), plan/doc updates,
  commit. Then **Batch 5 = default routing flip** (separate batch, separate
  gates): remove GT_FORCE_GREEN_REQUIRE; BodyNeedsEmbeddingRealm false for
  require-ing ASYNC bodies (sync-pool bodies keep legacy routing until a
  later sync-service phase); entire suite re-runs with NO hatch as the
  shipping configuration.

## 5. Deadlock analysis

- Promise kind marks the request DONE at service time → no worker cv block
  spans the settle (the sync path's blocking round-trip is untouched).
- Settle inside window-open re-entrant service (main inside
  GreenHandleWindowOpen running EmbRpcServiceQueue): the reaction is
  emb-only (serialize + queue push + reactivate — lock-free/leaf-lock);
  one-shot workers are ARMED during the drive (flag ON covers them, §2.8) so
  their GP creation/handles are fine; persistent passes are deferred by the
  guard → drain happens after close. No green-handle creation mid-window.
- Settle while main is blocked in pool.Run (sync-pool, hazard-5 shape):
  sync-pool bodies never register bridges (hazard-5 guard throws before the
  RPC, Batch 3) → no settle targets them.
- Persist-set close with pending settles: settled entries whose id is no
  longer in a live worker table are dropped at drain and freed; resolver
  table dies with set close. (P2 work item; T3 close variant covers.)
- Worker park predicate extension: g_emb_rpc_settled_len is an atomic read
  under react_mutex_ — lock-free by construction (§2.5 rationale :111-120).
- Reactivate on a stale/ended drive: g_async_drive_active gate in the
  reaction + teardown drop discipline (R7) — mirrors the legacy contract.

## 6. Gate matrix (new tests/green-threads-conduit/gt_green_promise_bridge.js)

- T1 fs.promises.readFile round-trip (one-shot, hatch) — Buffer value exact.
- T2 rejection → green catch receives the ENOENT message (envelope pattern).
- T3 conduit body awaits a promise while an endpoint feed interleaves —
  BOTH delivered before resume, deterministic per pass, no loss/corruption
  (§3.7 semantics); plus a mid-flight set-close variant (T3b).
- T4 Promise.all of two reads + nested await in one body.
- T5 GC pressure (50k allocs) between invoke and settle — resolver survives,
  delivery exact (mirrors RPC gate T5).
- T6 late settle: emb-side setTimeout(50ms) promise → resume on a later pass
  (persistence across ticks; watchdog-safe).
- T7 sync methods + unsupported export kinds unchanged (honest-error
  regressions: prime guard, hazard-5, construct call).
- T8 body settles with a bridge pending → no crash, clean exit, stale settle
  dropped.
- Full regression: acceptance 14/14 (P2 on) + RPC gate w/ hatch failures=0 +
  p0 RESOLVED + MSG×2 + SAB + SPAWN_CONDUIT + FA_TRIVIAL + interference +
  worker-drive + conduit-require; 5x new-gate runs; no zombie nodes.
- **P1 STATUS (shipped, coordinator-verified)**: gate standalone 5x green
  (`GT_GREEN_PROMISE_BRIDGE_OK failures=0`, exit 0 every run); acceptance
  stays 13/13 ALL_GREEN (the acceptance line lands with P2 → 14 harnesses);
  RPC gate w/ hatch failures=0; p0 RESOLVED; MSG×2 / SAB / SPAWN_CONDUIT /
  FA_TRIVIAL green; no zombie nodes. The verification build includes the two
  review fixes (§4 P1 as-built deltas).
- **P2 STATUS (shipped, coordinator-verified)**: gate standalone 5x green
  with the persist shapes (11 CHECK-OKs, `GT_GREEN_PROMISE_BRIDGE_OK
  failures=0`, exit 0); acceptance grows to 14/14 ALL_GREEN (incl. the new
  `promise:green-bridge` harness); conduit-require + RPC gate w/ hatch +
  p0 + MSG×2 + SAB + SPAWN_CONDUIT + FA_TRIVIAL green; no zombie nodes. The
  verification build includes the coordinator teardown-drain review fix
  (§4 P2 as-built deltas) — the P1 claim 'later settles take the stale path'
  no longer holds for persist slots (they enqueue unconditionally; the
  teardown drain skips them).
- **P3 STATUS (shipped, coordinator-verified)**: flake sweep on the
  committed P2 binary (adff059be59) — promise gate standalone 3/3 on top of
  the P2-verification 5/5, acceptance ALL_GREEN 14/14 re-run, worker-drive
  failures=0, no zombie nodes. Full §6 matrix green on the final binary.
  **Batch 4 complete.** Batch 5 scoping — USER DECISION: NO opt-in marker.
  One unified path, full access: every require-ing async body goes
  green+RPC. Because the RPC surface is value-copy today (construct calls
  throw; live emb-object returns like the proxy harness's `res` become dead
  snapshots), the full default flip is gated on a live-object bridging
  phase: Batch 5 = object bridge (construct dispatch, green-side proxies,
  event marshaling over the existing wake/drain surfaces, lifetime/GC
  integration, stream backpressure); Batch 6 = default routing flip
  (GT_FORCE_GREEN_REQUIRE hatch removed; BodyNeedsEmbeddingRealm false for
  require-ing async bodies; gt_parallel_proxy becomes the liveness
  acceptance gate ON the green path). Endgame per §8 of the unification
  plan: sync-pool legacy-bridge deletion completes the single require path.

## 7. Risks

- R1 settle-thread discipline: settle callbacks run on emb-owner threads and
  touch NO green V8 (mapping confirms reactions run on the emb realm: pump
  GT:3868-3881 / main detached GT:1549-1556). Pump/main mutual exclusion is
  the Batch 2/3 ownership model; the settled queue is a leaf-lock structure
  usable by BOTH without new coordination. Gates: T3/T5.
- R2 green-resolver rooting/GC: Persistents on green heap, worker-only,
  freed on delivery/teardown; leak classes documented (§3.8). Gate: T5.
- R3 ordering: fixed drain order, honestly documented (§3.7); no cross-queue
  arrival-FIFO claim. Gate: T3.
- R4 trampoline restructure regresses sync path: promise kind is an
  additive envelope branch; sync wire format byte-identical. Gates: T7 +
  full regression.
- R5 settle-during-window: wire-bytes-only (§3.5) + guard-deferred passes
  (§2.8 confirms the persistent worker is never armed and mid-window
  deserialization cannot happen). Gates: T6 + T3.
- R6 Promise.all/nested-await microtask semantics on the green ctx
  (kExplicit queue): resolution enqueues reaction jobs; the existing
  PerformCheckpoint sites (GT:3737 / GT:5382) drain them (greenBody
  leading-await already relies on this). Gate: T4.
- R7 late/stale settles: after body settle, after drive end, after set
  close — drop-at-drain by id lookup + g_async_drive_active gate + teardown
  discipline mirroring the legacy contract (GT:592-598, GT:4915-4943).
  Gate: T8 (+ T3b).
- R8 affinity-capture thread-local correctness: drive loops must set the
  current-body-context BEFORE any body code can issue an RPC; trampoline
  reads it. Wrong affinity = settle wakes the wrong worker (hang or
  misdelivery). P1 review item; gates T1/T3 cover both topologies.

## 8. Out of scope (later phases, §0 order)

- Default routing flip / hatch removal → Batch 5.
- Legacy bridge deletion + sync-pool service → later (needs the sync-service
  decision). Legacy pending_emb drain + stale DriveResumePass comments
  (GT:231/294, green_conduit_endpoint.cc:204/887/1555) → cleanup with it.
- Transfer lists (ArrayBuffer ownership move) for promise results → v1 copy
  semantics (consistent with RPC v1; SAB parity already exists for msgs).
- Timeouts/cancellation of pending bridges.
- Strict cross-queue arrival-FIFO ordering (§3.7) if ever required.
- Promise bridging for `require()` itself (modules are never promises).
- isConduitOptions Array.isArray trap fix + spawnAll sync-hollowing → chore,
  bundled into any batch (independent 3-line guard + regression test).

## 9. Verification checklist (P0 exit criteria)

- [x] §2 filled with file:line facts from the surface-map report; both
      contradictions resolved IN THE DESIGN: (c) no DriveResumePass/single
      FIFO → fixed drain-order semantics (§3.7); (e) GreenEmbReact is
      legacy-only + dormant → structure reused, payload replaced by
      wire-bytes (§3.2/§3.5).
- [x] §2.6 decision recorded: reaction idiom = `Promise::Then` +
      `Function::New` + `External` (GT:843-847) with wire-payload settle
      callbacks (NOT the legacy CopyValueAcross drain).
- [x] §3.2/§3.9 decision recorded: NO long-lived registry — self-contained
      slot via External + leaf-lock settled queue.
- [x] §5 close-chain drain point identified: PersistentDriveSetPass drain
      step + PersistReleaseSet GT:5563-5581 (P2 work item).
- [x] User approval of this design before P1 code. (Approved; P0 doc
      committed 3fe8d2722a5.)
- [x] P1 SHIPPED + independently verified — see §4 P1 as-built deltas and
      §6 P1 STATUS.
- [x] P2 SHIPPED + independently verified — see §4 P2 as-built deltas and
      §6 P2 STATUS (acceptance 14/14 incl. `promise:green-bridge`; set-close
      refined to settle-capture drops; coordinator teardown-drain fix).
- [x] P3 SHIPPED — flake sweep on the committed P2 binary (adff059be59):
      promise gate 3/3 (on top of the P2-verification 5/5), acceptance
      ALL_GREEN 14/14 re-run, worker-drive failures=0, no zombies; full §6
      matrix green on the final binary. **Batch 4 complete.** Batch 5
      decision (user): NO marker — unified single path, full access.
      Sequence: Batch 5 = live-object bridging (P0 design doc
      plans/green-object-bridge-plan.md to be written), Batch 6 = default
      routing flip (hatch removal; proxy harness = liveness gate). See §6
      P3 STATUS.
