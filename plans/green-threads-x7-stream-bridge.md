# X7 — Bridge async stream events into the green body (Fix A1)

Status: **designed, not started.** Arch-independent (works on arm64 today); it is
about the green↔main boundary, not the x64 port. Cross-ref:
`plans/green-threads-x64-port-plan.md` (X0–X6 = arch port; X0 SHIPPED).

Derived from a read-only architecture investigation of `src/green_threads.cc`,
`src/green_conduit_endpoint.cc`, `deps/v8/src/execution/green-thread-scheduler.cc`,
and `lib/green_threads.js` on 2026-12-09 (current arm64 binary).

## Goal

A green body consumes a **real Node stream push-based**, in the persistent/conduit
topology:

```js
const s = fs.createReadStream(path);
s.on('data',  (chunk) => { /* delivered in-body */ });
s.on('end',   () => { /* ... */ });
s.on('error', (e)   => { /* ... */ });
```

Events are actually delivered into the parked body; backpressure (`pause`/`resume`)
crosses the boundary. **No readline** — the body splits lines itself. (A2/readline is
explicitly out of scope; it additionally needs green-realm timer/nextTick fidelity,
which is broken — `setTimeout` in-body throws `ErrorCaptureStackTrace is not defined`.)

## Key finding: the delivery spine already exists

The push channel is fully wired and battle-hardened (campaign Batch 5 / B5b / B5c / B5d):

- `fs.createReadStream(path)` in-body **already returns a green-local proxy** —
  `EmbRpcClassifyLiveValue` (`green_threads.cc:2344`) duck-types "has a callable `on`"
  as LIVE → `EmbRpcRegisterObject` (`:2217`) → `EmbRpcBuildInstanceProxy` (`:3486`).
  This is why the probe got a proxy, not a `DataCloneError` (a FileHandle has no `on`,
  so it falls to `GreenSerializeValue` → reject, `:3013-3018`).
- `proxy.on('data', greenFn)` routes `.on` to the real emb stream
  (`GreenEmbRpcInstanceCallTrampoline` `:3685`) and registers `greenFn` as a deliverable
  handler (`EmbRpcRegisterHandler` `:1992`; emb wrapper via `EmbRpcPostBindArgs` `:2542`).
- When the emb stream emits: `GreenEmbRpcHandlerCb` (`:2475`) serializes args **on the emb
  thread** → `EmbRpcPublishGreenCall` (`:1829`) → **per-owner ordered inbox**
  (`EmbRpcGreenInbox` `:1775`; the per-owner FIFO is exactly the B5c ordering fix `:1761`)
  → fiber wake (persist: `g_persist_wake` + `ReactivateGreenThread` `:1862`; one-shot:
  owner `gt` `:1946`) → owning-worker drain (`:6603` one-shot / `:8456` persist) →
  `EmbRpcInvokeHandlerWork` (`:3835`) deserializes in the body's green ctx and calls the
  handler.
- Pre-subscription `'error'`/`'end'` races are already handled (auto-error snapshot/replay
  `:2132`/`:3142`; live results register with `auto_error_listener` `:2367`).

**The gap — why the probe saw 0 `'data'` events — is the EMISSION side.** Nothing makes
the real `ReadStream` flow and keep emitting while the body consumes:

- *One-shot topology:* main blocks joining the drive (`RunTasks`) and the pump never
  `uv_run`s (`:5636-5640`) → libuv fd-read completions are never processed → the stream
  can never emit. Fundamental deadlock for push streams.
- *Persistent topology:* the detached cb drains `nextTick` (`:3367-3393`) and the main
  loop is alive, but the stream may not be `resume()`d/flowing; once it emits, the
  kHandler delivery chain above should fire.

## Design decision: persistent/conduit topology only

X7 targets the persistent spawn (`{ res }` conduit) / `conduit()+bind+conduitDrive`
topology, where the main event loop is provably alive (`GreenEmbRpcDetachedCb` `:3360`
services RPC + drains ticks). **One-shot spawn is documented as unsupported for push
streams** (the emission deadlock is fundamental — no `uv_run`). This matches the
feature's home: streaming into a live `res` needs a live main loop anyway.

## Build items (small and surgical — completion, not a new mechanism)

1. **Main-side stream pump (flow activation).** On `.on('data')` bind of a Readable:
   ensure `resume()` and that the emb loop processes fs/libuv completions + `nextTick`.
   Touch: `EmbRpcServiceInstanceCall` (`:2872` region) / `EmbRpcRegisterObject` (`:2217`)
   for flow activation; `GreenEmbRpcHandlerCb` (`:2475`) consults a pause flag before
   queueing.
2. **`pause()`/`resume()` credit semantics.** v1 = **push-unbounded but ordered** (the
   inbox is already per-owner FIFO) + the body cooperatively awaits between chunks
   (mirroring conduit's "cooperative body keeps overflow ~1 chunk" contract,
   `green_conduit_endpoint.cc:22-32`). `pause()` sets a flag the publisher checks under
   the dead-handler set (`:2497` idiom) — pausing drops the *wake*, not the event.
   Later: a bounded inbound-credit model mirroring the outbound budget (`kBudgetDepth` /
   `kResWrite` `:622`; `kOutOverflowCapBytes` honest-failure `:652`).
3. **Terminal lifecycle.** After `'end'`/`'error'`: the proxy is inert (calls throw
   "is closed", `:3726-3742`); the body's read loop breaks on a sentinel (mirror
   conduit's EOF→null, `:8267`). **destroy-on-settle / destroy-on-set-close** — today the
   emb registry holds Globals for process lifetime (`:952-957`), so a live fs fd
   outliving the body leaks until GC-notify (`:3460-3484`). Bind stream lifetime to the
   body/set; `destroy()` registered streams on set close.
4. **Thin JS driver** (`lib/green_threads.js`): e.g. `spawnReadable(path, body)` or
   `conn.attachStream(id)` — binds the persistent set, arms the detached service,
   forwards terminal state. All the plumbing is persistent-mode already.

## Race / edge risks (invariants the design must hold)

- **Event mid-park vs mid-resume:** rely on `react_pending` dedup (scheduler `:450`),
  wake-intent mutex (`:641`, `:1877-1889`), retire fence (`:1916-1934`). Do NOT add a
  second wake route that bypasses these.
- **Data-before-end ordering:** guaranteed only via the per-owner FIFO (`:1761-1774`).
  No inline fast path (the `FnConduitRecv` fast path `:1496` would reorder). X7 delivery
  stays inbox-only.
- **Error before subscription** (fs ENOENT before the `.on('error')` RPC lands): handled
  by auto-error snapshot/replay (`:2132-2161`, `:3142-3171`); register streams with
  `auto_error_listener: true` (already done for live results, `:2367-2369`).
- **Backpressure vs queue growth:** unbounded inbox if the body pauses slowly → cap or a
  cooperative-await contract (mirror `kOutOverflowCapBytes` honest-failure `:652-661`).
- **Stream outliving body/fiber:** settle-drop kills handlers (`:6696-6713`) so late emits
  are void-freed at source (`:2491-2500`); instance notifications never wake (UAF class,
  `:1938-1945`). New: destroy-on-settle so the *stream* itself is released.
- **Multiple concurrent streams per body:** the inbox is FIFO across all of a body's
  streams — cross-stream relative order is NOT guaranteed and must not be promised; each
  stream needs its own terminal state (`GreenEmbRpcObject` flags).
- **Deadlock ordering:** never take a conduit/inbox leaf lock under `react_mutex_`
  (predicate is atomics-only, scheduler `.cc:518-521`); never take `g_green_mutator_lock`
  in a service path (`:878-882`); keep the registry→inbox one-way lock order (`:1800-1805`).
- **Lost wakeups:** every new wake site needs the timed-predicate backstop discipline
  (`:524-546`, `:3435-3448`).
- **Cross-worker identity:** the instance cache is worker-local (R5, `:3618-3630`) — a
  stream id delivered to a second worker's body is an honest error; streams must be
  registered per owning body (affinity rides registration, `:2274`).

## Verification

- **New harness** (`tests/green-threads-conduit/`): persistent conduit spawn + in-body
  `createReadStream` + `.on('data')` chunk count + `.on('end')`; assert byte-exact
  assembly and terminal-event delivery. Plus a backpressure test (`pause`/`resume`
  honored between chunks) and a **leak test** (fd count before/after a stream outlives
  the body → destroy-on-settle works).
- **Multibyte / UTF-8 straddle:** chunks splitting a multibyte char (reuse the TextDecoder
  stream-mode pattern from the chunked file-stream example).
- **Example payoff:** rewrite `examples/gt_conduit_http_file_stream_example.js` body from
  the `readSync` chunk loop to a true async stream read (`createReadStream` + manual line
  split, or `for await` if an async iterator surfaces).

## Phasing

- **X7.1** — flow-activation pump (persistent topology) + basic `'data'`/`'end'` delivery
  harness → prove in-body `createReadStream` emits. (Smallest first win; validates the
  emission-gap hypothesis before any backpressure work.)
- **X7.2** — `pause()`/`resume()` credit semantics + backpressure harness.
- **X7.3** — terminal lifecycle (destroy-on-settle, EOF sentinel, inert proxy) + leak harness.
- **X7.4** — thin JS driver + example rewrite.

## Bottom line

X7 completes an already-built mechanism. The green-side delivery spine (handler
registration → emb wrapper → ordered per-owner inbox → fiber wake → green invocation)
exists and is proven. What must be built is surgical: (1) a main-side flow-activation
pump, (2) pause/resume credit on top of the inbox, (3) terminal-lifecycle binding,
(4) a thin JS driver. Key files: `src/green_threads.cc` (flow activation at
`EmbRpcServiceInstanceCall`/`EmbRpcRegisterObject`; pause flag in `GreenEmbRpcHandlerCb`),
`lib/green_threads.js` (driver), and possibly a per-stream inbound-credit struct beside
`GreenInboundWork` (`green_threads.cc:211`).
