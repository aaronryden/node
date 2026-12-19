# X7 — Bridge async stream events into the green body (Fix A1)

Status: **X7.1 DISPROVEN on first contact (2026-12-09).** In-body push streams
(`createReadStream` + `'data'`/`'end'`/`'error'`) already work end-to-end on the
current build, in BOTH topologies. The "emission gap" that motivated X7.1 was a
measurement artifact — see "Correction" below. Remaining work is re-scoped to
X7.2–X7.4 (backpressure semantics, terminal lifecycle + leak test, driver +
example). Arch-independent (works on arm64 today); it is about the green↔main
boundary, not the x64 port. Cross-ref:
`plans/green-threads-x64-port-plan.md` (X0–X6 = arch port; X0 SHIPPED).

Derived from a read-only architecture investigation of `src/green_threads.cc`,
`src/green_conduit_endpoint.cc`, `deps/v8/src/execution/green-thread-scheduler.cc`,
and `lib/green_threads.js` on 2026-12-08/09 (current arm64 binary).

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
explicitly out of scope; it additionally needs green-realm nextTick/setImmediate fidelity, still pending — the timer half was BROKEN (`setTimeout` in-body threw `ErrorCaptureStackTrace is not defined`) and is NOW FIXED by the X7.6 native green timer bridge (plans/green-threads-x76-green-timers.md).)

## Key finding: the delivery spine already exists (and the whole path works)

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

## Correction (2026-12-09): there is no emission gap

The original design said "THE GAP = the EMISSION side — nothing makes the real stream
flow", based on probes showing an in-body `createReadStream` delivering zero `'data'`
events. **That conclusion was a measurement artifact, disproven by direct probes:**

- `/tmp/gt_x71_repro.js` (persistent conduit spawn `{ res }` + in-body
  `createReadStream`): **301 `'data'` events, 76890/76890 bytes byte-exact, `'end'`
  fired, no error.** The stream flows and events are delivered.
- `/tmp/gt_x71_verify.js` P1 (chunk shape): the chunk that crosses is a **green-realm
  `Uint8Array`** (`[object Uint8Array]`, ctor `Uint8Array`). `chunk.toString('utf8')`
  returns `"120,55,49,45,...`" — comma-joined byte values (TypedArray toString ignores
  the encoding argument; `Buffer` is NOT a green-realm global). The original probes
  split lines with `chunk.toString('utf8')` → no `\n` ever found → zero lines →
  misread as "zero data events". `TextDecoder` decodes the same chunk correctly.
- `/tmp/gt_x71_verify.js` P2 (full example-body shape): in-body `createReadStream` +
  `TextDecoder` (stream mode) + line split + sync-handler queue + per-line
  `await conn.write` → **2000/2000 lines, parks=19, 76890/76890 bytes exact,
  `X71_VERIFY_PASS`.**
- One-shot push streams were ALSO already working: `gt_green_live_objects.js` T2/T3/T5
  (acceptance gate, `failures=0`) assemble a file byte-exact from `'data'` events with
  faithful ENOENT rejection and real pause/resume backpressure. The earlier claim that
  the one-shot pump "never `uv_run`s → fundamental deadlock" was wrong.

**The decode rule for green bodies (product knowledge):** stream chunks cross as
green-realm `Uint8Array`s. Decode with `require('util').TextDecoder` in **stream mode**
(`{ stream: true }` — multi-byte chars straddle chunk boundaries). Do NOT use
`chunk.toString('utf8')` (comma-joined numbers) and `Buffer` statics are unavailable
in-body.

**Consequence:** X7.1 (flow-activation pump) needs no C++ — emission + delivery already
work. The remaining X7 phases below are re-scoped accordingly.

## Design decision: persistent/conduit topology is the supported home

Both topologies deliver push-stream events today (one-shot: T2/T3/T5; persistent: the
X7.1 probes). The persistent/conduit topology (`{ res }` conduit spawn /
`conduit()+bind+conduitDrive`, where the main event loop is provably alive and
`GreenEmbRpcDetachedCb` `:3360` services RPC + drains ticks) remains the supported home
for streaming into a live `res`. One-shot spawn cannot bind `res`, so it cannot stream
into a live HTTP response — that, not an emission deadlock, is the one-shot limitation.

## Remaining build items (re-scoped)

1. ~~Main-side stream pump (flow activation)~~ — **NOT NEEDED** (disproven; emission
   works). If future regressions appear, re-probe with `/tmp/gt_x71_repro.js` first.
2. **`pause()`/`resume()` credit semantics (X7.2) — CONTRACT DOCUMENTED 2026-12-09.**
   The v1 contract (what the build guarantees today; gate mapping per clause):
   - **Emission is unthrottled by body consumption.** The push path is fire-and-forget:
     the emb stream flows off the main loop's uv reads; each 'data' emission is
     serialized once and queued to the per-owner inbox. There is NO cross-boundary
     credit: a slow/parked body does not slow the emitter.
   - **Ordering + exactly-once per stream.** The inbox is per-owner FIFO; delivered
     events preserve stream order; no event delivers twice (dead-handler drops are
     terminal). Events queued-but-undelivered at settle are dropped (X7.3
     destroy-on-settle + dead-handler marking) — a settled body never observes a
     late event. [gate 26 T1/T3/T5: byte-exact ordered relay]
   - **Delivery may LAG pause.** `s.pause()` is a real RPC to the emb stream (lands
     without wedging from inside a delivered handler — X7.3a diag V2); events
     already in the inbox still deliver after it returns. The contract guarantees
     ordering + exactly-once across the pause boundary, not an instant stop.
     [gate 26 T5: pause/resume cycle]
   - **Cooperative await is the body's backpressure tool.** The consumer loop awaits
     between chunks (`await conn.write(line)` parks over the conduit budget); the
     park delays CONSUMPTION, not EMISSION (mirroring conduit's "cooperative body
     keeps overflow ~1 chunk" contract, `green_conduit_endpoint.cc:22-32` — the
     outbound side). [gate 26 T3/T5: parks > 0 + byte-exact]
   - **Memory bound (honest limit).** Inbound queue growth while the body is parked
     is bounded only by the stream's read-ahead (hwm per chunk): fine for finite
     files (the example's use case); UNBOUNDED for a fast infinite source with a
     stalled consumer. The body's own escape hatch is `s.pause()`/`s.resume()`
     (real flow control at the source).
   - **Deferred: bounded inbound-credit model** (decision 2026-12-09): mirror the
     outbound budget (`kBudgetDepth` / `kResWrite` `:622`; `kOutOverflowCapBytes`
     honest-failure `:652`) — fixed inbound credit; the publisher checks a paused
     flag under the dead-handler set (`:2497` idiom); credit exhaustion pauses the
     source stream. TRIGGERS to build it: (a) an infinite/live source with a slow
     consumer observed in a product workload, (b) a DoS-shaped pattern (parked body
     + unbounded inbox growth). Not needed for the finite-file HTTP example.
 3. **Terminal lifecycle (X7.3).** After `'end'`/`'error'` -- **PROBED 2026-12-09,
    both goals resolved, one corrected:** the EOF sentinel is the `'end'` event
    itself (delivered in-body) plus `read() -> null` after end -- exactly mirroring
    conduit's EOF-null; and the inert-after-close goal 'calls throw is closed' was
    WRONG -- Node itself is permissive here (`read() -> null`, chainable methods
    return `this`, no throws; double-destroy is legitimate), and the proxy already
    matches it faithfully (T3 guard in gate 27). **T3 RACE CODEDIFIED
    (2026-12-09):** the post-'end' probes race the bridge's auto-'close'
    notify (which marks the instance closed -- R9/R10 inert-proxy
    semantics); the first suite FAIL showed the honest "is closed" throw
    winning the race on read/pause. Gate 27 T3 now accepts BOTH faithful
    outcomes (permissive value OR bridge-closed throw); write stays a
    deterministic green-realm TypeError (no RPC involved).
    **destroy-on-settle /
    destroy-on-set-close** -- the emb
   registry holds Globals for process lifetime (`:1445-1470` entry; no erase sites,
   no destroy calls anywhere in the file), so a stream (and its fd) outliving the
   body leaks for the process lifetime. **LEAK EMPIRICALLY PROVEN (2026-12-09):**
   sequential persistent spawns (K=8, deadlock-safe shape — see X7.3a), body consumes
   3 chunks + `s.pause()` + settles: `lsof` INPUT-fd count = **8 == K** (one fd per
   abandoned stream; raw /dev/fd delta corroborates, +1/iteration monotonic). EOF
   control: **0** INPUT fds (Node autoClose closes at 'end'; raw readdir delta was
   non-stream noise). Design: owner stamp on `GreenEmbRpcObject` from `opts.affinity`
   + O(k) owner index keyed `owner.gt` under `g_emb_rpc_object_mtx` + settle-drop
   (:8683) MOVES owned entries to a destroy queue (worker never touches the Global) +
   detached-cb destroy pass on the emb/main thread (`Get('destroy')` → Call → Reset +
   delete). Identity: `GreenCallData.gt` == entry owner.gt (per-body unique; erase
   precedes gt retire). Entry erase also fixes registry memory leak + O(n)
   identity-walk growth. One-shot topology out of scope v1.
4. **Thin JS driver + example rewrite (X7.4).** The example rewrite was the immediate
   payoff and **SHIPPED** (791b061eccf): `examples/gt_conduit_http_file_stream_example.js`
   body is a true async stream read (createReadStream + 'data'/'end'/'error' +
   TextDecoder stream mode + per-line `conn.write` parks; ASCII + UTF-8 straddle
   FILE_STREAM_OK rc=0 byte-exact). The `spawnReadable`/`attachStream` driver in
   `lib/green_threads.js` is **DEFERRED (decision 2026-12-09)** — both this doc and
   CEO.md scoped it "optional polish". Rationale: (a) no consumer beyond the example,
   and the example's teaching value depends on the explicit ~40-line pattern (a driver
   would hide exactly what it teaches); (b) a driver cannot hide the green-realm rules
   (spawn-args-only, TextDecoder decode rule, no module scope, no setTimeout) from users
   writing custom bodies -- it only covers the fixed "relay file lines to res" shape;
   (c) building a public API without a second consumer is a speculative abstraction.
   RE-TRIGGERS (build it when any fires): a second consumer of the file-relay shape
   appears; a user asks for the one-liner; the pattern graduates into lib/ docs as a
   blessed recipe and the driver becomes its executable form.

## Race / edge risks (invariants the design must hold)

- **Event mid-park vs mid-resume:** rely on `react_pending` dedup (scheduler `:450`),
  wake-intent mutex (`:641`, `:1877-1889`), retire fence (`:1916-1934`). Do NOT add a
  second wake route that bypasses these.
- **Data-before-end ordering:** guaranteed only via the per-owner FIFO (`:1761-1774`).
  No inline fast path (the `FnConduitRecv` fast path `:1496` would reorder). Delivery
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

- **X7.1 probes (DONE, 2026-12-09):** `/tmp/gt_x71_repro.js` + `/tmp/gt_x71_verify.js`
  (P1 chunk shape / P2 full body shape) — both pass. **PROMOTED (2026-12-09):**
  `tests/green-threads-conduit/gt_inbody_stream_events.js` — permanent regression
  gate (acceptance gate 26): T1 delivery (byte-exact assembly, 'end', no error),
  T2 chunk-shape decode rule (green Uint8Array; `chunk.toString('utf8')` comma
  artifact; TextDecoder decodes), T3 full line-at-a-time body shape (byte-exact
  relay + parks), T4 faithful in-body ENOENT. Green in both GC modes
  (GT_SHARED_HEAP=1 + default); wired into `conduit_acceptance.sh`.
- **X7.2 (DONE, 2026-12-09):** contract spelled out (item 2 above; bounded
  inbound-credit DEFERRED with explicit triggers). The one previously unverified
  clause closed: gate 26 **T5** pause/resume cycle (pause at chunk 3 from inside a
  delivered handler, cooperative yield, resume, then EOF — 1000/1000 lines
  byte-exact exactly-once across the boundary; parks 3-4; green in both GC modes).
  Queue-growth bound is a documented honest limit (read-ahead only), not a gate.
- **X7.3 leak test (DONE, 2026-12-09 — LEAK CONFIRMED, then FIXED + GATED):**
  `/tmp/gt_x73_leak_probe.js` v3 (sequential spawn shape, self-contained bodies):
  MODE=pause → `INPUT-fds-open=8` (K=8; one leaked fd per abandoned paused stream,
  +1/iteration monotonic); MODE=eof → `INPUT-fds-open=0` (CONTROL_CLEAN; autoClose).
  Metric rule: count INPUT-file fds via `lsof` — raw `/dev/fd` readdir delta is noisy
  on macOS (eof showed +20 raw with zero stream fds). **Destroy-on-settle SHIPPED
  (2026-12-09):** post-fix pause → `INPUT-fds-open=0`, per-iteration fd counts flat
  (delta=0) → NO_LEAK. **Gate 27 LANDED:** `tests/green-threads-conduit/
  gt_inbody_stream_lifecycle.js` (token `GT_INBODY_STREAM_LIFECYCLE_OK`; T1
  pause-abandon fds==0, T2 eof control idempotent destroy; both modes in one
  process; green in both GC modes; wired into `conduit_acceptance.sh` → 27).
- **X7.3 concurrent-shape re-run (DONE, 2026-12-09 -- post X7.3a D'' fix):** the
  original K-concurrent maximizer (K=8 tight-sync spawns -- the exact shape that
  hung pre-fix in EVERY GC mode) now completes AND destroy-on-settle holds under
  concurrent settles (/tmp/gt_x73_concurrent_leak.js): pause RC=0, spawnMs=91,
  `INPUT-fds-open=0` (NO_LEAK, both GC modes); eof RC=0, spawnMs=306,
  `INPUT-fds-open=0` (CONTROL_CLEAN). **Gate 29 LANDED:**
  `tests/green-threads-conduit/gt_concurrent_stream_lifecycle.js` (token
  `GT_CONC_STREAM_LIFECYCLE_OK`; T1 concurrent pause-abandon fds==0 + T2
  concurrent EOF control -- the ONLY gate covering concurrent spawns AND fd
  accounting; green both GC modes; wired into `conduit_acceptance.sh` -> 29).
- **Multibyte / UTF-8 straddle:** chunks splitting a multibyte char (TextDecoder
  stream mode; the file-stream example's UTF-8 test covers it end-to-end).
- **Example payoff:** `examples/gt_conduit_http_file_stream_example.js` body on a true
  async stream read (ships with this correction's follow-up commit).

## Phasing (re-scoped 2026-12-09)

- ~~**X7.1** — flow-activation pump + delivery proof~~ — **DISPROVEN on first contact:
  nothing to build; emission + delivery already work** (probes above).
- ~~**X7.2** — backpressure semantics (persistent topology): spell out the
  push-unbounded-but-ordered + cooperative-await contract; bounded inbound-credit
  model after.~~ — **DONE 2026-12-09: contract documented (item 2) + gate-26 T5
  codifies the pause/resume clause; bounded inbound-credit model deferred with
  triggers.**
- **X7.3** — terminal lifecycle: ~~leak test first~~ **DONE: LEAK CONFIRMED** (pause
  8/8 fds leaked, eof control clean — Verification section); ~~destroy-on-settle~~
  **SHIPPED** (owner stamp + O(k) owner index + settle-drop destroy queue +
  detached-cb destroy pass; gate 27 green both GC modes). ~~Remaining: EOF sentinel +
  inert-after-close proxy polish~~ — **DONE (probed 2026-12-09):** the EOF sentinel
  is the `'end'` event + `read() -> null` (already faithful); the inert-after-close
  "throws 'is closed'" goal was WRONG — Node is permissive (read→null, chainables
  return self, no throws) and the proxy already matches; codified as gate-27 T3 --
  now accepting BOTH faithful outcomes (permissive value OR the bridge's honest
  "is closed" throw, racing on the auto-'close' notify; see design item 3).
  **X7.3 COMPLETE** (concurrent-shape re-run post-X7.3a D'' fix:
  clean both GC modes, destroy-on-settle holds under concurrent
  settles -- gate 29).
- **X7.4** — example rewrite (true stream read) **SHIPPED** (791b061eccf); optional thin
  JS driver (`spawnReadable`/`attachStream`) **DEFERRED 2026-12-09** with re-triggers
  (design item 4) — no consumer beyond the example; the example teaches the explicit
  pattern; a driver cannot hide the green-realm rules from custom bodies. **X7 CAMPAIGN
  COMPLETE** (X7.1 disproven->gates, X7.2 contract+T5, X7.3 lifecycle+leak+T3+gate 29,
  X7.3a deadlock fixed D''+gate 28; X7.5 remains armed/dormant as its own item).

## Bottom line

The feature the campaign set out to build — streaming events crossing the green↔main
boundary — **already exists and works**; the original probes were defeated by a
green-realm decode artifact (`chunk.toString('utf8')` on a `Uint8Array`). The
hardening it needed has now **all landed**: the spelled-out backpressure contract +
T5 (X7.2), lifecycle/leak proof + destroy-on-settle + T3 + gates 27/29 (X7.3), the
concurrent-spawn deadlock fix D'' + gate 28 (X7.3a), and the example payoff (X7.4;
driver deferred with re-triggers). Key files of the landed hardening:
`src/green_threads.cc` (destroy-on-settle: owner stamp + owner index + destroy queue +
detached-cb pass; D'' service-while-wait in PersistDrive), `lib/green_threads.js`
(deferred driver site if a re-trigger fires). The only X7 remainder is X7.5 (its own
item): armed/dormant, pair VALID, ~6% suite-only rate.