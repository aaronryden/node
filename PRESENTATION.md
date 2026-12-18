# Green Threads — Node's First-Class Parallel Async Workers

**Fork:** `node-v26` · branch `feature/green-threads` · V8 embedded at `deps/v8/`
**One worktree, two projects:** every V8 and Node change lives together, verified together.
**Status:** mission queue complete; campaigns through 2026-12-15 shipped, verified, pushed.

---

## 1. The elevator pitch

Node's concurrency story is fractured. If you need real parallelism today you choose between
`worker_threads` (heavy isolates, message-passing only, no live objects, awkward ergonomics),
`cluster` (process-level, coarse), or exporting the workload to another language. Every option
forces you to contort your architecture around the runtime.

**Green threads change that.** In this fork you write an ordinary `async function`, spawn it,
and it runs as a **cooperative green-thread worker on a real OS-thread pool** — true parallelism,
suspend/resume on its own isolate — while being able to `require()` any system library, message
the main event loop over a port pattern, and stream with backpressure. One mechanism. No hatches.
Everything below is proven by executed gates, never by inspection.

```js
const g = require('green_threads');
const { promise } = g.spawn(fetchAndParseStory, [fetchPage, id, title, url], {});
promise.then((row) => res.write(JSON.stringify(row) + '\n'));
```

That one-liner fans out one green thread per item, on the `GT_NUM_WORKERS` OS pool, with the
body running real Node APIs and the result streaming back over a structured-clone boundary.

---

## 2. Before: the problem landscape (plain English)

| Area | Before |
|---|---|
| Parallelism | `worker_threads` = full isolate per worker (heavy, slow startup, message-passing only). `cluster` = processes. No cooperative fibers, no µs-scale switching. |
| `require` in workers | A green body's `require` was a bridge that ran module code **on the main-realm thread** (serialized across all bodies) and resolved relative paths against `process.cwd()` — not the module's directory. `import()` inside a body: universally `Not supported`. |
| Module-scope helpers | Functions defined at module scope did not survive the closure lift into a body — every helper had to be re-declared inline (a DX wart we documented as P1). |
| TLS from a second thread | **Process abort.** `has_cleanup_hook` is `thread_local`, but the cleanup registration is per-Environment: a first TLS handshake from a second thread double-inserted `(CleanupRootCertStore, nullptr)` → `CHECK_EQ` abort in `cleanup_queue-inl.h:24`. Any green-thread HTTP client work was a loaded gun. |
| Spawn boundaries | The persistent (conduit) drive was main-thread-only **by comment** — nothing enforced it; a worker-thread spawn could arm an RPC handle on the wrong loop. |
| Streaming servers | One-shot `spawnAll` returns all-at-once (kills streaming); in-body `fetch` parks on undici internals; nothing demonstrated a fully streaming, multi-worker HTTP server. |
| Errors across the boundary | Thrown `Error`s marshalled as `{}` (non-enumerable props dropped by the structural copy). |

---

## 3. What we built (architecture)

```
                        ┌──────────────────────────────────────────────┐
                        │           MAIN THREAD (event loop)           │
                        │  undici/fetch · http server · Environment    │
                        │  RPC service · settle delivery · TLS store   │
                        └───────▲──────────────────────┬───────────────┘
                                │ structured clone     │ spawn / settle
                                │ (messages, results)  │
   ┌────────────────────────────┴──────────────────────▼───────────────┐
   │                      GREEN THREAD RUNTIME                         │
   │                                                                   │
   │   pump thread ──► drive passes ──► mutator lock ──► GC protocol   │
   │                                                                   │
   │   OS pool (GT_NUM_WORKERS, default 2; we run 4):                  │
   │   ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐│
   │   │ worker 0    │ │ worker 1    │ │ worker 2    │ │ worker 3    ││
   │   │ own isolate │ │ own isolate │ │ own isolate │ │ own isolate ││
   │   │ ┌─────────┐ │ │ ┌─────────┐ │ │ ┌─────────┐ │ │ ┌─────────┐ ││
   │   │ │ body A  │ │ │ │ body B  │ │ │ │ body C  │ │ │ │ body D  │ ││
   │   │ │ own     │ │ │ │ own     │ │ │ │ own     │ │ │ │ own     │ ││
   │   │ │ realm + │ │ │ │ realm + │ │ │ │ realm + │ │ │ │ realm + │ ││
   │   │ │ fiber   │ │ │ │ fiber   │ │ │ │ fiber   │ │ │ │ fiber   │ ││
   │   │ └─────────┘ │ │ └─────────┘ │ │ └─────────┘ │ │ └─────────┘ ││
   │   └─────────────┘ └─────────────┘ └─────────────┘ └─────────────┘│
   └───────────────────────────────────────────────────────────────────┘
```

- **One mechanism:** native spawn is the only async-parallel surface. Conduit streaming is a
  feature layered on top (backpressure over the same port), never a second drive path. The legacy
  sync-spawn path and legacy require bridge are **deleted** — RPC is the only require path.
- **Per-body isolation:** each body gets its own realm on a per-worker isolate; arguments are
  relocated copies (mutation isolation proven by address comparison); results cross back as
  structured clones with faithful Error reconstruction.
- **Bridges:** emb↔body RPC (require, timers, markers), MessagePort-style messaging, conduit
  channels (`conn.read`/`conn.write` park the fiber on budget; `drain` reactivates it).

### Spawn lifecycle (one-shot)

```
main thread                       pool worker                     notes
───────────                       ───────────                     ─────
g.spawn(body, args)
  ├─ closure lift ───────────►    free vars + markers captured
  ├─ prime ─────────────────►     SetupAndRunGreenAsyncBody
  │                                ├─ own realm per body (green_threads.cc:12850)
  │                                ├─ body fiber runs on the worker's OS thread
  │   ◄─────────────────────── ├─ await / RPC / timers suspend+resume
  │        settle (structured    ├─ return value or throw
  │        clone, Error recon)  └─ finishedAt stamped
  └─ promise settles ──► row streams out (NDJSON) — progressively
```

### Conduit backpressure (byte-exact)

```
body ──conn.write(chunk)──► out_pipe ──► relay ──► res.write(chunk)
  ▲                                                  │
  │              'drain' event ◄─────────────────────┤ socket buffer fills
  │                                                  ▼ res.write → false (HINT)
  └── fiber PARKS ◄── budget exhausted ──  chunk stays buffered, written ONCE
      (rearmed on real drain; no blur-through, no re-write)
```

---

## 4. The journey (commit chain, oldest → newest of this arc)

| Era | Commits | What shipped |
|---|---|---|
| Foundation | `37f957e8939` → `643824e758c` | RPC bridge → green spawn spine → live objects/object bridge → **THE FLIP** (require-ing async bodies run green by default) → endgame: sync spawn path + legacy require bridge **deleted** |
| Hardening campaigns | `139421a99ee` → `0f0752579fa` | settle fidelity, lost-wake hangs, rc=1 family, DisallowJS FATAL, class-def UAF, hygiene, DX polish, relay over/under-landing, P2 group |
| X-series | `3a116f71fb1` → `aa2f8757ba5` | green timers (X7.6), x64 port (X1–X5), stream-bridge truth (X7), persistent-spawn deadlock cure (X7.3a D''), **X8 pool-aware conduit drive** (one mechanism, pool actually used) |
| Fix C (X7.5 endgame) | `e5c36d5e9b1` → `ea70d6a9dc6` | context-switch seam **proven in-V8** (F1) + full AAPCS64 capture + deopt proof (F2) |
| Real-world demos | `6c8a3f449da` → `1ca10e3f8ce` | HN fetch spider (one GT per story) → threadId binding + scheduling logs → conduit marker auto-resolve → **streaming HN HTTP server** |
| Guard + crypto | `a9fc4ca52fe` → `172fe7cd522` | owning-boundary guards → **per-Environment root cert store** (Codex-approved over 5 plan rounds + 2 review rounds) |
| In-body require | `b010e09d34b` | **Tier-1 source-feed hybrid bridge** — `require('./util')` compiles and runs on the body's OS thread |
| Showcase polish | `cbda2f622b2` → `fdbe4f146f0` | streaming example adopts in-body require + `GT_LOG` tracing; banner → stdout |

Full campaign records live in `CEO.md` (items 1–21); designs in `plans/`.

---

## 5. Deep dives — every problem we hit, why we chose the approach

### 5.1 The cross-thread TLS abort (flagship correctness campaign)

**Problem.** Two threads sharing one Environment → duplicate `(CleanupRootCertStore, nullptr)`
cleanup registration → `CHECK` abort (`cleanup_queue-inl.h:24`). Green-thread HTTP clients make
this reachable on the first handshake from any second thread.

**Why this approach.** A Codex consult (gpt-6-sol) adjudicated the options: the borrowed-store
idea (B1) does **not** fix the race; the per-Environment side table (B2) does. Plan v5 was
**APPROVED after 5 review rounds** — each round cured a real defect:

- Round 1 found the borrowed-pointer gap at the install sites → the fix became an
  **owned-reference acquisition API**: `AcquireRootCertStore` makes acquire+`up_ref` atomic
  under the state mutex, so a concurrent reset can never hand out a dying store.
- Round 4 fixed the ownership accounting: `ResetRootCertStoreForEnv(env, certs)` takes a
  **per-slot distinct-owned-X509-ref contract** (aliasing one reference into two slots is a
  caller-contract violation), making the defensive-duplicate rule unconditionally safe.
- The P0 hard gate (§4.5 teardown exclusivity) had to be **proven, not assumed** — and the proof
  surfaced a real gap: the persistent drive was main-thread-only *by comment* (Row 2b). That
  became the guard commit (`a9fc4ca52fe`, +260/−4): owning-boundary guards on the emb RPC
  entries, landed **first** (user's choice), closing the boundary by construction before the
  crypto change touched it.

**The design.** A `unordered_map<Environment*, RootCertStoreState*>` side table + table mutex;
lock order table → state, never the reverse; no V8 calls under any lock; comparison sites stay
borrowed and advisory (worst case = one extra private copy, **never a UAF** — plan §4.4).

```
AcquireRootCertStore(env)      → owned ref; acquire + up_ref atomic under state mutex
ResetRootCertStoreForEnv(env, certs) → rebuilds the slot; per-slot distinct-owned refs
GetOrCreateRootCertStore(env)  → borrowed, comparison-only (unchanged contract, comments added)
```

**Verification (all executed).**

| Gate | Result |
|---|---|
| Layer-1a hermetic cctest (TDD) | **RED pre-fix**: exit 134, SIGABRT at `cleanup_queue-inl.h:24` → GREEN post-fix |
| `NodeCrypto*` cctests | 7/7 |
| Full cctest suite | **194/194** |
| Layer-2 JS family (`test-tls-set-default-ca-certificates-*` ×10 + openssl-ca-options) | 11/11, extended 14/14 |
| TLS/HTTPS/openssl sweep | **280/280 — "All tests passed"** |
| Conduit acceptance kill-gate | ALL_GREEN 30/30 |
| Layer-3 main-agent repro | DIAG4_OK — 4 handshakes, one Environment |

**The sign-off fight (why evidence beats authority).** An independent Codex implementation
review returned **REVISE** with two blocking findings: a claimed UAF in the concurrent-reset
test, and a claimed post-reset mutation hazard at the comparison sites. We did not comply blind
and did not dismiss — we verified against source:

- *Finding 1* hinged on `X509_STORE_add_cert` stealing the caller's reference. The bundled
  OpenSSL source disproves it: `x509_store_add` (`deps/openssl/openssl/crypto/x509/x509_lu.c:386-426`)
  calls `X509_OBJECT_up_ref_count` **before pushing** (:404) — the store holds an independent
  reference. Under stealing semantics the *production* code would have been double-freeing for
  years (the pre-fix upstream pattern is identical), and the flagged test would crash
  deterministically at iteration 2. It passes 100/100 iterations with exact-count assertions.
- *Finding 2* described behavior in **byte-identical pre-existing code** (old
  `a9fc4ca52fe:1772-1783` vs new `:1966-1985` — comments only; QUIC comparison lines are
  unchanged context). The plan's §4.4 explicitly anticipated the scenario ("keeps
  sharing/holding the OLD store") and its safety claim is memory safety — which holds.
  Hardening it is a documented follow-up, not a blocking defect.

Round 2 verdict: **APPROVED — both findings CONCEDED** ("I relied on the wrong ownership
model"). The residual trust-isolation concern is logged as a follow-up, not silently dropped.

### 5.2 In-body `require` — making modules load where the work runs (Tier-1)

**Problem.** A green body's `require` was emb-RPC-only: module code ran on the **main-realm
thread** (serialized across bodies), relative specifiers resolved against `process.cwd()`, and
`import()` was universally `Not supported` in-body. The DX: every helper had to be re-declared
inline in every worker.

**The probe lineage (evidence before design).**

| Probe | Finding |
|---|---|
| boundary probe | `require('node:os')` works in-body — but module-scope free variables don't lift (`decodeEntities is not defined`); `__dirname`/`__filename`/`require.main` all `undefined` in-body |
| where_probe | required-module functions execute on the **main-realm thread** (`helperThread === mainT`, `helperRanOnBodyThread false`) — via the RPC bridge (`EmbRpcServiceRequire` → bare `loader(name)` call, `green_threads.cc:1386-1390`) → cwd-based relative resolution |
| import probe | **all** `import()` forms → `Not supported`; root cause: zero ESM wiring in `green_threads.cc` (Node wires the host callback in `module_wrap.cc:1220-1234` during bootstrap; green isolates never go through it) |
| feedin probe | module source passed as a **string** + compiled via a Function wrapper **EXECUTES IN-BODY** (`here().t === bodyT` → `ranOnBodyThread: true`); injected bridged `require` auto-falls back to RPC for native deps; ESM *syntax* fails (`Unexpected token export` — needs C++ `V8::Module` machinery) |

**Why this approach.** Three scales were on the table:

- **Scale 1** (one-line loader-binding fix): fixes relative resolution but module code still
  runs on emb — not the prize.
- **Scale 2** (Design A: own-heap Node isolate per body — the AGENTS.md non-negotiable #3
  endgame): subsumes everything, but it is a large bootstrap project.
- **Tier 1 (chosen)**: a **hybrid source-feed resolver in the require bridge itself**. Every
  mechanism is already proven (lift compiles source in-body; strings round-trip over the
  structured-clone wire; the RPC channel exists) — so the magical UX ships *now*, and Design A
  subsumes it later without UX churn. The magic belongs in the bridge, not in user code or a
  build step: the developer writes `require('./util')` and nothing else.

**The design.** Emb-side classification via the captured anchor module:

```
worker body: require('./util')
        │
        ▼
  ┌──────────────────── classify (emb side) ────────────────────┐
  │ node:* / internal / native / .mjs / .json → RPC path UNCHANGED│
  │   (module code runs on emb realm — the only safe place for   │
  │    native-binding modules)                                    │
  │ userland .js / .cjs → FEED path                               │
  └──────────────────────────┬────────────────────────────────────┘
                             ▼
   emb reads the source (real fs; resolution base = CALLING module's dir)
                             │
              {kind:'source', path, source, name}
              (rides the existing structured-clone wire — NO wire change)
                             ▼
   body compiles (v8::Script::Compile — RelocateFunction precedent, x25-safe)
   in a CJS wrapper + injected hybrid require (deps recurse through
   the same bridge) + per-body registry (register-before-run; cycles
   settle with partial exports; failed loads EVICTED, mirroring loader.js)
                             ▼
   real in-body exports — module code runs ON THE BODY'S OS THREAD
```

Bonus: the **capture extension** (rooting the embedding isolate + ctx unconditionally, anchoring
`globalThis.module`) also cured a **pre-existing hang** — in-body `require` under `node -e`
blocked forever because the pump gated on an empty ctx persistent. Test T2 now proves it.

**Honest borders (documented, not hidden):** native modules stay emb-side; ESM syntax needs the
C++ module machinery (Design A / follow-up F2); per-body copies mean module state diverges
between bodies (fine for pure helpers — a contract for stateful singletons); `.js` under
`"type":"module"` packages now feed and surface a SyntaxError envelope (F5); shebang sources
fail compile (F6).

**Verification.** T1–T12 green (including the thread discriminator — fed module code answers
with the **body's** `g.threadId()`, which an RPC-bridged module could not fake); green suite
**18/18**; conduit **30/30**; full cctest **194/194**; independent reviewer subagent:
**VERDICT APPROVED**, §3.6 GC-safety invariant holds (feed path is strings/JS objects only — no
emb handle reaches the body isolate). 9 non-blocking review findings adjudicated: 2 fixed
in-commit (registry eviction on failed load; T6 subdirectory discrimination), 2 documented,
5 accepted. Commit `b010e09d34b`: 15 files, +1264/−92.

### 5.3 A fully streaming, multi-worker HTTP server (the showcase)

**Problem.** Prove the whole stack on a real workload: an HTTP server whose response streams
item-by-item while green workers fetch and parse in parallel on distinct OS threads.

**Why one-shot spawns, not `spawnAll`.** `spawnAll` returns all-at-once — the rows could not
stream. One-shot spawns settle **per story**, so each row lands the moment its GT finishes:
the first row arrives hundreds of ms before the last. That is the difference between a
streaming response and a buffered one.

**Why the main-realm fetch marker.** In-body `fetch` parks on undici internals (the internal
module is unreachable from the green realm). The sanctioned pattern: a `{kind:'fn'}` marker
closure resolved into a live callable in the body, fetching on the main realm's real event loop:

```js
const fetchPage = (url) =>
  fetch(url, { headers: { 'user-agent': UA }, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) })
    .then((r) => r.text().then((text) => ({ status: r.status, text })));
```

**Why NDJSON relay.** One `res.write(JSON.stringify(row) + '\n')` per settled body — the client
sees `meta` immediately, then story rows in **settle order** (not story order — proof of real
progressive streaming), then a summary with the body-thread histogram.

**The in-body require adoption (Tier-1's first consumer).** The story worker's HTML helpers now
live in a sibling module and are required *inside the body*:

```js
async function storyWorker(fetchPage, id, title, url, commentsUrl, maxText) {
  const startedAt = Date.now();
  const { toRawText, extractTitle } = require('./gt_hn_stream_server_utils');
  // ... fetchAndParse('article'), fetchAndParse('comments'), self-post reuse ...
  return { id, title, url, article, comments, thread: g.threadId(), startedAt, finishedAt: Date.now() };
}
```

`examples/gt_hn_stream_server_utils.js` is pure JS, dependency-free — exactly what the feed
bridge wants. The require sits **inside the worker** because module-scope bindings do not
survive the closure lift (the documented P1 wart — now mitigated for userland files by Tier-1).

**Measured (live HN, `GT_NUM_WORKERS=4`, limit=4):**

```
 ms   0     100    200    300    400    500    600
      │      │      │      │      │      │      │
meta  ●(+83)
row1            ●(+176)  thread 1038417310   article+comments parsed in-body
row2                  ●(+239)  thread 599079043
row3                              ●(+405)  thread 2424967602
row4                                        ●(+578)  thread 1798082306
summary                                                 ●(+578)  ok=4/4
      └── first row lands 402 ms before the last — genuine progressive streaming ──┘
```

4 rows → **4 distinct native thread ids** → the fan-out truly ran on 4 parallel OS threads.
8/8 TLS fetches OK. `GT_LOG=1` adds a timestamped event timeline (start / before fetch / fetch
done / extract / finish / row sent) from one main-realm clock; with `GT_LOG` off the body-side
log is a no-op — **zero RPCs**.

**Performance questions, answered with data (cold-vs-warm experiment).**

- *Are the OS threads/isolates warmed?* **Yes.** Worker isolates are cached across requests
  (`green_threads.cc:5518` reuse path; "never Disposed between runs" `:5766`); one-time Genesis
  ≈ 3.5 ms/isolate. Cold request: meta→first-start 29 ms; warm: 18 ms — the ~11 ms delta is the
  one-time Genesis, nothing else.
- *Why the ~45 ms fan-out spread?* Per-body **own-realm setup** (`SetupAndRunGreenAsyncBody
  :12850`) — recurring by design (isolation costs a realm), and small next to 73–834 ms network
  fetches. The GT_LOG 'start' stamps also carry RPC round-trip skew; real body-start skew is
  tighter.
- *Is anything slower than it should be?* No — request-to-request total variance (800 vs
  1123 ms) was pure HN network variance (row spread 319 vs 915 ms), not runtime.

### 5.4 The hardening campaigns (foundation cures — each with its evidence)

| Problem | Root cause | Chosen approach — and why | Evidence |
|---|---|---|---|
| Errors arrive as `{}` | Error props are non-enumerable; structural copy drops them | Faithful recon at the one-shot settle boundary (same recipe as the persist path) — not a new serialization | `test-green-threads-concurrency.js` rc=1 → rc=0 (hypothesis held) |
| Lost-wake hangs (H2/H3) | Registration lands after the drive pass scanned; platform drops `notify_all` under contention | **Flag-only** `g_persist_wake` + bounded 50 ms cv re-check. Why flag-only: calling `ReactivateGreenThread` from the worker's own pass is the EINVAL class — isolation-proven **0/10 flag-only vs 1/5–3/5 with reactivation** | 0 hangs across 256 stress + 76+ sequential runs (pre-fix: 1/16, 3/40, 6/80, 5/96) |
| Second-drive wedge | Round-2 spawnAll runs inside `RunMicrotasks` → V8's per-queue re-entrancy guard silently no-ops checkpoints → settle never publishes → main joins forever | Settle reactions ride a dedicated hidden Context with a **private kExplicit MicrotaskQueue**. Why not the public API: `SetMicrotaskQueue`'s ApiCheck is unsatisfiable on any thread touching emb during a drive — two FATALs proved it | `r9_min.js` 10/10; new `settle:second-drive` gate T1–T4 |
| rc=1 blur-through under stress | Item-3 fix invalidated the resolve precondition: registration self-wakes run passes with **no capacity info** → unconditional resolve let the body blur through the whole outbound stream | **Capacity-gated resolve via drain generation** — snapshot the generation *under* the outbound mutex with the park decision; resolve only on abort / terminal close / real drain | worker rc=1: 15/160 pre-fix → **0/160**; stress2 80/80 |
| DisallowJS-scope FATAL (~0.3–0.4% of extreme-load trials) | Main runs `Heap::CollectGarbage` on a green isolate while a drive worker checkpoints JS on it; GC takes no mutator lock | **Foreground-drain gate** — green-isolate drains DEFER while a pass holds the lock; main never blocks (it is the sole RPC servicer) | 0 across ~1120 post-fix trials vs ~2/18 procs pre-fix |
| Class-definition UAF FATAL | Prime window ran **without** an AlwaysAllocate GC-free window → background scavenge relocated fresh class maps → stale map pointers | Arm AlwaysAllocate over all green isolates for the whole prime loop (heap grows instead of collecting) | **0 crashes / 1200 heavy trials vs 8/8 sibling crashes pre-fix**; 0 scavenges inside any of the 1200 prime windows (direct suppression proof) |
| Relay OVER-landing (+24K–+53K bytes on the wire) | `res.write() === false` is a backpressure **HINT** — the chunk is already buffered — but the relay retained it via `pending.slice(i)` and re-wrote it on drain | `pending.slice(i + 1)` — advance past the buffered chunk. Three test mocks that "reject-on-false" (a contract no real Writable implements) were corrected to faithful buffer-on-false — **they had masked the bug** | byte-exact gate across fast/1M/2M throttling; proven non-vacuous by revert→rebuild→restore (buggy binary FAILED +53248/+20480; restored PASSED); wire: 4,124,672 B observed pre-fix vs 4,096,000 nominal → EXACT |
| Relay UNDER-landing (6-parallel throttled clients) | A **named** function expression `pending()` shadowed the closure array → returned function **arity (0)**; other streams' global drain-gen rearms blurred this body to completion while its tail sat in the JS buffer → lost at close | `pendingCount()` (unnamed — shadow eliminated) + terminal `forcePending()` wired into both close paths (no-drop contract); needed ≥3 concurrent streams — matches the observed threshold | gate 22 `relay:parallel-byte-exact`; native layer exonerated by trace (enq=1000 drn=1000, all drop counters 0) |
| Late-consumer conduit wedge/OOM (4.3 GB bisect case) | Res consumed after settle; unbounded overflow | `drainAll()` full-drain on close + **64 MiB bounded** overflow cap | acceptance 25/25 |

### 5.5 The platform campaigns

| Campaign | Problem | Chosen approach — and why | Evidence |
|---|---|---|---|
| **X8 pool-aware conduit drive** | Two spawn paths (blocking one-shot vs single-thread conduit drive) violated non-negotiable #2; the `GT_NUM_WORKERS` pool sat idle (spider: `w0=12`, fetch RPCs `w1=24`, **3 workers idle**) | Phase A: parallelize the conduit drive on the shared grouped heap, porting the batch path's proven guards (per-isolate partitions, mutator-lock skip, CAS allocation, GC-free windows, GC pause protocol). Why Phase A before own-heap isolates: contain the heap-model swap (Phase B) *after* unification | Spider spread **w0=3 w1=3 w2=3 w3=3** (was w0=12); GT-busy 6737 ms vs wall 1762 ms = **overlap ×3.8**; acceptance **ALL_GREEN 30/30**. T9 cure: three affinity-construction sites never stamped `owner_worker` → persist events stamped −1 stranded forever; drive-depth counter made thread-local (pool concurrency ≠ nesting — gates kept UNWEAKENED) |
| **x64 port (X1–X5)** | Green threads were ARM64-only; the execution-state transport needed a register across C calls | **Reserved callee-save register (r12)** — the ARM64 x25 design ported. Why not TLS: zero segment-addressing support in V8 codegen on either arch. Why not isolate-root offset: blocked under the shared-group topology (becomes *free* under Design A — strategic convergence). X5 flip: ARM64 everywhere + **x64-LINUX**; x64-macOS stays OFF (TLS mechanism unverified — honest scope decision) | X1 cross-compile + objdump layout proof (caught a real `+c` constexpr bug); X3: first-ever x64 compile of all 8 V8 green TUs (0 errors; latent glibc `MAP_TYPE` collision found+fixed); X5-prep: first-ever x64 compile of all 3 node-side green TUs (1 hard pthread_self cast bug + 91 unused-result + 4 CTAD sites fixed); X5: compdb 3331 rows = 3321 + **exactly the 10 green TUs**, all carrying both defines |
| **X7.3a persistent-spawn deadlock** | K concurrent `g.spawn` in a tight sync loop hang forever, in EVERY GC mode — main blocks on the mutator lock while the drive worker holds it and waits for an RPC only main can service | **D'': service-while-wait** — `PersistDrive` try-locks; while busy it services pending RPCs (emb-isolate JS only — no service path takes the mutator lock) with 250 µs backoff. Why not A (release the lock): audited **UNSAFE** — a worker parked mid-isolate + concurrent isolate entry = corruption | `gt_concurrent_spawn_rpc.js` passes in both GC modes; uncontended spawns take the first try-lock (zero overhead) |
| **Fix C / X7.5 (F1+F2)** | Intermittent `std::terminate` in `EmbRpcRoundTrip` timed wait (~6% suite-only); the delete hypothesis was DISPROVEN by registry+canary evidence → platform-level spurious cond error on a valid completed RPC now leads; endgame = mid-native-callback suspension | **F1**: context-switch seam PROVEN IN-V8 — pure-asm leaf fns, full callee-saved x19–x30+sp incl. x25/x26, ported to `deps/v8/src/execution/green-thread-asm.cc`. **F2**: full AAPCS64 capture (x18–x30+sp+**FP d8–d15**, 192 B buffer — the FP gap was real per AAPCS64 5.1.2; the F1 integer-only spike hid it) + deopt round-trip proof | `test-green-threads-seam-f1/f2.js` green (3 park/resume rounds in real bodies; **5000 seam rounds under `--deopt-every-n-times=1`, 698 deopts observed, seam STABLE** — x25 post-deopt re-arm handled by `deoptimizer.cc:1321-1329` itself); conduit 30/30 kill-gate no-regression |
| **X7.6 green timers** | `setTimeout` in a body threw `ReferenceError: ErrorCaptureStackTrace` (re-parse lift lost primordials) and nothing could SERVICE a green timer list | Native bridge: four natives + green-side registry + emb-side `uv_timer` mailbox on the **gloop daemon loop** (NOT `uv_default_loop` — the one-shot drive BLOCKS the main loop inside `RunTasks`, so a default-loop timer can never fire while a body is parked); body-scoped cancel-on-settle | gate 30 wired; two verification bugs root-caused (lift overwrote the native → authoritative pre-install check moved to pass 2b; process-exit deadlock → ref'd uv_async cured) |
| **X7 stream bridge** | Suspected emission gap for async stream events into bodies | **DISPROVEN on first contact** — the delivery spine already works end-to-end; the "zero data events" probes were a measurement artifact (green-realm `Uint8Array` → `chunk.toString('utf8')` yields comma-joined numbers). Honest correction; probes promoted as gates 26/27/29 + T3/T5; leak proven → destroy-on-settle shipped | 301 data events / 76890 B byte-exact; 2000/2000 lines, parks=19, byte-exact |

---

## 6. Interface design (snippets)

**Spawn — one mechanism, two settles:**

```js
// one-shot: promise settles per body (progressive streaming shape)
const { promise } = g.spawn(storyWorker, [fetchPage, s.id, s.title, s.url, s.commentsUrl, MAX_TEXT], {});

// conduit: streaming layer ON TOP of the same spawn — the body gets a `conn`
// (conn.write parks the fiber on budget; 'drain' reactivates; close ends the res)
```

Spawn-arg rule (documented, enforced by guard): **markers first, scalars after** — a trailing
plain object would read as conduit options. The conduit wrapper auto-resolves `{kind:'fn'}` /
`{kind:'instance'}` spawn-arg markers into live callables (`lib/green_threads.js:71-76`).

**Require — three tiers, one syntax:**

```js
// 1. builtins / native modules — RPC path (module code on emb realm, unchanged)
const os = require('node:os');

// 2. userland .js/.cjs — FED: compiled + executed ON THE BODY'S OS THREAD (Tier-1)
const { toRawText, extractTitle } = require('./gt_hn_stream_server_utils');

// 3. module-scope consts at entry — honest named rejection pointing at the fix
//    (Proxy whose target IS the throwing callback: first call OR property get throws,
//     naming the binding; typeof process === 'undefined' realm proofs preserved)
```

**Streaming response shape (the showcase, verbatim):**

```js
const send = (row) => {
  if (!res.writableEnded && !res.destroyed)
    res.write(JSON.stringify(row) + '\n');
};
res.writeHead(200, { 'content-type': 'application/x-ndjson; charset=utf-8', 'cache-control': 'no-store' });
send({ type: 'meta', limit, stories: stories.map(({ id, title, url }) => ({ id, title, url })) });
// ... one g.spawn per story; each settle sends {type:'story', ...rest, startedMs, finishedMs} ...
send({ type: 'summary', ms: Date.now() - t0, stories: stories.length, ok, bodyThreads });
```

**Observability (`GT_LOG=1`):** one main-realm clock (T0), a `logEvent` marker closure, and a
`logOn` scalar so the body-side log is a no-op when off — zero RPCs. Events: `start`,
`before fetch <label>`, `fetch done <label> status=… ms=…`, `extract start`, `fetch failed`,
`finish`, `row sent`. stderr is the log channel; stdout carries informational output (the
startup banner) — clean stream discipline.

**TLS store API (crypto campaign):**

```cpp
// owned reference — acquire + up_ref atomic under the state mutex (reset-safe)
X509_STORE* AcquireRootCertStore(Environment* env);
// rebuilds the per-Environment slot; per-slot distinct-owned-X509-ref contract
void ResetRootCertStoreForEnv(Environment* env, std::vector<X509*>* user_certs);
// borrowed, comparison-only (advisory contract: worst case = one extra private copy)
X509_STORE* GetOrCreateRootCertStore(Environment* env);
```

---

## 7. Stats and runtimes (everything we measured)

### Suite state (final binaries, all executed)

| Gate | Result |
|---|---|
| Conduit acceptance (`conduit_acceptance.sh`) | **ALL_GREEN 30/30**, rc=0 |
| Green-threads parallel suite (`tools/test.py`) | **18/18** "All tests passed" (01:33) |
| Full cctest | **194/194** (1909 ms) |
| `NodeCrypto*` cctests | 7/7 |
| TLS set-default-CA family + openssl-ca-options | 11/11 (extended 14/14) |
| TLS/HTTPS/openssl JS sweep | **280/280** "All tests passed" |
| In-body require matrix | T1–T12 green |
| Heavy trials (8×150×4) | **1200/1200**, 0 Fatal, 0 BAD |
| Stress2 | 80/80, rc1=0, hang=0 |
| Lost-wake cumulative | 0 hangs / 256 stress + 76+ sequential runs |

### Real-workload timings (live HN, limit=3–4, `GT_NUM_WORKERS=4`)

| Metric | Value | Meaning |
|---|---|---|
| meta row arrival | +83 ms (limit=4 run) | home fetch + parse, first byte to client |
| story row arrivals | +176 / +239 / +405 / +578 ms | settle-order streaming; **402 ms spread** |
| distinct body threads | 4 (limit=4) | one OS thread per story body — real fan-out |
| summary | +578 ms, ok=4/4, ms=514 | fan-out total |
| GT_LOG starts (limit=3) | +811 / +843 / +858 ms (47 ms spread) | per-body realm setup, RPC-skewed |
| fetch durations | article 73 / 81 / 834 ms; comments 329 / 486 / 95 ms | network-bound, internally consistent |
| rows sent (limit=3) | +1269 / +1409 / +1742 ms | client-visible streaming |
| cold vs warm meta→first-start | 29 ms vs 18 ms | ~11 ms one-time isolate Genesis, cached after |
| X8 spider spread | w0=3 w1=3 w2=3 w3=3 (was w0=12) | pool-aware drive |
| X8 overlap | GT-busy 6737 ms vs wall 1762 ms = **×3.8** | ≈4 workers in parallel |
| deopt proof | 5000 seam rounds, 698 deopts, stable | F2 AAPCS64 capture |

### Commit sizes (this arc)

| Commit | Scope | Size |
|---|---|---|
| `1ca10e3f8ce` streaming HN server | examples | 1 file, +472 |
| `a9fc4ca52fe` owning-boundary guards | src | 4 files, +260/−4 |
| `172fe7cd522` per-Environment cert store | crypto + tests + plan | 6 files, +1387/−110 |
| `b010e09d34b` in-body require (Tier-1) | src + 12 tests/fixtures + plan + CEO | 15 files, +1264/−92 |
| `cbda2f622b2` example adopts require + GT_LOG | examples + plan | 3 files, +282/−1 |
| `fdbe4f146f0` banner → stdout | examples | 1 file, +1/−1 |

---

## 8. Before / after (plain English)

| | Before | After |
|---|---|---|
| Parallel async work | worker_threads (heavy, message-passing only) or cluster (processes) | **One mechanism**: `g.spawn(asyncFn, args)` — cooperative bodies on an OS-thread pool, µs-scale switching, true wall-clock overlap (×3.8 measured) |
| `require` in a body | RPC to the main realm (serialized), cwd-relative paths; `import()` unsupported | **Builtins**: same honest RPC. **Userland .js/.cjs**: fed and compiled **on the body's thread**, entry-module-relative resolution, hybrid deps, cycles, eviction — native-looking `require('./util')` |
| Helpers in workers | Re-declare inline everywhere (lift wart) | `require('./gt_hn_stream_server_utils')` — one shared module, in-body |
| TLS from a second thread | **Process abort** (duplicate cleanup-hook CHECK) | Per-Environment root cert store; owned-reference acquisition; 280/280 sweep + 194/194 cctest green; hermetic test proves red→green |
| Spawn boundaries | Persistent drive main-thread-only *by comment* | Owning-boundary guards enforce it by construction |
| Streaming servers | spawnAll = all-at-once; in-body fetch parks | NDJSON streams item-by-item (first row 402 ms before last); backpressure byte-exact under throttling |
| Errors across the boundary | `{}` | Real Errors (name/message/stack reconstructed); BigInt, null/undefined faithful |
| Observability | none | `GT_LOG=1` event timeline from one main-realm clock; zero RPC cost when off; clean stdout/stderr split |
| Pool utilization | conduit drive: 1 thread, pool idle (w0=12) | Pool-aware drive: bodies spread w0..w3, overlap ×3.8 |
| Architecture honesty | two spawn paths, legacy bridges, hatches | One spawn mechanism; sync path + legacy require bridge **deleted**; no env tricks to pass tests |

---

## 9. How we know it's true (verification discipline)

1. **TDD red-first where a bug exists.** The crypto campaign's Layer-1a cctest was executed
   **pre-fix**: exit 134, SIGABRT at `cleanup_queue-inl.h:24` — the exact production signature.
   Only then was the fix written. A gate that stops proving its property is a failed mission.
2. **Kill gates.** Every campaign ends with the full acceptance matrix (conduit 30/30, green
   suite, cctest, JS sweeps) run on the final binary — not on a "should be fine" assumption.
3. **Independent review.** Codex (gpt-6-sol) reviewed the crypto plan over **5 rounds**
   (REVISE→REVISE→…→APPROVED) and the implementation over **2 rounds** (REVISE→APPROVED after
   source-level rebuttal). Subagent reviewers verified the Tier-1 diff claim-by-claim against
   source (VERDICT: APPROVED). Findings are adjudicated with evidence — never complied with
   blind, never dismissed on argument.
4. **Non-vacuous gates.** The relay byte-exact gate was proven by revert→rebuild→restore:
   the buggy binary FAILED (+53248/+20480), the restored binary PASSED. Mocks that masked bugs
   (reject-on-false) were corrected to faithful Writable semantics.
5. **Build discipline.** `ninja -j20` cap (30-core box OOM-killed sessions before), one build
   at a time, output via `tee` (SIGPIPE kills ninja through `head`), `LINK node` confirmed,
   zombie-bracket before/after every `node`/`cctest` run.
6. **Verify, never trust.** A worker's "done" is an input, not a finish line; the coordinator
   re-runs the matrix personally before any commit. One fabricated report was caught by
   forensics early in the mission — the discipline is permanent.
7. **Honest corrections on the record.** X7.1's "emission gap" was disproven on first contact
   (measurement artifact) and corrected in CEO.md; the CoW scenario-5 failure discovered after
   a completion claim was triaged, disclosed, and fixed; every documented residual stays
   visible (F5/F6 borders, trust-isolation follow-up, X7.5 levers).

---

## 10. What's next (documented, not queued silently)

| Item | Shape |
|---|---|
| **Design A / Phase B** — own-heap Node isolate per body (AGENTS.md non-negotiable #3 endgame; `node_worker.cc:180-195` recipe) | Subsumes the require bridge natively (workers `require('fs')` AND `import()` via full bootstrap); retires the feed path + CoW/CAS; makes the x64 isolate-root offset transport free |
| **F2 — in-body ESM** | C++ `V8::Module` + host link callbacks; the feed wrapper cannot carry module-level syntax |
| **Comparison-site trust isolation** (crypto follow-up) | Stale-comparison mutation is pre-existing upstream trust-semantics; hardening (install-time shared-store marking / retired-store tracking) is a separate design |
| **F5/F6 border hardening** | type:module package resolution parity; shebang stripping in the feed wrapper |
| **X7.5 levers** | Instrumentation shipped (named EINVAL diagnostics); fix awaits the mid-native-callback suspension landing (Fix C F1/F2 proven the seam) |
| **Unification S2–S4** | Route/retire blocking `Spawn`/`SpawnAll` through the unified drive; collapse the lib surface; examples/docs + full suite |
| **P1 lift wart** | Module-scope `require`'d consts still don't lift (honest named rejection in place); Tier-1 mitigates userland files — a fuller lift fix remains a DX candidate |

---

*Every number in this document traces to an executed gate, a committed log (`/tmp/*.log`), a
plan file (`plans/`), or a CEO.md campaign record. Nothing here is claimed on inspection.*
