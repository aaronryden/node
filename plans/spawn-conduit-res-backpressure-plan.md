# Plan: Spawn as the Canonical Backpressure Path — conduit wrapped into `spawn`

**Status:** Implemented (Model C'). See **§11** for the test gate.
**Component:** green-threads bridge (`lib/green_threads.js`) + the existing native `spawn` / `PersistDrive` / conduit machinery (`src/green_threads.cc`, `src/green_conduit_endpoint.cc`).
**Related:** parent `green-thread-conduit-streaming-plan.md` (Phases 0–5); sibling `conduit-active-outbound-park-plan.md` (Phase 4 outbound park, committed `46e39463bfc`); sibling `conduit-abort-reject-plan.md` (Phase 4 abort, committed). Supersedes the "conduit stays separate from spawn" framing in `fa_new.md` / `README_conduit.md`.
**Source-verified:** `spawn`/`Spawn` (green_threads.cc:4276 → `RunTasks`); `__drive_persist`/`PersistDrive` (green_threads.cc:4114); `DriveResumePass` + parked-outbound resolve (green_threads.cc:3868–4025); `__drive_rearm`/`GreenPersistArmAll` (green_threads.cc:5291 / exports:5199–5203); `GreenStartOutboundWrite` (green_threads.cc:5270); `FnConduitWrite` + `GreenConduitEndpoint` (green_conduit_endpoint.cc:326, 58–104); body-side `InstallGreenConduitGlobals` (green_conduit_endpoint.cc:800–819); JS `spawn`/`greenBody`/`greenConduitBody`/`__drive_persist`/`conduit`/`bind` (green_threads.js).

---

## 0. TL;DR / decision

A **true native one-shot `spawn` (`RunTasks`) CANNOT be the backpressure path for a streaming conduit body.** It drives a body to settlement in a single blocking pass and pumps the event loop with `uv_run` (green_threads.cc comment 3690–3701: *"one-shot driver … cannot be parked and later resumed across separate main-loop ticks … blocks event loop; persistent path … frees main event loop"*). A conduit body that parks on `conn.write()` would hang the loop forever. This was reached **in-session** (`ses_dcac85…` 01:34–01:39) and confirmed via `ses_dd24a7…` ("Draft — not implemented") and `ses_dcb81e…` (CoW null-fix `c12124048ea`).

**So "spawn canonical" means:** `spawn` is the *user-facing entrypoint*. When handed conduit context — the argument object `{ res }` — it **auto-creates the conduit**, binds `res`, arms on `drain`, routes through the **persistent driver** `native.__drive_persist` (`PersistDrive`, green_threads.cc 4114) — the exact same machinery `g.conduitDrive()` already uses and that the Phase-4 outbound backpressure work committed (`46e39463bfc`) — and returns `{ promise, writeHandle }`:

```js
const { promise, writeHandle } = spawn(conduitBody, [..plainArgs], { res })
//  · promise    = settle row for this body (resolves with body return; rejects on hard abort)
//  · writeHandle= main-thread-only conduit proxy keyed on the endpoint's plain Number id
//  · body        receives a GREEN-LOCAL `conn` injected as its LAST arg  (no epId!)
```

**Recommended implementation is JS-only in `lib/green_threads.js`** — no new C++ symbol. It reuses `native.__drive_persist`, the conduit bridge (`create_conduit_endpoint`/`__wrap_conduit_endpoint`, `__conduit_feed/abort/...`, `__drive_rearm`), and the Phase-4 arm path. A native `SpawnRes` variant is documented in §A.2 but is strictly more work for no new capability.

### How the body gets `conn` with NO raw `epId` and NO manual `createConn`
A green body runs inside the **green isolate** and the CoW marshal carries only number/string/bool/null — a `conn` proxy is a V8 **Object** and cannot cross. So spawn's driver **builds the conn inside the green isolate** and injects it as the body's last argument (green_threads.js `greenConduitBody`). The body simply *uses* `conn` — it never sees an id, never calls `createConn`/`__wrap_conduit_endpoint`:

```js
// CALLER (main loop): spawn owns the conduit. Caller passes only plain args + { res }.
const { promise, writeHandle } = spawn(conduitBody, [arg1, arg2], { res });
writeHandle.feed(msg); writeHandle.abort('boom'); writeHandle.setBudget(n);

// BODY: `conn` is injected by spawn as the LAST arg (green-local). No id, no createConn.
async function conduitBody(arg1, arg2, conn) {
  for await (const chunk of conn) { /* conn.read() */ }   // inbound
  await conn.write(payload);                              // outbound (parks over budget)
}
```

Internally spawn does (all JS, in `spawnConduit`):
```
  stream = conduit()                 // native.create_conduit_endpoint() + Duplex (main isolate)
  epId   = stream.id
  stream.bind(res)                   // res.on('drain') -> drainRelay() + __drive_rearm()
  native.__drive_persist([[ greenConduitBody(body), arg1, arg2, epId ]])  // returns [row]
  → returns { promise: row, writeHandle: makeWriteHandle({id: epId, res}) }
  → greenConduitBody strips epId at drive time, builds conn via globalThis.__wrap_conduit_endpoint(epId),
    and runs body(...args, conn)   -- green-local conn in the body's isolate
```

## 1. Problem
Currently, streaming conduit bodies are driven via `g.conduitDrive(tasks)` — a persistent drive over conduit endpoints that are created and bound separately (`g.conduit()` + `stream.bind(res)`). The conduit subsystem is deliberately **separate** from `spawn` (see `fa_new.md`, `README_conduit.md`). The user wants a single, canonical entrypoint: `spawn` itself should own conduit bodies and return a handle the caller can drive, so the example/streaming code drops `.drive()`/`conduitDrive` and just calls `spawn(...)`.

## 2. Reference — the machinery `spawn` must reuse
The persistent path already does everything a conduit body needs:
```
spawn(path)  wants:  { promise, writeHandle } = spawn(body, [..args], { res })
                    │  spawn auto-runs:
                    │    stream = conduit()                 // Duplex (main isolate)
                    │    stream.bind(res)                   // res.on('drain') -> drainRelay() + __drive_rearm()
                    │    native.__drive_persist([[ greenConduitBody(body), ..args, stream.id ]])  // returns [row]
                    │  → returns { promise, writeHandle }, writeHandle = main-thread proxy for stream.id
                    │  → injects a GREEN-LOCAL conn into the body (NOT the epId)

main  : const { promise, writeHandle } = spawn(body, [..args], { res })
        writeHandle.feed(msg); writeHandle.abort('boom')     // main-thread side drives + reads
        ↘ body runs across the OS worker pool; row settles on later ticks

body  : async function body(..args, conn) {                  // spawn injects `conn` as the LAST arg
          // conn is green-local (built by greenConduitBody at green-wrap time); the body
          // never calls wrap/createConn itself, and never sees the id.
          for await (const m of conn) { … }                 // conn.read() -> parks in pending_inbound
          await conn.write(chunk)                           // over-budget -> parks in pending_outbound
        }
```
- **`greenBody(fn)`** (green_threads.js:69) injects one guaranteed `await Promise.resolve()` so every body parks once and settles (forgets-error fix in `c12124048ea`).
- **`greenConduitBody(fn)`** wraps the body the same way and, at drive time, strips the trailing plain-Number `epId`, builds a green-local `conn` via `globalThis.__wrap_conduit_endpoint(epId)`, and runs `fn(...args, conn)`. The bare-global lookup bypasses this module's `__wrap_conduit_endpoint` closure so it resolves the green-context global factory (from `InstallGreenConduitGlobals`) — a conn that lives in the body's isolate.
- **Inbound arm:** `__conduit_feed(id, msg)` → `GreenPersistArmAll()` → `DriveResumePass` resolves the parked `pending_inbound` read.
- **Outbound arm:** `res.on('drain')` → `__drive_rearm()` → `GreenPersistArmAll()` → `DriveResumePass` resolves parked `pending_outbound` writes (Phase-4, worker1_backpressure_spec.md #1).
- **Abort arm:** `__conduit_abort(id, msg)` rejects parked reads/writes with a real `Error` (Phase-4, worker2_abort_spec.md #2).
- **`res` single-owner:** only the main loop may write/res events/binding; the body never touches `res`. The caller interacts with the conduit exclusively through the returned `writeHandle` (or the promise).

## 3. Body-scope rule (the hard lesson — drive the design)
A green body receives **only its spawn args + green-context globals**. It can **not** capture `res`, `stream`, or any module-scope lexical. Two consequences:
- The body gets **`conn` injected** (built green-local inside the driver) — it never receives an `epId` and never calls `createConn`/`__wrap_conduit_endpoint` itself. `spawn` fully owns/conceals the conduit; the raw id never appears in user source on either side.
- The only thing that crosses a green boundary is a plain-Number `epId` (CoW-safe). `spawn` uses it *internally* to build the green-local conn and to key `writeHandle` — the caller and body never handle it.

## 4. Wire / lifecycle order (avoid the hang)
1. `const { promise, writeHandle } = spawn(body, [..args], { res });` — spawn auto-runs: `stream = conduit()` → `stream.bind(res)` → drive persistently → return `{ promise, writeHandle }`.
2. `bind` is **internal to spawn** — it HAPPENS before the body's first await. Persist-drive returns after its first-pass `DriveResumePass`, so the body may already be parked; the drain handler must exist before it can be re-armed.
3. Drive inbound from the main thread: `writeHandle.feed(payload)`, `writeHandle.feedEof()`, `writeHandle.abort(msg)` — each routes to `native.__conduit_*` with the endpoint id, on the main loop.
4. End: `writeHandle.close()` (idempotent) → free endpoint, `res.end()`, destroy.

## 5. Backpressure correctness — why it must NOT hang
- The **only** signal that wakes a parked `conn.write()` is: `res.on('drain')` → `native.__drive_rearm()` → `GreenPersistArmAll()` → the owning set's `DriveResumePass` resolves each parked `GreenOutboundWork` resolver (green_threads.cc ~3999–4025). This is the committed Phase-4 path.
- **A permissive res that never returns `false` from `res.write()` and never emits `'drain'` while it should => the parked body never re-arms => deadlock.** This is almost certainly what the real-HTTP example hit (fast client ⇒ `res.write()` rarely false ⇒ body settles without ever parking, or parks and never re-arms ⇒ `bodyResolved=false, writeFalse=0, drains=0, received=0`).
- **The drainRelay fix closes the loopback gap:** after a full drain with no 'drain' event (loopback / fast-client), the conduit relay now calls `native.__drive_rearm()` directly (green_threads.js `drainRelay`), so a parked body re-arms without waiting for a 'drain' event. The architecture is correct; the example must still exercise *real* backpressure (H2) to prove it empirically.

## 6. Native feasibility (the hard question)
*Can native `spawn` itself return `{ promise, writeHandle }` with a conduit `{ res }` arg?* Yes in principle, but:
- It **cannot** be the `RunTasks` one-shot — it must reuse `PersistDrive` anyway (the only path that parks+resumes). So it's `PersistDrive` + a JS handle shape.
- The handle shape `{ promise, writeHandle }`, the conduit wiring, `feed/abort/drain`, and error fidelity are **all JS-visible**. No new C++ plumbing is required to get the desired behavior.
- Changing native `spawn`'s contract (variadic → returns object) is riskier than adding a **JS `spawn` wrapper that dispatches** on a 3rd-arg object. That JS wrapper keeps the literal `spawn(...)` name while leaving the one-shot path byte-for-byte identical.
- **Recommendation: JS-only.** Document native `SpawnRes` as an optional later step, not a prerequisite.

## 7. Edge cases / gotchas
- **spawn owns the conduit and injects `conn`.** The body MUST NOT take an `epId` or call `createConn`/`__wrap_conduit_endpoint`; both are fully abstracted away. The raw id only exists inside `spawnConduit`.
- **Error fidelity** — a throwing conduit body must reject the `promise` with a **real `Error`** (name+message preserved, `instanceof Error === true`), not `{}`. That is exactly the `c12124048ea` ReconstructError fix / `PersistResolveCaller` fidelity concern (fa_fix_notes.md). Keep this regression.
- **CoW null contract** — only string/number/boolean/null cross the isolate; `null` must survive as `null` (kPrim fix). `epId` is a Number → safe (and used only internally by spawn).
- **No-await body** — `greenBody()` injects the leading `await Promise.resolve()` so every body parks once and settles; keep that wrapping so a body with no `await` can't hang (the forgotten-error symptom fixed in `c12124048ea`).
- **`res` single-owner** — only the main loop may write/res events/binding; the body never touches `res`.
- **Guardrails (from worker1/worker2 — do NOT break):** `out_mtx` only in `FnConduit*`; **never** take conduit locks under scheduler `react_mutex_` (green-thread-scheduler.cc:490); endpoints hold **ZERO** v8 Handles (plain Number id crosses); all arms/resumes/jobs originate on the main loop; do not touch the EXIT=134 release (green_threads.cc:4113) or the closure-relocation `GreenAlwaysAllocateScope` (green_threads.cc:1359).
- **`spawnDrive` multi-body** — returns an array of `{promise, writeHandle}`; keep task order; each handle carries its own endpoint id.

## 8. Build & test
- `lib/green_threads.js` is **snapshotted into `libnode.a`** (built as `green_threads_raw` in `out/Release/obj/gen/node_javascript.cc`). **Any JS edit requires a full rebuild.** Build **one at a time** (`ninja -C out/Release node -j20` or `make -j20 out/Release/node`); never concurrently.
- If any C++ is touched (JS-only ⇒ not needed), regenerate `compile_commands.json` first (AGENTS.md §Build discipline) and rebuild a fresh `out/`.
- **Harnesses (produce plain numbers; do not claim without proof):**
  - **H1 spawn-res basic:** real HTTP server + client; `spawn(body, [..args], {res})`; client streams a known N-byte body; assert `promise` resolves, all N bytes received via `writeHandle`, main-thread `writeHandle.feed`/`writeHandle.abort` reachable, no zombie `node` process.
  - **H2 forced backpressure (THE arm test):** a `res` mock whose `write(chunk)` returns `false` for the first W calls then `true`. Body writes > W bytes at once; assert the body **PARKS** (a marker line after the first `await conn.write()` is not reached) and later **RESUMES** and all bytes are delivered — this directly proves the `drain → __drive_rearm → DriveResumePass` arm works and is the diagnostic for the real_http hang. Record `bodyResolved, writeFalse, drains, received`.
  - **H3 inbound feed:** `writeHandle.feed(payload)` reaches a parked `conn.read()` in the body; `writeHandle.feedEof()` ends the read loop (resolves null); `promise` resolves.
  - **H4 abort:** `writeHandle.abort('boom')` rejects **both** a parked `conn.read()` and a parked `conn.write()` in the body with an Error, `message === 'boom'` and `instanceof Error === true` (not `{}`); `promise` rejects. Graceful EOF still resolves null (opposite paths coexist).
  - **H5 CoW null:** body returns a value holding `null`; assert it resolves as `null` (not `undefined`, not `{}`).
  - **Regression (must stay GREEN):** `fa_trivial`, `fa_for_await`, `PHASE1_OK`, `PHASE3_OK inboundCount=5`, `PH4_BIDIR depth_max=1`, `PH4_LIFECYCLE true/4`, `PH5_CONCURRENT failures=0`, `PHASE2_OK n=1000 bytes=11000`, the CoW baseline, exit codes, and the no-zombie check.

## 9. Files to change
- **`lib/green_threads.js`** (JS-only, implemented):
  - `spawn` dispatch (conduit path vs one-shot). Conduit path auto-creates the conduit (`conduit()`), `bind(res)`, drives persistently, and returns `{ promise, writeHandle }`.
  - `greenConduitBody(fn)` builds the green-local `conn` and injects it as the body's last arg (no `epId`/`createConn` in user bodies).
  - `spawnConduit` / `spawnDrive` multi-body, and `makeWriteHandle` (main-loop-only proxy keyed on the endpoint id) with `.feed/.feedEof/.abort/.setBudget/.query/.close/.backpressured/.id`.
  - `spawnDrive` exposed as a public multi-body entry.
- **`examples/gt_conduit_real_http_example.js`** — rewritten to `const { promise, writeHandle } = spawn(body, [..args], { res })` and drops `.drive()`/`conduitDrive`/`g.conduit()`. The body becomes `async function body(total, bytes, budget, conn) { … conn.write … }` — no id, no createConn. This is the concrete acceptance target ("convert http js to use spawn only, no `.drive()`").
- **`tests/green-threads-conduit/h_conduit_spawn.js`** — H1–H5 (deliverable, not optional).

## 10. Sequence (do in this order)
1. Implement the JS `spawn` dispatch (conduit path + one-shot) + `greenConduitBody` + `spawnConduit`/`spawnDrive` + `makeWriteHandle` in `green_threads.js`. (syntax-check only; no rebuild yet.)
2. Rewrite the real-HTTP example to the new API and add the **H2 forced-backpressure mock res** harness.
3. `ninja -C out/Release node -j20` (single build).
4. Run H1–H5 + full regression. If H2 passes but real_http still hangs, the bug is example-specific (res never applies real pressure / drain never fires) — fix it in the example's res wiring, **not** the architecture.
5. Report plain numbers + diffs.

## 11. Open empirical check (real_http hang) — gate the whole thing on this
Before asserting success, prove the arm in **H2** with a res that genuinely backpressures. If H2 passes and the example still hangs, capture `bodyResolved / writeFalse / drains / received` on both — the hypothesis is that the real client's `res` never returns `false` / never emits `'drain'` under the example's pacing, so the parked body is never re-armed. The architecture is correct (it mirrors the committed inbound arm); the example must exercise real backpressure.

---

## A. Appendices

### A.1 `writeHandle` surface (main-thread side — returned by spawn)
The `writeHandle` returned to the main event-loop thread is a proxy over the same native endpoint the body drives. Only the main loop may touch it or `res`.

| method | native routed call | runs on |
|---|---|---|
| `.feed(payload)` | `native.__conduit_feed(id, payload)` | main loop |
| `.feedEof()` | `native.__conduit_feed_eof(id)` | main loop |
| `.abort(msg)` | `native.__conduit_abort(id, msg)` | main loop |
| `.setBudget(n)` | `native.__conduit_set_budget(id, n >>> 0)` | main loop |
| `.query()` | `native.__conduit_query(id)` | main loop (read-only) |
| `.close()` | `native.__wrap_conduit_endpoint(id).close()` + res cleanup | main loop |
| `.backpressured` | proxy on the bound res socket-buffer occupancy | read-only |
| `.id` | plain-Number endpoint id (CoW-safe) | — |

### A.2 Native variant (optional, later) — `SpawnRes`
If the literal native `spawn` must return the handle, add to `green_threads.cc`: `SpawnRes(args)` — validate `args[0]` is a function, `args[1]` optional task list, `args[2]` an object with `{ res }`; auto-create the conduit, `bind(res)`, wrap each body with `greenConduitBody`, call the *existing* `PersistDrive` internals, and return a JS `{ promise, writeHandle }` (or array for multi-body). No new conduit plumbing needed — it is a thin wrapper over `PersistDrive` + the bridge. Lower priority than the JS-only path because it changes the native `spawn` contract.

### A.3 Session evidence (why the design is JS-only)
- `ses_dcac85…` (last night): committed conduit outbound backpressure via `__drive_persist` (+ `res.on('drain')` → `__drive_rearm`); concluded green bodies can only see 3rd-arg globals, not module scope; a `conn` object cannot cross the isolate.
- `ses_dd24a7…`: plan header = "Draft — not implemented"; no spawn-overload design.
- `ses_dcb81e…` (c12124048ea): CoW null-reconstruct fix (error fidelity).
- `/tmp` plan files read 2026-12-02: `worker1_`/`worker2_` specs (committed backpressure/abort), `gt_optB_plan` (spawn + require bridge, no conduit), `fa_new`/`README_conduit` (conduit **separate** from spawn). Confirmed the spawn-canonical/`{res}`/`conn`-injected design does **not** pre-exist.
