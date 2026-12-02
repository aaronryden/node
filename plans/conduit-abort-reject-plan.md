# Plan: Abort / Cancel — Reject Parked Bodies (Not Graceful EOF)

**Status:** Draft — not implemented.
**Component:** green threads conduit (`src/green_conduit_endpoint.cc` + `src/green_threads.cc`).
**Related:** parent `green-thread-conduit-streaming-plan.md`; sibling `conduit-active-outbound-park-plan.md`.
**Verified:** `FnConduitRead` (612-625), `FnConduitFeedEof` (657-675), `FnConduitClose` (461-512), `DriveResumePass` (`green_threads.cc:3786`), `PersistResolveCaller` ReconstructError fix (commit c12124048ea).

## 1. Problem

The conduit supports **graceful** termination but **not abort**:

- ✅ **EOF (works):** `__conduit_feed_eof(id)` (`FnConduitFeedEof:657-675`) sets `in_eof`, arms the driver, and `DriveResumePass` resolves the body's next `read()` as **null** → body's `for await` loop sees null and `break`s.
- ❌ **Abort/cancel (missing):** when a body is **parked** on `await conn.read()` (or `write()`), the only terminal is graceful null-resolve. There is **no path that rejects the parked promise** — an aborted parked body stays parked forever, its `await` never throws, and `Promise.all(rows)` never settles.

`Promise.all` in `spawn()`, `spawnAll()`, and `__drive_persist` settles only when **every** body Promise settles. An aborted-but-not-rejected parked body hangs the whole drive.

## 2. Distinguish the three terminal signals

| Signal | `read()` resolves to | parked body | body `await` | caller sees |
|---|---|---|---|---|
| graceful EOF | `null` | loop breaks | `break` | resolves normally |
| backpressure | (parked for feed) | parked | `await` pauses | normal |
| abort / cancel | **reject** with `Error` | **reject** | `await` throws → body Promise rejects | caller `.catch()` / `Promise.all` rejects |

Graceful and abort are **not** interchangeable: EOF = resolve null (break); abort = **reject** (throw).

## 3. Design

### 3.1 Add an abort entry point
Add `__conduit_abort(id, msg)` (or extend `close()` with a mode) that the main loop calls on a hard stop (`res` abort/close/drop, client disconnect, explicit cancel):

```
FnConduitAbort(iso, args):
  ep = LookupEndpoint(id)
  reject all pending read() promises in PendingReads[body] with Error(msg)   // mirror FnConduitFeedEof arm
  reject all pending write() promises in PendingOutbound[body] (sibling plan)
  mark endpoint aborted (set ep->aborted before Close)
```

`msg` carries user/context info ("client disconnected", "stream cancelled"). Preserve name/message across the isolate boundary — see 3.3.

### 3.2 DriveResumePass must **reject** parked bodies, not only resolve them
`DriveResumePass` (`green_threads.cc:3786`) currently resolves `pending_reads` with string/null and rejects with only the plain string `'conduit endpoint closed'` (~3798). Extend the reject branch to reject with a **real `Error`** built from the endpoint's abort state (msg + a graceful-vs-abort flag). The body's queued continuation (`body_mq_p->PerformCheckpoint`) then runs `await` → `throw`.

### 3.3 Preserve error fidelity for the caller
`PersistResolveCaller` / `GreenCapture` already reconstruct an `Error` on the resolve side (c12124048ea); without it, `Promise.all`'s catch gets `{}` because `CopyValueAcross` copies only enumerable own props and drops the non-enumerable `Error.prototype` name/message. The abort `Error` from `FnConduitAbort` flows through the same path → caller sees `instanceof Error` with real `name`/`message`. Keep the null-vs-undefined distinction (`GreenCapture` `prim_is_null`) so throw vs return-unresolved differ.

### 3.4 Where the abort signal originates (main loop only)
Only the main loop drives green, so the abort trigger must be a main-loop event: downstream `res` abort / client close / server cancel → main-loop handler calls `__conduit_abort(id, msg)`. A body aborted while parked becomes resolvable through the existing arm path (`GreenPersistArmAll()` from the main loop).

## 4. Verification (run after rebuild)

`green_threads.js` is **snapped into `libnode.a`**, but abort lives in C++ → C++ rebuild (`make -j20`) required.

1. **Abort-parked-read harness:** spawn a body looping `for await (const m of conn) { ... }` (first `read()` parks); from main side call `__conduit_abort(id, 'boom')` **before** EOF; assert the body's `await` throws and the corresponding `Promise.all` entry **rejects** with an `Error` where `message === 'boom'` and `instanceof Error === true` (not `{}`).
2. **Abort-parked-write harness:** (if outbound park implemented) abort while parked on `write()`; assert both read-loop and write-await reject.
3. **No-parked-body abort:** abort a non-parked body → promise rejects immediately; graceful EOF still resolves null, unaffected.
4. **Regression (all green):** `fa_trivial` (resolves), `fa_for_await` (resolves; abort path separate), `PHASE1_OK`, `PHASE3_OK inboundCount=5`, `PH4_BIDIR depth_max=1`, `PH4_LIFECYCLE true/4`, `PH5_CONCURRENT failures=0`, `PHASE2_OK n=1000 bytes=11000`; CoW baseline unchanged.
5. No zombie `node`; no double-close/leak on abort.

## 5. Files touched

- `src/green_conduit_endpoint.cc` — `FnConduitAbort` (new) or extend `FnConduitClose` with a mode; reject `PendingReads`/`PendingOutbound` with `Error`.
- `src/green_threads.cc` — `DriveResumePass` reject branch; `PersistResolveCaller` carries the abort `Error` faithfully.
- `lib/green_threads.js` — drain/drop handler calls `__conduit_abort(id, msg)` on downstream hard-stop (main loop only).

## 6. Do / Don't

- **Do** reject parked bodies on abort so `Promise.all`/`spawn` settles and the body's `await` throws.
- **Do** keep the `Error` faithful (name + message) — reuse c12124048ea `ReconstructError`.
- **Don't** let abort reuse the graceful null-resolve path; they are opposite (break vs throw).
- **Don't** abort from a non-main-loop thread; all arm/resume/reject originate on the main loop.
- **Don't** touch EXIT=134 arm-ownership fix (`green_threads.cc:4113`) or closure-relocation fix (`green_threads.cc:1359`) without a regression pass.
- **Don't** change conduit lock ordering — `out_mtx` only, never under scheduler `react_mutex_` (green-thread-scheduler.cc:490).

## 7. Relationship to sibling plan (active outbound park)
The sibling adds `PendingOutbound`; this plan's abort must reject **both** `PendingReads` and `PendingOutbound`. When both land, `DriveResumePass` gets a clean place to reject on abort: it already wakes `PendingReads`; add the same for `PendingOutbound`.
