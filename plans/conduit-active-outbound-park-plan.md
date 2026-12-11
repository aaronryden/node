# Plan: Active Outbound Backpressure (Park-on-Write)

**Status:** Draft — not implemented.
**Component:** green threads conduit (`lib/green_threads.js` bridge + `src/green_conduit_endpoint.cc`).
**Related:** parent `green-thread-conduit-streaming-plan.md`; sibling `conduit-abort-reject-plan.md`.
**Source-verified:** `src/green_conduit_endpoint.cc` `FnConduitWrite` (lines 312-351).

## 1. Problem

`write()` never parks the green body — backpressure is **passive**: chunk enqueued to bounded `out_pipe`/`out_overflow`, a `uv_async_send` arms the main-loop drain runner, and `true` is returned immediately. Memory stays bounded (ph5_longrun PASS), but `await conn.write(chunk)` can't pause until the real downstream (`res` drain) has room. For a long-running streaming body that should pace itself to the actual client, that's the inverse of what inbound `read()` already does.

## 2. Reference — inbound `read()` already parks

```
body:  v = await conn.read()               ← parks green body in PendingReads (green-thread-scheduler.cc)
main:  __conduit_feed(id, msg) → GreenPersistArmAll() → __drive_persist → DriveResumePass
drive: resolves the parked read with msg  → body resumes
```

Mirror it outbound:

```
body:  await conn.write(chunk)             ← park green body in PendingOutbound[] (NEW)
main:  drain runner sees res 'drain' → GreenPersistArmAll() → __drive_persist → DriveResumePass
drive: resolves the parked write when capacity is free  → body retries write()
```

## 3. Design

### 3.1 Park, don't just enqueue
In `FnConduitWrite`, keep the bounded-buffer behavior for the in-budget case (line 336), but add a decision point: when `out_pipe` is at `green_threads_budget` and the body would otherwise push into `out_overflow`, park the green body instead.

- Add a per-body `PendingOutbound` slot in the green body context (mirror of `PendingReads`).
- `write()` returns a green `Promise` that resolves when capacity is free (or rejects if the endpoint is closed/aborted — see sibling plan).
- The body yields the green thread until downstream tells it it may proceed.

### 3.2 Wake = the res 'drain' event (no new argument)
The downstream go-ahead is the Node `res 'drain'` event, which the **main-loop drain runner already watches** (`conduitAccept()` / `_res.on('drain', ...)` in `lib/green_threads.js:507`). Hook the resume there — no new argument passed to spawn/conduit:

- When `res` drains (free space), call `GreenPersistArmAll()` exactly as inbound does — re-arms `__drive_persist` so `DriveResumePass` wakes parked bodies.
- The drain runner already relays `out_pipe` → `res` on drain; extend it to also arm the driver, mirroring `FnConduitFeed`.

### 3.3 Resume path
`DriveResumePass` (`green_threads.cc:3786`) currently handles `PendingReads` (and `pending_inbound`, `pending_emb`). Extend the same slot to include `PendingOutbound`: on arm, for each parked body with pending outbound, mark the write-promise resolvable; the resolved promise lets the body retry the write into `out_pipe` (which now has space) and continue.

### 3.4 Locking / ownership
- `FnConduitWrite` takes only `out_mtx` — unchanged.
- `GreenPersistArmAll()` from the main loop only (never from the green body).
- Conduit endpoint holds **zero** `v8::Handles`; only plain-Number `id` crosses the isolate.
- Never take conduit locks under the scheduler `react_mutex_` (green-thread-scheduler.cc:490).

## 4. Body API shape

```js
async function echo(arg, conn) {
  for await (const m of conn) {               // inbound parks/resumes (already works)
    await conn.write(`${arg}:${m}`);          // outbound: PARKS on backpressure, RESUMES on res 'drain'
  }
}
```

`conn.write()` now returns a Promise resolving on drain — no signature change; existing non-`await` call sites keep working. Optional `await conn.drain()` for bodies that want to explicitly pace without writing.

## 5. Verification (run after rebuild)

`green_threads.js` is **snapped into `libnode.a`** (`out/Release/obj/gen/node_javascript.cc` as `green_threads_raw`) — JS edits require `make -j20`.

1. **Backpressure harness:** body writes more than `out_pipe` budget in one shot; assert it **parks** (does not return past the write until downstream drains).
2. **Drain-resume harness:** push N > budget, `res` drains, assert all N delivered and body completes — no stuck body, no lost chunk.
3. **Regression (all green):** `ph5_longrun` memory bounded; `fa_trivial`, `fa_for_await` still settle (c12124048ea); `PHASE1_OK`, `PHASE3_OK inboundCount=5`, `PH4_BIDIR depth_max=1`, `PH4_LIFECYCLE true/4`, `PH5_CONCURRENT failures=0`, `PHASE2_OK n=1000 bytes=11000`; CoW baseline unchanged.
4. No zombie `node`.

## 6. Risks / open questions

- `write()` returning a promise changes its contract for callers that ignore the return; update docs + `examples/green_threads_README.md` streaming section.
- Double-park safety: a body that `write()`s while parked on another must re-register — mirror the inbound double-park guard (`green_thread_suspension_state.is_suspended`, ~green-thread-scheduler.cc:307-316).
- Decide a clear `out_overflow` vs park threshold; once parked, stop appending to `out_overflow` and let parking be the real limiter.

## 7. Files touched

- `src/green_conduit_endpoint.cc` — `FnConduitWrite` park path + `PendingOutbound` registration.
- `src/green_thread_scheduler.cc` — `DriveResumePass` + `GreenStartInboundRead` mirror for outbound park.
- `lib/green_threads.js` — drain runner calls `GreenPersistArmAll()` on `res 'drain'`.

## 8. Do / Don't

- **Do** gate the write on capacity free at the source (res drain), not a fixed time/buffer size.
- **Don't** park without an arm originating from the main loop.
- **Don't** change conduit lock ordering; don't touch EXIT=134 arm-ownership fix (`green_threads.cc:4113`) or closure-relocation fix (`green_threads.cc:1359`) without a regression pass.
