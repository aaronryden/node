# Green-Threads Conduit Test Suite

Regression harnesses for the green-threads **conduit** streaming feature on
branch `feature/green-threads`. Run the whole suite first:

```sh
./conduit_acceptance.sh            # prints ALL_GREEN / SUITE_FAILED, exit code
```

Then optional per-phase / per-focus checks (each prints its own `*_OK` marker):

| File | Covers | Expected |
|---|---|---|
| `ph0_conduit_repro.js` | Phase 0 — persistent scheduler park/resume across ticks | `PHASE0_PARK_RESUME_OK` |
| `ph1_single_endpoint.js` | Phase 1 — CoW-exempt shared endpoint identity across isolates | `PHASE1_OK` |
| `ph2_stream_out.js` | Phase 2 — outbound body→res streaming, byte-credit backpressure | `PHASE2_OK n=1000 bytes=11000` |
| `ph3_inbound.js` | Phase 3 — inbound owner-local resume via `__conduit_feed`/`feed_eof` | `PHASE3_OK inboundCount=5` |
| `ph4_bidir.js` | Phase 4 — bidirectional integration, depth<=1, drain full | `PH4_BIDIR_OK depth_max=1` |
| `ph4_lifecycle.js` | Phase 4 — 4 close modes (graceful/EOF/cancel/abort), settle pending reads | `PH4_LIFECYCLE_OK true/4` |
| `ph5_concurrent.js` | Phase 5 — no segfault / FIFO per endpoint under heavy concurrency | `PH5_CONCURRENT_OK failures=0` |
| `fa_trivial.js` | **for-await fix** — no-await return resolves, throw rejects faithfully | `TRIVIAL_OK` |
| `fa_for_await.js` | **for-await fix** — `for await` body resolves + throws faithfully | `FA_FOR_AWAIT_OK` |
| `gt_http_stream_example.js` | Real `http.Server`↔client, one green body streams >10s via public API | exit 0, no zombie |

## Running against a fresh binary

The conduit bridge lives in `lib/green_threads.js`, which is **compiled into
`libnode.a`** (snapshot) — JS changes require a rebuild first:

```sh
./tools/build.sh                 # or: cd out/Release && ninja -C ../out/Release node
```

Then run the harnesses with `out/Release/node tests/green-threads-conduit/<file>`.

## Environment knobs

- `GT_SHARED_HEAP=1` — shared-isolate GC (run harnesses in both this and default
  per-worker-isolate mode; some are known to fail in shared mode).
- `GT_M2_FORCE_GC=1` — force GC before driving, to surface leaks (see
  `ph5_concurrent.js` memory probes).

## Conduit constraints (what tests rely on)

- Only plain data crosses the isolate boundary: `string`, `number`, `boolean`,
  `null`. Objects/arrays are copied (CoW), never shared by handle. `req`/`res`/
  sockets never cross.
- `res` is owned solely by the main loop; conduit writes reach `res` through the
  main-loop arm callback only.
- Conduit endpoint holds **zero `v8::Handles`**; only the plain `Number` endpoint
  id crosses an isolate boundary.
- Never take conduit locks under the scheduler `react_mutex_`
  (`deps/v8/src/execution/green-thread-scheduler.cc`).

## Guardrails touched by recent fixes (do not regress)

- EXIT=134 arm-ownership fix: `green_threads.cc:4113` (`rs.release`).
- Closure-relocation `GreenAlwaysAllocateScope` (#2): `green_threads.cc:1359`.
