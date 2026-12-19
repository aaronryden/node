# Green Threads Phase 1 — COMPLETE (detection-routing fix)

## Outcome (2026-12-02)
Native `require()` (fs/http/os/…) now works inside green spawn bodies. **All gates green**,
full suite `ALL_GREEN` (phase0–phase4c). No commits made (none requested).

The Phase 1 *intended* fix — a V8-core `green_thread_mode` native-context/Environment
redesign — was a **misdiagnosis** and was NOT implemented. The real root cause was a
one-character **detection bug** in `BodyUsesBridgedModule` (`src/green_threads_gc.cc`): the
`require(...)` branch was gated on `d == '('`, but `d` was `source[i+1]` (the second character
of the identifier, not the char after it) — so NO `require(...)` was ever detected as bridled,
the body stayed green, and it hit the native-context null-root FATAL on the bridged `require`.

### The actual fix (one surgical edit, +19/-3 in `src/green_threads_gc.cc`, BodyUsesBridgedModule)
- Fixed the dead condition to test the char *after* the identifier (whitespace-skipped,
  reusing `k`) so `require(` is detected.
- Flagged `require(<non-literal>)` (e.g. `require(kind)` — a *dynamic* require, as in
  `gt_p0_require_fatal.js`) as bridled, since a dynamic require can resolve to any core
  module. A literal `require('non-bridged')` still stays green.
- Bodies referencing a bridled module by member-access (e.g. `os.tmpdir`, `fs.writeFileSync`)
  were already caught by the member-access path and are unaffected.
- Routed bodies go to the embedding realm via the existing `SetupAndRunAsyncBody`, where Node
  modules have valid native contexts, so `require('fs')` does a real write/read round-trip.

### Verification (all against `./out/Release/node`, `GT_SHARED_HEAP=1`)
| Gate | Result |
|------|--------|
| A `gt_p0_require_fatal.js` | `RESOLVED {"ok":true,"held":true,"sinkLen":1200000}` — 6/6 deterministic, exit 0 |
| B `fa_trivial.js` | `FA_TRIVIAL_OK` (cooperative yield) |
| C `h_conduit_spawn.js` | `SPAWN_CONDUIT_OK failures=0` (backpressure + conduit plumbing) |
| Full suite `./conduit_acceptance.sh` | `ALL_GREEN` (phase0–phase4c) |

## Honest residual tradeoff (do not overclaim)
The original intent was "require works AND the body stays green + cooperative." The fix
achieves **require works**, and bodies that do NOT require a bridled module stay green and
cooperative. A body that `require`s a bridled core module now routes to the **embedding realm**
via `SetupAndRunAsyncBody` — the SAME behavior documented at `src/green_threads.cc:4174-4179`
("settle through Node's loop and are NOT persisted"), which does NOT preserve cooperative
suspend/resume for that body. That tradeoff is existing architecture, not something Phase 1
eliminated; Phase 1 only made the *detection* of "needs routing" correct (including for
dynamic/indirect requires).

## Why (requirement + documented tradeoff)
Native spawn bodies MUST be able to `require()` any Node core module. If a green body resolves
members against the GREEN realm (native-context root NULL on the shared heap), any bridled
member access FATALs. So bodies referencing bridled modules are routed to the embedding realm
where native contexts are valid. Pure `gtRead` bodies (and bodies that don't touch bridled
modules) stay green and cooperative.

## Baseline FATAL (reproduced with ./out/Release/node)
```
GT_SHARED_HEAP=1 ./out/Release/node tests/green-threads-conduit/gt_p0_require_fatal.js
-> exit 134, FATAL: v8::Context::GetMicrotaskQueue Must be called on a native context
```
This FATAL was triggered because the body that required fs was never detected as needing
routing, so it ran green and crashed on the null native-context root.

## What NOT to do (blocked paths — confirmed dead ends for Phase 1)
1. **Do NOT rewrite `green_thread_mode` native context in V8-core Isolate::Enter/Exit.** The
   registry deep-dive hypothesized this was needed; it proved UNNECESSARY — `green_threads`
   was already a registered builtin, and the FATAL was a detection bug, not a native-context
   engineering problem.
2. Do NOT create a new own-heap isolate/group. This fork has pointer compression disabled
   (`V8_COMPRESS_POINTERS` unset); `IsolateGroup::CanCreateNewGroups()` is false
   (`src/green_threads.cc:1135`), so `IsolateGroup::New()` FATALs.
3. Do NOT enable pointer compression / change build config.

## Test-infra note (IMPORTANT — repeats of this are avoidable)
`require('green_threads')` fails with the **system** node
(`/opt/homebrew/bin/node` v24.22.3, no green_threads compiled in). It works with `./out/Release/node`.
`green_threads` IS registered as a builtin in the embedded registry
(`out/Release/gen/node_javascript.cc:163995`, registered at 164379); `lib/green_threads.js` is
compiled into `libnode.a` snapshot (JS changes need a rebuild). `internalBinding('green_threads')`
is only valid inside Node's internal scope.

## Figures / Sources
- `src/green_threads_gc.cc` `BodyUsesBridgedModule` (require detection — the fix).
- `out/Release/gen/node_javascript.cc:163995` (`{"green_threads", BuiltinSource{...}}`) + 164379 (registry->Register).
- `lib/green_threads.js:36` (`internalBinding('green_threads')`).
- `src/green_threads.cc:4174-4179` (routing-to-embedding-realm tradeoff), 1135 (CanCreateNewGroups false).
- `src/node_worker.cc:180-195` (Node recipe; not used here — superseded by detection fix).

## Next Steps (future phases)
Build on the working detection-routing + embedding-realm path. If the goal is *genuinely*
"require works AND the body stays cooperative," that requires making `SetupAndRunAsyncBody`
path cooperative-persisted — a larger change, not attempted here. Phase 1 (require works) is
complete.
