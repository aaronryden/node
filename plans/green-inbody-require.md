# Green in-body require — source-feed hybrid bridge (Tier 1)

Status: **IMPLEMENTED & VERIFIED 2026-12-15** — main-agent plan from the
require-bridge map (mapper report, ses_d837c86f8ffe7LIIHTYQRKMYR6). Build via
subagent (ses_d8376b61cffeOtddoXMLHsuCSx), main-agent review + gates, commit +
push. Lineage: feedin probe proved fed source executes in-body (`ranOnBodyThread:
true`, /private/var/folders probe dir); user directive: "do tier 1 — plan it —
build it via sub agent — and review it — then commit and push it".

**REVIEW ROUND 1** (independent reviewer ses_d835f5188ffegJoliNZbHCovmo):
VERDICT **APPROVED** — no blocking findings; §3.6 GC-safety invariant HOLDS
(feed path is strings/JS objects only; no emb handle reaches the body
isolate); registry locking sound (require blocks the body thread via
EmbRpcRoundTrip — no fiber interleave mid-load). 9 non-blocking findings
adjudicated: 2 FIXED in-commit (registry eviction on failed load, mirroring
loader.js _cache delete; T6 sub-dir base discrimination — the `sub/` fixture
pair proves the caller-dir base), 2 DOCUMENTED as F5/F6 below, 5 accepted
(unreachable TryCatch nit; write-only pre-existing global; example exclusion
→ F3; documented deviations; trust model). **GATES**: build LINK node +
cctest, 0 errors; T1-T12 green (incl. T2 proving the capture extension
fixes the pre-change `-e` hang); green suite 18/18; conduit kill-gate
ALL_GREEN 30/30; full cctest 194/194.

## 1. Goal

`require('<userland>')` inside a green worker body compiles and executes the
module **in-body** (on the body's OS thread) with native-looking CJS semantics,
while builtins / native addons / ESM keep today's emb-RPC path byte-identical.

Acceptance one-liner — a worker defined next to a utils file:

```js
// e.g. examples/gt_hn_stream_server_example.js shape:
function storyWorker() {
  const { toRawText } = require('./gt_hn_stream_server_utils');
  return toRawText('<p>hi</p>');
}
g.spawn(storyWorker, [], {});   // resolves vs the entry module's dir,
                                // loads + runs IN-BODY, returns 'hi'
```

N concurrent workers → N independent in-body copies on parallel OS threads.

**Non-goals (documented borders, §4):** in-body ESM / `import()` (Design A);
native addon execution in-body (never — emb RPC); spawn-origin stack capture
(follow-up F1; the base rule below is entry-module-dir).

## 2. Current state (verified map anchors, 2026-12-15)

All in `src/green_threads.cc` unless noted:

| Piece | Anchor |
|---|---|
| body `require` global — C++ FunctionTemplate, 100% C++, no JS glue | `InstallGreenAsyncGlobals` :7433 → install :7461-7469 (`GreenBridgeRequire`); sync shared ctx :12501-12507 |
| body-side require round-trip | `GreenBridgeRequire` :4966 → `GreenBridgeRequireRpc` :4898 (builds `GreenEmbRpcRequest{kind=kRequire, module_name=<string>}` :4921-4923; blocks `EmbRpcRoundTrip` :3987) |
| emb dispatch | `EmbRpcServiceQueue` :3728 routes :3752-3757 → `EmbRpcServiceRequire` :3122 (cache :3124-3131/:3190, helper invoke :3145-3151, unwrap :3160, `EmbRpcDescribe` :3171/:3062, serialize `GreenSerializeValue` :3185) |
| emb-side loader helper | `kEmbRpcRequireSrc` :1386-1390 — calls `loader(name)` **BARE** |
| loader capture (cwd quirk root) | `GreenCaptureEmbLoader` :619-652 captures `process.mainModule.require` **unbound** (:640-648 → `g_green_emb_loader_p`); bare call → `this`=globalThis → `wrapModuleLoad(id, global, false)` → `Module._resolveFilename(request, global)` → `_resolveLookupPaths` `!parent.id` → `['.']` = **cwd** (lib/internal/modules/cjs/loader.js ~:1448-1456, :1567-1578); comment :616-617 claiming "bound to the entry module" is factually wrong |
| body-side materialization | `ConduitDeserializeMsg` :4937 (def green_conduit_endpoint.cc:1383) → `EmbRpcBuildGreen` :4824: `fn`→`EmbRpcMakeProxy` :4842/:4810, `value`→inline clone :4844, `object`→recursive :4856-4887, `unsupported`→throwing stub :4851 |
| wire | `GreenQueuedMessage` (green_conduit_endpoint.h:39); `GreenSerializeValue` def green_conduit_endpoint.cc:1411; cloneable primitives ship inline `{kind:'value', v}` (`EmbRpcDescribe` :3076-3081 → `EmbRpcBuildGreen` :4844-4849) — **raw text already round-trips; strings proven across spawn args (`GreenIR` kPrim :5532)** |
| in-body compile precedent | closure lift `RelocateFunction` :5458-5511 (`ToString` :5468, wrap :5472, `v8::Script::Compile` in body ctx :5503-5507); body realm = fresh `v8::Context::New` → `Function`/`eval` present (`new Function` works in-body — feedin probe) |
| body globals | `gtRead` :7442, `require` :7461, `__rpcLive` :7474, conduit :7485, timers :7491-7519, console guard THROWS :7521-7526, `g`/shell :12433-12475, `performance` :12513, `assert` :12528; `process` deliberately undefined :5771-5774 |
| per-isolate state precedent | `EmbRpcBridgeTable` :1731-1746, `EmbRpcInstanceCache` :2001-2011, `g_worker_ctx_by_iso` :5004; existing `EmbRpcModuleCache` :1336-1340 is process-global keyed by RAW specifier (can't distinguish same name from different bases — :960-966) |
| spawn path | `Spawn` :11612 / `SpawnAll` :11591 → `RunTasks`; JS glue `spawn` lib/green_threads.js:152-182; **no call-site capture exists** |
| error envelope | helper try/catch `{ok:false,e}` :1386-1390 → `EmbRpcUnwrapEnvelope` :1425-1447 → `"green require RPC: require('<name>') threw: <msg>"` :3160-3164 → body throws plain `v8::Exception::Error` :4924-4930; MODULE_NOT_FOUND = message string only |
| RPC kinds | `{kRequire, kCall, kInstanceCall}` :978 (+`is_construct` :986); spawn-arg markers `EmbRpcClassifySpawnArg` :2835 |

## 3. Design

### 3.1 Classification (emb-side, in `EmbRpcServiceRequire` :3122, before `EmbRpcDescribe` :3171)

Rule order:

1. Builtin (`node:`-prefixed or in `Module.builtinModules`) → RPC path, unchanged.
2. `internal/…` specifier → RPC path, unchanged.
3. Resolve the specifier to an absolute path. Base precedence:
   **`caller_dir`** (new request field, §3.3) when non-empty → **entry-module
   dir** (`path.dirname(mainModule.filename)` — §3.2 fix) → **cwd** (when no
   mainModule, e.g. `node -e` — verify actual behavior in step 0).
   Resolution semantics = `require.resolve(name, {paths:[base]})` — confirm the
   exact receiver-fixed API during implementation.
4. Resolution failure → today's error envelope (MODULE_NOT_FOUND message string).
5. Resolved extension `.js` / `.cjs` → **source-feed**. Everything else
   (`.json`, `.mjs`, `.node`, other) → RPC path unchanged (JSON clones as data
   today; `.mjs` → ERR_REQUIRE_ESM as today; `.node` stays native/emb).
   Pure-JS `node_modules` packages ARE fed (their native deps bridge through the
   injected require → RPC → descriptors — the existing safe crossing).

### 3.2 Resolution-base fix (folds Scale 1 in)

`GreenCaptureEmbLoader` :640-648: capture the `process.mainModule` **object**
(not the unbound `Module.prototype.require`). `kEmbRpcRequireSrc` :1386-1390:
invoke with the module receiver (`mod.require(name)`) or pass
`options.paths=[path.dirname(mod.filename)]`. If `process.mainModule` is
unavailable (probe `node -e` in step 0): keep today's bare behavior (cwd).
Effect: RPC-path relative requires resolve against the entry-module dir; the
source-feed classifier shares the same rule — one resolution truth.

### 3.3 Protocol deltas

- `GreenEmbRpcRequest`: add `caller_dir` (`std::string`; empty = entry-module
  base). Set body-side in `GreenBridgeRequireRpc` :4898: top-level body require
  → empty; fed-module injected require → the fed module's `__dirname` (§3.5).
- New descriptor kind **`source`**: `{kind:'source', v:<source text>,
  path:<resolved absolute path>}`. Produced by the emb-side feed branch (emb
  reads the file — synchronous fs read of a small source file on the emb thread
  is the same cost class as today's module load); serialized through
  `GreenSerializeValue` (green_conduit_endpoint.cc:1411 — add the case; trace
  the `GreenQueuedMessage` wire path, green_conduit_endpoint.h:39); consumed by
  `EmbRpcBuildGreen` :4824 (new branch).
- Emb-side descriptor cache: the feed branch does NOT populate
  `EmbRpcModuleCache` (body registry is the authoritative cache — §3.5).
  Optional emb-side `path → source-text` cache is allowed (correctness-neutral).

### 3.4 Body-side materialization (`EmbRpcBuildGreen` :4824, `source` branch)

1. Build the CJS wrapper source:
   `(function(exports, require, module, __filename, __dirname){ <SOURCE> })`
   and compile it in the body context via `v8::Script::Compile` — the
   `RelocateFunction` :5503-5507 precedent (same execution-state discipline).
2. The injected `require` must append the fed module's `__dirname` to nested
   specifiers: install hidden body global `__gtRequire(name, dir)` (FunctionTemplate
   in `InstallGreenAsyncGlobals` :7433 — sends `kRequire` RPC with
   `caller_dir=dir`), and a per-isolate cached helper
   `(function(d){ return function(n){ return __gtRequire(n, d); } })` compiled
   once per body → `makeRequire(dir)` → the closure passed as the wrapper's
   `require` arg. (Simplification allowed if a cleaner in-repo precedent
   surfaces — the CONTRACT is: injected require appends the fed module's dir.)
3. `module = {exports:{}}`; `__filename`/`__dirname` = descriptor `path` and its
   dir (this also fixes the undefined-`__dirname` quirk FOR FED MODULES).
4. Run the wrapper → the module's exports object is a real in-body JS object;
   mutations stay in-body.
5. Errors: wrapper compile/run throw → catch → format through the existing
   envelope (`"green require RPC: require('<name>') threw: <msg>"`, :3160-3164
   pattern) → body-side plain `v8::Exception::Error` (:4924-4930 pattern).
   **Never a FATAL / crash on any error path.**

### 3.5 Per-body registry + CJS cycle semantics

- Registry: **per green isolate**, `path → module-object` (C++ map keyed by
  isolate — `EmbRpcBridgeTable` :1731 precedent — or a hidden global Map on the
  body ctx; implementer's choice; must never hold cross-isolate handles).
- **Register-before-run**: `registry.set(path, moduleObj)` BEFORE the wrapper
  runs; a registry hit returns `moduleObj.exports` at hit time → standard CJS
  cycle semantics (partial exports), self-require settles, double-require in
  one body is `===` identical.
- Per-body copies: two bodies get two independent module instances (state
  divergence is the documented contract — §4).

### 3.6 GC-safety argument (why this cannot hit the FATAL class)

Fed source is pure JS by classification (`.node`/native never feed). A fed
module's native deps (`require('fs')` etc.) travel through the injected require
→ `kRequire` RPC → `EmbRpcDescribe` descriptors → `EmbRpcMakeProxy` :4810 —
the existing, proven-safe crossing (today's in-body require does exactly this).
No native objects are created or held in-body by this change; registry and
exports hold body-isolate JS objects only. The known FATAL class (null
native-context root for native-module objects in a shared-heap green isolate)
is not exercised: the feed path never touches native bindings in-body.

### 3.7 Globals visible to fed modules

Body-realm globals stay visible (wrapper shadows only the five CJS params):
`g`/shell (:12433-12475 — verify installation in the async body ctx :7597 path;
if absent there, the wrapper preamble may expose it — T8 depends on SOME
in-body-visible thread discriminator), timers (:7491-7519), `performance`,
`assert`; console guard still THROWS (:7521-7526, unchanged).

## 4. Borders & documented limitations

- **In-body ESM / `import()`**: still `Not supported` (zero ESM wiring in the
  green isolates; Node wires `SetImportModuleDynamicallyCallback` only in
  module_wrap.cc:1220-1234 bootstrap). Design A subsumes. Follow-up F2.
- **Native modules / builtins**: emb RPC unchanged. Uniform syntax, different
  execution location — semantic contract, not a defect.
- **Resolution base**: entry-module dir (`mainModule.filename`), cwd fallback
  (`node -e`). A worker DEFINED in a non-entry module requiring relatively
  resolves against the entry dir until spawn-origin capture lands (F1).
- **Per-body copies**: CJS semantics per isolate; stateful singletons diverge
  across bodies (pure helpers — the common case — are unaffected).
- `require('green_threads')` from a fed module → RPC path (unchanged); the
  in-body `g` global is the body-thread path.
- `EmbRpcModuleCache` same-name-different-base limitation persists for the RPC
  path (:960-966); the feed path keys by resolved path (correct).

## 5. Test matrix — `test/parallel/test-green-threads-inbody-require.js`

Fixtures under `test/fixtures/green-threads/` (a `fixture-*.js` in
test/parallel/ is NOT auto-discovered — LS_RE `^test-.*\.m?js$`,
test/testpy/__init__.py:36; parallel/ files must stay `test-`-prefixed):

- `inbody_util.js` — pure JS: text helper + `threadWho()` (returns the caller
  thread id via the in-body `g` — see T8 fallback) + marker export.
- `inbody_util_nested.js`, `inbody_cycle_a.js` + `inbody_cycle_b.js`,
  `inbody_syntax_error.js`, `inbody_util_spin.js` (busy ~300 ms),
  `inbody_entry.js` (file entry for T3), `inbody_util.mjs` (T11),
  `inbody_data.json` (T12).

| # | Case | Assert |
|---|---|---|
| T1 | absolute-path feed (child `-e`, parent embeds fixture abs path) | helper works, exact expected value |
| T2 | cwd-relative feed (spawnSync `cwd` = fixtures dir, `require('./inbody_util.js')`) | works (documented fallback rule) |
| T3 | mainModule-relative feed (spawn `node inbody_entry.js`; entry requires `./inbody_util.js`) | works — resolves vs entry dir (the magical base) |
| T4 | builtins unchanged (`require('node:os').platform()`, `require('os')`) | non-empty correct string (RPC path intact) |
| T5 | hybrid dep (fed util internally `require('node:os')`) | platform string returned via RPC fallback |
| T6 | nested feed (fed A requires `./inbody_util_nested` — relative, base = A's dir) | marker passes through A→B |
| T7 | registry identity (two requires of same path, one body) | `===` same object |
| T8 | **in-body execution (deterministic)**: fed util's `threadWho()` === worker's own `g.threadId()` | equal (today's RPC path would answer emb/main thread — unequal). Secondary: two concurrent workers' thread ids differ (GT_NUM_WORKERS=4). Fallback if `g` absent from async ctx: wrapper-exposed discriminator, else timing-parallelism (two spin workers, wall < 1.6× single spin) |
| T9 | cycles (A↔B) | settles within timeout, no hang, no crash (partial-export semantics) |
| T10 | errors: missing file; syntax-error fixture | clean rejections with message text; process survives (later require works) |
| T11 | `.mjs` | rejection matching today's ERR_REQUIRE_ESM-class behavior (unchanged) |
| T12 | `.json` | parsed object (RPC path — unchanged) |

Conventions: parent `spawnSync(process.execPath, ['-e', CHILD])` with env pins
`GT_SHARED_HEAP:'1'`, `GT_NUM_WORKERS:'4'` (T8), timeout 60000; zombie-bracket
every run; `node --check` test + every fixture.

**Gates:** new test green; full green-threads suite (existing 16 parallel
tests) green; conduit kill-gate ALL_GREEN 30/30; full cctest 194/194; seam
f1/f2 green; build `LINK node` + `LINK cctest`, 0 errors (`-j20`, tee).

## 6. Kill gates & stop rules

- Any GC-FATAL / SIGSEGV / CHECK-abort during feed tests → STOP. §3.6 says the
  design cannot create cross-isolate native refs; a crash means the protocol
  delta broke that invariant → diagnose or abort to documented fallback.
- Body-side compile strategy: (1) `v8::Script::Compile` in the body ctx
  (`RelocateFunction` precedent). If it fights execution-state arming (x25):
  (2) fallback — evaluate the wrapper through the existing body-side JS eval
  path (`new Function` proven in-body by feedin probe). Two-failed-strategies
  rule applies.
- Build subagent: NO builds / links / test runs / commits. Syntax-only checks
  (compdb + `clang -fsyntax-only`). Main agent builds, runs gates, commits.

## 7. Implementation order (build subagent)

0. **Probes first**: `node -e` → is `process.mainModule` defined? (fixes the
   fallback rule); is the `g` shell installed in the async body ctx (:7597 →
   :12433-12475 path)? (T8 shape); trace the descriptor wire path through
   `GreenSerializeValue` / `ConduitDeserializeMsg` (green_conduit_endpoint.cc
   :1383-1450, .h:39) to place the `source` kind; confirm the receiver-fixed
   resolve API for §3.1 step 3.
1. Resolution-base fix (§3.2) — smallest independent change; existing require
   behavior must stay green.
2. Protocol deltas (§3.3): `caller_dir` field; `source` descriptor kind through
   serializer + deserializer.
3. Emb-side feed branch (§3.1, §3.3): classification + file read + descriptor.
4. Body-side branch + registry + injected require (§3.4, §3.5).
5. Fixtures + test file (§5); `node --check` everything.
6. Report (<80 lines): files/lines changed, deviations from plan with reasons,
   open questions.

## 8. Follow-ups (documented, out of scope here)

- **F1** spawn-origin stack capture (worker-file resolution base).
- **F2** in-body ESM via Design A (own-heap isolate bootstrap).
- **F3** example adoption: streaming HN example worker uses
  `require('./gt_hn_stream_server_utils')` — SHIPPED 2026-12-15 (showcase
  commit: worker requires the helpers in-body; GT_LOG event tracing rides
  along).
- **F4** console-guard ergonomics for fed modules (existing behavior).
- **F5** package-type border: `_resolveFilename` ignores the `"type":"module"`
  package type, so a `.js` file under a type:module package is fed and rejected
  with a SyntaxError envelope instead of today's ERR_REQUIRE_ESM message —
  clean rejection, different text (review round 1, finding 3).
- **F6** shebang sources: Node's `Module._compile` strips a leading `#!` line;
  the feed wrapper does not, so a shebang'd module fails with a clean
  SyntaxError. Rare for required modules (review round 1, finding 4).