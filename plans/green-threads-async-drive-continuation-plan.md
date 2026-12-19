# GREEN THREADS — OPTION B (async-drive + real awaited I/O) — Diagnosis & Fix Plan

**Status:** DIAGNOSIS COMPLETE. This file is the plan only. **Do NOT edit source to implement here** — a separate implementation subagent executes it, then verifies.
**Worktree / HEAD:** `/Users/aryden/dev/node-v26`, branch `feature/green-threads`, HEAD `b89c12d440d` (checkpoint `f76f213` "drive async continuations on separate OS workers" is an ancestor).
**Keep this fix SEPARATE from:** the SIGSEGV atomic body-claim fix `b89c12d440d` and the async-drive parallelism checkpoint `f76f213`. Do not reorder/rewrite those.

---

## 0. Requirement (Option B)

`examples/green_threads_http.js` must run in **shared-heap + parallel + async** mode and satisfy:

```js
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=2 ./out/Release/node examples/green_threads_http.js
// inside a handler:
const fileName = await green_threads.spawn(fibToFile, clamped);
async function fibToFile(fibN) {
  // ... compute fib, then ...
  await fs.writeFile(file, value.toString());   // real awaited I/O
  return path.basename(file);                    // RETURN the filename, file WRITTEN
}
```

Must **return the filename** and **actually write the file**, in `GT_SHARED_HEAP=1, W>=2`.

---

## 1. Reproduction (already reproduced on the committed binary)

```sh
cd /Users/aryden/dev/node-v26
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=4 ./out/Release/node /tmp/spawn_async_probe2.js
```
`/tmp/spawn_async_probe2.js`:
```js
const path=require('path');const os=require('os');const crypto=require('crypto');const fs=require('fs');const g=require('green_threads');
async function fibToFile(fibN){ const file=path.join(os.tmpdir(),`fib-${crypto.randomBytes(4).toString('hex')}.txt`);
  console.error('[BODY] entered'); await fs.writeFile(file,'hello'); console.error('[BODY] write resolved'); return path.basename(file); }
(async()=>{ console.error('[MAIN] calling spawn (await)'); const fn=await g.spawn(fibToFile,25); console.error('[MAIN] spawn resolved: '+JSON.stringify(fn)); })();
```
**Observed:** `[MAIN] calling spawn (await)` then `[MAIN] spawn resolved: {}`. `[BODY] entered` never prints — the body never runs at all.

Environment sweep (all on committed binary):
| Config | Result |
|---|---|
| `GT_SHARED_HEAP=1` only | body never runs → `{}` |
| `+ GT_ASYNC_WORKER_ISOLATES=1 + W=1` | body never runs → `{}` |
| `+ GT_ASYNC_WORKER_ISOLATES=1 + W=4` | body never runs → `{}` |
| serial (no `GT_SHARED_HEAP`) | body ENTERS but errors `ERR_INVALID_ARG_TYPE` on `fs.writeFile` (no callback) → the promisified form does not exist in this build |

Working contrast (same machine, committed binary):
```
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=4 /tmp/spawn_micro_probe.js
=> [MICRO] entered ... resolved: "micro-ok-50"        (pure compute + `await Promise.resolve()` → WORKS)
```

**Conclusion of repro:** parallel async-drive propagates values **only for pure compute + microtask await**. Any embedding-realm operation (`os`/`crypto`/`fs`/`path` native methods, or `require(...)`) is not reachable from the green async body.

---

## 2. Root Cause — the green async body has no working bridge to the embedding realm

A green async body (Option B "Option C" in-code) runs **green on the green isolate** in a **fresh V8 context** (`Context::New(green)`) that hosts only standard JS builtins + two installed globals: `gtRead` and `require` (`InstallGreenAsyncGlobals`, `src/green_threads.cc:1793-1819`). Node's embedding realm (`process`, `require`d modules `os`/`fs`/`path`/`crypto`, native bindings, the embedding libuv loop) is **not** reachable. Four independent breakages compound:

### RC1 — Closure lifting *skips* native/function-bearing modules (the "body doesn't even enter" cause for the example)
`RelocateFunction` → `LiftCapturedValues` pass-1 (`src/green_threads.cc:1385`, skip block **1464-1473**):
```cpp
if (contains_function(value)) {
   // ... comment says "resolve via a module shim of the same name" ...
   return;   // <-- actually leaves the free variable UNDEFINED
}
```
Any captured free variable whose value (or a nested prop) is a JSFunction is skipped and left `undefined` on green. Top-level `require('os'|'fs'|'path'|'crypto')` all contain native functions → **all skipped**. Empirical: with a body calling `os.tmpdir()`, output is `ReferenceError: os is not defined` (`/tmp/spawn_cap.js`). The comment at 1468-1472 describes the *intended* fix ("resolve via the matching pre-installed global / module shim") — **no such shim exists** in the green async context (`InstallGreenAsyncGlobals` installs only `gtRead`/`require`).

### RC2 — The `require` loader is captured on the GREEN context (no `process` → `require()` always returns an Error)
`GreenBridgeRequire` (`src/green_threads.cc:704`). On first call `g_green_emb_loader_isolate` is null, so line **724** does:
```cpp
GreenCaptureEmbLoader(emb ? emb : green, green->GetCurrentContext());   // <-- emb null => captures on GREEN
```
The green async context has **no `process`** (verified: `/tmp/spawn_proc.js` → `ERR:process is not defined`). So `process.mainModule.require` capture fails, `g_green_emb_loader_p` stays empty, and **every** `require(...)` returns the Error at **726-728**: `"green_threads.require: embedding loader unavailable"`. Empirical: `require('fs')` on green returns an `Error` object (`/tmp/spawn_introspect.js` → `ctor=Error|msg=green_threads.require: embedding loader unavailable`). **This is the single highest-leverage breakage**: once RC2 is fixed, the entire `require`-based embedding bridge (`GreenEmbWrapValue` → `GreenBridgeMethodCallback`) becomes usable.

### RC3 — `gtRead` only *reads* files (`src/green_threads.cc:1661` `GreenIoExecute`)
`GreenIoExecute` does `::open(path, O_RDONLY)` + `::read`. No write / timer / `fs.writeFile` support. The intended I/O bridge cannot express a write.

### RC4 — The embedding main loop is NOT pumped during the drive (async emb I/O can never complete)
`DriveGreenAsyncBodiesParallel`'s pump thread (`src/green_threads.cc:2313-2333`) pumps **only** `GreenIOLoop()` (a *fresh* dedicated loop, `src/green_threads.cc:1613-1620`). The embedding event loop (`uv_default_loop`, where Node `fs` async I/O and emb-Promise reactions actually run) is never drained while the drive runs. So even with RC1/RC2 fixed, a bridged `fs.writeFile` (emb, async) callback would never fire → body parks → idle timeout. The existing `GreenEmbReact` path (`:456`, `:556-606`) is *designed* for exactly this but has no pump to drive it.

### RC5 — `fs.writeFile` is not promisified in this build
`lib/fs.js:2326-2328`:
```js
function writeFile(path, data, options, callback) {
  callback ||= options;
  validateFunction(callback, 'cb');   // throws ERR_INVALID_ARG_TYPE when no callback
}
```
So `await fs.writeFile(path, data)` throws **even on the embedding realm** (confirmed in serial mode in repro). A promise form is required for `await` to work.

> **Why the body never *enters* the example (vs. the microtask case):** the example's very first statement is `path.join(os.tmpdir(), fib-${crypto.randomBytes(4)...})`. `os`/`crypto` are RC1-skipped → `ReferenceError` at the first line. The microtask body only touches `Promise.resolve()` (a green-available global) + plain data → runs to completion. Hence "compute + microtask works, real I/O doesn't run at all."

---

## 3. The Fix — minimal, all in `src/` + `lib/` (no `deps/v8/src` change)

The design already contains the bridging machinery (`GreenEmbWrapValue` wraps emb values; `GreenBridgeMethodCallback` round-trips method calls to the embedding realm and, at `:567-606`, bridges emb-Promise results to a green `GP` via `GreenEmbReact`). The four breakages above are simply the parts that were never finished. Fix them in order of dependency:

### FIX A — RC2: capture the embedding loader from the EMBEDDING realm  `[src/green_threads.cc]`
1. **Eagerly capture once on the embedding thread.** In `RunTasks`, right after `g_async_drive_scheduler` is created (`:2752`), add:
   ```cpp
   GreenCaptureEmbLoader(isolate, ctx);   // isolate+ctx are the EMBEDDING realm here
   ```
   This populates `g_green_emb_loader_p`, `g_green_emb_ctx_p`, `g_green_embedding_isolate` from the embedding realm (where `process` exists). Called once (guarded inside `GreenCaptureEmbLoader` at `:415`).
2. **Stop the green fallback.** Change `GreenBridgeRequire` `:724` to never capture from green:
   ```cpp
   // OLD:  GreenCaptureEmbLoader(emb ? emb : green, green->GetCurrentContext());
   // NEW:  (leave g_green_emb_loader_p unset-safe) -> if still empty, return the
   //       clear error; do NOT pass `green`. The eager capture in RunTasks (step 1)
   //       is the only capture site, and it uses the embedding realm.
   ```
   Concretely: at `:722-732`, if `g_green_emb_loader_p.IsEmpty()` after the eager capture, fall through to the existing "embedding loader unavailable" Error return — but remove the `green`-context capture argument so it can never succeed on green.

### FIX B — RC1: bridge lifted native modules instead of skipping  `[src/green_threads.cc]`
In `LiftCapturedValues` pass-1, replace the skip at `:1464-1473` (`if (contains_function(value)) { ...; return; }`) with a **bridge-spec** path:
- Add a `LiftSpec` kind `is_bridge = true` holding a `std::unique_ptr<Persistent<Value>>` rooted on the **embedding** isolate (the raw captured module, e.g. the `fs`/`os`/`path`/`crypto` exports).
- In pass-2 (green isolate current, `:1486-1519`), for `is_bridge` specs, wrap the emb module with `GreenEmbWrapValue(green, green_ctx, emb_iso, emb_ctx, emb_module, emb_module)` and install the green proxy under the captured name (`green_ctx->Global()->Set(name, proxy)`).
- `GreenEmbWrapValue` already (a) wraps method children as `GreenBridgeMethodCallback`-backed green functions that round-trip to emb, (b) recurses into nested plain objects, and (c) bridges emb-Promise method results via GP (`:567-606`). So `os.tmpdir()`, `crypto.randomBytes()`, `path.join()`, `path.basename()` all execute on the embedding realm and copy results back to green; `fs.writeFile` (once RC5) returns an emb Promise that bridges.
- **Dependency:** FIX A must run first (loader captured) so `GreenEmbWrapValue` can load the module on emb. `LiftCapturedValues` runs inside `RelocateFunction`/`SetupAndRunGreenAsyncBody`; because the eager capture happens earlier in `RunTasks`, the loader is ready.
- **Scope guard:** `RelocateFunction`/`LiftCapturedValues` are shared with the **sync** path. For sync bodies, a bridged native module whose method is called executes synchronously on the embedding realm during the green drive — acceptable (sync bodies already block the cooperative thread), but verify no new reentrancy; if it interferes, scope the bridge to `data->async_green` only.

### FIX C — RC4: pump the embedding main loop during the drive  `[src/green_threads.cc]`
In `DriveGreenAsyncBodiesParallel`'s pump thread (`:2317-2320`), make the single pump drain **both** loops so bridged emb async I/O (`fs.writeFile`) completes while `gtRead` still completes on its own loop:
```cpp
pump = std::thread([&pump_stop]() {
  uv_loop_t* gloop = GreenIOLoop();
  uv_loop_t* emloop = /* the embedding loop fs uses — see NOTE below */;
  while (!pump_stop.load(std::memory_order_acquire)) {
    uv_run(emloop, UV_RUN_DEFAULT);   // emb async I/O + emb-promise reactions
    uv_run(gloop,  UV_RUN_DEFAULT);   // gtRead completions
  }
});
```
**NOTE (implementer, verify):** Node's `fs` async I/O may use `uv_default_loop()` or `env->loop()` depending on build. Confirm which loop `fs.writeFile` submits to (add a `__dbg`/probe: submit `fs.writeFile` and check `uv_loop_get_data`/`uv_loop_configure`), and pass that loop. Pumping must be **single-threaded** (the pump thread already owns `GreenIOLoop`) to respect libuv's "one caller per loop" rule — do not let drive workers also pump.
- Concurrency note: the drive workers only pump **green** microtask queues (`PerformCheckpoint`). Adding embedding-loop pumping on the pump thread keeps worker/green and emb loops on separate hands. Watch for reentrancy if a bridged emb callback synchronously calls back into a green body (should not for `fs.writeFile`).
- If pumping the shared emb loop proves unsafe/complex, **fallback**: route the write through the green I/O bridge — extend `GreenIoExecute` to support a file **write** op (submit to `GreenIOLoop`, already pumped) and expose it as a green global the body awaits. This avoids touching the embedding loop entirely but is more rework of the I/O model and moves the example off raw `fs.writeFile`. Prefer the pump fix first; use the fallback if the pump fix is unsafe.

### FIX D — RC5: promisify `fs.writeFile`  `[lib/fs.js]`
Add the standard promise form at the top of `writeFile` (`lib/fs.js:2326`):
```js
function writeFile(path, data, options, callback) {
  if (callback === undefined) {
    return new Promise((resolve, reject) => {
      writeFile(path, data, options, (err, ...) =>
        err ? reject(err) : resolve(...));
    });
  }
  callback ||= options;
  validateFunction(callback, 'cb');
  ...
}
```
`options` may be the 2nd-or-3rd positional arg; when `callback === undefined` treat `options` as options (as the existing `callback ||= options` already does) and default it. This matches upstream Node semantics and is the minimal change to make `await fs.writeFile(...)` return a thenable that resolves on write completion. (Low risk; add a regression test in `test/parallel/`.)

### Net effect for the example (end to end)
1. `SetupAndRunGreenAsyncBody` re-parses `fibToFile` green; `LiftCapturedValues` now **bridges** `os`/`crypto`/`path`/`fs` (FIX B) and lifts `fib` (plain fn, already works). Body enters.
2. `path.join(os.tmpdir(), ...)` → emb, returns string → copied green.
3. `fs.writeFile(file, value)` → emb, **promisified** (FIX D) → emb Promise → bridged to green `GP` via `GreenEmbReact` (FIX C pumps emb loop so the write completes) → body resumes. **File written.**
4. `return path.basename(file)` → emb string → green.
5. Body promise fulfilled → `GreenGreenCaptureSettle` captures → `RunTasks` copies to the embedding caller resolver → `await g.spawn(...)` resolves **with the filename**.

---

## 4. Files + exact locations touched

| File | Location | Change |
|---|---|---|
| `src/green_threads.cc` | `RunTasks` after `:2752` | Eager `GreenCaptureEmbLoader(isolate, ctx)` (FIX A step 1) |
| `src/green_threads.cc` | `GreenBridgeRequire` `:722-732` | Remove green-context capture; rely on eager emb capture (FIX A step 2) |
| `src/green_threads.cc` | `LiftCapturedValues` pass-1 `:1464-1473` + pass-2 `:1486-1519` | Add `is_bridge` LiftSpec; wrap+install native modules via `GreenEmbWrapValue` (FIX B) |
| `src/green_threads.cc` | `DriveGreenAsyncBodiesParallel` pump `:2317-2320` | Pump embedding main loop alongside `GreenIOLoop` (FIX C) |
| `lib/fs.js` | `writeFile` `:2326` | Add promise form when no callback (FIX D) |
| `examples/green_threads_http.js` | body | See §5 — convert the sync `fs.writeFileSync` body to the async `await fs.writeFile` form (only after the above fixes); verify it returns filename + writes file. |

**Intentionally NOT touched:** `deps/v8/src` green-thread-scheduler/CoW (the block/reactivate model already handles parking+resume for async bodies); the SIGSEGV atomic body-claim (`b89c12d440d`); the async-drive parallelism checkpoint (`f76f213`).

---

## 5. Minimal repro test to add

Add `test/parallel/test-green-threads-optB-async-io.js`:
```js
'use strict';
require('./_test_common.js');
const common = require('../common');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const green_threads = require('green_threads');

const GT = process.env.GT_SHARED_HEAP && process.env.GT_ASYNC_WORKER_ISOLATES;
common.mustCall(() => {
  async function fibToFile(fibN) {
    const file = path.join(os.tmpdir(), `fib-${crypto.randomBytes(4).toString('hex')}.txt`);
    await fs.writeFile(file, fibN.toString());
    return path.basename(file);
  }
  return async () => {
    const name = await green_threads.spawn(fibToFile, 42);
    common.mustCall(() => {
      const file = path.join(os.tmpdir(), name);
      const content = fs.readFileSync(file, 'utf8');
      common.deepEqual(content, '42');
    }, 1)();
  };
}, 1)();
```
Run gates (see §6). Also add `test/parallel/test-green-threads-optB-require-bridge.js` asserting `spawn(async () => require('os').platform())` returns a string and `spawn(async () => { const fs=require('fs'); await fs.writeFile(p,'x'); return 'ok'; })` writes `p`.

### Example body conversion (`examples/green_threads_http.js`)
After the native fixes, convert `fibToFile` from the sync `fs.writeFileSync` pattern to:
```js
async function fibToFile(fibN) {
  const value = fib(fibN);
  const file = path.join(os.tmpdir(), `fib-${crypto.randomBytes(4).toString('hex')}.txt`);
  await fs.writeFile(file, value.toString());
  return path.basename(file);
}
```
and in the handler `const fileName = await green_threads.spawn(fibToFile, clamped);` (add `async` to the handler).

---

## 6. Build + verify (ALL builds `-j20`, one build at a time; verify the binary is fresh before running)

Preflight (`AGENTS.md`):
```sh
cd /Users/aryden/dev/node-v26 && pwd && git rev-parse --show-toplevel && git branch --show-current
ps -eo pid,args | grep -iE 'ninja|/clang|cc1plus' | grep -v grep   # must be empty
ps -eo pid,args | grep -E '[n]ode' | grep -v grep                    # no zombie node
```

Build (source change spans `src/green_threads.cc` + `lib/fs.js`; `lib/fs.js` is read at runtime, `green_threads.cc` needs a full rebuild + mksnapshot because layout/relocate code changes):
```sh
# flag/flag-gypi changes NOT involved here (flags already ON), but .gypi/.cc change => rebuild.
rm -f out/Release/build.ninja
python3 configure.py --ninja
ninja -C out/Release node -j20 2>&1 | tee /tmp/gt_optB_build.log
grep -E 'error:|LINK node|ninja: build stopped' /tmp/gt_optB_build.log   # expect LINK node, no error
```
Sanity (flags on):
```sh
./out/Release/node -e "console.log('ok', process.versions.node)"   # v26-pre, green threads compiled
```

Verify (expect the example body to ENTER, write the file, and return the filename string — NOT `{}`):
```sh
# 1) direct repro
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=4 ./out/Release/node /tmp/spawn_async_probe2.js

# 2) matrix (bridge now works; os/crypto/path/fs bridged; fs.writeFile written)
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=2 ./out/Release/node /tmp/spawn_matrix2.js
# expect: B3/B4 (os) resolve to "B3-os/..." / "B4-both" (previously {})

# 3) required parallel-async gate
python3 tools/test.py --mode=release parallel/test-green-threads-optB-async-io.js
python3 tools/test.py --mode=release parallel/test-green-threads-optB-require-bridge.js

# 4) end-to-end HTTP example (parallel)
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=4 ./out/Release/node examples/green_threads_http.js &
curl -s 'http://localhost:8124/fib?n=30' ; kill %1
# response is a filename; the matching file in $TMPDIR contains fib(30).

# 5) regress the whole green suite (ensure RC fix didn't break sync/microtask paths)
python3 tools/test.py --mode=release parallel/test-green-threads-closure.js \
                       parallel/test-green-threads-async-context.js \
                       parallel/test-green-threads-concurrency.js

# 6) timing sanity (parallel async-drive still parallel for compute)
GT_SHARED_HEAP=1 GT_ASYNC_WORKER_ISOLATES=1 GT_NUM_WORKERS=4 ./out/Release/node /tmp/gt_seq.js   # expect W4 ~ W8, < W1
```

### Expected results
- `/tmp/spawn_async_probe2.js`: prints `[BODY] entered` and `[BODY] write resolved`; `[MAIN] spawn resolved: "<filename>"` (a real string, not `{}`); a file exists in `os.tmpdir()` containing `hello`.
- `spawn_matrix2.js`: `B3`/`B4` resolve to real strings (not `{}`).
- New gates pass; HTTP example returns a filename whose file contains `fib(30)`.

---

## 7. Risks, verification order, and rollback

**Risks (non-trivial):**
- **RC4 loop-pumping is the riskiest change.** Pumping the embedding main loop from the pump thread changes shared-embedding state; must stay single-loop-owner (pump thread only), and must not deadlock if the emb loop blocks. **Verify C first in isolation:** after FIX A + C (before D/B), confirm a bridged *async* emb op completes (e.g. `spawn(async()=>require('fs').promises.writeFile(...))`) rather than idle-timeout. If pumping the emb loop is unsafe, switch to the §3 FIX-C fallback (write via `GreenIoExecute` + green `gtRead`-style global), which needs no emb-loop pumping.
- **FIX B shared with sync path:** bridged native calls on the embedding realm from a sync green body can change sync-body timing/behavior. **Scope-guard** the bridge to `data->async_green === true` if any sync regression appears.
- **RC5 `lib/fs.js`:** adding promise support is broadly observable. Test with the normal (non-green) Node suite to ensure no regression to existing `fs` semantics; keep the promise branch additive (only when `callback === undefined`).
- **CoW/thread-safety:** the bridge installs emb-rooted `Persistent`s (`GreenBridgeMethod`) and resolves on the emb realm; keep the AlwaysAllocate/CAS + per-worker handle-scope window as-is (it already covers all-async at `:2886-2912`). Do **not** arm x25 via `CallCFunction` (per BUILD-DEBUG-PLAYBOOKS).

**Verification order (fail-fast, cheapest first):**
1. FIX D (`lib/fs.js`) + a plain `node -e` check that `fs.writeFile(p,'x')` (no cb) now returns a Promise and writes `p`.
2. FIX A (loader) + verify `await g.spawn(async()=>require('os').platform())` returns a string (not the "loader unavailable" Error).
3. FIX B (lift bridge) + verify `os`/`crypto`/`path`/`fs` reachable green (matrix resolves, not `{}`).
4. FIX C (loop pump) + verify a bridged **async** emb I/O completes (no idle timeout).
5. Full example + new gate + regression suite (§6 steps 3-6).

**Rollback:**
```sh
cd /Users/aryden/dev/node-v26
git stash            # revert src/green_threads.cc + lib/fs.js + example edits
git checkout f76f213 -- examples/green_threads_http.js   # restore sync fs.writeFileSync example
python3 configure.py --ninja && ninja -C out/Release node -j20 2>&1 | tee /tmp/gt_optB_rollback.log
# confirm original repro still shows the *documented* {} (known limitation) and no new failures vs b89c12d440d baseline.
```
Because this fix touches only additive bridge logic + one `lib/fs.js` branch, `git stash` + rebuild fully reverts; no `deps/v8` re-snapshot or flag reconfigure is required (flags already ON).

---

## 8. What this plan deliberately does NOT do
- Does **not** fix the flaky SIGSEGV (atomic body-claim, `b89c12d440d`) — left untouched.
- Does **not** change the async-drive parallelism checkpoint `f76f213` dispatch model.
- Does **not** add new env flags or change `common.gypi`/`features.gypi` GT flag defaults.
- Does **not** modify the `deps/v8/src` green-thread scheduler/CoW — the block/reactivate/parking model already supports async bodies; the gap is purely the embedding-realm bridge.
