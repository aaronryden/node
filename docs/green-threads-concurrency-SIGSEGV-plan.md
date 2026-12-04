# SIGSEGV in `test-green-threads-concurrency.js` — investigation plan

**Worktree:** `/Users/aryden/dev/node-v26` · **Branch:** `feature/green-threads`
**Status:** compile-suspension fix committed (`abb608bd8a2`) — reduces crash rate but does NOT eliminate it. Independent root-cause review completed by subagent (session `ses_ddd220205ffeDbmonC3bY19R6H`) — verdict below.
**Scope:** this SIGSEGV is **orthogonal** to the async-drive-per-worker-isolate parallelism work (checkpoint `f76f213f46e`). Keep them as separate commits.

---

## 1. Symptom (empirically pinned)

- Flaky `SIGSEGV` (exit 139, silent — `spawnSync` child returns `res.status===null`, so the text dump is lost). Reproduced in-process with `lldb` (see §7).
- Trigger: `GT_SHARED_HEAP=1`, ~30 OS workers, 40 sync `fib26` COW-write bodies (`parent.values.push(...)` → 64 CoW writes/body) × 40 rounds. Body `stressBody` in `test/parallel/test-green-threads-concurrency.js` is **sync** (no `await`) → driven through the green **pool** path (`pool.Run`).
- Crash site: `GreenJSEntry` at `green_threads.cc:2429` (`if (gt->iteration_count() >= 2) return;`) — this path **returns without running the body, without `set_state(kComplete)`, and without `result_p.Reset`**. Later the RunTasks gather at `green_threads.cc:3120` reads the still-empty `result_p` as a null `Local<Value>` and `GreenCapture` dereferences it at `green_threads.cc:1171` (`if (value->IsUndefined())`) → SIGSEGV.
- Logged state (in-process debug markers): `result_p.IsEmpty()==true` **and** `threw==0` for exactly one body per crash (`[GTGT-EMPTY]`). Confirmed `cr_dbg.txt:636`.
- Measured rate (hammer 60 runs on `test/parallel/test-green-threads-concurrency.js`): **parent ≈13% (5/50)** → **after compile-suspension ≈2.5% (1/60)**. Still flaky.

## 2. Evidence that the body is simply never run

In-process debug prints (added to `src/green_threads.cc`, then removed — source is clean vs commit):
- 40 `CREATE` (all `iter=0`) → fresh GT per round.
- 40 distinct `ENTRY` pointers but 69 total `ENTRY` lines and 32 `BAIL` → **29 draws of GTs that were already drawn once**, and one GT (`0x792f2cc000`) driven ~10× in a single round.
- That GT's `iteration_count()` climbs `1, 3, 5, 6, 4, 8, 10, …` — the classic torn-read signature (non-monotonic `6 → 4` drop) of a single `uint32_t` incremented by several threads. **Every `BAIL` lands at `iter=10`.** (lines 535–625)
- `iteration_count_` is a plain **non-atomic `uint32_t`** (`green-thread.h:255`, `+= 1`), incremented at `green-thread-execution.cc:44` **without any lock**.

## 3. Root cause (subagent verdict — high confidence)

The SIGSEGV is an **empty result**, not a torn heap pointer:

1. `GreenJSEntry` gates body execution on `iteration_count() >= 2` (`green_threads.cc:2429`); the bail `return`s before the body and before `set_state(kComplete)`.
2. `iteration_count_` is torn under concurrent multi-worker drive, so the **first (only) legitimate draw can observe a torn value already `>= 2`** and bail — the body never runs and `result_p` stays empty.
3. The gather reads the empty `Persistent` as a null `Local<Value>` and dereferences it in `GreenCapture` (`green_threads.cc:1171`) → SIGSEGV, `threw==0`.

> Critical subtlety: making `iteration_count_` atomic **alone does not fix it** — it fixes the torn *read value* but not the *ordering race*: several workers can still increment before the first bail *reads*, so the first draw still observes `>= 2` and bails. This is exactly why the earlier atomic-`iteration_count_` attempt (session `ses_ddf94f032ffeoGo8UOwO35EcF6`) did not resolve the crash.

## 4. Answers to the four explicit questions (corrections to the brief)

- **Q1 — does the bail loop forever in the scheduler?** No. `GreenScheduler::ScheduleLoop` (`green-thread-scheduler.cc:262–308`) discards `current` and advances to the next queued GT; it does **not** re-enqueue the bail'd GT. So the bail is *fatal for the result* (empty `result_p` → crash) but **not** a liveness/infinite-loop problem. (The brief's "scheduler re-picks forever" framing is wrong.)
- **Q2 — any legitimate re-enqueue?** For a sync, non-yielding body: no. Partition enqueues each GT once (`schedulers_[i % num_workers]->EnqueueGlobal(gts[i])`, `green_threads.cc:2626–2629`); `Yield()` re-enqueues only truly-yielding bodies; `DrainReactivations()` only re-enqueues async bodies; completion drains, not re-queues. So duplicate draws must come from concurrent `RunGreenThread` calls on the same descriptor arriving from more than one worker's queue.
- **Q3 — can the torn `iteration_count_` itself cause the crash?** **Yes — this is the operative defect** (see §3). It is not "driven twice and clobbered"; it is "the gate fires on a torn `>= 2` on the first draw, so the body is never run."
- **Q4 — CoW barrier / `FlushGreenThreadDirtySet` / GC poll re-entering the entry?** No. `FlushGreenThreadDirtySet` (`green-thread-cow.cc:863–887`) only touches the per-GT `HeapRefTable`; the generated-code barrier routes through `HeapRefTable`; `PollForGCRequest` (`green-thread-cow.cc:525–549`) parks only under the env-gated forced-GC path (`GT_M2_FORCE_GC` is unset here, `cr_dbg.txt:1`). The whole-body writer scope serializes; it never re-drives. **CoW is a red herring for the re-drive.**

## 5. The honest gap (subagent caveat)

`cr_dbg.txt` shows one GT drawn by ~10 distinct pthread tids. The round-robin partition (`green_threads.cc:2626–2629`) says each GT lives in exactly one scheduler's queue, so **the read-only source does not obviously produce that multi-worker reachability** — either (a) the same GT lands in >1 worker's queue via a path not conclusively pinned, or (b) an instrumentation artifact. This gap does **not** change the verdict or the recommended fix: the fix makes the system correct regardless of how the duplicate reaches arise.

## 6. Recommended fix (subagent's ONE proposal)

**Replace the torn `iteration_count() >= 2` phase gate in `GreenJSEntry` with an atomic per-GT "body claim"**, so the body executes **exactly once** and every concurrent duplicate draw simply skips.

Concrete change:
1. Add one field to `GreenThread` (`green-thread.h`, grouped with the other state, near line 285):
   ```cpp
   std::atomic<bool> body_claimed_{false};
   ```
   and an accessor:
   ```cpp
   bool BodyClaimed() const { return body_claimed_.load(std::memory_order_acquire); }
   ```
2. In `GreenJSEntry` (`green_threads.cc`), **remove** the torn `iteration_count() >= 2` bail (lines 2425–2439) and insert, at the same point, an atomic claim done **before** the writer scope and body:
   ```cpp
   // Phase gate: run the body exactly once.
   // iteration_count_ is non-atomic and torn under concurrent multi-worker drive
   // (root cause): the old gate misfired on the first draw and skipped the body,
   // leaving result_p empty -> SIGSEGV. Claim atomically so concurrent duplicate
   // draws of the same gt simply skip.
   bool expected = false;
   if (!gt->body_claimed_.compare_exchange_strong(
           expected, true, std::memory_order_acq_rel)) {
     return;                 // another worker owns this body's execution
   }
   ```

**Why this is robust & low-risk:**
- The CAS winner runs the body under the existing process-global writer scope and sets `result_p` + `kComplete` (`green_threads.cc:2538`); every concurrent duplicate draw returns immediately. A torn `iteration_count_` can no longer make the body be skipped, and `result_p` is always populated.
- Observable behavior for the intended two-phase/yield model is unchanged (a phase-2 draw skips on the claim instead of on `iter>=2` — identical outcome, race-free).
- Touches only the entry gate + one field/accessor in `green-thread.h`. Does **not** touch the CoW writer scope, the isolate/invoke-disable scopes (`green_threads.cc:2436–2441`), compilation state, or the scheduler queueing — so previously-reverted `hold_scope`/invoke-disallow experiments are not reopened.

**Risk:** adding `std::atomic<bool>` changes `GreenThread` size/layout. Per shared AGENTS.md build playbook, any size/layout change to a struct persisted across the snapshot requires a **full rebuild incl. `mksnapshot`** (not a manual relink). Re-fetch `compile_commands.json` to confirm `V8_ENABLE_GREEN_THREADS` / `V8_ENABLE_GREEN_WORKER_EXECUTION_STATE` defines propagate before building.

## 7. Verification plan (NOT yet run — subagent was read-only)

1. **Build:** full `node` rebuild after the layout change (`make -j20` from node root, per AGENTS.md mksnapshot playbook). Do **not** manual-relink.
2. **Repro (exact harness pinned by the brief), many iterations:**
   ```
   lldb -b out/Release/node \
     -o 'env GT_SHARED_HEAP=1' \
     -o 'process launch /tmp/conc_child.js'
   ```
   `/tmp/conc_child.js` is the extracted `CHILD_STRESS` body (40 rounds × 40 concurrent fib26 COW-write bodies). Confirm: exit 0, **no** `[GTGT-EMPTY]`, **no** `[GTGT-BAIL]` preceding a completed round.
3. **Full suite assertion (correctness, not just survival):**
   ```
   python3 tools/test.py --mode=release parallel/test-green-threads-concurrency
   ```
   (optionally crank `STRESS_ROUNDS` / `STRESS_CONCURRENCY`) — confirm all `fib` values are correct, not merely that the child survives.
4. **Sanity:** re-confirm the async-drive parallelism gate still holds (checkpoint `f76f213`) so this fix doesn't regress the parallelism win.

## 8. Definition of done / commit discipline

- SIGSEGV rate → **0** across a sustained hammer (≥60 runs of `conc_child.js`) AND `python3 tools/test.py parallel/test-green-threads-concurrency` green.
- Commit as a **separate** commit from the async-drive checkpoint (`f76f213`). Do **not** claim the compile-suspension fix introduced or completed the fix.
- Keep debug markers OUT (source diff vs prior checkpoint = clean); the `[GTGT-*]` prints were already removed.

## 9. Current tree state

- HEAD `abb608bd8a2` — `fix(green-threads): suspend concurrent compilation for concurrent green pool drives` (compile-suspension + PrimeBody, gated `num_workers > 1`, without `ParallelBodyDispatchActive`). Pushed to origin.
- Source diff vs `f76f213f46e`: only `src/green_threads.cc` (compile-suspension fix); debug prints netted to zero. Untracked `green-async-cooperative-plan.md` left in place (out of scope).
- Next: implement §6 fix, full rebuild, run §7 verification, commit separately.
