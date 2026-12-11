# Per-Environment Root Cert Store (Codex Option B) — cure the cross-thread TLS-hook abort

**Status: APPROVED by Codex round 5 (`/tmp/codex_out6.log:758-760`,
2026-12-11) — implementable as written.** Review history: v1→v2 per round 1
(`/tmp/codex_out2.log:2288-2373` REVISE); v2→v3 per round 2
(`/tmp/codex_out3.log:2162-2176` REVISE — REQ-2 residual + 3 new-problem
items); v3→v4 per round 3 (`/tmp/codex_out4.log:2169-2179` REVISE —
duplicate-pointer ownership); v4→v5 per round 4
(`/tmp/codex_out5.log:2005-2018` REVISE — Layer-1b reference accounting).
Round 5 APPROVED: "The v5 Layer 1b case accounts for exactly two owned
references… The T7b row, §4.2 contract, and test case agree… I found no
blocking issue in the v4→v5 wording and accounting changes." Implementation
gated on §4.5 teardown-exclusivity PROOF TABLE (P0, §8(a) blocking
prerequisite).**
**IMPLEMENTED & VERIFIED 2026-12-11 — lands in the commit carrying this file
(`crypto: make the root cert store per-Environment`), stacked on guard commit
a9fc4ca52fe which closed the §4.5 proof-table gate (Row 2b GAP → owning-boundary
guards, see the §4.5 P0 RESULT note below). All layers green: Layer-1a TDD red
pre-fix (exit 134 SIGABRT, cleanup_queue-inl.h:24 duplicate
`(CleanupRootCertStore, nullptr)` insert) → green post-fix; Layer-1b 3/3
contract tests (concurrent acquire-vs-reset UAF-free; pointer-identical
duplicate exact ref accounting; non-empty-reset stretch); Layer-2 11/11 +
extended 14/14 (incl. the 2 worker-runner tests and 2 .mjs fetch variants P0's
glob had missed); cctest `NodeCrypto*` 7/7; conduit acceptance ALL_GREEN 30/30;
seam f1/f2 exit 0; Layer-3 FEASIBLE — spawnAll × 4 bodies, main-realm
setDefaultCACertificates([fake-startcom]), local https server, 4 TLS handshakes
against ONE Environment, main-agent repro DIAG4_OK exit 0. CEO.md item 20
carries the full record.**
**SIGN-OFF 2026-12-11 — independent implementation review (codex gpt-6-sol,
read-only): round 1 REVISE with two blocking findings — (1) claimed
use-after-free at test_node_crypto.cc:269 (non-empty-reset test: first reset
transfers the parse result's only reference to the state; a later reset frees
it; the next iteration's up_ref touches freed memory), (2) post-reset
comparison mutation at crypto_context.cc:1979 + QUIC tlscontext.cc:508/:571
(an SSL context can still own the old shared store while state points to a
rebuilt store; pointer comparison false → CA/CRL/flag changes mutate the old
store). Both REFUTED with source evidence: (1) the shipped OpenSSL
`X509_STORE_add_cert` up_refs before storing
(deps/openssl/openssl/crypto/x509/x509_lu.c:386-426 — `X509_OBJECT_up_ref_count`
:404; set1 :447-457), so every store holds an INDEPENDENT certificate
reference and no schedule drops the last reference before the next up_ref —
and under stealing semantics the production BuildRootCertStoreLocked
(:1128-1132) + reset (:1260-1263) and the pre-fix upstream code would
deterministically double-free; the test passes 100/100 iterations with
exact-count teardown assertions; (2) the comparison logic is byte-identical
pre/post (old a9fc4ca52fe:1772-1783 vs new :1966-1985 — comments only; QUIC
comparison lines are unchanged context in the diff) and §4.4 anticipated
exactly this outcome ("keeps sharing/holding the OLD store") with a
memory-safety promise that holds (installs hold owned refs; reset frees only
the state's reference). Round 2: both findings CONCEDED — **VERDICT:
APPROVED** (/tmp/codex_out_impl2.log:1145-1151; "I relied on the wrong
ownership model"). DOCUMENTED FOLLOW-UP (non-blocking, separate review):
comparison-site trust-isolation hardening — post-reset an SSL context may
still mutate the old shared store via addCACert/addCRL/setFlags (memory-safe;
pre-existing upstream trust-semantics property, unchanged in frequency/harm
by this commit).**
**Branch:** `feature/green-threads` · **Worktree:** `/Users/aryden/dev/node-v26` · HEAD `1ca10e3f8ce`
**Owner decision:** user directive 2026-12-10 — "lets go try to implement B like codex recommends".

---

## 1. Goal & non-goals

**Goal.** Remove the single-thread constraint on TLS handshakes by making the root
cert store + its cleanup hook **per-Environment** instead of per-thread. After this
change, ANY OS thread sharing one `Environment` may perform the first default-root-store
TLS context creation without aborting, without a use-after-free window on the
store/reference handoff, and without leaking.

**Non-goals (explicit scope boundary):**
- This does NOT make a shared Environment generally thread-safe. The fetch-RPC path
  has other Environment/V8/event-loop accesses that need their own audit before RPC
  servicing is actually spread across drive workers (Codex consult #1: "fixing this
  crypto assertion alone does not establish that a single Node Environment can safely
  execute arbitrary TLS setup concurrently on multiple threads"). Enabling
  multi-worker fetch routing is a FOLLOW-UP campaign step.
- No changes to `CleanupQueue` identity/semantics (repo-wide; Codex: changing it
  "conceal[s] the ownership bug"). `CleanupQueue` does NOT become generally
  thread-safe against unrelated concurrent hook additions (Codex R5) — out of scope.
- No changes to `lib/` JS surface, `env.h`, or `node.gyp`.
- **`crypto_context.h` gains exactly two new FUNCTION declarations, using only
  types already visible in the header** (round-1 revision, was "header unchanged"
  in v1; round-2 item 1 replaced v2's `std::unique_ptr<X509Set>` signature —
  `X509Set`/`X509Less` live in `crypto_context.cc:89-94` and must NOT be named by
  the header): `AcquireRootCertStore` (owned-reference acquisition — required for
  the atomic handoff, §2/§4.2; visible to `src/quic/tlscontext.cc`) and
  `ResetRootCertStoreForEnv(Environment*, std::vector<X509*>*)` (internal reset
  entry — vector-of-owned-certs signature, visible to the cctest). NO new TYPES
  in the header. All EXISTING exported signatures are unchanged; no JS-visible
  surface changes.
- No mandatory ASAN build in the verification matrix (Codex R9: "useful for the
  teardown boundary but need not be a mandatory rebuild ... cannot replace a correct
  ownership protocol"); sanitizer runs are a disclosed stretch goal.

**Why it's worth it:** the abort class is real and reproduced (X7.5-era findings;
`spawnAll` + fetch = abort); QUIC on a non-main thread is a SECOND exposure of the
same bug independent of green threads (`src/quic/tlscontext.cc:483-503`); and the
fix unblocks the green-spawn API constraint (no `spawnAll` for fetch bodies,
MAX_LIMIT=8 envelope) that the HN server/spider examples had to design around.

## 2. Mechanism (verified against source 2026-12-10; Codex re-verified independently)

- `src/crypto/crypto_context.cc:97` — `static thread_local X509_STORE* root_cert_store = nullptr;`
- `:102` — `static thread_local std::unique_ptr<X509Set> root_certs_from_users;`
- `:103` — `static thread_local bool has_cleanup_hook = false;`
- `:105-119` — `CleanupRootCertStore(void*)`: frees the CALLING thread's store +
  user certs; `has_cleanup_hook = false`.
- `:121-128` — `EnsureRootCertStoreCleanupHook(env)`: guarded ONLY by the
  thread-local flag; registers `env->AddCleanupHook(CleanupRootCertStore, nullptr)`.
- `:130-137` — `GetOrCreateRootCertStore(env)`: ensure-hook, then lazily build
  `root_cert_store = NewRootCertStore(env)`. Returns a BORROWED pointer.
- `src/env-inl.h:812-814` — `AddCleanupHook` → `cleanup_queue_.Add(fn, arg)`;
  queue is per-Environment (`src/env.h:1238`).
- `src/cleanup_queue-inl.h:20-25` — `Add`: `emplace(cb, arg, counter++)` then
  `CHECK_EQ(insertion_info.second, true)`. NOTE (Codex R1/4): the unordered_set
  mutation itself is unsynchronized — two concurrent `Add`s race on the container,
  not just on identity.
- `src/cleanup_queue.cc:47-50` — identity/equality is `(fn_, arg_)` ONLY;
  counter is ordering, not identity.
- `src/cleanup_queue.cc:27-40` — `Drain()`: runs each hook, then erases it from
  the set. The erase hashes/compares the stored pointer VALUES and never
  dereferences `arg_` — a hook may free/delete its own `arg` state during Drain
  safely (Codex R2).
- `src/env.cc:1320-1348` — `Environment::RunCleanup()`: `cleanup_queue_.Drain()`
  runs on the MAIN thread during env teardown, after `ClosePerEnvHandles()` /
  `CleanupHandles()`, looping until queue + realm cleanup are empty.

**The abort:** thread A's first TLS handshake registers `(CleanupRootCertStore,
nullptr)` in the shared env queue. Thread B's first handshake — its thread-local
`has_cleanup_hook` is ALSO false — adds the IDENTICAL `(fn, nullptr)` to the SAME
queue → duplicate → `CHECK` abort. Design origin: `83f5cc74fcf` "crypto: make
--use-system-ca per-env rather than per-process" (upstream PR-URL nodejs/node#60678).
Upstream never trips it: one Environment ≈ one thread, so the per-thread flag and
per-env queue coincide. This fork's drive-worker pool shares one Environment → they diverge.

**Second exposure (no green threads needed):** QUIC `TlsContext` setup
(`src/quic/tlscontext.cc:483-485, 490-492, 500-503, 557-561`) calls
`GetOrCreateRootCertStore(env)` from QUIC threads; a QUIC thread + any other
thread doing a first handshake = same double-insert.

**The handoff race (round-1 REQUIRED CHANGE 1 — new in this design):**
`GetOrCreateRootCertStore()` returns a BORROWED pointer and its callers
`up_ref` AFTER the call returns: `SecureContext::SetRootCerts`
(`crypto_context.cc:1852` get, `:1855` up_ref) and QUIC
(`tlscontext.cc:483-485, 490-492`). With a per-Environment shared store, a
concurrent `ResetRootCertStore` (or the teardown hook) can free the state's
reference IN THAT GAP → the installing thread up_refs a freed store (UAF).
Today this is safe only because the store is per-thread (no interleaving possible
on one thread). The fix MUST make acquire-and-up-ref atomic w.r.t. reset →
`AcquireRootCertStore` (§4.2), used at every installing caller.

**OpenSSL facts that make the fix viable (Codex-verified):**
- `X509_STORE`/`X509` use atomic reference counts; store insertion is locked
  (`deps/openssl/openssl/crypto/x509/x509_lu.c:226`).
- `SSL_CTX_set_cert_store` TAKES OWNERSHIP of the passed reference.
- Private-copy paths transfer ownership of a fresh `NewRootCertStore(env)` result
  to the ctx WITHOUT up_ref (`crypto_context.cc:1777-1780`, `tlscontext.cc:500-503,
  557-561`).
- Custom CA/CRL mutations already live on the context-owned copy
  (`crypto_context.cc:1772-1783` `GetCertStoreOwnedByThisSecureContext`,
  `SetCACert :1792-1801`).

**Caller inventory (complete — Codex grep round 1 + re-grep 2026-12-10):**
- Installing callers (borrow → up_ref gap; MUST switch to `AcquireRootCertStore`):
  `crypto_context.cc:1852` (SetRootCerts), `tlscontext.cc:483`, `tlscontext.cc:490`.
- Comparison-only callers (borrowed pointer, value-only compare; stay on
  `GetOrCreateRootCertStore` under the documented contract §4.4):
  `crypto_context.cc:1777`, `tlscontext.cc:500`, `tlscontext.cc:558`.
- `NewRootCertStore` internal caller: `crypto_context.cc:135` (lazy build).
  Private-copy callers: `crypto_context.cc:1778`, `tlscontext.cc:501`, `:559`.
- cctest: `test_node_crypto.cc:18` calls `NewRootCertStore(nullptr)` ONLY —
  there is NO caller of `GetOrCreateRootCertStore(nullptr)` anywhere (Codex
  confirmed by grep; re-confirmed).

## 3. Current-design inventory (every touchpoint, with file:line)

| # | Touchpoint | Location | Behavior that MUST be preserved |
|---|---|---|---|
| T1 | thread_local triple | `crypto_context.cc:97,102,103` | — (all three are REMOVED) |
| T2 | `CleanupRootCertStore(void*)` | `:105-119` | frees store + user certs at env teardown |
| T3 | `EnsureRootCertStoreCleanupHook` | `:121-128` | registers hook once per env; no-op for `env == nullptr` |
| T4 | `GetOrCreateRootCertStore(env)` | `:130-137` | lazy build; returns BORROWED pointer. Post-fix: comparison-only callers (§2 inventory); installing callers move to T4b. `env == nullptr`: REJECTED with `CHECK_NOT_NULL` (round-1 R4: no caller exists; v1's process-lifetime fallback state is REMOVED) |
| T4b | `AcquireRootCertStore(env)` | NEW (`crypto_context.h`) | owned-reference acquisition under the state mutex (REQUIRED CHANGE 1); exported for `tlscontext.cc` + cctest use |
| T5 | `NewRootCertStore(env)` | `:1005-1060` | exported (`crypto_context.h:22`); caller OWNS the returned reference; FRESH store, NO hook registration, NO state creation (private-copy paths rely on this — REQUIRED CHANGE 3); user-certs-reset → user-only store (even if EMPTY); else `NODE_OPENSSL_SYSTEM_CERT_PATH` load (errors popped), `ssl_openssl_cert_store` → `X509_STORE_set_default_paths`, else bundled + `use_system_ca` + `NODE_EXTRA_CA_CERTS`. **`use_system_ca` env-vs-process distinction PRESERVED in both shared-store and fresh-copy construction**: `env->options()->use_system_ca` when `env != nullptr`, else `per_process::cli_options->per_isolate->per_env->use_system_ca` fallback (`:1027-1039`, read under `cli_options_mutex` — round-1 corrections) |
| T6 | `GetUserRootCertificates` native | `:1189-1200` | `CHECK_NOT_NULL(root_certs_from_users)`; converts set to string array (registered `:1381`, external-ref `:1429`). Codex R3 ENDORSED: up_ref snapshot under state lock → V8 conversion after unlock → release snapshot |
| T7 | `ResetRootCertStore` native | `:1202-1263` | `tls.setDefaultCACertificates` native side (registered `:1379`, ref `:1428`); EMPTY array → free store + NULL it + empty user set (lazy rebuild next acquire; post-fix handed to T7b as the empty-vector path — same semantics); non-empty → parse (V8 work BEFORE any lock; zero-valid-certs still throws as today `:1234-1238`), swap user set, free store + NULL it. Existing SSL_CTXs keep old store via their own refs. Post-fix: V8 parse stays in the native wrapper; dedup + store mutation move to internal entry T7b (NO pre-dedup in the wrapper — each parsed cert is separately owned and the entry's defensive insert handles duplicates) |
| T7b | `ResetRootCertStoreForEnv(env, std::vector<X509*>*)` | NEW (`crypto_context.h`) | internal reset entry taking ownership of the vector; **EACH SLOT CARRIES A DISTINCT OWNED `X509` REFERENCE** (round-3 required change: each slot holds exactly one owned reference — an already-owned result, e.g. a fresh parse, serves as that slot's reference WITHOUT an extra up_ref; a rejected insert frees ONLY the rejected slot's own reference, so pointer-identical duplicates can never leave the set dangling — §4.2 ownership contract, round-4 accounting fix) (empty vector = reset-to-no-user-certs path); signature uses ONLY header-visible types (round-2 item 1 — `X509Set` stays .cc-internal); the cctest's reset-handoff test (Layer 1b) calls it directly without V8 (round-1 REQUIRED CHANGE 4 / R6) |
| T8 | `SecureContext::SetRootCerts` | `:1849-1857` | installs default store into SSL_CTX; called from `addRootCerts` (`lib/internal/tls/secure-context.js:183`) when no `ca` option. Post-fix: switches to `AcquireRootCertStore` (one call = atomic acquire+own; `:1855` up_ref folds into T4b) |
| T9 | `GetCertStoreOwnedByThisSecureContext` | `:1772-1783` | pointer-compare `SSL_CTX_get_cert_store == GetOrCreateRootCertStore(env)` → private copy via `NewRootCertStore(env)` (ownership transferred, no up_ref); per-ctx cache `own_cert_store_cache_`. Comparison stays borrowed; contract §4.4 |
| T10 | QUIC TlsContext | `src/quic/tlscontext.cc:483-485, 490-492` (install) + `:500-503, 557-561` (compare→private copy) | install sites switch to `AcquireRootCertStore`; comparisons stay borrowed |
| T11 | JS surface | `lib/tls.js:143-220` | `setDefaultCACertificates` → native `resetRootCertStore` + module-cache reset; `cacheDefaultCACertificates` reads `getUserRootCertificates()` after reset; snapshot serialize/deserialize callbacks `:222-242` manage JS caches ONLY, never the native store — ALL UNCHANGED; intended cross-realm behavior defined in §4.6 |
| T12 | cert caches | `:1062-1095` `CleanupCachedRootCertificates` + `GetBundledRootCertificates`/`GetSystemStoreCACertificates`/`GetExtraCACertificates` | process-global immutable-after-load caches w/ loader-thread mutexes; read from any thread (same exposure as today) — UNCHANGED |
| T13 | cctest | `test/cctest/test_node_crypto.cc` | existing `TEST(NodeCrypto, NewRootCertStore)` calls `NewRootCertStore(nullptr)` — MUST keep working. TU defines `NODE_OPENSSL_SYSTEM_CERT_PATH "/missing/ca.pem"` (:3) — Codex round 1 confirmed: affects only store-content paths, NOT the hook test |
| T14 | JS test family | `test/parallel/` — exact glob (verified on disk 2026-12-10, round-1 correction): `test-tls-set-default-ca-certificates-{append-https-request, array-buffer, basic, error, extra-override, mixed-types, precedence-bundled, precedence-empty, RECOVERY, reset-https-request}.js` (10 files; v1 wrongly listed `append-fetch`/`reset-fetch` which do not exist and omitted `recovery`) + `test-openssl-ca-options.js` + per-env worker fixtures (`test/fixtures/tls-get-ca-certificates-worker*.js`, `test/fixtures/system-ca/fetch-worker.mjs`) | semantic regression suite — must stay green UNCHANGED |

Fixtures available for new tests: `test/fixtures/keys/fake-startcom-root-cert.pem`
(CA) + `agent8-cert.pem`/`agent8-key.pem` (server) — the exact pair
`test-tls-set-default-ca-certificates-reset-https-request.js:14-26` uses for a
local HTTPS server whose cert verifies against the fake-startcom CA.

## 4. Design (Option B / B2 side table — Codex round 1: "B2 is a reasonable
storage choice; I do not require an `Environment` member")

### 4.1 Ownership & storage — B2 side table (Codex-endorsed), with explicit lifetime rules

A process-global side table inside `crypto_context.cc` (anonymous namespace,
except the two header-visible entries T4b/T7b which are thin wrappers):

```cpp
// All guarded by g_state_table_mutex (OUTERMOST lock — see §4.4).
Mutex g_state_table_mutex;
std::unordered_map<Environment*, RootCertStoreState*> g_root_cert_store_states;

class RootCertStoreState {
 public:
  explicit RootCertStoreState(Environment* env) : env_(env) {}
  Mutex mutex;                          // guards everything below
  X509_STORE* store = nullptr;          // state owns ONE reference, or nullptr
  std::unique_ptr<X509Set> user_certs;  // nullptr = "never reset by user"
                                        // (X509Set = existing :90-94 typedef)
  bool hook_registered = false;
  Environment* const env_;
};
```

- **Hook identity becomes unique per env**: registered as
  `(CleanupRootCertStore, state)` — distinct `arg` per Environment, so the
  duplicate-`(fn,arg)` CHECK can never fire across envs, and within an env the
  `hook_registered` flag (under the state mutex) guarantees single registration.
  Codex R1: "a distinct state argument solves the duplicate identity."
- **No unsynchronized queue mutation for THIS hook**: every `AddCleanupHook` call
  happens under the state mutex → serialized across threads. Codex R5 caveat,
  recorded: this does NOT make `CleanupQueue` generally thread-safe against
  unrelated concurrent hook additions (those happen during single-threaded
  bootstrap — unchanged).
- **Memory tracking disclosure (round-1 correction):** the side-table State is
  OUTSIDE `Environment`'s MemoryTracker (raw OpenSSL pointers, no
  `SET_MEMORY_INFO_NAME`). Acceptable — precedent: `SecureContext`'s own
  `own_cert_store_cache_` uses `SET_NO_MEMORY_INFO`. Documented in-code; the plan
  does NOT imply that avoiding `env.h` makes lifetime or memory accounting
  automatic.
- **`env == nullptr` for `GetOrCreateRootCertStore` / `AcquireRootCertStore`:
  REJECTED with `CHECK_NOT_NULL`** (round-1 R4). Codex grep + local re-grep found
  NO caller of either with nullptr; v1's process-lifetime fallback state is
  REMOVED (it would also have implied a second hook-registration path for no
  reason). `NewRootCertStore(nullptr)` KEEPS WORKING (cctest T13).

### 4.2 Function rewrites

**Codex-mandated implementation order (adopted verbatim):** define and update the
owned-store acquisition API and all installing callers FIRST; then implement state
creation, reset, snapshots, and cleanup around that contract. First-access cctest
before the fix; reset/reference test alongside the implementation; teardown
ordering verified before treating hook deletion as safe (§6 phases encode this).

```
// ---- NEW export 1 (crypto_context.h; REQUIRED CHANGE 1) ------------------
// Returns an OWNED reference to env's current root store (X509_STORE_up_ref'd
// under the state mutex, built if necessary; hook registered once). Caller owns
// the returned reference (X509_STORE_free when done). Atomic w.r.t. reset: the
// store cannot be freed between acquisition and ownership. CHECK_NOT_NULL(env).
X509_STORE* AcquireRootCertStore(Environment* env);
  // impl: state = GetOrCreateState(env)          // table mutex; create+insert once
  //       lock state->mutex:
  //         EnsureHookLocked(env, state)          // if !hook_registered: AddCleanupHook(CleanupRootCertStore, state); hook_registered = true
  //         if (!store) store = BuildRootCertStoreLocked(env, state)
  //         X509_STORE_up_ref(store)              // ownership taken HERE, under the lock
  //         return store

// ---- NEW export 2 (crypto_context.h; internal reset entry, cctest-visible) --
// Signature uses ONLY types already visible in crypto_context.h (round-2 item
// 1: X509Set/X509Less live in crypto_context.cc:89-94; the header must not name
// them). Empty vector = the "reset to no user certs" path. V8-free: the native
// wrapper does all V8 parsing before any lock.
//
// OWNERSHIP CONTRACT (round-3 required change; round-4 accounting fix): the
// entry takes ownership of the vector AND of every slot — EACH SLOT HOLDS
// EXACTLY ONE OWNED X509 REFERENCE. Passing the same X509* in two slots
// REQUIRES two independently owned references: an already-owned result (e.g.
// a fresh parse) serves as one slot's reference WITHOUT an extra up_ref, and
// each ADDITIONAL slot gets its own reference (one X509_up_ref per extra
// alias) — aliasing one single reference into two slots is a caller contract
// violation (documented as such, not silently repaired). This makes the
// defensive-duplicate rule below unconditionally safe: a rejected insert frees
// ONLY the rejected slot's OWN reference while the set retains the reference
// of the slot that inserted successfully — pointer-identical duplicates under
// the contract can never leave the set holding a dangling pointer. (Today's
// wrapper dedup :1240-1246 is safe for the same reason — ArrayOfStringsToX509s
// parses each string into a SEPARATELY-owned X509 — but that safety does NOT
// transfer to an arbitrary caller-supplied vector; hence the explicit
// contract.)
void ResetRootCertStoreForEnv(Environment* env, std::vector<X509*>* owned_certs);
  // impl (set build is lock-free pure memory work, done first):
  //   X509Set set; for (X509* c : *owned_certs)
  //     if (!set.insert(c).second) X509_free(c);  // drops ONLY the rejected
  //                                              // slot's own reference
  //   delete owned_certs;                         // vector ownership taken
  //   state = GetOrCreateState(env); lock state->mutex:
  //     free old store ref; store = nullptr (lazy rebuild on next acquire);
  //     X509_free each old user-set cert;
  //     user_certs = make_unique<X509Set>(move(set));
  // Existing SSL_CTXs keep the old store alive via their own refs —
  // semantics identical to today (:1202-1263).

// ---- internal; caller holds state->mutex -----------------------------------
BuildRootCertStoreLocked(env, state)
  = current NewRootCertStore body (:1005-1060) with root_certs_from_users
    replaced by state->user_certs. User-set present (even empty) → user-only
    store (X509_STORE_add_cert under the lock is fine — the new store is local
    and insertion is OpenSSL-locked). Else: system-path/openssl-ca/bundled/
    system-ca/extra paths EXACTLY as today (:1019-1057), INCLUDING the
    env-vs-process use_system_ca distinction (:1027-1039).

NewRootCertStore(env)                    // EXPORTED signature unchanged (T5)
  // REQUIRED CHANGE 3 contract: FRESH caller-owned store, NO hook registration,
  // NO state creation — the private-copy paths (:1778, tlscontext :501/:559)
  // rely on this.
  // user_certs lookup AND COPY protected for the WHOLE copy:
  //   state = LookupStateNoCreate(env)    // table mutex, no insert
  //   if state: lock state->mutex → copy user_certs into a local vector of
  //             X509* (up_ref each) → unlock → build store from the local copy
  //             (V8/lock-free build) → free local refs
  //   if no state: no user certs exist → build system path unlocked
  // env == nullptr → build system path (cctest T13 path), unchanged.
  // Caller owns the returned reference — contract unchanged.

GetOrCreateRootCertStore(env)            // EXPORTED signature unchanged (T4)
  // POST-FIX ROLE: comparison-only callers (:1777, tlscontext :500/:558).
  // CHECK_NOT_NULL(env) (R4). Body = AcquireRootCertStore minus the up_ref,
  // returning the borrowed state->store read under the state mutex.
  // Contract (§4.4): the returned pointer is valid ONLY for the duration of
  // the comparison expression; never dereference or retain it.

GetUserRootCertificates(args)           // T6 native, unchanged signature; R3 ENDORSED
  state = lookup-or-create; lock → CHECK_NOT_NULL(state->user_certs)
  SNAPSHOT protocol (no V8 calls under the lock):
    lock → copy X509* set into vector + X509_up_ref each → unlock
    → X509sToArrayOfStrings over the vector
    → X509_free each snapshot ref

ResetRootCertStore(args)                // T7 native, unchanged signature
  EMPTY input array → hand the EMPTY-VECTOR path to ResetRootCertStoreForEnv
  (entry frees store + NULLs it + empty user set — same semantics as today
  :1211-1222, now via the single entry).
  NON-EMPTY → V8 parse (ArrayOfStringsToX509s — each string becomes a
  SEPARATELY-owned X509; all V8 work) BEFORE any lock, still throwing on
  zero-valid-certs as today (:1234-1238) → hand the parsed vector to
  ResetRootCertStoreForEnv. NO pre-dedup in the wrapper: the entry's
  defensive insert drops duplicate references (each slot owns its own —
  §4.2 ownership contract).

CleanupRootCertStore(void* arg)         // T2; arg is NOW RootCertStoreState*
  state = static_cast<RootCertStoreState*>(arg);
  { lock table mutex; IF g_root_cert_store_states[state->env_] == state
      erase that entry; }              // A-B-A key hygiene ONLY — NOT teardown
                                       // protection (round-1 REQUIRED CHANGE 2)
  { lock state->mutex; X509_STORE_free(store) if set; store=nullptr;
    X509_free each user cert; user_certs.reset(); }
  delete state;

// ---- installing callers switch (REQUIRED CHANGE 1) -------------------------
SecureContext::SetRootCerts (:1849-1857):
  owned = AcquireRootCertStore(env);   // replaces get-borrowed (:1852) + up_ref (:1855)
  SSL_CTX_set_cert_store(ctx, owned);  // SSL_CTX takes ownership — unchanged
QUIC TlsContext (:483-485, :490-492):
  same replacement (owned = AcquireRootCertStore(env); set into SSL_CTX).
Comparison callers (:1777, :500, :558) UNCHANGED (borrowed, contract §4.4).
Private-copy calls NewRootCertStore(env) UNCHANGED (fresh owned store).
```

**REMOVED:** the three thread_locals (T1), old `CleanupRootCertStore` body, old
`EnsureRootCertStoreCleanupHook`. **UNCHANGED:** T9/T10 comparison logic, T11 JS,
T12 caches, all existing exported signatures, `env.h`, `node.gyp`, `lib/`.
**ADDED:** `AcquireRootCertStore` + `ResetRootCertStoreForEnv` declarations in
`crypto_context.h` (the only header delta; existing decls untouched).

### 4.3 Reference-counting contract (documented in-code)

- State owns exactly ONE reference to `store` (or none).
- Installing consumers obtain an OWNED reference atomically via
  `AcquireRootCertStore` (up_ref happens under the state mutex, before return —
  the handoff race of §2 is closed by construction) and transfer it to
  `SSL_CTX_set_cert_store`.
- Private-copy paths take ownership of the fresh `NewRootCertStore` result
  (unchanged; `SSL_CTX_set_cert_store` takes ownership of the passed ref).
- User certs: the set owns each `X509*`; `X509_STORE_add_cert` increments per
  add; snapshot readers up_ref/down_ref around the conversion window (R3).
  `ResetRootCertStoreForEnv` slots EACH carry a distinct owned reference
  (round-3 contract, §4.2): a rejected insert frees only the rejected slot's
  own reference, so pointer-identical duplicates never dangle the set.

### 4.4 Locking discipline & the pointer-comparison contract

- **Order: table mutex → state mutex. Never the reverse.** No path holds a state
  mutex and then acquires the table mutex.
- No V8 calls under any lock (parse-before-lock in T7; snapshot protocol in T6).
- OpenSSL calls under the state mutex are insertion/build/up_ref only (OpenSSL
  internal locks are independent and non-reentrant w.r.t. ours).
- `node::Mutex` / `Mutex::ScopedLock` — the SAME type `crypto_context.cc` already
  uses at `:1030, :1065, :1072`.
- **Pointer-comparison contract (REQUIRED CHANGE 3):** the comparison
  `cert_store == GetOrCreateRootCertStore(env)` is ADVISORY and order-only. The
  borrowed pointer is read under the state mutex at return; after return it must
  not be dereferenced or treated as stable across a concurrent reset. Worst case
  with a concurrent reset between the two operands: the ctx takes a private copy
  of the NEW store, or keeps sharing/holding the OLD store — both are safe,
  because every install now holds an owned reference (§4.3) and reset only frees
  the STATE's reference, never an installed one. A stale comparison can therefore
  only cause one extra private copy, never a UAF.

### 4.5 Lifecycle rule — teardown EXCLUSIVITY is a HARD GATE, proven not assumed (round-1 REQ 2 + round-2 REQ-2 residual)

**Stop and join all TLS-capable threads (drive workers, QUIC threads, service
threads) BEFORE Environment teardown (`RunCleanup` → `Drain`). This exclusivity
is enforced at the OWNING boundary — the code that tears down an Environment and
its thread pool — and it is the ONLY thing that makes state lifetimes sound
(the cleanup hook deletes the State while any lookup can still hold its raw
pointer — Codex round 2).**

**P0 must produce a PROOF TABLE, not a note: every reachable
Environment-teardown entry point in this fork (process-exit path; worker-thread
Environments; the emb green-threads service-thread / drive-worker shutdown path)
× concrete join-before-`RunCleanup` evidence (file:line per row). HARD GATE: any
row without proof STOPS the campaign — escalate to the user: either the
owning-boundary fix lands FIRST as a separate emb-scoped change, or this design
is rejected. There is NO proceed-with-recorded-finding option (round 2: "Require
proof that the owning boundary joins every TLS-capable thread before RunCleanup,
or require the boundary fix before accepting this design"). The cctest fixtures
satisfy exclusivity by construction (Layer-1a/1b join their std::threads inside
the test body, before the fixture's teardown drains the hook).**

**P0 RESULT (2026-12-10) — one GAP found; owning-boundary fix LANDED
(commit a9fc4ca52fe); gate CLOSED by construction; P2 UNBLOCKED.** The P0
proof table (/tmp/p0_report.md) returned PROOF for every row except one: the
PersistDrive detached arm (src/green_threads.cc:11090) was main-thread-only by
COMMENT (:11137-11138) with no enforcement — a worker-thread conduit spawn
armed the detached RPC handle on uv_default_loop with the CALLER's isolate as
service target (:11143-11152), so the main thread could service a foreign
Environment's emb RPC (GreenEmbRpcDetachedCb :3860→:3872) with no
join-before-RunCleanup: today's abort class AND this design's UAF class were
reachable (verified live pre-guard — a worker call with GT_SHARED_HEAP unset
ran the FULL continuation; GreenHeapEnabled DEFAULTS ON, :520-525). The P0
audit also showed FnCreateEndpoint (src/green_conduit_endpoint.cc:894) carries
the SAME mechanism (spawnConduit reaches create_conduit_endpoint BEFORE
__drive_persist), so both worker-reachable entries are guarded. Landed as its
own emb-scoped change per the hard-gate escalation path: strict main-thread
guards (static-init `pthread_self()` capture of `g_emb_main_thread` — provably
the initial thread, no worker/Environment thread can exist before main();
portable pthread_equal; one-read no-lock) at the FIRST logic of PersistDrive
(green_threads.cc:11109-11123, before the marker/drive-count/arms) and
FnCreateEndpoint (green_conduit_endpoint.cc capture ~:316, guard before
id-fetch/allocation/arm-init/table-insert), each throwing a TypeError naming
the embedding main thread. Gate: test/parallel/test-green-threads-persist-drive-
guard.js (worker conduit-form + direct __drive_persist probes both rejected
matching /main thread/; main-thread conduit spawn settles 1 — the legitimate
path is intact); conduit acceptance suite ALL_GREEN 30/30 (emb regression
gate); build [16/16] LINK node + [11/16] LINK cctest, 0 errors. With every
TLS-capable thread now rejected at the owning boundary, the proof table is
complete and this design's lifecycle rule holds by construction. DOCUMENTED
FOLLOW-UPS (pre-existing, NOT this gate's class): (a) one-shot Spawn
(green_threads.cc:11612) has no thread guard — a worker-thread Spawn pumps
uv_default_loop concurrently with main = double-uv_run UB (different
mechanism; the worker-launched pump joins before return so the caller's
Environment is alive during the call — own change); (b) pump-thread
reentrancy (T3 bridged-handler path, green_threads.cc:1202-1206;
GreenEmbRpcDetachedCb :3858 / EmbRpcServiceQueue :8562) is now cleanly
REJECTED by the strict guard — no test/parallel test or example exercises it
and the pump uses the MAIN emb isolate (no foreign-Environment servicing);
refine to an isolate-based guard only if that path becomes live.**

Per Codex REQUIRED CHANGE 2 / R2 — the v1 "erase-first safety net" claim is
REMOVED:
- Deleting the hook's `arg` inside the callback is safe FOR DRAIN itself
  (`cleanup_queue.cc:27-40`: the post-hook erase hashes/compares stored pointer
  values and never dereferences `arg_`).
- But table erasure is NOT protection against concurrent teardown: a pointer
  already retrieved by a racing lookup remains dangling after the hook deletes
  the State, and a lookup on a dying `Environment` can create a NEW state + hook.
  The lifecycle rule excludes exactly that race; nothing else does. The hook's
  table erase is retained ONLY as A-B-A key hygiene (a reused `Environment*`
  address must not collide with a stale entry).
- No code path may hold a State pointer across `RunCleanup`. Any concurrent TLS
  user during teardown violates the rule and is out of contract.

Codex R5 (endorsed with the teardown condition): hook registration under the
state mutex serializes this hook's own registrations; `RunCleanup()` does not
take the state mutex before `Drain`, so with TLS users joined there is no
lock-handoff deadlock (`env.cc:1320-1348`); the cleanup queue does not become
generally thread-safe (out of scope).

### 4.6 Per-realm JS cache behavior (round-1 R8 — intended semantics DEFINED)

Native state becomes shared per `Environment`, while `lib/tls.js` retains
module-local `defaultCACertificates` / `hasResetDefaultCACertificates` caches
(`tls.js:143-220`). If separate realms (main realm vs green realm) load separate
module instances against one Environment, a reset in one realm need not
invalidate the other realm's JS cache. **Intended behavior, documented:**

- The per-Environment native state is the SINGLE SOURCE OF TRUTH for the trust
  set. The JS module caches are per-realm informational views.
- **Precise observable behavior of `getCACertificates('default')` (round-2 item
  3 — v2's "always reads live native state" claim was WRONG).** In realm R,
  `getCACertificates('default')` → `cacheDefaultCACertificates` (`tls.js:146-181`):
  if R's frozen `defaultCACertificates` cache EXISTS it returns immediately
  (`:147`) — regardless of any reset performed by another realm or thread; if R
  previously called `setDefaultCACertificates` (R's own
  `hasResetDefaultCACertificates` flag `:144`/`:217` set, cache cleared `:216`),
  the cache RELOADS from the live native `getUserRootCertificates()`
  (`:149-152`); otherwise the cache is built from JS-side bundled/system/extra
  sources (`:155-177`) and NEVER reflects any native reset. So: a same-realm
  reset is reflected on the next call; a foreign-realm/foreign-thread reset is
  NOT reflected in another realm's cached view — today and after this fix alike.
- **Acceptability decision: this IS acceptable for the intended same-Environment
  use.** Rationale: (1) the security-critical trust set is the NATIVE store —
  after the fix it is per-Environment, a single source of truth, so connections
  from every thread/realm see resets; today they do not even that (the native
  state is per-thread: a reset on thread A leaves thread B's connections on the
  old trust set) — the fix strictly IMPROVES connection-level consistency;
  (2) `getCACertificates('default')` is informational; its cross-realm staleness
  is the existing behavior class (today's cross-thread version of the same
  divergence), and the fix narrows divergence to the informational view only;
  (3) in the intended use ONLY the main realm resets (green bodies cannot reach
  the reset surface — verified in P2), and the resetting realm's own view is
  always correct (clear + flag → reload from native); (4) making JS caches
  cross-realm-coherent would require `lib/tls.js` changes (frozen non-goal —
  e.g. cross-realm cache invalidation on reset); out of scope, documented here.
- Runtime representation of a reset during/around snapshot use (round-1
  correction): the snapshot serialize/deserialize callbacks (`tls.js:222-242`)
  manage JS caches ONLY and never touch the native store; a reset performed at
  any time is reflected in CONNECTIONS lazily — the next
  `AcquireRootCertStore`/`GetOrCreateRootCertStore` rebuilds from the current
  native state.
- Green bodies do not call `tls.setDefaultCACertificates` (fetch rides the
  emb-realm fetch marker; bodies receive plain data — the acceptability decision
  above depends on this). P2 VERIFIES that no green-body path reaches the reset
  surface and records the finding; if that verification fails, the §4.6 decision
  must be re-litigated before merge (gates MERGE, not P2).

### 4.7 What this does NOT claim

Per Codex: this fix makes the ROOT-STORE ownership race-free and leak-free for
multi-threaded first access. It does not audit the rest of the fetch-RPC path
(Event-loop handles, V8 context entry, undici internals) for shared-Environment
safety. Multi-worker RPC routing remains gated behind that future audit + the
campaign's Phase B (own-heap isolates) decision.

## 5. Test plan (claims corrected per round-1 REQUIRED CHANGE 4 / R6)

### Layer 1a — hermetic first-access cctest (KILL GATE; written BEFORE the fix)

Append to `test/cctest/test_node_crypto.cc` (existing file → no `node.gyp`
change; the TU's `NODE_OPENSSL_SYSTEM_CERT_PATH` define affects only store
contents, not registration logic — Codex confirmed it does not affect the hook
test):

```
TEST(NodeCrypto, ConcurrentFirstRootCertStoreAccessRegistersOneHook):
  - create isolate + context + node::CreateEnvironment
    (idiom: test/cctest/test_environment.cc:525 / node_test_fixture.h:167 —
    P0 reads node_test_fixture.h and uses the lightest sufficient fixture)
  - spawn 2 std::threads; barrier; both call
    node::crypto::GetOrCreateRootCertStore(env); stash pointers; join
    (uses the EXISTING borrowed API so the test compiles pre-fix AND post-fix)
  - ASSERT: both non-null AND equal (same shared store)
  - PRE-FIX expectation (stated honestly per Codex): the duplicate
    (fn,nullptr) insertion is EXPECTED TO FAIL OR ABORT — but the barrier does
    NOT make the specific CHECK_EQ deterministic, because concurrent mutation of
    CleanupQueue's unsynchronized unordered_set
    (cleanup_queue-inl.h:20-25) can manifest as the CHECK, a corrupted insert,
    or a crash. Any failure/abort proves the repro; the exact signature varies.
  - POST-FIX: both return the identical store pointer, no abort, single hook
    (fixture teardown Drain runs the hook → State freed cleanly)
```

### Layer 1b — owned-reference handoff across reset (NEW; round-1 REQUIRED CHANGE 4 / R6; written ALONGSIDE the implementation)

The critical NEW concurrency contract (Codex: "A barrier does not ... [verify]
safe store ownership during concurrent reset"; the existing JS tests cover
sequential reset semantics only):

```
TEST(NodeCrypto, AcquireAcrossConcurrentResetIsUafFree):
  - env fixture as Layer 1a
  - thread A: N-iteration loop { owned = AcquireRootCertStore(env);
              X509_STORE_get0_objects(owned) /* touch, no mutate */;
              X509_STORE_free(owned); }
  - thread B: N-iteration loop { ResetRootCertStoreForEnv(env,
              new std::vector<X509*>()); }
    (empty vector = reset-to-no-user-certs path, needs no X509 parsing; the
    entry takes ownership of the vector; next acquire rebuilds a user-only
    store — exercises free/lazy-rebuild against the acquiring thread)
  - join both; ASSERT: no abort/crash (pre-fix this code does not exist; this
    is a contract test, not a TDD red)
  - pointer-identical duplicate case (round-3 ownership contract, round-4
    accounting fix; sequential after the join): parse
    test/fixtures/keys/fake-startcom-root-cert.pem once via PEM_read_bio (X) —
    the parse produces ONE owned reference, which serves as slot 1's
    reference; ONE X509_up_ref(X) creates slot 2's reference (no extra up_ref
    for slot 1 — two slots, exactly two references, no leak, no third ref);
    then call ResetRootCertStoreForEnv(env, vector{X, X}): the first insert
    succeeds and the set retains reference 1, the duplicate insert is rejected
    and the entry frees ONLY reference 2; then AcquireRootCertStore + touch +
    X509_STORE_free and assert the rebuilt store still contains X exactly once
    (X509_STORE_get0_objects walk + X509_cmp) — no dangling, no abort, no
    leak. This is the exact hazard the contract exists for: the rejected
    second insert must free only the rejected slot's own reference, never the
    one the set retains.
  - stretch (optional, P3): non-empty reset variant parsing the same fixture
    through the concurrent path, asserting the rebuilt store contains exactly
    that cert
```

### Layer 2 — semantic preservation (existing suite, UNCHANGED, must stay green)

- `python3 tools/test.py --mode=release
  parallel/test-tls-set-default-ca-certificates-*` — the EXACT 10-file family
  (T14, corrected: includes `recovery`; no fetch-variants exist) +
  `parallel/test-openssl-ca-options.js` + the per-env worker-fixture runners
  (P0 globs the exact test names).
- `out/Release/cctest --gtest_filter='NodeCrypto*'` (existing + new tests).

### Layer 3 — end-to-end multi-thread handshake (BEST-EFFORT, feasibility-gated; Codex R7 endorsed)

Faithful repro of the historical failure: green-threads `spawnAll` (or the
current parallel-RPC routing — P2 investigates what exists post-Fix-C) with N
bodies whose fetch markers hit a LOCAL https server
(`agent8-cert.pem`/`agent8-key.pem`) after main-realm
`tls.setDefaultCACertificates([fake-startcom-root-cert.pem])` — pre-fix: CHECK
abort when two workers each do a first handshake; post-fix: all fetches succeed.
**Feasibility gate (Codex R7):** include ONLY if a reachable, supported route
actually services TLS against one Environment on multiple threads; its absence
is recorded as an honest N/A and NEVER used to weaken the C++ regression gates
(Layer 1a/1b are the kill gate; the crypto fix stands on its own).

### Verification matrix (P4; main agent owns builds/tests per contract)

1. Preflight: branch/worktree/no-build-running/no-zombie-node checks.
2. Baseline (P0): Layer-2 family green pre-fix; existing `cctest
   --gtest_filter='NodeCrypto*'` green pre-fix; Layer-1a written and run
   PRE-FIX (P1) → expect failure/abort (TDD red, honest signature per §5).
3. Build: `ninja -C out/Release node cctest -j20 2>&1 | tee /tmp/build.log` →
   confirm `LINK node` + cctest link, 0 `error:` (47 pre-existing warnings are
   baseline; -Werror off).
4. Layer 1a post-fix green; Layer 1b green; Layer 2 family + cctest filter green.
5. Kill gate: conduit acceptance suite `bash
   tests/green-threads-conduit/conduit_acceptance.sh` → ALL_GREEN 30/30
   (crypto change should be invisible to it; any regression = stop).
6. F1/F2 seam tests (`test-green-threads-seam-f1/f2.js`) green (unrelated but
   cheap).
7. Zombie-bracket checks around every node/cctest run.
8. Layer 3 if feasible (gated).
9. KILL GATE on failure: any UAF/leak/abort signature → reassess; two failed
   strategies → stop and report evidence + blocker (contract §2/§11).

## 6. Phases (subagent-executable; main agent integrates + verifies; order follows Codex's implementation-order mandate)

- **P0 — preflight + baseline + audits** (subagent, read-only + test runs):
  branch/tree checks; confirm `cctest` target builds; glob exact Layer-2 test
  names (expect the corrected 10-file T14 family incl. `recovery`); read
  `node_test_fixture.h` + `test_environment.cc:500-540` for the env-creation
  idiom; re-grep callers of the three thread_locals / `NewRootCertStore` /
  `GetOrCreateRootCertStore` (expect §2 inventory exact); PRODUCE the §4.5
  teardown-exclusivity PROOF TABLE (every reachable Environment-teardown entry
  point × join-before-`RunCleanup` evidence, file:line per row) — HARD GATE: any
  gap STOPS the campaign (escalate: owning-boundary fix first as a separate
  emb-scoped change, or reject the design; no proceed-with-finding option);
  run Layer-2 family + existing NodeCrypto cctest baselines (expect green).
- **P1 — TDD red** (subagent): write Layer-1a cctest ONLY; build cctest; run
  PRE-FIX; record the failure/abort signature honestly (any crash/abort counts;
  do not promise the exact CHECK line).
- **P2 — implementation** (subagent, same worktree, sequential; GATED on the P0
  proof table): Codex-mandated order — (1) `AcquireRootCertStore` +
  `ResetRootCertStoreForEnv` declarations
  and the installing-caller switches (`SetRootCerts :1852`, QUIC `:483/:490`);
  (2) state creation/reset/snapshots/cleanup around that contract (§4.1-§4.5);
  thread_local removal; hook arg = State; A-B-A hygiene erase; memory-tracking
  disclosure comment; reference-counting + comparison contracts documented
  in-code; no TODOs. `crypto_context.h` gains ONLY the two new decls.
- **P3 — contract tests + feasibility** (subagent): Layer-1b reset-handoff
  cctest (alongside the implementation per Codex); green-body reset-surface
  verification (§4.6); Layer-3 feasibility probe (gated).
- **P4 — build + verification** (MAIN agent): full matrix §5, kill gates.
- **P5 — bookkeeping + commit** (main agent): this plan's STATUS filled;
  CEO.md new item (next number) recording the cure; node-style commit
  `crypto: make the root cert store per-Environment` (fork style follows
  `git log src/crypto/crypto_context.cc`); push on user request.

## 7. Review-round disposition map (rounds 1-5; rounds 1-4 all REVISE → resolved in v2-v5; round 5 APPROVED)

| Codex finding (round 1, /tmp/codex_out2.log:2288-2373) | Disposition |
|---|---|
| **REQ 1** — acquire+up_ref must be atomic w.r.t. reset (borrowed-pointer gap at `:130/:1852/:1855`, QUIC `:483`) | ADOPTED: new `AcquireRootCertStore` (T4b) up_refs under the state mutex; ALL installing callers switch (`crypto_context.cc:1852`, `tlscontext.cc:483/:490`); borrowed API retained ONLY for comparison callers with the §4.4 contract; handoff race documented in §2 |
| **REQ 2** — state lifetime at table-lock boundary; remove "erase-first safety net" claim; teardown exclusivity enforced at owning boundary | ADOPTED: §4.5 rewritten — exclusivity IS the guarantee, enforced at the owning boundary; erase demoted to A-B-A key hygiene only; dangling-pointer + resurrect-state hazards stated explicitly |
| **REQ 3** — private-copy locking contract: `NewRootCertStore` stays fresh/no-hook; user_certs copy protected for the whole copy; state what synchronizes pointer comparisons with reset | ADOPTED: §4.2 `NewRootCertStore` (lookup-no-create; whole copy under state lock; fresh owned store, no hook, no state creation); §4.4 pointer-comparison contract (advisory, value-only, worst case = one extra private copy, never UAF) |
| **REQ 4** — regression-test claims: barrier does not make the duplicate CHECK deterministic (unsynchronized unordered_set); expected failure-or-abort wording; ADD owned-reference handoff coverage; TU define harmless | ADOPTED: §5 Layer 1a wording corrected ("EXPECTED TO FAIL OR ABORT ... exact signature varies"); NEW Layer 1b reset-handoff cctest via `ResetRootCertStoreForEnv`; TU-define harmlessness noted (T13) |
| R1/Q1 — B2 acceptable iff teardown exclusivity + state lifetime explicit; distinct state arg solves duplicate identity; B1 would not fix the borrowed-store race | ADOPTED: B2 confirmed (§4.1 header cites Codex); lifetime rules §4.5; B1 alternative REMOVED (Codex adjudicated) |
| R2/Q2 — hook deletes its arg safely for Drain (pointer-value hashing, no deref); residual danger = concurrent table ops, excluded by lifecycle rule | ADOPTED: §2 Drain note + §4.5 |
| R3/Q3 — up_ref snapshot protocol endorsed; V8 outside locks | ADOPTED as designed (T6, §4.2) |
| R4/Q4 — no `GetOrCreate(nullptr)` callers exist; fallback state unnecessary; reject null | ADOPTED: fallback state REMOVED; `CHECK_NOT_NULL(env)` on T4/T4b; `NewRootCertStore(nullptr)` keeps working (T13) |
| R5/Q5 — hook registration under state mutex serializes itself; no deadlock with TLS users joined; queue not generally thread-safe | ADOPTED: §4.1 bullet 2 + §4.5 (caveat recorded verbatim in §1 non-goals) |
| R6/Q6 — Layer-1 covers first access only, not reset handoff; JS tests cover sequential semantics only | ADOPTED: Layer 1b added (§5) |
| R7/Q7 — feasibility gate endorsed; absence must not weaken C++ gate | ADOPTED: §5 Layer 3 wording |
| R8 — per-realm JS caches vs per-env native state: define intended cache behavior or establish non-concurrency | ADOPTED: §4.6 defines intended semantics (native = single source of truth; JS caches = per-realm views; divergence is existing class; P2 verifies green bodies cannot reach the reset surface, else re-litigate) |
| R9 — ASAN as disclosure, not mandatory | ADOPTED: §1 non-goals + §5 matrix (stretch goal only) |
| Correction — T14 omits `test-tls-set-default-ca-certificates-recovery.js` | ADOPTED: T14 corrected to the exact verified 10-file glob (recovery included; nonexistent fetch-variants removed) — verified on disk 2026-12-10 |
| Correction — no additional callers beyond listed sites | ADOPTED: §2 caller inventory marked complete (Codex grep + local re-grep agree) |
| Correction — preserve `--use-system-ca` env-vs-process distinction in BOTH builders | ADOPTED: T5 + §4.2 `BuildRootCertStoreLocked` (cites `:1027-1039`, verified on disk) |
| Correction — tls.js snapshot callbacks are JS-cache-only; state runtime representation of reset | ADOPTED: T11 + §4.6 bullet 3 (lazy rebuild on next acquire; `getUserRootCertificates` always live) |
| Correction — side table outside Environment memory tracking; document, don't imply automatic accounting | ADOPTED: §4.1 memory-tracking disclosure bullet |
| Implementation order — acquisition API + installing callers first; state machinery around it; first-access test before fix; reset test alongside; verify teardown order before trusting deletion | ADOPTED: §4.2 header + §6 phase order (P1 red test → P2 implementation in Codex order → P3 contract tests) |
| **Round 2** (`/tmp/codex_out3.log:2162-2176`): REQ 1/3/4 + R/Q answers + corrections CONFIRMED addressed; REQ-2 residual (exclusivity stated but audit-gap could proceed) | ADOPTED (v3): §4.5 teardown-exclusivity PROOF TABLE is a HARD GATE — no proceed-with-finding; §6 P0 produces the proof, P2 gated on it; §8 blocking prerequisite |
| **Round 2 new-1** — reset API type not header-visible (`X509Set`/`X509Less` defined only in `crypto_context.cc:89-94`; header + Layer 1b could not name the type) | ADOPTED (v3): signature changed to `ResetRootCertStoreForEnv(Environment*, std::vector<X509*>*)` — only already-visible types (`X509*` via the header's existing OpenSSL include chain; `crypto_context.h:8,22`); NO new types in the header; T7b/§4.2/Layer-1b/§1 updated |
| **Round 2 new-3** — `getCACertificates('default')` claim wrong (`tls.js:146-147`: existing cache returns immediately; native read only under the LOCAL realm's `hasResetDefaultCACertificates` flag `:149-152`) | ADOPTED (v3): §4.6 states the precise observable behavior (same-realm reset reflected on next call; foreign-realm reset NOT reflected in another realm's cached view — existing behavior class) + explicit ACCEPTABILITY DECISION with 4-point rationale (native store = security-critical source of truth, strictly improved; informational view staleness pre-existing; only main realm resets in intended use — P2 verifies; cross-realm JS coherence would need frozen `lib/tls.js` changes) |
| **Round 3** (`/tmp/codex_out4.log:2169-2179`): teardown gate + header visibility + JS-cache description CONFIRMED resolved; no other blocking issue in the v2→v3 scan | Confirmed — no plan change needed for these three |
| **Round 3 required change** — duplicate-pointer ownership: §4.2 owned every vector element, then freed rejected inserts; the same `X509*` twice with ONE owned reference → the rejected second element is freed while the set retains a now-dangling pointer (today's wrapper is safe only because parses are separately-owned, `crypto_context.cc:1240-1246`; that safety does not transfer to a caller-supplied vector) | ADOPTED (v4): ownership contract specified — EACH SLOT CARRIES A DISTINCT OWNED REFERENCE (aliases require per-slot `X509_up_ref` — wording refined in round 4, see next row; single-reference aliasing documented as caller contract violation); defensive rule frees ONLY the rejected slot's own reference; updated together: T7b row, §4.2 export-2 block, native-wrapper handoff (no pre-dedup; empty-array path via the entry), §4.3 ref-count bullet, Layer-1b pointer-duplicate test case |
| **Round 4** (`/tmp/codex_out5.log:2005-2018`): option (a) CONFIRMED resolves the hazard; wrapper's separately parsed certs satisfy the contract; dedup-in-entry preserves set behavior + reset semantics; "no other blocking issue in the v3→v4 delta"; §4.2 wording consistent across T7/T7b/§4.3/Layer-1b | Confirmed — no plan change needed for these |
| **Round 4 required change** — Layer-1b reference accounting: the test said parse `X` once and `X509_up_ref(X)` **per slot**, but the parse already produces ONE owned reference → two increments create THREE references for TWO slots | ADOPTED (v5): the parsed reference belongs to the FIRST slot; ONE `X509_up_ref(X)` creates the second slot's reference (two slots, exactly two references — no third ref, no leak); contract wording aligned everywhere ("each slot holds exactly one owned reference; an already-owned result serves as a slot's reference without an extra up_ref"): T7b row, §4.2 ownership-contract block, Layer-1b pointer-duplicate case (now also asserts no leak) |

## 8. Resolved design decisions + blocking prerequisites (was "open questions")

All round-1 R1–R9/Q1–Q7 resolved per §7; round 2 CONFIRMED REQ 1/3/4 + every
correction addressed (`/tmp/codex_out3.log:2164`) and its REQ-2 residual +
3 new-problem items resolved in v3; round 3 CONFIRMED the teardown gate,
header visibility, and JS-cache description (`/tmp/codex_out4.log:2171-2175`),
found no other blocking issue in the v2→v3 scan, and its single
duplicate-pointer ownership error is resolved in v4 per §7's round-3 row;
round 4 CONFIRMED option (a) resolves the hazard and found no other blocking
issue in the v3→v4 delta (`/tmp/codex_out5.log:2005-2018`) — its single
Layer-1b reference-accounting error is resolved in v5 per §7's round-4 row.
Remaining gated unknowns:
- **(a) TEARDOWN EXCLUSIVITY PROOF — BLOCKING (round-2 mandate).** P0 must
  produce the §4.5 proof table (join-before-`RunCleanup` evidence, file:line,
  per reachable teardown entry point). Any gap STOPS the campaign before P2:
  escalate — the owning-boundary fix lands first as a separate emb-scoped
  change, or the design is rejected. (Round 2: "Require proof that the owning
  boundary joins every TLS-capable thread before RunCleanup, or require the
  boundary fix before accepting this design.")
- **(b) Green-body reachability of the reset surface — gates MERGE, not P2.**
  P2 verifies (§4.6); if a green-body path exists, the §4.6 acceptability
  decision is re-litigated before merge.
- **(c) Multi-thread-TLS route for Layer 3 — non-blocking.** P3 feasibility
  gate; absence = honest N/A, never weakens the C++ gates (round-1 R7).

## 9. Source-attribution index (for reviewers)

All file:line references in §2-§5 were read directly on 2026-12-10 from
`/Users/aryden/dev/node-v26` @ `feature/green-threads` (HEAD `1ca10e3f8ce`),
including the round-1 verification pass (`ls test/parallel/test-tls-set-default-ca-certificates-*`,
`sed -n 1025,1052p src/crypto/crypto_context.cc`, caller re-grep). Codex
consult #1 (design validation + OpenSSL facts + test design):
`/tmp/codex_out.log` lines 2871-2905. Codex review round 1 (REVISE verdict,
required changes, R-answers, corrections): `/tmp/codex_out2.log` lines
2288-2373. Codex review round 2 (REVISE: REQ-2 residual + 3 new-problem items;
REQ 1/3/4 + corrections confirmed): `/tmp/codex_out3.log` lines 2162-2176.
Round-2/3 verification reads (2026-12-10): `src/crypto/crypto_context.h` (full —
the header's existing type visibility: OpenSSL types via `crypto_util.h` :8,
`X509_STORE*` decls :22/:24); `lib/tls.js:140-249` (cache/getCACertificates/
setDefaultCACertificates/snapshot-callback control flow — §4.6).
Codex review round 3 (REVISE: single duplicate-pointer ownership error;
round-2 items confirmed resolved; no other blocking issue in the v2→v3 scan):
`/tmp/codex_out4.log` lines 2169-2179. Round-3 verification reads (2026-12-11):
`src/crypto/crypto_context.cc:1227-1256` (ArrayOfStringsToX509s hands
separately-parsed certs to today's dedup, which frees the rejected duplicate
at :1240-1246 — safe only because each parse owns its own object);
`src/crypto/crypto_util.h:15` (X509/std::vector visibility Codex cited for the
header signature). Codex review round 4 (REVISE: option (a) CONFIRMED resolves
the hazard, no other blocking issue in the v3→v4 delta, §4.2 wording consistent
across T7/T7b/§4.3/Layer-1b; single required change = Layer-1b reference
accounting — the parse already owns one reference, so "up_ref per slot"
over-counts by one): `/tmp/codex_out5.log` lines 2005-2018. v5 fix applied
(2026-12-11): Layer-1b accounting corrected (parsed ref = slot 1; one
`X509_up_ref(X)` = slot 2; two slots, exactly two refs), contract wording
aligned in T7b row + §4.2 ownership-contract block, §7 round-4 rows added.
