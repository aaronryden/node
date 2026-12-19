// This simulates specifying the configuration option --openssl-system-ca-path
// and setting it to a file that does not exist.
#define NODE_OPENSSL_SYSTEM_CERT_PATH "/missing/ca.pem"

#include "crypto/crypto_context.h"
#include "node_options.h"
#include "node_test_fixture.h"
#include "openssl/err.h"
#include "openssl/pem.h"
#include "gtest/gtest.h"

#include <barrier>
#include <thread>
#include <vector>

/*
 * This test verifies that a call to NewRootCertDir with the build time
 * configuration option --openssl-system-ca-path set to an missing file, will
 * not leave any OpenSSL errors on the OpenSSL error stack.
 * See https://github.com/nodejs/node/issues/35456 for details.
 */
TEST(NodeCrypto, NewRootCertStore) {
  node::per_process::cli_options->ssl_openssl_cert_store = true;
  X509_STORE* store = node::crypto::NewRootCertStore(nullptr);
  ASSERT_TRUE(store);
  ASSERT_EQ(ERR_peek_error(), 0UL) << "NewRootCertStore should not have left "
                                      "any errors on the OpenSSL error stack\n";
  X509_STORE_free(store);
}

// Building a real Environment needs EnvironmentTestFixture, and gtest forbids
// mixing TEST and TEST_F inside one suite, so this fixture-based test cannot
// join the bare-TEST NodeCrypto suite. The NodeCrypto prefix keeps it under
// the --gtest_filter='NodeCrypto*' surface used by the campaign's matrix.
class NodeCryptoRootCertEnv : public EnvironmentTestFixture {};

// Layer-1a kill-gate TDD-RED test for the per-Environment root cert store
// (plans/crypto-per-env-root-cert-store.md section 5): two threads make their
// first access to one Environment's root cert store concurrently. Pre-fix the
// cleanup-hook guard is a thread_local bool while the cleanup queue is
// per-Environment, so the second thread re-registers the identical
// (CleanupRootCertStore, nullptr) hook into the shared, unsynchronized queue.
// This is EXPECTED TO FAIL OR ABORT pre-fix -- duplicate-registration CHECK,
// a corrupted concurrent insert, or a crash; the exact signature varies.
// Post-fix the store and its single hook are per-Environment behind a mutex,
// so both threads get the same store and nothing aborts.
TEST_F(NodeCryptoRootCertEnv,
       ConcurrentFirstRootCertStoreAccessRegistersOneHook) {
  v8::HandleScope handle_scope(isolate_);
  Argv argv;
  Env env{handle_scope, argv};
  node::Environment* shared_env = *env;

  std::barrier<> sync(2);
  X509_STORE* stores[2] = {nullptr, nullptr};
  std::thread threads[2];
  for (int i = 0; i < 2; i++) {
    threads[i] = std::thread([i, &sync, shared_env, &stores]() {
      sync.arrive_and_wait();
      stores[i] = node::crypto::GetOrCreateRootCertStore(shared_env);
    });
  }
  // ~Env runs FreeEnvironment -> RunCleanup -> Drain on this thread and joins
  // nothing, so every worker must be joined inside the test body, before Env
  // goes out of scope (plans section 4.5 teardown exclusivity).
  for (std::thread& t : threads) {
    t.join();
  }

  ASSERT_TRUE(stores[0] != nullptr);
  ASSERT_TRUE(stores[1] != nullptr);
  // Pre-fix each thread builds its own thread_local store, so even absent an
  // abort the two pointers differ; post-fix both are the one shared store.
  ASSERT_EQ(stores[0], stores[1]);
}

namespace {

// Fixture path relative to the cctest CWD -- the repo root, which is where
// the Makefile's ctest target invokes out/Release/cctest from.
constexpr const char* kFakeStartcomRootCertPath =
    "test/fixtures/keys/fake-startcom-root-cert.pem";

// Parses the fake-startcom root CA fixture and returns ONE owned reference
// (nullptr on failure -- callers ASSERT on the result). Per the
// ResetRootCertStoreForEnv ownership contract, the parse result serves as a
// reset slot's owned reference WITHOUT an extra up_ref.
X509* LoadFakeStartcomRootCert() {
  BIO* bio = BIO_new_file(kFakeStartcomRootCertPath, "r");
  if (bio == nullptr) {
    return nullptr;
  }
  X509* cert = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
  BIO_free(bio);
  return cert;
}

// Touch-only walk of a store's object stack (no mutation): returns how many
// objects hold a cert equal to `cert` (X509_cmp == 0) and reports the total
// object count through `total`. X509_STORE_new creates the object stack
// eagerly, so it is non-null for any live store.
int CountStoreCertsEqual(const X509_STORE* store,
                         const X509* cert,
                         int* total) {
  STACK_OF(X509_OBJECT)* objects = X509_STORE_get0_objects(store);
  *total = sk_X509_OBJECT_num(objects);
  int matches = 0;
  for (int i = 0; i < *total; i++) {
    X509* candidate = X509_OBJECT_get0_X509(sk_X509_OBJECT_value(objects, i));
    if (candidate != nullptr && X509_cmp(candidate, cert) == 0) {
      matches++;
    }
  }
  return matches;
}

}  // namespace

// Layer-1b contract test for the per-Environment root cert store (plans/
// crypto-per-env-root-cert-store.md section 5): one thread repeatedly acquires
// OWNED store references while another thread resets the Environment's user
// certs underneath it. Acquisition and the store up_ref happen atomically
// under the state mutex, so a concurrent reset can only free the STATE's
// reference -- an acquired reference keeps its store alive until the acquirer
// frees it. Pre-fix this code did not exist; this is a contract test, not a
// TDD red. The fixture teardown Drain runs the cleanup hook after both threads
// are joined, so a lost state or double free would surface as a teardown
// abort.
TEST_F(NodeCryptoRootCertEnv, AcquireAcrossConcurrentResetIsUafFree) {
  v8::HandleScope handle_scope(isolate_);
  Argv argv;
  Env env{handle_scope, argv};
  node::Environment* contended_env = *env;

  constexpr int kIterations = 100;
  std::barrier<> sync(2);
  std::thread acquirer([&sync, contended_env]() {
    sync.arrive_and_wait();
    for (int i = 0; i < kIterations; i++) {
      X509_STORE* owned = node::crypto::AcquireRootCertStore(contended_env);
      ASSERT_TRUE(owned != nullptr);
      // Touch without mutating, per the plan's spec.
      X509_STORE_get0_objects(owned);
      X509_STORE_free(owned);
    }
  });
  std::thread resetter([&sync, contended_env]() {
    sync.arrive_and_wait();
    for (int i = 0; i < kIterations; i++) {
      // Empty vector = reset-to-no-user-certs: the entry takes ownership of
      // the vector, frees the store reference and NULLs it for lazy rebuild
      // on the next acquire -- exercises free/lazy-rebuild against the
      // acquiring thread.
      node::crypto::ResetRootCertStoreForEnv(contended_env,
                                             new std::vector<X509*>());
    }
  });
  // ~Env runs FreeEnvironment -> RunCleanup -> Drain on this thread and joins
  // nothing, so both workers must be joined inside the test body, before Env
  // goes out of scope (plans section 4.5 teardown exclusivity).
  acquirer.join();
  resetter.join();

  // Completing without an abort/crash is the primary assertion; this final
  // acquire proves the state survived the storm and is still acquirable.
  X509_STORE* final_store = node::crypto::AcquireRootCertStore(contended_env);
  ASSERT_TRUE(final_store != nullptr);
  X509_STORE_free(final_store);
}

// Pointer-identical duplicate reset (plans section 5 Layer-1b; round-3
// ownership contract, round-4 accounting fix): passing the SAME X509* in two
// slots requires two independently owned references -- the fresh parse serves
// as slot 1's reference WITHOUT an extra up_ref, and ONE X509_up_ref creates
// slot 2's (two slots, exactly two references; a per-slot up_ref would make
// three and leak). The rejected duplicate insert must free ONLY slot 2's own
// reference, never the one the set retains -- that is the exact hazard the
// ownership contract exists for: freeing the retained reference would leave
// the set holding a dangling pointer. Also covers the lazy-rebuild contract:
// after a reset the next acquire returns a DIFFERENT store while an installed
// (SSL_CTX-style) reference keeps the old one alive.
TEST_F(NodeCryptoRootCertEnv,
       ResetWithPointerIdenticalDuplicatesFreesOnlyRejectedReference) {
  v8::HandleScope handle_scope(isolate_);
  Argv argv;
  Env env{handle_scope, argv};
  node::Environment* dup_env = *env;

  X509* cert = LoadFakeStartcomRootCert();
  ASSERT_TRUE(cert != nullptr)
      << "failed to parse " << kFakeStartcomRootCertPath << " from the cctest "
      << "CWD (repo root)";

  // Simulate an installed consumer holding an owned reference to the current
  // store: the reset frees only the STATE's reference, so this one must keep
  // the old store alive.
  X509_STORE* installed = node::crypto::AcquireRootCertStore(dup_env);
  ASSERT_TRUE(installed != nullptr);

  // Slot 1's reference IS the parse result; slot 2's is the single up_ref.
  ASSERT_EQ(1, X509_up_ref(cert));

  // The entry takes ownership of the vector AND both slots: the first insert
  // succeeds and the set retains reference 1; the duplicate insert is
  // rejected and the entry frees ONLY reference 2.
  node::crypto::ResetRootCertStoreForEnv(dup_env,
                                         new std::vector<X509*>{cert, cert});

  // The installed reference keeps the OLD store alive and walkable across the
  // reset (no UAF).
  int total = 0;
  CountStoreCertsEqual(installed, cert, &total);

  // Lazy rebuild on the next acquire returns a DIFFERENT store -- the old one
  // is still alive via `installed`, so its address cannot be reused.
  X509_STORE* rebuilt = node::crypto::AcquireRootCertStore(dup_env);
  ASSERT_TRUE(rebuilt != nullptr);
  ASSERT_NE(rebuilt, installed);

  // After a user-certs reset the store is USER-ONLY (the TU-level missing
  // system cert path is irrelevant here), so the rebuilt store contains
  // exactly the retained cert: the rejected second insert freed only its own
  // reference, never dangling the set.
  int matches = CountStoreCertsEqual(rebuilt, cert, &total);
  ASSERT_EQ(1, total);
  ASSERT_EQ(1, matches);

  X509_STORE_free(rebuilt);
  X509_STORE_free(installed);
  // `cert` is NOT freed here: the state's user-cert set owns the retained
  // reference and the fixture teardown hook frees it at Drain.
}

// Stretch case from the plan's spec (optional, P3): the concurrent handoff
// with NON-EMPTY resets -- each reset slot owns an independently owned
// reference to the parsed fixture cert (the first iteration spends the parse
// result itself; every later iteration adds its own X509_up_ref). After the
// join, the lazily rebuilt store must contain exactly that cert.
TEST_F(NodeCryptoRootCertEnv, AcquireAcrossConcurrentNonEmptyResetKeepsCert) {
  v8::HandleScope handle_scope(isolate_);
  Argv argv;
  Env env{handle_scope, argv};
  node::Environment* contended_env = *env;

  X509* cert = LoadFakeStartcomRootCert();
  ASSERT_TRUE(cert != nullptr)
      << "failed to parse " << kFakeStartcomRootCertPath << " from the cctest "
      << "CWD (repo root)";

  constexpr int kIterations = 100;
  std::barrier<> sync(2);
  std::thread acquirer([&sync, contended_env]() {
    sync.arrive_and_wait();
    for (int i = 0; i < kIterations; i++) {
      X509_STORE* owned = node::crypto::AcquireRootCertStore(contended_env);
      ASSERT_TRUE(owned != nullptr);
      // Touch without mutating, per the plan's spec.
      X509_STORE_get0_objects(owned);
      X509_STORE_free(owned);
    }
  });
  std::thread resetter([&sync, contended_env, cert]() {
    sync.arrive_and_wait();
    for (int i = 0; i < kIterations; i++) {
      // Ownership contract: one independently owned reference per slot. The
      // first iteration spends the parse result; every later slot gets its
      // own X509_up_ref. Each reset frees the PREVIOUS set's reference, so
      // the reference count stays balanced across iterations.
      if (i > 0) {
        ASSERT_EQ(1, X509_up_ref(cert));
      }
      node::crypto::ResetRootCertStoreForEnv(contended_env,
                                             new std::vector<X509*>{cert});
    }
  });
  // Join both inside the test body (plans section 4.5 teardown exclusivity).
  acquirer.join();
  resetter.join();

  // The last reset left the set holding exactly one reference to `cert`; the
  // rebuilt store is user-only and contains exactly that cert.
  X509_STORE* rebuilt = node::crypto::AcquireRootCertStore(contended_env);
  ASSERT_TRUE(rebuilt != nullptr);
  int total = 0;
  int matches = CountStoreCertsEqual(rebuilt, cert, &total);
  ASSERT_EQ(1, total);
  ASSERT_EQ(1, matches);
  X509_STORE_free(rebuilt);
  // `cert`'s final reference is owned by the state's set; teardown frees it.
}
