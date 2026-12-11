// F1 feasibility spike: ARM64 context-switch seam for green-thread RPC park.
//
// Proves the foundational primitive Fix C needs: save a full machine context
// (callee-saved x19-x30 + sp, which covers V8's x25 execution-state and x26
// root registers), switch the stack pointer onto a per-thread mmap'd stack,
// run a C++ call chain there, and switch back to a saved continuation point.
//
// CRITICAL DESIGN POINT: the three switch functions are PURE hand-written asm
// (global asm, no compiler prologue/epilogue). A C++ function body gets a
// compiler prologue that adjusts sp; saving that post-prologue sp and ending
// in `ret` (skipping the epilogue) corrupts the caller's stack. Real setjmp/
// longjmp and V8's green-thread asm are leaf functions with no frame -- the
// saved sp is the CALLER's sp at the bl point. This spike mirrors that.
//
// This is a STANDALONE test (compiled directly with clang++ -arch arm64), not
// a V8 gtest -- the fastest honest signal for "does the seam work at all".
// The primitive, once proven, moves into deps/v8/src/execution/ for F2.
//
// See plans/green-threads-fixc-callback-suspension.md.

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <sys/mman.h>
#include <unistd.h>

// ---------------------------------------------------------------------------
// Context buffer layout (full callee-saved set), 128 bytes, 16-byte aligned:
//   [0..79]   x19 x20 x21 x22 x23 x24 x25 x26 x27 x28   (10 callee-saved GPRs)
//   [80..87]  x29 (fp)
//   [88..95]  x30 (lr = continuation)
//   [96..103] sp
// x25 (execution state) and x26 (root) are inside x19-x28, so this save
// covers them automatically -- the gap in the existing GC-visibility spill.
// ---------------------------------------------------------------------------
constexpr int kCtxSize = 128;

extern "C" {
int green_thread_setjmp_arm64(uint8_t* buf);
void green_thread_longjmp_arm64(const uint8_t* buf, int val);
void green_thread_call_on_stack_arm64(uint8_t* new_sp, void* target, void* arg);
}

// --- Pure asm definitions (leaf functions, NO compiler prologue) ---
__asm__(
// int green_thread_setjmp_arm64(uint8_t* buf)
//   x0 = buf. Save x19-x30 + sp. Return 0. Leaf: sp here == caller's sp at
//   the bl point (bl does not push; lr=x30 holds the continuation).
".text\n"
".globl _green_thread_setjmp_arm64\n"
".align 2\n"
"_green_thread_setjmp_arm64:\n"
"  stp x19, x20, [x0, #0]\n"
"  stp x21, x22, [x0, #16]\n"
"  stp x23, x24, [x0, #32]\n"
"  stp x25, x26, [x0, #48]\n"   // x25 (exec state) + x26 (root) saved here
"  stp x27, x28, [x0, #64]\n"
"  str x29, [x0, #80]\n"
"  str x30, [x0, #88]\n"        // continuation (lr from the bl setjmp)
"  mov x9, sp\n"
"  str x9, [x0, #96]\n"
"  mov x0, #0\n"                // initial return value = 0
"  ret\n"

// void green_thread_longjmp_arm64(const uint8_t* buf, int val)
//   x0 = buf, x1 = val. Restore x19-x30 + sp, set x0 = val, ret to x30.
".globl _green_thread_longjmp_arm64\n"
".align 2\n"
"_green_thread_longjmp_arm64:\n"
"  ldp x19, x20, [x0, #0]\n"
"  ldp x21, x22, [x0, #16]\n"
"  ldp x23, x24, [x0, #32]\n"
"  ldp x25, x26, [x0, #48]\n"
"  ldp x27, x28, [x0, #64]\n"
"  ldr x29, [x0, #80]\n"
"  ldr x30, [x0, #88]\n"
"  ldr x9, [x0, #96]\n"
"  mov sp, x9\n"                // switch sp back to the saved stack
"  mov x0, x1\n"                // return value = val
"  ret\n"                       // jump to the restored continuation (x30)

// void green_thread_call_on_stack_arm64(uint8_t* new_sp, void* target, void* arg)
//   x0 = new_sp, x1 = target, x2 = arg. Switch sp, put arg in x0, tail-jump
//   to target. target runs on the new stack and must not return (it longjmps).
".globl _green_thread_call_on_stack_arm64\n"
".align 2\n"
"_green_thread_call_on_stack_arm64:\n"
"  mov sp, x0\n"                // switch to the new stack (16-byte aligned top)
"  mov x0, x2\n"                // arg -> target's first argument (x0)
"  br x1\n"                     // tail-jump to target on the new stack
);

// ---------------------------------------------------------------------------
// Test scaffolding
// ---------------------------------------------------------------------------

static uint8_t g_main_buf[kCtxSize] __attribute__((aligned(16)));
static int g_result = 0;
static int g_sp_at_service = 0;   // sp observed while running on the new stack
static int g_cycles = 0;          // completed switch cycles
static const int kCycles = 3;

// Runs ON the new stack. Verifies it is really on a different stack, does
// "service" work, then longjmps back to the main stack.
static void run_on_new_stack(void* arg) {
  uintptr_t sp;
  __asm__ volatile("mov %0, sp" : "=r"(sp));
  g_sp_at_service = static_cast<int>(sp & 0x7fffffff);
  g_result = 42 + g_cycles;       // fake service output, varies per cycle
  g_cycles++;
  green_thread_longjmp_arm64(g_main_buf, 1);
}

// Allocate a fresh stack with a guard page, mirroring GreenScheduler::
// CreateThread (mmap [guard][usable], mprotect guard PROT_NONE).
static uint8_t* alloc_stack(size_t* out_usable) {
  const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
  const size_t usable = 16 * 1024;             // kGreenThreadStackInitial
  const size_t alloc = usable + page;          // guard + usable
  uint8_t* base = static_cast<uint8_t*>(
      mmap(nullptr, alloc, PROT_READ | PROT_WRITE,
           MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
  if (base == MAP_FAILED) { perror("mmap"); return nullptr; }
  mprotect(base, page, PROT_NONE);             // guard page below
  uint8_t* usable_base = base + page;
  // Stack grows down: top is the highest usable address (InitStack: base+size).
  *out_usable = usable;
  return usable_base + usable;                 // stack_top
}

int main() {
  setbuf(stdout, nullptr);
  setbuf(stderr, nullptr);
  int failures = 0;

  // --- Test 1: basic switch + resume + result + stack integrity ---
  {
    size_t usable = 0;
    uint8_t* new_sp = alloc_stack(&usable);
    if (!new_sp) { printf("FAIL: alloc\n"); return 1; }

    // A local that must survive across the switch (compiler keeps it in a
    // callee-saved register or a stack slot -- both are preserved).
    volatile int marker = 0;

    fprintf(stderr, "[T1] pre-setjmp\n");
    int rc = green_thread_setjmp_arm64(g_main_buf);
    fprintf(stderr, "[T1] setjmp returned rc=%d\n", rc);
    if (rc == 0) {
      marker = 0xCAFEBABE;                      // set BEFORE switching away
      fprintf(stderr, "[T1] calling call_on_stack new_sp=%p\n", (void*)new_sp);
      green_thread_call_on_stack_arm64(new_sp,
                                       reinterpret_cast<void*>(run_on_new_stack),
                                       nullptr);
      printf("FAIL: call_on_stack returned (should longjmp)\n");
      return 1;
    } else {
      fprintf(stderr, "[T1] resumed rc=%d\n", rc);
      // Resumed. Verify result, stack integrity, and that the service really
      // ran on a different stack.
      uintptr_t main_sp;
      __asm__ volatile("mov %0, sp" : "=r"(main_sp));
      int main_sp_lo = static_cast<int>(main_sp & 0x7fffffff);
      bool ok_result = (g_result == 42);
      bool ok_marker = (marker == 0xCAFEBABE);
      bool ok_diff_stack = (main_sp_lo != g_sp_at_service);
      printf("Test1 result=%d(exp42) marker=%#x(exp cafefabe) "
             "main_sp!=service_sp:%s\n",
             g_result, marker, ok_diff_stack ? "yes" : "NO");
      if (!ok_result) { printf("  FAIL: result\n"); failures++; }
      if (!ok_marker) { printf("  FAIL: marker (callee-saved/stack not preserved)\n"); failures++; }
      if (!ok_diff_stack) { printf("  FAIL: service ran on the SAME stack\n"); failures++; }
    }
    munmap(new_sp - usable, usable + sysconf(_SC_PAGESIZE));
  }

  // --- Test 2: repeatability (multiple switch cycles, no corruption) ---
  {
    g_cycles = 0;
    g_result = 0;
    size_t usable = 0;
    uint8_t* new_sp = alloc_stack(&usable);
    if (!new_sp) { printf("FAIL: alloc2\n"); return 1; }

    for (int i = 0; i < kCycles; i++) {
      int rc = green_thread_setjmp_arm64(g_main_buf);
      if (rc == 0) {
        green_thread_call_on_stack_arm64(new_sp,
                                         reinterpret_cast<void*>(run_on_new_stack),
                                         nullptr);
        printf("FAIL: cycle %d call_on_stack returned\n", i);
        return 1;
      } else {
        int expect = 42 + i;
        if (g_result != expect) {
          printf("  FAIL: cycle %d result=%d exp=%d\n", i, g_result, expect);
          failures++;
        }
      }
    }
    printf("Test2 cycles=%d(exp%d) last_result=%d\n", g_cycles, kCycles, g_result);
    if (g_cycles != kCycles) { printf("  FAIL: cycle count\n"); failures++; }
    munmap(new_sp - usable, usable + sysconf(_SC_PAGESIZE));
  }

  // --- Test 3: callee-saved register preservation (x19-x28 incl. x25/x26) ---
  // Load a known pattern into callee-saved registers BEFORE setjmp (so setjmp
  // saves the pattern), switch to a stub that touches nothing, longjmp back,
  // then read the registers via stp-to-memory (avoids register-allocation
  // self-clobber). If the save/restore is wrong, the pattern (esp. x25/x26)
  // is corrupted.
  {
    size_t usable = 0;
    uint8_t* new_sp = alloc_stack(&usable);
    if (!new_sp) { printf("FAIL: alloc3\n"); return 1; }
    uint8_t buf[kCtxSize] __attribute__((aligned(16)));
    uint64_t regs[10];

    struct Stub {
      static void run(void* arg) {
        green_thread_longjmp_arm64(static_cast<uint8_t*>(arg), 1);
      }
    };

    // Load the pattern FIRST, then setjmp saves it.
    __asm__ volatile(
        "mov x19, #0x1111\n"
        "mov x20, #0x2222\n"
        "mov x21, #0x3333\n"
        "mov x22, #0x4444\n"
        "mov x23, #0x5555\n"
        "mov x24, #0x6666\n"
        "mov x25, #0x7777\n"   // V8 execution-state register
        "mov x26, #0x8888\n"   // V8 root register
        "mov x27, #0x9999\n"
        "mov x28, #0xaaaa\n"
        ::: "x19","x20","x21","x22","x23","x24","x25","x26","x27","x28");
    int rc = green_thread_setjmp_arm64(buf);
    if (rc == 0) {
      green_thread_call_on_stack_arm64(new_sp,
                                       reinterpret_cast<void*>(Stub::run), buf);
      printf("FAIL: T3 call_on_stack returned\n");
      return 1;
    } else {
      // Resumed: store x19-x28 straight into regs[] (no register self-clobber).
      __asm__ volatile(
          "stp x19, x20, [%0, #0]\n"
          "stp x21, x22, [%0, #16]\n"
          "stp x23, x24, [%0, #32]\n"
          "stp x25, x26, [%0, #48]\n"
          "stp x27, x28, [%0, #64]\n"
          :: "r"(regs) : "memory");
      bool ok = (regs[0]==0x1111)&&(regs[1]==0x2222)&&(regs[2]==0x3333)&&
                (regs[3]==0x4444)&&(regs[4]==0x5555)&&(regs[5]==0x6666)&&
                (regs[6]==0x7777)&&(regs[7]==0x8888)&&(regs[8]==0x9999)&&
                (regs[9]==0xaaaa);
      printf("Test3 callee-saved preserved:%s  x25=%#llx(exp7777) x26=%#llx(exp8888)\n",
             ok?"yes":"NO", (unsigned long long)regs[6], (unsigned long long)regs[7]);
      if (!ok) {
        printf("  FAIL: x19=%#llx x20=%#llx x21=%#llx x22=%#llx x23=%#llx\n"
               "        x24=%#llx x25=%#llx x26=%#llx x27=%#llx x28=%#llx\n",
               (unsigned long long)regs[0],(unsigned long long)regs[1],
               (unsigned long long)regs[2],(unsigned long long)regs[3],
               (unsigned long long)regs[4],(unsigned long long)regs[5],
               (unsigned long long)regs[6],(unsigned long long)regs[7],
               (unsigned long long)regs[8],(unsigned long long)regs[9]);
        failures++;
      }
    }
    munmap(new_sp - usable, usable + sysconf(_SC_PAGESIZE));
  }

  printf(failures == 0 ? "\nSEAM_OK: context-switch primitive proven\n"
                       : "\nSEAM_FAIL: %d failure(s)\n", failures);
  return failures == 0 ? 0 : 1;
}
