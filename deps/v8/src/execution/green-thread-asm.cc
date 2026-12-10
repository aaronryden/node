// Copyright 2025 the V8 project authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

#include "src/execution/green-thread.h"

namespace v8 {
namespace internal {

#if V8_TARGET_ARCH_ARM64

// ARM64 register save / restore layout (kGreenRegsSize = 696 bytes):
//   [0..167]     x0-x17, x29, sp, x30     168 bytes  (integer regs)
//   [168..175]   padding (16-byte aligned)    8 bytes
//   [176..687]   q0-q31 (NEON/SIMD)       512 bytes
//   [688..691]   FPSR                        4 bytes
//   [692..695]   FPCR                        4 bytes
//
// The q-pair stores require 16-byte-aligned offsets; the 8-byte padding
// after integer regs ensures q0-q31 starts at a 16-byte boundary.

// ARM64 register save: x0-x17, x29, sp, x30, q0-q31, FPSR, FPCR
extern "C" void green_thread_save_registers_arm64(uint8_t* dst) {
  // Save GPRs — use pre-indexed offsets (no pointer modification needed).
  asm volatile(
    "stp x0, x1, [%0, #0]\n"
    "stp x2, x3, [%0, #16]\n"
    "stp x4, x5, [%0, #32]\n"
    "stp x6, x7, [%0, #48]\n"
    "stp x8, x9, [%0, #64]\n"
    "stp x10, x11, [%0, #80]\n"
    "stp x12, x13, [%0, #96]\n"
    "stp x14, x15, [%0, #112]\n"
    "stp x16, x17, [%0, #128]\n"
    "str x29, [%0, #144]\n"
    "mov x17, sp\n"
    "str x17, [%0, #152]\n"
    "str x30, [%0, #160]\n"
    :
    : "r"(dst)
    : "x17", "memory");

  // Save NEON / SIMD registers (q0-q31) at dst + 176.
  uint8_t* n = dst + 176;
  asm volatile(
    "stp q0, q1, [%0, #0]\n"
    "stp q2, q3, [%0, #16]\n"
    "stp q4, q5, [%0, #32]\n"
    "stp q6, q7, [%0, #48]\n"
    "stp q8, q9, [%0, #64]\n"
    "stp q10, q11, [%0, #80]\n"
    "stp q12, q13, [%0, #96]\n"
    "stp q14, q15, [%0, #112]\n"
    "stp q16, q17, [%0, #128]\n"
    "stp q18, q19, [%0, #144]\n"
    "stp q20, q21, [%0, #160]\n"
    "stp q22, q23, [%0, #176]\n"
    "stp q24, q25, [%0, #192]\n"
    "stp q26, q27, [%0, #208]\n"
    "stp q28, q29, [%0, #224]\n"
    "stp q30, q31, [%0, #240]\n"
    :
    : "r"(n)
    : "memory");

  // Save FPSR and FPCR.
  uint64_t fpsr_val, fpcr_val;
  asm volatile("mrs %0, FPSR\n" : "=r"(fpsr_val));
  asm volatile("mrs %0, FPCR\n" : "=r"(fpcr_val));
  dst[688] = static_cast<uint8_t>(fpsr_val);
  dst[689] = static_cast<uint8_t>(fpsr_val >> 8);
  dst[690] = static_cast<uint8_t>(fpsr_val >> 16);
  dst[691] = static_cast<uint8_t>(fpsr_val >> 24);
  dst[692] = static_cast<uint8_t>(fpcr_val);
  dst[693] = static_cast<uint8_t>(fpcr_val >> 8);
  dst[694] = static_cast<uint8_t>(fpcr_val >> 16);
  dst[695] = static_cast<uint8_t>(fpcr_val >> 24);
}

// ARM64 register restore: x0-x17, x29, sp, x30, q0-q31, FPSR, FPCR
//
// Uses a single combined asm block with `ret` at the end. The `ret`
// returns to the value restored in x30 (link register from the save
// buffer). This is safe because the function is called as a tail-call
// from a context where the C return path is no longer needed — the
// scheduler has already longjmp'd here and the green thread's context
// is being restored to continue its entry function.
//
// All GPRs except x28 are listed as clobbered. The compiler therefore
// places input operands in x28, avoiding conflicts with the GPR
// restore writes.
extern "C" void green_thread_restore_registers_arm64(const uint8_t* src) {
  // Extract FPSR/FPCR values before the asm block is entered.
  uint64_t fpsr_val = static_cast<uint64_t>(src[688]) |
                      (static_cast<uint64_t>(src[689]) << 8) |
                      (static_cast<uint64_t>(src[690]) << 16) |
                      (static_cast<uint64_t>(src[691]) << 24);
  uint64_t fpcr_val = static_cast<uint64_t>(src[692]) |
                      (static_cast<uint64_t>(src[693]) << 8) |
                      (static_cast<uint64_t>(src[694]) << 16) |
                      (static_cast<uint64_t>(src[695]) << 24);

  uintptr_t gpr_ptr = reinterpret_cast<uintptr_t>(src);
  uintptr_t neon_ptr = gpr_ptr + 176;

  asm volatile(
    // --- Restore GPRs ---
    "ldp x0, x1, [%0, #0]\n"
    "ldp x2, x3, [%0, #16]\n"
    "ldp x4, x5, [%0, #32]\n"
    "ldp x6, x7, [%0, #48]\n"
    "ldp x8, x9, [%0, #64]\n"
    "ldp x10, x11, [%0, #80]\n"
    "ldp x12, x13, [%0, #96]\n"
    "ldp x14, x15, [%0, #112]\n"
    "ldp x16, x17, [%0, #128]\n"
    "ldr x29, [%0, #144]\n"
    "ldr x17, [%0, #152]\n"
    "mov sp, x17\n"
    "ldr x30, [%0, #160]\n"

    // --- Restore NEON (16 q-register pairs) ---
    "ldp q0, q1, [%1, #0]\n"
    "ldp q2, q3, [%1, #16]\n"
    "ldp q4, q5, [%1, #32]\n"
    "ldp q6, q7, [%1, #48]\n"
    "ldp q8, q9, [%1, #64]\n"
    "ldp q10, q11, [%1, #80]\n"
    "ldp q12, q13, [%1, #96]\n"
    "ldp q14, q15, [%1, #112]\n"
    "ldp q16, q17, [%1, #128]\n"
    "ldp q18, q19, [%1, #144]\n"
    "ldp q20, q21, [%1, #160]\n"
    "ldp q22, q23, [%1, #176]\n"
    "ldp q24, q25, [%1, #192]\n"
    "ldp q26, q27, [%1, #208]\n"
    "ldp q28, q29, [%1, #224]\n"
    "ldp q30, q31, [%1, #240]\n"

    // --- Restore FPSR/FPCR and return ---
    "msr FPSR, %2\n"
    "msr FPCR, %3\n"
    "ret\n"
    :
    : "r"(gpr_ptr), "r"(neon_ptr),
      "r"(fpsr_val), "r"(fpcr_val)
    : "x0", "x1", "x2", "x3", "x4", "x5", "x6", "x7",
      "x8", "x9", "x10", "x11", "x12", "x13", "x14", "x15",
      "x16", "x17", "x30", "memory");
}

// ============================================================================
// Fix C F1: context-switch seam (mid-native-callback suspension for sync RPC).
//
// A setjmp/longjmp-style primitive for parking a green body INSIDE a V8 native
// callback: save the full machine context, switch sp onto a per-thread stack,
// run a service there, resume to the saved continuation. See
// plans/green-threads-fixc-callback-suspension.md and the standalone proof
// plans/green-threads-fixc-seam-spike.cc.
//
// These MUST be pure hand-written asm leaf functions -- NOT C++ bodies with
// inline asm. A C++ function gets a compiler prologue that adjusts sp; saving
// that post-prologue sp and ending in `ret` (skipping the epilogue) corrupts
// the caller's stack (the F1 spike's first two crashes were exactly this). A
// pure asm leaf has no prologue, so the saved sp is the CALLER's sp at the bl
// point -- the correct value for the resume.
//
// Context buffer layout (192 bytes, 16-byte aligned), full callee-saved set
// per AAPCS64 sec 5.1.1-5.1.2 (GPR x19-x30 + sp; FP d8-d15; x18 platform reg):
//   [0..79]    x19-x28   (x25 = V8 execution-state, x26 = V8 root -- the two the
//                         GC-visibility spill above (x0-x17) does NOT cover)
//   [80..87]   x29 (fp)   [88..95] x30 (lr = continuation)   [96..103] sp
//   [104..111] x18 (platform register -- defensive save; AAPCS64 treats it as
//                         caller-saved unless it is the platform register, but
//                         Apple/libmprompt setjmp save it, so we do too)
//   [112..175] d8-d15 (callee-saved FP = low 64 bits of v8-v15, AAPCS64 5.1.2.
//                         F2 added these: the F1 integer-only spike hid the gap,
//                         but a parked frame with live d8-d15 across the switch
//                         would corrupt -- the C++ compiler keeps live values in
//                         callee-saved d8-d15 across calls per the ABI)
//
// Symbol prefix: Mach-O (macOS) prepends '_' to C symbols; ELF (Linux) does
// not. The pure-asm labels must match the compiler's references on each OS.
// ============================================================================
#if defined(__APPLE__)
#define GT_SEAM_SYM(prefix) "_" prefix
#else
#define GT_SEAM_SYM(prefix) prefix
#endif

__asm__(
// int green_thread_switch_save_arm64(uint8_t* buf)
//   x0 = buf. Save x18-x30 + sp + d8-d15; return 0. Leaf: sp here == caller's
//   sp at the bl point (bl does not push; lr=x30 holds the continuation).
".text\n"
".globl " GT_SEAM_SYM("green_thread_switch_save_arm64") "\n"
".align 2\n"
GT_SEAM_SYM("green_thread_switch_save_arm64") ":\n"
"  stp x19, x20, [x0, #0]\n"
"  stp x21, x22, [x0, #16]\n"
"  stp x23, x24, [x0, #32]\n"
"  stp x25, x26, [x0, #48]\n"
"  stp x27, x28, [x0, #64]\n"
"  str x29, [x0, #80]\n"
"  str x30, [x0, #88]\n"
"  mov x9, sp\n"
"  str x9, [x0, #96]\n"
"  str x18, [x0, #104]\n"
"  stp d8, d9, [x0, #112]\n"
"  stp d10, d11, [x0, #128]\n"
"  stp d12, d13, [x0, #144]\n"
"  stp d14, d15, [x0, #160]\n"
"  mov x0, #0\n"
"  ret\n"

// void green_thread_switch_resume_arm64(const uint8_t* buf, int val)
//   x0 = buf, x1 = val. Restore x18-x30 + sp + d8-d15; x0 = val; ret to the
//   continuation. Every buffer read happens before sp is switched and before x0
//   is overwritten with val (x9 is scratch; x0/x1 are caller-saved, not saved).
".globl " GT_SEAM_SYM("green_thread_switch_resume_arm64") "\n"
".align 2\n"
GT_SEAM_SYM("green_thread_switch_resume_arm64") ":\n"
"  ldp x19, x20, [x0, #0]\n"
"  ldp x21, x22, [x0, #16]\n"
"  ldp x23, x24, [x0, #32]\n"
"  ldp x25, x26, [x0, #48]\n"
"  ldp x27, x28, [x0, #64]\n"
"  ldr x29, [x0, #80]\n"
"  ldr x30, [x0, #88]\n"
"  ldr x18, [x0, #104]\n"
"  ldp d8, d9, [x0, #112]\n"
"  ldp d10, d11, [x0, #128]\n"
"  ldp d12, d13, [x0, #144]\n"
"  ldp d14, d15, [x0, #160]\n"
"  ldr x9, [x0, #96]\n"
"  mov sp, x9\n"
"  mov x0, x1\n"
"  ret\n"

// void green_thread_switch_to_stack_arm64(uint8_t* new_sp, void* target, void* arg)
//   x0 = new_sp, x1 = target, x2 = arg. Switch sp; arg -> x0; tail-jump to
//   target (runs on the new stack; must not return -- it resumes the caller).
".globl " GT_SEAM_SYM("green_thread_switch_to_stack_arm64") "\n"
".align 2\n"
GT_SEAM_SYM("green_thread_switch_to_stack_arm64") ":\n"
"  mov sp, x0\n"
"  mov x0, x2\n"
"  br x1\n"
);

#undef GT_SEAM_SYM

#elif V8_TARGET_ARCH_X64

// x64 (SysV ABI) register spill layout, inside the shared kGreenRegsSize =
// 696-byte buffer:
//   [0..127]    16 GPR slots, argument registers FIRST: rdi, rsi, rdx, rcx,
//               r8, r9, then rax, rbx, rbp, r12, r13 (kRootRegister),
//               r14 (kPtrComprCageBaseRegister under pointer compression),
//               r15, r10, r11, rsp. The first four slots hold the SysV
//               argument registers, mirroring the ARM64 x0-x3 layout so a
//               register_mask=0b1111 stamp scans argument-register slots
//               identically on both arches -- RedirectWordsLocked treats the
//               mask bits as SLOT selectors (slot i is scanned when bit i is
//               set; mask==0 scans every slot).
//   [128..383]  xmm0-xmm15 (256 bytes, movups) -- the baseline x64 vector
//               set; the upper ymm/zmm state cannot hold tagged heap
//               pointers (V8 x64 keeps them in GPRs), so the low 128 bits
//               are the full root-visibility surface.
//   [384..391]  mxcsr (4 bytes) + 4 reserved bytes -- the FP control/status
//               analogue of ARM64 FPSR/FPCR.
//   [392..695]  zero-filled (38 quadwords) -- the mask==0 whole-buffer scan
//               must never read uninitialized bytes.
//
// SAVE ONLY, mirroring the ARM64 production path: green scheduling switches
// via recursive entry calls (GreenScheduler::Yield), so the spill buffer
// exists purely to expose the worker's registers/stack to GC root visiting
// and CoW redirection (HeapRefTable::RedirectWordsLocked, GreenThreadCow::
// PublishGCRootsForCollector). The ARM64 restore function is never called in
// production; the dead path is not ported -- a true switch seam is X2/X3
// design work, not a port target.

extern "C" void green_thread_save_registers_x64(uint8_t* dst) {
  asm volatile(
      // --- GPRs (argument registers in slots 0-5, rsp last in slot 15) ---
      "movq %%rdi,   0(%0)\n"
      "movq %%rsi,   8(%0)\n"
      "movq %%rdx,  16(%0)\n"
      "movq %%rcx,  24(%0)\n"
      "movq %%r8,   32(%0)\n"
      "movq %%r9,   40(%0)\n"
      "movq %%rax,  48(%0)\n"
      "movq %%rbx,  56(%0)\n"
      "movq %%rbp,  64(%0)\n"
      "movq %%r12,  72(%0)\n"
      "movq %%r13,  80(%0)\n"
      "movq %%r14,  88(%0)\n"
      "movq %%r15,  96(%0)\n"
      "movq %%r10, 104(%0)\n"
      "movq %%r11, 112(%0)\n"
      "movq %%rsp, 120(%0)\n"
      // --- xmm0-xmm15 at offset 128 ---
      "movups %%xmm0,  128(%0)\n"
      "movups %%xmm1,  144(%0)\n"
      "movups %%xmm2,  160(%0)\n"
      "movups %%xmm3,  176(%0)\n"
      "movups %%xmm4,  192(%0)\n"
      "movups %%xmm5,  208(%0)\n"
      "movups %%xmm6,  224(%0)\n"
      "movups %%xmm7,  240(%0)\n"
      "movups %%xmm8,  256(%0)\n"
      "movups %%xmm9,  272(%0)\n"
      "movups %%xmm10, 288(%0)\n"
      "movups %%xmm11, 304(%0)\n"
      "movups %%xmm12, 320(%0)\n"
      "movups %%xmm13, 336(%0)\n"
      "movups %%xmm14, 352(%0)\n"
      "movups %%xmm15, 368(%0)\n"
      // --- MXCSR + reserved pad ---
      "stmxcsr 384(%0)\n"
      "movl $0, 388(%0)\n"
      :
      : "r"(dst)
      : "memory");

  // Zero-fill the unsaved tail [392..695] = 38 quadwords. rep stosq runs
  // AFTER every register is safely in the buffer; it clobbers rdi/rcx (both
  // caller-saved and already saved above) and never touches rax's input.
  // rcx/rdi are read-write outputs because rep stosq decrements/increments
  // them -- they need mutable lvalues, not the constexpr bound directly.
  uintptr_t tail = reinterpret_cast<uintptr_t>(dst + 392);
  constexpr uintptr_t kTailQuadwords = (kGreenRegsSize - 392) / kSystemPointerSize;
  static_assert(kGreenRegsSize == 392 + kTailQuadwords * kSystemPointerSize,
                "x64 spill tail must be a whole number of quadwords");
  uintptr_t count = kTailQuadwords;
  asm volatile(
      "rep stosq\n"
      : "+D"(tail), "+c"(count)
      : "a"(0)
      : "memory");
}

#endif  // V8_TARGET_ARCH_ARM64 || V8_TARGET_ARCH_X64

}  // namespace internal
}  // namespace v8
