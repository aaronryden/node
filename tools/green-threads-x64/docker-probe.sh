#!/bin/bash
# AMD64 (x64) build-verification probe for the green-threads fork.
#
# Stages the tracked tree (git archive HEAD) into a host dir, builds the
# x64 toolchain image if needed, then inside an --platform linux/amd64
# container: configures with configure.py --ninja (x64 host detection),
# compiles the green-thread translation units that exist on x64 today,
# and runs nm symbol checks tracking the x64 symbol baseline:
#   - X0 baseline: green-thread-asm.o defined NO green_thread_* symbols and
#     scheduler/cow referenced them UNDEFINED (link failure certain).
#   - X1 update: green-thread-asm.o now defines green_thread_save_registers_x64
#     and the scheduler/cow x64 seams resolve against it.
# See plans/green-threads-x64-port-plan.md for the port plan this feeds.
#
# Emulation note: on Apple Silicon the container runs under QEMU (~7x
# slower); this path is for fast probes. Full builds go to native CI.
set -euo pipefail

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
STAGE="${X64_STAGE:-$HOME/dev/node-v26-x64build}"
IMAGE="node-x64-build:latest"
LOG="${X64_LOG:-/tmp/x64_probe_$(date +%Y%m%d_%H%M%S).log}"

echo "== staging tracked tree -> $STAGE"
mkdir -p "$STAGE"
git -C "$REPO" archive HEAD | tar -x -C "$STAGE"

echo "== building image $IMAGE (cached after first run)"
docker build --platform linux/amd64 -q -t "$IMAGE" "$REPO/tools/green-threads-x64"

echo "== probe run (log: $LOG)"
docker run --rm --platform linux/amd64 -v "$STAGE:/work" "$IMAGE" bash -c '
  set -ex
  cd /work
  clang --version | head -1
  clang -dumpmachine
  # Emulation-speed sanity: one tiny TU compile.
  s=$(date +%s); printf "int f(int x){return x*2;}" > /tmp/t.c
  clang -O2 -c /tmp/t.c -o /tmp/t.o; e=$(date +%s); echo EMU_COMPILE_PROBE_S=$((e-s))
  # Configure for x64 (idempotent: skip if config.gypi already present).
  [ -f config.gypi ] || python3 configure.py --ninja
  # Discover green-thread object targets in the x64 build graph.
  ninja -C out/Release -t targets all 2>/dev/null | grep -i "green.thread" | head -20
  # Compile probes for green TUs IN THE X64 GRAPH. NOTE: the green feature is
  # OFF on x64 until X5 (X0 arch gate), so these targets are absent from the
  # graph and the loop finds nothing -- this re-confirms the X0 baseline; it
  # does NOT compile the X1 x64 asm. To verify the X1 x64 register-spill asm
  # pre-X5, force-compile green-thread-asm.cc with the green defines added
  # (X0 probe-v2 step [e] technique); the asm is already cross-compile-
  # verified locally (clang -target x86_64 + objdump, see port-plan X1).
  for pat in green-thread-asm green-thread-scheduler green-thread-cow green-thread green-thread-execution; do
    o=$(ninja -C out/Release -t targets all 2>/dev/null | grep -oE "[^ ]*${pat}[^ ]*\.o" | head -1)
    if [ -n "$o" ]; then ninja -C out/Release "$o" || echo "COMPILE_FAIL $o"; fi
  done
  # Symbol baseline.
  for f in $(find out/Release/obj -name "*green-thread*.o" 2>/dev/null | head -8); do
    echo "== nm $f"
    nm "$f" 2>/dev/null | grep -i "green_thread_" | head -6 || true
  done
' 2>&1 | tee "$LOG"
echo "== probe done; log: $LOG"
