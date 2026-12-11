# AMD64 (x86_64) build-verification image for the green-threads fork.
#
# On Apple Silicon this runs under QEMU emulation (~7x slower than native
# arm64, measured 2026-12-08; see plans/green-threads-x64-port-plan.md).
# Use it for configure + targeted compile/symbol probes; full-build and
# test-matrix verification belongs on native x64 (GitHub Actions runner).
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      clang lld g++ binutils python3 ninja-build git ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV CC=clang CXX=clang++
WORKDIR /work
CMD ["/bin/bash"]
