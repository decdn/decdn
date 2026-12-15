#!/usr/bin/env bash
# Builds the release wheel of the `decdn` Python package for this machine's
# architecture into target/wheels.
#
# Usage:  .github/scripts/build-wheel-linux.sh [<source tree>]
#
# The build runs in PyPA's manylinux_2_28 image. A wheel built on the runner
# would need the runner's glibc, which is newer than that of the distributions
# ADR 000 supports (2.31 and later). maturin refuses to write a wheel that
# needs more than the tag it is given.
#
# The Rust toolchain is the host's, mounted: it runs on glibc 2.17 and later.
set -euo pipefail

src=$(cd "${1:-.}" && pwd)
arch=$(uname -m)
# manylinux_2_28, tag 2026.12.11-1.
case "$arch" in
  x86_64) digest=a68affc83eb85ea2d53c3ae9a72166148da53633b0a0e78b09b4ada08d958f5e ;;
  aarch64) digest=daedec8eee37001857cff8e048a301ccb6b70ac8e3c7200b6c431a8748028e96 ;;
  *) echo "error: no manylinux image for $arch" >&2; exit 1 ;;
esac
toolchain=$(cd "$src" && rustc --print sysroot)
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
mkdir -p "$cargo_home/registry" "$cargo_home/git" "$src/target"

docker run --rm \
  --volume "$src:$src" --workdir "$src" \
  --volume "$toolchain:/rust:ro" \
  --volume "$cargo_home/registry:/cargo/registry" \
  --volume "$cargo_home/git:/cargo/git" \
  --env CARGO_HOME=/cargo \
  --env OWNER="$(id -u):$(id -g)" \
  "quay.io/pypa/manylinux_2_28_$arch@sha256:$digest" \
  bash -euo pipefail -c '
    trap "chown -R $OWNER target /cargo/registry /cargo/git" EXIT
    export PATH="/rust/bin:/opt/python/cp313-cp313/bin:$PATH"
    pip install --quiet --root-user-action=ignore maturin==1.16.0
    maturin build --release --locked --manifest-path crates/ffi/Cargo.toml \
      --compatibility manylinux_2_28
  '
