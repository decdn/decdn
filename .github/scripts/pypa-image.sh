#!/usr/bin/env bash
# Runs a build script in one of PyPA's images, for this machine's architecture.
# What it links then runs on every distribution the image stands for.
#
# Usage:  .github/scripts/pypa-image.sh <image> <source tree> <script>
#
#   manylinux_2_28   glibc 2.28 and later. A build on the runner would need the
#                    runner's glibc, which is newer than that of the
#                    distributions ADR 000 supports (2.31 and later).
#   musllinux_1_2    musl 1.2 and later, such as Alpine.
#
# <script> is bash. It runs in the source tree, which is at its own path, with
# the tree's Rust toolchain on the PATH.
set -euo pipefail

image=$1
src=$(cd "$2" && pwd)
script=$3
arch=$(uname -m)
# Every digest is of the tag 2026.12.11-1.
case "${image}_$arch" in
  manylinux_2_28_x86_64) digest=a68affc83eb85ea2d53c3ae9a72166148da53633b0a0e78b09b4ada08d958f5e ;;
  manylinux_2_28_aarch64) digest=daedec8eee37001857cff8e048a301ccb6b70ac8e3c7200b6c431a8748028e96 ;;
  musllinux_1_2_x86_64) digest=3eb2e2af0b4746cdaeb1a12e40bbe9a92162c46453036133c40fb4e233baada2 ;;
  musllinux_1_2_aarch64) digest=c32dae7865a1962ed35654bd0d001f75c2414cc8220c6f3cd6067633b69a3df6 ;;
  *) echo "error: no image $image for $arch" >&2; exit 1 ;;
esac

# The toolchain is the host's, mounted. It runs on glibc 2.17 and later. On musl
# it does not, so the same version for a musl host is installed beside it.
toolchain=$(cd "$src" && rustc --print sysroot)
if [[ "$image" == musllinux_* ]]; then
  version=$(cd "$src" && rustc --version | cut -d ' ' -f 2)
  name="$version-$arch-unknown-linux-musl"
  rustup toolchain install "$name" --profile minimal --force-non-host --no-self-update
  toolchain="$(rustup show home)/toolchains/$name"
fi
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
mkdir -p "$cargo_home/registry" "$cargo_home/git" "$src/target"

docker run --rm \
  --volume "$src:$src" --workdir "$src" \
  --volume "$toolchain:/rust:ro" \
  --volume "$cargo_home/registry:/cargo/registry" \
  --volume "$cargo_home/git:/cargo/git" \
  --env CARGO_HOME=/cargo \
  --env OWNER="$(id -u):$(id -g)" \
  "quay.io/pypa/${image}_$arch@sha256:$digest" \
  bash -euo pipefail -c '
    trap "chown -R $OWNER target /cargo/registry /cargo/git" EXIT
    export PATH="/rust/bin:$PATH"
    eval "$1"
  ' bash "$script"
