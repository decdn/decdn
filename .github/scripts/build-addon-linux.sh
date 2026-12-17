#!/usr/bin/env bash
# Builds the release addon of the `@decdn/client` npm package for this machine's
# architecture, as target/release/libdecdn_napi.so.
#
# Usage:  .github/scripts/build-addon-linux.sh gnu|musl [<source tree>]
set -euo pipefail

build='cargo build --release --locked --package decdn-napi'
case "${1:-}" in
  gnu) image=manylinux_2_28 ;;
  # For musl, Rust links the C library statically by default, and cannot make a
  # shared library that way.
  musl) image=musllinux_1_2 build="RUSTFLAGS='-C target-feature=-crt-static' $build" ;;
  *) echo "usage: $0 gnu|musl [<source tree>]" >&2; exit 2 ;;
esac
exec "$(dirname "${BASH_SOURCE[0]}")/pypa-image.sh" "$image" "${2:-.}" "$build"
