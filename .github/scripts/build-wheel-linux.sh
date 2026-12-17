#!/usr/bin/env bash
# Builds the release wheel of the `decdn` Python package for this machine's
# architecture into target/wheels.
#
# Usage:  .github/scripts/build-wheel-linux.sh [<source tree>]
#
# maturin refuses to write a wheel that needs a newer glibc than the tag it is
# given.
set -euo pipefail

# shellcheck disable=SC2016 # expanded in the image
"$(dirname "${BASH_SOURCE[0]}")/pypa-image.sh" manylinux_2_28 "${1:-.}" '
  export PATH="/opt/python/cp313-cp313/bin:$PATH"
  pip install --quiet --root-user-action=ignore maturin==1.16.0
  maturin build --release --locked --manifest-path crates/ffi/Cargo.toml \
    --compatibility manylinux_2_28
'
