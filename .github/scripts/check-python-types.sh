#!/usr/bin/env bash
# Check what type checkers see of the `decdn` Python package: its stub declares
# what the generated module has at run time, and the code in its readme is
# valid. Takes the wheel, by default the newest in target/wheels.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
# shellcheck disable=SC2012 # maturin names the wheels
wheel=${1:-$(ls -t target/wheels/decdn-*.whl | head -n 1)}
echo "checking $wheel"

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
awk '/^```python$/ { code = 1; next } /^```$/ { code = 0 } code' \
  crates/ffi/python/README.md > "$scratch/readme.py"
# An empty extract would pass.
grep -q '^import decdn$' "$scratch/readme.py"

# The generated module is private, and mypy cannot follow how it builds its
# errors. The stub is what applications see. `__match_args__` is an empty tuple
# that a dataclass gets.
printf '%s\n' 'decdn\._native\..*' '.*\.__match_args__' > "$scratch/allowlist"
printf '%s\n' '[mypy]' 'disable_error_code = annotation-unchecked' > "$scratch/mypy.ini"

with_wheel() {
  uv run --no-project --isolated --python 3.11 --with "$wheel" --with mypy==2.4.1 "$@"
}
with_wheel python -m mypy.stubtest decdn \
  --allowlist "$scratch/allowlist" --mypy-config-file "$scratch/mypy.ini"
with_wheel mypy --strict "$scratch/readme.py"
