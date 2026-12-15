#!/usr/bin/env python3
"""Fail unless a directory holds exactly the wheels a release of `decdn` ships.

On a platform without a wheel, pip installs an older version that fits, or
fails: there is no source distribution. And a file on PyPI can never be
replaced. So before an upload, the directory must hold one wheel for each
platform in PLATFORMS and nothing else, all at one version. With --version, that
version must be the release's. Without a directory, only the version is checked.

Run: python3 .github/scripts/check_wheels.py [<dir>] [--version 0.4.0]
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

if sys.version_info < (3, 11):  # the floor every guard under .github/scripts sets
    sys.exit(f"error: python 3.11+ required, found {sys.version.split()[0]}")

# Each platform, with the platform tag of its wheel. The Linux tag is the glibc
# that wheel needs, which stays within the 2.31 floor of ADR 000.
PLATFORMS = {
    "Linux x86-64": r"manylinux_2_28_x86_64",
    "Linux ARM64": r"manylinux_2_28_aarch64",
    "macOS x86-64": r"macosx_\d+_\d+_x86_64",
    "macOS ARM64": r"macosx_\d+_\d+_arm64",
    "Windows x86-64": r"win_amd64",
    "Windows ARM64": r"win_arm64",
}
WHEEL = re.compile(r"decdn-([^-]+)-py3-none-([^-]+)\.whl")
# One spelling for each Python version. `-rc1` would share its wheel names with
# `-rc.1`, and an upload skips a name PyPI already has.
SEMVER = re.compile(r"(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(0|[1-9]\d*))?")
PRE = {"alpha": "a", "beta": "b", "rc": "rc"}


def pep440(version: str) -> str | None:
    """A release's semver version as Python spells it, if Python can."""
    m = SEMVER.fullmatch(version)
    if m is None:
        return None
    base, pre, number = m.groups()
    return f"{base}{PRE[pre]}{number}" if pre else base


def check(names: list[str], version: str | None) -> list[str]:
    """What is wrong with a directory of files called `names`."""
    errors: list[str] = []
    expected = None
    if version is not None:
        expected = pep440(version)
        if expected is None:
            return [f"{version}: a pre-release is -alpha.N, -beta.N or -rc.N; no other goes to PyPI"]
    found: dict[str, list[str]] = {platform: [] for platform in PLATFORMS}
    versions: set[str] = set()
    for name in names:
        m = WHEEL.fullmatch(name)
        platform = m and next(
            (p for p, tag in PLATFORMS.items() if re.fullmatch(tag, m.group(2))), None
        )
        if not m or not platform:
            errors.append(f"{name} is not a wheel a release ships")
            continue
        found[platform].append(name)
        versions.add(m.group(1))
    for platform, wheels in found.items():
        if len(wheels) != 1:
            errors.append(f"{platform}: expected one wheel, found {wheels or 'none'}")
    if len(versions) > 1:
        errors.append(f"the wheels differ in version: {', '.join(sorted(versions))}")
    elif expected is not None and versions and versions != {expected}:
        errors.append(f"the wheels are at {versions.pop()}, not {expected}")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("directory", type=Path, nargs="?")
    parser.add_argument("--version", help="the release's version, as its tag spells it")
    args = parser.parse_args()
    if args.directory is None:
        if args.version is None:
            parser.error("give a directory, a --version, or both")
        if pep440(args.version) is None:
            print(f"error: {check([], args.version)[0]}", file=sys.stderr)
            return 1
        return 0
    if not args.directory.is_dir():
        print(
            f"error: no wheels in {args.directory}: GitHub keeps a run's wheels for 7 days."
            " Dispatch publish-pypi.yml again to build them anew",
            file=sys.stderr,
        )
        return 1
    names = sorted(path.name for path in args.directory.iterdir())
    errors = check(names, args.version)
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    if not errors:
        print(f"wheels OK: {', '.join(names)}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
