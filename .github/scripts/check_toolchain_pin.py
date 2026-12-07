#!/usr/bin/env python3
"""Fail if the sites that hold the Rust version disagree.

The version is written in three kinds of place, each read by a different tool
and none derivable from another:

    rust-toolchain.toml   [toolchain] channel        what rustup installs locally
    Cargo.toml            [workspace.package]        what cargo refuses to build
                          rust-version               with (the MSRV)
    .github/workflows/*   dtolnay/rust-toolchain     what CI actually compiles on
    .github/actions/*/    `with: toolchain:` input
      action.y*ml         (or the @X ref, without one)

Without this check nothing compares them. The workflows pin
`dtolnay/rust-toolchain` by commit SHA and name the version in its
`toolchain:` input, which Dependabot does not read. `--set` moves every site,
and this check turns a PR red until all of them agree.

All sites must carry the identical `X.Y.Z` string. A two-part `rust-version`
("X.Y") satisfies cargo but is not the string the other sites carry, and
`stable` is the floating spelling the pin exists to refuse, so both fail here
rather than being normalised. Zero action refs is a failure too: a regex that
matches nothing must not report agreement.

The workflow text is read line by line with YAML comments stripped, so a
commented-out step is neither a site nor enough to satisfy the zero-refs
floor. A `with: toolchain:` input under a `dtolnay/rust-toolchain` step is
the version that step installs, whatever the `@ref` says, so it replaces the
ref as that site's value; an expression there (`${{ … }}`) cannot be read and
is refused rather than skipped. Out of scope: a `RUSTUP_TOOLCHAIN` env var,
which no workflow here sets. The release images copy prebuilt binaries, so
the Dockerfile names no `rust:` tag.

`--set X.Y.Z` is the only tool that writes the pin: it moves every site the
reader enumerates, plus the exact prose mentions of the old version in
PROSE_FILES, and then runs the same check, so a site the writer misses fails
the run. The check does not read the prose files.
`.github/workflows/toolchain-bump.yml` runs it for each new stable release.

Run: .github/scripts/check-toolchain-pin.sh [--set X.Y.Z]
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

if sys.version_info < (3, 11):  # tomllib, and the syntax used below
    sys.exit(f"error: python 3.11+ required, found {sys.version.split()[0]}")

import tomllib  # noqa: E402  (must follow the version guard)

SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
# Text, not YAML: the workflows are read with the standard library only. Each
# line has its comment stripped first, so `uses:` is matched only on a live
# step; the value may be bare or quoted.
ACTION_REF = re.compile(r"\buses:\s*['\"]?dtolnay/rust-toolchain@([^\s'\"]+)")
WITH_KEY = re.compile(r"^\s*with:\s*$")
TOOLCHAIN_INPUT = re.compile(r"^\s*toolchain:\s*['\"]?(.+?)['\"]?\s*$")
# A `#` at line start or after whitespace opens a YAML comment; one inside a
# value does not, and a `uses:` value never carries one.
COMMENT = re.compile(r"(^|\s)#.*$")


def indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def live_lines(text: str) -> list[str]:
    """The lines of a workflow file with YAML comments stripped.

    The reader and the writer both index steps by these lines, so they see the
    same steps. The indices match `text.splitlines(keepends=True)`.
    """
    return [COMMENT.sub("", line) for line in text.splitlines()]


def write_if_changed(path: Path, before: str, after: str) -> None:
    if after != before:
        path.write_text(after)


def action_steps(lines: list[str]) -> list[tuple[int, int | None, str]]:
    """Every `dtolnay/rust-toolchain` step in comment-stripped lines.

    Each is (uses line, toolchain-input line or None, version), 0-based. The
    version is the `with: toolchain:` input when the step has one — that is
    what the action installs — and the `@ref` otherwise.
    """
    steps: list[tuple[int, int | None, str]] = []
    for i, line in enumerate(lines):
        m = ACTION_REF.search(line)
        if not m:
            continue
        version = m.group(1)
        input_line: int | None = None
        # `uses:` sits at the step's key indent (`- uses:` puts it two past the
        # dash). Sibling keys share that indent; the next step's dash or an
        # outer key sits at less. A `with:` sibling's inputs sit deeper.
        key_indent = line.index("uses:")
        in_with = False
        for j in range(i + 1, len(lines)):
            follow = lines[j]
            if not follow.strip():
                continue
            ind = indent_of(follow)
            if ind < key_indent:
                break
            if ind == key_indent:
                in_with = bool(WITH_KEY.match(follow))
                continue
            if in_with:
                t = TOOLCHAIN_INPUT.match(follow)
                if t:
                    version = t.group(1).strip()
                    input_line = j
                    break
        steps.append((i, input_line, version))
    return steps


def action_sites(path: Path, label: str) -> list[tuple[str, str]]:
    """Every `dtolnay/rust-toolchain` step in one file, as (label:line, version)."""
    return [
        (f"{label}:{i + 1}", version)
        for i, _, version in action_steps(live_lines(path.read_text()))
    ]


def site_files(repo_root: Path) -> list[Path]:
    """Every file that can hold a `dtolnay/rust-toolchain` step."""
    # Both spellings: GitHub Actions reads `.yml` and `.yaml` alike, so a file
    # added under the other extension must not escape the scan. Composite
    # actions under .github/actions/ run steps too.
    github = repo_root / ".github"
    return sorted(
        list((github / "workflows").glob("*.yml"))
        + list((github / "workflows").glob("*.yaml"))
        + list(github.glob("actions/*/action.yml"))
        + list(github.glob("actions/*/action.yaml"))
    )


def collect_sites(repo_root: Path) -> tuple[list[tuple[str, str]], list[str]]:
    """Every (label, value) pair, plus the errors met while reading them."""
    sites: list[tuple[str, str]] = []
    errors: list[str] = []

    toolchain = tomllib.loads((repo_root / "rust-toolchain.toml").read_text())
    channel = toolchain.get("toolchain", {}).get("channel")
    if channel is None:
        errors.append("rust-toolchain.toml: no [toolchain] channel")
    else:
        sites.append(("rust-toolchain.toml", str(channel)))

    manifest = tomllib.loads((repo_root / "Cargo.toml").read_text())
    rust_version = manifest.get("workspace", {}).get("package", {}).get("rust-version")
    if rust_version is None:
        errors.append("Cargo.toml: no [workspace.package] rust-version")
    else:
        sites.append(("Cargo.toml", str(rust_version)))

    files = site_files(repo_root)
    refs = 0
    for path in files:
        found = action_sites(path, str(path.relative_to(repo_root)))
        refs += len(found)
        sites.extend(found)
    if refs == 0:
        errors.append(
            "no dtolnay/rust-toolchain@… step found under .github/workflows or "
            ".github/actions — this check inspected no CI site"
        )

    return sites, errors


def check(repo_root: Path) -> list[str]:
    sites, errors = collect_sites(repo_root)

    for label, value in sites:
        if "${{" in value:
            errors.append(
                f"{label}: `with: toolchain: {value}` is an expression this check cannot "
                "read — write the version literally"
            )
        elif not SEMVER.match(value):
            errors.append(f"{label}: {value!r} is not an exact X.Y.Z version")
    if errors:
        return errors

    values = {value for _, value in sites}
    if len(values) > 1:
        # The majority is the intended version; name every site that differs.
        # A pure tie is reported in full.
        counts = {v: sum(1 for _, s in sites if s == v) for v in values}
        top = max(counts.values())
        majority = sorted(v for v, c in counts.items() if c == top)
        if len(majority) == 1:
            odd = [(label, v) for label, v in sites if v != majority[0]]
            errors.append(
                f"Rust version drift: {len(sites) - len(odd)} site(s) say {majority[0]} but "
                + ", ".join(f"{label} says {v}" for label, v in odd)
            )
        else:
            errors.append(
                "Rust version drift: " + ", ".join(f"{label} says {v}" for label, v in sites)
            )
    return errors


# Docs that name the pinned version in prose. `--set` rewrites each exact
# mention of the old version in them.
PROSE_FILES = ("CONTRIBUTING.md", "CLAUDE.md")
TOML_HEADER = re.compile(r"^\s*\[([^\[\]]+)\]\s*(?:#.*)?$")


def set_toml_key(path: Path, section: str, key: str, new: str) -> None:
    """Rewrite the quoted value of `key` under `[section]`, if it is there.

    A key this line reader cannot find (missing, an inline table, a dotted key)
    is left as it is: the check that follows names it.
    """
    value = re.compile(rf"^(\s*{re.escape(key)}\s*=\s*)([\"'])[^\"']*\2")
    lines = path.read_text().splitlines(keepends=True)
    current = None
    for n, line in enumerate(lines):
        header = TOML_HEADER.match(line)
        if header:
            current = header.group(1).strip()
        elif current == section and value.match(line):
            lines[n] = value.sub(lambda m: f"{m.group(1)}{m.group(2)}{new}{m.group(2)}", line)
            path.write_text("".join(lines))
            return


def set_pin(repo_root: Path, new: str) -> tuple[list[str], list[str]]:
    """Write `new` to every site `collect_sites` reads, and to PROSE_FILES.

    Returns (errors, warnings); on an error nothing is written. The writer
    walks the same workflow files and steps as the reader. A step's
    `with: toolchain:` input is rewritten when it has one, and its `@ref`
    otherwise. In a step, a value that is not `X.Y.Z` is left as it is, and
    the check that runs next names it: an expression, which this writer cannot
    resolve; a ref that names the action's code (a SHA or a branch); a
    floating input such as `stable`. In the TOML files `set_toml_key` replaces
    whatever quoted value it finds, `stable` included; a key it cannot find is
    left for the check to name. In PROSE_FILES each exact
    occurrence of the old channel becomes `new`; when the old channel is not
    `X.Y.Z` there is nothing exact to find, and a warning says so.
    """
    if not SEMVER.fullmatch(new):
        return [f"--set {new!r} is not an exact X.Y.Z version"], []

    toolchain_file = repo_root / "rust-toolchain.toml"
    old = tomllib.loads(toolchain_file.read_text()).get("toolchain", {}).get("channel")
    set_toml_key(toolchain_file, "toolchain", "channel", new)
    set_toml_key(repo_root / "Cargo.toml", "workspace.package", "rust-version", new)

    for path in site_files(repo_root):
        original = path.read_text()
        raw = original.splitlines(keepends=True)
        for uses_line, input_line, version in action_steps(live_lines(original)):
            if not SEMVER.fullmatch(version):
                continue
            if input_line is not None:
                target, pattern = input_line, r"(\btoolchain:\s*['\"]?)" + re.escape(version)
            else:
                target, pattern = uses_line, r"(dtolnay/rust-toolchain@)" + re.escape(version)
            raw[target] = re.sub(pattern, lambda m: m.group(1) + new, raw[target], count=1)
        write_if_changed(path, original, "".join(raw))

    if not (isinstance(old, str) and SEMVER.fullmatch(old)):
        return [], [
            f"rust-toolchain.toml channel {old!r} is not X.Y.Z, so no prose mention of it "
            f"was updated in {', '.join(PROSE_FILES)}"
        ]
    # Bounded so that `1.99.1` does not match inside `1.99.10` or `21.99.1`.
    exact = re.compile(rf"(?<![\w.]){re.escape(old)}(?!\w|\.\d)")
    for name in PROSE_FILES:
        path = repo_root / name
        if not path.exists():
            continue
        text = path.read_text()
        write_if_changed(path, text, exact.sub(new, text))
    return [], []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Check that every Rust toolchain pin site agrees; with --set, move them first."
    )
    parser.add_argument(
        "--set",
        metavar="X.Y.Z",
        dest="new_version",
        help="write X.Y.Z to every pin site (and PROSE_FILES), then run the check",
    )
    args = parser.parse_args(argv)
    repo_root = Path(
        subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout.strip()
    )
    if args.new_version is not None:
        errors, warnings = set_pin(repo_root, args.new_version)
        for w in warnings:
            print(f"warning: {w}", file=sys.stderr)
        if errors:
            for e in errors:
                print(f"error: {e}", file=sys.stderr)
            return 1
    errors = check(repo_root)
    if errors:
        print("error: the Rust toolchain pin is inconsistent:\n", file=sys.stderr)
        for e in errors:
            print(f"  {e}", file=sys.stderr)
        print(
            "\nrust-toolchain.toml, Cargo.toml's rust-version and the `toolchain:` input of\n"
            "every dtolnay/rust-toolchain step under .github/ must carry the same X.Y.Z.\n"
            "Move them together in one change (see CONTRIBUTING.md § Rust Toolchain).",
            file=sys.stderr,
        )
        return 1
    sites, _ = collect_sites(repo_root)
    print(f"toolchain pin OK ({sites[0][1]} at {len(sites)} sites)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
