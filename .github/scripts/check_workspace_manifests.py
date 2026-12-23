#!/usr/bin/env python3
"""Fail if a workspace member opts out of what the workspace decided.

`[workspace.package]` holds one version, one edition, one licence and one MSRV
for every crate, and `[workspace.lints]` holds the lint table the anti-panic
policy depends on. Both reach a member only when that member asks for them,
and a member that does not ask gets no warning: a crate restating
`version = "0.1.0"` compiles green and is simply not the version that shipped,
and a crate without `[lints] workspace = true` compiles green under default
lint levels. release.yml's tag-vs-manifest check catches the first only after
the tag exists; without this check nothing catches the second.

Per member:

* `version`, `edition`, `license`, `rust-version` are `{ workspace = true }`.
* `[lints] workspace = true` is present. A member in DENIES_UNSAFE carries a
  table of its own instead, which is the workspace's with `unsafe_code = "deny"`
  in place of `"forbid"`, and nothing in its `src/` names `unsafe_code`.
* A publishable member (no `publish = false`) also inherits `repository`,
  `homepage`, `keywords`, `categories`, and carries its own `description` and
  `readme` — the crates.io landing page is per crate, so those two are never
  inherited (the root manifest says why beside `[workspace.package]`).
* A dependency on a sibling member is `{ workspace = true }`, so the alias
  below carries the version. A `path` + `version` written in the member
  packages fine and then requires a sibling version that was never released.
  A crate's dev-dependency on itself (`path = "."`, to turn a feature on for
  its own integration tests) is the one exception: it is not a sibling.
* The crates the Python and Node.js SDKs are built from give the package no
  version of its own, so each registry gets the workspace's: PYTHON_SDK's
  `pyproject.toml` leaves it to maturin, and NODE_SDK's `package.json` says
  0.0.0, which `pack.mjs` replaces.

Across the workspace:

* Every internal `[workspace.dependencies]` alias (a `path` into a member)
  resolves to a member and carries `version` equal to `[workspace.package]
  version` — except an alias to a `publish = false` member, which carries no
  `version` at all: cargo strips a dev-dependency from the published manifest
  only when it has no version requirement, and with one `cargo publish` would
  look for the unpublished crate on crates.io. `cargo release` keeps the
  versioned ones in step (`dependent-version =
  "upgrade"`); a hand edit does not.
* A member some other member depends on has an alias; a member nothing depends
  on has none — an unread alias is one more version to forget on release.
* Every `crates/*/Cargo.toml` on disk is listed in `members`. The list is
  explicit rather than a glob, so a new crate directory is otherwise invisible
  to every workspace command until someone notices.

Run: .github/scripts/check-workspace-manifests.sh
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

if sys.version_info < (3, 11):  # tomllib, and the syntax used below
    sys.exit(f"error: python 3.11+ required, found {sys.version.split()[0]}")

import tomllib  # noqa: E402  (must follow the version guard)

INHERITED_ALWAYS = ("version", "edition", "license", "rust-version")
INHERITED_IF_PUBLISHABLE = ("repository", "homepage", "keywords", "categories")
LOCAL_IF_PUBLISHABLE = ("description", "readme")
# The members whose macros expand to `#[allow(unsafe_code)]`, which `forbid`
# rejects even from a macro: `#[napi]` does, through the `ctor` crate. Under
# `deny` an `unsafe` written by hand is still an error, as long as the source
# does not allow it. Cargo has no way to override one lint of an inherited
# table, so such a member copies the table.
DENIES_UNSAFE = frozenset({"decdn-napi"})
PYTHON_SDK = "decdn-ffi"
NODE_SDK = "decdn-napi"
DEP_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")


def workspace_members(repo_root: Path, manifest: dict) -> list[Path]:
    """Every member directory, from the root manifest.

    Read from `members` rather than globbed as `crates/*`: a member added
    outside `crates/` is exactly the case a hardcoded glob would skip.
    """
    members: list[Path] = []
    for pattern in manifest.get("workspace", {}).get("members", []):
        if any(ch in pattern for ch in "*?["):
            members.extend(sorted(p for p in repo_root.glob(pattern) if p.is_dir()))
        else:
            members.append(repo_root / pattern)
    return members


def inherits(table: dict, key: str) -> bool:
    return table.get(key) == {"workspace": True}


def check_denies_unsafe(crate_root: Path, rel: Path, lints: dict, workspace_lints: dict) -> list[str]:
    """What is wrong with the lints of `crate_root`, a member in DENIES_UNSAFE."""
    errors: list[str] = []
    rust = {**workspace_lints.get("rust", {}), "unsafe_code": "deny"}
    if lints != {**workspace_lints, "rust": rust}:
        errors.append(
            f'{rel}: its lint tables must be those of [workspace.lints] with `unsafe_code = "deny"` '
            "in [lints.rust], and differ in nothing else"
        )
    for source in sorted((crate_root / "src").rglob("*.rs")):
        if "unsafe_code" in source.read_text():
            errors.append(
                f"{rel.parent / source.relative_to(crate_root)}: names `unsafe_code` — this crate "
                "denies it only for the sake of its macros, and allows no `unsafe` of its own"
            )
    return errors


def check_python_sdk(crate_root: Path, rel: Path) -> list[str]:
    """What is wrong with where the Python SDK gets its version."""
    path = crate_root / "pyproject.toml"
    project = tomllib.loads(path.read_text()).get("project", {}) if path.is_file() else {}
    if "version" not in project and "version" in project.get("dynamic", []):
        return []
    return [
        f'{rel.parent / path.name}: [project] must say `dynamic = ["version"]` and no `version` '
        "— the Python SDK ships at the workspace version"
    ]


def check_node_sdk(crate_root: Path, rel: Path) -> list[str]:
    """What is wrong with where the Node.js SDK gets its version."""
    path = crate_root / "package.json"
    if path.is_file() and json.loads(path.read_text()).get("version") == "0.0.0":
        return []
    return [
        f'{rel.parent / path.name}: `version` must be "0.0.0", which the build replaces — the '
        "Node.js SDK ships at the workspace version"
    ]


def check(repo_root: Path) -> list[str]:
    errors: list[str] = []
    root = tomllib.loads((repo_root / "Cargo.toml").read_text())
    workspace = root.get("workspace", {})
    ws_version = workspace.get("package", {}).get("version")
    members = workspace_members(repo_root, root)

    if not members:
        return ["Cargo.toml: [workspace] members is empty — this check inspected nothing"]
    if ws_version is None:
        errors.append("Cargo.toml: [workspace.package] version is missing")

    # --- per-member shape --------------------------------------------------
    name_by_dir: dict[Path, str] = {}
    depended_upon: set[str] = set()
    unpublished: set[str] = set()
    internal_deps: list[tuple[Path, str, object]] = []
    for crate_root in members:
        rel = crate_root.relative_to(repo_root) / "Cargo.toml"
        manifest_path = crate_root / "Cargo.toml"
        if not manifest_path.is_file():
            errors.append(f"{rel}: workspace member has no Cargo.toml")
            continue
        manifest = tomllib.loads(manifest_path.read_text())
        package = manifest.get("package", {})
        name = package.get("name", str(rel))
        name_by_dir[crate_root.resolve()] = name
        # `publish = false` and `publish = []` both mean "never published";
        # cargo metadata renders both as `[]`, which crates_to_publish.py reads.
        if package.get("publish") is False or package.get("publish") == []:
            unpublished.add(name)

        for key in INHERITED_ALWAYS:
            if not inherits(package, key):
                errors.append(
                    f"{rel}: `{key}` must be `{key}.workspace = true` — a member that "
                    "restates it compiles green and ships its own value"
                )
        lints = manifest.get("lints", {})
        if name in DENIES_UNSAFE:
            errors.extend(
                check_denies_unsafe(crate_root, rel, lints, workspace.get("lints", {}))
            )
        elif lints.get("workspace") is not True:
            errors.append(
                f"{rel}: missing `[lints] workspace = true` — the workspace lint table "
                "(anti-panic, cast safety, print lints) does not reach this crate"
            )
        if name not in unpublished:
            for key in INHERITED_IF_PUBLISHABLE:
                if not inherits(package, key):
                    errors.append(f"{rel}: publishable crate must set `{key}.workspace = true`")
            for key in LOCAL_IF_PUBLISHABLE:
                if not isinstance(package.get(key), str):
                    errors.append(
                        f"{rel}: publishable crate must carry its own `{key}` — the "
                        "crates.io landing page is per crate, never inherited"
                    )

        if name == PYTHON_SDK:
            errors.extend(check_python_sdk(crate_root, rel))
        if name == NODE_SDK:
            errors.extend(check_node_sdk(crate_root, rel))

        dep_tables = [(table, manifest.get(table, {})) for table in DEP_TABLES]
        for target in manifest.get("target", {}).values():
            dep_tables.extend((table, target.get(table, {})) for table in DEP_TABLES)
        for table, deps in dep_tables:
            depended_upon.update(deps.keys())
            internal_deps.extend(
                (rel, dep, spec, table) for dep, spec in deps.items() if dep != name
            )

    member_names = set(name_by_dir.values())
    unpublished_rels = {
        d.relative_to(repo_root.resolve()) / "Cargo.toml"
        for d, n in name_by_dir.items()
        if n in unpublished
    }

    def rel_is_publishable(rel: Path) -> bool:
        return rel not in unpublished_rels

    for rel, dep, spec, table in internal_deps:
        if dep in member_names and not (isinstance(spec, dict) and spec.get("workspace") is True):
            errors.append(
                f"{rel}: internal dependency {dep} must be `{{ workspace = true }}` — the "
                "[workspace.dependencies] alias carries the version; a path + version "
                "written here packages fine and then requires a sibling version that was "
                "never released"
            )
        if dep in unpublished and table != "dev-dependencies" and rel_is_publishable(rel):
            # Only a dev-dependency is stripped from the published manifest; any
            # other edge into an unpublished member makes `cargo publish` fail on
            # the release machine, after the tag exists.
            errors.append(
                f"{rel}: [{table}] names {dep}, which is `publish = false` — only a "
                "dev-dependency may reach an unpublished member"
            )

    # --- internal aliases --------------------------------------------------
    aliases: dict[str, dict] = {}
    for name, spec in workspace.get("dependencies", {}).items():
        if isinstance(spec, dict) and "path" in spec:
            target = (repo_root / spec["path"]).resolve()
            if target in name_by_dir:
                aliases[name] = spec
            else:
                errors.append(
                    f"Cargo.toml: [workspace.dependencies] {name} has path = {spec['path']!r}, "
                    "which is not a workspace member"
                )

    for name, spec in sorted(aliases.items()):
        version = spec.get("version")
        if name in unpublished:
            if version is not None:
                errors.append(
                    f"Cargo.toml: [workspace.dependencies] {name} is `publish = false` but "
                    f"its alias says version = {version!r} — a dev-dependency with a version "
                    "stays in the published manifest and `cargo publish` then looks for "
                    f"{name} on crates.io; drop the `version`"
                )
        elif version != ws_version:
            errors.append(
                f"Cargo.toml: [workspace.dependencies] {name} says version = {version!r} "
                f"but [workspace.package] version is {ws_version!r} — cargo release "
                "moves both; a hand edit must too"
            )
        if name not in depended_upon:
            errors.append(
                f"Cargo.toml: [workspace.dependencies] {name} exists but nothing depends on "
                "it — remove the alias until a member does (see the note beside the "
                "internal entries in Cargo.toml)"
            )
    for name in sorted(member_names & depended_upon):
        if name not in aliases:
            errors.append(
                f"Cargo.toml: {name} is depended on by another member but has no "
                "[workspace.dependencies] alias — add one with `path` and `version` (no "
                "`version` for a `publish = false` member) so the published manifest resolves"
            )

    # --- directories not in members ----------------------------------------
    listed = set(name_by_dir)
    for manifest_path in sorted((repo_root / "crates").glob("*/Cargo.toml")):
        if manifest_path.parent.resolve() not in listed:
            errors.append(
                f"{manifest_path.parent.relative_to(repo_root)}: has a Cargo.toml but is not "
                "in [workspace] members"
            )

    return errors


def main() -> int:
    repo_root = Path(
        subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout.strip()
    )
    errors = check(repo_root)
    if errors:
        print("error: workspace manifests drift from the workspace's decisions:\n", file=sys.stderr)
        for e in errors:
            print(f"  {e}", file=sys.stderr)
        print(
            "\nEvery member inherits version/edition/license/rust-version and the lint\n"
            "table from the root Cargo.toml; publishable crates also inherit the\n"
            "registry metadata. See .github/scripts/check_workspace_manifests.py.",
            file=sys.stderr,
        )
        return 1
    root = tomllib.loads((repo_root / "Cargo.toml").read_text())
    n = len(workspace_members(repo_root, root))
    print(f"workspace manifests OK ({n} members inherit the workspace)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
