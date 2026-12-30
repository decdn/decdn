#!/usr/bin/env python3
"""Fail if a workflow widens its token or floats an action, image or tool it checks.

Every step under .github/workflows runs with its job's `GITHUB_TOKEN`, so an
action fetched from a moved tag, a tool installed at whatever version is
newest, or a token left in `.git/config` for a later step to read, hands that
token to code nobody reviewed. In `release.yml` that token can push an image
tag (`packages: write`) or replace release assets (`contents: write`); in
`ci.yml` it writes PR comments and code-quality results.
Seven rules keep every token narrow, the code fixed and a published build its own:

1. Every remote `uses:` names a full 40-hex commit SHA. A tag or branch can be
   moved to other code; a SHA cannot. A `docker://` ref names an
   `@sha256:` digest for the same reason. A local `./…` action is checked
   in, and its own `action.yml` is held to rules 1, 2, 5, 6 and 7. A local
   reusable workflow is held to every rule, as any workflow is.
2. Every `actions/checkout` step sets `persist-credentials: false` under its
   `with:`, so no later step finds the token in the checkout's git config.
3. The workflow-level `permissions:` exists and grants no `write`, so a job
   that names no permissions of its own can only read.
4. Every workflow has a WRITE_JOBS row, so a new one declares what it may
   write. Each job's write grants are exactly its row in WRITE_JOBS, and a job that
   holds `contents: write` uses no action but GitHub's own `actions/*`. The
   table is exact in both directions, so a grant that is dropped from the
   workflow leaves a stale row that fails here until the table moves too.
5. An action that runs an image names it by `@sha256:` digest through the
   input in IMAGE_INPUTS, since a SHA-pinned action still pulls a floating
   image by default. A job `container:` or `services:` key is an error:
   this check does not read those images.
6. A `taiki-e/install-action` step names every tool as `name@X.Y.Z`, sets
   `fallback: none` and leaves `checksum` unset or `true`. install-action
   checks the sha256 of a version its manifest lists; for any other it falls
   back to cargo-binstall, which installs unchecked, and `checksum: false`
   turns the check off.
7. A workflow in CACHE_FREE, and every local action it uses, restores no
   cache: another run writes a cache, and these workflows build what users
   install. No action whose name contains `cache` runs there, no action sets
   one of CACHE_INPUTS, and each action in CACHES_BY_DEFAULT turns its cache off.

Out of scope: `run:` steps, which this check does not read, and where a SHA
comes from. Rule 1 proves a ref cannot move, not that the commit belongs to
the named repository or matches its `# vX.Y.Z` comment. Rule 5 reads only
the IMAGE_INPUTS actions' inputs and the job keys named above, rule 6 only
install-action, and rule 7 only the names and inputs it lists: an action that
caches by default and is not in CACHES_BY_DEFAULT passes. A SHA-pinned action that installs code of its own can
still float it. For example, crytic/slither-action builds `FROM python:3.10`
and installs the newest slither, astral-sh/setup-uv with no `version`
installs the newest uv, cargo-semver-checks-action installs the `stable`
toolchain and the newest cargo-semver-checks, and a setup-node or
setup-python version such as `'24'` takes the newest patch. Each runs under
a read-only token. One does not: pypa/gh-action-pypi-publish runs the GHCR image
tagged with its own commit SHA, has no input for a digest, and holds
`id-token: write` in publish-pypi.yml.

Text, not YAML: the files are read with the standard library only, line by
line with comments stripped, so a commented-out step is not a site. The shapes
a workflow here is written in are read, and the near misses this reader knows
of — a `permissions:` value it cannot read, a line under `jobs:` that is not a
job, a `uses` key it cannot read, and a checkout, install-action or
IMAGE_INPUTS step with no dash — are errors, not skips.
A workflow with no `uses:` at all is an error too, so a pattern that matches
nothing cannot report a pass. The check catches drift, not a hostile author:
YAML that hides a key from a text reader (an escaped or explicit `?` key, an
expression such as `${{ 'checksum' }}` as an input name, an alias pulled in
from another job) can pass it, and whoever can write that can
as easily delete the step that runs this check. Review of `.github/` is the
boundary against that.

Run: .github/scripts/check-workflow-hardening.sh
"""

from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path

if sys.version_info < (3, 11):  # the floor every guard under .github/scripts sets
    sys.exit(f"error: python 3.11+ required, found {sys.version.split()[0]}")

# Every workflow, mapped to the jobs allowed a write grant and the scopes each
# may write. `{}` is a workflow in which no job writes.
WRITE_JOBS: dict[str, dict[str, set[str]]] = {
    ".github/workflows/addons.yml": {},
    ".github/workflows/ci.yml": {
        "test": {"code-quality"},
        "solidity-build-test": {"pull-requests"},
        "solidity-coverage": {"code-quality"},
    },
    ".github/workflows/codeql.yml": {"analyze": {"security-events"}},
    ".github/workflows/publish-crates.yml": {"publish": {"id-token"}},
    ".github/workflows/publish-npm.yml": {"publish": {"id-token"}},
    ".github/workflows/publish-pypi.yml": {"publish": {"id-token"}},
    ".github/workflows/release.yml": {
        "draft": {"contents"},
        "upload-assets": {"contents"},
        "attach": {"contents"},
        "docker": {"packages"},
    },
    ".github/workflows/sdk-contract.yml": {},
    ".github/workflows/security.yml": {},
    ".github/workflows/semver.yml": {},
    ".github/workflows/toolchain-bump.yml": {},
    ".github/workflows/wheels.yml": {},
}
# The workflows that build or upload what a release publishes.
CACHE_FREE: set[str] = {
    ".github/workflows/addons.yml",
    ".github/workflows/publish-crates.yml",
    ".github/workflows/publish-npm.yml",
    ".github/workflows/publish-pypi.yml",
    ".github/workflows/release.yml",
    ".github/workflows/wheels.yml",
}
# The inputs that turn an action's cache on.
CACHE_INPUTS = ("cache", "cache-from", "cache-to")
# Each action that caches unless told not to, mapped to the input that must be
# `false`.
CACHES_BY_DEFAULT: dict[str, str] = {
    "actions/setup-node": "package-manager-cache",
    "astral-sh/setup-uv": "enable-cache",
    "docker/setup-buildx-action": "cache-binary",
    "docker/setup-qemu-action": "cache-image",
}
INSTALL_ACTION = "taiki-e/install-action"
PINNED_TOOL = re.compile(r"^[A-Za-z0-9_.-]+@\d+\.\d+\.\d+$")

# A `#` at line start or after whitespace opens a YAML comment. The pattern
# also cuts ` #…` out of quoted strings and `run:` text; that is harmless here
# because no key or value this check reads carries a `#`.
COMMENT = re.compile(r"(^|\s)#.*$")
# A `uses` key, bare or quoted, with or without a space before the colon, on
# a step's dash line or on its own line.
USES = re.compile(r"""^\s*(?:-\s+)?(['"]?)uses\1\s*:\s*['"]?([^\s'"]+)""")
# Anything that looks like a `uses` key; a line that matches this but not USES
# is a shape this reader does not parse.
USES_LIKE = re.compile(r"""\buses['"]?\s*:""")
SHA_PINNED = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[^@\s]+)?@[0-9a-f]{40}$")
DIGEST_PINNED = re.compile(r"^docker://[^@\s]+@sha256:[0-9a-f]{64}$")
# Each action that runs an image, mapped to the `with:` input that names it
# and the pattern that input must match.
IMAGE_INPUTS: dict[str, tuple[str, re.Pattern[str]]] = {
    "docker/setup-qemu-action": ("image", re.compile(r"^\S+@sha256:[0-9a-f]{64}$")),
    "docker/setup-buildx-action": (
        "driver-opts",
        re.compile(r"(?:^|[\s,])image=\S+@sha256:[0-9a-f]{64}(?:$|[\s,])"),
    ),
}
# A mapping key at the start of a line's content, bare or quoted.
KEY = re.compile(r"""^(['"]?)([A-Za-z_][A-Za-z0-9_-]*)\1\s*:(.*)$""")
GRANT = re.compile(r"""^(['"]?)([a-z-]+)\1\s*:\s*['"]?([a-z-]+)['"]?\s*$""")


def indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def key_of(line: str) -> tuple[int, str, str] | None:
    """(column, key, rest) of the mapping key a line opens, past any `- `."""
    col = indent_of(line)
    body = line[col:]
    dash = re.match(r"-\s+", body)
    if dash:
        col += dash.end()
        body = body[dash.end() :]
    m = KEY.match(body)
    return (col, m.group(2), m.group(3)) if m else None


def find_key(
    lines: list[str], rows: Iterable[int], col: int, name: str
) -> tuple[int, str] | None:
    """(line, rest) of the first `name:` key in `rows` that opens its line at
    column `col`, with no dash before it."""
    for n in rows:
        found = key_of(lines[n])
        if found and found[0] == col and indent_of(lines[n]) == col and found[1] == name:
            return n, found[2]
    return None


def stripped_lines(path: Path) -> list[str]:
    return [COMMENT.sub("", raw).rstrip() for raw in path.read_text().splitlines()]


def outdented(line: str, col: int) -> bool:
    """Whether a non-blank line starts left of column `col`."""
    return bool(line.strip()) and indent_of(line) < col


def step_block(lines: list[str], i: int) -> tuple[int, list[str]] | None:
    """(key column, lines) of the step whose `uses` sits on line `i`.

    The step's keys share one column, the one `uses` sits at. The step opens
    at the nearest line at or above `i` that is less indented and starts with
    a dash, which may come before `uses`, and ends at the next line that is
    less indented than the keys. None when no dash line opens it.
    """
    found = key_of(lines[i])
    if found is None:
        return None
    key = found[0]
    start = next((n for n in range(i, -1, -1) if outdented(lines[n], key)), None)
    if start is None or not lines[start].lstrip().startswith("-"):
        return None
    end = next((n for n in range(i + 1, len(lines)) if outdented(lines[n], key)), len(lines))
    return key, lines[start:end]


def with_input(key: int, block: list[str], name: str) -> str | None:
    """The value of input `name` under the step's `with:` mapping, unquoted.

    A `|` or `>` block scalar is read as its lines joined by newlines, and a
    plain or quoted scalar wrapped onto deeper lines as those lines joined by
    spaces. A quoted value whose closing quote this reader does not find is
    returned with its opening quote, which matches no expected value. None
    when the step sets no such input.
    """
    in_with = False
    child: int | None = None
    for n, line in enumerate(block):
        if not line.strip():
            continue
        found = key_of(line)
        if found and found[0] == key:
            in_with = found[1] == "with" and not found[2].strip()
            child = None
            continue
        if not in_with or found is None:
            continue
        if child is None:
            child = found[0]
        # The runner matches input names without regard to case.
        if found[0] != child or found[1].lower() != name:
            continue
        value = found[2].strip()
        if value[:1] not in ("|", ">"):
            # A plain or quoted scalar continues on every deeper line, which
            # YAML folds into the value with a space.
            parts = [value]
            for follow in block[n + 1 :]:
                if not follow.strip():
                    continue
                if indent_of(follow) <= child:
                    break
                parts.append(follow.strip())
            folded = " ".join(parts).strip()
            # A quote this reader did not see close keeps its quote mark, so
            # every comparison against an expected value fails.
            if len(folded) >= 2 and folded[0] in "'\"" and folded[-1] == folded[0]:
                return folded[1:-1]
            return folded
        rest = []
        for follow in block[n + 1 :]:
            if follow.strip() and indent_of(follow) <= child:
                break
            rest.append(follow.strip())
        return "\n".join(rest).strip()
    return None


def uses_sites(lines: list[str]) -> tuple[list[tuple[int, str]], list[int]]:
    """Every live `uses` as (0-based line, ref), plus the lines that look like
    a `uses` key in a shape USES does not read."""
    sites: list[tuple[int, str]] = []
    unread: list[int] = []
    for i, line in enumerate(lines):
        m = USES.match(line)
        if m:
            sites.append((i, m.group(2)))
        elif USES_LIKE.search(line):
            unread.append(i)
    return sites, unread


def check_actions(lines: list[str], label: str) -> tuple[list[str], list[str], int]:
    """Rules 1, 2, 5 (action inputs) and 6 over one file: (errors, local action
    paths, `uses` count)."""
    errors: list[str] = []
    local: list[str] = []
    sites, unread = uses_sites(lines)
    for i in unread:
        errors.append(f"{label}:{i + 1}: a `uses` key this check cannot read; write `uses: <ref>`")
    for i, ref in sites:
        where = f"{label}:{i + 1}"
        if ref.startswith("./"):
            local.append(ref[2:].rstrip("/"))
            continue
        if ref.startswith("docker://"):
            if not DIGEST_PINNED.match(ref):
                errors.append(f"{where}: `{ref}` is not pinned by @sha256: digest")
            continue
        if not SHA_PINNED.match(ref):
            errors.append(
                f"{where}: `{ref}` is not pinned by a 40-hex commit SHA "
                "(write `owner/repo@<sha> # vX.Y.Z`)"
            )
        action = ref.split("@", 1)[0].lower()
        if action not in ("actions/checkout", INSTALL_ACTION) and action not in IMAGE_INPUTS:
            continue
        step = step_block(lines, i)
        if step is None:
            errors.append(f"{where}: cannot find the step this `uses` belongs to")
        elif action == "actions/checkout":
            if with_input(*step, "persist-credentials") != "false":
                errors.append(
                    f"{where}: actions/checkout does not set `persist-credentials: false` "
                    "under `with:`"
                )
        elif action == INSTALL_ACTION:
            tools = re.split(r"[\s,]+", with_input(*step, "tool") or "")
            floating = [t for t in tools if t and not PINNED_TOOL.match(t)]
            if floating or not any(tools):
                errors.append(
                    f"{where}: install-action tool {', '.join(floating) or '(none)'} is not "
                    "pinned as `name@X.Y.Z`"
                )
            if with_input(*step, "fallback") != "none":
                errors.append(
                    f"{where}: install-action does not set `fallback: none`, so a version "
                    "its manifest lacks installs unchecked"
                )
            checksum = with_input(*step, "checksum")
            if checksum not in (None, "true"):
                errors.append(
                    f"{where}: install-action sets `checksum: {checksum}`, which skips the "
                    "sha256 check of the download"
                )
        else:
            name, pinned = IMAGE_INPUTS[action]
            if not pinned.search(with_input(*step, name) or ""):
                errors.append(
                    f"{where}: {action} runs the image its `{name}` input names, and that "
                    "image is not pinned by @sha256: digest"
                )
    return errors, local, len(sites)


def check_caches(lines: list[str], label: str) -> tuple[list[str], list[str]]:
    """Rule 7 over one file: (errors, local action paths)."""
    errors: list[str] = []
    local: list[str] = []
    for i, ref in uses_sites(lines)[0]:
        if ref.startswith("./"):
            local.append(ref[2:].rstrip("/"))
            continue
        where = f"{label}:{i + 1}"
        action = ref.split("@", 1)[0]
        if "cache" in action.lower():
            errors.append(f"{where}: `{action}` restores a cache, and this file must restore none")
            continue
        step = step_block(lines, i)
        if step is None:
            errors.append(f"{where}: cannot find the step this `uses` belongs to")
            continue
        for name in CACHE_INPUTS:
            value = with_input(*step, name)
            if value not in (None, "false"):
                errors.append(
                    f"{where}: {action} sets `{name}: {value}`, and this file must restore no cache"
                )
        off = CACHES_BY_DEFAULT.get(action.lower())
        if off and with_input(*step, off) != "false":
            errors.append(
                f"{where}: {action} does not set `{off}: false`, and this file must "
                "restore no cache"
            )
    return errors, local


def block_grants(
    lines: list[str], i: int, inline: str, key_indent: int
) -> dict[str, str] | None:
    """The scopes a `permissions:` key on line `i` grants, as {scope: level}.

    `inline` is the text after the colon. `read-all`/`write-all` map to the
    pseudo-scope `*`, `{}` grants nothing, and a flow mapping such as
    `{ contents: write }` is read pair by pair. None for any other inline value
    (an alias, say) or block line, which this check cannot read.
    """
    inline = inline.strip()
    unquoted = inline.strip("'\"")
    if unquoted in ("read-all", "write-all"):
        return {"*": unquoted.removesuffix("-all")}
    if inline.startswith("{") and inline.endswith("}"):
        pairs = [p.strip() for p in inline[1:-1].split(",")]
    elif inline:
        return None
    else:
        pairs = []
        for line in lines[i + 1 :]:
            if not line.strip():
                continue
            if indent_of(line) <= key_indent:
                break
            pairs.append(line.strip())
    grants: dict[str, str] = {}
    for pair in filter(None, pairs):
        m = GRANT.match(pair)
        if not m:
            return None
        grants[m.group(2)] = m.group(3)
    return grants


def jobs_of(lines: list[str]) -> tuple[dict[str, tuple[int, int]], list[str]]:
    """Each job's name mapped to its [start, end) line range, plus errors.

    A job key sits at the indent of the first line under `jobs:`, whatever
    that indent is. Any other line at that indent is an error, so a job this
    reader cannot name is never folded into its neighbour.
    """
    jobs: dict[str, tuple[int, int]] = {}
    errors: list[str] = []
    found = find_key(lines, range(len(lines)), 0, "jobs")
    if found is None:
        return jobs, ["no top-level `jobs:`"]
    top = found[0]
    end = next((n for n in range(top + 1, len(lines))
                if lines[n].strip() and indent_of(lines[n]) == 0), len(lines))
    body = [n for n in range(top + 1, end) if lines[n].strip()]
    if not body:
        return jobs, ["`jobs:` holds no job"]
    job_indent = indent_of(lines[body[0]])
    current: str | None = None
    start = top
    for n in body:
        line = lines[n]
        if indent_of(line) > job_indent:
            continue
        found = key_of(line)
        # A dash pushes the key column past the indent: a list item is not a job.
        if found is None or found[0] != job_indent or found[2].strip():
            errors.append(f"line {n + 1}: `{line.strip()}` is not a job key")
            continue
        if current is not None:
            jobs[current] = (start, n)
        current, start = found[1], n
    if current is not None:
        jobs[current] = (start, end)
    return jobs, errors


def job_key(lines: list[str], start: int, end: int, name: str) -> tuple[int, str] | None:
    """(line, inline value) of the job's own `name:` key, if it has one."""
    body = [n for n in range(start + 1, end) if lines[n].strip()]
    if not body:
        return None
    return find_key(lines, body, indent_of(lines[body[0]]), name)


def check_permissions(lines: list[str], label: str, allowed: dict[str, set[str]]) -> list[str]:
    """Rules 3 and 4, and rule 5's job images, over one workflow."""
    errors: list[str] = []
    unreadable = (
        "a `permissions:` value this check cannot read; write the grants as a "
        "block or a `{ scope: level }` mapping"
    )

    top = find_key(lines, range(len(lines)), 0, "permissions")
    if top is None:
        errors.append(
            f"{label}: no workflow-level `permissions:` block, so a job that names "
            "none gets the repository's default token (write `permissions: contents: read`)"
        )
    else:
        grants = block_grants(lines, top[0], top[1], 0)
        if grants is None:
            errors.append(f"{label}:{top[0] + 1}: {unreadable}")
        else:
            writes = sorted(s for s, level in grants.items() if level == "write")
            if writes:
                errors.append(
                    f"{label}:{top[0] + 1}: the workflow-level `permissions:` grants write on "
                    f"{', '.join(writes)}; grant it on the job that needs it"
                )

    jobs, job_errors = jobs_of(lines)
    errors += [f"{label}: {e}" for e in job_errors]
    for job, (start, end) in jobs.items():
        for key in ("container", "services"):
            found = job_key(lines, start, end, key)
            if found is not None:
                errors.append(
                    f"{label}:{found[0] + 1}: job `{job}` sets `{key}:`, whose images this "
                    "check does not read; run the image from a digest-pinned step instead"
                )
        granted: set[str] = set()
        found = job_key(lines, start, end, "permissions")
        if found is not None:
            n, inline = found
            grants = block_grants(lines, n, inline, indent_of(lines[n]))
            if grants is None:
                errors.append(f"{label}:{n + 1}: {unreadable}")
                continue
            granted = {s for s, level in grants.items() if level == "write"}
        want = allowed.get(job, set())
        if granted != want:
            errors.append(
                f"{label}: job `{job}` grants write on {sorted(granted) or 'nothing'}, but "
                f"WRITE_JOBS in check_workflow_hardening.py allows {sorted(want) or 'nothing'}"
            )
        if "contents" in granted or "*" in granted:
            sites, _ = uses_sites(lines[start:end])
            for i, ref in sites:
                if not ref.lower().startswith("actions/"):
                    errors.append(
                        f"{label}:{start + i + 1}: job `{job}` holds `contents: write` and "
                        f"runs `{ref}`; such a job uses no action but GitHub's own actions/*"
                    )
    for job in sorted(set(allowed) - set(jobs)):
        errors.append(
            f"{label}: WRITE_JOBS names job `{job}`, which the workflow does not have"
        )
    return errors


def action_file(repo_root: Path, rel: str) -> Path | None:
    """The file behind a local `uses: ./<rel>`: an action's `action.yml`, or a
    reusable workflow itself. None when there is none."""
    path = repo_root / rel
    candidates = [path, path / "action.yml", path / "action.yaml"]
    return next((p for p in candidates if p.is_file()), None)


def check_cache_free(repo_root: Path) -> list[str]:
    """Rule 7 over each CACHE_FREE workflow and every local file it reaches."""
    errors: list[str] = []
    seen: set[str] = set()
    pending = sorted(CACHE_FREE)
    while pending:
        rel = pending.pop()
        if rel in seen:
            continue
        seen.add(rel)
        path = action_file(repo_root, rel)
        if path is None:
            # A missing local action is an error of `check` already.
            if rel in CACHE_FREE:
                errors.append(f"{rel}: not found — CACHE_FREE names it; move the row with the file")
            continue
        found, local = check_caches(stripped_lines(path), str(path.relative_to(repo_root)))
        errors += found
        pending += local
    return errors


def check(repo_root: Path) -> tuple[list[str], int]:
    """(errors, total `uses` sites checked) across every file in scope."""
    errors: list[str] = []
    total = 0
    seen_local: set[str] = set()
    pending: list[str] = []

    workflows = repo_root / ".github" / "workflows"
    on_disk = sorted(
        str(p.relative_to(repo_root))
        for p in [*workflows.glob("*.yml"), *workflows.glob("*.yaml")]
    )
    for label in on_disk:
        if label not in WRITE_JOBS:
            errors.append(
                f"{label}: no WRITE_JOBS row in check_workflow_hardening.py — add one "
                "naming the jobs that may write, `{}` if none does"
            )
    for label, allowed in WRITE_JOBS.items():
        path = repo_root / label
        if not path.is_file():
            errors.append(f"{label}: not found — WRITE_JOBS names it; move the row with the file")
            continue
        lines = stripped_lines(path)
        found, local, count = check_actions(lines, label)
        errors += found
        total += count
        if count == 0:
            errors.append(f"{label}: no `uses:` step found — this check inspected nothing")
        pending += local
        errors += check_permissions(lines, label, allowed)

    # Local composite actions run in the calling job, so their steps are held
    # to the same pinning rules. One may reference another, or itself.
    while pending:
        rel = pending.pop()
        # A reusable workflow: its WRITE_JOBS row has it checked above.
        if rel in seen_local or rel in WRITE_JOBS:
            continue
        seen_local.add(rel)
        path = action_file(repo_root, rel)
        if path is None:
            errors.append(f"{rel}: referenced as a local action, but has no action.yml")
            continue
        found, local, count = check_actions(stripped_lines(path), str(path.relative_to(repo_root)))
        errors += found
        total += count
        pending += local

    return errors + check_cache_free(repo_root), total


def main() -> int:
    repo_root = Path(
        subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout.strip()
    )
    errors, total = check(repo_root)
    if errors:
        print("error: the workflows are not hardened:\n", file=sys.stderr)
        for e in errors:
            print(f"  {e}", file=sys.stderr)
        print(
            "\nEvery action is pinned by commit SHA, every image an IMAGE_INPUTS action\n"
            "runs by digest and every install-action tool by version, no checkout keeps\n"
            "its token, write access goes only to the jobs WRITE_JOBS names, and no\n"
            "CACHE_FREE workflow restores a cache (see the docstring of\n"
            ".github/scripts/check_workflow_hardening.py).",
            file=sys.stderr,
        )
        return 1
    print(f"workflow hardening OK ({total} action refs in {len(WRITE_JOBS)} workflows "
          "and their local actions)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
