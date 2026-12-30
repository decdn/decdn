"""Regression tests for the workflow-hardening checker.

The checker holds every workflow to SHA-pinned actions, digest-pinned
IMAGE_INPUTS images, version-pinned install-action tools, checkouts that keep
no token, and write grants only on the jobs its table names. Each rule is read
from text, not YAML, so a bug degrades to a quiet false pass: the check
reports a hardened workflow while a step runs a moved tag under a write token.
"""

from __future__ import annotations

import importlib.util
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
MODULE_PATH = REPO_ROOT / ".github/scripts/check_workflow_hardening.py"

_spec = importlib.util.spec_from_file_location("check_workflow_hardening", MODULE_PATH)
assert _spec and _spec.loader
crh = importlib.util.module_from_spec(_spec)
sys.modules["check_workflow_hardening"] = crh
_spec.loader.exec_module(crh)

SHA = "3d3c42e5aac5ba805825da76410c181273ba90b1"
OTHER_SHA = "c3c9e263c25d99ce0380d002d59b67737d91b0dc"

RELEASE = f"""\
name: Release
permissions:
  contents: read

jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@{SHA} # v7.0.1
        with:
          persist-credentials: false
      - uses: ./.github/actions/setup
      - name: Build
        run: cargo build

  draft:
    needs: build
    permissions:
      contents: write
    steps:
      - uses: actions/download-artifact@{SHA} # v8.0.2
      - run: gh release create

  docker:
    needs: draft
    permissions:
      contents: read
      packages: write
    steps:
      - name: Check out
        uses: actions/checkout@{SHA}
        with:
          ref: main
          persist-credentials: false
      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0
"""

SECURITY = f"""\
name: Security
permissions:
  contents: read
jobs:
  scan:
    permissions:
      contents: read
      packages: read
    steps:
      - uses: actions/checkout@{SHA}
        with:
          persist-credentials: false
      - uses: aquasecurity/trivy-action@{OTHER_SHA} # v0.36.0
"""

ACTION = f"""\
name: Setup
runs:
  using: composite
  steps:
    - uses: actions/setup-node@{SHA} # v7.1.0
      with:
        package-manager-cache: false
"""

TABLE = {
    ".github/workflows/release.yml": {"draft": {"contents"}, "docker": {"packages"}},
    ".github/workflows/security.yml": {},
}


def swap(text: str, old: str, new: str, count: int = -1) -> str:
    """`text.replace`, but a fixture edit that matches nothing fails the test
    rather than leaving the hardened fixture to pass vacuously."""
    assert old in text, f"fixture edit matched nothing: {old!r}"
    return text.replace(old, new, count)


@pytest.fixture(autouse=True)
def table(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(crh, "WRITE_JOBS", TABLE)
    monkeypatch.setattr(crh, "CACHE_FREE", set())


def build_repo(
    tmp_path: Path,
    *,
    release: str = RELEASE,
    security: str | None = SECURITY,
    action: str | None = ACTION,
) -> Path:
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "release.yml").write_text(release)
    if security is not None:
        (workflows / "security.yml").write_text(security)
    if action is not None:
        path = tmp_path / ".github" / "actions" / "setup" / "action.yml"
        path.parent.mkdir(parents=True)
        path.write_text(action)
    return tmp_path


def write_action(repo: Path, name: str, body: str, filename: str = "action.yml") -> None:
    path = repo / ".github" / "actions" / name / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)


def errors_for(tmp_path: Path, **kw: str | None) -> list[str]:
    errors, _ = crh.check(build_repo(tmp_path, **kw))
    return errors


def test_hardened_fixture_passes(tmp_path: Path) -> None:
    errors, total = crh.check(build_repo(tmp_path))
    assert errors == []
    # Five refs in release.yml, two in security.yml, one in the local action.
    assert total == 8


def test_real_repository_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.undo()
    errors, total = crh.check(REPO_ROOT)
    assert errors == []
    assert total > 0


# ---- rule 1: SHA pins ------------------------------------------------------


@pytest.mark.parametrize("ref", ["v7", "v7.0.1", "main", SHA[:39], SHA.upper()])
def test_tag_or_short_ref_fails(tmp_path: Path, ref: str) -> None:
    release = swap(RELEASE, f"docker/build-push-action@{OTHER_SHA}", f"docker/build-push-action@{ref}")
    errors = errors_for(tmp_path, release=release)
    assert len(errors) == 1
    assert "not pinned by a 40-hex commit SHA" in errors[0]
    assert f"docker/build-push-action@{ref}" in errors[0]


def test_quoted_tag_ref_fails(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        f"uses: docker/build-push-action@{OTHER_SHA}",
        "uses: 'docker/build-push-action@v7'",
    )
    errors = errors_for(tmp_path, release=release)
    assert any("docker/build-push-action@v7" in e for e in errors)


def test_subpath_action_pinned_by_sha_passes(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        f"docker/build-push-action@{OTHER_SHA}",
        f"github/codeql-action/init@{OTHER_SHA}",
    )
    assert errors_for(tmp_path, release=release) == []


def test_docker_ref_needs_a_digest(tmp_path: Path) -> None:
    tagged = swap(RELEASE, f"docker/build-push-action@{OTHER_SHA}", "docker://alpine:3.20")
    assert any("not pinned by @sha256: digest" in e for e in errors_for(tmp_path / "a", release=tagged))
    digested = swap(
        RELEASE,
        f"docker/build-push-action@{OTHER_SHA}",
        "docker://alpine@sha256:" + "a" * 64,
    )
    assert errors_for(tmp_path / "b", release=digested) == []


def test_commented_out_step_is_not_a_site(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        "      - run: gh release create\n",
        "      - run: gh release create\n      # - uses: someone/action@v1\n",
    )
    assert errors_for(tmp_path, release=release) == []


def test_unpinned_ref_in_local_action_fails(tmp_path: Path) -> None:
    action = swap(ACTION, f"@{SHA} # v7.1.0", "@v7.1.0")
    errors = errors_for(tmp_path, action=action)
    assert len(errors) == 1
    assert errors[0].startswith(".github/actions/setup/action.yml:5:")


def test_missing_local_action_fails(tmp_path: Path) -> None:
    errors = errors_for(tmp_path, action=None)
    assert errors == [".github/actions/setup: referenced as a local action, but has no action.yml"]


def test_reusable_workflow_is_checked_as_a_workflow(tmp_path: Path) -> None:
    call = "jobs:\n  call:\n    uses: ./.github/workflows/security.yml\n"
    release = swap(RELEASE, "jobs:\n", call, 1)
    assert errors_for(tmp_path / "pinned", release=release) == []
    floating = swap(SECURITY, f"trivy-action@{OTHER_SHA}", "trivy-action@v0")
    [error] = errors_for(tmp_path / "floating", release=release, security=floating)
    assert "security.yml" in error and "not pinned" in error


def test_reusable_workflow_without_a_row_fails(tmp_path: Path) -> None:
    call = "jobs:\n  call:\n    uses: ./.github/workflows/other.yml\n"
    errors = errors_for(tmp_path, release=swap(RELEASE, "jobs:\n", call, 1))
    assert errors and ".github/workflows/other.yml" in errors[0]


def test_file_with_no_uses_fails(tmp_path: Path) -> None:
    security = "permissions:\n  contents: read\njobs:\n  scan:\n    steps:\n      - run: true\n"
    errors = errors_for(tmp_path, security=security)
    assert errors == [".github/workflows/security.yml: no `uses:` step found — this check inspected nothing"]


def test_missing_workflow_fails(tmp_path: Path) -> None:
    errors = errors_for(tmp_path, security=None)
    assert errors == [".github/workflows/security.yml: not found — WRITE_JOBS names it; move the row with the file"]


# ---- rule 2: persist-credentials -------------------------------------------


def test_checkout_without_persist_false_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "        with:\n          persist-credentials: false\n", "")
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml:10: actions/checkout does not set "
        "`persist-credentials: false` under `with:`"
    ]


def test_persist_true_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "persist-credentials: false", "persist-credentials: true")
    assert len(errors_for(tmp_path, security=security)) == 1


def test_persist_false_in_the_next_step_does_not_count(tmp_path: Path) -> None:
    # The first checkout has none; the second step's input must not satisfy it.
    security = swap(
        SECURITY,
        "        with:\n          persist-credentials: false\n"
        f"      - uses: aquasecurity/trivy-action@{OTHER_SHA} # v0.36.0\n",
        f"      - uses: aquasecurity/trivy-action@{OTHER_SHA} # v0.36.0\n"
        "        with:\n          persist-credentials: false\n",
    )
    errors = errors_for(tmp_path, security=security)
    assert len(errors) == 1
    assert "does not set `persist-credentials: false`" in errors[0]


def test_with_before_uses_in_the_same_step_counts(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        f"      - name: Check out\n        uses: actions/checkout@{SHA}\n"
        "        with:\n          ref: main\n          persist-credentials: false\n",
        "      - name: Check out\n        with:\n          persist-credentials: false\n"
        f"        uses: actions/checkout@{SHA}\n",
    )
    assert errors_for(tmp_path, release=release) == []


# ---- rule 3: workflow-level permissions ------------------------------------


def test_workflow_level_write_fails(tmp_path: Path) -> None:
    release = swap(RELEASE, "permissions:\n  contents: read\n", "permissions:\n  contents: write\n", 1)
    errors = errors_for(tmp_path, release=release)
    assert any("workflow-level `permissions:` grants write on contents" in e for e in errors)


def test_workflow_level_write_all_fails(tmp_path: Path) -> None:
    release = swap(RELEASE, "permissions:\n  contents: read\n", "permissions: write-all\n", 1)
    errors = errors_for(tmp_path, release=release)
    assert any("grants write on *" in e for e in errors)


def test_missing_workflow_level_permissions_fails(tmp_path: Path) -> None:
    release = swap(RELEASE, "permissions:\n  contents: read\n\n", "", 1)
    errors = errors_for(tmp_path, release=release)
    assert len(errors) == 1
    assert "no workflow-level `permissions:` block" in errors[0]


# ---- rule 4: job write grants ----------------------------------------------


def test_write_on_a_job_outside_the_table_fails(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        "  build:\n    runs-on: ubuntu-latest\n",
        "  build:\n    runs-on: ubuntu-latest\n    permissions:\n      packages: write\n",
    )
    errors = errors_for(tmp_path, release=release)
    assert errors == [
        ".github/workflows/release.yml: job `build` grants write on ['packages'], but "
        "WRITE_JOBS in check_workflow_hardening.py allows nothing"
    ]


def test_extra_scope_on_a_table_job_fails(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        "      contents: read\n      packages: write\n",
        "      contents: write\n      packages: write\n",
    )
    errors = errors_for(tmp_path, release=release)
    assert any("job `docker` grants write on ['contents', 'packages']" in e for e in errors)
    # And the contents-write job now runs a third-party action.
    assert any("job `docker` holds `contents: write` and runs `docker/build-push-action" in e
               for e in errors)


def test_stale_table_row_fails(tmp_path: Path) -> None:
    release = swap(RELEASE, "    permissions:\n      contents: write\n", "")
    errors = errors_for(tmp_path, release=release)
    assert errors == [
        ".github/workflows/release.yml: job `draft` grants write on nothing, but "
        "WRITE_JOBS in check_workflow_hardening.py allows ['contents']"
    ]


def test_table_job_missing_from_workflow_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(crh, "WRITE_JOBS", {
        **TABLE,
        ".github/workflows/release.yml": {**TABLE[".github/workflows/release.yml"], "attach": {"contents"}},
    })
    errors = errors_for(tmp_path)
    assert errors == [
        ".github/workflows/release.yml: WRITE_JOBS names job `attach`, which the workflow does not have"
    ]


def test_contents_write_job_running_third_party_action_fails(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        "      - run: gh release create\n",
        f"      - uses: someone/tool@{OTHER_SHA}\n      - run: gh release create\n",
    )
    errors = errors_for(tmp_path, release=release)
    assert len(errors) == 1
    assert "job `draft` holds `contents: write` and runs `someone/tool@" in errors[0]


def test_contents_write_job_running_local_action_fails(tmp_path: Path) -> None:
    release = swap(
        RELEASE,
        "      - run: gh release create\n",
        "      - uses: ./.github/actions/setup\n      - run: gh release create\n",
    )
    errors = errors_for(tmp_path, release=release)
    assert len(errors) == 1
    assert "runs `./.github/actions/setup`" in errors[0]


def test_write_in_security_workflow_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "      packages: read\n", "      packages: write\n")
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml: job `scan` grants write on ['packages'], but "
        "WRITE_JOBS in check_workflow_hardening.py allows nothing"
    ]


# ---- shapes the text reader must not skip -------------------------------


def test_uses_key_with_a_space_before_the_colon_is_read(tmp_path: Path) -> None:
    release = swap(RELEASE, f"      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0\n",
                   "      - uses : docker/build-push-action@v7\n")
    errors = errors_for(tmp_path, release=release)
    assert any("`docker/build-push-action@v7` is not pinned" in e for e in errors), errors


def test_quoted_uses_key_is_read(tmp_path: Path) -> None:
    release = swap(RELEASE, f"      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0\n",
                   "      - \"uses\": docker/build-push-action@v7\n")
    errors = errors_for(tmp_path, release=release)
    assert any("`docker/build-push-action@v7` is not pinned" in e for e in errors), errors


def test_flow_style_step_is_an_error_not_a_skip(tmp_path: Path) -> None:
    release = swap(RELEASE, f"      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0\n",
                   "      - { uses: docker/build-push-action@v7 }\n")
    errors = errors_for(tmp_path, release=release)
    assert any("a `uses` key this check cannot read" in e for e in errors), errors


def test_four_space_job_indent_is_read(tmp_path: Path) -> None:
    security = (
        "permissions:\n    contents: read\njobs:\n    scan:\n        permissions:\n"
        "            packages: write\n        steps:\n"
        f"            - uses: aquasecurity/trivy-action@{OTHER_SHA}\n"
    )
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml: job `scan` grants write on ['packages'], but "
        "WRITE_JOBS in check_workflow_hardening.py allows nothing"
    ]


def test_quoted_job_key_is_read(tmp_path: Path) -> None:
    security = swap(SECURITY, "  scan:\n", "  'scan':\n")
    security = swap(security, "      packages: read\n", "      packages: write\n")
    errors = errors_for(tmp_path, security=security)
    assert any("job `scan` grants write on ['packages']" in e for e in errors), errors


def test_line_under_jobs_that_is_not_a_job_is_an_error(tmp_path: Path) -> None:
    security = swap(SECURITY, "  scan:\n", "  scan: &anchor\n")
    errors = errors_for(tmp_path, security=security)
    assert any("is not a job key" in e for e in errors), errors


def test_empty_jobs_is_an_error(tmp_path: Path) -> None:
    security = (
        "permissions:\n  contents: read\njobs:\n"
        f"# - uses: aquasecurity/trivy-action@{OTHER_SHA}\n"
        f"steps:\n  - uses: aquasecurity/trivy-action@{OTHER_SHA}\n"
    )
    errors = errors_for(tmp_path, security=security)
    assert ".github/workflows/security.yml: `jobs:` holds no job" in errors, errors


def test_dash_offset_step_is_bounded(tmp_path: Path) -> None:
    # An earlier step's `persist-credentials: false` must not cover a later
    # checkout written with extra space after the dash.
    security = swap(
        SECURITY,
        f"      - uses: aquasecurity/trivy-action@{OTHER_SHA} # v0.36.0\n",
        f"      -   uses: actions/checkout@{SHA}\n",
    )
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml:13: actions/checkout does not set "
        "`persist-credentials: false` under `with:`"
    ]


def test_dash_offset_step_with_its_own_persist_passes(tmp_path: Path) -> None:
    security = swap(
        SECURITY,
        f"      - uses: aquasecurity/trivy-action@{OTHER_SHA} # v0.36.0\n",
        f"      -   uses: actions/checkout@{SHA}\n          with:\n"
        "            persist-credentials: false\n",
    )
    assert errors_for(tmp_path, security=security) == []


def test_persist_false_outside_with_does_not_count(tmp_path: Path) -> None:
    security = swap(SECURITY, "        with:\n          persist-credentials: false\n",
                    "        env:\n          persist-credentials: false\n", 1)
    errors = errors_for(tmp_path, security=security)
    assert len(errors) == 1 and "under `with:`" in errors[0], errors


def test_value_on_the_line_after_its_key_counts(tmp_path: Path) -> None:
    security = swap(SECURITY, "persist-credentials: false",
                    "persist-credentials:\n            false")
    assert errors_for(tmp_path, security=security) == []


def test_input_name_case_does_not_matter(tmp_path: Path) -> None:
    security = swap(SECURITY, "persist-credentials: false", "Persist-Credentials: false")
    assert errors_for(tmp_path, security=security) == []


def test_quoted_false_counts(tmp_path: Path) -> None:
    security = swap(SECURITY, "persist-credentials: false", "persist-credentials: 'false'")
    assert errors_for(tmp_path, security=security) == []


def test_checkout_ref_case_does_not_skip_rule_2(tmp_path: Path) -> None:
    security = swap(SECURITY, f"      - uses: actions/checkout@{SHA}\n        with:\n"
                    "          persist-credentials: false\n",
                    f"      - uses: Actions/Checkout@{SHA}\n")
    errors = errors_for(tmp_path, security=security)
    assert len(errors) == 1 and "does not set `persist-credentials: false`" in errors[0], errors


def test_flow_mapping_write_on_a_job_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "    permissions:\n      contents: read\n      packages: read\n",
                    "    permissions: { contents: read, packages: write }\n")
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml: job `scan` grants write on ['packages'], but "
        "WRITE_JOBS in check_workflow_hardening.py allows nothing"
    ]


def test_flow_mapping_write_at_workflow_level_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "permissions:\n  contents: read\njobs:",
                    "permissions: {contents: write}\njobs:")
    errors = errors_for(tmp_path, security=security)
    assert any("workflow-level `permissions:` grants write on contents" in e for e in errors), errors


def test_flow_mapping_read_passes(tmp_path: Path) -> None:
    security = swap(SECURITY, "permissions:\n  contents: read\njobs:",
                    "permissions: { contents: read }\njobs:")
    assert errors_for(tmp_path, security=security) == []


def test_empty_flow_mapping_grants_nothing(tmp_path: Path) -> None:
    security = swap(SECURITY, "    permissions:\n      contents: read\n      packages: read\n",
                    "    permissions: {}\n")
    assert errors_for(tmp_path, security=security) == []


@pytest.mark.parametrize("value", ["*grants", "${{ inputs.perms }}", "write"])
def test_unreadable_permissions_value_is_an_error(tmp_path: Path, value: str) -> None:
    security = swap(SECURITY, "    permissions:\n      contents: read\n      packages: read\n",
                    f"    permissions: {value}\n")
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml:6: a `permissions:` value this check cannot read; "
        "write the grants as a block or a `{ scope: level }` mapping"
    ]


def test_job_level_write_all_fails(tmp_path: Path) -> None:
    security = swap(SECURITY, "    permissions:\n      contents: read\n      packages: read\n",
                    "    permissions: write-all\n")
    errors = errors_for(tmp_path, security=security)
    assert any("job `scan` grants write on ['*']" in e for e in errors), errors
    # write-all includes contents, so the actions-only rule applies too.
    assert any("job `scan` holds `contents: write` and runs `aquasecurity/" in e
               for e in errors), errors


# ---- local actions --------------------------------------------------------


def test_nested_local_action_is_checked(tmp_path: Path) -> None:
    repo = build_repo(tmp_path, action=ACTION + "    - uses: ./.github/actions/inner\n")
    write_action(repo, "inner", "runs:\n  steps:\n    - uses: someone/tool@v1\n")
    errors, _ = crh.check(repo)
    assert errors == [
        ".github/actions/inner/action.yml:3: `someone/tool@v1` is not pinned by a 40-hex "
        "commit SHA (write `owner/repo@<sha> # vX.Y.Z`)"
    ]


def test_self_referencing_local_action_terminates(tmp_path: Path) -> None:
    repo = build_repo(tmp_path, action=ACTION + "    - uses: ./.github/actions/setup/\n")
    errors, total = crh.check(repo)
    assert errors == []
    assert total == 9


def test_local_action_named_action_yaml_is_checked(tmp_path: Path) -> None:
    repo = build_repo(tmp_path, action=None)
    write_action(repo, "setup", swap(ACTION, f"@{SHA} # v7.1.0", "@v7.1.0"), "action.yaml")
    errors, _ = crh.check(repo)
    assert len(errors) == 1
    assert errors[0].startswith(".github/actions/setup/action.yaml:5:")


def test_checkout_in_local_action_needs_persist_false(tmp_path: Path) -> None:
    action = ACTION + f"    - uses: actions/checkout@{SHA}\n"
    errors = errors_for(tmp_path, action=action)
    assert errors == [
        ".github/actions/setup/action.yml:8: actions/checkout does not set "
        "`persist-credentials: false` under `with:`"
    ]


def test_checkout_outside_a_step_list_is_an_error(tmp_path: Path) -> None:
    # A `uses` that no step dash opens: its `with:` cannot be told from the
    # enclosing mapping's, so the check refuses it rather than guess.
    security = swap(
        SECURITY,
        "    steps:\n",
        f"    with:\n      persist-credentials: false\n    uses: actions/checkout@{SHA}\n    steps:\n",
    )
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        ".github/workflows/security.yml:11: cannot find the step this `uses` belongs to"
    ]


def test_list_item_under_jobs_is_not_a_job(tmp_path: Path) -> None:
    security = swap(SECURITY, "  scan:\n", "  - scan:\n")
    errors = errors_for(tmp_path, security=security)
    assert any("`- scan:` is not a job key" in e for e in errors), errors


# ---- rule 5: images ----------------------------------------------------------

DIGEST = "sha256:" + "a" * 64


def with_docker_step(step: str) -> str:
    """RELEASE with one more step in the docker job, after its build step."""
    return swap(
        RELEASE,
        f"      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0\n",
        f"      - uses: docker/build-push-action@{OTHER_SHA} # v7.4.0\n{step}",
    )


QEMU = f"      - uses: docker/setup-qemu-action@{OTHER_SHA} # v4.4.0\n"
BUILDX = f"      - uses: docker/setup-buildx-action@{OTHER_SHA} # v4.4.1\n"


@pytest.mark.parametrize(
    "step",
    [
        QEMU,
        QEMU + "        with:\n          cache-image: false\n",
        QEMU + "        with:\n          image: tonistiigi/binfmt:qemu-v10.2.3\n",
        BUILDX,
        BUILDX + "        with:\n          driver-opts: image=moby/buildkit:v0.33.1\n",
        BUILDX + "        with:\n          driver-opts: network=host\n",
    ],
)
def test_image_action_without_a_digest_fails(tmp_path: Path, step: str) -> None:
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1, errors
    assert "is not pinned by @sha256: digest" in errors[0], errors


@pytest.mark.parametrize(
    "step",
    [
        QEMU + f"        with:\n          image: docker.io/tonistiigi/binfmt:qemu-v10.2.3@{DIGEST}\n",
        QEMU + f"        with:\n          image: 'tonistiigi/binfmt@{DIGEST}'\n",
        BUILDX + f"        with:\n          driver-opts: image=moby/buildkit:v0.33.1@{DIGEST}\n",
        BUILDX
        + "        with:\n          driver-opts: |\n            network=host\n"
        + f"            image=moby/buildkit@{DIGEST}\n",
    ],
)
def test_image_action_pinned_by_digest_passes(tmp_path: Path, step: str) -> None:
    assert errors_for(tmp_path, release=with_docker_step(step)) == []


def test_digest_in_another_input_does_not_count(tmp_path: Path) -> None:
    step = BUILDX + f"        with:\n          endpoint: image=moby/buildkit@{DIGEST}\n"
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1 and "`driver-opts` input" in errors[0], errors


@pytest.mark.parametrize("key", ["container", "services"])
def test_job_container_or_services_fails(tmp_path: Path, key: str) -> None:
    value = "redis:7" if key == "container" else "\n      db:\n        image: redis:7"
    security = swap(SECURITY, "  scan:\n", f"  scan:\n    {key}: {value}\n")
    errors = errors_for(tmp_path, security=security)
    assert errors == [
        f".github/workflows/security.yml:6: job `scan` sets `{key}:`, whose images this "
        "check does not read; run the image from a digest-pinned step instead"
    ]


# ---- every workflow has a row ------------------------------------------------


@pytest.mark.parametrize("name", ["extra.yml", "extra.yaml"])
def test_workflow_without_a_row_fails(tmp_path: Path, name: str) -> None:
    repo = build_repo(tmp_path)
    (repo / ".github" / "workflows" / name).write_text(SECURITY)
    errors, _ = crh.check(repo)
    assert errors == [
        f".github/workflows/{name}: no WRITE_JOBS row in check_workflow_hardening.py — "
        "add one naming the jobs that may write, `{}` if none does"
    ]


def test_every_real_workflow_has_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.undo()
    workflows = REPO_ROOT / ".github" / "workflows"
    on_disk = {f".github/workflows/{p.name}" for p in workflows.iterdir() if p.suffix in (".yml", ".yaml")}
    assert on_disk == set(crh.WRITE_JOBS)


# ---- rule 6: tools -------------------------------------------------------------

INSTALL = f"      - uses: taiki-e/install-action@{OTHER_SHA} # v2.87.32\n"


@pytest.mark.parametrize(
    ("step", "message"),
    [
        (INSTALL + "        with:\n          tool: cargo-nextest\n          fallback: none\n",
         "install-action tool cargo-nextest is not pinned"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9\n          fallback: none\n",
         "install-action tool cargo-nextest@0.9 is not pinned"),
        (INSTALL + "        with:\n          tool: cross@0.2.5,git-cliff\n          fallback: none\n",
         "install-action tool git-cliff is not pinned"),
        (INSTALL + "        with:\n          fallback: none\n",
         "install-action tool (none) is not pinned"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n",
         "install-action does not set `fallback: none`"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: cargo-binstall\n",
         "install-action does not set `fallback: none`"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: none\n          checksum: false\n",
         "install-action sets `checksum: false`"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: none\n          checksum: 'false'\n",
         "install-action sets `checksum: false`"),
        # YAML folds a wrapped plain or quoted scalar into one value, and
        # install-action splits that value on commas and spaces.
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149,\n"
         "            cargo-llvm-cov\n          fallback: none\n",
         "install-action tool cargo-llvm-cov is not pinned"),
        (INSTALL + "        with:\n          tool: \"cargo-nextest@0.9.149,\n"
         "            cargo-llvm-cov\"\n          fallback: none\n",
         "install-action tool cargo-llvm-cov is not pinned"),
        # A blank line does not end a plain scalar.
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149,\n\n"
         "            cargo-llvm-cov\n          fallback: none\n",
         "install-action tool cargo-llvm-cov is not pinned"),
        # The runner reads input names without regard to case.
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: none\n          Checksum: false\n",
         "install-action sets `checksum: false`"),
        # Only an unset or literal `true` checksum is known to check.
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: none\n          checksum: ${{ inputs.verify }}\n",
         "install-action sets `checksum: ${{ inputs.verify }}`"),
        # A quote continued at its key's column: this reader stops before the
        # closing quote, so the value keeps its opening quote and fails.
        (INSTALL + "        with:\n          tool: \"cargo-nextest@0.9.149,\n"
         "          cargo-llvm-cov\"\n          fallback: none\n",
         "install-action tool \"cargo-nextest@0.9.149 is not pinned"),
        (INSTALL + "        with:\n          tool: cargo-nextest@0.9.149\n"
         "          fallback: none\n          checksum: \"false\n          \"\n",
         "install-action sets `checksum: \"false`"),
        (f"      - uses: Taiki-E/Install-Action@{OTHER_SHA} # v2.87.32\n"
         "        with:\n          tool: cargo-nextest\n          fallback: none\n",
         "install-action tool cargo-nextest is not pinned"),
    ],
)
def test_install_action_floating_tool_fails(tmp_path: Path, step: str, message: str) -> None:
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1, errors
    assert message in errors[0], errors


@pytest.mark.parametrize(
    "tools",
    [
        "cargo-nextest@0.9.149",
        "cargo-llvm-cov@0.9.1,cargo-nextest@0.9.149",
        "|\n            cross@0.2.5\n            git-cliff@2.14.2",
        "cross@0.2.5,\n            git-cliff@2.14.2",
    ],
)
def test_install_action_pinned_tools_pass(tmp_path: Path, tools: str) -> None:
    step = INSTALL + f"        with:\n          tool: {tools}\n          fallback: none\n"
    assert errors_for(tmp_path, release=with_docker_step(step)) == []


def test_install_action_checksum_true_passes(tmp_path: Path) -> None:
    step = INSTALL + (
        "        with:\n          tool: cargo-nextest@0.9.149\n          fallback: none\n"
        "          checksum: true\n"
    )
    assert errors_for(tmp_path, release=with_docker_step(step)) == []


def test_fallback_none_in_the_next_step_does_not_count(tmp_path: Path) -> None:
    # The install step has none; the next step's input must not satisfy it.
    step = INSTALL + (
        "        with:\n          tool: cargo-nextest@0.9.149\n"
        f"      - uses: someone/tool@{OTHER_SHA}\n"
        "        with:\n          fallback: none\n"
    )
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1, errors
    assert "install-action does not set `fallback: none`" in errors[0], errors


def test_install_action_in_local_action_is_checked(tmp_path: Path) -> None:
    action = ACTION + (
        f"    - uses: taiki-e/install-action@{OTHER_SHA} # v2.87.32\n"
        "      with:\n        tool: cargo-nextest@0.9.149\n"
    )
    errors = errors_for(tmp_path, action=action)
    assert errors == [
        ".github/actions/setup/action.yml:8: install-action does not set `fallback: none`, "
        "so a version its manifest lacks installs unchecked"
    ]


# ---- rule 7: no cache in a cache-free workflow --------------------------------


@pytest.fixture
def cache_free(table: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(crh, "CACHE_FREE", {".github/workflows/release.yml"})


def test_the_fixture_restores_no_cache(tmp_path: Path, cache_free: None) -> None:
    assert errors_for(tmp_path) == []


@pytest.mark.parametrize(
    ("ref", "inputs", "message"),
    [
        ("Swatinem/rust-cache", "", "`Swatinem/rust-cache` restores a cache"),
        ("actions/cache", "path: target", "`actions/cache` restores a cache"),
        ("actions/cache/restore", "path: target", "`actions/cache/restore` restores a cache"),
        ("docker/build-push-action", "cache-from: type=gha", "sets `cache-from: type=gha`"),
        ("docker/build-push-action", "cache-to: type=gha", "sets `cache-to: type=gha`"),
        ("pnpm/action-setup", "cache: true", "sets `cache: true`"),
        ("actions/setup-node", "", "does not set `package-manager-cache: false`"),
        (
            "actions/setup-node",
            "package-manager-cache: true",
            "does not set `package-manager-cache: false`",
        ),
        ("astral-sh/setup-uv", "", "does not set `enable-cache: false`"),
    ],
)
def test_a_cache_in_a_cache_free_workflow_fails(
    tmp_path: Path, cache_free: None, ref: str, inputs: str, message: str
) -> None:
    step = f"      - uses: {ref}@{OTHER_SHA}\n"
    if inputs:
        step += f"        with:\n          {inputs}\n"
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1, errors
    assert message in errors[0], errors
    assert errors[0].startswith(".github/workflows/release.yml:"), errors


def test_setup_node_with_a_cache_input_fails(tmp_path: Path, cache_free: None) -> None:
    step = (
        f"      - uses: actions/setup-node@{SHA}\n"
        "        with:\n          package-manager-cache: false\n          cache: pnpm\n"
    )
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1 and "sets `cache: pnpm`" in errors[0], errors


@pytest.mark.parametrize("action", ["docker/setup-qemu-action", "docker/setup-buildx-action"])
def test_a_docker_setup_action_that_may_cache_fails(
    tmp_path: Path, cache_free: None, action: str
) -> None:
    image = f"docker.io/x/y@sha256:{'0' * 64}"
    name = "image: " if action.endswith("qemu-action") else "driver-opts: image="
    step = f"      - uses: {action}@{SHA}\n        with:\n          {name}{image}\n"
    errors = errors_for(tmp_path, release=with_docker_step(step))
    assert len(errors) == 1 and "does not set `cache-" in errors[0], errors


def test_a_cache_in_a_local_action_a_cache_free_workflow_uses_fails(
    tmp_path: Path, cache_free: None
) -> None:
    # Two levels down, and reached from the other workflow as well.
    nested = "    - uses: ./.github/actions/deeper\n"
    security = swap(SECURITY, "    steps:\n", "    steps:\n      - uses: ./.github/actions/setup\n")
    repo = build_repo(tmp_path, action=ACTION + nested, security=security)
    cached = swap(ACTION, "package-manager-cache: false", "cache: pnpm")
    write_action(repo, "deeper", cached)
    errors, _ = crh.check(repo)
    assert len(errors) == 2, errors
    assert all(e.startswith(".github/actions/deeper/action.yml:5: ") for e in errors), errors


def test_a_cache_in_another_workflow_passes(tmp_path: Path, cache_free: None) -> None:
    security = SECURITY + f"      - uses: Swatinem/rust-cache@{OTHER_SHA}\n"
    assert errors_for(tmp_path, security=security) == []


def test_a_cache_free_row_without_its_workflow_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(crh, "CACHE_FREE", {".github/workflows/gone.yml"})
    errors = errors_for(tmp_path)
    assert len(errors) == 1 and "CACHE_FREE names it" in errors[0], errors


def test_the_release_workflow_is_cache_free(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.undo()
    assert ".github/workflows/release.yml" in crh.CACHE_FREE


# ---- the wrapper's exit code ---------------------------------------------------

WRAPPER = REPO_ROOT / ".github/scripts/check-workflow-hardening.sh"


@pytest.fixture
def repo_copy(tmp_path: Path) -> Path:
    """The real workflows and local actions in a throwaway git repository: the
    wrapper reads whatever `git rev-parse --show-toplevel` names."""
    for sub in ("workflows", "actions"):
        shutil.copytree(REPO_ROOT / ".github" / sub, tmp_path / ".github" / sub)
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    return tmp_path


def run_wrapper(repo: Path) -> subprocess.CompletedProcess[str]:
    # An inherited GIT_DIR (a hook, say) would point rev-parse at the real repo.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.run(
        ["bash", str(WRAPPER)], cwd=repo, env=env, capture_output=True, text=True, check=False
    )


def test_wrapper_passes_the_untouched_copy(repo_copy: Path) -> None:
    result = run_wrapper(repo_copy)
    assert result.returncode == 0, result.stderr
    assert "workflow hardening OK" in result.stdout


def test_wrapper_exits_1_on_an_error(repo_copy: Path) -> None:
    path = repo_copy / ".github/workflows/security.yml"
    text = path.read_text()
    pinned = re.search(r"actions/checkout@[0-9a-f]{40}", text)
    assert pinned, "security.yml has no SHA-pinned checkout to float"
    path.write_text(text.replace(pinned.group(0), "actions/checkout@v7", 1))
    result = run_wrapper(repo_copy)
    assert result.returncode == 1, result.stdout
    assert "the workflows are not hardened" in result.stderr
    assert "`actions/checkout@v7` is not pinned" in result.stderr
