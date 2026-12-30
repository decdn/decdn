"""Tests for semver.yml's choice of the release to compare with.

The step runs only on a tag push, and a wrong choice shows up as a green run
whose check was skipped. These tests read the step's `run:` from semver.yml and
run it, the way the default shell does, in a scratch repository with tags.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = yaml.safe_load((REPO_ROOT / ".github/workflows/semver.yml").read_text())
STEPS = WORKFLOW["jobs"]["semver"]["steps"]
BASELINE = next(s for s in STEPS if s.get("id") == "baseline")
CHECK = STEPS[-1]


def run_step(
    root: Path, tags: list[str], tag: str, *, same_commit: tuple[str, ...] = ()
) -> tuple[subprocess.CompletedProcess[str], dict[str, str]]:
    """Commit and tag each of `tags` in order, check out `tag`, run the step.

    A tag in `same_commit` goes on the commit of the tag before it.
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env |= {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null", "TAG": tag}
    repo = root / "repo"
    repo.mkdir()

    def git(*args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@decdn.org", *args],
            cwd=repo, env=env, check=True, capture_output=True,
        )

    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "first")
    for name in tags:
        if name not in same_commit:
            git("commit", "-q", "--allow-empty", "-m", name)
        git("tag", "-a", name, "-m", name)
    git("checkout", "-q", tag if tag in tags else "HEAD")
    out = root / "output"
    out.touch()
    script = root / "step.sh"
    script.write_text(BASELINE["run"])
    assert "shell" not in BASELINE
    # GitHub runs a step with no `shell:` as `bash -e {0}`.
    result = subprocess.run(
        ["bash", "-e", str(script)],
        cwd=repo, env={**env, "GITHUB_OUTPUT": str(out)},
        capture_output=True, text=True, check=False,
    )
    return result, dict(line.split("=", 1) for line in out.read_text().splitlines())


@pytest.mark.parametrize(
    ("tags", "tag", "baseline", "breaking"),
    [
        (["v0.3.0", "v0.3.1"], "v0.3.1", "v0.3.0", "false"),
        (["v0.3.9", "v0.3.10", "v0.3.11"], "v0.3.11", "v0.3.10", "false"),
        (["v1.0.0", "v1.1.0"], "v1.1.0", "v1.0.0", "false"),
        (["v0.3.1", "v0.4.0"], "v0.4.0", "v0.3.1", "true"),
        (["v1.4.0", "v2.0.0"], "v2.0.0", "v1.4.0", "true"),
        # A patch of an older line, cut after a newer line started.
        (["v0.3.0", "v0.4.0", "v0.3.1"], "v0.3.1", "v0.3.0", "false"),
        # A prerelease is never the baseline.
        (["v0.4.0-rc1", "v0.4.0", "v0.4.1"], "v0.4.1", "v0.4.0", "false"),
        (["v0.3.1", "v0.4.0-rc1", "v0.4.0"], "v0.4.0", "v0.3.1", "true"),
        # A prerelease is compared, and with the release below it.
        (["v0.3.1", "v0.3.2-rc1"], "v0.3.2-rc1", "v0.3.1", "false"),
        (["v0.3.1", "v0.3.2", "v0.3.2-rc1"], "v0.3.2-rc1", "v0.3.1", "false"),
        # The trigger glob is loose, so other tags of the shape exist.
        (["v0.3.0", "v0.3", "v0-wip", "v0.3.1"], "v0.3.1", "v0.3.0", "false"),
    ],
)
def test_the_baseline_is_the_release_before(
    tmp_path: Path, tags: list[str], tag: str, baseline: str, breaking: str
) -> None:
    result, outputs = run_step(tmp_path, tags, tag)
    assert result.returncode == 0, result.stdout + result.stderr
    assert outputs == {"rev": baseline, "has_baseline": "true", "breaking": breaking}


def test_a_release_on_the_tagged_commit_is_not_the_baseline(tmp_path: Path) -> None:
    result, outputs = run_step(
        tmp_path, ["v0.3.0", "v0.3.1", "v0.3.2"], "v0.3.2", same_commit=("v0.3.2",)
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert outputs["rev"] == "v0.3.0"


@pytest.mark.parametrize("tags", [["v0.1.0"], ["v0.1.0-rc1", "v0.1.0"], ["v0.1.0", "v0.2.0"]])
def test_the_first_release_has_no_baseline(tmp_path: Path, tags: list[str]) -> None:
    result, outputs = run_step(tmp_path, tags, "v0.1.0")
    assert result.returncode == 0, result.stdout + result.stderr
    assert outputs == {"has_baseline": "false", "breaking": "false"}


@pytest.mark.parametrize("tag", ["v0.3", "v0-wip", "v0.3.1.2", "v0.3.1$(id)"])
def test_a_tag_that_is_not_a_version_fails(tmp_path: Path, tag: str) -> None:
    result, outputs = run_step(tmp_path, ["v0.3.0"], tag)
    assert result.returncode != 0
    assert "is not a semver release tag" in result.stdout
    assert outputs == {}


def test_a_tag_the_checkout_lacks_fails(tmp_path: Path) -> None:
    # A checkout without tags must not read as a first release.
    result, outputs = run_step(tmp_path, ["v0.3.0"], "v0.3.1")
    assert result.returncode != 0
    assert "the checkout has no tag v0.3.1" in result.stdout
    assert outputs == {}


def test_the_workflow_feeds_the_step_and_reads_it() -> None:
    # YAML reads the bare key `on` as true.
    assert WORKFLOW[True] == {"push": {"tags": ["v[0-9]*"]}}
    assert BASELINE["env"] == {"TAG": "${{ github.ref_name }}"}
    checkout = STEPS[0]
    assert checkout["uses"].startswith("actions/checkout@")
    assert checkout["with"]["fetch-depth"] == 0
    assert CHECK["uses"].startswith("obi1kenobi/cargo-semver-checks-action@")
    assert CHECK["with"]["baseline-rev"] == "${{ steps.baseline.outputs.rev }}"
    condition = CHECK["if"]
    assert "steps.baseline.outputs.has_baseline == 'true'" in condition
    assert "steps.baseline.outputs.breaking == 'false'" in condition
