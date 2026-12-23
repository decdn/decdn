"""Tests for check_wheels.py, the last check before an upload to PyPI."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_wheels

TAGS = [
    "manylinux_2_28_x86_64",
    "manylinux_2_28_aarch64",
    "macosx_10_12_x86_64",
    "macosx_11_0_arm64",
    "win_amd64",
    "win_arm64",
]


def wheels(version: str = "0.4.0") -> list[str]:
    return [f"decdn-{version}-py3-none-{tag}.whl" for tag in TAGS]


def test_one_wheel_for_each_platform_passes() -> None:
    assert check_wheels.check(wheels(), None) == []
    assert check_wheels.check(wheels(), "0.4.0") == []


@pytest.mark.parametrize("missing", range(len(TAGS)))
def test_a_missing_platform_fails(missing: int) -> None:
    names = wheels()
    del names[missing]
    [error] = check_wheels.check(names, None)
    assert "found none" in error


def test_an_empty_directory_fails() -> None:
    assert len(check_wheels.check([], "0.4.0")) == len(TAGS)


def test_two_wheels_for_one_platform_fail() -> None:
    [error] = check_wheels.check([*wheels(), "decdn-0.4.0-py3-none-macosx_12_0_arm64.whl"], None)
    assert error.startswith("macOS ARM64")


@pytest.mark.parametrize(
    "stray",
    [
        "decdn-0.4.0.tar.gz",
        "other-0.4.0-py3-none-win_amd64.whl",
        "decdn-0.4.0-cp313-cp313-win_amd64.whl",
        # It needs a newer glibc than the package promises.
        "decdn-0.4.0-py3-none-manylinux_2_39_x86_64.whl",
        "decdn-0.4.0-py3-none-linux_x86_64.whl",
    ],
)
def test_any_other_file_fails(stray: str) -> None:
    [error] = check_wheels.check([*wheels(), stray], None)
    assert error == f"{stray} is not a wheel a release ships"


def test_another_version_fails() -> None:
    [error] = check_wheels.check(wheels("0.3.1"), "0.4.0")
    assert "0.3.1, not 0.4.0" in error
    [error] = check_wheels.check([*wheels()[:5], wheels("0.3.1")[5]], "0.4.0")
    assert "differ" in error


@pytest.mark.parametrize(
    ("tag", "python"),
    [("0.4.0-rc.1", "0.4.0rc1"), ("0.4.0-rc.0", "0.4.0rc0"), ("1.0.0-alpha.2", "1.0.0a2"),
     ("1.0.0-beta.10", "1.0.0b10")],
)
def test_a_pre_release_is_spelled_as_python_does(tag: str, python: str) -> None:
    assert check_wheels.check(wheels(python), tag) == []


# maturin builds some of these: `-1` as 0.4.0.post1, which pip takes for a final
# release, and `-rc` as 0.4.0rc0. `-rc1` and `-rc01` are other tags than `-rc.1`
# with the same wheel names, so an upload of one would keep the other's wheels.
@pytest.mark.parametrize(
    "version",
    ["0.4.0-test-one", "0.4.0-1", "0.4.0-rc", "0.4.0-dev.1", "0.4.0-rc1", "0.4.0-rc01",
     "0.4.0-rc.01", "0.4.0-alpha2", "0.4.0-beta3"],
)
def test_another_pre_release_is_refused(
    version: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    [error] = check_wheels.check(wheels(), version)
    assert error.startswith(f"{version}: a pre-release is")
    assert run(monkeypatch, "--version", version) == 1
    assert error in capsys.readouterr().err


def run(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["check_wheels.py", *args])
    return check_wheels.main()


def test_the_command_reports_by_its_exit_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in wheels():
        (tmp_path / name).touch()
    assert run(monkeypatch, str(tmp_path)) == 0
    assert run(monkeypatch, str(tmp_path), "--version", "0.4.0") == 0
    assert run(monkeypatch, str(tmp_path), "--version", "0.4.1") == 1
    (tmp_path / wheels()[0]).unlink()
    assert run(monkeypatch, str(tmp_path)) == 1


def test_the_command_checks_a_version_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    assert run(monkeypatch, "--version", "0.4.0-rc.1") == 0
    with pytest.raises(SystemExit):
        run(monkeypatch)


def test_a_missing_directory_says_what_to_do(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(monkeypatch, str(tmp_path / "dist")) == 1
    assert "Dispatch publish-pypi.yml again" in capsys.readouterr().err


def test_a_release_run_checks_the_tag_before_anything_is_built() -> None:
    """A tag PyPI cannot spell must stop the release, not only the PyPI upload."""
    workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/release.yml").read_text())
    steps = workflow["jobs"]["tag"]["steps"]
    names = [step.get("name") for step in steps]
    [at] = [i for i, s in enumerate(steps) if "check_wheels.py" in s.get("run", "")]
    # The script comes from the tag, so the tag's signature is checked first.
    assert names.index("Verify tag signature") < at
    assert steps[at]["run"] == 'python3 .github/scripts/check_wheels.py --version "$VERSION"'
    assert steps[at]["env"] == {"VERSION": "${{ steps.version.outputs.version }}"}
