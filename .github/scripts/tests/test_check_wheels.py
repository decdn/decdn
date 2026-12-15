"""Tests for check_wheels.py, the last check before an upload to PyPI."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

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
    assert stray in error


def test_another_version_fails() -> None:
    [error] = check_wheels.check(wheels("0.3.1"), "0.4.0")
    assert "0.3.1, not 0.4.0" in error
    [error] = check_wheels.check([*wheels()[:5], wheels("0.3.1")[5]], "0.4.0")
    assert "differ" in error


@pytest.mark.parametrize(
    ("tag", "python"),
    [("0.4.0-rc.1", "0.4.0rc1"), ("0.4.0-rc1", "0.4.0rc1"), ("1.0.0-alpha.2", "1.0.0a2"),
     ("1.0.0-beta.3", "1.0.0b3")],
)
def test_a_pre_release_is_spelled_as_python_does(tag: str, python: str) -> None:
    assert check_wheels.check(wheels(python), tag) == []


def test_a_version_python_cannot_spell_fails() -> None:
    assert check_wheels.check(wheels(), "0.4.0-test-one") == ["0.4.0-test-one has no Python spelling"]


def test_the_command_reports_by_its_exit_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in wheels():
        (tmp_path / name).touch()
    monkeypatch.setattr(sys, "argv", ["check_wheels.py", str(tmp_path), "--version", "0.4.0"])
    assert check_wheels.main() == 0
    (tmp_path / wheels()[0]).unlink()
    assert check_wheels.main() == 1
