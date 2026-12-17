"""Tests for npm_packages.py, the last check before an upload to npm, and the upload."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest
import yaml

SCRIPT = Path(__file__).resolve().parents[1] / "npm_packages.py"
sys.path.insert(0, str(SCRIPT.parent))

import npm_packages

MAIN = "@decdn/client"
PLATFORMS = [
    "darwin-arm64",
    "darwin-x64",
    "linux-arm64-gnu",
    "linux-arm64-musl",
    "linux-x64-gnu",
    "linux-x64-musl",
    "win32-arm64-msvc",
    "win32-x64-msvc",
]
BUILDS = [f"{MAIN}-{platform}" for platform in PLATFORMS]


def tarball(directory: Path, name: str, version: str, without: str = "", **manifest) -> Path:
    files = ["dist/index.js"] if name == MAIN else ["decdn.node"]
    path = directory / f"{name.replace('@', '').replace('/', '-')}-{version}.tgz"
    contents = {file: b"" for file in [*files, "LICENSE-APACHE", "LICENSE-MIT"]}
    contents["package.json"] = json.dumps({"name": name, "version": version, **manifest}).encode()
    with tarfile.open(path, "w:gz") as tar:
        for file, data in contents.items():
            if file != without:
                info = tarfile.TarInfo(f"package/{file}")
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
    return path


@pytest.fixture
def packages(tmp_path: Path):
    """Fills a directory with the nine packages of a version."""

    def fill(version: str = "0.4.0") -> Path:
        directory = tmp_path / "packages"
        directory.mkdir()
        for name in BUILDS:
            tarball(directory, name, version)
        tarball(directory, MAIN, version, optionalDependencies=dict.fromkeys(BUILDS, version))
        return directory

    return fill


def test_the_nine_packages_of_a_release_pass(packages) -> None:
    assert npm_packages.check(packages(), "0.4.0") == []


def test_without_a_version_any_one_version_passes(packages) -> None:
    directory = packages("0.3.1")
    assert npm_packages.check(directory, None) == []
    shutil.copy(tarball(directory, BUILDS[0], "0.3.1"), directory / "again.tgz")
    assert npm_packages.check(directory, None) == [f"{BUILDS[0]}: expected one package, found 2"]


def test_packages_of_two_versions_fail(packages) -> None:
    directory = packages("0.3.1")
    tarball(directory, BUILDS[0], "0.3.1").unlink()
    tarball(directory, BUILDS[0], "0.3.2")
    # npm would take the build of 0.3.1 from the registry.
    [error] = npm_packages.check(directory, None)
    assert "differ in version" in error


@pytest.mark.parametrize("job", ["build", "load"])
def test_the_workflow_builds_and_loads_each_platform(job) -> None:
    workflow = yaml.safe_load((SCRIPT.parents[1] / "workflows/addons.yml").read_text())
    rows = workflow["jobs"][job]["strategy"]["matrix"]["include"]
    assert sorted(row["platform"] for row in rows) == PLATFORMS


def test_the_platforms_are_those_the_package_loads() -> None:
    source = (SCRIPT.parents[2] / "crates/napi/js/load.ts").read_text()
    listed = re.search(r"PLATFORMS = \[(.*?)\]", source, re.S)
    assert listed and re.findall(r'"([^"]+)"', listed[1]) == PLATFORMS


@pytest.mark.parametrize("name", [*BUILDS, MAIN])
def test_a_missing_package_fails(packages, name) -> None:
    directory = packages()
    tarball(directory, name, "0.4.0").unlink()
    assert f"{name}: expected one package, found 0" in npm_packages.check(directory, "0.4.0")


def test_an_empty_directory_fails(tmp_path) -> None:
    assert len(npm_packages.check(tmp_path, "0.4.0")) == 9


def test_anything_else_in_the_directory_fails(packages) -> None:
    directory = packages()
    tarball(directory, "@decdn/client-sunos-x64", "0.4.0")
    (directory / "notes.txt").write_text("")
    errors = npm_packages.check(directory, "0.4.0")
    assert any("client-sunos-x64" in error for error in errors)
    assert any("notes.txt" in error for error in errors)
    assert len(errors) == 2


def test_another_version_fails(packages) -> None:
    errors = npm_packages.check(packages("0.4.1"), "0.4.0")
    assert f"{MAIN} is at 0.4.1, not 0.4.0" in errors
    assert len([error for error in errors if "is at" in error]) == 9


@pytest.mark.parametrize(
    "depends",
    [
        {},
        dict.fromkeys(BUILDS[1:], "0.4.0"),
        dict.fromkeys(BUILDS, "^0.4.0"),
        {**dict.fromkeys(BUILDS, "0.4.0"), "left-pad": "1.0.0"},
    ],
)
def test_the_main_package_names_each_build_at_its_version(packages, depends) -> None:
    directory = packages()
    tarball(directory, MAIN, "0.4.0", optionalDependencies=depends)
    [error] = npm_packages.check(directory, "0.4.0")
    assert error.startswith(f"{MAIN}: optionalDependencies")


@pytest.mark.parametrize(
    "name, without",
    [
        (BUILDS[0], "decdn.node"),
        (BUILDS[0], "LICENSE-MIT"),
        (MAIN, "LICENSE-APACHE"),
        (MAIN, "dist/index.js"),
    ],
)
def test_a_package_without_its_files_fails(packages, name, without) -> None:
    directory = packages()
    tarball(
        directory, name, "0.4.0", without, optionalDependencies=dict.fromkeys(BUILDS, "0.4.0")
    )
    assert npm_packages.check(directory, "0.4.0") == [f"{name}: it has no {without}"]


@pytest.mark.parametrize("version", ["0.4.0", "0.10.0", "1.0.0", "0.4.0-rc.1", "1.0.0-rc1"])
def test_a_release_version_is_taken(version) -> None:
    assert npm_packages.refusal(version) is None


@pytest.mark.parametrize(
    "version, why",
    [
        # `@decdn/client@<0.4` is how to install the HTTP client.
        ("0.3.9", "HTTP client"),
        ("0.0.0", "HTTP client"),
        ("0.3.0-rc.1", "HTTP client"),
        ("v0.4.0", "not a version"),
        ("0.4", "not a version"),
        ("00.4.0", "not a version"),
        # npm drops the build metadata, so two tags would name one version.
        ("0.4.0+build", "not a version"),
        ("0.4.0-", "not a version"),
        ("0.4.0-rc..1", "not a version"),
    ],
)
def test_any_other_version_is_refused(version, why) -> None:
    assert why in (npm_packages.refusal(version) or "")


NPM = """#!/usr/bin/env python3
import json, os, sys
log, has = os.environ["NPM_LOG"], json.loads(os.environ["NPM_HAS"])
args = sys.argv[1:]
with open(log) as file:
    before = [json.loads(line) for line in file]
with open(log, "a") as file:
    file.write(json.dumps(args) + "\\n")
if args[0] == "view" and args[2] == "dist-tags.next":
    if "NPM_NEXT" in os.environ:
        print(json.dumps(os.environ["NPM_NEXT"]))
elif args[0] == "pack":
    # How often npm is asked for NPM_SCANS before it has it.
    asked = sum(call[:2] == args[:2] for call in before)
    if os.environ.get("NPM_SCANS", "none") in args[1] and asked < int(os.environ["NPM_ASKS"]):
        sys.exit("npm error code ETARGET")
elif args[0] == "view":
    spec = args[1]
    if os.environ.get("NPM_VIEW") == "down":
        sys.exit("npm error code ECONNREFUSED")
    if spec in has:
        # As npm does, nothing for a field the package has not.
        if args[2] in has[spec]:
            print(json.dumps(has[spec][args[2]]))
    elif os.environ.get("NPM_VIEW") != "quiet":
        sys.exit("npm error code E404")
elif os.environ.get("NPM_FAIL", "no package") in args[1]:
    sys.exit("npm error code E403")
elif os.environ.get("NPM_HOLDS", "no package") in args[1]:
    sys.exit("npm error 403 You cannot publish over the previously published versions: 0.4.0.")
"""


@pytest.fixture
def upload(packages, tmp_path, monkeypatch, capfd):
    """Uploads the packages of `packed` as `version` to an npm that has the packages
    `has`: the ones it is given, unless they are in `other`. The clock moves only as
    the upload sleeps."""
    clock = [0.0]
    monkeypatch.setattr(npm_packages.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        npm_packages.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )

    def run(
        version: str = "0.4.0",
        has: list[str] = [],
        other: list[str] = [],
        packed: str | None = None,
        without: str | None = None,
        **env: str,
    ):
        directory = packages(packed or version)
        if without is not None:
            tarball(directory, without, version).unlink()
        builds = {"optionalDependencies": dict.fromkeys(BUILDS, version)}
        there = {
            name: {
                "dist.integrity": integrity(directory, name, version),
                **(builds if name == MAIN else {}),
            }
            for name in has
        }
        there |= {name: {"dist.integrity": "sha512-other"} for name in other}
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        npm = bin_dir / "npm"
        npm.write_text(NPM)
        npm.chmod(0o755)
        log = tmp_path / "npm.log"
        log.touch()
        env |= {
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "NPM_LOG": str(log),
            "NPM_HAS": json.dumps({f"{k}@{version}": v for k, v in there.items()}),
        }
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        monkeypatch.chdir(directory.parent)
        monkeypatch.setattr(sys, "argv", ["npm", "upload", directory.name, "--version", version])
        code, error = 0, ""
        try:
            code = npm_packages.main()
        except SystemExit as stop:
            # Python prints such an exit code, and exits with 1.
            code, error = 1, str(stop.code)
        stdout, stderr = capfd.readouterr()
        result = subprocess.CompletedProcess([], code, stdout, stderr + error)
        calls = [json.loads(line) for line in log.read_text().splitlines()]
        run.calls, run.waited = calls, clock[0]
        return result, [call for call in calls if call[0] == "publish"]

    return run


def integrity(directory: Path, name: str, version: str) -> str:
    """The hash npm gives of the tarball of a package."""
    path = directory / f"{name.replace('@', '').replace('/', '-')}-{version}.tgz"
    return "sha512-" + base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode()


def names(published: list[list[str]], version: str = "0.4.0") -> list[str]:
    return [
        Path(call[1]).name.replace("decdn-client", MAIN, 1).removesuffix(f"-{version}.tgz")
        for call in published
    ]


@pytest.mark.parametrize("view", ["", "quiet"])
def test_the_main_package_goes_up_last(upload, view) -> None:
    result, published = upload(NPM_VIEW=view)
    assert result.returncode == 0, result.stderr
    # Someone who installs it must find the build it depends on.
    assert names(published) == [*BUILDS, MAIN]
    for call in published:
        # No tag: npm then refuses to move `latest` back to an older version.
        assert call[2:] == ["--access", "public", "--ignore-scripts"]
        # npm can take a relative path for a repository on GitHub.
        assert Path(call[1]).is_absolute()


def test_the_main_package_waits_until_npm_hands_out_each_build(upload) -> None:
    # npm scans a new version before anybody can install it.
    result, published = upload(NPM_SCANS="linux-x64-musl", NPM_ASKS="20")
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS, MAIN]
    last = [call[1] for call in upload.calls if call[0] == "pack"]
    assert set(last) == {f"{name}@0.4.0" for name in BUILDS}
    assert last.count(f"{MAIN}-linux-x64-musl@0.4.0") == 21
    assert upload.calls[-1][0] == "publish"
    assert upload.waited > 60


def test_a_build_npm_holds_keeps_the_main_package_back(upload) -> None:
    result, published = upload(NPM_SCANS="linux-x64-musl", NPM_ASKS="100000")
    assert result.returncode != 0
    assert names(published) == BUILDS
    assert f"{MAIN}-linux-x64-musl@0.4.0" in result.stderr
    assert "ETARGET" in result.stderr
    assert 30 * 60 <= upload.waited <= 60 * 60


def test_a_rerun_goes_on_past_a_build_npm_still_scans(upload) -> None:
    # npm does not show it yet, and does not take it again.
    result, published = upload(NPM_HOLDS="linux-x64-gnu")
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS, MAIN]


def test_the_main_package_going_up_twice_is_an_error(upload) -> None:
    # What npm has could be the other client.
    result, _ = upload(NPM_HOLDS="decdn-client-0.4.0")
    assert result.returncode != 0
    assert "cannot publish over" in result.stdout


@pytest.mark.parametrize(
    "older, newer",
    [
        ("0.5.0-rc.1", "0.5.0-rc.2"),
        ("0.5.0-rc.2", "0.5.0-rc.10"),
        ("0.5.0-beta.3", "0.5.0-rc.1"),
        ("0.5.0-rc", "0.5.0-rc.1"),
        ("0.5.0-9", "0.5.0-rc"),
        ("0.5.0-rc.1", "0.5.0"),
        ("0.5.0-rc.1", "0.10.0-rc.1"),
    ],
)
def test_next_does_not_move_back(upload, older, newer) -> None:
    result, published = upload(older, NPM_NEXT=newer)
    assert result.returncode != 0
    assert published == []
    assert newer in result.stderr


@pytest.mark.parametrize("current", ["0.5.0-rc.1", "0.5.0-rc.2", "0.4.0"])
def test_next_moves_on(upload, current) -> None:
    result, published = upload("0.5.0-rc.2", NPM_NEXT=current)
    assert result.returncode == 0, result.stderr
    assert len(published) == 9


def test_a_release_leaves_next_alone(upload) -> None:
    result, _ = upload("0.5.0", NPM_NEXT="0.6.0-rc.1")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("version", ["0.5.0-rc.1", "0.5.0-beta.1", "0.5.0-1"])
def test_a_prerelease_does_not_become_latest(upload, version) -> None:
    result, published = upload(version)
    assert result.returncode == 0, result.stderr
    assert len(published) == 9
    for call in published:
        assert call[-2:] == ["--tag", "next"]


def test_a_rerun_uploads_only_what_npm_lacks(upload) -> None:
    result, published = upload(has=BUILDS[:3])
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS[3:], MAIN]
    assert "::warning::" not in result.stdout


def test_a_rerun_tells_of_a_build_npm_has_from_another_run(upload) -> None:
    # A build is not the same bytes twice, so this must not stop the rest.
    result, published = upload(other=[BUILDS[0]])
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS[1:], MAIN]
    [warning] = [line for line in result.stdout.splitlines() if line.startswith("::warning::")]
    assert f"{BUILDS[0]}@0.4.0" in warning


def test_another_package_under_the_main_name_stops_the_upload(upload) -> None:
    # decdn/sdk-typescript can publish @decdn/client too.
    result, published = upload(other=[MAIN])
    assert result.returncode != 0
    assert published == []
    assert f"{MAIN}@0.4.0" in result.stderr


def test_a_rerun_of_a_whole_upload_does_nothing(upload) -> None:
    result, published = upload(has=[*BUILDS, MAIN])
    assert result.returncode == 0, result.stderr
    assert published == []


def test_a_failed_upload_keeps_the_main_package_back(upload) -> None:
    result, published = upload(NPM_FAIL="linux-x64-gnu")
    assert result.returncode != 0
    assert names(published)[-1] == f"{MAIN}-linux-x64-gnu"
    assert MAIN not in names(published)
    assert "@decdn/client-linux-x64-gnu@0.4.0" in result.stderr


def test_an_npm_that_does_not_answer_uploads_nothing(upload) -> None:
    result, published = upload(NPM_VIEW="down")
    assert result.returncode != 0
    assert published == []
    assert "ECONNREFUSED" in result.stderr


def test_a_version_of_the_http_client_is_not_uploaded(upload) -> None:
    result, published = upload("0.3.1")
    assert result.returncode != 0
    assert published == []
    assert "HTTP client" in result.stderr


@pytest.mark.parametrize(
    "packed, without, why",
    [("0.4.1", None, "is at 0.4.1, not 0.4.0"), ("0.4.0", BUILDS[0], "found 0")],
)
def test_a_set_that_does_not_pass_the_check_uploads_nothing(upload, packed, without, why) -> None:
    result, published = upload(packed=packed, without=without)
    assert result.returncode == 1
    assert published == []
    assert why in result.stderr


def test_the_check_reports_by_its_exit_code(packages) -> None:
    directory = packages()

    def run(*args: str) -> int:
        command = [sys.executable, SCRIPT, "check", directory, *args]
        return subprocess.run(command, capture_output=True).returncode

    assert run() == 0
    assert run("--version", "0.4.1") == 1
    tarball(directory, MAIN, "0.4.0").unlink()
    assert run() == 1


def test_a_lost_artifact_says_how_to_build_anew(tmp_path) -> None:
    result = subprocess.run(
        [sys.executable, SCRIPT, "check", tmp_path / "gone"], capture_output=True, text=True
    )
    assert result.returncode == 1
    assert "Dispatch publish-npm.yml again" in result.stderr


def test_a_version_alone_can_be_checked() -> None:
    def run(*args: str) -> int:
        return subprocess.run([sys.executable, SCRIPT, "check", *args], capture_output=True).returncode

    assert run("--version", "0.4.0") == 0
    assert run("--version", "0.3.1") == 1
    assert run() == 2


@pytest.mark.parametrize("args", [["packages"], ["--version", "0.4.0"]])
def test_an_upload_needs_the_packages_and_the_version(args) -> None:
    command = [sys.executable, SCRIPT, "upload", *args]
    assert subprocess.run(command, capture_output=True).returncode == 2
