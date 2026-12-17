"""Tests for npm_packages.py, the last check before an upload to npm, and the upload."""

from __future__ import annotations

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
REPOSITORY = {"type": "git", "url": "git+https://github.com/decdn/decdn.git"}
ROOT = SCRIPT.parents[2]


def tarball(directory: Path, name: str, version: str, without: str = "", **manifest) -> Path:
    files = ["dist/index.js"] if name == MAIN else ["decdn.node"]
    path = directory / f"{name.replace('@', '').replace('/', '-')}-{version}.tgz"
    contents = {file: b"" for file in [*files, "LICENSE-APACHE", "LICENSE-MIT"]}
    manifest = {"name": name, "version": version, "repository": REPOSITORY, **manifest}
    contents["package.json"] = json.dumps(manifest).encode()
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


def workflow(name: str) -> dict:
    return yaml.safe_load((ROOT / ".github/workflows" / name).read_text())


@pytest.mark.parametrize("job", ["build", "load"])
def test_the_workflow_builds_and_loads_each_platform(job) -> None:
    rows = workflow("addons.yml")["jobs"][job]["strategy"]["matrix"]["include"]
    assert sorted(row["platform"] for row in rows) == PLATFORMS


def test_a_release_builds_the_signed_commit() -> None:
    # A build of main can have the release's version, and then nothing else fails.
    for name, job in workflow("addons.yml")["jobs"].items():
        refs = [s["with"].get("ref") for s in job["steps"] if s.get("with", {}).get("path") == "src"]
        assert refs == ["${{ inputs.ref || github.sha }}"], name
    publish = workflow("publish-npm.yml")["jobs"]
    assert publish["packages"]["with"] == {"ref": "${{ needs.prepare.outputs.sha }}"}
    assert publish["prepare"]["outputs"]["sha"] == "${{ steps.signature.outputs.sha }}"


def test_a_platform_that_does_not_load_stops_the_upload() -> None:
    jobs = workflow("addons.yml")["jobs"]
    for job in jobs.values():
        assert not {"if", "continue-on-error"} & job.keys()
        assert all("continue-on-error" not in step for step in job["steps"])
    load = next(s for s in jobs["load"]["steps"] if s.get("name") == "Install and load")
    assert "if" not in load
    assert "&& node smoke.mjs" in load["run"]
    # A build that npm took from the registry would be there.
    assert "test ! -e node_modules/@decdn/client/node_modules" in load["run"]
    for row in jobs["load"]["strategy"]["matrix"]["include"]:
        # The runner's own glibc is newer than the oldest one supported.
        assert row["platform"].startswith("linux-") == ("image" in row)
    publish = workflow("publish-npm.yml")["jobs"]["publish"]
    assert "packages" in publish["needs"]
    assert "if" not in publish


def test_a_change_of_the_workflow_runs_these_tests() -> None:
    steps = workflow("ci.yml")["jobs"]["changes"]["steps"]
    [filters] = [s["with"]["filters"] for s in steps if "scripts:" in str(s.get("with", {}))]
    for path in ["addons.yml", "publish-npm.yml"]:
        assert f".github/workflows/{path}" in yaml.safe_load(filters)["scripts"]
    assert "crates/napi/js/load.ts" in yaml.safe_load(filters)["scripts"]


def test_the_setup_names_each_platform() -> None:
    releasing = (ROOT / "RELEASING.md").read_text()
    listed = re.search(r"for platform in (.*?); do", releasing, re.S)
    assert listed and listed[1].replace("\\", "").split() == PLATFORMS


def test_the_platforms_are_those_the_package_loads() -> None:
    source = (ROOT / "crates/napi/js/load.ts").read_text()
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


@pytest.mark.parametrize("name", [BUILDS[0], MAIN])
@pytest.mark.parametrize(
    "manifest, why",
    [
        # npm refuses the package itself.
        ({"private": True}, "private"),
        # npm refuses its provenance.
        ({"repository": None}, "repository"),
        ({"repository": {"url": "git+https://github.com/decdn/sdk-typescript.git"}}, "repository"),
        # It would go up under another tag.
        ({"publishConfig": {"access": "public", "tag": "beta"}}, "publishConfig"),
    ],
)
def test_a_package_npm_would_refuse_or_misplace_fails(packages, name, manifest, why) -> None:
    directory = packages()
    tarball(
        directory, name, "0.4.0", optionalDependencies=dict.fromkeys(BUILDS, "0.4.0"), **manifest
    )
    [error] = npm_packages.check(directory, "0.4.0")
    assert error.startswith(f"{name}: ") and why in error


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
# An npm whose registry is the file NPM_STATE.
import base64, hashlib, json, os, sys, tarfile
command, spec, *args = sys.argv[1:]
with open(os.environ["NPM_STATE"]) as file:
    state = json.load(file)
state["calls"].append([command, spec, *args])
there = state["packages"]


def end(answer=None):
    with open(os.environ["NPM_STATE"], "w") as file:
        json.dump(state, file)
    sys.exit(answer)


def fail(*lines):
    end("".join(f"npm error {line}\\n" for line in lines))


if command == "view":
    if "NPM_VIEW" in os.environ:
        fail("code " + os.environ["NPM_VIEW"])
    name, _, version = spec[1:].partition("@")
    if version:
        if spec not in there or there[spec]["hidden"]:
            fail("code E404", "404 No match found for version " + version)
        answer = there[spec].get(args[0])
    else:
        assert args[0].startswith("dist-tags.")
        answer = state["tags"].get("@" + name, {}).get(args[0].removeprefix("dist-tags."))
    # As npm does, nothing for a field the package has not.
    if answer is not None:
        print(json.dumps(answer))
elif command == "pack":
    if "NPM_PACK" in os.environ:
        fail("code " + os.environ["NPM_PACK"], "it did not work")
    if spec not in there or there[spec]["hidden"]:
        if spec in there:
            there[spec]["hidden"] -= 1
        fail("code ETARGET", "notarget No matching version found for " + spec + ".")
elif command == "publish":
    with tarfile.open(spec) as tar:
        manifest = json.load(tar.extractfile("package/package.json"))
    name = manifest["name"]
    version = manifest["version"]
    if name == os.environ.get("NPM_FAIL"):
        print("npm verbose http fetch PUT 404", file=sys.stderr)
        print("npm verbose oidc Failed token exchange request with body message: no", file=sys.stderr)
        fail("code " + os.environ.get("NPM_CODE", "E404"), "404 Not Found - PUT")
    if f"{name}@{version}" in there:
        fail("code E409", f'409 Conflict - PUT - Cannot publish over previously staged version "{version}".')
    with open(spec, "rb") as file:
        digest = base64.b64encode(hashlib.sha512(file.read()).digest()).decode()
    there[f"{name}@{version}"] = {
        "dist.integrity": "sha512-" + digest,
        "optionalDependencies": manifest.get("optionalDependencies"),
        "hidden": state["scans"].get(name, 0),
    }
else:
    fail("code EUSAGE")
end()
"""
FOREVER = 10**6


@pytest.fixture
def upload(packages, tmp_path, monkeypatch, capfd):
    """Uploads the packages of `packed` as `version` to an npm.

    - `has`: the packages npm has from an earlier run of the same build.
    - `other`: those it has from elsewhere.
    - `scans`: how often npm says it has not a new version, for each package.
    - `hidden`: the same, for a version of `has` or `other`.
    - `tags`: the dist-tags of each package.

    The clock moves only as the upload sleeps."""
    clock = [0.0]
    monkeypatch.setattr(npm_packages.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        npm_packages.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )
    file = tmp_path / "npm.json"
    npm = tmp_path / "bin/npm"
    npm.parent.mkdir()
    npm.write_text(NPM)
    npm.chmod(0o755)
    monkeypatch.setenv("PATH", f"{npm.parent}:{os.environ['PATH']}")
    monkeypatch.setenv("NPM_STATE", str(file))

    def run(
        version: str = "0.4.0",
        has: list[str] = [],
        other: list[str] = [],
        scans: dict[str, int] = {},
        hidden: dict[str, int] = {},
        tags: dict[str, dict[str, str]] = {},
        packed: str | None = None,
        without: str | None = None,
        **env: str,
    ):
        directory = packages(packed or version)
        if without is not None:
            tarball(directory, without, version).unlink()
        state = {"calls": [], "packages": {}, "tags": tags, "scans": scans}
        for name in [*has, *other]:
            path = directory / f"{name.replace('@', '').replace('/', '-')}-{version}.tgz"
            digest = npm_packages.integrity(path) if name in has else "sha512-other"
            builds = dict.fromkeys(BUILDS, version) if name == MAIN and name in has else None
            state["packages"][f"{name}@{version}"] = {
                "dist.integrity": digest,
                "optionalDependencies": builds,
                "hidden": hidden.get(name, 0),
            }
        file.write_text(json.dumps(state))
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
        run.calls, run.waited = json.loads(file.read_text())["calls"], clock[0]
        result = subprocess.CompletedProcess([], code, stdout, stderr + error)
        return result, [call for call in run.calls if call[0] == "publish"]

    return run


def names(published: list[list[str]], version: str = "0.4.0") -> list[str]:
    return [
        Path(call[1]).name.replace("decdn-client", MAIN, 1).removesuffix(f"-{version}.tgz")
        for call in published
    ]


def annotation(result) -> str:
    """The one error that GitHub shows on the run."""
    [line] = [line for line in result.stderr.splitlines() if line.startswith("::error::")]
    return line


def test_the_main_package_goes_up_last(upload) -> None:
    result, published = upload()
    assert result.returncode == 0, result.stderr
    # Someone who installs it must find the build it depends on.
    assert names(published) == [*BUILDS, MAIN]
    for call in published:
        assert call[2:] == [
            "--access",
            "public",
            "--ignore-scripts",
            "--provenance",
            "--loglevel",
            "verbose",
        ]
        # npm can take a relative path for a repository on GitHub.
        assert Path(call[1]).is_absolute()
    assert "::" not in result.stdout


def test_the_main_package_waits_until_npm_hands_out_each_build(upload) -> None:
    # npm scans a new version before anybody can install it.
    result, published = upload(scans={BUILDS[5]: 20})
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS, MAIN]
    main = next(i for i, call in enumerate(upload.calls) if call[:1] == ["publish"] and MAIN in names([call]))
    packed = [call[1] for call in upload.calls[:main] if call[0] == "pack"]
    assert set(packed) == {f"{name}@0.4.0" for name in BUILDS}
    assert packed.count(f"{BUILDS[5]}@0.4.0") == 21
    assert upload.waited > 60
    # The log says what it waits for, and why.
    assert f"waiting for npm to hand out {BUILDS[5]}@0.4.0 (ETARGET)" in result.stdout


def test_a_build_npm_holds_keeps_the_main_package_back(upload) -> None:
    # Two of them, since they share one limit.
    result, published = upload(scans={BUILDS[2]: 100, BUILDS[5]: FOREVER})
    assert result.returncode == 1
    assert names(published) == BUILDS
    assert f"{BUILDS[5]}@0.4.0" in annotation(result)
    assert "When npm holds a package" in annotation(result)
    assert 30 * 60 <= upload.waited <= 50 * 60


def test_an_upload_npm_never_shows_is_not_a_success(upload) -> None:
    result, published = upload(scans={MAIN: FOREVER})
    assert result.returncode == 1
    assert names(published) == [*BUILDS, MAIN]
    assert f"{MAIN}@0.4.0" in annotation(result)
    assert "When npm holds a package" in annotation(result)


def test_waiting_for_an_npm_that_does_not_work_says_so(upload) -> None:
    result, _ = upload(NPM_PACK="ECONNRESET")
    assert result.returncode == 1
    assert "ECONNRESET" in annotation(result)
    assert "holds" not in annotation(result)
    assert "it did not work" in result.stderr


def test_a_rerun_goes_on_past_a_build_npm_still_scans(upload) -> None:
    # npm does not show it yet, and does not take it again.
    result, published = upload(has=[BUILDS[4]], hidden={BUILDS[4]: 3})
    assert result.returncode == 0, result.stderr
    assert names(published) == [*BUILDS, MAIN]
    assert "::warning::" not in result.stdout


def test_a_rerun_goes_on_past_a_main_package_npm_still_scans(upload) -> None:
    result, _ = upload(has=[*BUILDS, MAIN], hidden={MAIN: 3})
    assert result.returncode == 0, result.stderr


def test_another_main_package_that_npm_still_scans_is_an_error(upload) -> None:
    result, _ = upload(has=BUILDS, other=[MAIN], hidden={MAIN: 3})
    assert result.returncode == 1
    assert f"npm has another package as {MAIN}@0.4.0" in annotation(result)


TAGS = [
    ("0.5.0-rc.1", "0.5.0-rc.2"),
    ("0.5.0-rc.2", "0.5.0-rc.10"),
    ("0.5.0-beta.3", "0.5.0-rc.1"),
    ("0.5.0-rc", "0.5.0-rc.1"),
    ("0.5.0-9", "0.5.0-rc"),
    ("0.5.0-rc.1", "0.5.0"),
    ("0.5.0-rc.1", "0.10.0-rc.1"),
    ("0.5.0", "0.5.1"),
    ("0.9.0", "0.10.0"),
]


@pytest.mark.parametrize("older, newer", TAGS)
def test_a_tag_does_not_move_back(upload, older, newer) -> None:
    tag = "next" if "-" in older else "latest"
    result, published = upload(older, tags={MAIN: {tag: newer}})
    assert result.returncode == 1
    # Not even a build: it could never be finished.
    assert published == []
    assert newer in annotation(result)


def test_the_tag_of_each_build_is_its_own(upload) -> None:
    # Another release can be ahead by a few packages.
    result, published = upload(tags={BUILDS[2]: {"latest": "0.4.1"}})
    assert result.returncode == 1
    assert names(published) == BUILDS[:2]
    assert BUILDS[2] in annotation(result)


@pytest.mark.parametrize("current", ["0.5.0-rc.1", "0.5.0-rc.2", "0.4.0"])
def test_a_tag_moves_on(upload, current) -> None:
    result, published = upload("0.5.0-rc.2", tags={MAIN: {"next": current, "latest": "0.6.0"}})
    assert result.returncode == 0, result.stderr
    assert len(published) == 9


def test_a_release_leaves_next_alone(upload) -> None:
    result, published = upload("0.5.0", tags={MAIN: {"next": "0.6.0-rc.1"}})
    assert result.returncode == 0, result.stderr
    assert all("--tag" not in call for call in published)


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


# Hidden: npm still scans what the other run uploaded.
@pytest.mark.parametrize("hidden", [0, 3])
def test_a_rerun_tells_of_a_build_npm_has_from_another_run(upload, hidden) -> None:
    # A build is not the same bytes twice, so this must not stop the rest.
    result, published = upload(other=[BUILDS[0]], hidden={BUILDS[0]: hidden})
    assert result.returncode == 0, result.stderr
    assert names(published)[-1] == MAIN
    [warning] = [line for line in result.stdout.splitlines() if line.startswith("::warning::")]
    assert f"{BUILDS[0]}@0.4.0" in warning


def test_another_package_under_the_main_name_stops_the_upload(upload) -> None:
    # decdn/sdk-typescript can publish @decdn/client too.
    result, published = upload(other=[MAIN])
    assert result.returncode == 1
    assert published == []
    assert f"{MAIN}@0.4.0" in annotation(result)


def test_a_rerun_of_a_whole_upload_does_nothing(upload) -> None:
    result, published = upload(has=[*BUILDS, MAIN], tags={MAIN: {"latest": "0.4.1"}})
    assert result.returncode == 0, result.stderr
    assert published == []


@pytest.mark.parametrize("code", ["E404", "E401", "ENEEDAUTH"])
def test_a_publisher_npm_does_not_trust_is_named(upload, code) -> None:
    # npm says no more than "Not Found", and why only in its verbose log.
    result, published = upload(NPM_FAIL=BUILDS[4], NPM_CODE=code)
    assert result.returncode == 1
    assert names(published) == BUILDS[:5]
    assert f"trusted publisher of {BUILDS[4]}" in annotation(result)
    assert "oidc Failed token exchange request with body message: no" in result.stdout
    assert "http fetch" not in result.stdout


def test_any_other_refusal_stops_the_upload(upload) -> None:
    result, published = upload(NPM_FAIL=BUILDS[4], NPM_CODE="E422")
    assert result.returncode == 1
    assert names(published) == BUILDS[:5]
    assert f"{BUILDS[4]}@0.4.0" in annotation(result)
    assert "trusted publisher" not in annotation(result)
    assert "E422" in result.stdout


@pytest.mark.parametrize("code", ["ECONNREFUSED", "E429", "E401", "E500"])
def test_an_npm_that_does_not_answer_uploads_nothing(upload, code) -> None:
    result, published = upload(NPM_VIEW=code)
    assert result.returncode == 1
    assert published == []
    assert code in result.stderr
    assert "cannot ask npm" in annotation(result)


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


def test_a_directory_that_is_not_there_fails(tmp_path) -> None:
    result = subprocess.run(
        [sys.executable, SCRIPT, "check", tmp_path / "gone"], capture_output=True, text=True
    )
    assert result.returncode == 1
    assert result.stderr.startswith("error: no packages in ")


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
