#!/usr/bin/env python3
"""Check the nine npm packages a release of `@decdn/client` is, and upload them.

The main package holds the JavaScript. It depends on one package for each
platform, which holds the addon, as an optional dependency at its own version,
and npm installs the one that fits. A version on npm can never be replaced, and
a platform whose package is missing installs without an error and fails as it
loads. So `check` wants exactly these nine, whole and at one version. With
--version that version must be the release's. Without a directory, only the
version is checked.

`upload` checks them, and then uploads each one npm does not have: the main
package last, once npm hands out every platform, so nobody installs it without
its build. It ends once npm hands out the main package too. It warns of one that
npm has from another build.

Run: python3 .github/scripts/npm_packages.py check [<dir>] [--version 0.4.0]
     python3 .github/scripts/npm_packages.py upload <dir> --version 0.4.0
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from typing import NoReturn

if sys.version_info < (3, 11):  # the floor every guard under .github/scripts sets
    sys.exit(f"error: python 3.11+ required, found {sys.version.split()[0]}")

MAIN = "@decdn/client"
# PLATFORMS of crates/napi/js/load.ts.
BUILDS = [
    f"{MAIN}-{platform}"
    for platform in (
        "darwin-arm64",
        "darwin-x64",
        "linux-arm64-gnu",
        "linux-arm64-musl",
        "linux-x64-gnu",
        "linux-x64-musl",
        "win32-arm64-msvc",
        "win32-x64-msvc",
    )
]
LICENSES = ["LICENSE-APACHE", "LICENSE-MIT"]
# npm refuses a provenance attestation made in another repository.
REPOSITORY = "git+https://github.com/decdn/decdn.git"
NUMBER = r"(0|[1-9]\d*)"
# npm scans a new version before it hands it out: "typically around five minutes",
# and "up to 15 minutes or more".
SCAN_SECONDS = 45 * 60
ASK_AGAIN_SECONDS = 15
# npm gives one of these for a version it does not hand out, and for one it lacks.
NOT_YET = {"E404", "ETARGET"}
# How often in a row npm can fail in another way before the upload gives up.
FAULTS = 8
# What npm answers a job it does not trust, with no word of the reason.
NOT_TRUSTED = {"E401", "E404", "ENEEDAUTH"}
SEMVER = re.compile(rf"{NUMBER}\.{NUMBER}\.{NUMBER}(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?")


def refusal(version: str) -> str | None:
    """Why `version` is not one to upload, if it is not."""
    m = SEMVER.fullmatch(version)
    if m is None:
        return f"{version} is not a version npm keeps as it is"
    if (int(m[1]), int(m[2])) < (0, 4):
        return f"{version}: {MAIN} before 0.4 is the HTTP client of decdn/sdk-typescript"
    return None


def precedence(version: str) -> tuple:
    """What orders versions as semver does."""
    core, _, pre = version.partition("-")
    # A number is below a word, and a pre-release below its release.
    words = [(0, int(w), "") if w.isdigit() else (1, 0, w) for w in pre.split(".") if w]
    return [int(n) for n in core.split(".")], not pre, words


def read(path: Path) -> tuple[dict, set[str]]:
    """The manifest of the package in the tarball `path`, and its files."""
    with tarfile.open(path, "r:gz") as tar:
        files = {name.removeprefix("package/") for name in tar.getnames()}
        manifest = tar.extractfile("package/package.json")
        assert manifest is not None
        return json.load(manifest), files


def find(directory: Path) -> tuple[dict[str, list[Path]], list[str]]:
    """The tarballs in `directory` of each package, and what else is there."""
    found: dict[str, list[Path]] = {name: [] for name in [*BUILDS, MAIN]}
    errors = []
    for path in sorted(directory.iterdir()):
        name = read(path)[0].get("name") if path.suffix == ".tgz" else None
        if name in found:
            found[name].append(path)
        else:
            errors.append(f"{path.name} is not a package a release uploads")
    return found, errors


def check(directory: Path, version: str | None) -> list[str]:
    """What is wrong with the packages in `directory`."""
    found, errors = find(directory)
    versions = set()
    for name, paths in found.items():
        if len(paths) != 1:
            errors.append(f"{name}: expected one package, found {len(paths)}")
            continue
        manifest, files = read(paths[0])
        at = manifest.get("version")
        versions.add(at)
        if version is not None and at != version:
            errors.append(f"{name} is at {at}, not {version}")
        for file in ["dist/index.js" if name == MAIN else "decdn.node", *LICENSES]:
            if file not in files:
                errors.append(f"{name}: it has no {file}")
        if manifest.get("private"):
            errors.append(f"{name}: it is private, so npm refuses it")
        if (manifest.get("repository") or {}).get("url") != REPOSITORY:
            errors.append(f"{name}: its repository is not {REPOSITORY}")
        if manifest.get("publishConfig", {"access": "public"}) != {"access": "public"}:
            errors.append(f"{name}: its publishConfig sets more than public access")
        if name == MAIN and manifest.get("optionalDependencies") != dict.fromkeys(BUILDS, at):
            errors.append(f"{name}: optionalDependencies are not its builds, each at {at}")
    if version is None and len(versions) > 1:
        errors.append(f"the packages differ in version: {', '.join(sorted(map(str, versions)))}")
    return errors


def integrity(path: Path) -> str:
    """What npm has as `dist.integrity` of the package in the tarball `path`."""
    return f"sha512-{base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode()}"


def stop(why: str, output: str = "") -> NoReturn:
    """Ends the upload. GitHub shows `why` on the run, and `output` in its log."""
    sys.exit(f"{output}\n::error::{why}")


def code(output: str) -> str:
    """The code of the error npm printed."""
    found = re.search(r"^npm error code (\S+)", output, re.MULTILINE)
    return found[1] if found else "an unknown error"


def ask(spec: str, field: str) -> object:
    """What npm has as `field` of the package or version `spec`, or None."""
    asked = subprocess.run(["npm", "view", spec, field, "--json"], capture_output=True, text=True)
    if asked.returncode == 0:
        return json.loads(asked.stdout) if asked.stdout.strip() else None
    if code(asked.stderr) == "E404":
        return None
    stop(f"cannot ask npm about {spec}. Run this again", asked.stdout + asked.stderr)


def guard(name: str, version: str) -> None:
    """Stops if the dist-tag `version` goes under names a higher version."""
    # npm guards `latest` too, but not from a deprecated version, nor when it
    # cannot read the versions. It does not guard `next`.
    tag = "next" if "-" in version else "latest"
    current = ask(name, f"dist-tags.{tag}")
    if current is not None and precedence(str(current)) > precedence(version):
        stop(f"`{tag}` of {name} is {current}, so {version} cannot go up any more")


def publish(path: Path, name: str, version: str) -> None:
    guard(name, version)
    command = ["npm", "publish", str(path)]
    # No script of a package runs.
    command += ["--access", "public", "--ignore-scripts"]
    # npm attests by itself too, but goes on without when it fails to.
    command += ["--provenance"]
    # It says only here why it does not trust this job.
    command += ["--loglevel", "verbose"]
    # A release gets no tag here: npm makes it `latest`.
    if "-" in version:
        command += ["--tag", "next"]
    print(f"uploading {name}@{version}", flush=True)
    done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for line in done.stdout.splitlines():
        if not re.match(r"npm (verbose(?! oidc)|info|http)\b", line):
            print(line, flush=True)
    if done.returncode == 0:
        return
    # npm does not show a version it still scans, nor take it again.
    if "publish over" in done.stdout:
        print(f"npm has {name}@{version}, and does not show it yet", flush=True)
        return
    why = f"{name}@{version} did not go up, nor did what follows it"
    if code(done.stdout) in NOT_TRUSTED:
        why += (
            f". npm does not take this workflow for a trusted publisher of {name}:"
            " RELEASING.md § The npm packages says how to set it"
        )
    stop(why)


def wait_for(names: list[str], version: str) -> None:
    """Returns once npm hands out every package of `names`."""
    end = time.monotonic() + SCAN_SECONDS
    for name in names:
        spec = f"{name}@{version}"
        # It downloads the package, as an install does, and keeps nothing.
        command = ["npm", "pack", spec, "--dry-run", "--prefer-online", "--ignore-scripts"]
        faults = 0
        while True:
            asked = subprocess.run(command, capture_output=True, text=True)
            # What an install reads can be there before what `npm view` reads.
            if asked.returncode == 0 and ask(spec, "dist.integrity") is not None:
                break
            error = "E404" if asked.returncode == 0 else code(asked.stderr)
            faults = 0 if error in NOT_YET else faults + 1
            if faults == FAULTS:
                stop(f"npm cannot hand out {spec}: {error}. Run this again", asked.stderr)
            left = end - time.monotonic()
            if left <= 0:
                stop(
                    f"npm took {spec} and does not hand it out."
                    " RELEASING.md § When npm holds a package says what to do",
                    asked.stderr,
                )
            print(
                f"waiting for npm to hand out {spec} ({error}), {left / 60:.0f} minutes left",
                flush=True,
            )
            time.sleep(ASK_AGAIN_SECONDS)


def check_main(version: str) -> None:
    """Stops if what npm has as the main package is not the one of a release."""
    # decdn/sdk-typescript can publish under this name too.
    main = f"{MAIN}@{version}"
    if ask(main, "optionalDependencies") != dict.fromkeys(BUILDS, version):
        stop(f"npm has another package as {main}")


def compare(path: Path, spec: str) -> None:
    """Warns if what npm has as `spec` is not the package in the tarball `path`."""
    if ask(spec, "dist.integrity") == integrity(path):
        print(f"npm has {spec}", flush=True)
    else:
        print(f"::warning::npm has {spec} from another build, and keeps it", flush=True)


def upload(directory: Path, version: str) -> None:
    paths = {name: found[0].resolve() for name, found in find(directory)[0].items()}
    missing = [name for name in paths if ask(f"{name}@{version}", "dist.integrity") is None]
    if MAIN in missing:
        # Without it the builds are of no use, so this comes before them.
        guard(MAIN, version)
    else:
        check_main(version)
    for name in BUILDS:
        if name in missing:
            publish(paths[name], name, version)
    if missing:
        wait_for(BUILDS, version)
    for name in BUILDS:
        compare(paths[name], f"{name}@{version}")
    if MAIN in missing:
        publish(paths[MAIN], MAIN, version)
        wait_for([MAIN], version)
        check_main(version)
    compare(paths[MAIN], f"{MAIN}@{version}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["check", "upload"])
    parser.add_argument("directory", type=Path, nargs="?")
    parser.add_argument("--version", help="the release's version, as its tag spells it")
    args = parser.parse_args()
    if args.version is None and (args.directory is None or args.command == "upload"):
        parser.error("give the release's --version")
    if args.directory is None and args.command == "upload":
        parser.error("give the directory of the packages")
    refused = None if args.version is None else refusal(args.version)
    if refused is not None:
        print(f"error: {refused}", file=sys.stderr)
        return 1
    if args.directory is None:
        return 0
    if not args.directory.is_dir():
        print(f"error: no packages in {args.directory}", file=sys.stderr)
        return 1
    errors = check(args.directory, args.version)
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    if errors:
        return 1
    if args.command == "upload":
        upload(args.directory, args.version)
    else:
        print("npm packages OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
