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
its build. It warns of one that npm has from another build.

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
NUMBER = r"(0|[1-9]\d*)"
# npm scans a new version before it hands it out: "typically around five minutes",
# and "up to 15 minutes or more".
SCAN_SECONDS = 45 * 60
ASK_AGAIN_SECONDS = 15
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
        if name == MAIN and manifest.get("optionalDependencies") != dict.fromkeys(BUILDS, at):
            errors.append(f"{name}: optionalDependencies are not its builds, each at {at}")
    if version is None and len(versions) > 1:
        errors.append(f"the packages differ in version: {', '.join(sorted(map(str, versions)))}")
    return errors


def ask(spec: str, field: str) -> object:
    """What npm has as `field` of the version `spec` of a package, or None."""
    asked = subprocess.run(["npm", "view", spec, field, "--json"], capture_output=True, text=True)
    if asked.returncode == 0:
        return json.loads(asked.stdout) if asked.stdout.strip() else None
    if "E404" in asked.stderr + asked.stdout:
        return None
    sys.exit(f"{asked.stdout}{asked.stderr}\nerror: cannot ask npm whether it has {spec}")


def publish(path: Path, name: str, version: str) -> None:
    command = ["npm", "publish", str(path)]
    # No script of a package runs.
    command += ["--access", "public", "--ignore-scripts"]
    # A release gets no tag here: npm makes it `latest`, unless it has a higher
    # one, and then refuses. It does not guard another tag.
    if "-" in version:
        command += ["--tag", "next"]
        current = ask(name, "dist-tags.next")
        if current is not None and precedence(str(current)) > precedence(version):
            sys.exit(f"error: `next` of {name} is {current}, which is above {version}")
    print(f"uploading {name}@{version}", flush=True)
    done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    print(done.stdout, flush=True)
    if done.returncode == 0:
        return
    # npm does not show a version it still scans, nor take it again. `@decdn/client`
    # could be the other package of that name.
    if name != MAIN and "publish over" in done.stdout:
        print(f"npm has {name}@{version}, and does not show it yet", flush=True)
        return
    sys.exit(f"error: {name}@{version} did not go up, nor did what follows it")


def wait_for(specs: list[str]) -> None:
    """Returns once npm hands out every package of `specs`."""
    end = time.monotonic() + SCAN_SECONDS
    for spec in specs:
        # It downloads the package, as an install does, and keeps nothing.
        command = ["npm", "pack", spec, "--dry-run", "--prefer-online", "--ignore-scripts"]
        while (asked := subprocess.run(command, capture_output=True, text=True)).returncode != 0:
            if time.monotonic() >= end:
                sys.exit(
                    f"{asked.stderr}\nerror: npm does not hand out {spec}. It may hold it for"
                    f" review. {MAIN} did not go up: run this again once npm has {spec}"
                )
            print(f"waiting for npm to hand out {spec}", flush=True)
            time.sleep(ASK_AGAIN_SECONDS)


def upload(directory: Path, version: str) -> None:
    main = f"{MAIN}@{version}"
    # decdn/sdk-typescript can publish under this name too.
    if ask(main, "dist.integrity") is not None and ask(
        main, "optionalDependencies"
    ) != dict.fromkeys(BUILDS, version):
        sys.exit(f"error: npm has another package as {main}; nothing was uploaded")
    found, _ = find(directory)
    for name in [*BUILDS, MAIN]:
        spec = f"{name}@{version}"
        path = found[name][0].resolve()
        there = ask(spec, "dist.integrity")
        if there is None:
            if name == MAIN:
                wait_for([f"{build}@{version}" for build in BUILDS])
            publish(path, name, version)
            continue
        digest = hashlib.sha512(path.read_bytes()).digest()
        if there == f"sha512-{base64.b64encode(digest).decode()}":
            print(f"npm has {spec} already", flush=True)
        else:
            print(f"::warning::npm has {spec} from another build, and keeps it", flush=True)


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
        print(
            f"error: no packages in {args.directory}: GitHub keeps a run's packages for 7 days."
            " Dispatch publish-npm.yml again to build them anew",
            file=sys.stderr,
        )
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
