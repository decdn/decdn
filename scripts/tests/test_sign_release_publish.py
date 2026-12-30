"""Regression tests for sign-release.sh's signing and publishing steps.

The key-selection tests stop the script at its first network step. These run
it to the end: a scratch repo with a bare `origin`, a tag signed by the
generated key, and `gh` / `minisign` shims that answer the script's calls and
log what they were asked to upload and publish. Image-tag promotion is
skipped, so no docker is needed.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml

from test_sign_release_key_selection import Keyring

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts/sign-release.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("gpg") is None or shutil.which("gpgconf") is None,
    reason="gpg/gpgconf is not installed",
)

# Answers every `gh` call the script makes after the key is chosen, and logs
# each call's argv (one line per call) to $GH_LOG. `release download` stages a
# minimal draft: two archives, their SHA256SUMS, and the image digest and SBOM
# files the script insists on, and a source-commit.txt naming the tag's commit.
# $GH_SOURCE_COMMIT=missing stages no source-commit.txt; any other value is
# written into it in place of the tag's commit. $GH_BLANK_LINE appends a blank
# line to the SHA256SUMS. $GH_RERUN also stages what an earlier run left on the draft: a
# stale linux archive signature by key B, and a signature for an archive the
# draft no longer carries. `release upload` refuses a signature file that does
# not exist, as gh does, and logs each uploaded .minisig with its first line to
# $GH_UPLOAD_LOG.
#
# `run list` answers for release.yml with the runs in $GH_RUNS and for semver.yml
# with those in $GH_SEMVER_RUNS, newest first, by default one that succeeded. As
# gh does, it keeps the fields --json names and prints what --jq makes of them.
# The value `fail` fails the call.
# `run download` writes the run's copy of each named artifact into its own
# directory, as gh does for two names or more, and skips a name it does not have
# without a word. The run's copies equal the draft's files but for these cases:
# $GH_DRAFT_SWAP replaces the draft's linux archive and its SHA256SUMS line
# together, $GH_DRAFT_EDIT names one draft file that gains a trailing space,
# $GH_DRAFT_EXTRA names a file only the draft has,
# $GH_RUN_LACKS names an artifact the run does not have, and
# $GH_RUN_DOWNLOAD=fail fails the download.
GH_SHIM = r"""#!/bin/sh
printf '%s\n' "$*" >> "$GH_LOG"
# Writes the release run's files for tag $2 into directory $1.
stage() {
  dir="$1"; tag="$2"; version="${tag#v}"
  printf 'bytes' > "$dir/decdn-$version-x86_64-unknown-linux-gnu.tar.gz"
  printf 'zip' > "$dir/decdn-$version-x86_64-pc-windows-msvc.zip"
  sums "$dir" "$version"
  zeros=$(printf '0%.0s' $(seq 64))
  # The images are named after $DECDN_REPO, as release.yml pushes them.
  repo="${DECDN_REPO:-decdn/decdn}"
  echo "ghcr.io/$repo-node@sha256:$zeros" > "$dir/decdn-node-image-digest.txt"
  echo "ghcr.io/$repo@sha256:$zeros" > "$dir/decdn-image-digest.txt"
  for img in decdn-node decdn; do
    echo '{}' > "$dir/$img-$version-sbom.spdx.json"
  done
  case "${GH_SOURCE_COMMIT-tag}" in
    missing) ;;
    tag) git rev-parse "refs/tags/$tag^{commit}" > "$dir/source-commit.txt" ;;
    *) printf '%s\n' "$GH_SOURCE_COMMIT" > "$dir/source-commit.txt" ;;
  esac
}
sums() {
  (cd "$1" && sha256sum decdn-$2-x86_64-unknown-linux-gnu.tar.gz \
    decdn-$2-x86_64-pc-windows-msvc.zip > SHA256SUMS)
  [ -n "${GH_BLANK_LINE:-}" ] && echo >> "$1/SHA256SUMS"
  return 0
}
case "$1 $2" in
  "auth status") exit 0 ;;
  "api repos"*)
    git rev-parse "refs/tags/${2##*/}" ;;
  "release view")
    echo "${GH_IS_DRAFT:-true}" ;;
  "release download")
    tag="$3"; out=""
    while [ $# -gt 0 ]; do [ "$1" = "--dir" ] && out="$2"; shift; done
    stage "$out" "$tag"
    if [ -n "${GH_DRAFT_SWAP:-}" ]; then
      printf 'other bytes' > "$out/decdn-$version-x86_64-unknown-linux-gnu.tar.gz"
      sums "$out" "$version"
    fi
    [ -n "${GH_DRAFT_EDIT:-}" ] && printf ' ' >> "$out/$GH_DRAFT_EDIT"
    [ -n "${GH_DRAFT_EXTRA:-}" ] && echo extra > "$out/$GH_DRAFT_EXTRA"
    if [ -n "${GH_RERUN:-}" ]; then
      echo "signed-with:keyB" > "$out/decdn-$version-x86_64-unknown-linux-gnu.tar.gz.minisig"
      echo "signed-with:keyA" > "$out/decdn-$version-aarch64-apple-darwin.tar.gz.minisig"
    fi ;;
  "run list")
    workflow=""; fields=""; filter="."
    while [ $# -gt 0 ]; do
      case "$1" in
        --workflow) workflow="$2"; shift ;;
        --json) fields="$2"; shift ;;
        --jq) filter="$2"; shift ;;
      esac
      shift
    done
    runs='[{"databaseId":4242,"status":"completed","conclusion":"success","url":"https://run/1"}]'
    case "$workflow" in
      release.yml) runs="${GH_RUNS-$runs}" ;;
      semver.yml) runs="${GH_SEMVER_RUNS-$runs}" ;;
      *) echo "gh shim: no workflow $workflow" >&2; exit 9 ;;
    esac
    [ "$runs" = fail ] && { echo "gh shim: no such host" >&2; exit 1; }
    printf '%s' "$runs" | jq -r --arg fields "$fields" \
      "[.[] | with_entries(select(.key as \$k | \$fields | split(\",\") | index(\$k)))] | $filter" ;;
  "run download")
    [ "${GH_RUN_DOWNLOAD:-}" = fail ] && { echo "gh shim: artifact expired" >&2; exit 1; }
    out=""; names=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --dir) out="$2"; shift ;;
        --name=*) names="$names ${1#--name=}" ;;
      esac
      shift
    done
    run=$(mktemp -d)
    stage "$run" "$(git tag --points-at HEAD)"
    for name in $names; do
      [ "$name" = "${GH_RUN_LACKS:-}" ] && continue
      mkdir -p "$out/$name"
      case "$name" in
        release-manifest) cp "$run/SHA256SUMS" "$run/source-commit.txt" "$out/$name/" ;;
        image-*) cp "$run/${name#image-}-image-digest.txt" "$out/$name/" ;;
        sbom-*) cp "$run/${name#sbom-}-$version-sbom.spdx.json" "$out/$name/" ;;
        *) echo "gh shim: no artifact $name" >&2; exit 9 ;;
      esac
    done
    rm -r "$run" ;;
  "release upload")
    for f in "$@"; do
      case "$f" in
        *.minisig|*.asc)
          [ -f "$f" ] || { echo "gh shim: no such file: $f" >&2; exit 8; }
          case "$f" in *.minisig) printf '%s %s\n' "$f" "$(head -n1 "$f")" >> "$GH_UPLOAD_LOG" ;; esac ;;
      esac
    done ;;
  "release edit") [ "${GH_EDIT:-}" != fail ] ;;
  "workflow run")
    [ "${GH_DISPATCH:-}" = fail ] && { echo "gh shim: dispatch refused" >&2; exit 1; }
    exit 0 ;;
  "repo clone")
    # A devops clone whose bump script logs the tag it was given and, with
    # $BUMP_ENV, its environment. $GH_CLONE=fail fails the clone, and
    # $GH_CLONE=empty clones no bump script.
    [ "${GH_CLONE:-}" = fail ] && { echo "gh shim: clone failed" >&2; exit 1; }
    mkdir -p "$4/scripts"
    [ "${GH_CLONE:-}" = empty ] && exit 0
    printf '#!/bin/sh\n[ -n "${BUMP_ENV:-}" ] && env > "$BUMP_ENV"\necho "$1" >> "%s"\n' \
      "$BUMP_LOG" > "$4/scripts/open-decdn-bump.sh"
    chmod +x "$4/scripts/open-decdn-bump.sh" ;;
  *) echo "gh shim: unexpected call: $*" >&2; exit 9 ;;
esac
"""

# Models key identity with a token: a secret key file holds one token line,
# a public key file, or a -P key string, mentions the token of the key it
# belongs to. `minisign -S` writes `signed-with:<token>` for each -m file into
# the file named by -x, else `<file>.minisig`, unless $MINISIGN_FAIL_SIGN is
# set; with $MINISIGN_LEGACY it writes `legacy-signed-with:<token>`, as a
# minisign whose default is the legacy format would. A second line carries the
# trusted comment real minisign writes by default, `file:<name>` among its
# tab-separated fields; $MINISIGN_TRUSTED_COMMENT is a printf format that
# replaces it, with %s the signed file's name. `minisign -V` succeeds
# iff the signature file exists and holds a token, -H is absent or the
# signature is not legacy, and the public key named by -p or -P mentions the
# token, unless $MINISIGN_FAIL_VERIFY is set; with -Q it then prints the
# trusted comment, as minisign does. Logs argv to $MINISIGN_LOG.
MINISIGN_SHIM = r"""#!/bin/sh
printf '%s\n' "$*" >> "$MINISIGN_LOG"
mode="$1"; shift
out=""; sec=""; pub=""; pubkey=""; files=""; prehashed=""; quiet=""
while [ $# -gt 0 ]; do
  case "$1" in
    -H) prehashed=1 ;;
    -Q) quiet=1 ;;
    -x) out="$2"; shift ;;
    -s) sec="$2"; shift ;;
    -p) pub="$2"; shift ;;
    -P) pubkey="$2"; shift ;;
    -m) shift
        while [ $# -gt 0 ] && [ "${1#-}" = "$1" ]; do files="$files $1"; shift; done
        continue ;;
  esac
  shift
done
case "$mode" in
  -S) [ -n "${MINISIGN_FAIL_SIGN:-}" ] && { echo "shim: bad password" >&2; exit 1; }
      prefix="signed-with"; [ -n "${MINISIGN_LEGACY:-}" ] && prefix="legacy-signed-with"
      for f in $files; do
        sig="${out:-$f.minisig}"
        echo "$prefix:$(head -n1 "$sec")" > "$sig"
        # shellcheck disable=SC2059  # the format is the test's input
        printf "trusted comment: ${MINISIGN_TRUSTED_COMMENT:-timestamp:0\tfile:%s\thashed}\n" "$f" >> "$sig"
      done; exit 0 ;;
  -V) [ -n "${MINISIGN_FAIL_VERIFY:-}" ] && { echo "shim: signature mismatch" >&2; exit 1; }
      set -- $files
      sig="${out:-$1.minisig}"
      [ -f "$sig" ] || { echo "shim: no signature file $sig" >&2; exit 1; }
      if [ -n "$prehashed" ] && grep -q '^legacy-signed-with:' "$sig"; then
        echo "Legacy (non-prehashed) signature found" >&2; exit 1
      fi
      tok=$(sed -n 's/^\(legacy-\)\{0,1\}signed-with://p' "$sig")
      [ -n "$tok" ] || { echo "shim: no token in $sig" >&2; exit 1; }
      ok=""
      if [ -n "$pubkey" ]; then
        case "$pubkey" in *"$tok"*) ok=1 ;; esac
      else
        grep -q -- "$tok" "$pub" && ok=1
      fi
      if [ -n "$ok" ]; then
        [ -n "$quiet" ] && sed -n 's/^trusted comment: //p' "$sig"
        exit 0
      fi
      echo "shim: signature by $tok does not match ${pub:-$pubkey}" >&2; exit 1 ;;
  *) exit 9 ;;
esac
"""

KEY_A = "keyA"
KEY_B = "keyB"


def pub_for(token: str) -> str:
    return f"untrusted comment: test key {token}\nRWQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n"


def binstall_manifest(name: str, token: str) -> str:
    """A crate manifest whose binstall signing key is the key with `token`."""
    return (
        f'[package]\nname = "{name}"\n\n'
        "[package.metadata.binstall.signing]\n"
        'algorithm = "minisign"\n'
        f'pubkey = "RWQ-{token}"\n'
        'file = "{ url }.minisig"\n'
    )


class Release(Keyring):
    """A keyring whose scratch repo has a signed tag and a bare origin."""

    @property
    def gh_log(self) -> Path:
        return self.root / "gh.log"

    @property
    def minisign_log(self) -> Path:
        return self.root / "minisign.log"

    @property
    def upload_log(self) -> Path:
        return self.root / "upload.log"

    def env(self) -> dict[str, str]:
        env = super().env()
        env.update(
            GH_LOG=str(self.gh_log),
            MINISIGN_LOG=str(self.minisign_log),
            GH_UPLOAD_LOG=str(self.upload_log),
        )
        return env

    def uploaded_signatures(self) -> dict[str, str]:
        """Each uploaded .minisig's name, mapped to its first line."""
        if not self.upload_log.exists():
            return {}
        return dict(line.split(" ", 1) for line in self.upload_log.read_text().splitlines())

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@decdn.org", *args],
            cwd=self.repo,
            env=self.env(),
            check=True,
            capture_output=True,
        )

    def tag(self, name: str, fpr: str) -> None:
        """Commit the working tree, tag it, and make the tag reachable from a
        bare `origin`. The first call creates the origin."""
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", name)
        self.git("-c", f"user.signingkey={fpr}", "tag", "-s", name, "-m", name)
        origin = self.root / "origin.git"
        if origin.exists():
            self.git("push", "-q", "origin", "HEAD", name)
            return
        subprocess.run(
            ["git", "clone", "-q", "--bare", str(self.repo), str(origin)],
            env=self.env(),
            check=True,
            capture_output=True,
        )
        self.git("remote", "add", "origin", str(origin))

    def publish(self, tag: str, **env: str) -> subprocess.CompletedProcess[str]:
        keys = self.gpg("--armor", "--export", *self.published)
        (self.repo / "KEYS").write_text(keys)
        return subprocess.run(
            ["bash", str(SCRIPT), tag],
            cwd=self.repo,
            env={**self.env(), **env},
            capture_output=True,
            text=True,
            check=False,
        )

    def calls(self, log: Path, prefix: str) -> list[str]:
        if not log.exists():
            return []
        return [line for line in log.read_text().splitlines() if line.startswith(prefix)]


@pytest.fixture
def release() -> Iterator[Release]:
    root = Path(tempfile.mkdtemp(prefix="sp-"))
    ring = Release(root)
    ring.gnupghome.mkdir(mode=0o700)
    ring.bin.mkdir()
    for name, body in (("gh", GH_SHIM), ("minisign", MINISIGN_SHIM)):
        shim = ring.bin / name
        shim.write_text(body)
        shim.chmod(0o755)
    (ring.root / "minisign.key").write_text(f"{KEY_A}\n")
    ring.repo.mkdir()
    (ring.repo / "crates" / "cli").mkdir(parents=True)
    (ring.repo / "crates" / "cli" / "minisign.pub").write_text(pub_for(KEY_A))
    (ring.repo / "crates" / "cli" / "Cargo.toml").write_text(binstall_manifest("decdn-cli", KEY_A))
    (ring.repo / "crates" / "node").mkdir()
    (ring.repo / "crates" / "node" / "Cargo.toml").write_text(
        binstall_manifest("decdn-node", KEY_A)
    )
    # A crate with no binstall key, which the key lookup skips.
    (ring.repo / "crates" / "lib").mkdir()
    (ring.repo / "crates" / "lib" / "Cargo.toml").write_text('[package]\nname = "lib"\n')
    subprocess.run(["git", "init", "-q"], cwd=ring.repo, env=ring.env(), check=True)
    try:
        yield ring
    finally:
        subprocess.run(["gpgconf", "--kill", "all"], env=ring.env(), check=False)
        shutil.rmtree(root, ignore_errors=True)


def output(result: subprocess.CompletedProcess[str]) -> str:
    return result.stdout + result.stderr


def test_a_stable_release_is_minisigned_uploaded_and_published(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode == 0, output(result)
    # One minisign run, so one password prompt, signs SHA256SUMS and every
    # archive.
    signs = release.calls(release.minisign_log, "-S")
    assert len(signs) == 1, signs
    assert signs[0].endswith(
        "-m SHA256SUMS decdn-0.0.0-x86_64-unknown-linux-gnu.tar.gz "
        "decdn-0.0.0-x86_64-pc-windows-msvc.zip"
    ), signs
    verifies = release.calls(release.minisign_log, "-V")
    assert len(verifies) == 3, verifies
    # Only the prehashed format, the one self-update and binstall accept.
    assert all(" -H " in f" {line} " for line in verifies), verifies
    # Verified against the public key read out of the tag's tree, not the
    # secret key's own public half.
    assert "-p " in verifies[0] and "/minisign.pub" in verifies[0], verifies
    # Each archive against the binstall key the crates name at the tag.
    for archive, line in zip(
        ("x86_64-unknown-linux-gnu.tar.gz", "x86_64-pc-windows-msvc.zip"), verifies[1:]
    ):
        assert f"-P RWQ-{KEY_A}" in line, verifies
        assert f"-m decdn-0.0.0-{archive} -x decdn-0.0.0-{archive}.minisig" in line, verifies
    assert "signed SHA256SUMS.minisig (crates/cli/minisign.pub)" in result.stdout
    assert "signed 2 archives for cargo binstall" in result.stdout
    uploads = release.calls(release.gh_log, "release upload")
    assert len(uploads) == 1 and "SHA256SUMS.minisig" in uploads[0], uploads
    assert "SHA256SUMS.asc" in uploads[0]
    # The commit binding is signed alongside the manifest.
    assert "source-commit.txt.asc" in uploads[0], uploads
    assert "==> Checking the draft was built from v0.0.0" in result.stdout
    assert "decdn-0.0.0-x86_64-unknown-linux-gnu.tar.gz.minisig" in uploads[0], uploads
    assert "decdn-0.0.0-x86_64-pc-windows-msvc.zip.minisig" in uploads[0], uploads
    # The uploaded archive signatures are the ones this run wrote.
    assert release.uploaded_signatures() == {
        "SHA256SUMS.minisig": f"signed-with:{KEY_A}",
        "decdn-0.0.0-x86_64-unknown-linux-gnu.tar.gz.minisig": f"signed-with:{KEY_A}",
        "decdn-0.0.0-x86_64-pc-windows-msvc.zip.minisig": f"signed-with:{KEY_A}",
    }
    assert "unrecognised signature" not in result.stderr
    edits = release.calls(release.gh_log, "release edit")
    assert len(edits) == 1 and "--draft=false" in edits[0], edits
    assert "--prerelease" not in edits[0]


def test_a_prerelease_is_published_as_one(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0-rc1", fpr)

    result = release.publish("v0.0.0-rc1")

    assert result.returncode == 0, output(result)
    edits = release.calls(release.gh_log, "release edit")
    assert len(edits) == 1 and "--prerelease" in edits[0], edits


def test_a_stable_release_opens_the_devops_bump(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    bump_log = release.root / "bump.log"

    result = release.publish("v0.0.0", DECDN_SKIP_DEVOPS_BUMP="0", BUMP_LOG=str(bump_log))

    assert result.returncode == 0, output(result)
    assert release.calls(release.gh_log, "repo clone decdn/devops"), output(result)
    assert bump_log.read_text().splitlines() == ["v0.0.0"]


# In the order the script starts them.
UPLOADS = [
    ("publish-crates.yml", "crates.io"),
    ("publish-pypi.yml", "PyPI"),
    ("publish-npm.yml", "npm"),
]


@pytest.mark.parametrize("tag", ["v0.0.0", "v0.0.0-rc1"])
def test_publishing_dispatches_every_upload_on_main(release, tag):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag(tag, fpr)

    result = release.publish(tag)

    assert result.returncode == 0, output(result)
    calls = release.calls(release.gh_log, "workflow run")
    assert calls == [
        f"workflow run {workflow} --repo decdn/decdn --ref main -f tag={tag}"
        for workflow, _ in UPLOADS
    ]
    # The release is out of draft before an upload starts.
    log = release.gh_log.read_text().splitlines()
    edit = next(i for i, line in enumerate(log) if line.startswith("release edit"))
    assert log.index(calls[0]) > edit


@pytest.mark.parametrize("workflow", [workflow for workflow, _ in UPLOADS])
def test_each_upload_is_a_workflow_that_takes_a_tag(workflow):
    text = (Path(__file__).resolve().parents[2] / ".github/workflows" / workflow).read_text()
    assert "  workflow_dispatch:\n    inputs:\n      tag:\n" in text


def test_a_failed_dispatch_only_warns_and_says_how_to_retry(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_DISPATCH="fail")

    assert result.returncode == 0, output(result)
    # One failure does not stop the others.
    assert len(release.calls(release.gh_log, "workflow run")) == len(UPLOADS)
    for workflow, registry in UPLOADS:
        retry = f"gh workflow run {workflow} --repo decdn/decdn --ref main -f tag=v0.0.0"
        assert f"the {registry} upload did NOT start" in result.stderr, output(result)
        # Said at the failure, and again last.
        assert result.stderr.count(retry) == 2
    assert result.stderr.rstrip().endswith(retry)


@pytest.mark.parametrize("env", [{"GH_IS_DRAFT": "false"}, {"GH_EDIT": "fail"}])
def test_a_stop_before_the_uploads_says_how_to_start_them(release, env):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", **env)

    assert result.returncode != 0, output(result)
    assert not release.calls(release.gh_log, "workflow run")
    for workflow, _ in UPLOADS:
        assert f"gh workflow run {workflow} --repo decdn/decdn --ref main -f tag=v0.0.0" in result.stderr


def test_the_skip_switch_opens_no_devops_bump(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", DECDN_SKIP_DEVOPS_BUMP="1")

    assert result.returncode == 0, output(result)
    assert not release.calls(release.gh_log, "repo clone")
    assert "Skipping devops's decdn bump (DECDN_SKIP_DEVOPS_BUMP is set)" in result.stdout


def test_a_fork_opens_no_devops_bump(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", DECDN_SKIP_DEVOPS_BUMP="0", DECDN_REPO="fork/decdn")

    assert result.returncode == 0, output(result)
    assert not release.calls(release.gh_log, "repo clone")
    assert "fork/decdn is not decdn/decdn" in result.stdout


def test_the_bump_runs_without_registry_tokens_and_leaves_no_clone(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    tmp = release.root / "tmp"
    tmp.mkdir()
    bump_env = release.root / "bump.env"

    result = release.publish(
        "v0.0.0",
        DECDN_SKIP_DEVOPS_BUMP="0",
        BUMP_LOG=str(release.root / "bump.log"),
        BUMP_ENV=str(bump_env),
        CARGO_REGISTRY_TOKEN="secret-a",
        CARGO_REGISTRIES_PRIVATE_TOKEN="secret-b",
        UNRELATED_CONTROL="kept",
        TMPDIR=str(tmp),
    )

    assert result.returncode == 0, output(result)
    env = bump_env.read_text()
    assert "secret-a" not in env and "secret-b" not in env
    assert "UNRELATED_CONTROL=kept" in env
    assert list(tmp.iterdir()) == []


@pytest.mark.parametrize(
    ("clone", "message"),
    [
        ("fail", "could not clone decdn/devops"),
        ("empty", "has no executable scripts/open-decdn-bump.sh"),
    ],
)
def test_a_devops_clone_without_a_bump_only_warns(release, clone, message):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", DECDN_SKIP_DEVOPS_BUMP="0", GH_CLONE=clone)

    assert result.returncode == 0, output(result)
    assert message in result.stderr, output(result)


def test_a_failed_devops_bump_only_warns(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    # A bump script that cannot log its tag exits non-zero.
    result = release.publish(
        "v0.0.0", DECDN_SKIP_DEVOPS_BUMP="0", BUMP_LOG=str(release.root / "no" / "bump.log")
    )

    assert result.returncode == 0, output(result)
    assert "devops's scripts/open-decdn-bump.sh exited" in result.stderr, output(result)


def test_a_prerelease_opens_no_devops_bump(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0-rc1", fpr)

    result = release.publish("v0.0.0-rc1", DECDN_SKIP_DEVOPS_BUMP="0")

    assert result.returncode == 0, output(result)
    assert not release.calls(release.gh_log, "repo clone")
    assert "v0.0.0-rc1 is a pre-release" in result.stdout


def test_a_manifest_signature_no_committed_key_verifies_is_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", MINISIGN_FAIL_VERIFY="1")

    assert result.returncode != 0
    assert "not signed by a key the decdn binary trusts" in result.stderr, output(result)
    assert "minisign said: shim: signature mismatch" in result.stderr, output(result)
    assert not release.calls(release.gh_log, "release upload")
    assert not release.calls(release.gh_log, "release edit")


def head(release: Release) -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=release.repo,
        env=release.env(),
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def assert_nothing_signed(release: Release, result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode != 0
    assert "signed SHA256SUMS" not in result.stdout, output(result)
    assert not release.calls(release.minisign_log, "-S")
    assert not release.calls(release.gh_log, "release upload")
    assert not release.calls(release.gh_log, "release edit")


def test_a_draft_built_from_another_commit_is_refused(release):
    # The draft and the run agree with each other, and both name a commit the
    # tag does not.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.git("commit", "-q", "--allow-empty", "-m", "built")
    built = head(release)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_SOURCE_COMMIT=built)

    assert_nothing_signed(release, result)
    assert f"the draft was built from '{built}', but v0.0.0 names {head(release)}" in (
        result.stderr
    ), output(result)


def test_a_draft_without_a_source_commit_is_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_SOURCE_COMMIT="missing")

    assert_nothing_signed(release, result)
    assert "expected asset source-commit.txt is missing from the draft" in result.stderr, output(
        result
    )


def test_a_source_commit_with_a_second_line_is_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_SOURCE_COMMIT=f"{head(release)}\n{'0' * 40}")

    assert_nothing_signed(release, result)
    assert "source-commit.txt has more than one line" in result.stderr, output(result)


def test_the_draft_is_compared_with_the_run_that_built_the_tag(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode == 0, output(result)
    # The run of release.yml that the push of this tag started, at the commit
    # the tag names. A run of another event, workflow, tag or commit vouches for
    # nothing here.
    lists = [c for c in release.calls(release.gh_log, "run list") if "release.yml" in c]
    assert len(lists) == 1, lists
    words = f" {lists[0]} "
    for want in (
        "--repo decdn/decdn",
        "--workflow release.yml",
        "--event push",
        "--branch v0.0.0",
        f"--commit {head(release)}",
    ):
        assert f" {want} " in words, lists
    # Only the small files: the archives are covered by SHA256SUMS.
    downloads = release.calls(release.gh_log, "run download")
    assert len(downloads) == 1, downloads
    assert downloads[0].startswith("run download 4242 --repo decdn/decdn "), downloads
    assert re.findall(r"--name=(\S+)", downloads[0]) == [
        "release-manifest",
        "image-decdn-node",
        "sbom-decdn-node",
        "image-decdn",
        "sbom-decdn",
    ], downloads


def run_json(run_id: int, status: str, conclusion: str) -> dict[str, object]:
    return {
        "databaseId": run_id,
        "status": status,
        "conclusion": conclusion,
        "url": f"https://run/{run_id}",
    }


@pytest.mark.parametrize(
    ("runs", "message"),
    [
        ("[]", "no release.yml run"),
        ("fail", "could not list the release.yml runs"),
        # The newest run fills the draft, so an older success does not count.
        (
            json.dumps([run_json(7, "in_progress", ""), run_json(6, "completed", "success")]),
            "release run 7 has not finished (in_progress)",
        ),
        (
            json.dumps([run_json(7, "completed", "failure"), run_json(6, "completed", "success")]),
            "release run 7 ended with 'failure'",
        ),
    ],
)
def test_a_tag_whose_newest_run_did_not_succeed_is_refused(release, runs, message):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_RUNS=runs)

    assert_nothing_signed(release, result)
    assert message in result.stderr, output(result)
    # Known before the draft's archives are downloaded.
    assert not release.calls(release.gh_log, "release download")


def test_a_passed_semver_run_raises_no_warning(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode == 0, output(result)
    assert "Semver" not in result.stderr, output(result)
    lists = [c for c in release.calls(release.gh_log, "run list") if "semver.yml" in c]
    assert len(lists) == 1, lists
    for want in ("--repo decdn/decdn", "--branch v0.0.0", f"--commit {head(release)}"):
        assert f" {want} " in f" {lists[0]} ", lists


@pytest.mark.parametrize(
    ("runs", "message"),
    [
        ("[]", "found no Semver run for v0.0.0"),
        ("fail", "found no Semver run for v0.0.0"),
        (json.dumps([run_json(9, "completed", "failure")]), "completed failure: https://run/9"),
        (json.dumps([run_json(9, "in_progress", "")]), "in_progress: https://run/9"),
    ],
)
def test_a_semver_run_that_did_not_pass_warns_before_signing(release, runs, message):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_SEMVER_RUNS=runs)

    assert result.returncode == 0, output(result)
    assert message in result.stderr, output(result)


@pytest.mark.parametrize(
    "name",
    [
        "install.sh",
        ".hidden",
        "decdn-0.0.0-x86_64-unknown-linux-gnu.tgz",
        "a file with spaces",
        # Not a name SHA256SUMS lists, although it is part of one.
        "decdn-0.0.0-x86_64-unknown-linux-gnu",
    ],
)
def test_a_draft_file_the_run_did_not_build_is_refused(release, name):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_DRAFT_EXTRA=name)

    assert_nothing_signed(release, result)
    assert "the draft holds files release run 4242 did not build:" in result.stderr, output(result)
    assert f"  {name}\n" in result.stderr, output(result)


def test_an_archive_replaced_together_with_its_checksum_is_refused(release):
    # The draft is consistent with itself, so only the run's copy tells.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_DRAFT_SWAP="1")

    assert_nothing_signed(release, result)
    assert "the draft's SHA256SUMS is not the file release run 4242 built" in (
        result.stderr
    ), output(result)


@pytest.mark.parametrize(
    "name",
    [
        "source-commit.txt",
        "decdn-node-image-digest.txt",
        "decdn-node-0.0.0-sbom.spdx.json",
        "decdn-image-digest.txt",
        "decdn-0.0.0-sbom.spdx.json",
    ],
)
def test_a_signed_file_that_differs_from_the_runs_is_refused(release, name):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_DRAFT_EDIT=name)

    assert_nothing_signed(release, result)
    assert f"the draft's {name} is not the file release run 4242 built" in result.stderr, output(
        result
    )


@pytest.mark.parametrize(
    ("artifact", "name"),
    [
        ("release-manifest", "SHA256SUMS"),
        ("image-decdn", "decdn-image-digest.txt"),
        ("sbom-decdn-node", "decdn-node-0.0.0-sbom.spdx.json"),
    ],
)
def test_a_run_without_one_of_the_artifacts_is_refused(release, artifact, name):
    # `gh run download` succeeds when at least one of the names it was given
    # exists.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_RUN_LACKS=artifact)

    assert_nothing_signed(release, result)
    assert f"release run 4242 has no {name} in its {artifact} artifact" in result.stderr, output(
        result
    )


def test_a_failed_artifact_download_is_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_RUN_DOWNLOAD="fail")

    assert_nothing_signed(release, result)
    assert "could not download the artifacts of release run 4242" in result.stderr, output(result)


def test_release_yml_uploads_the_artifacts_the_script_compares():
    workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/release.yml").read_text())
    uploads = {
        step["with"]["name"]: step["with"]
        for job in workflow["jobs"].values()
        for step in job["steps"]
        if step.get("uses", "").startswith("actions/upload-artifact@")
    }
    # upload-artifact keeps paths relative to the deepest directory all of an
    # artifact's files share, so a second path in another directory would move
    # the file the script reads.
    paths = {
        "release-manifest": ["artifacts/SHA256SUMS", "artifacts/source-commit.txt"],
        "image-${{ matrix.target }}": ["image/${{ matrix.target }}-image-digest.txt"],
        "sbom-${{ matrix.target }}": [
            "${{ matrix.target }}-${{ needs.tag.outputs.version }}-sbom.spdx.json"
        ],
    }
    for name, want in paths.items():
        assert uploads[name]["path"].strip().splitlines() == want, name
        assert uploads[name]["if-no-files-found"] == "error", name
        # The repository's retention, 90 days, applies.
        assert "retention-days" not in uploads[name], name
        # A re-run job leaves one artifact of each name, the newest.
        assert uploads[name]["overwrite"] is True, name


def test_a_failed_minisign_stops_before_any_upload(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", MINISIGN_FAIL_SIGN="1")

    assert result.returncode != 0
    assert "failed to minisign SHA256SUMS" in result.stderr, output(result)
    assert not release.calls(release.gh_log, "release upload")


def test_a_placeholder_key_in_the_tag_tree_is_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    (release.repo / "crates" / "cli" / "minisign.pub").write_text(
        "untrusted comment: PLACEHOLDER decdn self-update key; replace before a release\n"
        "RWQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n"
    )
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "placeholder" in result.stderr.lower(), output(result)
    assert not release.calls(release.minisign_log, "-S")
    assert not release.calls(release.gh_log, "release upload")


def test_the_keys_come_from_the_tag_tree_not_the_working_tree(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    # A second key added after the tag is not one the released binary embeds.
    extra = release.repo / "crates" / "cli" / "minisign-next.pub"
    extra.write_text(pub_for(KEY_B))

    result = release.publish("v0.0.0")

    assert result.returncode == 0, output(result)
    verifies = release.calls(release.minisign_log, "-V")
    assert all("minisign-next.pub" not in line for line in verifies), verifies


def test_a_relative_minisign_key_path_is_resolved_before_signing(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    (release.repo / "my.key").write_text(f"{KEY_A}\n")

    # Relative to the directory the script is run from; the script changes
    # directory before it signs.
    result = release.publish("v0.0.0", DECDN_MINISIGN_KEY="my.key")

    assert result.returncode == 0, output(result)
    signs = release.calls(release.minisign_log, "-S")
    assert len(signs) == 1 and f"-s {release.repo}/my.key" in signs[0], signs


def test_a_key_new_in_this_release_may_not_sign_it(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    # The next release introduces key B. Installed binaries hold only key A,
    # so B cannot sign the release that introduces it.
    (release.repo / "crates" / "cli" / "minisign-b.pub").write_text(pub_for(KEY_B))
    release.tag("v0.0.1", fpr)
    key_b = release.root / "b.key"
    key_b.write_text(f"{KEY_B}\n")

    result = release.publish("v0.0.1", DECDN_MINISIGN_KEY=str(key_b))

    assert result.returncode != 0
    assert "v0.0.0" in result.stderr and "not trusted by" in result.stderr, output(result)
    assert not release.calls(release.gh_log, "release upload")

    # Key A, which every installed binary trusts, signs it.
    result = release.publish("v0.0.1")

    assert result.returncode == 0, output(result)
    assert "signed SHA256SUMS.minisig (crates/cli/minisign.pub)" in result.stdout


def test_a_missing_minisign_key_is_refused_before_signing(release):
    release.gen_key("Maintainer <me@decdn.org>", publish=True)
    (release.root / "minisign.key").unlink()

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "DECDN_MINISIGN_KEY" in result.stderr, output(result)
    assert "==> Signing as" not in result.stdout


def test_no_committed_public_key_is_refused_before_signing(release):
    release.gen_key("Maintainer <me@decdn.org>", publish=True)
    (release.repo / "crates" / "cli" / "minisign.pub").unlink()

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "crates/cli/minisign*.pub" in result.stderr, output(result)
    assert "==> Signing as" not in result.stdout


def test_archives_the_binstall_key_cannot_verify_are_refused(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    # The crates name key B; key A signs, and passes the SHA256SUMS.minisig checks.
    for crate, name in (("cli", "decdn-cli"), ("node", "decdn-node")):
        (release.repo / "crates" / crate / "Cargo.toml").write_text(binstall_manifest(name, KEY_B))
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "does not verify under the binstall signing key" in result.stderr, output(result)
    assert "cargo binstall would refuse every archive" in result.stderr
    assert not release.calls(release.gh_log, "release upload")
    assert not release.calls(release.gh_log, "release edit")


def test_crates_naming_different_binstall_keys_are_refused_before_signing(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    (release.repo / "crates" / "node" / "Cargo.toml").write_text(
        binstall_manifest("decdn-node", KEY_B)
    )
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "name 2 different binstall signing keys" in result.stderr, output(result)
    # Before either passphrase prompt: nothing is GPG-signed or minisigned.
    assert "signed SHA256SUMS" not in result.stdout
    assert not release.calls(release.minisign_log, "-S")
    assert not release.calls(release.gh_log, "release upload")


def test_no_binstall_key_at_the_tag_is_refused_before_signing(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    for crate in ("cli", "node"):
        (release.repo / "crates" / crate / "Cargo.toml").write_text('[package]\nname = "x"\n')
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0")

    assert result.returncode != 0
    assert "names a [package.metadata.binstall.signing] pubkey" in result.stderr, output(result)
    assert "signed SHA256SUMS" not in result.stdout
    assert not release.calls(release.minisign_log, "-S")


def test_the_binstall_key_comes_from_the_tag_tree_not_the_working_tree(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)
    # Edited after the tag: crates.io serves the tag's Cargo.toml, not this.
    (release.repo / "crates" / "cli" / "Cargo.toml").write_text(
        binstall_manifest("decdn-cli", KEY_B)
    )

    result = release.publish("v0.0.0")

    assert result.returncode == 0, output(result)
    verifies = release.calls(release.minisign_log, "-V")
    assert all(f"RWQ-{KEY_B}" not in line for line in verifies), verifies


def test_legacy_format_signatures_are_refused(release):
    # A minisign that signs in the legacy format by default: the signatures
    # verify without -H, but neither self-update nor binstall accepts them.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", MINISIGN_LEGACY="1")

    assert result.returncode != 0
    assert "Legacy (non-prehashed) signature found" in result.stderr, output(result)
    assert not release.calls(release.gh_log, "release upload")


LINUX = "decdn-0.0.0-x86_64-unknown-linux-gnu.tar.gz"
WINDOWS = "decdn-0.0.0-x86_64-pc-windows-msvc.zip"


@pytest.mark.parametrize(
    "comment",
    [
        # No `file:` field at all, as a custom `-t` comment would write.
        "decdn release",
        # Another archive's name: the signature a rollback would reuse.
        f"timestamp:0\tfile:{WINDOWS}\thashed",
        # A name that only starts with the archive's.
        "timestamp:0\tfile:%s.bak\thashed",
        # A field that only ends with `file:<archive>`.
        "timestamp:0\told-file:%s\thashed",
    ],
)
def test_a_signature_that_does_not_name_its_archive_is_refused(release, comment):
    # binstall accepts a valid signature under any archive name, so the
    # trusted comment is all a person verifying by hand can check it against.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", MINISIGN_TRUSTED_COMMENT=comment)

    assert result.returncode != 0
    assert f"{LINUX}.minisig has the trusted comment '" in result.stderr, output(result)
    assert f"which does not name {LINUX}." in result.stderr, output(result)
    assert not release.calls(release.gh_log, "release upload")


def test_a_file_field_alone_names_the_archive(release):
    # The field at both edges of the comment, with no tab on either side.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", MINISIGN_TRUSTED_COMMENT="file:%s")

    assert result.returncode == 0, output(result)


def test_a_rerun_uploads_only_the_signatures_it_wrote(release):
    # The draft carries an earlier run's stale signature for the linux archive
    # and a signature for an archive it no longer carries.
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_RERUN="1")

    assert result.returncode == 0, output(result)
    uploaded = release.uploaded_signatures()
    assert uploaded["decdn-0.0.0-x86_64-unknown-linux-gnu.tar.gz.minisig"] == (
        f"signed-with:{KEY_A}"
    ), uploaded
    assert "decdn-0.0.0-aarch64-apple-darwin.tar.gz.minisig" not in uploaded, uploaded
    assert (
        "unrecognised signature: decdn-0.0.0-aarch64-apple-darwin.tar.gz.minisig" in result.stderr
    ), output(result)
    assert "unrecognised signature: decdn-0.0.0-x86_64" not in result.stderr


def test_a_blank_line_in_sha256sums_names_no_archive(release):
    fpr = release.gen_key("Maintainer <me@decdn.org>", publish=True)
    release.tag("v0.0.0", fpr)

    result = release.publish("v0.0.0", GH_BLANK_LINE="1")

    assert result.returncode == 0, output(result)
    signs = release.calls(release.minisign_log, "-S")
    assert signs[0].endswith("decdn-0.0.0-x86_64-pc-windows-msvc.zip"), signs
