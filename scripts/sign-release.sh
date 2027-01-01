#!/usr/bin/env bash
# Signs and publishes a release draft staged by .github/workflows/release.yml.
#
# The workflow builds the archives, both container images and their SBOMs,
# but signs nothing and publishes nothing — the GitHub Release is left as a
# draft and every image manifest is pushed untagged. This script is the human
# step: a maintainer verifies what CI produced, holds the draft's files to the
# copies the release run keeps as its own artifacts, signs them with their own
# GPG key, promotes the image tags, and publishes. There is no signing key in
# Actions secrets.
#
# Usage:  scripts/sign-release.sh v0.1.2
#
# Environment:
#   DECDN_REPO            override the owner/repo (default: decdn/decdn)
#   DECDN_SIGNING_KEY     key to sign with. Unset, the script uses the one
#                         secret key with a live @decdn.org uid that is
#                         published in KEYS, else the one secret key published
#                         in KEYS; two or more candidates stop the script.
#                         gpg.conf's default-key is not read. Whatever it
#                         resolves to must be published in KEYS.
#   DECDN_MINISIGN_KEY    the minisign secret key that signs SHA256SUMS for
#                         `decdn self-update` and each archive for
#                         `cargo binstall` (default: ~/.minisign/minisign.key).
#                         Its public half must be one of crates/cli/minisign*.pub,
#                         the keys the released binary embeds, and the `pubkey`
#                         the binstall crates name at the tag.
#   DECDN_SKIP_IMAGE_TAGS set to 1 to publish without creating ANY pullable
#                         image tag — the release then ships with only the
#                         signed digests in the *-image-digest.txt files
#   DECDN_SKIP_DOCKERHUB  set to 1 to tag on GHCR only, skipping the Docker Hub
#                         mirror and overview (implied by DECDN_SKIP_IMAGE_TAGS)
#   DECDN_DOCKERHUB_REPO  the Docker Hub counterpart of DECDN_REPO (default:
#                         DECDN_REPO). The images are <it>-node and <it>.
#   DECDN_DOCKERHUB_USERNAME, DECDN_DOCKERHUB_TOKEN
#                         a Docker Hub personal access token for the overview
#                         push, when the `docker login` credential is not one
#                         the Hub API accepts (see dockerhub-description.py)
#   DECDN_SKIP_DEVOPS_BUMP
#                         set to 1 to not open decdn/devops's decdn bump PR
#                         after the release is published
#
# Once the release is published, the script dispatches
# .github/workflows/publish-crates.yml, publish-pypi.yml and publish-npm.yml on
# main, which upload the crates to crates.io, the Python package to PyPI and the
# Node.js package to npm through trusted publishing, and prints the commands that
# find the runs.
#
# Re-running is safe at any point before the release is published: signatures
# are re-uploaded with --clobber and the tag promotion is idempotent. Once the
# release is out of draft the script refuses to run again.
set -euo pipefail

TAG="${1:?tag required, e.g. v0.1.2}"
VERSION="${TAG#v}"
REPO="${DECDN_REPO:-decdn/decdn}"
# Derived from $REPO by default. Hard-defaulting this to `decdn/decdn` would
# mean a DECDN_REPO=<fork> rehearsal promotes GHCR tags on the fork while
# pushing `latest` to the PRODUCTION Docker Hub repositories — which the
# maintainer is logged in to, so it would succeed silently.
DOCKERHUB_REPO="${DECDN_DOCKERHUB_REPO:-${REPO}}"
SIGNING_KEY="${DECDN_SIGNING_KEY:-}"

die() { echo "error: $*" >&2; exit 1; }

# Both are `<owner>/<name>`. A bare namespace (`DECDN_DOCKERHUB_REPO=hubuser`)
# would pass every check below and fail only at the Docker Hub mirror, after
# the GHCR tags are promoted.
[[ "$REPO" == */* ]] || die "DECDN_REPO must be <owner>/<repo>, got '$REPO'"
[[ "$DOCKERHUB_REPO" == */* ]] ||
  die "DECDN_DOCKERHUB_REPO must be <namespace>/<repo> (e.g. decdn/decdn), got '$DOCKERHUB_REPO'"

# The images, keyed by Dockerfile stage. The stage name is also the prefix of
# the image's release assets: <stage>-image-digest.txt and
# <stage>-<version>-sbom.spdx.json. `decdn-node` (daemon + CLI) carries a
# `-node` suffix; `decdn` (CLI only) takes the repository's own name, as the
# binary does. IMAGES and GHCR_IMAGE must match the `target:` / `image:` pairs
# of release.yml's docker matrix, which is what wrote the digest files;
# .github/scripts/check-image-name.sh enforces that.
IMAGES=( "decdn-node" "decdn" )
declare -A GHCR_IMAGE=(
  [decdn-node]="ghcr.io/${REPO}-node"
  [decdn]="ghcr.io/${REPO}"
)
declare -A DOCKERHUB_IMAGE=(
  [decdn-node]="docker.io/${DOCKERHUB_REPO}-node"
  [decdn]="docker.io/${DOCKERHUB_REPO}"
)

# The files a GPG signature covers. SHA256SUMS transitively covers every
# archive, so the archives carry no individual .asc. Each archive does carry a
# .minisig, for `cargo binstall`, which never reads SHA256SUMS (see ARCHIVES
# below). source-commit.txt names the commit the release run built, and its
# signature binds every other signed file to that commit.
SIGN_TARGETS=( "SHA256SUMS" "source-commit.txt" )
for img in "${IMAGES[@]}"; do
  SIGN_TARGETS+=( "${img}-image-digest.txt" "${img}-${VERSION}-sbom.spdx.json" )
done

# Where release.yml's run keeps its own copy of each of those files: the
# artifact's name, keyed by file. test_sign_release_publish.py holds the names
# to the workflow's.
MANIFEST_ARTIFACT="release-manifest"
declare -A ARTIFACT_OF=(
  [SHA256SUMS]="$MANIFEST_ARTIFACT"
  [source-commit.txt]="$MANIFEST_ARTIFACT"
)
ARTIFACTS=( "$MANIFEST_ARTIFACT" )
for img in "${IMAGES[@]}"; do
  ARTIFACT_OF[${img}-image-digest.txt]="image-${img}"
  ARTIFACT_OF[${img}-${VERSION}-sbom.spdx.json]="sbom-${img}"
  ARTIFACTS+=( "image-${img}" "sbom-${img}" )
done

# DECDN_DOCKERHUB_REPO names the base repository, and the node image appends
# `-node` to it. A value that already ends in `-node` would mirror the node
# image to `<it>-node` and the CLI image onto the node repository's `latest`,
# and the digest check would pass, because it compares against what was just
# pushed.
[[ "$DOCKERHUB_REPO" != *-node ]] || die \
  "DECDN_DOCKERHUB_REPO is the base repository (e.g. decdn/decdn), not the -node one: got '$DOCKERHUB_REPO'"

# Every image needs a name on both registries, and no two images may share one.
declare -A SEEN_TARGET=()
for img in "${IMAGES[@]}"; do
  [[ -n "${GHCR_IMAGE[$img]:-}" && -n "${DOCKERHUB_IMAGE[$img]:-}" ]] ||
    die "no registry mapping for image $img"
  for t in "${GHCR_IMAGE[$img]}" "${DOCKERHUB_IMAGE[$img]}"; do
    [[ -z "${SEEN_TARGET[$t]:-}" ]] || die "two images map to $t"
    SEEN_TARGET[$t]=1
  done
done

# `1`/`true`/`yes` enable, `0`/`false`/`no`/empty do not, anything else is a
# typo and stops the script. A bare `[[ -n ]]` test would make
# DECDN_SKIP_DOCKERHUB=0 mean "skip" — the opposite of what someone typing 0
# intends — and DECDN_SKIP_IMAGE_TAGS=0 would ship a release with no pullable
# image tag at all.
enabled() {
  local name="$1" value="${2:-}"
  case "${value,,}" in
    ''|0|false|no) return 1 ;;
    1|true|yes)    return 0 ;;
    *) die "$name must be 1/true/yes or 0/false/no, got '$value'" ;;
  esac
}

SKIP_IMAGE_TAGS=""
if enabled DECDN_SKIP_IMAGE_TAGS "${DECDN_SKIP_IMAGE_TAGS:-}"; then
  SKIP_IMAGE_TAGS=1
fi
# Skipping every tag necessarily skips the mirror: there would be nothing to
# mirror, and pushing an untagged copy to a second registry helps nobody.
SKIP_DOCKERHUB="$SKIP_IMAGE_TAGS"
if enabled DECDN_SKIP_DOCKERHUB "${DECDN_SKIP_DOCKERHUB:-}"; then
  SKIP_DOCKERHUB=1
fi
# Parsed here, before anything is signed: the bump runs after the release is
# published and must not exit non-zero.
SKIP_DEVOPS_BUMP=""
if enabled DECDN_SKIP_DEVOPS_BUMP "${DECDN_SKIP_DEVOPS_BUMP:-}"; then
  SKIP_DEVOPS_BUMP=1
fi

# ---- preconditions -------------------------------------------------------

for tool in gh gpg git sha256sum minisign cmp; do
  command -v "$tool" >/dev/null || die "$tool not found on PATH"
done

gh auth status >/dev/null 2>&1 || die "gh is not authenticated; run \`gh auth login\`"

REPO_ROOT=$(git rev-parse --show-toplevel) || die "not inside a git repository"
KEYS_FILE="$REPO_ROOT/KEYS"
[[ -f "$KEYS_FILE" ]] || die "KEYS not found at $KEYS_FILE"

# The second signature on SHA256SUMS: minisign, for `decdn self-update`. The
# binary trusts only the public keys committed as crates/cli/minisign*.pub, so
# the secret key used here must be one of theirs, and the check below runs
# against those files rather than the key's own public half.
MINISIGN_KEY="${DECDN_MINISIGN_KEY:-$HOME/.minisign/minisign.key}"
[[ -f "$MINISIGN_KEY" ]] || die \
  "minisign secret key not found at $MINISIGN_KEY (set DECDN_MINISIGN_KEY).
See RELEASING.md § The minisign keys."
# Absolute before the download step changes directory, or a relative path
# that just passed the check above fails to open when it is used.
[[ "$MINISIGN_KEY" == /* ]] || MINISIGN_KEY="$PWD/$MINISIGN_KEY"
MINISIGN_PUBS=( "$REPO_ROOT"/crates/cli/minisign*.pub )
[[ -f "${MINISIGN_PUBS[0]}" ]] || die \
  "no crates/cli/minisign*.pub in the repository; the binary would trust no release key"

# Registry auth is the likeliest runtime failure (PATs expire) and the tag
# promotion is the last step, so check it up front rather than after signing.
if [[ -z "$SKIP_IMAGE_TAGS" ]]; then
  command -v docker >/dev/null ||
    die "docker not found on PATH (set DECDN_SKIP_IMAGE_TAGS=1 to skip tag promotion)"
  docker buildx version >/dev/null 2>&1 ||
    die "docker buildx not available (set DECDN_SKIP_IMAGE_TAGS=1 to skip tag promotion)"

  # A warning, not a die: some credential setups (per-registry `credHelpers`,
  # external tooling) keep no `auths` entry, so a miss here is not proof of a
  # missing login. Docker Hub is the second registry and
  # the newer requirement, so it is the one worth flagging early — an operator
  # who has only ever run `docker login ghcr.io` gets told now rather than
  # after the signatures are already uploaded.
  if [[ -z "$SKIP_DOCKERHUB" ]] &&
     ! grep -q 'index\.docker\.io' "${DOCKER_CONFIG:-$HOME/.docker}/config.json" 2>/dev/null; then
    echo "warning: no Docker Hub credentials found in the docker config." >&2
    echo "         Run \`docker login docker.io\`, or set DECDN_SKIP_DOCKERHUB=1" >&2
    echo "         to tag on GHCR only." >&2
  fi
  # The overview push only warns when it fails, so a missing python3 only warns
  # too. Said now, so it can be installed before anything is signed.
  if [[ -z "$SKIP_DOCKERHUB" ]] && ! command -v python3 >/dev/null; then
    echo "warning: python3 not found on PATH; the Docker Hub overview push" >&2
    echo "         will fail. The mirror itself does not need it." >&2
  fi
fi

# A gpg home containing ONLY the published maintainer keys. Key selection reads
# it to learn which keys are published, and both the tag signature and the
# signatures produced below are verified against it rather than the personal
# keyring: verifying against your own keyring only proves you can read a
# signature you already trust, which was never in doubt. This is the question
# consumers will actually ask. It is a full home rather than a bare keyring file
# so `git verify-tag` can use it via GNUPGHOME.
KEYS_HOME=$(mktemp -d)
chmod 700 "$KEYS_HOME"
# Single EXIT trap for the whole script — a second `trap ... EXIT` later would
# replace this one and leak the key home. WORKDIR does not exist yet, hence the
# :- guard. BUMP_DIRS holds only directories this script made with mktemp.
BUMP_DIRS=()
cleanup() {
  local rc=$? dir
  rm -rf "$KEYS_HOME"
  for dir in ${BUMP_DIRS[@]+"${BUMP_DIRS[@]}"}; do rm -rf "$dir"; done
  if [[ -n "${WORKDIR:-}" ]]; then
    if (( rc == 0 )); then
      rm -rf "$WORKDIR"
    else
      # Keep the artifacts on failure: a checksum mismatch or a bad signature
      # is exactly when the operator needs to look at the bytes, and
      # re-downloading costs several hundred megabytes.
      echo "artifacts kept for inspection: $WORKDIR" >&2
    fi
  fi
}
trap cleanup EXIT
gpg --homedir "$KEYS_HOME" --import "$KEYS_FILE" >/dev/null 2>&1 ||
  die "KEYS is not a valid OpenPGP keyring"

# gpg's stderr from the key listings below, shown when one fails. It lives in
# KEYS_HOME so the EXIT trap removes it.
GPG_ERR="$KEYS_HOME/list.err"

# Reads a `gpg --with-colons` key listing on stdin and prints the primary-key
# fingerprint of each key. Only the `fpr` right after a `sec`/`pub` record is
# taken: gpg emits one per subkey too, and a subkey would otherwise be mistaken
# for a second key.
primary_fprs() {
  awk -F: '/^(sec|pub):/ {want = 1} /^fpr:/ && want {if ($10 != "") print $10; want = 0}'
}

# Like primary_fprs, but prints only keys that can sign today: field 2 is not
# `r`/`e`/`i`/`d` (revoked, expired, invalid, disabled) and field 12 holds `S`,
# which gpg sets only while some part of the key is able to sign.
#
# With the argument `decdn`, a key must also carry a uid that is not revoked or
# expired and whose email is a @decdn.org address. The email is the one gpg's
# own `<address>` lookup uses: the text inside the uid's first `<…>`, whatever
# follows it, or the whole uid when it has no `<…>`. It must be one address
# with nothing around it, matched case-insensitively and anchored at both ends,
# so `decdn.org.example`, `notdecdn.org`, `eu.decdn.org`, `Name me@decdn.org`
# and `Name <me@example.com> <me@decdn.org>` do not qualify.
signing_fprs() {
  awk -F: -v decdn="${1:-}" '
    function flush() { if (fpr != "" && (hit || !decdn)) print fpr }
    /^(sec|pub):/ {
      flush(); fpr = ""; hit = 0; want = 1
      usable = ($2 !~ /^[reid]$/ && $12 ~ /S/)
      next
    }
    /^fpr:/ && want { if (usable) fpr = $10; want = 0; next }
    /^uid:/ && $2 !~ /^[re]$/ {
      email = tolower($10)
      if (match(email, /<[^<>]*>/)) email = substr(email, RSTART + 1, RLENGTH - 2)
      if (email ~ /^[^@<> \t]+@decdn\.org$/) hit = 1
    }
    END { flush() }
  '
}

# Every key KEYS publishes that can sign today. A key that KEYS marks revoked or
# expired is left out even when the local copy still looks live: consumers
# import KEYS, so its view of the key is the one that counts.
KEYS_LISTING=$(gpg --homedir "$KEYS_HOME" --list-keys --with-colons 2>"$GPG_ERR") ||
  die "gpg could not list the keys in KEYS:
$(<"$GPG_ERR")"
declare -A PUBLISHED=()
while read -r f; do
  PUBLISHED[$f]=1
done < <(signing_fprs <<<"$KEYS_LISTING")

# Reads fingerprints on stdin and prints those that are in PUBLISHED.
published_only() {
  local f
  while read -r f; do
    if [[ -n "${PUBLISHED[$f]:-}" ]]; then
      printf '%s\n' "$f"
    fi
  done
}

# Resolve the signing key to a full fingerprint, in this order:
#   1. DECDN_SIGNING_KEY, when set.
#   2. The one secret key that can sign, has a live @decdn.org uid and is
#      published in KEYS. A maintainer keyring usually holds a personal key as
#      well, so this rule keeps keyring order out of the choice.
#   3. The one secret key that can sign and is published in KEYS, whatever its
#      uids.
# Two or more candidates at step 2 or 3 stop the script. Taking the first would
# guess which published key to sign with, by keyring order. gpg.conf's
# default-key is not read: DECDN_SIGNING_KEY is how to name a key.
if [[ -n "$SIGNING_KEY" ]]; then
  SECRET_LISTING=$(gpg --list-secret-keys --with-colons "$SIGNING_KEY" 2>"$GPG_ERR") ||
    die "no gpg secret key matches DECDN_SIGNING_KEY '$SIGNING_KEY':
$(<"$GPG_ERR")"
  # Every match counts here, usable or not: the question is which key the
  # operator named, and an unusable one fails the KEYS check below instead.
  mapfile -t SECRET_FPRS < <(primary_fprs <<<"$SECRET_LISTING")
  (( ${#SECRET_FPRS[@]} > 0 )) ||
    die "no gpg secret key matches DECDN_SIGNING_KEY '$SIGNING_KEY'"

  # gpg substring-matches uids, so a loose DECDN_SIGNING_KEY can select more
  # than one key. Taking the first silently signs the release with a key the
  # operator did not name — which the KEYS check below would not catch, since
  # it only asks whether the key is *a* published maintainer key.
  (( ${#SECRET_FPRS[@]} == 1 )) ||
    die "DECDN_SIGNING_KEY '$SIGNING_KEY' is ambiguous — it matches ${#SECRET_FPRS[@]} secret keys:
$(printf '  %s\n' "${SECRET_FPRS[@]}")
Use a full fingerprint."
  FPR="${SECRET_FPRS[0]}"
  KEY_SOURCE="DECDN_SIGNING_KEY"
else
  # With no argument, gpg exits 0 and prints nothing on an empty keyring, and
  # also when gpg-agent is not running. The exit status only catches gpg itself
  # failing, so an empty listing is checked on its own.
  SECRET_LISTING=$(gpg --list-secret-keys --with-colons 2>"$GPG_ERR") ||
    die "gpg could not list your secret keys:
$(<"$GPG_ERR")"
  [[ -n "$SECRET_LISTING" ]] ||
    die "gpg lists no secret keys (is gpg-agent running, and is GNUPGHOME right?)"

  mapfile -t DECDN_FPRS < <(signing_fprs decdn <<<"$SECRET_LISTING" | published_only)
  (( ${#DECDN_FPRS[@]} <= 1 )) ||
    die "found ${#DECDN_FPRS[@]} @decdn.org secret keys published in KEYS:
$(printf '  %s\n' "${DECDN_FPRS[@]}")
Set DECDN_SIGNING_KEY to the full fingerprint of the one to sign with."

  if (( ${#DECDN_FPRS[@]} == 1 )); then
    FPR="${DECDN_FPRS[0]}"
    KEY_SOURCE="decdn.org key from KEYS"
  else
    mapfile -t CANDIDATES < <(signing_fprs <<<"$SECRET_LISTING" | published_only)
    case ${#CANDIDATES[@]} in
      1)
        FPR="${CANDIDATES[0]}"
        KEY_SOURCE="only secret key in KEYS"
        ;;
      0)
        mapfile -t SECRET_FPRS < <(primary_fprs <<<"$SECRET_LISTING")
        die "none of your secret keys is published in KEYS and able to sign:
$(printf '  %s\n' "${SECRET_FPRS[@]}")
Consumers follow SECURITY.md and would reject a signature from any of them. Add
your public key to KEYS first (RELEASING.md § One-time setup)."
        ;;
      *)
        die "found ${#CANDIDATES[@]} secret keys published in KEYS:
$(printf '  %s\n' "${CANDIDATES[@]}")
Set DECDN_SIGNING_KEY to the full fingerprint of the one to sign with."
        ;;
    esac
  fi
fi

# Steps 2 and 3 only ever pick a published key; this is the check that holds
# DECDN_SIGNING_KEY to the same rule.
[[ -n "${PUBLISHED[$FPR]:-}" ]] || die \
  "signing key $FPR is not published in KEYS, or KEYS marks it revoked or expired.
Consumers follow SECURITY.md and would reject this signature. Add your public
key to KEYS first (RELEASING.md § One-time setup), or point DECDN_SIGNING_KEY
at a key that is already there."

echo "==> Signing as $FPR ($KEY_SOURCE)"

# The local tag must match origin's. `git fetch --tags` does NOT update a tag
# that already exists locally, so without --force a stale or re-cut local tag
# verifies happily while the artifacts being signed were built from a different
# commit.
git fetch --tags --force origin >/dev/null 2>&1 ||
  die "cannot reach origin to confirm the tag"
git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null ||
  die "tag $TAG does not exist"

# Verified against KEYS, not your own keyring — otherwise a tag signed by any
# key you happen to have imported would pass, while consumers following
# SECURITY.md would reject the release it produced.
echo "==> Verifying $TAG"
GNUPGHOME="$KEYS_HOME" git verify-tag "$TAG" ||
  die "$TAG is not signed by a key published in KEYS"

LOCAL_TAG=$(git rev-parse "refs/tags/${TAG}^{commit}")
REMOTE_TAG=$(gh api "repos/${REPO}/git/ref/tags/${TAG}" --jq .object.sha) ||
  die "tag $TAG not found on $REPO"
# An annotated tag's ref points at the tag object; dereference to the commit.
REMOTE_COMMIT=$(git rev-parse "${REMOTE_TAG}^{commit}")
[[ "$LOCAL_TAG" == "$REMOTE_COMMIT" ]] || die \
  "local tag $TAG ($LOCAL_TAG) differs from ${REPO}'s ($REMOTE_COMMIT).
The draft was built from that tag, so signing now would vouch for artifacts you
have not verified. Reconcile the tags first.
Note the fetch above used the git remote \`origin\`, while this compares against
the GitHub API for $REPO; if DECDN_REPO points somewhere your origin does not,
reconcile those first."

# What starts the uploads by hand, for a release that went out without them.
START_UPLOADS="  gh workflow run publish-crates.yml --repo $REPO --ref main -f tag=$TAG
  gh workflow run publish-pypi.yml --repo $REPO --ref main -f tag=$TAG
  gh workflow run publish-npm.yml --repo $REPO --ref main -f tag=$TAG"

IS_DRAFT=$(gh release view "$TAG" --repo "$REPO" --json isDraft --jq .isDraft) || die \
  "could not read release $TAG from $REPO.
Either the workflow has not created the draft yet, or gh cannot reach GitHub.
Check: gh release view $TAG --repo $REPO"
case "$IS_DRAFT" in
  true) ;;
  false) die "release $TAG is already published, so there is nothing to sign.
If its crates.io, PyPI or npm upload did not start, start it (repeating one is safe):
$START_UPLOADS" ;;
  *) die "unexpected isDraft value from gh: '$IS_DRAFT' (expected true or false)" ;;
esac

# The run that built the tag: the newest one the push of this tag started at the
# commit the tag names. Its artifacts are what the draft is compared with below.
# An older success does not count, because a newer run that is still going, or
# that failed, may have replaced half of the draft.
RUN=$(gh run list --repo "$REPO" --workflow release.yml --event push \
  --branch "$TAG" --commit "$LOCAL_TAG" --limit 1 \
  --json databaseId,status,conclusion \
  --jq '.[0] // empty | "\(.databaseId) \(.status) \(.conclusion)"') ||
  die "could not list the release.yml runs of $REPO"
[[ -n "$RUN" ]] || die \
  "no release.yml run for $TAG at $LOCAL_TAG; the draft cannot be checked without it.
Check: gh run list --repo $REPO --workflow release.yml --branch $TAG"
read -r RUN_ID RUN_STATUS RUN_CONCLUSION <<< "$RUN"
[[ "$RUN_STATUS" == completed ]] || die \
  "release run $RUN_ID has not finished ($RUN_STATUS). Wait for it, then retry:
  gh run watch $RUN_ID --repo $REPO"
[[ "$RUN_CONCLUSION" == success ]] || die \
  "release run $RUN_ID ended with '$RUN_CONCLUSION', so the draft may be incomplete.
See gh run view $RUN_ID --repo $REPO, then RELEASING.md § Recovery."

# Whether the release keeps the API promise its version number makes. It only
# warns: semver.yml installs the newest tools on every run, so it can fail for a
# reason that says nothing about the release.
SEMVER=$(gh run list --repo "$REPO" --workflow semver.yml --event push \
  --branch "$TAG" --commit "$LOCAL_TAG" --limit 1 \
  --json status,conclusion,url \
  --jq '.[0] // empty | "\(.url) \(.status) \(.conclusion)"') || SEMVER=""
read -r SEMVER_URL SEMVER_RESULT <<< "$SEMVER"
if [[ -z "$SEMVER" ]]; then
  echo "warning: found no Semver run for $TAG, so nothing says whether it breaks a public API." >&2
elif [[ "$SEMVER_RESULT" != "completed success" ]]; then
  echo "warning: the Semver run for $TAG did not pass, $SEMVER_RESULT: $SEMVER_URL" >&2
  echo "Read it before you publish (RELEASING.md § Signing and publishing)." >&2
fi

# ---- download and check --------------------------------------------------

# Picked up by the EXIT trap installed above; kept on failure so the operator
# can inspect the bytes rather than re-download them.
WORKDIR=$(mktemp -d)

echo "==> Downloading $TAG assets"
gh release download "$TAG" --repo "$REPO" --dir "$WORKDIR" ||
  die "could not download the draft's assets; is the workflow still running?"

echo "==> Downloading the artifacts of release run $RUN_ID"
RUN_DIR="$WORKDIR/release-run"
gh run download "$RUN_ID" --repo "$REPO" --dir "$RUN_DIR" \
  "${ARTIFACTS[@]/#/--name=}" ||
  die "could not download the artifacts of release run $RUN_ID. Retry.
If they have expired, which they do after 90 days, that run can no longer be
re-run either: cut the release again (RELEASING.md § Recovery)."

cd "$WORKDIR"

for f in "${SIGN_TARGETS[@]}"; do
  [[ -f "$f" ]] || die "expected asset $f is missing from the draft.
The release workflow's \`attach\` job uploads each *-image-digest.txt and
*-sbom.spdx.json, after \`Docker image (<stage>)\` pushes the image and
\`SBOM (<stage>)\` scans it; \`upload-assets\` uploads SHA256SUMS and
source-commit.txt. Re-run the failed jobs, then retry."
done

# A draft can change after the run fills it, and one whose archive and SHA256SUMS
# line were replaced together still agrees with itself, so the run's own
# artifacts are the reference. Each file a signature covers must be the one the
# run built, byte for byte; the manifest checks below then tie every archive to
# that run.
echo "==> Comparing the draft with release run $RUN_ID"
for f in "${SIGN_TARGETS[@]}"; do
  built="$RUN_DIR/${ARTIFACT_OF[$f]}/$f"
  # `gh run download` skips a name the run does not have when it finds another.
  [[ -f "$built" ]] || die \
    "release run $RUN_ID has no $f in its ${ARTIFACT_OF[$f]} artifact.
Re-run all of its jobs, then retry. GitHub allows that for 30 days; an older
release is cut again (RELEASING.md § Recovery)."
  cmp -s -- "$built" "$f" || die \
    "the draft's $f is not the file release run $RUN_ID built.
DO NOT sign it. Either something other than that run wrote to the draft, or the
run was started again after this script read it (gh run view $RUN_ID --repo $REPO).
Compare $WORKDIR/$f
   with $built, then see RELEASING.md § Recovery."
done

# The run writes the commit it built into source-commit.txt, and the comparison
# above proved the draft carries that file. One line, equal to the tag's commit,
# or nothing is signed: this signature is what binds the release to a commit.
echo "==> Checking the draft was built from $TAG ($LOCAL_TAG)"
[[ $(grep -c '' source-commit.txt) -le 1 ]] ||
  die "source-commit.txt has more than one line"
SOURCE_COMMIT=$(tr -d '\r' < source-commit.txt | head -n1)
[[ "$SOURCE_COMMIT" == "$LOCAL_TAG" ]] || die \
  "the draft was built from '$SOURCE_COMMIT', but $TAG names $LOCAL_TAG.
Signing now would vouch for another commit's artifacts under $TAG.
Delete the draft and the tag and cut the release again (RELEASING.md § Recovery)."

# --strict, because without it a malformed line is only a warning: a truncated
# or mangled entry would scroll past amid a wall of OK lines and that archive
# would ship covered by nothing.
echo "==> Checking SHA256SUMS against the downloaded archives"
sha256sum --strict --check SHA256SUMS || die \
  "SHA256SUMS does not match the assets attached to the draft.
The release is corrupt or was tampered with. DO NOT re-run this script.
Delete the draft and the tag and cut the release again (RELEASING.md § Recovery)."

# `sha256sum --check` only answers "does every file the manifest names hash
# correctly?" — never "does the manifest name every file being published?".
# Without this, a manifest covering 8 of 10 archives verifies clean and gets
# signed as if it were complete.
echo "==> Checking every published archive is covered by the manifest"
uncovered=()
for a in ./*.tar.gz ./*.zip; do
  [[ -e "$a" ]] || continue
  grep -qF -- "  ${a#./}" SHA256SUMS || uncovered+=("${a#./}")
done
(( ${#uncovered[@]} == 0 )) || die \
  "these published archives are not covered by SHA256SUMS: ${uncovered[*]}
Signing would vouch for a release whose manifest is incomplete.
Re-run the upload-assets job, then retry."

# Publishing the draft publishes every file on it, so a file no signature covers
# would go out under the release's name. An unknown signature is not one of
# them: it vouches for nothing on the draft, and the upload step warns of it.
echo "==> Checking the draft holds no other file"
declare -A KNOWN=()
while IFS= read -r f; do
  KNOWN[$f]=1
done < <(printf '%s\n' "${SIGN_TARGETS[@]}"; awk 'NF {print $2}' SHA256SUMS)
extra=()
while IFS= read -r -d '' f; do
  f="${f#./}"
  [[ "$f" == *.asc || "$f" == *.minisig || -n "${KNOWN[$f]:-}" ]] || extra+=("$f")
done < <(find . -maxdepth 1 -type f -print0)
(( ${#extra[@]} == 0 )) || die \
  "the draft holds files release run $RUN_ID did not build:
$(printf '  %s\n' "${extra[@]}")
DO NOT publish them. Find out who uploaded them, and remove each with
  gh release delete-asset $TAG <file> --repo $REPO
A re-run of the release does not remove them (RELEASING.md § Recovery)."

# Each image's signed digest, keyed by stage.
declare -A DIGEST=()
for img in "${IMAGES[@]}"; do
  digest_file="${img}-image-digest.txt"
  # Anchored match, not a prefix glob: a prefix test passes on a multi-line
  # file whose second line names a different registry, and on a truncated
  # digest.
  digest_ref=$(tr -d '\r' < "$digest_file" | head -n1)
  # `grep -c ''`, not `wc -l`: wc counts newlines, so a two-line file with no
  # trailing newline reports 1 and sails through — which is exactly the
  # "second line names a different registry" case this guard exists to catch.
  [[ $(grep -c '' "$digest_file") -le 1 ]] ||
    die "$digest_file has more than one line"
  [[ "$digest_ref" =~ ^"${GHCR_IMAGE[$img]}"@sha256:[0-9a-f]{64}$ ]] ||
    die "$digest_file is not a single ${GHCR_IMAGE[$img]} digest reference: $digest_ref"
  DIGEST[$img]="${digest_ref#*@}"
done

# ---- signing keys --------------------------------------------------------

# Read from the TAG's tree before anything is signed, so a missing or
# mismatched key stops the script before either passphrase prompt.
#
# The minisign keys `decdn self-update` trusts: the public keys committed in
# the TAG's tree, which are the keys the binary being released embeds, not the
# working tree's. SHA256SUMS.minisig is verified against them below, so a
# secret key whose public half that binary does not carry stops there instead
# of shipping a release no client accepts. A placeholder key (one whose comment
# line says so) means the real key never landed; nothing is signed with it.
TAG_PUBS=()
while IFS= read -r f; do
  [[ -n "$f" ]] || continue
  git -C "$REPO_ROOT" show "${TAG}:${f}" > "$KEYS_HOME/${f##*/}" ||
    die "cannot read $f from the $TAG tree"
  ! grep -qi 'placeholder' "$KEYS_HOME/${f##*/}" || die \
    "$f at $TAG is a placeholder key; the released binary would trust no real key.
Commit your minisign public key first (RELEASING.md § The minisign keys)."
  TAG_PUBS+=( "$f" )
done < <(git -C "$REPO_ROOT" ls-tree --name-only "$TAG" -- crates/cli/ | grep -E '^crates/cli/minisign[^/]*\.pub$' || true)
(( ${#TAG_PUBS[@]} > 0 )) || die \
  "the $TAG tree holds no crates/cli/minisign*.pub; the released binary would trust no key"

# The key `cargo binstall` verifies each <archive>.minisig under: the single
# `pubkey` of the crate's [package.metadata.binstall.signing]. binstall never
# reads SHA256SUMS, and it takes the key from the Cargo.toml crates.io serves
# for this version, so the key is read from the TAG's tree. sed reads every
# crates/*/Cargo.toml there and all of them must agree;
# check-binstall-metadata.sh holds each binstall crate to that one-line form,
# and publish-crates.yml runs it at the tag before anything reaches crates.io.
# Whether $MINISIGN_KEY is this key is known only once the archives are signed
# (the verify loop below).
BINSTALL_PUBS=()
while IFS= read -r f; do
  [[ -n "$f" ]] || continue
  pub=$(git -C "$REPO_ROOT" show "${TAG}:${f}" | sed -n 's/^pubkey = "\([^"]*\)"$/\1/p') ||
    die "cannot read $f from the $TAG tree"
  [[ -z "$pub" ]] || BINSTALL_PUBS+=( "$pub" )
done < <(git -C "$REPO_ROOT" ls-tree -r --name-only "$TAG" -- crates/ | grep -E '^crates/[^/]+/Cargo\.toml$' || true)
mapfile -t BINSTALL_PUBS < <(printf '%s\n' "${BINSTALL_PUBS[@]}" | sort -u | sed '/^$/d')
case ${#BINSTALL_PUBS[@]} in
  1) BINSTALL_PUB="${BINSTALL_PUBS[0]}" ;;
  0) die "no crate at $TAG names a [package.metadata.binstall.signing] pubkey" ;;
  *) die "the crates at $TAG name ${#BINSTALL_PUBS[@]} different binstall signing keys:
$(printf '  %s\n' "${BINSTALL_PUBS[@]}")
cargo binstall checks each crate's archives under its own; they must be one key." ;;
esac

# Every archive SHA256SUMS names. `sha256sum --check` and the coverage check
# under "download and check" together proved those are exactly the archives on
# the draft. `NF` skips a blank line, which --strict lets through.
mapfile -t ARCHIVES < <(awk 'NF {print $2}' SHA256SUMS)
(( ${#ARCHIVES[@]} > 0 )) || die "SHA256SUMS names no archive"

# ---- sign ----------------------------------------------------------------

echo "==> Signing"
for f in "${SIGN_TARGETS[@]}"; do
  rm -f "${f}.asc"
  gpg --batch --yes --armor --detach-sign --local-user "$FPR" "$f" ||
    die "failed to sign $f (passphrase or gpg-agent problem?); nothing has been published"
  # Verified against the KEYS-only keyring, so this confirms what a consumer
  # will see rather than what this machine can already read.
  gpg --homedir "$KEYS_HOME" --verify "${f}.asc" "$f" 2>/dev/null ||
    die "signature on $f does not verify against KEYS"
  echo "    signed $f"
done

# SHA256SUMS.minisig, the signature `decdn self-update` checks, and one
# <archive>.minisig per archive, the signatures `cargo binstall` checks. One
# invocation, so one password prompt. Without -x, minisign writes each
# signature to <file>.minisig.
rm -f SHA256SUMS.minisig "${ARCHIVES[@]/%/.minisig}"
minisign -S -s "$MINISIGN_KEY" -m SHA256SUMS "${ARCHIVES[@]}" ||
  die "failed to minisign SHA256SUMS and the archives (password problem?); nothing has been published"
# Every verification passes -H: it accepts only the prehashed signature format,
# the one `decdn self-update` and cargo binstall accept. A minisign that signs
# in the legacy format stops here instead of shipping signatures no client
# accepts.
MINISIGN_PUB=""
MINISIGN_ERR=""
for f in "${TAG_PUBS[@]}"; do
  if MINISIGN_ERR=$(minisign -V -H -p "$KEYS_HOME/${f##*/}" -m SHA256SUMS -x SHA256SUMS.minisig 2>&1); then
    MINISIGN_PUB="$f"
    break
  fi
done
[[ -n "$MINISIGN_PUB" ]] || die \
  "SHA256SUMS.minisig is not signed by a key the decdn binary trusts (crates/cli/minisign*.pub at $TAG).
$MINISIGN_KEY is not the key whose public half that tree carries; see RELEASING.md § The minisign keys.
minisign said: ${MINISIGN_ERR:-nothing}"

# A binary in the field trusts only the keys of the release it was built from,
# so this release must also verify under a key the previous tag's tree
# carries, or every installed binary refuses it. A key new in this release
# signs from the next one. The first tag that carries keys has no previous
# key set and skips the check.
mapfile -t PREV_TAGS < <(git -C "$REPO_ROOT" tag --list 'v*' --sort=-v:refname | grep -vx -- "$TAG" || true)
PREV_TAG="${PREV_TAGS[0]:-}"
PREV_PUBS=()
if [[ -n "$PREV_TAG" ]]; then
  while IFS= read -r f; do
    [[ -n "$f" ]] || continue
    git -C "$REPO_ROOT" show "${PREV_TAG}:${f}" > "$KEYS_HOME/prev-${f##*/}" ||
      die "cannot read $f from the $PREV_TAG tree"
    PREV_PUBS+=( "$f" )
  done < <(git -C "$REPO_ROOT" ls-tree --name-only "$PREV_TAG" -- crates/cli/ | grep -E '^crates/cli/minisign[^/]*\.pub$' || true)
fi
if (( ${#PREV_PUBS[@]} > 0 )); then
  PREV_OK=""
  for f in "${PREV_PUBS[@]}"; do
    if minisign -V -H -q -p "$KEYS_HOME/prev-${f##*/}" -m SHA256SUMS -x SHA256SUMS.minisig >/dev/null 2>&1; then
      PREV_OK="$f"
      break
    fi
  done
  [[ -n "$PREV_OK" ]] || die \
    "SHA256SUMS.minisig is signed by a key not trusted by the binaries in the field: it is not among the
crates/cli/minisign*.pub at $PREV_TAG, the release they were built from. Sign $TAG with a key
committed at $PREV_TAG; a key new in $TAG signs from the next release (RELEASING.md § The minisign keys)."
fi
echo "    signed SHA256SUMS.minisig ($MINISIGN_PUB)"

# The signed trusted comment is the only thing in a .minisig that names the
# archive, and the archive name carries its binary, version and target. -Q
# prints only that comment, and only the one the signature covers, so the name
# check reads what minisign verified, not the file's text. The comment is
# tab-separated fields, `file:<name>` among them by default; a tab on each side
# makes the match a whole field. binstall accepts a valid signature under any
# archive name and compares the comment with nothing, so this field is all a
# person verifying by hand can check the name against (SECURITY.md § `cargo
# binstall`).
for a in "${ARCHIVES[@]}"; do
  MINISIGN_OUT=$(minisign -V -H -Q -P "$BINSTALL_PUB" -m "$a" -x "${a}.minisig" 2>&1) || die \
    "${a}.minisig does not verify under the binstall signing key the crates name at $TAG ($BINSTALL_PUB).
$MINISIGN_KEY is not that key; cargo binstall would refuse every archive. A release signed by
another maintainer's key changes the crates' pubkey before tagging (RELEASING.md § The minisign keys).
minisign said: ${MINISIGN_OUT:-nothing}"
  [[ $'\t'"${MINISIGN_OUT}"$'\t' == *$'\t'"file:${a}"$'\t'* ]] || die \
    "${a}.minisig has the trusted comment '${MINISIGN_OUT}', which does not name ${a}.
A signature must carry minisign's default \`file:<archive>\` field (SECURITY.md § \`cargo binstall\`)."
done
echo "    signed ${#ARCHIVES[@]} archives for cargo binstall"

# ---- publish -------------------------------------------------------------

# Only the signatures just produced. `gh release download` fetched every asset,
# so a bare ./*.asc glob would also re-upload any stray signature left on the
# draft by an earlier or abandoned run, unverified.
echo "==> Uploading signatures"
gh release upload "$TAG" --repo "$REPO" --clobber "${SIGN_TARGETS[@]/%/.asc}" SHA256SUMS.minisig \
    "${ARCHIVES[@]/%/.minisig}" ||
  die "failed to upload signatures; the release is still a draft. Re-run this script."

for stray in ./*.asc ./*.minisig; do
  [[ -e "$stray" ]] || continue
  case " ${SIGN_TARGETS[*]/%/.asc} SHA256SUMS.minisig ${ARCHIVES[*]/%/.minisig} " in
    *" ${stray#./} "*) ;;
    *) echo "warning: draft carries an unrecognised signature: ${stray#./}" >&2 ;;
  esac
done

if [[ -n "$SKIP_IMAGE_TAGS" ]]; then
  echo "==> Skipping image tag promotion (DECDN_SKIP_IMAGE_TAGS set)"
  echo "    This release will ship with no pullable image tag."
else
  # A prerelease gets its exact version tag and nothing else. Moving `latest`
  # or `<major>.<minor>` to an RC would hand it to every unpinned pull, and
  # `${VERSION%.*}` on 0.2.0-rc1 yields 0.2 — clobbering the stable minor tag
  # with a candidate.
  if [[ "$VERSION" == *-* ]]; then
    PROMOTE_TAGS=( "$VERSION" )
    echo "==> $VERSION is a prerelease: promoting :$VERSION only"
  else
    PROMOTE_TAGS=( "latest" "$VERSION" "${VERSION%.*}" )
  fi

  # Every registry repository whose tags are live, so a later failure can say
  # so. Once a repository is in here, its tags ALREADY resolve to the new
  # digest while the release is still a draft — an operator who hits an auth
  # wall and stops for the day must be told that, not just "re-run".
  PROMOTED=()

  # Points every tag in PROMOTE_TAGS on $1 at the signed digest $3 of $2. $4 is
  # the registry host the failure hint tells the operator to `docker login` to.
  #
  # `imagetools create` copies the source manifest verbatim, so this both
  # promotes within GHCR and copies to another registry without a rebuild or a
  # local pull — and the copy keeps the same digest, which is what lets one
  # signature over the digest file vouch for the mirror too. The inspect loop
  # is what PROVES that rather than assuming it: if a future buildx ever
  # rewrote the manifest, the digest would move and this would refuse to go on.
  promote_to() {
    local target="$1" source="$2" digest="$3" login_hint="$4"
    local t got create_args=() already=""
    if (( ${#PROMOTED[@]} > 0 )); then
      already="
These repositories' tags are ALREADY promoted and serve an unpublished release:
$(printf '  %s\n' "${PROMOTED[@]}")
Either finish this script, or re-point those tags at the previous digests."
    fi
    for t in "${PROMOTE_TAGS[@]}"; do
      create_args+=( -t "${target}:${t}" )
    done
    docker buildx imagetools create "${create_args[@]}" "${source}@${digest}" || die \
      "failed to promote image tags on ${target} (registry auth? run \`docker login ${login_hint}\`).
Signatures are uploaded and the release is still a draft.
Fix the problem and re-run this script — it is idempotent.${already}"

    for t in "${PROMOTE_TAGS[@]}"; do
      got=$(docker buildx imagetools inspect "${target}:${t}" \
        --format '{{.Manifest.Digest}}' 2>/dev/null) || got=""
      [[ "$got" == "$digest" ]] ||
        die "${target}:${t} resolves to '${got}', not the signed digest ${digest}.
imagetools create succeeded, so ${target} tags may already have moved.${already}"
      echo "    ${target}:${t} -> ${digest}"
    done
  }

  # Tags the untagged manifests CI already pushed — no rebuild, no pull — so
  # every tag a user can pull resolves to a digest signed above. Every GHCR
  # image goes first, then every mirror, so the mirror leg never runs against
  # a half-promoted GHCR.
  echo "==> Promoting image tags to the signed digests: ${PROMOTE_TAGS[*]}"
  for img in "${IMAGES[@]}"; do
    promote_to "${GHCR_IMAGE[$img]}" "${GHCR_IMAGE[$img]}" "${DIGEST[$img]}" "ghcr.io"
    PROMOTED+=( "${GHCR_IMAGE[$img]}" )
  done

  if [[ -n "$SKIP_DOCKERHUB" ]]; then
    echo "==> Skipping the Docker Hub mirror (DECDN_SKIP_DOCKERHUB set)"
    OVERVIEW_NOTE="skipped (DECDN_SKIP_DOCKERHUB set)"
  else
    # Before the release leaves draft, not after: the two registries are
    # advertised as interchangeable, so publishing with only one populated
    # would send half of `docker pull` users to a tag that does not exist.
    for img in "${IMAGES[@]}"; do
      echo "==> Mirroring the signed digest to ${DOCKERHUB_IMAGE[$img]}"
      promote_to "${DOCKERHUB_IMAGE[$img]}" "${GHCR_IMAGE[$img]}" "${DIGEST[$img]}" "docker.io"
      PROMOTED+=( "${DOCKERHUB_IMAGE[$img]}" )
    done

    # Docker Hub does not read the OCI labels, so each repository's
    # description and overview come from docker/README.<stage>.md as committed
    # at the tag. A prerelease leaves them alone, for the reason it leaves
    # `latest` alone: the page describes what an unpinned pull gets. A failure
    # here only warns. The overview does not decide whether the release is
    # sound, and the standalone command repairs it after publishing, when this
    # script refuses to run again. The summary at the end repeats the warning.
    OVERVIEW_ARGS=( --ref "$TAG" )
    for img in "${IMAGES[@]}"; do
      OVERVIEW_ARGS+=( "${DOCKERHUB_IMAGE[$img]#docker.io/}=${img}" )
    done
    if [[ "$VERSION" == *-* ]]; then
      echo "==> $VERSION is a prerelease: leaving the Docker Hub overviews alone"
      OVERVIEW_NOTE="left alone (prerelease)"
    else
      echo "==> Pushing the Docker Hub overviews from docker/README.<stage>.md at $TAG"
      if "$REPO_ROOT/scripts/dockerhub-description.py" "${OVERVIEW_ARGS[@]}"; then
        OVERVIEW_NOTE="pushed"
      else
        OVERVIEW_FAILED="scripts/dockerhub-description.py ${OVERVIEW_ARGS[*]}"
        echo "warning: the Docker Hub overview push failed; the release goes on." >&2
        echo "         Fix the cause above, then run:" >&2
        echo "         ${OVERVIEW_FAILED}" >&2
      fi
    fi
  fi

  # The checks above run with the maintainer's registry credentials, so they
  # pass on a private repository. GHCR creates a package private on its first
  # push, and a private package leaves every advertised `docker pull` denied.
  # An empty docker config makes this lookup anonymous, as a user's would be.
  echo "==> Checking every promoted repository is publicly pullable"
  ANON_CONFIG=$(mktemp -d)
  private=()
  for target in "${PROMOTED[@]}"; do
    DOCKER_CONFIG="$ANON_CONFIG" docker buildx imagetools inspect \
      "${target}:${PROMOTE_TAGS[0]}" >/dev/null 2>&1 || private+=( "$target" )
  done
  rm -rf "$ANON_CONFIG"
  (( ${#private[@]} == 0 )) || die \
    "these repositories are not pullable without credentials:
$(printf '  %s\n' "${private[@]}")
Make each one public (GHCR: the package's settings page, Change visibility),
then re-run this script. Their tags ALREADY serve an unpublished release."
fi

# GitHub's "latest" release, which `decdn self-update` resolves, excludes a
# release marked pre-release, and the devops release-line resolver drops any
# release flagged pre-release. A version with a pre-release suffix is
# published as one so neither ever picks a candidate.
PRERELEASE_FLAG=()
if [[ "$VERSION" == *-* ]]; then
  PRERELEASE_FLAG=( --prerelease )
fi

echo "==> Publishing $TAG"
if [[ -n "$SKIP_IMAGE_TAGS" ]]; then
  PROMOTED_NOTE="no image tag was promoted"
else
  PROMOTED_NOTE="the image tags on $(printf '%s ' "${PROMOTED[@]}")already serve it"
fi
gh release edit "$TAG" --repo "$REPO" --draft=false ${PRERELEASE_FLAG[@]+"${PRERELEASE_FLAG[@]}"} || die \
  "signatures are uploaded, but the release is STILL A DRAFT; ${PROMOTED_NOTE}.
Re-run this script, or publish manually:
  gh release edit $TAG --repo $REPO --draft=false ${PRERELEASE_FLAG[*]+"${PRERELEASE_FLAG[*]}"}
and then start the uploads, which this script did not reach:
$START_UPLOADS"

# ---- crates.io, PyPI and npm -----------------------------------------------

# publish-crates.yml, publish-pypi.yml and publish-npm.yml check this release's
# signatures again. They upload the crates, the Python package and the Node.js
# package through trusted publishing, with no registry token here. They run on
# `main`, never on the tag: the `release` environment hands out a token only to a
# run from `main`. Their errors show in the runs, not in this terminal. A failed
# dispatch only warns: the release is already out.

# start_upload <workflow> <registry> <what>: dispatch <workflow>, which uploads
# <what> to <registry>, or add it to UPLOADS_FAILED.
UPLOADS_FAILED=()
start_upload() {
  local workflow="$1" registry="$2" what="$3"
  local -a run=(gh workflow run "$workflow" --repo "$REPO" --ref main -f "tag=$TAG")
  echo
  echo "==> Starting the $registry upload"
  if "${run[@]}"; then
    echo "    $workflow runs on main against $TAG. Follow it with:"
    echo "    gh run list --repo $REPO --workflow $workflow --limit 1"
  else
    echo "warning: could not start $workflow; $what NOT on $registry." >&2
    echo "         Start it with: ${run[*]}" >&2
    UPLOADS_FAILED+=("$registry" "${run[*]}")
  fi
}
start_upload publish-crates.yml crates.io "the crates are"
start_upload publish-pypi.yml PyPI "the Python package is"
start_upload publish-npm.yml npm "the Node.js package is"

# ---- downstream ------------------------------------------------------------

# decdn/devops pins decdn at a release tag (the role, chart and Compose pins;
# the digests come from the release's signed assets) and carries the script
# that opens the PR moving its pin to this release. It pins vX.Y.Z
# releases only, so a pre-release opens no devops PR.
# The script runs from a fresh clone of devops's main: it commits as your git
# identity, pushes with your git credentials for github.com and opens the PR
# with your gh login. A run with DECDN_REPO set to anything but decdn/decdn,
# such as a fork or a test run, opens nothing.
#
# This runs devops's main as you, so it trusts that branch the way running the
# script by hand would. Its ruleset requires a PR with one approving review for
# a change to main, though org admins can bypass it. The registry tokens cargo
# reads from the environment are unset first; every other variable stays set.
# Skip it with DECDN_SKIP_DEVOPS_BUMP=1 to run the script and its helpers from
# a checkout you have reviewed.
#
# Every failure here is a warning with the command to run later; none of them
# changes the exit code: the release is already published. Ctrl-C included:
# the shell ignores SIGINT for the whole bump, so an interrupted clone or bump
# script stops that command, not this script.

# open_bump <name> <owner/repo> <script> <skip>: run <repo>'s <script> <tag>
# from a temporary clone, unless <skip> is set.
open_bump() {
  local name="$1" repo="$2" script="$3" skip="$4" dir rc=0
  local hint="(cd <a $repo checkout> && $script $TAG)"
  echo
  if [[ -n "$skip" ]]; then
    echo "==> Skipping ${name}'s decdn bump (DECDN_SKIP_${name^^}_BUMP is set)"
    return
  fi
  if [[ "$REPO" != "decdn/decdn" ]]; then
    echo "==> Skipping ${name}'s decdn bump ($REPO is not decdn/decdn)"
    return
  fi
  echo "==> Opening ${name}'s decdn bump PR"
  if ! dir=$(mktemp -d); then
    echo "warning: could not create a temporary directory for $repo." >&2
    echo "Open the bump PR with:" >&2
    echo "  $hint" >&2
    return
  fi
  BUMP_DIRS+=("$dir")
  if ! gh repo clone "$repo" "$dir" -- --quiet; then
    echo "warning: could not clone $repo. Open the bump PR with:" >&2
    echo "  $hint" >&2
    return
  fi
  if [[ ! -x "$dir/$script" ]]; then
    echo "warning: $repo main has no executable $script;" >&2
    echo "open the bump PR by hand (see that repo's decdn bump checklist)." >&2
    return
  fi
  # The registry tokens cargo reads from the environment stay out of devops's
  # code: no step of a release uses them.
  (
    unset CARGO_REGISTRY_TOKEN
    while read -r var; do
      [[ "$var" == CARGO_REGISTRIES_*_TOKEN ]] && unset "$var"
    done < <(compgen -e)
    cd "$dir" && "./$script" "$TAG"
  ) || rc=$?
  case "$rc" in
    0) ;;
    130)
      echo "warning: ${name}'s bump was interrupted; no PR is open unless its output" >&2
      echo "above ends with \"==> Opened <url>\". Open it later with:" >&2
      echo "  $hint" >&2
      ;;
    *)
      echo "warning: ${name}'s $script exited $rc. If its output above includes" >&2
      echo "\"==> Opened <url>\", the PR is open but needs work, which its output and" >&2
      echo "its body name: push the fix to that PR's branch. Otherwise no PR is open;" >&2
      echo "once the cause above is fixed, open it with:" >&2
      echo "  $hint" >&2
      ;;
  esac
}

if [[ "$TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  # `:` rather than an empty trap: children such as gh and the bump script
  # still take the default SIGINT action, so Ctrl-C stops them.
  trap ':' INT
  open_bump devops decdn/devops scripts/open-decdn-bump.sh "$SKIP_DEVOPS_BUMP"
  trap - INT
else
  echo
  echo "==> Skipping devops's decdn bump ($TAG is a pre-release)"
fi

# Last, so a failed overview push is the final thing on screen.
echo
echo "Published: https://github.com/${REPO}/releases/tag/${TAG}"
if [[ -n "${OVERVIEW_FAILED:-}" ]]; then
  echo "warning: the Docker Hub overviews are NOT updated. Run:" >&2
  echo "         ${OVERVIEW_FAILED}" >&2
elif [[ -n "${OVERVIEW_NOTE:-}" ]]; then
  echo "Docker Hub overviews: ${OVERVIEW_NOTE}"
fi
for ((i = 0; i < ${#UPLOADS_FAILED[@]}; i += 2)); do
  echo "warning: the ${UPLOADS_FAILED[i]} upload did NOT start. Run:" >&2
  echo "         ${UPLOADS_FAILED[i + 1]}" >&2
done
