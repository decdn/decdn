# Releasing deCDN

Releases are cut locally and signed with a maintainer's own GPG key. CI builds
the artifacts but signs nothing — there is no signing key in Actions secrets.
Once a maintainer has signed and published the release, CI uploads the crates
to crates.io, the Python package to PyPI and the Node.js package to npm through
trusted publishing, which needs no stored credential either.

A release is therefore two commands with a CI build between them, and a CI
publish after:

```bash
cargo release patch --execute              # cut, sign and push the tag
                                           # (the FIRST release is `minor`: 0.0.0 -> 0.1.0)
# ...wait for the tag's Release and Semver runs to finish...
scripts/sign-release.sh v0.1.2             # verify, sign, publish, tag images, open the devops bump
# ...publish-crates.yml then uploads the crates to crates.io, publish-pypi.yml
# the Python package to PyPI, and publish-npm.yml the Node.js package to npm
```

## One-time setup

1. **A GPG key in [`KEYS`](KEYS).** Your public key must be merged to `main`
   before the tag you sign will be accepted — CI reads `KEYS` from `origin/main`
   (not from your tag) and runs `git verify-tag` before it builds anything.
   `sign-release.sh` independently refuses to sign with a key that is not in
   `KEYS`, because consumers following [SECURITY.md](SECURITY.md) would reject
   the result.

   ```bash
   gpg --armor --export <your-fingerprint>   # append the block to KEYS
   gpg --fingerprint <your-key-id>           # add the fingerprint to SECURITY.md
   ```

2. **A minisign key in `crates/cli/`.** `sign-release.sh` also signs
   `SHA256SUMS` with minisign, the signature `decdn self-update` checks. The
   binary trusts only the public keys committed as
   `crates/cli/minisign-<maintainer>.pub`, one file per maintainer, so the key
   you sign with must be yours among them. Generate the pair once and keep
   the secret half out of the repository:

   ```bash
   minisign -G -p crates/cli/minisign-<you>.pub -s ~/.minisign/minisign.key
   ```

   Commit the `.pub`, add its `include_str!` line to `TRUSTED_KEYS` in
   `crates/cli/src/commands/self_update/verify.rs` (a unit test keeps that
   list equal to the files), and add the key id beside your fingerprint in
   SECURITY.md. Installed binaries trust only the keys of the release they
   came from, so the release that first carries your key is signed by a
   maintainer whose key they already trust; yours signs from the release
   after it. `sign-release.sh` enforces this against the previous tag's
   keys. The script reads the secret key from `DECDN_MINISIGN_KEY`,
   defaulting to `~/.minisign/minisign.key`. See
   [The minisign keys](#the-minisign-keys) for adding, removing and rotating
   keys.

3. **Git configured to sign.** `cargo release` relies on git's own signing
   config; `release.toml` sets `sign-commit` and `sign-tag`. Set this
   explicitly — git otherwise selects a key by matching `user.email`, which may
   not be the key you published.

   ```bash
   git config user.signingkey <your-fingerprint>
   ```

4. **Tools.** `cargo install --locked cargo-release git-cliff@2.14.2` (the
   git-cliff version `release.yml` installs, so `CHANGELOG.md` and the release
   notes render alike), `minisign` (a package on every platform), plus
   `gh auth login`. Your minisign must sign in the
   prehashed format: `sign-release.sh` verifies with `-H` and stops on a
   legacy-format signature, which neither `decdn self-update` nor
   `cargo binstall` accepts. `python3` for the Docker Hub overview push.

5. **Registry logins.** `docker login ghcr.io` with a token carrying
   `write:packages`, and `docker login docker.io` — both images go to both
   registries. The Docker Hub repositories `decdn/decdn-node` and `decdn/decdn`
   must exist first. The same Docker Hub login writes each
   repository's overview, through the Hub API. That API accepts a password or
   a personal access token with the *Read, Write, Delete* scope. If your
   `docker login` stored something else (a browser-based login can), set
   `DECDN_DOCKERHUB_USERNAME` and `DECDN_DOCKERHUB_TOKEN` to such a token.
   Skip the Docker Hub login with `DECDN_SKIP_DOCKERHUB=1` if you only need
   GHCR.

6. **Public GHCR packages.** The first push of an image creates its GHCR
   package as **private**, and a private package denies every anonymous
   `docker pull`. After the first release run, set `decdn-node` and `decdn`
   to public (package settings, *Change visibility*). `sign-release.sh`
   checks every promoted repository without credentials and refuses to
   publish while one is private.

7. **Push access to decdn/devops.** `sign-release.sh` ends by opening the
   devops PR that pins this release (see
   [The devops bump](#the-devops-bump)). Over https it needs a git credential
   helper, such as `gh auth setup-git`.

No step needs a crates.io, PyPI or npm token. The repository-level setup for the
uploads is in [Trusted publishing](#trusted-publishing) for crates.io, in
[The PyPI project](#the-pypi-project) for PyPI and in
[The npm packages](#the-npm-packages) for npm.

## One version

A release has one version, and everything it ships carries it: the binaries, the
images, the crates, the `decdn` Python package and the `@decdn/client` Node.js
package. An SDK has no version of its own. Both take the one in the root
`Cargo.toml`, and the `packaging` CI job refuses one written in
`crates/ffi/pyproject.toml` or `crates/napi/package.json`.

If a version cannot reach one registry, that registry skips it. The next patch
version goes to all of them. Never renumber one package alone.

## Cutting a version

`cargo release <patch|minor|major> --execute` does all of the following, driven
by [`release.toml`](release.toml):

- bumps every crate in the workspace to the same version (`shared-version`)
- regenerates `CHANGELOG.md` with git-cliff (`scripts/release-changelog.sh`, the
  `pre-release-hook`), so the release commit carries the new version's section
- commits as `chore(release): v<version>`, **signed**
- tags `v<version>`, **signed**
- pushes both to `origin`

`release.toml` sets `publish = false`, so this step uploads nothing: it runs
before CI has built anything and before a human has verified anything, which is
the wrong moment to make an irreversible upload. The uploads are the separate,
later `publish-crates.yml`, `publish-pypi.yml` and `publish-npm.yml` runs below.

Cut from `main`, with a clean tree and CI green on the commit you are tagging.
CI does not build the Python and Node.js packages for macOS, Windows or ARM64,
nor the Node.js one for musl, so build them on that commit too, and wait for both
to pass:

```bash
gh workflow run wheels.yml --ref main
gh workflow run addons.yml --ref main
gh run list --workflow wheels.yml --branch main --limit 1
gh run list --workflow addons.yml --branch main --limit 1
```

A platform that does not build at the tag keeps the whole version off PyPI or
npm. Name a pre-release `-alpha.N`, `-beta.N` or `-rc.N`, with the dot. PyPI
takes no other, so `release.yml` refuses a tag such as `v1.2.0-rc1`.

The workspace reads `0.0.0` until the first release is cut. That is a
statement, not a placeholder: `0.0.0` is never tagged, and the first cut is
`cargo release minor --execute`, which makes it `0.1.0`. From then on the
version moves only under `cargo release`. The `packaging` CI job and the
`workspace-manifests` pre-commit hook refuse a member that restates the
version or an internal `[workspace.dependencies]` alias that disagrees with
it, so a hand edit fails before it ships.

`CHANGELOG.md` is git-cliff output and nothing else writes it. The hook renders
the whole history, with the version being cut as the newest section, from
[`cliff.toml`](cliff.toml). The workflow renders the GitHub release notes from
the same config, so the two agree line for line, and a PR's squash-merge
subject is its line in both. The hook fails when `git-cliff` is not on `PATH`,
when `cliff.toml` is missing, or when the render has no section for the new or
the previous version. A preview run (no `--execute`) also runs the hook, with
`DRY_RUN=true`: it renders and checks the changelog but writes nothing, so those
failures show up in the preview, not after the version bump.

To preview a bump without changing anything, drop `--execute`:

```bash
cargo release patch --workspace --no-confirm
```

Dry-run is cargo-release's default — `--execute` is what makes it act — so the
preview writes nothing and needs no cleanup. Do **not** follow it with
`git reset --hard`; that only risks discarding unrelated work.

## What CI does with the tag

Pushing `v*` starts [`.github/workflows/release.yml`](.github/workflows/release.yml).
Steps 1–3 gate everything else. After them, the archive builds (step 6) run in
parallel with the verification (step 4). The draft (step 5) waits for the
verification, the asset upload waits for the draft and the builds, and the
image pushes wait for the asset upload. Every job after step 3 works on the
commit the tag push named; if the tag has since moved, the run fails rather
than build another commit.

Each job holds the narrowest token it needs. The jobs that compile or install
tools can only read. The three jobs that write to the draft (`draft`,
`upload-assets`, `attach`) use no action but GitHub's own `actions/*`. The
image push (`docker`) is the one job that can write packages, and it runs the
`docker/*` actions and the QEMU and BuildKit images under that token; it
cannot write release contents. No checkout keeps its token, every action is
pinned by commit SHA, and every image an action runs is pinned by digest.
`cross`, `git-cliff` and `cargo-nextest` install at fixed versions with a
checked download, and no job restores a compiler or package cache. The
`packaging` CI job holds the pins, the checkouts, which job may write and the
absence of caches with `.github/scripts/check-workflow-hardening.sh`. The
workflow:

1. rejects the tag unless it is strict semver (the trigger glob is looser than
   it looks — `v0$(whoami)` matches it);
2. imports `KEYS` **from `origin/main`** and refuses the tag if it is not signed
   by a key published there, or if it no longer points at the commit that
   triggered the run;
3. checks that PyPI can take the version, and that all fourteen crate versions
   match the tag;
4. re-runs `cargo fmt`, `clippy` and the test suite; then
   `cargo publish --workspace --dry-run`, which packages and verify-builds
   every crate. That runs here, before the draft exists, because a packaging
   error found during the real publish has no clean recovery;
5. creates the GitHub Release as a **draft**, with notes git-cliff generated in
   the job that runs steps 1–3;
6. builds eleven archives (`decdn-node` on five targets, `decdn` on six: the
   same five plus Windows ARM64) with `--locked`, one job per target, failing
   a Linux target whose binaries need glibc newer than the 2.31 floor
   ([ADR 000](adr/000-language.md)). Once verification passes it uploads them
   with a `SHA256SUMS` manifest, asserting all eleven are present, and a
   `source-commit.txt` naming the commit the run built, and keeps both files as
   its own `release-manifest` artifact;
7. once the archives are uploaded, assembles two multi-arch images from the
   same Linux archives — `decdn-node` (the daemon, with the `decdn` CLI beside
   it) and `decdn` (the CLI only). It does not compile from source, so every
   binary in an image is byte-identical to the archived one. It pushes each
   manifest **untagged**, scans it for an SBOM in a separate job that cannot
   write, and attaches each image's SBOM (`<stage>-<version>-sbom.spdx.json`)
   and digest (`<stage>-image-digest.txt`), named after the image's
   Dockerfile stage. The run keeps those files as artifacts too.

The same tag push starts [`.github/workflows/semver.yml`](.github/workflows/semver.yml),
which runs `cargo semver-checks` against the highest stable release below the
tag. It skips major bumps, minor bumps while the major is `0`, and the first
release (nothing below it to diff against). It installs the `stable` toolchain
and the newest cargo-semver-checks release on every run, so it stays out of the
release run, and it does not stop a release.

Draft assets need authentication to download, and no image tag exists yet, so
nothing resolves by name until the release is signed. Each image manifest is
fetchable by digest in that window — untagged is not unreachable — but the
digest is not advertised anywhere a user would look, and no tag ever points at
unsigned bytes.

## Signing and publishing

Once the run is green, wait for the tag's `Semver` run too:

```bash
gh run list --workflow semver.yml --branch v0.1.2
```

If it failed, read its log. If the log names a breaking change, the release
breaks a public API that its version number says it keeps: delete the draft and
the tag, and cut the release with a breaking version bump. The run also fails
when a download or a build does; then re-run it.

Then sign:

```bash
scripts/sign-release.sh v0.1.2
```

It resolves your signing key to a fingerprint — `DECDN_SIGNING_KEY` if set, else
your one secret key with a live `@decdn.org` uid that is in `KEYS`, else your
one secret key that is in `KEYS` at all; two or more candidates are refused, not
guessed between — and confirms `KEYS` publishes it and does not mark it revoked
or expired; force-fetches tags and checks your local tag matches `origin`'s;
verifies the tag signature; finds the newest release run that the push of this
tag started at this commit, and stops unless it succeeded; warns if the `Semver`
run did not pass; downloads the draft's assets and the run's own copies of the
files it is about to sign; checks that `SHA256SUMS`, `source-commit.txt` and
each image's digest file and SBOM equal the run's copies byte for byte, because
a draft can be edited after the run fills it; checks that `source-commit.txt`
names the commit the tag names; checks `SHA256SUMS` strictly against the
archives **and** that every published archive appears in the manifest; stops if
the draft holds any other file but a signature, because publishing the draft
would publish that too; signs `SHA256SUMS`, `source-commit.txt` and each image's digest file and
SBOM; verifies each signature against a keyring built only from `KEYS`; signs
`SHA256SUMS` a second time with minisign and verifies that against the
`crates/cli/minisign-*.pub` in the tag's tree, the maintainers' keys the
released binary embeds; in the same minisign run (one password prompt) signs
every archive for `cargo binstall` and verifies each `<archive>.minisig` against
the `pubkey` the crates name at the tag, and that its signed trusted comment
names that archive; uploads the six `.asc` files, `SHA256SUMS.minisig` and the
archives' `.minisig` files; promotes `:latest`, `:<version>` and
`:<major>.<minor>` from each signed digest on GHCR; mirrors those same digests
to Docker Hub; for a stable release, pushes each Docker Hub overview; checks
that every promoted repository is pullable without credentials; and flips the
release out of draft. It then dispatches the crates.io, PyPI and npm uploads on
`main`
([Publishing to crates.io](#publishing-to-cratesio),
[Publishing to PyPI](#publishing-to-pypi),
[Publishing to npm](#publishing-to-npm)), prints the commands that find the
runs, and opens the devops bump PR
([The devops bump](#the-devops-bump)).

The mirror is a manifest copy, not a rebuild: `docker buildx imagetools create`
copies the manifest bytes verbatim, so `docker.io/decdn/decdn-node` and
`ghcr.io/decdn/decdn-node` serve one identical digest, and the single signature
over `decdn-node-image-digest.txt` vouches for both. The same holds for
`decdn/decdn` and `decdn-image-digest.txt`. The script re-reads every tag on both
registries afterwards and refuses to publish if any resolves to a different
digest, so this is checked rather than assumed.

Docker Hub does not read an image's OCI labels, and the mirror copies only the
manifest. Each Hub repository's short description and overview therefore come
from [`docker/README.<stage>.md`](docker/): line 1 holds the short description
as `<!-- description: … -->` (100 characters at most), and the rest is the
overview. The script pushes the files as committed at the tag, then reads each
repository back without credentials and compares. A prerelease leaves the
overviews alone, as it leaves `latest` alone. A failed push only warns: the
release goes on, and the script prints, at the failure and again at the end,
the command that repeats the push:

```bash
scripts/dockerhub-description.py --ref v0.1.2 \
  decdn/decdn-node=decdn-node decdn/decdn=decdn
```

To push an edit to an overview between releases, run the same command with
`--ref origin/main` after `git fetch`. The Hub page then describes `main`
rather than the image `latest` serves, so keep such an edit true of the
current release.

Useful environment overrides:

| Variable | Effect |
|----------|--------|
| `DECDN_SIGNING_KEY` | key to sign with. Unset, the script uses your one secret key with a live `@decdn.org` uid that is in `KEYS`, else your one secret key that is in `KEYS`. Set it when you hold two or more such keys (for example during a key rotation). gpg.conf's `default-key` is not read |
| `DECDN_MINISIGN_KEY` | your minisign secret key, which signs `SHA256SUMS` for `decdn self-update` and each archive for `cargo binstall` (default `~/.minisign/minisign.key`). Its public half must be one of the `crates/cli/minisign-*.pub` maintainer keys, and the `pubkey` the binstall crates name at the tag |
| `DECDN_SKIP_IMAGE_TAGS` | set to `1` to publish with **no** pullable image tag at all — the release then ships only the signed digests |
| `DECDN_SKIP_DOCKERHUB` | set to `1` to tag on GHCR only, with no Docker Hub mirror or overview (implied by `DECDN_SKIP_IMAGE_TAGS`) |
| `DECDN_DOCKERHUB_REPO` | the Docker Hub counterpart of `DECDN_REPO` (defaults to it); the images are `<it>-node` and `<it>` |
| `DECDN_DOCKERHUB_USERNAME`, `DECDN_DOCKERHUB_TOKEN` | a Docker Hub personal access token for the overview push, used instead of the `docker login` credential |
| `DECDN_SKIP_DEVOPS_BUMP` | set to `1` to open no devops bump PR after publishing |
| `DECDN_REPO` | target a fork instead of `decdn/decdn` — both registries follow it |

The skip variables take `1`/`true`/`yes` or `0`/`false`/`no`; anything else is
rejected rather than guessed, so `DECDN_SKIP_DOCKERHUB=0` means *don't* skip.

Both image repositories derive from `DECDN_REPO`, so a fork rehearsal stays
entirely on the fork. Point `DECDN_DOCKERHUB_REPO` somewhere else only if the
Docker Hub namespace genuinely differs from the GitHub one.

For a stable version the promoted tags are `latest`, `<version>` and
`<major>.<minor>`. A prerelease (`v1.2.0-rc.1`) gets only its exact version tag:
moving `latest` to a candidate would hand it to every unpinned pull, and
`<major>.<minor>` would clobber the stable minor tag. It is also published with
`--prerelease`, so it is never GitHub's "latest" release (what
`decdn self-update` resolves) and the devops release-line resolver, which drops
any release flagged pre-release, skips it.

Re-running is safe at any point before the release is published — signatures
are re-uploaded with `--clobber` and the tag promotion is idempotent. Once the
release is out of draft the script refuses to run again. By then it has started
the crates.io, PyPI and npm uploads, so a release that must change needs the next
version ([Recovery](#recovery)).

On failure the script keeps its download directory and prints the path, so you
can inspect the bytes rather than re-downloading several hundred megabytes.

### The devops bump

Last, once the release is published, the script opens the PR that pins the
downstream repository to this release. It clones
[decdn/devops](https://github.com/decdn/devops) into a temporary directory and
runs its `scripts/open-decdn-bump.sh <tag>`, which moves the Ansible role, Helm
chart and Compose pins. It takes the `SHA256SUMS` digest and
the `decdn-node` and `decdn` image digests from the
release's assets once their signatures verify against its vendored `KEYS`, regenerates its mirrors from the tag, and lists in the PR
body what a reviewer still has to do. It needs `python3`, gpg and
`sha256sum`, and opens nothing for a pre-release or when `DECDN_REPO` is not
`decdn/decdn`.

It commits as your git identity, pushes with your git credentials for
github.com, and opens the PR with your `gh` login. It needs push access to
devops and, over https, a git credential helper such as `gh auth setup-git`.

When it fails, or you press Ctrl-C while it runs, the script warns and says how
to open the PR later; it never fails the script, since the release is already
out. It runs devops's `main` as you, without the cargo
registry tokens in the environment. The devops ruleset requires a reviewed PR
for a change to `main`, but org admins can bypass it. To run the bump script
and its helpers from a checkout you have reviewed instead, set
`DECDN_SKIP_DEVOPS_BUMP=1`.

## The minisign keys

`decdn self-update` trusts a release only when `SHA256SUMS.minisig` verifies
against a key the running binary embeds: the `crates/cli/minisign-*.pub`
files, one per maintainer, included at build time. A release signed by any
of them is accepted, the rule `KEYS` sets for GPG. GPG stays the channel
people verify by hand ([SECURITY.md](SECURITY.md#verify-a-binary-archive));
minisign is the one the binary carries, because a full OpenPGP implementation
has no place in the client crate graph.

A binary can only ever accept a key it already embeds, so every change to the
set reaches users through a release:

- **Adding a maintainer** is the one-time setup step above. The release that
  introduces their key is signed by a key already in the field; theirs signs
  from the release after it. `sign-release.sh` refuses a signature that no
  key in the previous tag's tree verifies.
- **Removing a maintainer** deletes their file and its `TRUSTED_KEYS` entry.
  Binaries that never update keep trusting the removed key, as they keep an
  old `KEYS`; the release that drops it is the one to call out in its notes.
- **Rotating your own key** is an add followed by a remove: commit the new
  file, cut and sign a release with the **old** key so every installed binary
  accepts it and the binary it ships trusts both, sign the releases after it
  with the new key, and delete the old file once no supported binary predates
  that release. A binary older than it refuses the newer releases ("not
  signed by a key this decdn build trusts"); say in the release notes that
  such binaries must reinstall by hand.

The script verifies the signature twice: against the `minisign-*.pub` files
in the tag's tree, which are exactly the keys the binary being released
embeds, and against those in the previous tag's tree, which are what the
binaries in the field embed. A release that fails either stops before
anything is uploaded.

### `cargo binstall` and the crates' `pubkey`

`cargo binstall` never reads `SHA256SUMS`. It checks each archive against its
own `<archive>.minisig`, under the one key in the crate's
`[package.metadata.binstall.signing] pubkey`. binstall reads that key from the
`Cargo.toml` crates.io serves for the version, which is the one at the tag.
`decdn-cli` and `decdn-node` each carry the field. It names the key line (the second line) of the releasing maintainer's
`crates/cli/minisign-*.pub`, on one line of the form `pubkey = "<key>"`.

The field holds one key, not a set, so it follows whoever signs. The rules
above still decide which key may sign a release; this field only names it:

- **A release signed by another maintainer** changes `pubkey` in all four
  manifests to that maintainer's key **before** the tag is cut. Their key must
  already be in the previous tag's tree, as for `SHA256SUMS.minisig`.
- **Rotating your own key**: the release that adds your new key is signed with
  the old one, so its `pubkey` stays on the old key. The first release you
  sign with the new key changes `pubkey`, before you tag it.
- **Removing a maintainer** whose key the crates name moves `pubkey` to a
  remaining maintainer's key in the same change; the guard below refuses a
  `pubkey` that no `minisign-*.pub` file holds.

`sign-release.sh` reads `pubkey` from the tag's tree before it signs anything.
It refuses when the crates disagree or name none, and when the archive
signatures do not verify under that key, so a mismatch stops before anything
is uploaded. `.github/scripts/check-binstall-metadata.sh` checks the field on
every PR, and `publish-crates.yml` runs it again at the tag before anything
reaches crates.io: the four crates name the same key, the key is one of the
`minisign-*.pub` files, it sits on the one line form `sign-release.sh` reads,
and no override carries a `signing` table of its own.

## Publishing to crates.io

[`.github/workflows/publish-crates.yml`](.github/workflows/publish-crates.yml)
uploads the eleven publishable crates. Once the release is out of draft,
`sign-release.sh` dispatches it on `main` with the tag as its input, using your
`gh` login. No crates.io token exists outside the run: crates.io [trusted publishing](https://crates.io/docs/trusted-publishing)
trades the job's GitHub OIDC token for a crates.io token that lasts 30 minutes,
and the auth action revokes it when the job ends.

The checks below hold only if the workflow that runs them is the reviewed one,
since the workflow is what holds the crates.io token:

- The `release` environment allows deployments from `main` only. A run from a
  tag or another branch runs that ref's copy of `publish-crates.yml`, and never
  gets the token: crates.io matches the workflow by file name and environment,
  not by ref.
- The workflow, `KEYS` and every script and action it calls come from the
  `main` commit the run started on. The tag is checked out beside it, in
  `src/`, and only packaged.

`main` itself is guarded by the `Protect Main` ruleset, which org admins
bypass.

`decdn-e2e` (test fixtures), `decdn-ffi` and `decdn-napi` (app bindings) are
`publish = false` and cargo skips them. The workspace has fourteen members, and
the CI version check covers all fourteen — only the upload is eleven.

The `prepare` job uploads nothing. It:

1. checks the run is on `main`, that the tag is strict semver, and verifies the
   tag's signature against `KEYS` **from `main`**, as `release.yml` does;
2. runs `.github/scripts/check-release-signed.sh`. The release must be out of
   draft. `SHA256SUMS.asc` must be a good signature, against that same `KEYS`,
   by a key that has neither expired nor been revoked, and so must
   `source-commit.txt.asc`, over a `source-commit.txt` that names the commit
   the tag names. Every archive
   `SHA256SUMS` names must carry this version, and must be attached with its
   `.minisig`, as must `SHA256SUMS.minisig`. Leaving draft does not by itself
   prove anything was signed, so `SHA256SUMS.asc` is verified again;
   `sign-release.sh` verified the minisign signatures, and this checks they are
   attached;
3. runs `check_binstall_metadata.py` at the tag;
4. runs `.github/scripts/crates_to_publish.py`. Every crate must be at the
   tag's version and must already exist on crates.io (trusted publishing
   cannot create a crate). The crates crates.io already serves at the version
   are excluded from the upload. An answer from crates.io other than 200 or
   404, or a 200 whose JSON does not describe the crate asked about, stops the
   run;
5. builds the `decdn dashboard` page, which `decdn-cli`'s crate carries, and
   runs `cargo publish --workspace --dry-run`, the verify build, on what is
   left.

The `publish` job alone holds `id-token: write`, in the `release` environment.
Any step in that job could ask for an OIDC token, so it runs no build script,
proc macro or package install: past the pinned toolchain and auth actions, it
takes the dashboard build from `prepare` and runs
`cargo publish --workspace --no-verify`, which resolves the dependency order
and waits for each crate to reach the index before its dependents. It then
asks crates.io for every crate, for up to five minutes, and warns about any it
does not serve yet (normally index lag) or could not ask about.

Pre-releases go to crates.io too: `sign-release.sh` dispatches the upload for
every release, so `v1.2.0-rc.1` is uploaded as `1.2.0-rc.1`. cargo resolves a
pre-release version only for a requirement that names a pre-release, but the
version is as immutable as any other.

**Re-running is safe.** A crates.io version is immutable, so a run that fails
partway leaves the crates it uploaded published. Re-run all jobs: the run
excludes those crates and uploads the rest. (Re-running only `publish` works
for seven days, while `prepare`'s dashboard build is kept.) To start it again
from scratch — after a fix to the workflow lands on `main`, or when
`sign-release.sh` could not dispatch it — dispatch it on `main`:

```bash
gh workflow run publish-crates.yml --ref main -f tag=v0.1.2
```

A failure here does not invalidate the release. The GitHub Release, the
signatures and the container images are all already published and stand on
their own; crates.io is an additional distribution channel, so the recovery is
to finish the remaining crates, not to re-cut the version.

### Trusted publishing

crates.io trusts `publish-crates.yml` per crate. Set this up once, and again
for each new crate:

1. **The `release` environment.** Under *Settings → Environments*, it allows
   deployments from the `main` branch only, with no required reviewers: your
   signature on the release is the human gate. crates.io matches the workflow
   by file name only, so this one ref is what keeps a tag's or a branch's copy
   of the workflow from publishing. Add no tag pattern.

   ```bash
   gh api -X PUT repos/decdn/decdn/environments/release \
     -F 'deployment_branch_policy[protected_branches]=false' \
     -F 'deployment_branch_policy[custom_branch_policies]=true'
   gh api repos/decdn/decdn/environments/release/deployment-branch-policies \
     -f name=main -f type=branch
   ```

2. **A trusted publisher on each crate.** On crates.io, under each crate's
   *Settings → Trusted Publishing*, add GitHub with owner `decdn`, repository
   `decdn`, workflow `publish-crates.yml` and environment `release`. An
   individual owner of the crate does this; see
   [Crate ownership](#crate-ownership).

3. **Trusted publishing only.** Once a release has gone up through the
   workflow, turn on *Require trusted publishing* in each crate's settings, so
   that no API token can publish a version of it.

**A new crate** cannot go up through the workflow: trusted publishing needs the
crate to exist, and `crates_to_publish.py` stops the run, before any upload,
when one does not. Publish the new crate's first version by hand, ahead of the
release that first carries it, with a personal token (`cargo login`, scoped to
publish-new):

```bash
cargo publish -p <new-crate> --locked
```

Then hand it to the team (below) and give it the trusted publisher and the
setting above. crates.io limits crate *creation* far harder than updates (a
burst of 5, then roughly one per 10 minutes), so space out several new crates.

### Crate ownership

crates.io gives a new crate to whoever publishes the name first. Hand each new
crate to the org straight afterwards, in the same sitting.

The new owner has to be a GitHub team: crates.io has no organisation account,
so a team is the only owner that outlives an individual. The `crates-io` team
under the `decdn` org is that owner. Confirm you are in it, then:

```bash
cargo owner --add github:decdn:crates-io <new-crate>
```

crates.io resolves the team through your own GitHub authorisation, so it fails
unless you are a member of `crates-io`. The team is `closed`, not secret, so
crates.io can read it with the `read:org` scope it asks for at login.

A team owner publishes updates but cannot change the owner list or a crate's
trusted publishers. Only an individual owner does that, so do not remove
yourself once the team is added — that would leave nobody able to grant or
revoke access again. `cargo owner --list <crate>` confirms the result.

## Publishing to PyPI

[`.github/workflows/publish-pypi.yml`](.github/workflows/publish-pypi.yml)
uploads the `decdn` Python package, which maturin builds from `crates/ffi`.
`sign-release.sh` dispatches it on `main` beside the crates.io upload, and it
trusts a release by the same rules: the tag is signed by a key in `KEYS` from
`main`, and `check-release-signed.sh` passes.

It then builds the wheels from the tag's commit, through
[`wheels.yml`](.github/workflows/wheels.yml): Linux, macOS and Windows, each on
x86-64 and ARM64. The Linux ones build in PyPA's `manylinux_2_28` image, so
they run on glibc 2.28 and later. `check_wheels.py` refuses the upload unless
there is exactly one wheel for each platform, at the tag's version. Four of the
six are also loaded on their platform first; the x86-64 macOS and ARM64 Windows
ones are only built. There is no source distribution: pip would compile it on
every other platform, which needs a Rust and a C toolchain. The wheels are not
attached to the GitHub release; PyPI serves each with an attestation that names
`publish-pypi.yml`.

`wheels.yml` also runs weekly, and on a PR that touches the package. No other job
builds the Python package for macOS, Windows or ARM64. A change outside the
package does not start it, be it to a crate the package links or to the
workspace's `Cargo.toml` or `Cargo.lock`. If such a change breaks one of those
platforms, the weekly run or the one before a tag shows it. To check a PR that
moves `uniffi` or `napi`, or edits the release profile, start both workflows on
its branch with `gh workflow run <workflow> --ref <branch>`.

Pre-releases are uploaded too, spelled as Python does: `v1.2.0-rc.1` becomes
`1.2.0rc1`, which pip installs only when asked to.

**Re-running is safe for the same tag.** The upload skips each file name PyPI
already has, without comparing the contents. *Re-run failed jobs* works for
seven days, while the wheels are kept. To start again from scratch:

```bash
gh workflow run publish-pypi.yml --ref main -f tag=v0.4.0
```

Finish a partial upload within 14 days: PyPI accepts no new file for a release
older than that.

A failure here does not invalidate the release. Leave it and the tag alone.
The workflow and its scripts come from `main`, so fix a fault in those there and
dispatch again. The source comes from the tag, so if it does not build on some
platform, this version never reaches PyPI: cut the next patch version with the
fix.

A file on PyPI can never be replaced, even once deleted. To withdraw a bad
version, yank it on PyPI and cut the next patch version.

### The PyPI project

An owner of the `decdn` project on PyPI does this once.

**Before the first upload:** under the project's *Publishing* settings, add
GitHub with owner `decdn`, repository `decdn`, workflow `publish-pypi.yml` and
environment `release`. The environment is the one
[crates.io uses](#trusted-publishing).

**Once the first version has all its wheels:** the project also holds 0.1.0, the
only release of the HTTP client from
[decdn/sdk-python](https://github.com/decdn/sdk-python), as a wheel for any
platform. On a platform without a wheel of ours, pip falls back to it and
installs another API without an error.

- Yank 0.1.0. pip and uv then report that there is no package for the platform,
  and `decdn==0.1.0` still installs.
- Remove the trusted publisher for `decdn/sdk-python`. While it is there, a
  release of that repository can take the name over from this package.

## Publishing to npm

[`.github/workflows/publish-npm.yml`](.github/workflows/publish-npm.yml) uploads
the Node.js package `@decdn/client`, which is built from `crates/napi`.
`sign-release.sh` dispatches it on `main` beside the other two, and it trusts a
release by the same rules: the tag is signed by a key in `KEYS` from `main`, and
`check-release-signed.sh` passes.

A version is nine npm packages. `@decdn/client` holds the JavaScript, and each of
eight platform packages, such as `@decdn/client-linux-x64-gnu`, holds the addon
for one platform. The main package names the eight as optional dependencies at
its own version, and npm installs the one that fits.

The workflow builds them from the tag's commit, through
[`addons.yml`](.github/workflows/addons.yml): Linux with glibc, Linux with musl,
macOS and Windows, each on x86-64 and ARM64. The Linux ones build in PyPA's
`manylinux_2_28` and `musllinux_1_2` images, so they run on glibc 2.28 and later
and on musl 1.2 and later. The packages are then installed and loaded on all
eight platforms, on the oldest Node.js the package supports. `npm_packages.py`
refuses the upload unless there are exactly the nine, at the tag's version. npm
serves each with an attestation that names `publish-npm.yml`.

`addons.yml` also runs weekly, and on a PR that touches the package, `decdn-ffi` or
the Rust toolchain. As with `wheels.yml`, a change to another crate or to the
workspace's `Cargo.toml` or `Cargo.lock` does not start it.

The platform packages go up first. npm
[scans a new version](https://github.blog/changelog/2026-07-28-npm-publish-time-malware-scanning-and-dual-use-metadata/)
before anybody can install it, which takes about five minutes and can take 15 or
more. `@decdn/client` goes up once npm hands out all eight, so an upload that
stops halfway leaves nothing anybody installs. The upload ends once npm hands out
`@decdn/client` too. It waits up to 45 minutes for the platform packages, and as
long again for `@decdn/client`.

A release becomes `latest`. A pre-release goes under the `next` dist-tag, which
`npm install @decdn/client@next` installs. Neither tag moves back: the upload
stops when it names a higher version, even a deprecated one, so publish releases
in order.

**Re-running is safe for the same tag.** The upload skips each package npm
already has at that version. It only warns of one that is from another build.
*Re-run failed jobs* works for seven days, while the packages are kept. To build
again from scratch:

```bash
gh workflow run publish-npm.yml --ref main -f tag=v0.4.0
```

That makes other bytes, so expect the warning for each package that is already
up. It is harmless as long as the tag has not moved.

A failure here does not invalidate the release. Leave it and the tag alone.
The workflow and `npm_packages.py` come from `main`, so fix a fault in those
there and dispatch again. The source comes from the tag, and so does the script
that packs it, so a fault there means this version never reaches npm: cut the
next patch version with the fix.

A version on npm can never be replaced, even once unpublished. To withdraw a bad
one, deprecate it and cut the next patch version:

```bash
npm deprecate @decdn/client@0.4.0 "broken on musl, use 0.4.1"
```

npm refuses to deprecate a version until it has scanned it.

#### When npm holds a package

The upload fails with "npm took … and does not hand it out" when a scan takes
longer than it waits. npm may then hold the package for review, or have blocked
it. Re-running alone changes neither.

1. Look at the package's *Versions* tab on npmjs.com. A version npm still scans
   is *Validating*. Look for mail from npm too: it can tell the publisher of a
   blocked package, with a way to appeal.
2. If the version is not there an hour after the upload, ask
   [npm Support](https://www.npmjs.com/support).
3. Once `npm view @decdn/client-<platform>@<version>` shows it, re-run the upload.
   If that took more than two days, first check the publisher of each package
   that has yet to go up, as [below](#the-npm-packages).
4. If npm does not release it, that version never reaches npm. Cut the next patch
   version, and deprecate the packages of this one that are up.

### The npm packages

An owner of the `decdn` organisation on npm does this once, before the first
upload.

**Create the eight platform packages.** npm takes a trusted publisher only for a
package that exists, so publish an empty `0.0.0-stage` of each by hand, after
`npm login`. npm asks for your second factor:

```bash
for platform in darwin-arm64 darwin-x64 linux-arm64-gnu linux-arm64-musl \
  linux-x64-gnu linux-x64-musl win32-arm64-msvc win32-x64-msvc; do
  dir=$(mktemp -d)
  echo '{"name": "@decdn/client-'"$platform"'", "version": "0.0.0-stage"}' \
    > "$dir/package.json"
  npm publish "$dir" --access public --tag stage
done
```

npm scans these too. Go on once `npm view` shows each.

**Add the trusted publisher** to all nine packages: under the package's
*Settings*, *Trusted publishing*, add GitHub Actions with organisation `decdn`,
repository `decdn`, workflow `publish-npm.yml` and environment `release`, and
allow `npm publish`. The environment is the one
[crates.io uses](#trusted-publishing). Do this **on the day you sign the
release**. A new publisher expires unless a publish with it succeeds within two
days, and `@decdn/client` goes up last.

npm does not check the fields when you save them. The upload then fails with "npm
does not take this workflow for a trusted publisher", and names the package. Its
log has npm's reason, on the line that starts with `npm verbose oidc`. Compare the
fields with the ones above. An expired publisher cannot be edited: delete it and
add it again. Then re-run the upload.

`@decdn/client` already has a publisher, for
[decdn/sdk-typescript](https://github.com/decdn/sdk-typescript), the HTTP client
that versions below 0.4 are. It gets no more releases, so remove that publisher:
while it is there, a release of that repository can take the name over from this
package. `npm_packages.py` refuses a version below 0.4.

## Recovery

**CI failed.** No signed artifact escaped and no pullable image tag was
created, but the tag is on `origin` and an untagged image manifest may exist.
Delete the draft and the tag, fix the problem, and cut again:

```bash
gh release delete v0.1.2 --yes
git push --delete origin v0.1.2
git tag -d v0.1.2
```

The version-bump commit is already on `origin/main` (`release.toml` sets
`push = true`), so it cannot simply be reset away. Either `git revert` it, or
force-push `main` if nothing else has landed — and say which you did, because
one rewrites published history.

Re-running the workflow on the same tag is also fine: the draft creation and
both asset uploads are idempotent. It refuses to touch an already-published
release.

**The signing script stops at the release run or its artifacts.** It compares the
draft with the artifacts of the tag's newest release run, so that run must have
succeeded. If it is still running, wait. If it failed, or an artifact is
missing, re-run all of its jobs, then sign. GitHub allows a re-run for 30 days
after the run started and deletes the artifacts after 90. When neither helps any
more, delete the draft and the tag and cut again.

**The signing script says the draft differs from the run, or holds other files.**
If the run was started again while the script ran, wait for it and sign again.
Otherwise something other than the release run wrote to the draft. Do not sign
it. Find out who changed the asset (the release's assets carry their uploader and
time). A re-run of all jobs replaces the files the run builds, but it removes no
other file: delete those with `gh release delete-asset`. Or delete the draft and
the tag and cut again.

**The tag is pushed but the release was never published.** A public tag with no
release behind it is the one state this flow leaves lying around. Either run the
signing script, or delete the tag as above.

**Abandoned image manifests.** A run whose release is never signed leaves an
untagged manifest in each GHCR package. So does re-running `upload-assets` or
`docker` before signing: the image job pushes fresh manifests, `attach` replaces
the `<stage>-image-digest.txt` files, and the earlier digests stay behind
untagged. They are not pullable by name and cost only
storage, so cleanup is optional. If you do delete one, take care: GHCR keys a
package version by digest and treats tags as metadata on it, so deleting the
wrong version removes the image behind every tag pointing at it, `latest`
included. Match the digest against that image's digest file before deleting anything.

**Anything is already on crates.io, PyPI or npm.** Then the version is spent,
even if only one of them has it, or only one file or package of it. No amount of
deleting tags or releases frees it. `cargo publish` refuses to replace a crate.
The PyPI upload skips a file name that is there, and the npm upload a package
that is there, so a version cut again would end green with the old builds still
served. Do not delete the tag. Yank the affected crates (`cargo yank`, or each
crate's page on crates.io) and the PyPI release, and
[deprecate the npm packages](#publishing-to-npm), then cut the *next* patch
version with the fix. This is why the three uploads are the last irreversible
steps, after every other artifact is verified and published — everything before
them is reversible.

## Before open-sourcing

Two of this workflow's protections are **not enforceable while the repository is
private**, because branch and tag protection are unavailable on the current plan
— the API returns `403 Upgrade to GitHub Pro or make this repository public`.
Making the repository public enables both. Configure them at that point:

1. **Tag protection on `v*`.** Without it, anyone with push access can create a
   release tag. Worse, a `push`-triggered workflow runs the workflow definition
   *from the pushed ref*, so a tag can carry a `release.yml` with the signature
   gate deleted, and that workflow can still request `contents: write` and
   `packages: write`.
2. **Branch protection on `main`.** The gate reads `KEYS` from `origin/main`
   precisely so the tag cannot supply its own trust root. That only means
   something if `main` is protected.

Until both are set, treat the CI gate as defence in depth. The guarantee that
does hold is the maintainer signature, because consumers verify it off-platform
against the fingerprints in [SECURITY.md](SECURITY.md) rather than against
anything GitHub enforces.

## Verifying a release as a consumer would

Worth doing once after the first release signed by a new maintainer's key. The
commands are in [SECURITY.md](SECURITY.md#verify-a-release-tag).
