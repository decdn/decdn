//! Arguments for `decdn get <URI>` (#2449): one command for a blob, a whole
//! bundle, or one bundle entry, named by a `decdn:` URI
//! (`adr/appendix-bundles.md` § `decdn:` URIs).
//!
//! The URI stays a `String` here: `decdn-common` does not depend on
//! `decdn-client`, which owns the `DecdnUri` parser. The `cli` binary parses it
//! and routes the target to the blob fetch or the bundle pull.

use std::path::PathBuf;

use clap::Args;

use super::fetch::ClientFetchArgs;

/// The default `--jobs` of a bundle pull.
pub const DEFAULT_JOBS: usize = 4;

/// The default `--max-lane-streams` of a bundle pull.
pub const DEFAULT_MAX_LANE_STREAMS: u16 = 4;

/// `decdn get` — pull what a `decdn:` URI names over the paid `cdn/client/v1`
/// path.
///
/// - `decdn:<hash>`: the raw blob. `-o` is the destination file, or `-` for
///   stdout. Without `-o`, the blob lands at `./<hash>`.
/// - `decdn:<hash>/`: every entry of the bundle whose manifest has this hash.
///   `-o` is the output directory. Without `-o`, it is `./<hash>/`.
/// - `decdn:<hash>/<path>`: that one bundle entry. `-o` is the output
///   directory, and the file lands at `<OUT>/<path>`. Without `-o`, the file
///   lands at `./<name>`, where `<name>` is the last segment of `<path>`.
///   With `-o -`, the entry streams to stdout as one blob and takes no
///   bundle-only flag.
///
/// A `?ns=<id>` in the URI is the namespace routing hint (ADR 002) for every
/// request of the run: the manifest blob and each entry. The bundle-only flags
/// are an error on a blob URI, except `--dry-run`, and `--json` with
/// `--dry-run`. The entry filters (`--include`, `--exclude`, `--select`) are
/// an error on an entry URI.
#[derive(Args, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent CLI flags (--overwrite/--dry-run/--open-pool/--json/--select), not a \
              state machine"
)]
pub struct GetArgs {
    /// The `decdn:` URI to pull: `decdn:<hash>[/<path>][?ns=<id>]`.
    #[arg(value_name = "URI")]
    pub uri: String,

    /// The destination. For a blob URI, the file to write, or `-` to stream
    /// verified bytes to stdout. The blob gathers in `<PATH>.decdn/`, which a
    /// later run resumes, and takes the place of a file at `<PATH>` once it is
    /// complete. A symbolic link at `<PATH>` is replaced too, and the file it
    /// names stays as it is; with `--unseal`, the link stays and that file is
    /// replaced. For a bundle or entry URI, the output directory (created if
    /// absent); each entry's relative path resolves within it, and
    /// `..`/absolute/escaping paths are rejected. An entry URI also takes `-`,
    /// to stream that one entry to stdout.
    ///
    /// Without `-o`, a blob lands at `./<hash>`, a bundle in `./<hash>/`, and
    /// an entry at `./<name>`, the last segment of its path. A bundle or entry
    /// pull without `-o` then refuses two kinds of path. It refuses a hidden
    /// path, one with a `.`-prefixed component (the entry's `<name>`
    /// included); only an explicit `-o` takes such a path. It also refuses a
    /// path that holds a file no earlier pull of the same entry (or of the
    /// same bytes) left there unchanged, unless `--overwrite`.
    #[arg(short = 'o', long, value_name = "PATH")]
    pub output: Option<PathBuf>,

    /// Write the run's pull receipt to this file as JSON (atomically: temp in
    /// the same directory, then rename). The receipt holds each node's first
    /// signed answer for each hash it served, and the voucher each lane's
    /// claim rests on; `decdn receipt verify <PATH>` re-checks them offline,
    /// and `decdn receipt settle <PATH>` adds the on-chain redemptions once
    /// nodes redeem. The path is checked before the pull pays anything, and
    /// may not name the blob's destination or a bundle entry's. A run that
    /// succeeds without paying writes no receipt and removes a file an earlier
    /// run left at the path; a failed run and a `--dry-run` leave it alone, and
    /// so does an `--unseal` run that opens the blob the file is a receipt for.
    #[arg(long, value_name = "PATH")]
    pub receipt: Option<PathBuf>,

    /// Bundle only: maximum concurrent entry fetches across the whole run
    /// [default: 4]. Each distinct blob is one unit of work holding one slot.
    #[arg(long, value_name = "N")]
    pub jobs: Option<usize>,

    /// Bundle only: maximum concurrent streams to one `(pool, signer,
    /// provider)` lane [default: 4]. Same-lane streams share one cumulative
    /// voucher watermark, and the serving node credits each stream's delivered
    /// bytes from that shared lane fairly (a slow stream is paid from the
    /// headroom a faster sibling opened), so same-lane concurrency is safe and
    /// this only bounds how many streams touch one provider at once.
    /// Cross-lane parallelism (distinct providers) is bounded by `--jobs`
    /// regardless.
    ///
    /// One connection per node carries every stream of the command, so the
    /// bound (1 to 64) stays below the node's limit of concurrent streams on
    /// one connection.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u16).range(1..=64))]
    pub max_lane_streams: Option<u16>,

    /// Whole-bundle only: pull only entries whose POSIX relative path matches
    /// one of these globs (`models/*.bin`), matched against the manifest's
    /// `path` field, never the on-disk absolute path. Repeatable: an entry
    /// passes the include gate if it matches any one. Absent => every entry
    /// passes the gate. gitignore semantics: `*` does not cross `/`, `**`
    /// recurses.
    #[arg(long = "include", value_name = "GLOB", action = clap::ArgAction::Append)]
    pub include: Vec<String>,

    /// Whole-bundle only: skip entries whose POSIX relative path matches one
    /// of these globs, matched against the manifest's `path` field.
    /// Repeatable: every pattern is OR-ed. `--exclude` wins over `--include`:
    /// an entry matching both is skipped. Same gitignore glob semantics as
    /// `--include`.
    #[arg(long = "exclude", value_name = "GLOB", action = clap::ArgAction::Append)]
    pub exclude: Vec<String>,

    /// Whole-bundle only: choose which files to pull interactively. Opens the
    /// (post-`--include`/`--exclude`) file list in `$VISUAL`/`$EDITOR`, one
    /// `path` per line. Comment out (prefix `#`) or delete any line to skip
    /// that file; save and exit to pull the rest. Requires an interactive
    /// terminal; incompatible with `--json` and `--dry-run`.
    #[arg(long)]
    pub select: bool,

    /// Bundle only: re-fetch and overwrite entries whose destination file
    /// already exists. Default is skip-existing (resume-friendly): a path
    /// skips when its saved `.decdn-manifest.json` record still matches the
    /// file's hash, size, and mtime — the fast path, which trusts that gate
    /// without re-hashing — or, failing that, when re-hashing its on-disk
    /// bytes matches the manifest. A file byte-identical to one already
    /// anywhere else in the output root is likewise reused with no download:
    /// it is linked (or copied) from that on-disk file once its hash is
    /// confirmed by a re-hash. Use `--overwrite` to force a full re-fetch of
    /// every entry, for example when the output directory may have been
    /// modified outside `decdn` (an in-place edit that keeps a file's size and
    /// mtime is otherwise trusted by the fast path). It skips consulting
    /// `.decdn-manifest.json` for skip decisions, so it disables both the
    /// skip-existing path and the whole-root reuse above; the file is still
    /// read and rewritten with the run's results. It also fetches the
    /// manifest again instead of reading the output root's cached copy. It
    /// does not lift the refusal of a hidden path without `-o`.
    #[arg(long)]
    pub overwrite: bool,

    /// Print what the run would pull and its price, then exit. The price
    /// comes from the rates the nodes sign: the dry run unlocks the keystore
    /// and names the pool as a pull does, opens one stream to every node a
    /// pull can draw from and cancels it before any voucher, and reads the
    /// node registry when the peer store cannot supply it. It prints the
    /// size, the nodes that hold the content and their rates, the
    /// `--max-rate-per-mb` ceiling, and the cost of a fresh pull (files
    /// already on disk still count): on the cheapest node, on the most
    /// expensive, and the likely cost over the nodes the pull would use.
    ///
    /// For a bundle, the plan lists the entries (paths + sizes, after the
    /// entry filters; files already present are still listed) and the price.
    /// Both need the manifest, which comes from the output directory's cache
    /// that an earlier pull or dry run left there. With no cached manifest,
    /// the dry run lists no entries and names `--fetch-manifest`. Without
    /// `--fetch-manifest`, a dry run pays nothing and sends no transaction.
    #[arg(long)]
    pub dry_run: bool,

    /// With `--dry-run`, fetch a bundle manifest that the output directory
    /// does not cache, with a small paid pull from your open pool, and cache
    /// it for the pull that follows. That manifest fetch is the only payment
    /// the dry run makes: it sends no other voucher, and it opens no pool
    /// unless `--open-pool` is given. An open pool of your own still gets a
    /// `topUp` back to the working deposit when it runs low, or when a node
    /// refuses it for funds and it lacks at least a fifth of that deposit.
    /// Such a `topUp` escrows USDC and pays gas. With this flag, a quote that
    /// fails fails the dry run.
    #[arg(long, requires = "dry_run")]
    pub fetch_manifest: bool,

    /// With `--fetch-manifest`, and no open pool, let the manifest fetch open
    /// one. Opening escrows the working deposit
    /// (`--working-deposit-micro-usdc` or
    /// `blockchain.buyer_working_deposit_micro_usdc`, 10 USDC by default) and
    /// pays gas for the `openPool`, and for an approve when the allowance is
    /// short. Without the flag, a manifest fetch with no open pool stops
    /// before either. `decdn pool open` is the other way to fund a pool
    /// first. A capability (`--capability` or `--capability-file`) opens no
    /// pool, so the two do not go together.
    #[arg(
        long,
        requires = "fetch_manifest",
        conflicts_with_all = ["capability", "capability_file"]
    )]
    pub open_pool: bool,

    /// Emit one line of JSON instead of human-readable output: the run's
    /// summary for a bundle, or the plan with its quote under `--dry-run`.
    /// A blob URI takes it only with `--dry-run`.
    #[arg(long)]
    pub json: bool,

    /// Open a sealed blob (`decdn seal`) and write its plaintext. Repeatable.
    /// Each value is an epoch key, `seale1_<content id>_<epoch>_<key>`, which
    /// opens that one epoch of that object, or the master key,
    /// `sealm1_<key>`, which opens every epoch (one master key per run). A key is given as its text, as `env:NAME` to
    /// read the environment variable `NAME`, or as `-` to read it from stdin
    /// (a hidden prompt on a terminal, the first line otherwise; one `-` per
    /// run). A key given as text shows in process listings such as `ps`:
    /// prefer `env:NAME` or `-`. The blob opens from its start, so the keys
    /// must include the master key or the key of epoch 0.
    ///
    /// Takes a blob URI, or an entry URI with `-o -`; `-o` may not name a
    /// directory or a device. Each chunk's plaintext is written only after the chunk
    /// authenticates; a chunk that fails, or an epoch with no key, ends the
    /// run with an error that names it.
    ///
    /// With `-o -`, the blob opens as it streams, so the chunks before a
    /// failure are already on stdout. A file needs the key of every epoch:
    /// the sealed blob downloads to `<FILE>.decdn-sealed`, and resumes like
    /// any download, then opens into the file and is removed. If it does not
    /// open, it stays, and a run with the right keys opens it without
    /// fetching it again. Both files are on disk until the blob is open. A
    /// sealed blob already at `<FILE>` opens in place, with no fetch.
    #[arg(long, value_name = "KEY", action = clap::ArgAction::Append, conflicts_with = "dry_run")]
    pub unseal: Vec<String>,

    /// Retrieval flags: peer discovery, chain and payment-pool coordinates,
    /// the source cap and the give-up limit.
    #[command(flatten)]
    pub common: ClientFetchArgs,
}
