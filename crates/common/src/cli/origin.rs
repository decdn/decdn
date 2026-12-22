//! Arguments for the `decdn origin` command group (issues #1904, #3038).
//!
//! An origin root is a local directory or an S3 bucket that holds the
//! publisher's own files. `origin index` writes one `.decdn/{hh}/{H}.meta` per
//! distinct content, naming every path that holds it, so a node serves each blob
//! from the path it already lives at. `origin bundle` writes the manifest of a
//! folder under the root, so one `decdn:` URI addresses the whole folder. Both
//! are offline, config-free work: no running daemon, no `node.toml`, no chain.
//! They live in their own group rather than under `decdn node`, whose every
//! subcommand talks to a running node over the loopback admin surface
//! (`appendix-binaries.md` § Admin surface).

use clap::{Args, Subcommand};

/// Top-level `decdn origin` group.
#[derive(Args, Debug)]
pub struct OriginArgs {
    /// The `decdn origin` subcommand to run.
    #[command(subcommand)]
    pub cmd: OriginCommand,
}

/// Subcommands under `decdn origin`.
#[derive(Subcommand, Debug)]
pub enum OriginCommand {
    /// Index the files under an origin root in place: write one
    /// `.decdn/{hh}/{H}.meta` per distinct content, naming every path that
    /// holds it. A rerun hashes only added and modified files and writes
    /// nothing when the tree is unchanged. Given paths, it indexes only the
    /// files at or below them, at a cost that does not grow with the root.
    Index(OriginIndexArgs),
    /// Write the bundle manifest of a folder under an origin root at
    /// `<folder>/.decdn-bundle` and print its `decdn:<hex>` URI, so one URI
    /// addresses every file in the folder.
    Bundle(OriginBundleArgs),
    /// Write the routes of a custom host to its routes root: one 32-byte
    /// object per URL path, holding the hash of the file at that path, which
    /// a public `decdn gateway` reads to answer the path. `--from` keeps the
    /// routes root in step with an indexed origin root, which it only reads;
    /// `PATH=HASH` pairs write those routes alone.
    Routes(OriginRoutesArgs),
}

/// `decdn origin index`: write the `.decdn/` index of a directory or S3 bucket.
#[derive(Args, Debug)]
pub struct OriginIndexArgs {
    /// The origin root: a local directory or `s3://bucket[/prefix]`. S3
    /// credentials come from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
    /// `AWS_SESSION_TOKEN`; `AWS_REGION` and `AWS_ENDPOINT_URL` pick the endpoint.
    #[arg(value_name = "ROOT")]
    pub root: String,

    /// Files or folders under the root to index, relative to it. With none,
    /// the run covers the whole root: it reads every `.meta`, and it is the
    /// run that drops the sources of files modified or deleted since. With
    /// some, the run lists only them, hashes every file there, and reads and
    /// writes only the `.meta` of each hash it finds, so its cost does not
    /// grow with the root. Pass the paths an upload just wrote. A modified
    /// file's old hash keeps the path as a stale source, and a deleted file
    /// keeps its source, until a run over the whole root.
    #[arg(value_name = "PATH")]
    pub paths: Vec<String>,

    /// Print one JSON object instead of the human report. Shape:
    /// `{"root":"<root>","added":[{"path":"<p>","uri":"decdn:<hex>"}],"modified":[{"path":"<p>","uri":"decdn:<hex>"}],"removed":["<p>"],"unchanged":<n>,"warnings":["<text>"],"failed":[{"path":"<p>","error":"<text>"}]}`.
    #[arg(long)]
    pub json: bool,

    /// Hash added and modified files and report the result, but write and
    /// delete nothing.
    #[arg(long)]
    pub dry_run: bool,

    /// Address an S3 bucket in the URL path instead of the host name, as
    /// most self-hosted S3 servers need.
    #[arg(long)]
    pub s3_path_style: bool,
}

/// `decdn origin bundle`: write the manifest of one folder of an origin root.
#[derive(Args, Debug)]
pub struct OriginBundleArgs {
    /// The origin root: a local directory or `s3://bucket[/prefix]`. S3
    /// credentials come from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and
    /// `AWS_SESSION_TOKEN`; `AWS_REGION` and `AWS_ENDPOINT_URL` pick the endpoint.
    #[arg(value_name = "ROOT")]
    pub root: String,

    /// The folder under the root to bundle, as a relative `/`-separated path.
    /// Every file under it enters the manifest at its path relative to the
    /// folder, except `.decdn/` and every `.decdn-bundle`. The folder must hold
    /// at least one file.
    #[arg(value_name = "FOLDER")]
    pub folder: String,

    /// Print one JSON object instead of the URI. Shape:
    /// `{"folder":"<folder>","uri":"decdn:<hex>","entries":<n>}`.
    #[arg(long)]
    pub json: bool,

    /// Address an S3 bucket in the URL path instead of the host name, as
    /// most self-hosted S3 servers need.
    #[arg(long)]
    pub s3_path_style: bool,
}

/// `decdn origin routes`: write a custom host's routes to its routes root.
#[derive(Args, Debug)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent CLI flags (--copy-cache-control/--json/--dry-run/--s3-path-style), not \
              a state machine"
)]
pub struct OriginRoutesArgs {
    /// The routes root: a local directory or `s3://bucket[/prefix]`, apart
    /// from the origin root. The command writes and deletes objects here.
    /// S3 credentials come from the environment, as for `decdn origin index`.
    #[arg(value_name = "ROUTES_ROOT")]
    pub routes: String,

    /// Routes to write, each `PATH=HASH`: the path relative to the host's
    /// root, and the hash as 64 hex digits or `decdn:<hex>`. Each overwrites
    /// the route at its path; no other route is read or changed.
    #[arg(
        value_name = "PATH=HASH",
        conflicts_with = "from",
        required_unless_present = "from"
    )]
    pub pairs: Vec<String>,

    /// An origin root that `decdn origin index` indexed, read only. The
    /// routes root then gets one route per indexed file at its current
    /// version, loses the route of each path the origin no longer holds,
    /// and keeps the route of a file changed since the index ran, with a
    /// warning to index it again.
    #[arg(long, value_name = "ORIGIN_ROOT")]
    pub from: Option<String>,

    /// The `Cache-Control` to set on each route object, which gateways return
    /// with the file. A gateway reads the route again after its `s-maxage`,
    /// else its `max-age`, held between 30 seconds and 5 minutes, and after
    /// 30 seconds with a `no-cache` or `no-store`. A CDN in
    /// front of the routes root obeys the header too, so pair a long
    /// `max-age` with a short `s-maxage`. At most 256 bytes of ASCII; an
    /// empty value removes the header. With `--from`, a route that has
    /// another header is written again, at no extra read. Without this flag,
    /// `--from` keeps the header of each route, and `PATH=HASH` writes routes
    /// with none. The routes root must be an S3 bucket.
    #[arg(long, value_name = "VALUE")]
    pub cache_control: Option<String>,

    /// Give each route the `Cache-Control` of its file in the origin root,
    /// and none when the file has none. This sends one `HEAD` request for
    /// each indexed file on every run, because a bucket listing does not
    /// include the header. Both roots must be S3 buckets.
    #[arg(long, requires = "from", conflicts_with_all = ["pairs", "cache_control"])]
    pub copy_cache_control: bool,

    /// Print one JSON object instead of the human report. Shape:
    /// `{"routes":"<root>","written":[{"path":"<p>","uri":"decdn:<hex>"}],"deleted":["<p>"],"unchanged":<n>,"warnings":["<text>"]}`.
    #[arg(long)]
    pub json: bool,

    /// Report what would change, but write and delete nothing.
    #[arg(long)]
    pub dry_run: bool,

    /// Address an S3 bucket in the URL path instead of the host name, as
    /// most self-hosted S3 servers need.
    #[arg(long)]
    pub s3_path_style: bool,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
