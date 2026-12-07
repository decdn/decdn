//! Arguments for `decdn seal` and `decdn seal derive`.
//!
//! `decdn seal` encrypts a file into a sealed blob (the `DSEAL1` format of
//! `decdn-seal`) that `decdn get --unseal` opens. `decdn seal derive` turns the
//! master key into the epoch key a participant needs for one epoch.

use std::path::PathBuf;

use clap::{Args, Subcommand};

/// `decdn seal`: encrypt a file into a sealed blob, or derive an epoch key
/// from a master key (`seal derive`).
///
/// The master key stays with the publisher. The sealed blob is ordinary
/// content: publish it with `decdn origin index` and hand a participant the
/// epoch keys (`seal derive`) for the epochs they may read.
#[derive(Args, Clone, Debug)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
pub struct SealArgs {
    /// The master key, `sealm1_<key>`, given as its text, as `$NAME` to read
    /// the environment variable `NAME`, or as `-` to read the first line of
    /// stdin. A key given as text shows in process listings such as `ps`:
    /// prefer `$NAME` or `-`. `-` cannot also be the input (`-i -`).
    #[arg(long, value_name = "KEY", required = true)]
    pub key: Option<String>,

    /// The plaintext to seal: a file, or `-` for stdin.
    #[arg(short = 'i', long, value_name = "FILE", required = true)]
    pub input: Option<PathBuf>,

    /// The sealed blob to write: a file, or `-` for stdout. A file is written
    /// atomically (a temp file in the same directory, renamed once the whole
    /// blob is sealed), so a failed run leaves nothing at the path. It may not
    /// be the input file.
    #[arg(short = 'o', long, value_name = "FILE", required = true)]
    pub output: Option<PathBuf>,

    /// The size of one epoch in bytes, rounded up to a multiple of 65536. Each
    /// epoch has its own key, so a participant given one epoch key reads that
    /// epoch's bytes and no others. Without it, the whole blob is one epoch.
    #[arg(long, value_name = "BYTES")]
    pub epoch_size: Option<u64>,

    /// Print the result as one line of JSON on stdout instead of text on
    /// stderr: `{"uri":"decdn:<hex>","content_id":"<hex>","epochs":<n>}`.
    /// Needs a file for `-o`, since stdout would carry the blob.
    #[arg(long)]
    pub json: bool,

    /// Subcommand of `decdn seal`.
    #[command(subcommand)]
    pub command: Option<SealCommand>,
}

/// Subcommands under `decdn seal`.
#[derive(Subcommand, Clone, Debug)]
pub enum SealCommand {
    /// Print the epoch key of one sealed object and epoch, `seale1_<epoch>_<key>`.
    /// The key opens that epoch of that object and nothing else.
    Derive(DeriveArgs),
}

/// `decdn seal derive`: the epoch key a participant needs.
#[derive(Args, Clone, Debug)]
pub struct DeriveArgs {
    /// The master key, `sealm1_<key>`: its text, `$NAME` to read the
    /// environment variable `NAME`, or `-` for the first line of stdin. A key
    /// given as text shows in process listings such as `ps`: prefer `$NAME`
    /// or `-`.
    #[arg(long, value_name = "KEY")]
    pub key: String,

    /// The sealed blob to take the content id from: only its 26 header bytes
    /// are read.
    #[arg(long, value_name = "FILE", conflicts_with = "content_id")]
    pub blob: Option<PathBuf>,

    /// The content id, 32 hex digits, as `decdn seal` reports it.
    #[arg(long, value_name = "HEX")]
    pub content_id: Option<String>,

    /// The epoch to derive the key of, counted from 0.
    #[arg(long, value_name = "N")]
    pub epoch: u64,
}
