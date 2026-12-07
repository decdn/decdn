//! Arguments for `decdn seal`, `decdn seal key-gen` and `decdn seal derive`.
//!
//! `decdn seal` encrypts a file into a sealed blob (the `DSEAL1` format of
//! `decdn-seal`) that `decdn get --unseal` opens. `decdn seal key-gen` makes a
//! master key. `decdn seal derive` turns the master key into the epoch key a
//! participant needs for one epoch.

use std::path::PathBuf;

use clap::{ArgGroup, Args, Subcommand};

/// `decdn seal`: encrypt a file into a sealed blob, make a master key
/// (`seal key-gen`), or derive an epoch key from a master key
/// (`seal derive`).
///
/// The master key stays with the publisher. The sealed blob is ordinary
/// content: publish it with `decdn origin index` and hand a participant the
/// epoch keys (`seal derive`) for the epochs they may read.
///
/// A key flag takes the key as its text, as `env:NAME` to read the
/// environment variable `NAME`, or as `-` to read it from stdin (a hidden
/// prompt on a terminal, the first line otherwise). A key given as text shows
/// in process listings such as `ps`: prefer `env:NAME` or `-`.
#[derive(Args, Clone, Debug)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
pub struct SealArgs {
    /// The master key, `sealm1_<key>`, as `decdn seal key-gen` prints it:
    /// its text, `env:NAME` to read the environment variable `NAME`, or `-`
    /// to read it from stdin. A key given as text shows in process listings
    /// such as `ps`: prefer `env:NAME` or `-`. `-` cannot also be the input
    /// (`-i -`).
    #[arg(long, value_name = "KEY", required = true)]
    pub key: Option<String>,

    /// The plaintext to seal: a file, or `-` for stdin.
    #[arg(short = 'i', long, value_name = "FILE", required = true)]
    pub input: Option<PathBuf>,

    /// The sealed blob to write: a file, or `-` for stdout. A file is written
    /// atomically (a temp file in the same directory, renamed once the whole
    /// blob is sealed), so a failed run leaves nothing at the path. It may not
    /// be the input file. With `-o -`, a failed run leaves the bytes it
    /// already wrote on stdout.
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
    /// Print a fresh random master key, `sealm1_<key>`, on stdout. Keep it
    /// secret: it opens every epoch of every object sealed under it.
    KeyGen,
    /// Print the epoch key of one sealed object and epoch, `seale1_<epoch>_<key>`.
    /// The key opens that epoch of that object and nothing else.
    Derive(DeriveArgs),
}

/// `decdn seal derive`: the epoch key a participant needs. The object comes
/// from exactly one of `--blob` and `--content-id`.
#[derive(Args, Clone, Debug)]
#[command(group(ArgGroup::new("object").args(["blob", "content_id"]).required(true).multiple(false)))]
pub struct DeriveArgs {
    /// The master key, `sealm1_<key>`: its text, `env:NAME` to read the
    /// environment variable `NAME`, or `-` to read it from stdin. A key given
    /// as text shows in process listings such as `ps`: prefer `env:NAME` or
    /// `-`.
    #[arg(long, value_name = "KEY")]
    pub key: String,

    /// The sealed blob to take the content id from: only its 26 header bytes
    /// are read.
    #[arg(long, value_name = "FILE")]
    pub blob: Option<PathBuf>,

    /// The content id, 32 hex digits, as `decdn seal` reports it.
    #[arg(long, value_name = "HEX")]
    pub content_id: Option<String>,

    /// The epoch to derive the key of, counted from 0.
    #[arg(long, value_name = "N")]
    pub epoch: u64,
}
