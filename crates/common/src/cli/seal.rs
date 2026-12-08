//! Arguments for `decdn seal`, `decdn seal key-gen`, `decdn seal derive` and
//! `decdn seal open`.
//!
//! `decdn seal` encrypts a file into a sealed blob (the `DSEAL1` format of
//! `decdn-seal`) that `decdn get --unseal` opens as it downloads and
//! `decdn seal open` opens from a file. `decdn seal key-gen` makes a master
//! key. `decdn seal derive` turns the master key into the epoch key a
//! participant needs for one epoch.

use std::path::PathBuf;

use clap::{ArgGroup, Args, Subcommand};

/// `decdn seal`: encrypt a file into a sealed blob, make a master key
/// (`seal key-gen`), derive an epoch key from a master key (`seal derive`),
/// or decrypt a sealed blob on disk (`seal open`).
///
/// The master key stays with the publisher. The sealed blob is ordinary
/// content: publish it with `decdn origin index` and hand a participant the
/// epoch keys (`seal derive`) for the epochs they may read. `decdn get
/// --unseal` and `seal open` open a blob from its start, so a participant who
/// may read epoch N needs the keys of epochs 0 to N.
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
    /// blob is sealed), so a failed run leaves the path as it was. It may not
    /// be the input file. With `-o -`, a failed run leaves the bytes it
    /// already wrote on stdout.
    #[arg(short = 'o', long, value_name = "FILE", required = true)]
    pub output: Option<PathBuf>,

    /// The size of one epoch in bytes, rounded up to a multiple of 65536. An
    /// epoch is a run of the blob's bytes with its own key. A participant reads
    /// from the start of the blob up to the first epoch they hold no key for,
    /// and needs every epoch's key to open the blob into a file. Without it,
    /// the whole blob is one epoch.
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
    /// Print the epoch key of one sealed object and epoch,
    /// `seale1_<content id>_<epoch>_<key>`. The key reads that epoch of that
    /// object and nothing else.
    Derive(DeriveArgs),
    /// Decrypt a sealed blob already on disk into its plaintext, the way
    /// `decdn get --unseal` decrypts one as it downloads. Every chunk is
    /// authenticated before its plaintext is written.
    Open(OpenArgs),
}

/// `decdn seal open`: decrypt a sealed blob held as a file.
#[derive(Args, Clone, Debug)]
pub struct OpenArgs {
    /// A key that opens the blob: the master key, `sealm1_<key>`, or an epoch
    /// key, `seale1_<content id>_<epoch>_<key>`. Repeat it to give the key of
    /// each epoch. Each value is the key's text, `env:NAME` to read the
    /// environment variable `NAME`, or `-` to read it from stdin. A key given
    /// as text shows in process listings such as `ps`: prefer `env:NAME` or
    /// `-`. The blob opens from its start, so the keys must include the master
    /// key or the key of epoch 0, and a run stops at the first epoch it holds
    /// no key for: a file output needs the key of every epoch.
    #[arg(long, value_name = "KEY", required = true)]
    pub key: Vec<String>,

    /// The sealed blob to open: a file. Its length fixes every chunk, so a
    /// truncated blob fails.
    #[arg(short = 'i', long, value_name = "FILE")]
    pub input: PathBuf,

    /// The plaintext to write: a file, or `-` for stdout. A file is written
    /// atomically (a temp file in the same directory, renamed once the whole
    /// blob is open), so a failed run leaves the path as it was. It may not
    /// be the input file. With `-o -`, a failed run leaves the plaintext of
    /// the chunks it already opened on stdout.
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: PathBuf,

    /// The blob's expected BLAKE3 hash, as `decdn:<hex>` or 64 hex digits.
    /// The input is hashed before any byte is opened, and a mismatch fails
    /// the run. Without it, only the chunk tags vouch for the bytes: anyone
    /// who holds the key of epoch 0 can forge the whole blob, and anyone who
    /// holds a later epoch's key can forge that epoch or end the blob in it.
    #[arg(long, value_name = "HASH")]
    pub hash: Option<String>,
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
