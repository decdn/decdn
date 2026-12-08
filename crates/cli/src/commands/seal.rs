//! `decdn seal`, `decdn seal key-gen`, `decdn seal derive` and
//! `decdn seal open`: sealed blobs on disk.
//!
//! `decdn seal` streams a plaintext through [`SealWriter`] into a sealed blob
//! and reports the blob's `decdn:` URI, its content id and its epoch count. A
//! file output is staged beside its path and renamed once the whole blob is
//! sealed, so a failed run leaves the path as it was. `decdn seal key-gen`
//! prints a fresh master key. `decdn seal derive` turns the master key into
//! the epoch key of one epoch of one sealed object. `decdn seal open` streams
//! a sealed blob held as a file through [`UnsealReader`], the reader
//! `decdn get --unseal` opens a download with. A command that takes the
//! master key reads it from its text, `env:NAME` or stdin, and never prints
//! it.

use std::future::Future;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr as _;

use anyhow::Context as _;
use decdn_client::unseal::{KeySet, UnsealReader};
use decdn_common::cli::{DeriveArgs, OpenArgs, SealArgs, SealCommand};
use decdn_seal::{
    CHUNK_PLAINTEXT, ContentId, HEADER_LEN, Header, Layout, MasterKey, SealError, SealWriter,
};
use tokio::io::AsyncWriteExt as _;

use super::fetch::StagedOutput;
use super::interrupt::{Interrupted, stop_signal};
use super::key_source::{self, read_key_text};

/// What a finished `decdn seal` reports.
#[derive(Debug)]
pub(crate) struct SealReport {
    /// The blob's `decdn:<blake3 hex>` URI: the BLAKE3 hash of the ciphertext.
    pub(crate) uri: String,
    /// The content id written in the blob's header.
    pub(crate) content_id: ContentId,
    /// The number of epochs the blob's chunks fall into.
    pub(crate) epochs: u64,
}

impl SealReport {
    /// The human report, one `name: value` line per field.
    pub(crate) fn summary(&self) -> String {
        format!(
            "uri: {}\ncontent_id: {}\nepochs: {}",
            self.uri, self.content_id, self.epochs
        )
    }

    /// The report as one line of JSON.
    pub(crate) fn json(&self) -> String {
        serde_json::json!({
            "uri": self.uri,
            "content_id": self.content_id.to_string(),
            "epochs": self.epochs,
        })
        .to_string()
    }
}

/// Run the parsed `decdn seal` command group.
///
/// # Errors
///
/// The key, the input or the output is unusable, or sealing or opening fails;
/// a failed run leaves a file output as it was.
pub async fn seal_dispatch(args: &SealArgs) -> anyhow::Result<()> {
    match &args.command {
        Some(SealCommand::KeyGen) => key_gen(),
        Some(SealCommand::Derive(derive_args)) => derive(derive_args),
        Some(SealCommand::Open(open_args)) => open(open_args).await,
        None => seal(args).await,
    }
}

/// `decdn seal key-gen`: print a fresh master key on stdout.
pub(crate) fn key_gen() -> anyhow::Result<()> {
    println!("{}", new_master_key()?);
    Ok(())
}

/// The `sealm1_` text [`key_gen`] prints: a fresh random master key.
pub(crate) fn new_master_key() -> anyhow::Result<String> {
    Ok(MasterKey::generate()
        .context("draw a master key from the random source")?
        .to_string())
}

/// `decdn seal`: seal the input into the output and print the report to
/// stderr, or as JSON to stdout under `--json`.
pub(crate) async fn seal(args: &SealArgs) -> anyhow::Result<()> {
    let report = sealed(args).await?;
    if args.json {
        println!("{}", report.json());
    } else {
        eprintln!("{}", report.summary());
    }
    Ok(())
}

/// The work of [`seal`]: seals the input into the output and returns the
/// report. It runs on a blocking thread, since it reads and writes files.
pub(crate) async fn sealed(args: &SealArgs) -> anyhow::Result<SealReport> {
    let args = args.clone();
    tokio::task::spawn_blocking(move || seal_blocking(&args))
        .await
        .context("the seal task failed")?
}

/// Whether `path` names stdin or stdout (`-`).
fn is_stdio(path: &Path) -> bool {
    path == Path::new("-")
}

/// [`sealed`] on the calling thread.
fn seal_blocking(args: &SealArgs) -> anyhow::Result<SealReport> {
    let (Some(key), Some(input), Some(output)) = (&args.key, &args.input, &args.output) else {
        anyhow::bail!("--key, -i and -o are required");
    };
    anyhow::ensure!(
        !(args.json && is_stdio(output)),
        "--json needs a file for -o: stdout carries the sealed blob"
    );
    anyhow::ensure!(
        !(key == "-" && is_stdio(input)),
        "--key - and -i - both read stdin; give one of them another source"
    );
    let epoch_chunks = epoch_chunks(args.epoch_size)?;
    let master = MasterKey::from_str(&read_key_text(key)?)
        .map_err(|_| anyhow::anyhow!("--key is not a master key (`sealm1_...`)"))?;
    if !is_stdio(input) && !is_stdio(output) {
        anyhow::ensure!(
            !same_file(input, output)?,
            "the input and the output are the same file: {}",
            input.display()
        );
    }

    let mut source: Box<dyn Read> = if is_stdio(input) {
        Box::new(io::stdin().lock())
    } else {
        Box::new(
            std::fs::File::open(input)
                .with_context(|| format!("open the input {}", input.display()))?,
        )
    };
    if is_stdio(output) {
        let mut out = io::BufWriter::new(io::stdout().lock());
        seal_into(&master, epoch_chunks, source.as_mut(), &mut out)
    } else {
        seal_to_path(&master, epoch_chunks, source.as_mut(), output)
    }
}

/// The chunks per epoch an `--epoch-size` in bytes names, rounded up to whole
/// chunks; `0`, which puts the whole blob in one epoch, when absent.
fn epoch_chunks(epoch_size: Option<u64>) -> anyhow::Result<u32> {
    let Some(bytes) = epoch_size else {
        return Ok(0);
    };
    anyhow::ensure!(bytes > 0, "--epoch-size must be at least 1 byte");
    let chunk = u64::try_from(CHUNK_PLAINTEXT).context("the chunk size fits in 64 bits")?;
    u32::try_from(bytes.div_ceil(chunk)).context("--epoch-size is too large")
}

/// Whether two paths name one file. A path that does not exist yet is
/// resolved through its directory.
fn same_file(a: &Path, b: &Path) -> anyhow::Result<bool> {
    Ok(resolve(a)? == resolve(b)?)
}

/// `path` made absolute with symlinks resolved, though its last component may
/// not exist.
fn resolve(path: &Path) -> anyhow::Result<PathBuf> {
    if let Ok(resolved) = path.canonicalize() {
        return Ok(resolved);
    }
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("{} names no file", path.display()))?;
    let dir = dir
        .canonicalize()
        .with_context(|| format!("resolve the directory of {}", path.display()))?;
    Ok(dir.join(name))
}

/// A writer that hashes every byte on its way to `inner`.
struct HashingWriter<'a> {
    inner: &'a mut dyn Write,
    hasher: blake3::Hasher,
}

impl Write for HashingWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(buf.get(..written).unwrap_or(buf));
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Seals `input` into `out` and reports the blob it wrote. The input's length
/// need not be known.
fn seal_into(
    master: &MasterKey,
    epoch_chunks: u32,
    input: &mut dyn Read,
    out: &mut dyn Write,
) -> anyhow::Result<SealReport> {
    let hashing = HashingWriter {
        inner: out,
        hasher: blake3::Hasher::new(),
    };
    let mut writer = SealWriter::new(hashing, master, epoch_chunks)?;
    let content_id = writer.content_id();
    let plaintext_len = io::copy(input, &mut writer).context("seal the input")?;
    let hashing = writer.finish()?;
    let chunks = Layout::from_plaintext_len(plaintext_len).chunks;
    let epochs = match epoch_chunks {
        0 => 1,
        per_epoch => chunks.div_ceil(u64::from(per_epoch)),
    };
    Ok(SealReport {
        uri: format!("decdn:{}", hashing.hasher.finalize().to_hex()),
        content_id,
        epochs,
    })
}

/// Seals `input` into a temp file beside `dest` and renames it to `dest` once
/// the whole blob is sealed. A failure leaves `dest` as it was.
fn seal_to_path(
    master: &MasterKey,
    epoch_chunks: u32,
    input: &mut dyn Read,
    dest: &Path,
) -> anyhow::Result<SealReport> {
    let staged = StagedOutput::beside(dest)?;
    let mut file = staged.writer()?;
    let report = seal_into(master, epoch_chunks, input, &mut file)?;
    drop(file);
    staged.persist()?;
    Ok(report)
}

/// `decdn seal derive`: print the epoch key of one epoch of one sealed
/// object.
pub(crate) fn derive(args: &DeriveArgs) -> anyhow::Result<()> {
    println!("{}", derived_key(args)?);
    Ok(())
}

/// The `seale1_` text [`derive()`] prints. The object comes from `--blob`
/// when given, and from `--content-id` otherwise; the parser holds exactly
/// one of them.
pub(crate) fn derived_key(args: &DeriveArgs) -> anyhow::Result<String> {
    let content_id = match &args.blob {
        Some(blob) => header_of(blob)?.content_id,
        None => ContentId::from_str(args.content_id.as_deref().unwrap_or_default())
            .map_err(|_| anyhow::anyhow!("--content-id is not 32 hex digits"))?,
    };
    let master = MasterKey::from_str(&read_key_text(&args.key)?)
        .map_err(|_| anyhow::anyhow!("--key is not a master key (`sealm1_...`)"))?;
    Ok(master.epoch_key(&content_id, args.epoch).to_string())
}

/// `decdn seal open`: decrypt the sealed blob at `-i` into `-o`.
///
/// With `--hash`, the input is hashed first and a mismatch fails the run
/// before any byte is opened. The blob's file length is its ciphertext
/// length, which fixes every chunk, so a truncated blob fails at its last
/// chunk rather than ending early.
///
/// # Errors
///
/// A key, the hash, the input or the output is unusable, the hash does not
/// match, the blob is malformed, a chunk fails authentication, or an epoch
/// has no key. A failed run leaves a file output as it was. [`Interrupted`]
/// when a signal stops a run to a file, which removes its temp file first.
pub(crate) async fn open(args: &OpenArgs) -> anyhow::Result<()> {
    open_until(args, stop_signal()).await
}

/// [`open`], stopped when `stop` resolves in place of a signal. `stop` is
/// polled only while the plaintext fills a file.
async fn open_until(args: &OpenArgs, stop: impl Future<Output = ()>) -> anyhow::Result<()> {
    let keys = key_source::key_set("--key", &args.key)?;
    let expected = args.hash.as_deref().map(parse_hash).transpose()?;
    let input = &args.input;
    anyhow::ensure!(
        !is_stdio(input),
        "-i takes a file: the blob's length fixes its chunks, so stdin cannot be opened"
    );
    if !is_stdio(&args.output) {
        anyhow::ensure!(
            !same_file(input, &args.output)?,
            "the input and the output are the same file: {}",
            input.display()
        );
    }
    if let Some(expected) = expected {
        let path = input.clone();
        let actual = tokio::task::spawn_blocking(move || hash_file(&path))
            .await
            .context("the hash task failed")??;
        anyhow::ensure!(
            actual == expected,
            "{} hashes to decdn:{}, not the --hash decdn:{}",
            input.display(),
            actual.to_hex(),
            expected.to_hex()
        );
    }
    let opened = async {
        if is_stdio(&args.output) {
            copy_plaintext(input, keys, &mut tokio::io::stdout(), "--key").await
        } else {
            tokio::select! {
                biased;
                () = stop => Err(Interrupted.into()),
                opened = open_to_file(input, keys, &args.output, "--key") => opened.map(drop),
            }
        }
    };
    opened.await.context("open the sealed blob")
}

/// Open the sealed blob at `sealed` with `keys`, the values of the flag `flag`,
/// into the file `dest`. Returns the plaintext length. The plaintext fills a
/// temp file beside `dest`, which takes its place once every chunk opens, so a
/// failed or dropped run leaves `dest` as it was.
///
/// # Errors
///
/// `sealed` or `dest` is unusable, or the blob does not open
/// ([`unseal_error`]).
pub(crate) async fn open_to_file(
    sealed: &Path,
    keys: KeySet,
    dest: &Path,
    flag: &str,
) -> anyhow::Result<u64> {
    let staged = StagedOutput::beside(dest)?;
    let mut out = tokio::fs::File::from_std(staged.writer()?);
    copy_plaintext(sealed, keys, &mut out, flag).await?;
    drop(out);
    staged.persist()
}

/// Write the plaintext of the sealed blob at `sealed` to `out`, opened with
/// `keys`, the values of the flag `flag`.
async fn copy_plaintext(
    sealed: &Path,
    keys: KeySet,
    out: &mut (impl tokio::io::AsyncWrite + Unpin),
    flag: &str,
) -> anyhow::Result<()> {
    let file = tokio::fs::File::open(sealed)
        .await
        .with_context(|| format!("open the input {}", sealed.display()))?;
    let len = file
        .metadata()
        .await
        .with_context(|| format!("read the length of {}", sealed.display()))?
        .len();
    tokio::io::copy(&mut UnsealReader::new(file, len, keys), out)
        .await
        .map_err(|err| {
            unseal_error(&err, flag)
                .unwrap_or_else(|| anyhow::Error::new(err).context("copy the plaintext"))
        })?;
    out.flush().await.context("write the plaintext")
}

/// The error of a read of an [`UnsealReader`] that failed because the blob does
/// not open, or `None` for any other failure. A missing or wrong key names the
/// key to pass in the flag `flag`.
pub(crate) fn unseal_error(err: &io::Error, flag: &str) -> Option<anyhow::Error> {
    let seal = err.get_ref()?.downcast_ref::<SealError>()?;
    Some(match seal {
        SealError::MissingEpochKey { epoch, .. } | SealError::Authentication { epoch, .. } => {
            anyhow::anyhow!(
                "unseal: {seal} (pass {flag} with the key for epoch {epoch}, or the master key)"
            )
        }
        _ => anyhow::anyhow!("unseal: {seal}"),
    })
}

/// The BLAKE3 hash `text` names, as `decdn:<hex>` or 64 hex digits.
fn parse_hash(text: &str) -> anyhow::Result<blake3::Hash> {
    let hex = text.strip_prefix("decdn:").unwrap_or(text);
    blake3::Hash::from_hex(hex)
        .map_err(|_| anyhow::anyhow!("--hash is not `decdn:<hex>` or 64 hex digits"))
}

/// The BLAKE3 hash of the file at `path`.
pub(crate) fn hash_file(path: &Path) -> anyhow::Result<blake3::Hash> {
    let file =
        std::fs::File::open(path).with_context(|| format!("open the input {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    hasher
        .update_reader(file)
        .with_context(|| format!("hash the input {}", path.display()))?;
    Ok(hasher.finalize())
}

/// The header of the sealed blob at `path`: only its first
/// [`HEADER_LEN`] bytes are read.
fn header_of(path: &Path) -> anyhow::Result<Header> {
    let mut bytes = [0u8; HEADER_LEN];
    std::fs::File::open(path)
        .with_context(|| format!("open the blob {}", path.display()))?
        .read_exact(&mut bytes)
        .with_context(|| format!("read the sealed header of {}", path.display()))?;
    Header::decode(&bytes).with_context(|| format!("{} is not a sealed blob", path.display()))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
