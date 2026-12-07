//! `decdn seal`, `decdn seal key-gen` and `decdn seal derive`: the publisher
//! side of sealed blobs.
//!
//! `decdn seal` streams a plaintext through [`SealWriter`] into a sealed blob
//! and reports the blob's `decdn:` URI, its content id and its epoch count. A
//! file output is staged beside its path and renamed once the whole blob is
//! sealed, so a failed run leaves nothing at the path. `decdn seal key-gen`
//! prints a fresh master key. `decdn seal derive` turns the master key into
//! the epoch key of one epoch of one sealed object. A command that takes the
//! master key reads it from its text, `env:NAME` or stdin, and never prints
//! it.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr as _;

use anyhow::Context as _;
use decdn_common::cli::{DeriveArgs, SealArgs, SealCommand};
use decdn_seal::{CHUNK_PLAINTEXT, ContentId, HEADER_LEN, Header, Layout, MasterKey, SealWriter};

use super::fetch::StagedOutput;
use super::key_source::read_key_text;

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
/// The key, the input or the output is unusable, or sealing fails; a failed
/// run leaves nothing at a file output.
pub async fn seal_dispatch(args: &SealArgs) -> anyhow::Result<()> {
    match &args.command {
        Some(SealCommand::KeyGen) => key_gen(),
        Some(SealCommand::Derive(derive_args)) => derive(derive_args),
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
/// the whole blob is sealed. A failure leaves nothing at `dest`.
fn seal_to_path(
    master: &MasterKey,
    epoch_chunks: u32,
    input: &mut dyn Read,
    dest: &Path,
) -> anyhow::Result<SealReport> {
    let staged = StagedOutput::beside(dest)?;
    let mut file = staged.writer()?;
    let report = seal_into(master, epoch_chunks, input, &mut file)?;
    file.sync_all().context("sync the sealed blob to disk")?;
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

/// The header of the sealed blob at `path`: only its first
/// [`HEADER_LEN`] bytes are read.
fn header_of(path: &Path) -> anyhow::Result<Header> {
    let mut bytes = [0u8; HEADER_LEN];
    std::fs::File::open(path)
        .with_context(|| format!("open the blob {}", path.display()))?
        .read_exact(&mut bytes)
        .with_context(|| format!("{} is shorter than a sealed header", path.display()))?;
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
