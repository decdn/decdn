//! [`ClientRangedStore`]: the client-side [`RangedStore`](decdn_bao_range::RangedStore)
//! backend over an iroh-blobs store (ADR 038, #2881).
//!
//! A store lives in a directory of its own, opened as a `BlobDir`: a single
//! download keeps one at `<dest>.decdn` beside its destination
//! (`store_dir_for`), and a bundle pull keeps one for every entry of the run.
//! The store holds the verified bytes, their outboard and the present ranges,
//! so a resumed download reads what an earlier run fetched from the store
//! alone. Once a blob is complete, `finalize` exports it to its destination.
//! The store follows symbolic links, so a directory that is one, or that holds
//! one, is refused.
//! Each run proves the blob's size again before it plans, so the store keeps
//! no size of its own beyond what the store's entry proves.
//!
//! An export moves the blob's data file to its destination, and the store's
//! entry then refers to that file. A store that outlives the export holds a
//! lost export once no file is at that path: the entry reads complete, its
//! bytes cannot be read, and a fresh import into it is ignored. An export also
//! makes one when it removes, at its own destination, an earlier export whose
//! bytes changed since. A fetch that
//! meets one ends with `StaleStoreEntry`, and only a new store fetches that
//! blob again. The store cannot say why a file did not open, so a lost export
//! is told by the files alone: the store's own data file for the entry is
//! gone, which a move out removes, and no file is at the export path. A
//! complete entry that fails its read in any other state is a store fault.
//!
//! The store is keyed by offset. It holds the size `bound` the planner works
//! to and the `proven` size: a size proof sets both
//! ([`ClientRangedStore::prove_size`]), and a leg that verifies the final chunk
//! of its claimed tree proves that size. Each leg verifies under the size its
//! sender proves in the leg's header: `ingest_stream` aligns the leg under that
//! size and decodes with `BaoTree::new(size, IROH_BLOCK_SIZE)`. A verified leaf
//! is a genuine byte at its genuine offset, so the store's entry and the
//! verified chunk ranges do not depend on the size.
//!
//! `present` is kept in memory: read from the store's entry when the store
//! opens, and extended only after a batch of verified items is written to the
//! store. So a reader of `present` never asks the store for a byte it does not
//! hold.

use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::Context as _;
use bao_tree::io::BaoContentItem;
use bao_tree::io::fsm::{ResponseDecoder, ResponseDecoderNext};
use bao_tree::{BaoTree, ChunkNum, ChunkRanges};
use bytes::Bytes;
use decdn_bao_range::{AlignedRange, IROH_BLOCK_SIZE, RangedFuture, RangedStore, RangedStoreError};
use iroh_blobs::Hash;
use iroh_blobs::api::Store;
use iroh_blobs::api::blobs::{BlobStatus, ExportMode, ExportOptions};
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::store::fs::options::Options;
use tokio_util::task::TaskTracker;

use crate::sink::{StashedFault, decode_failure};
use crate::source::IngestEnd;

/// A failure to write one blob's export destination. It keeps the failure as
/// its source, so fault classification finds the I/O error under it and can
/// tell a fault of this one file from a fault of the whole store.
#[derive(Debug)]
pub(crate) struct ExportFault(pub(crate) Box<dyn std::error::Error + Send + Sync>);

impl std::fmt::Display for ExportFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the export destination could not be written")
    }
}

impl std::error::Error for ExportFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// An export destination failure as a [`RangedStoreError::Backend`] marked
/// [`ExportFault`].
fn export_backend(e: impl std::error::Error + Send + Sync + 'static) -> RangedStoreError {
    backend(ExportFault(Box::new(e)))
}

/// Verified items in flight between the decode loop and the store's import
/// task.
const IMPORT_CAP: usize = 32;

/// The writes and reads of one blob that may wait in its store at once. The
/// file store queues at most 32 commands per blob and answers the next one
/// with a busy error, so this stays below 32 and leaves room for the
/// one-off commands (status, observe, export).
const STORE_SLOTS: u32 = 16;

/// A blob's [`STORE_SLOTS`], all free.
fn store_slots() -> Arc<tokio::sync::Semaphore> {
    Arc::new(tokio::sync::Semaphore::new(STORE_SLOTS as usize))
}

/// The directory a download to `dest` keeps its store in: `<dest>.decdn`,
/// beside `dest`.
///
/// # Errors
///
/// `dest` has no file name.
pub(crate) fn store_dir_for(dest: &Path) -> anyhow::Result<PathBuf> {
    let name = dest
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("download path {} has no file name", dest.display()))?;
    let mut dir = name.to_os_string();
    dir.push(".decdn");
    Ok(dest.with_file_name(dir))
}

/// The store holds a lost export of the blob a fetch needs: the entry reads
/// complete, but no file is at the path the blob was exported to, so its
/// bytes cannot be read and a fresh import into the entry is ignored. Only a
/// new store fetches the blob again. A download's own store is removed when
/// it meets the lost export, and the download fetches from an empty store; a
/// second lost export in the same download ends it with this error. A bundle
/// run's store is removed when the run closes it.
#[derive(Debug, thiserror::Error)]
#[error(
    "the download store holds a lost export of this file; the store is removed by the time the \
     run ends, and a new run fetches the file again"
)]
pub(crate) struct StaleStoreEntry;

/// An iroh-blobs file store opened in one directory. One download, or one
/// bundle run, holds one, so no two processes open the same directory. The
/// store runs with no garbage collection: the caller removes the whole
/// directory once nothing in it is needed ([`Self::remove`]).
#[derive(Debug, Clone)]
pub(crate) struct BlobDir {
    fs: FsStore,
    path: PathBuf,
    /// The store commands its blobs run in tasks of their own
    /// ([`ClientRangedStore::in_slot`]), which [`Self::shutdown`] waits for.
    tasks: TaskTracker,
    /// The options the store opened with: where it keeps each entry's data
    /// file, and which entries it keeps in its database instead.
    opts: Options,
}

impl BlobDir {
    /// Open (or create) the store in `path`.
    ///
    /// The store works by path and follows links, so a directory that is a
    /// symbolic link, or that holds one, is refused ([`refuse_links_in`]).
    ///
    /// # Errors
    ///
    /// The directory is a link or holds one, it cannot be checked or created, or
    /// the store cannot load: another process holds it, or its database is
    /// unreadable.
    pub(crate) async fn open(path: &Path) -> anyhow::Result<Self> {
        refuse_links_in(path.to_path_buf()).await?;
        tokio::fs::create_dir_all(path)
            .await
            .with_context(|| format!("create store dir {}", path.display()))?;
        let opts = Options::new(path);
        let fs = FsStore::load_with_opts(path.join("blobs.db"), opts.clone())
            .await
            .with_context(|| format!("open store {}", path.display()))?;
        Ok(Self {
            fs,
            path: path.to_path_buf(),
            tasks: TaskTracker::new(),
            opts,
        })
    }

    /// A [`ClientRangedStore`] for `root` in this directory, sized to
    /// `bound_hint` until a size is proven. `export_to` is where `finalize`
    /// puts the complete blob, if anywhere, and where
    /// [`ClientRangedStore::is_lost_export`] looks for an earlier export.
    ///
    /// # Errors
    ///
    /// The store cannot answer for `root`'s entry.
    pub(crate) async fn blob(
        &self,
        root: [u8; 32],
        bound_hint: u64,
        export_to: Option<PathBuf>,
    ) -> anyhow::Result<ClientRangedStore> {
        let mut store =
            ClientRangedStore::open_in(Store::from(self.fs.clone()), root, bound_hint, export_to)
                .await?;
        store.own_data = Some(OwnData {
            path: self.opts.path.data_path(&Hash::from_bytes(root)),
            inlined_up_to: self.opts.inline.max_data_inlined,
        });
        store.tasks = self.tasks.clone();
        Ok(store)
    }

    /// Wait for the store commands of its blobs, then commit everything the
    /// store holds and stop it. A command a caller dropped still runs to the
    /// store's answer ([`ClientRangedStore::in_slot`]), so none runs against
    /// the store once it stops. A store that is dropped instead stops without
    /// waiting, and its last half second of writes may not reach its
    /// database; the store rebuilds what it can of them from its data files
    /// on the next open.
    ///
    /// # Errors
    ///
    /// The store's actor is gone.
    pub(crate) async fn shutdown(&self) -> anyhow::Result<()> {
        self.tasks.close();
        self.tasks.wait().await;
        self.fs
            .shutdown()
            .await
            .with_context(|| format!("shut down store {}", self.path.display()))
    }

    /// Stop the store and remove its directory, also when it cannot stop.
    ///
    /// # Errors
    ///
    /// The directory cannot be removed.
    pub(crate) async fn remove(self) -> anyhow::Result<()> {
        if let Err(err) = self.shutdown().await {
            tracing::debug!(
                error = %decdn_common::redact::sanitize_err_chain(&err),
                "a store that is removed did not stop"
            );
        }
        remove_store_dir(&self.path).await
    }
}

/// Refuse a download to the file `dest` whose store directory is a symbolic
/// link, or holds one where the store would follow it. A caller runs it before
/// the first step that can open a payment pool; the store runs the same check as
/// it opens.
///
/// # Errors
///
/// `dest` has no file name, there is such a link, or a path cannot be checked.
pub async fn check_store_dir(dest: &Path) -> anyhow::Result<()> {
    refuse_links_in(store_dir_for(dest)?).await
}

/// Refuse a store directory `dir` that is a symbolic link, or that holds one
/// where the store would follow it: at its data or temp directory, at its
/// database, or at a file in its data directory. An entry in the temp directory
/// needs no check: the store opens only files that it creates there under fresh
/// random names, and it removes a leftover by its name. A hard link is not
/// looked for.
///
/// # Errors
///
/// There is such a link, or a path cannot be checked. Both are this side's
/// fault ([`refuse_link`]).
pub(crate) async fn refuse_links_in(dir: PathBuf) -> anyhow::Result<()> {
    tokio::task::spawn_blocking(move || {
        let paths = Options::new(&dir).path;
        for path in [
            dir.as_path(),
            paths.data_path.as_path(),
            paths.temp_path.as_path(),
            dir.join("blobs.db").as_path(),
        ] {
            refuse_link(path, &dir)?;
        }
        let unreadable = || format!("list the store directory {}", paths.data_path.display());
        let files = match std::fs::read_dir(&paths.data_path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            files => files.with_context(unreadable)?,
        };
        for file in files {
            refuse_link(&file.with_context(unreadable)?.path(), &dir)?;
        }
        Ok(())
    })
    .await
    .context("the store link check")?
}

/// Refuse a symbolic link at `path`, which is `store` or is in it: the
/// directory whose removal starts the download again. A path with nothing at it
/// passes.
///
/// # Errors
///
/// `path` is a link, marked [`decdn_bao_range::StoreFault`], or it cannot be
/// checked.
pub(crate) fn refuse_link(path: &Path, store: &Path) -> anyhow::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(anyhow::Error::new(
            decdn_bao_range::StoreFault,
        )
        .context(format!(
            "{} is a link, and a download keeps its partial files only in a directory of its \
                 own; move what it names back to that path to keep the bytes already downloaded, \
                 or remove {} to fetch them again",
            path.display(),
            store.display()
        ))),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("look up {}", path.display())),
    }
}

/// Remove what is at the export path `path` when the export would write through
/// it: a symbolic link, or a file that has another name too. With
/// `reads_export`, the store reads the blob from an earlier export, which can be
/// the file at `path`, so that file goes as well: it no longer holds the blob,
/// and the store cannot copy a file onto itself.
///
/// Any other file stays, and the export replaces it: by one rename where the
/// store moves its data file, and in place otherwise. A directory or a device
/// also stays, for the export to meet. The removal and the export are separate
/// steps, so an export that then fails leaves nothing at `path`.
///
/// # Errors
///
/// `path` cannot be looked up, or what is there cannot be removed. The error
/// names `path` and keeps its kind.
async fn clear_export_name(path: &Path, reads_export: bool) -> io::Result<()> {
    let named = |what: &str, e: io::Error| {
        io::Error::new(e.kind(), format!("{what} {}: {e}", path.display()))
    };
    let meta = match tokio::fs::symlink_metadata(path).await {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(named("look up", e)),
    };
    let link = meta.file_type().is_symlink();
    if link || (meta.is_file() && (reads_export || has_other_names(&meta))) {
        tokio::fs::remove_file(path)
            .await
            .map_err(|e| named("remove the file or link at", e))?;
    }
    Ok(())
}

/// Whether the file `meta` describes can have another name.
#[cfg(unix)]
fn has_other_names(meta: &std::fs::Metadata) -> bool {
    std::os::unix::fs::MetadataExt::nlink(meta) > 1
}

/// Whether the file `meta` describes can have another name. The count is not in
/// its metadata here, so any file can.
#[cfg(not(unix))]
const fn has_other_names(_meta: &std::fs::Metadata) -> bool {
    true
}

/// Remove the store directory `path`, if there is one.
///
/// # Errors
///
/// The directory cannot be removed.
pub(crate) async fn remove_store_dir(path: &Path) -> anyhow::Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => {
            Err(anyhow::Error::from(e).context(format!("remove store dir {}", path.display())))
        }
    }
}

/// The size and presence state of one [`ClientRangedStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct StoreState {
    /// The size, in bytes, the planner works to: the caller's hint until a size
    /// is proven, then the proven size.
    bound: u64,
    /// The size a size proof or a verified final chunk proved, if any.
    proven: Option<u64>,
    /// Chunk ranges the store holds verified.
    present: ChunkRanges,
}

impl StoreState {
    /// A fresh state for a store that holds nothing yet.
    fn empty(bound: u64) -> Self {
        Self {
            bound,
            proven: None,
            present: ChunkRanges::empty(),
        }
    }

    /// Record that `size` is proven: the bound becomes it.
    const fn prove(&mut self, size: u64) {
        self.proven = Some(size);
        self.bound = size;
    }
}

/// Where a file store keeps one entry's own data.
#[derive(Debug, Clone)]
struct OwnData {
    /// The entry's own data file. An export that moves the data out removes
    /// it, and the entry then refers to the exported file.
    path: PathBuf,
    /// The size up to which the store keeps the data in its database
    /// instead, so no export moves it.
    inlined_up_to: u64,
}

/// Every chunk of a `size`-byte blob.
fn whole(size: u64) -> ChunkRanges {
    ChunkRanges::from(ChunkNum(0)..ChunkNum::chunks(size))
}

/// The chunk group a `size`-byte blob ends in, as a chunk range.
fn last_group(size: u64) -> ChunkRanges {
    let group_chunks = 1u64 << IROH_BLOCK_SIZE.chunk_log();
    let end = ChunkNum::chunks(size);
    let start = end.0.saturating_sub(1) / group_chunks * group_chunks;
    ChunkRanges::from(ChunkNum(start)..end)
}

/// Client-side [`RangedStore`] for one blob `root`, over an iroh-blobs
/// [`Store`].
///
/// Concurrency: the multi-source scheduler runs `ingest_stream` concurrently
/// on disjoint ranges of one store; each call imports its own batches and
/// unions them into `present` under the state lock. `finalize` runs once,
/// after every ingest has returned.
pub struct ClientRangedStore {
    /// The store the blob's entry lives in. The handle keeps the store running.
    store: Store,
    /// The blob's hash in the store.
    hash: Hash,
    /// BLAKE3 content root this store verifies against.
    root: [u8; 32],
    /// Size bound, proven size and verified chunk ranges.
    state: Mutex<StoreState>,
    /// Woken each time an ingest batch makes more verified bytes present
    /// ([`Self::present_grew`]).
    present_grew: Arc<tokio::sync::Notify>,
    /// The blob's [`STORE_SLOTS`]: each write and read holds one until the
    /// store answers it ([`Self::in_slot`]).
    slots: Arc<tokio::sync::Semaphore>,
    /// The tasks its store commands run in: the [`BlobDir`]'s, shared by
    /// every blob of the store, so its shutdown waits for them.
    tasks: TaskTracker,
    /// Where `finalize` exports the complete blob, if anywhere.
    export_to: Option<PathBuf>,
    /// Set once `finalize` exported the blob. The store's entry can then refer
    /// to the exported file, and a second export would remove that file before
    /// it read from it.
    exported: AtomicBool,
    /// Where a file store keeps this entry's own data. `None` for a store
    /// that keeps no files.
    own_data: Option<OwnData>,
    /// A test's hold on this store's ingest writes, once set.
    #[cfg(test)]
    write_gate: std::sync::OnceLock<Arc<WriteGate>>,
}

impl std::fmt::Debug for ClientRangedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientRangedStore")
            .field("hash", &format_args!("{}", self.hash.fmt_short()))
            .field("state", &*self.lock_state())
            .field("export_to", &self.export_to)
            .finish_non_exhaustive()
    }
}

impl ClientRangedStore {
    /// The size the batch of an ingest grows to: the decode loop hands its
    /// verified items to the store no more than this many received content
    /// bytes apart. Each batch joins `present` once its write lands, at the
    /// latest when the next batch is handed off.
    ///
    /// It also bounds what a dropped ingest loses, at two batches: the batch
    /// being written and the batch filling behind it are not in `present`
    /// yet. It sits four payment quanta (`decdn_protocol::client::CHUNK_BYTES`)
    /// wide. The scheduler sizes its steal floor from it, so a steal's victim
    /// keeps at least one batch of bytes past its verified frontier.
    pub(crate) const INGEST_CHECKPOINT_BYTES: u64 = 4 * 1024 * 1024;

    /// The size of each ingest's first batch. Each later batch doubles it
    /// ([`Self::next_checkpoint_bytes`]) up to [`Self::INGEST_CHECKPOINT_BYTES`].
    ///
    /// A reader of the verified stream sees a byte only once its batch is in
    /// the store, so the first batch sets how soon the first bytes are
    /// readable: 64 KiB is four chunk groups.
    pub(crate) const INGEST_FIRST_CHECKPOINT_BYTES: u64 = 64 * 1024;

    /// The batch size after one of `current` bytes: double it, capped at
    /// [`Self::INGEST_CHECKPOINT_BYTES`].
    pub(crate) const fn next_checkpoint_bytes(current: u64) -> u64 {
        let doubled = current.saturating_mul(2);
        if doubled < Self::INGEST_CHECKPOINT_BYTES {
            doubled
        } else {
            Self::INGEST_CHECKPOINT_BYTES
        }
    }

    /// The prefix one ingest has made present once `received` bytes of its
    /// range have arrived and the stream then stalls: the end of the last
    /// whole batch of the ramp.
    #[cfg(test)]
    pub(crate) const fn checkpointed_len(received: u64) -> u64 {
        let mut size = Self::INGEST_FIRST_CHECKPOINT_BYTES;
        let mut end = 0;
        while end + size <= received {
            end += size;
            size = Self::next_checkpoint_bytes(size);
        }
        end
    }

    /// Wrap `store`'s entry for `root`, sized to `bound_hint` until a size is
    /// proven.
    ///
    /// A complete entry is present whole, at its proven size. A partial entry
    /// is present as its verified ranges. One whose store has not validated
    /// its size leaves out the chunk group its claimed size ends in: an entry
    /// whose completion record a crash lost holds every range while it reads
    /// partial, and fetching that one group again records it complete.
    ///
    /// # Errors
    ///
    /// The store cannot answer for the entry.
    pub(crate) async fn open_in(
        store: Store,
        root: [u8; 32],
        bound_hint: u64,
        export_to: Option<PathBuf>,
    ) -> anyhow::Result<Self> {
        let hash = Hash::from_bytes(root);
        let mut state = StoreState::empty(bound_hint);
        if root == decdn_protocol::EMPTY_ROOT {
            state.prove(0);
        } else {
            let status = store
                .blobs()
                .status(hash)
                .await
                .with_context(|| format!("store status of {hash}"))?;
            match status {
                BlobStatus::NotFound => {}
                BlobStatus::Complete { size } => {
                    state.prove(size);
                    state.present = whole(size);
                }
                BlobStatus::Partial { .. } => {
                    let bitfield = store
                        .blobs()
                        .observe(hash)
                        .await
                        .with_context(|| format!("store bitfield of {hash}"))?;
                    let claim = bitfield.size();
                    let validated = bitfield.validated_size();
                    state.present = bitfield.ranges & whole(claim);
                    match validated {
                        Some(size) => state.prove(size),
                        None => state.present = state.present.clone() - &last_group(claim),
                    }
                }
            }
        }
        Ok(Self {
            store,
            hash,
            root,
            state: Mutex::new(state),
            present_grew: Arc::default(),
            slots: store_slots(),
            tasks: TaskTracker::new(),
            export_to,
            exported: AtomicBool::new(false),
            own_data: None,
            #[cfg(test)]
            write_gate: std::sync::OnceLock::new(),
        })
    }

    /// Whether the entry of this complete `size`-byte blob reads an earlier
    /// export: its data is too large for the store's database, and the store's
    /// own data file for it is gone.
    async fn reads_an_export(&self, size: u64) -> io::Result<bool> {
        match &self.own_data {
            Some(own) if size > own.inlined_up_to => Ok(!tokio::fs::try_exists(&own.path).await?),
            _ => Ok(false),
        }
    }

    /// Whether the store holds a lost export of the blob ([`StaleStoreEntry`]):
    /// its entry reads complete, its first byte cannot be read, the store's
    /// own data file for it is gone, and no file is at the export path.
    ///
    /// The store reports any file that does not open (missing, refused, or
    /// one open file too many) with one error, so the files decide. An export
    /// that moves the data out removes the store's own data file. A complete
    /// entry with no own data file therefore reads the exported file. The
    /// export path is the path an earlier export used: a download's store sits
    /// beside its `dest`, and a bundle's staging path follows from the hash.
    ///
    /// # Errors
    ///
    /// The store cannot answer for the entry. Or a complete entry cannot be
    /// read, and it is not a lost export: the store keeps its data in its
    /// database or keeps no files, its own data file is there, something is
    /// at the export path, the store has no export path, or a path cannot be
    /// checked. Each error carries [`decdn_bao_range::StoreFault`] and keeps
    /// its cause, so fault classification judges it as this side's fault.
    pub(crate) async fn is_lost_export(&self) -> anyhow::Result<bool> {
        if self.root == decdn_protocol::EMPTY_ROOT {
            return Ok(false);
        }
        let status = self
            .store
            .blobs()
            .status(self.hash)
            .await
            .with_context(|| format!("store status of {}", self.hash))
            .context(decdn_bao_range::StoreFault)?;
        let BlobStatus::Complete { size } = status else {
            return Ok(false);
        };
        let Err(read) = self
            .store
            .blobs()
            .export_ranges(self.hash, 0..1)
            .concatenate()
            .await
        else {
            return Ok(false);
        };
        let read = anyhow::Error::from(read).context(format!("store read of {}", self.hash));
        let fault = |err: anyhow::Error| err.context(decdn_bao_range::StoreFault);
        let (Some(own), Some(export)) = (&self.own_data, &self.export_to) else {
            return Err(fault(read));
        };
        if size <= own.inlined_up_to {
            return Err(fault(read));
        }
        if file_at(&own.path, &read).await.map_err(fault)? {
            return Err(fault(read.context(format!(
                "the store's data file {} is there but cannot be read",
                own.path.display()
            ))));
        }
        if file_at(export, &read).await.map_err(fault)? {
            return Err(fault(read.context(format!(
                "the store's export {} is there but cannot be read; move or delete it to fetch \
                 the file again",
                export.display()
            ))));
        }
        Ok(true)
    }

    /// A fresh in-memory store for `root`, sized to `bound_hint` until a size
    /// is proven. Its store runs on the caller's runtime, so a test on a
    /// paused clock sees all of its work. Call it inside a runtime.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn in_memory(root: [u8; 32], bound_hint: u64) -> Self {
        let mut state = StoreState::empty(bound_hint);
        if root == decdn_protocol::EMPTY_ROOT {
            state.prove(0);
        }
        Self {
            store: Store::from(iroh_blobs::store::mem::MemStore::new()),
            hash: Hash::from_bytes(root),
            root,
            state: Mutex::new(state),
            present_grew: Arc::default(),
            slots: store_slots(),
            tasks: TaskTracker::new(),
            export_to: None,
            exported: AtomicBool::new(false),
            own_data: None,
            #[cfg(test)]
            write_gate: std::sync::OnceLock::new(),
        }
    }

    /// A store for `root` in a file store in `dir`, sized to `bound_hint`
    /// until a size is proven: what `dir` holds for `root` from an earlier
    /// open, else nothing. [`Self::close`] stops the file store.
    ///
    /// # Errors
    ///
    /// The file store cannot open.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn on_disk(dir: &Path, root: [u8; 32], bound_hint: u64) -> anyhow::Result<Self> {
        BlobDir::open(dir).await?.blob(root, bound_hint, None).await
    }

    /// Wait for this blob's store commands, then commit and stop the store
    /// this view uses, so its directory can open again.
    ///
    /// # Errors
    ///
    /// The store's actor is gone.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn close(self) -> anyhow::Result<()> {
        self.settle().await?;
        self.store.shutdown().await.context("shut down store")
    }

    /// This store, exporting the complete blob to `path` at `finalize`.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn exporting_to(mut self, path: PathBuf) -> Self {
        self.export_to = Some(path);
        self
    }

    /// Seed the store a download to `dest` keeps (`<dest>.decdn`) with the
    /// chunk-group-aligned prefix `[0, prefix_len)` of `blob`, verified, as an
    /// earlier interrupted run would leave it. A prefix that covers the blob
    /// leaves it complete.
    ///
    /// # Errors
    ///
    /// The store cannot open, or `prefix_len` is past the blob's end.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn seed_download_prefix(
        dest: &Path,
        blob: &[u8],
        prefix_len: u64,
    ) -> anyhow::Result<()> {
        let total = u64::try_from(blob.len())?;
        let dir = BlobDir::open(&store_dir_for(dest)?).await?;
        let root = *bao_tree::io::outboard::PreOrderMemOutboard::create(blob, IROH_BLOCK_SIZE)
            .root
            .as_bytes();
        let store = dir.blob(root, total, None).await?;
        store.admit_prefix(blob, prefix_len).await?;
        dir.shutdown().await
    }

    /// Admit the chunk-group-aligned prefix `[0, prefix_len)` of `blob`, this
    /// store's blob, verified.
    ///
    /// # Errors
    ///
    /// `prefix_len` is past the blob's end, or `blob` is not this store's.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn admit_prefix(&self, blob: &[u8], prefix_len: u64) -> anyhow::Result<()> {
        self.admit_range(blob, 0, prefix_len).await
    }

    /// Admit the chunk-group-aligned range `[offset, offset + len)` of `blob`,
    /// this store's blob, verified.
    ///
    /// # Errors
    ///
    /// The range is past the blob's end, or `blob` is not this store's.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn admit_range(&self, blob: &[u8], offset: u64, len: u64) -> anyhow::Result<()> {
        let total = u64::try_from(blob.len())?;
        let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(blob, IROH_BLOCK_SIZE);
        let aligned = decdn_bao_range::align_range(offset, len, total)?;
        let start = usize::try_from(aligned.fetch_start())?;
        let end = usize::try_from(aligned.fetch_end())?;
        let data = blob
            .get(start..end)
            .ok_or_else(|| anyhow::anyhow!("aligned prefix past the blob"))?;
        let bao = decdn_bao_range::encode_verified_range(
            self.root,
            &aligned,
            data,
            Bytes::from(ob.data),
        )?;
        self.admit(aligned, bao).await?;
        Ok(())
    }

    /// The content root this store verifies against.
    #[must_use]
    pub const fn root(&self) -> [u8; 32] {
        self.root
    }

    /// The size, in bytes, the planner works to: the caller's hint until a
    /// size is proven, then the proven size.
    #[must_use]
    pub fn bound(&self) -> u64 {
        self.lock_state().bound
    }

    /// The proven size, if a size proof or a verified final chunk proved one.
    #[must_use]
    pub fn proven(&self) -> Option<u64> {
        self.lock_state().proven
    }

    /// The byte spans the store holds verified present, as sorted, disjoint
    /// `(offset, len)` pairs with the last one clamped to the bound. On a
    /// store just opened, these are the bytes earlier runs fetched, which a
    /// resumed fetch does not fetch again.
    #[must_use]
    pub fn present_byte_ranges(&self) -> Vec<(u64, u64)> {
        let state = self.lock_state();
        crate::driver::contiguous_byte_ranges(&state.present, state.bound)
    }

    /// Woken each time an ingest batch makes more verified bytes present. A
    /// reader waiting for bytes registers on it before reading the present
    /// frontier, so a batch that lands between the read and the wait still
    /// wakes it.
    #[must_use]
    pub(crate) fn present_grew(&self) -> &tokio::sync::Notify {
        &self.present_grew
    }

    /// Record `size` as proven: a node's size proof verified it against the
    /// root (ADR 005 § Bounded byte ranges), so the bound becomes it before
    /// any leg holds the final chunk. Only the true size proves, so an entry
    /// that proved another size is wrong: the fresh proof replaces it, with a
    /// warning.
    pub fn prove_size(&self, size: crate::ProvenSize) {
        let size = size.get();
        let mut state = self.lock_state();
        if state.proven == Some(size) {
            return;
        }
        if let Some(recorded) = state.proven {
            tracing::warn!(
                recorded,
                proven = size,
                "the store's entry proves another size; the fresh proof replaces it"
            );
        }
        state.prove(size);
    }

    /// The state under its lock. A poisoned lock still holds a consistent
    /// state: every writer updates it in one assignment or one union.
    fn lock_state(&self) -> std::sync::MutexGuard<'_, StoreState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stream the raw bao encoding of `range` (from `reader`) into the store,
    /// verified under `claimed_total`, the size the leg's sender signs.
    ///
    /// The sender serves `range` clamped to its own size, so this realigns
    /// `range` under `claimed_total` with
    /// [`decdn_bao_range::align_range_clamped`] and decodes under
    /// `BaoTree::new(claimed_total, IROH_BLOCK_SIZE)`. A range verifies only
    /// under its sender's tree, and a leaf that verifies is a genuine byte at
    /// its genuine offset under any claim, so the store's own bound plays no
    /// part in verification. A leg that verifies the final chunk of
    /// `claimed_total` proves that size once that chunk is in the store.
    ///
    /// The call verifies each chunk group against the root as
    /// [`bao_tree::io::fsm::ResponseDecoder`] decodes it and collects the
    /// verified items, parents included, into a batch. Each batch is written
    /// to the store as one import, then its leaves join `present` and the
    /// readers that wait for present bytes wake. The first batch is
    /// `INGEST_FIRST_CHECKPOINT_BYTES`, and each later one doubles up to
    /// `INGEST_CHECKPOINT_BYTES`. The store writes on its own runtime, so the
    /// decode loop, which pays from inside, never blocks a runtime worker on
    /// the disk. The decode loop also keeps reading while a batch is written:
    /// one batch is written while the next one fills, and batches join
    /// `present` in stream order. The loop waits on a write only when the next
    /// batch fills before that write lands. A loop that waited on every write
    /// would stop reading the pull for each one, and the node's sent bytes
    /// would pile up unread in the transport's receive buffer.
    ///
    /// This is the streaming sibling of [`RangedStore::admit`]: `admit` takes
    /// a whole range's bao bytes already assembled in memory.
    ///
    /// On success, returns `reader` so the caller can hand it to
    /// `BlobSource::finish` to drain the underlying pull to its stream end and
    /// recover the acked voucher watermark.
    ///
    /// `on_progress`, when set, is called with the CONTENT bytes received so
    /// far on THIS range (`received_end - range.fetch_start()`) after each
    /// verified leaf. It runs in the hot receive loop, so it must not block or
    /// panic.
    ///
    /// On a peer fault the call lands the batch being written and writes the
    /// batch filling before it returns, so a fault re-fetches and re-pays only
    /// the bytes past the last verified chunk group. Once a store write fails,
    /// the call writes nothing further: the bytes from that batch on stay
    /// missing and are re-paid on resume. Dropping the future loses the batch
    /// being written and the batch filling.
    ///
    /// # Errors
    ///
    /// - A `claimed_total` that does not cover `range`'s start: an honest
    ///   sender refuses such a range rather than serving it.
    /// - [`crate::HashMismatch`] for a `claimed_total` of zero against a root
    ///   other than the empty blob's.
    /// - The typed [`StashedFault`] the reader parked, if any (a stalled or
    ///   refusing peer) — takes precedence over the decoder's own complaint.
    /// - Otherwise the bao decode failure, classified by
    ///   `sink::classify_decode_error`: [`crate::HashMismatch`] for a
    ///   verification failure (a wrong claim included), a truncation error for
    ///   a short stream.
    /// - The store refusing an import, marked [`decdn_bao_range::StoreFault`].
    ///   When the stream itself failed, the
    ///   stashed fault or decode failure outranks it, and it is logged
    ///   instead: it says what the peer did, which decides retry and blame. A
    ///   write that fails while the decoder reads waits for the decoder's next
    ///   event, so a fault that arrives with it still outranks it.
    pub async fn ingest_stream<R>(
        &self,
        range: &AlignedRange,
        reader: R,
        on_progress: Option<&(dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
    ) -> anyhow::Result<R>
    where
        R: iroh_io::AsyncStreamReader + StashedFault + Send,
    {
        self.ingest_stream_until(range, reader, on_progress, claimed_total, None)
            .await
            .map(|(reader, _)| reader)
    }

    /// [`Self::ingest_stream`] with an end the caller can lower while the leg
    /// streams. Once the verified prefix reaches `stop_at`, the call writes
    /// that prefix and returns [`IngestEnd::Stopped`] without reading further;
    /// the bytes past it stay missing. A range the decoder reads to its end
    /// returns [`IngestEnd::Drained`].
    ///
    /// # Errors
    ///
    /// As [`Self::ingest_stream`].
    pub(crate) async fn ingest_stream_until<R>(
        &self,
        range: &AlignedRange,
        reader: R,
        on_progress: Option<&(dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&AtomicU64>,
    ) -> anyhow::Result<(R, IngestEnd)>
    where
        R: iroh_io::AsyncStreamReader + StashedFault + Send,
    {
        let range = &decdn_bao_range::align_range_clamped(
            range.fetch_start(),
            range.fetch_len(),
            claimed_total,
        )
        .with_context(|| {
            format!(
                "the leg claims a {claimed_total}-byte blob, which does not cover its range \
                 start {}",
                range.fetch_start()
            )
        })?;
        // The empty blob has no leaf to verify and no chunk for a decoder to
        // anchor: its claim holds only against the empty root, which proves it.
        let Some(size) = NonZeroU64::new(claimed_total) else {
            if self.root != decdn_protocol::EMPTY_ROOT {
                return Err(anyhow::Error::new(crate::HashMismatch));
            }
            self.lock_state().prove(0);
            return Ok((reader, IngestEnd::Drained));
        };

        let root = bao_tree::blake3::Hash::from(self.root);
        let tree = BaoTree::new(claimed_total, IROH_BLOCK_SIZE);
        let mut decoder = ResponseDecoder::new(root, range.chunk_ranges().clone(), tree, reader);

        // The contiguous prefix of `range` whose leaves have been received and
        // verified so far, and the end of the part handed to the store.
        // `[batch_start, received_end)` sits in `batch`; the span before it is
        // in the store or in `writing`.
        let mut received_end = range.fetch_start();
        let mut batch_start = range.fetch_start();
        let mut batch: Vec<BaoContentItem> = Vec::new();
        let mut batch_target = Self::INGEST_FIRST_CHECKPOINT_BYTES;
        // The batch the store is writing while `batch` fills, if any.
        let mut writing: Option<BatchWrite<'_>> = None;

        loop {
            let (next, failed) = self.beside_write(size, &mut writing, decoder.next()).await;
            match next {
                // The stream is sound, so the failed write is the error.
                ResponseDecoderNext::More((_, Ok(_))) if let Some(failed) = failed => {
                    return Err(failed.into());
                }
                ResponseDecoderNext::More((rest, Ok(item))) => {
                    let leaf_end = leaf_end(&item);
                    batch.push(item);
                    let Some(leaf_end) = leaf_end else {
                        decoder = rest;
                        continue;
                    };
                    received_end = received_end.max(leaf_end);
                    if let Some(cb) = on_progress {
                        cb(received_end.saturating_sub(range.fetch_start()));
                    }
                    if received_end.saturating_sub(batch_start) >= batch_target {
                        // At most one batch is written at a time, so batches
                        // join `present` in stream order. This waits for the
                        // earlier write if it has not landed.
                        self.land(size, writing.take()).await?;
                        writing = Some(BatchWrite {
                            import: Box::pin(self.import(size, std::mem::take(&mut batch))),
                            start: batch_start,
                            end: received_end,
                        });
                        batch_start = received_end;
                        batch_target = Self::next_checkpoint_bytes(batch_target);
                    }
                    // A steal lowered the end to a split this prefix reached:
                    // stop here, so the bytes past it go to the stealer alone.
                    // A prefix that reached the range's end drains as usual.
                    // `on_progress` above published this prefix before the
                    // end is read, the order a steal relies on.
                    if received_end < range.fetch_end()
                        && stop_at.is_some_and(|end| received_end >= end.load(Ordering::SeqCst))
                    {
                        let r = rest.finish();
                        self.land_then_commit(
                            size,
                            None,
                            writing,
                            batch,
                            batch_start,
                            received_end,
                        )
                        .await?;
                        return Ok((r, IngestEnd::Stopped));
                    }
                    decoder = rest;
                }
                ResponseDecoderNext::More((rest, Err(decode_err))) => {
                    let mut r = rest.finish();
                    // The decoder yields an item only once it verifies, so the
                    // batch holds verified items of a received prefix. Write
                    // it, after the batch being written, so the prefix is not
                    // re-paid on resume. The fault is the error that matters
                    // here.
                    let committed = self
                        .land_then_commit(size, failed, writing, batch, batch_start, received_end)
                        .await;
                    if let Err(failed) = committed {
                        warn_commit_failed_on_fault(&failed, range, received_end);
                    }
                    return Err(decode_failure(&mut r, decode_err));
                }
                ResponseDecoderNext::Done(mut r) => {
                    let committed = self
                        .land_then_commit(size, failed, writing, batch, batch_start, received_end)
                        .await;
                    // A stashed fault outranks a local store failure: it says
                    // what the peer did, which decides retry and blame.
                    if let Some(fault) = r.take_fault() {
                        if let Err(failed) = committed {
                            warn_commit_failed_on_fault(&failed, range, received_end);
                        }
                        return Err(fault);
                    }
                    committed?;
                    return Ok((r, IngestEnd::Drained));
                }
            }
        }
    }

    /// Write `items`, the verified items of `[start, end)` under a `size`-byte
    /// claim, to the store as one import, then mark `[start, end)` present and
    /// wake the readers ([`Self::mark_present`]).
    ///
    /// It drops the proof nodes after the last leaf, which a leg that ends
    /// before their leaf leaves behind: a node with no leaf makes no byte
    /// readable. Nothing is lost, because every leg carries the whole proof of
    /// its own range.
    async fn commit(
        &self,
        size: NonZeroU64,
        mut items: Vec<BaoContentItem>,
        start: u64,
        end: u64,
    ) -> anyhow::Result<()> {
        let leaves_end = items
            .iter()
            .rposition(|item| leaf_end(item).is_some())
            .map_or(0, |last| last.saturating_add(1));
        items.truncate(leaves_end);
        if items.is_empty() {
            return Ok(());
        }
        self.import(size, items).await?;
        self.mark_present(size, start, end);
        Ok(())
    }

    /// Await `next` while the batch in `writing`, if any, is written: the
    /// write starts, and joins `present`, only while it is polled here or in
    /// [`Self::land`]. A write that lands first joins `present`, and `next`
    /// goes on. A write that fails leaves `writing` empty, and the call still
    /// waits for `next`, so the caller can rank a fault that arrives with the
    /// failure above it. Returns `next`'s output and the failed write, if any.
    async fn beside_write<T>(
        &self,
        size: NonZeroU64,
        writing: &mut Option<BatchWrite<'_>>,
        next: impl Future<Output = T>,
    ) -> (T, Option<WriteFailed>) {
        let mut next = std::pin::pin!(next);
        loop {
            let Some(write) = writing.as_mut() else {
                return (next.await, None);
            };
            tokio::select! {
                next = &mut next => return (next, None),
                landed = &mut write.import => {
                    let Some(write) = writing.take() else {
                        continue;
                    };
                    if let Err(err) = landed {
                        let failed = WriteFailed { err, unwritten_from: write.start };
                        return (next.await, Some(failed));
                    }
                    self.mark_present(size, write.start, write.end);
                }
            }
        }
    }

    /// Land the batch `write` holds, if any ([`Self::land`]), then commit
    /// `items`, the verified items of `[start, end)` behind it. After a failed
    /// write, `failed` from [`Self::beside_write`] or a failed landing, it
    /// writes nothing and returns that failure: the parents over `items` may
    /// sit in the batch that failed.
    async fn land_then_commit(
        &self,
        size: NonZeroU64,
        failed: Option<WriteFailed>,
        write: Option<BatchWrite<'_>>,
        items: Vec<BaoContentItem>,
        start: u64,
        end: u64,
    ) -> Result<(), WriteFailed> {
        if let Some(failed) = failed {
            return Err(failed);
        }
        self.land(size, write).await?;
        self.commit(size, items, start, end)
            .await
            .map_err(|err| WriteFailed {
                err,
                unwritten_from: start,
            })
    }

    /// Wait for the batch `write` holds, if any, to land, then mark its span
    /// present.
    async fn land(
        &self,
        size: NonZeroU64,
        write: Option<BatchWrite<'_>>,
    ) -> Result<(), WriteFailed> {
        if let Some(write) = write {
            write.import.await.map_err(|err| WriteFailed {
                err,
                unwritten_from: write.start,
            })?;
            self.mark_present(size, write.start, write.end);
        }
        Ok(())
    }

    /// Write `items`, verified items under a `size`-byte claim, to the store
    /// as one import. It marks nothing present.
    ///
    /// `size` is the claim the decoder verified `items` under, so the store
    /// accepts every item, and an import fails only on this side's store
    /// ([`WriteFailed`]). Keep the two the same: an import under another size
    /// could fail on what a peer sent.
    ///
    /// A store whose write fails stops reading the import and answers with
    /// its error. A send that finds the import closed therefore returns that
    /// answer, which carries the I/O cause, rather than the closed channel.
    ///
    /// The import holds one of the blob's store slots ([`Self::in_slot`]).
    async fn import(&self, size: NonZeroU64, items: Vec<BaoContentItem>) -> anyhow::Result<()> {
        #[cfg(test)]
        let gate = self.write_gate.get().cloned();
        let (store, hash) = (self.store.clone(), self.hash);
        let context = move || format!("store import of {hash}");
        self.in_slot(async move {
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.pass().await?;
            }
            let handle = store
                .blobs()
                .import_bao(hash, size, IMPORT_CAP)
                .await
                .with_context(context)?;
            let mut closed = None;
            for item in items {
                if let Err(err) = handle.tx.send(item).await {
                    closed = Some(err);
                    break;
                }
            }
            drop(handle.tx);
            match (handle.rx.await, closed) {
                (Ok(Ok(())), None) => Ok(()),
                (Ok(Err(stored)), _) => Err(anyhow::Error::from(stored).context(context())),
                (Ok(Ok(())) | Err(_), Some(sent)) => {
                    Err(anyhow::Error::from(sent).context(context()))
                }
                (Err(recv), None) => Err(anyhow::Error::from(recv).context(context())),
            }
        })
        .await
        .with_context(context)?
    }

    /// Run `command`, one store command for this blob, in a task of its own
    /// that holds one of the blob's [`STORE_SLOTS`] until the command ends.
    /// A call waits for a free slot, so no more commands of the blob wait in
    /// the store than it queues. A caller that drops the call once the
    /// command has started does not free its slot: the store queues an
    /// import or a read once it is sent, and takes it later whether or not
    /// anyone still waits for the answer, so its task runs on to the store's
    /// answer and frees the slot then. [`Self::settle`] and
    /// [`BlobDir::shutdown`] wait for such tasks.
    ///
    /// # Errors
    ///
    /// The task did not finish: it panicked, or its runtime shut down.
    async fn in_slot<T: Send + 'static>(
        &self,
        command: impl Future<Output = T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let slot = Arc::clone(&self.slots).acquire_owned().await?;
        let task = self.tasks.spawn(async move {
            let answer = command.await;
            drop(slot);
            answer
        });
        Ok(task.await?)
    }

    /// Wait until no store command of this blob runs: every slot is free.
    ///
    /// # Errors
    ///
    /// The slots are closed, which nothing does.
    async fn settle(&self) -> anyhow::Result<()> {
        drop(self.slots.acquire_many(STORE_SLOTS).await?);
        Ok(())
    }

    /// Mark `[start, end)`, written under a `size`-byte claim, present and
    /// wake the readers. A span that reaches `size` holds the claimed tree's
    /// final chunk, verified, so it also proves `size`.
    fn mark_present(&self, size: NonZeroU64, start: u64, end: u64) {
        if end > start {
            let mut state = self.lock_state();
            state.present |= ChunkRanges::from(ChunkNum::full_chunks(start)..ChunkNum::chunks(end));
            let size = size.get();
            if end >= size {
                if let Some(earlier) = state.proven.filter(|&p| p != size) {
                    tracing::warn!(
                        earlier_proven = earlier,
                        proven = size,
                        "a verified final chunk proves another size than the store held"
                    );
                }
                state.prove(size);
            }
        }
        self.present_grew.notify_waiters();
    }
}

/// One ingest batch the store is writing: its import, and the span
/// `[start, end)` it marks present once the import lands.
struct BatchWrite<'a> {
    /// The batch's import. It starts only while
    /// [`ClientRangedStore::beside_write`] or [`ClientRangedStore::land`]
    /// polls it; once started, it runs to the store's answer in a task of
    /// its own ([`ClientRangedStore::in_slot`]).
    import: std::pin::Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>>,
    /// The start of the span.
    start: u64,
    /// The end of the span.
    end: u64,
}

/// A store write of an ingest that failed: its error, and the start of the
/// span the ingest leaves unwritten, which runs to the last verified byte.
///
/// When it is the ingest's error, it carries [`decdn_bao_range::StoreFault`]:
/// the items it was writing had verified, so the failure lies in this side's
/// store, which every source would meet. A stream fault outranks it, and it
/// is only logged then ([`warn_commit_failed_on_fault`]).
struct WriteFailed {
    /// The store's error.
    err: anyhow::Error,
    /// The first byte the ingest did not write.
    unwritten_from: u64,
}

impl From<WriteFailed> for anyhow::Error {
    fn from(failed: WriteFailed) -> Self {
        failed.err.context(decdn_bao_range::StoreFault)
    }
}

/// Whether something is at `path`, checked after `read` failed. A path that
/// cannot be checked is an error whose cause is the check's I/O error, which
/// says more than the read's: the store reports any file that does not open
/// with one error.
async fn file_at(path: &Path, read: &anyhow::Error) -> anyhow::Result<bool> {
    tokio::fs::try_exists(path).await.map_err(|probe| {
        anyhow::Error::from(probe)
            .context(format!("check {} after a failed {read:#}", path.display()))
    })
}

/// Where a verified item's content ends, if it is a leaf.
fn leaf_end(item: &BaoContentItem) -> Option<u64> {
    match item {
        BaoContentItem::Leaf(leaf) => Some(
            leaf.offset
                .saturating_add(u64::try_from(leaf.data.len()).unwrap_or(u64::MAX)),
        ),
        BaoContentItem::Parent(_) => None,
    }
}

/// Log a store failure that a stream fault outranks, so it is not lost.
/// `[unwritten_from, received_end)` holds verified bytes the store did not
/// take, which a resume re-pays.
fn warn_commit_failed_on_fault(failed: &WriteFailed, range: &AlignedRange, received_end: u64) {
    tracing::warn!(
        error = %decdn_common::redact::sanitize_err_chain(&failed.err),
        fetch_start = range.fetch_start(),
        unwritten_from = failed.unwritten_from,
        received_end,
        "writing the verified prefix failed while handling a stream fault"
    );
}

/// A test's hold on a store's ingest writes: each write waits for a permit,
/// then fails once `fail` is set.
#[cfg(test)]
pub(crate) struct WriteGate {
    /// One permit lets one write through.
    pub(crate) permits: tokio::sync::Semaphore,
    /// Each write past the gate fails.
    pub(crate) fail: AtomicBool,
}

#[cfg(test)]
impl WriteGate {
    /// A closed gate whose writes succeed once let through.
    pub(crate) fn closed() -> Arc<Self> {
        Arc::new(Self {
            permits: tokio::sync::Semaphore::new(0),
            fail: AtomicBool::new(false),
        })
    }

    /// Wait for a permit, then fail if the gate says so.
    async fn pass(&self) -> anyhow::Result<()> {
        self.permits.acquire().await?.forget();
        if self.fail.load(Ordering::SeqCst) {
            anyhow::bail!("the gate fails the store write");
        }
        Ok(())
    }
}

#[cfg(test)]
impl ClientRangedStore {
    /// Hold this store's ingest writes at `gate`.
    pub(crate) fn gate_writes(&self, gate: Arc<WriteGate>) {
        let _ = self.write_gate.set(gate);
    }
}

/// The assembled bao body `admit` streams through the ingest loop. An
/// in-memory buffer has no out-of-band failure mode: whatever the decoder says
/// about it is the whole story.
struct AdmitBody(Bytes);

impl iroh_io::AsyncStreamReader for AdmitBody {
    async fn read_bytes(&mut self, len: usize) -> io::Result<Bytes> {
        self.0.read_bytes(len).await
    }

    async fn read<const L: usize>(&mut self) -> io::Result<[u8; L]> {
        self.0.read::<L>().await
    }
}

impl StashedFault for AdmitBody {
    fn take_fault(&mut self) -> Option<anyhow::Error> {
        None
    }
}

/// A store failure as a [`RangedStoreError::Backend`] that keeps `e` as its
/// source, so a caller can find the I/O error under it.
fn backend(e: impl std::error::Error + Send + Sync + 'static) -> RangedStoreError {
    RangedStoreError::Backend(Box::new(e))
}

impl RangedStore for ClientRangedStore {
    /// The current bound: the planner's size until a size is proven.
    fn total_bytes(&self) -> u64 {
        self.bound()
    }

    fn present_ranges(&self) -> RangedFuture<'_, ChunkRanges> {
        Box::pin(async move { Ok(self.lock_state().present.clone()) })
    }

    /// An end past the bound clamps to it, as on the node's store: the bound
    /// can shrink under a caller that read it first. A start at or past the
    /// bound is an alignment error.
    fn missing_ranges(&self, byte_offset: u64, byte_len: u64) -> RangedFuture<'_, ChunkRanges> {
        Box::pin(async move {
            let state = self.lock_state().clone();
            let aligned = decdn_bao_range::align_range_clamped(byte_offset, byte_len, state.bound)?;
            Ok(aligned.chunk_ranges().clone() - &state.present)
        })
    }

    /// Verify `bao_bytes` under the size its own header claims and write it
    /// through [`ClientRangedStore::ingest_stream`]. Idempotent: re-admitting
    /// an already-present range re-verifies and re-writes the same bytes.
    fn admit(&self, range: AlignedRange, bao_bytes: Bytes) -> RangedFuture<'_, ()> {
        Box::pin(async move {
            // `bao_bytes` is the combined wire format `encode_verified_range`
            // produces: an 8-byte little-endian size header, the sender's
            // claim, followed by the interleaved bao body.
            let header: [u8; 8] = bao_bytes
                .get(..8)
                .and_then(|h| h.try_into().ok())
                .ok_or_else(|| {
                    RangedStoreError::Backend(
                        "admit: bao_bytes shorter than the 8-byte combined-format header".into(),
                    )
                })?;
            let claim = u64::from_le_bytes(header);
            let body = bao_bytes.slice(8..);
            self.ingest_stream(&range, AdmitBody(body), None, claim)
                .await
                .map_err(|e| RangedStoreError::Backend(e.into()))?;
            Ok(())
        })
    }

    /// The bytes of `[byte_offset, byte_offset + byte_len)`, with an end past
    /// the bound clamped to it ([`Self::missing_ranges`]). A zero length reads
    /// to the bound.
    fn read(&self, byte_offset: u64, byte_len: u64) -> RangedFuture<'_, Bytes> {
        Box::pin(async move {
            let state = self.lock_state().clone();
            let aligned = decdn_bao_range::align_range_clamped(byte_offset, byte_len, state.bound)?;
            if !(aligned.chunk_ranges().clone() - &state.present).is_empty() {
                return Err(RangedStoreError::Backend(
                    "requested range not present".into(),
                ));
            }
            let room = state.bound.saturating_sub(byte_offset);
            let len = if byte_len == 0 {
                room
            } else {
                byte_len.min(room)
            };
            if len == 0 {
                return Ok(Bytes::new());
            }
            let (store, hash) = (self.store.clone(), self.hash);
            let span = byte_offset..byte_offset.saturating_add(len);
            let data = self
                .in_slot(async move { store.blobs().export_ranges(hash, span).concatenate().await })
                .await
                .map_err(|err| RangedStoreError::Backend(err.into()))?
                .map_err(backend)?;
            Ok(Bytes::from(data))
        })
    }

    /// A size is proven and every byte of `[0, proven)` is present.
    fn is_complete(&self) -> RangedFuture<'_, bool> {
        Box::pin(async move {
            let state = self.lock_state();
            Ok(state
                .proven
                .is_some_and(|proven| (whole(proven) - &state.present).is_empty()))
        })
    }

    /// Export the complete blob to its destination, moving the store's data
    /// file there where the file system allows and copying it otherwise. A file
    /// at the destination is replaced. So is a link, and the file it names stays
    /// as it is ([`clear_export_name`]).
    ///
    /// Every byte verified as it landed, and the store records the blob
    /// complete only once its whole tree verified, so the export needs no
    /// hash of its own.
    ///
    /// A store whose entry holds every range but is not recorded complete
    /// drops its last chunk group from `present` and returns
    /// [`RangedStoreError::Incomplete`]: fetching that group again records the
    /// blob complete.
    fn finalize(&self) -> RangedFuture<'_, ()> {
        Box::pin(async move {
            if self.exported.load(Ordering::SeqCst) {
                return Ok(());
            }
            let Some(proven) = self.lock_state().proven else {
                return Err(RangedStoreError::Incomplete);
            };
            if !self.is_complete().await? {
                return Err(RangedStoreError::Incomplete);
            }
            // A write an ingest dropped may still run; the export moves the
            // data file it writes to.
            self.settle()
                .await
                .map_err(|err| RangedStoreError::Backend(err.into()))?;
            if proven == 0 {
                if let Some(path) = &self.export_to {
                    clear_export_name(path, false)
                        .await
                        .map_err(export_backend)?;
                    tokio::fs::write(path, b"").await.map_err(export_backend)?;
                }
                self.exported.store(true, Ordering::SeqCst);
                return Ok(());
            }
            let status = self
                .store
                .blobs()
                .status(self.hash)
                .await
                .map_err(backend)?;
            if !matches!(status, BlobStatus::Complete { .. }) {
                let mut state = self.lock_state();
                state.present = state.present.clone() - &last_group(proven);
                return Err(RangedStoreError::Incomplete);
            }
            if let Some(path) = &self.export_to {
                let reads_export = self.reads_an_export(proven).await.map_err(export_backend)?;
                clear_export_name(path, reads_export)
                    .await
                    .map_err(export_backend)?;
                // The store exports only to an absolute path; a download's
                // destination can be relative to the working directory.
                let target = std::path::absolute(path).map_err(export_backend)?;
                self.store
                    .blobs()
                    .export_with_opts(ExportOptions {
                        hash: self.hash,
                        mode: ExportMode::TryReference,
                        target,
                    })
                    .finish()
                    .await
                    .map_err(export_backend)?;
            }
            self.exported.store(true, Ordering::SeqCst);
            Ok(())
        })
    }
}

impl crate::source::IngestStore for ClientRangedStore {
    fn ingest_stream<'a, R>(
        &'a self,
        range: &'a AlignedRange,
        reader: R,
        on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&'a AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::source::BaoRangeReader + 'a,
    {
        Box::pin(self.ingest_stream_until(range, reader, on_progress, claimed_total, stop_at))
    }

    fn proven(&self) -> Option<u64> {
        Self::proven(self)
    }

    fn prove_size(&self, size: crate::ProvenSize) {
        Self::prove_size(self, size);
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
pub(crate) mod tests;
