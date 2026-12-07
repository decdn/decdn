//! [`RunStore`]: the one iroh-blobs store a bundle puller fetches every entry
//! into, at `<out_root>/.decdn-partial/store`.
//!
//! Every entry keeps its verified bytes in the same store, so an interrupted
//! pull resumes each entry from it. The store opens on first use and stays
//! open for the puller. At the end ([`RunStore::close`]) it is removed when
//! every pull the puller started settled every entry, and kept otherwise for
//! the next run. It is also removed when an entry met a lost export of its
//! blob ([`StaleStoreEntry`]), which only a new store
//! fetches again. When every pull settled, each pull's whole staging
//! directory (`<out_root>/.decdn-partial/`) goes too: what it still holds
//! belongs to entries no pull selected, which a later pull fetches again.
//!
//! A puller with a target ([`RunStore::of_target`]) stages in
//! `<out_root>/.decdn-partial/<target>/` instead, so pulls of different
//! targets into one directory keep their own bytes.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

use super::STAGING_DIR;
use crate::ranged_store::{BlobDir, StaleStoreEntry};

/// The store a bundle puller fetches every entry into. See the module docs.
#[derive(Debug, Default)]
pub(super) struct RunStore {
    /// The directory under [`STAGING_DIR`] this puller stages in, if not that
    /// one itself.
    target: Option<String>,
    /// The open store, once a fetch or a read needed it.
    dir: tokio::sync::OnceCell<BlobDir>,
    /// Pulls started.
    started: AtomicUsize,
    /// Pulls that settled every entry: none failed, and the pull was not cut
    /// short.
    settled: AtomicUsize,
    /// An entry met a lost export: the store goes at the end.
    lost: AtomicBool,
    /// The staging directory of each pull started.
    staging: Mutex<Vec<PathBuf>>,
}

impl RunStore {
    /// The store of a puller that stages apart from other targets' pulls.
    /// `target` is one path component.
    pub(super) fn of_target(target: String) -> Self {
        Self {
            target: Some(target),
            ..Self::default()
        }
    }

    /// Where the puller stages what it pulls into `out_root`.
    pub(super) fn staging_dir(&self, out_root: &Path) -> PathBuf {
        let dir = out_root.join(STAGING_DIR);
        match &self.target {
            Some(target) => dir.join(target),
            None => dir,
        }
    }

    /// The puller's store in `staging_dir` ([`Self::staging_dir`]), opened
    /// (and created) on first use.
    ///
    /// # Errors
    ///
    /// The store cannot open.
    pub(super) async fn open(&self, staging_dir: &Path) -> anyhow::Result<&BlobDir> {
        let path = staging_dir.join("store");
        self.dir.get_or_try_init(|| BlobDir::open(&path)).await
    }

    /// Record that a pull into `out_root` started.
    pub(super) fn pull_started(&self, out_root: &Path) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.staging
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.staging_dir(out_root));
    }

    /// Record that a pull settled every entry.
    pub(super) fn pull_settled(&self) {
        self.settled.fetch_add(1, Ordering::SeqCst);
    }

    /// Record how an entry's fetch through this store ended: one that met a
    /// lost export of its blob ([`StaleStoreEntry`]) marks the store for
    /// removal at the end. Every other result leaves the store as it is.
    pub(super) fn note_entry_result(&self, result: &anyhow::Result<()>) {
        if result
            .as_ref()
            .is_err_and(|err| err.downcast_ref::<StaleStoreEntry>().is_some())
        {
            self.lost.store(true, Ordering::SeqCst);
        }
    }

    /// End the puller's use of the store: remove it when nothing in it is
    /// needed, else stop it so every write it took is committed. When every
    /// pull settled, remove each pull's staging directory too.
    pub(super) async fn close(self) {
        let done = self.started.into_inner() == self.settled.into_inner();
        if let Some(dir) = self.dir.into_inner() {
            let closed = if done || self.lost.into_inner() {
                dir.remove().await
            } else {
                dir.shutdown().await
            };
            if let Err(e) = closed {
                tracing::warn!(
                    error = %decdn_common::redact::sanitize_err_chain(&e),
                    "closing the download store"
                );
            }
        }
        if !done {
            return;
        }
        let staging = self
            .staging
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        for dir in staging {
            remove_staging(&dir).await;
            if self.target.is_some()
                && let Some(shared) = dir.parent()
            {
                // Fails while another target's pull has left work there.
                let _ = tokio::fs::remove_dir(shared).await;
            }
        }
    }
}

/// Remove the staging directory `dir` and all it holds. A failure only leaves
/// clutter.
async fn remove_staging(dir: &Path) {
    match tokio::fs::remove_dir_all(dir).await {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::warn!(
                error = %e,
                dir = %dir.display(),
                "removing the staging directory"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
