//! The attestation files of the persistent store: one per hash and namespace,
//! under `<data_dir>/attestations/`.
//!
//! One thread of its own writes them ([`Files`]), so a change to the store
//! never blocks an async worker on the disk. Each job names a hash and a
//! namespace, and the thread brings that file to the entry the store holds
//! when it runs the job: the last job for a file leaves it at the last change.

use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, PoisonError, RwLock};

use decdn_cache::NamespaceId;
use tracing::warn;

use super::{Held, State};
use crate::dht::AttestationVerifier;

/// Directory under the node's data dir that holds the attestation files.
pub const ATTESTATIONS_DIR: &str = "attestations";

/// The length of a file name [`file_name`] builds: two 64-digit hex strings
/// joined by `-`.
const FILE_NAME_LEN: usize = 129;

/// One job of the writer thread.
enum Job {
    /// Bring the file of this hash and namespace to what the store holds.
    Sync([u8; 32], NamespaceId),
    /// Answer once every earlier job ran.
    Flush(mpsc::Sender<()>),
}

/// The writer thread of the attestation files. Dropping it lets the thread run
/// the jobs still queued and end, and waits for neither: a write to a dead disk
/// can hang, and the node must still exit. [`Files::flush`] waits.
#[derive(Debug)]
pub(super) struct Files {
    jobs: mpsc::Sender<Job>,
}

impl Files {
    /// Start the writer of `state`'s files under `dir`. `None`, with a
    /// warning, when the thread cannot start: the store is then memory-only.
    pub(super) fn start(dir: PathBuf, state: Arc<RwLock<State>>) -> Option<Self> {
        let (jobs, queue) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("attestations".into())
            .spawn(move || {
                for job in queue {
                    match job {
                        Job::Sync(hash, ns) => sync_file(&dir, &state, &hash, &ns),
                        Job::Flush(done) => {
                            let _ = done.send(());
                        }
                    }
                }
            });
        match thread {
            Ok(_) => Some(Self { jobs }),
            Err(err) => {
                warn!(
                    error = %err,
                    "origin attestations: cannot start the file writer; holding them in memory only"
                );
                None
            }
        }
    }

    /// Queue the files of `hash` in `namespaces` for the writer.
    pub(super) fn sync(&self, hash: &[u8; 32], namespaces: impl IntoIterator<Item = NamespaceId>) {
        for ns in namespaces {
            self.send(Job::Sync(*hash, ns));
        }
    }

    /// Wait until every job queued so far ran.
    pub(super) fn flush(&self) {
        let (done, wait) = mpsc::channel();
        self.send(Job::Flush(done));
        // An error means the thread is gone, so nothing is left to wait for.
        let _ = wait.recv();
    }

    fn send(&self, job: Job) {
        if self.jobs.send(job).is_err() {
            warn!("origin attestations: the file writer ended; a change stays in memory only");
        }
    }
}

/// Bring the file of `hash` in `ns` to the entry the persistent store holds
/// now: write it, or remove the file when the store holds none. A failed write
/// leaves the attestation in memory for this process, with a warning.
fn sync_file(dir: &Path, state: &RwLock<State>, hash: &[u8; 32], ns: &NamespaceId) {
    let current = state
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .stored_entry(hash, ns)
        .cloned();
    let path = dir.join(file_name(hash, ns));
    let Some(entry) = current else {
        remove_file_logged(&path);
        return;
    };
    let result = postcard::to_allocvec(&entry)
        .map_err(std::io::Error::other)
        .and_then(|bytes| {
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, bytes)?;
            std::fs::rename(&tmp, &path)
        });
    if let Err(err) = result {
        warn!(
            error = %err,
            path = %path.display(),
            "origin attestation: write failed; held in memory only"
        );
    }
}

/// The file of `hash` in `ns`: `{hash_hex}-{ns_hex}`, lowercase.
pub(super) fn file_name(hash: &[u8; 32], ns: &NamespaceId) -> String {
    use std::fmt::Write as _;
    let mut name = String::with_capacity(FILE_NAME_LEN);
    for b in hash {
        let _ = write!(name, "{b:02x}");
    }
    name.push('-');
    for b in ns {
        let _ = write!(name, "{b:02x}");
    }
    name
}

/// Remove `path`, warning on any failure but a missing file. A file left
/// behind would bring a dropped attestation back at the next start.
fn remove_file_logged(path: &Path) {
    if let Err(err) = std::fs::remove_file(path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        warn!(
            error = %err,
            path = %path.display(),
            "origin attestation: cannot remove the file of a dropped attestation"
        );
    }
}

/// Load the attestation files under `dir`. Only a file named for its hash and
/// namespace ([`file_name`]) loads, and only when it decodes, names that hash
/// and namespace, and its signer recovers from its signature. Any other file
/// (a `.tmp` file a crash left between write and rename, a name of another
/// shape, or a file that fails those checks) is removed, with one warning for
/// the lot. A file the disk fails to return stays, with a warning: it can hold
/// a good attestation.
pub(super) fn load_dir(dir: &Path, verifier: &AttestationVerifier) -> Vec<Held> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            warn!(
                error = %err,
                dir = %dir.display(),
                "origin attestations: cannot read the store directory; starting empty"
            );
            return Vec::new();
        }
    };
    let mut held = Vec::new();
    let mut removed = 0usize;
    for path in entries.filter_map(Result::ok).map(|e| e.path()) {
        let named = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| name.len() == FILE_NAME_LEN);
        let loaded = match named.map(|name| (name, std::fs::read(&path))) {
            Some((name, Ok(bytes))) => decode(name, &bytes, verifier),
            Some((_, Err(err))) => {
                warn!(
                    error = %err,
                    path = %path.display(),
                    "origin attestation: cannot read the file; the node starts without it"
                );
                continue;
            }
            None => None,
        };
        if let Some(h) = loaded {
            held.push(h);
        } else {
            removed = removed.saturating_add(1);
            remove_file_logged(&path);
        }
    }
    if removed > 0 {
        warn!(
            removed,
            dir = %dir.display(),
            "origin attestations: removed files that did not load (a leftover temporary file, a name that is not hash-namespace, or a signer that does not recover)"
        );
    }
    held
}

/// The attestation in `bytes`, the content of the file `name`: `None` when it
/// does not decode, names another hash or namespace, or its signer does not
/// recover.
fn decode(name: &str, bytes: &[u8], verifier: &AttestationVerifier) -> Option<Held> {
    let held = postcard::from_bytes::<Held>(bytes).ok()?;
    (file_name(&held.hash, &held.namespace()) == name
        && verifier.recover(held.hash, &held.attestation) == Some(held.signer))
    .then_some(held)
}
