//! The origin attestations this node holds (ADR 022 § Origin Attestation).
//!
//! A node serves and publishes a hash only while it holds a live, valid origin
//! attestation for it. It gets one in three ways:
//!
//! - **Relay.** Each upstream the node opens offers its attestation
//!   ([`Attestations::keep_offered`]). The node forwards it in
//!   `StreamResponseExt.origin_attestation` when it serves the hash, and puts
//!   it in each record it publishes.
//! - **Origin.** A node whose operator holds an origin seat signs its own for
//!   a hash its own backend holds ([`Attestations::attest_own`]): one in each
//!   namespace whose origin roots hold the hash and that it may attest in,
//!   with its configured lifetime.
//! - **Refresh.** A held hash comes due for refresh, and the refresh task gets
//!   it a fresher attestation (`crate::node_origin::attestation_refresh`).
//!
//! # Two places
//!
//! An offered attestation goes into a memo: at most [`MEMO_CAPACITY`] hashes,
//! in memory only, the oldest dropped first. An open costs its sender nothing,
//! so it writes no file. Once the first verified bytes of the blob land, the
//! hash moves to the persistent store ([`Attestations::landed`]), which keeps
//! one file per hash and namespace under `<data_dir>/attestations/`. So a
//! restarted node serves and republishes what it holds without pulling it
//! again. A capacity eviction moves the hash back to the memo and deletes its
//! files ([`Attestations::release`]), because the node serves the blob until
//! garbage collection removes it. Every other eviction drops the hash from
//! both places ([`Attestations::forget`]). A hash is in one place at a time,
//! and serving reads both.
//!
//! # Per hash
//!
//! A namespace is a routing hint, so any live attestation of a hash serves it
//! ([`Attestations::live`]). A hash holds at most one attestation per
//! namespace, the valid one that expires last, in at most [`MAX_NAMESPACES`]
//! namespaces. An origin suspended in one namespace thus leaves the hash
//! serving under another. Past the bound the least useful one goes: a dead one
//! first, then one another operator signed, then the one that expires first.
//!
//! The refresh is per hash too. A stored hash with no valid attestation is due
//! at once. One with a valid attestation is due from half the lifetime of the
//! one that expires last, plus a per-hash jitter ([`Attestations::refresh_due`]).
//! After each try a hash waits [`REFRESH_RETRY_US`]. A request for a hash the
//! node holds with nothing valid puts the hash ahead of the others
//! ([`Attestations::want`]). An attestation that died stays held, unserved, for
//! its namespace: the refresh asks the origins there.

use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use alloy::primitives::{Address, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_cache::{ANY_NAMESPACE, NamespaceId};
use decdn_protocol::OriginAttestation;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::dht::AttestationVerifier;
use crate::handlers::timestamp_skew::now_us;

mod files;

pub use files::ATTESTATIONS_DIR;
use files::Files;

/// How long a hash waits after a refresh started before the next one may, in
/// microseconds (10 minutes). A refresh that gets a fresh attestation ends the
/// wait: the hash is then due by that attestation's lifetime.
pub const REFRESH_RETRY_US: u64 = 600_000_000;

/// The most requested hashes that wait for a refresh
/// ([`Attestations::want`]). A request for a further hash is dropped until one
/// of them starts.
pub const MAX_WANTED: usize = 4_096;

/// The most hashes the memo of offered attestations holds. The oldest one goes
/// first.
pub const MEMO_CAPACITY: usize = 16_384;

/// The most namespaces a hash holds an attestation in.
pub const MAX_NAMESPACES: usize = 4;

/// This node's own origin identity, for self-signed attestations.
#[derive(Debug, Clone)]
pub struct SelfOrigin {
    /// The operator key that signs attestations.
    pub signer: Arc<PrivateKeySigner>,
    /// The lifetime this origin signs into its attestations, in seconds.
    pub ttl_sec: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Held {
    hash: [u8; 32],
    attestation: OriginAttestation,
    signer: Address,
}

impl Held {
    const fn namespace(&self) -> NamespaceId {
        self.attestation.namespace_id
    }
}

/// What the node holds for one hash. The refresh state lives in memory only: a
/// restarted node retries every due hash at once.
#[derive(Debug, Default)]
struct Record {
    /// At most [`MAX_NAMESPACES`] attestations, one per namespace, valid or
    /// not. Empty for a held blob whose attestation the node looks for.
    entries: Vec<Held>,
    /// When the next refresh may start.
    retry_at: Option<u64>,
    /// Whether a failed refresh already found no valid attestation here.
    lapsed: bool,
    /// The namespace of the request that waits for a refresh of this hash.
    requested: Option<NamespaceId>,
}

impl Record {
    fn entry(&self, ns: &NamespaceId) -> Option<&Held> {
        self.entries.iter().find(|held| held.namespace() == *ns)
    }

    fn namespaces(&self) -> Vec<NamespaceId> {
        self.entries.iter().map(Held::namespace).collect()
    }
}

/// The two places a hash's record lives in. A hash is in at most one.
#[derive(Debug, Default)]
struct State {
    /// The persistent store: the hashes whose bytes the node holds.
    stored: HashMap<[u8; 32], Record>,
    /// The memo: each record with its position in `order`.
    memo: HashMap<[u8; 32], (u64, Record)>,
    /// Memo positions, oldest first. A position whose number is not the
    /// record's current one is stale.
    order: VecDeque<([u8; 32], u64)>,
    next_position: u64,
    /// The hashes [`Attestations::want`] queued, oldest first.
    requests: VecDeque<[u8; 32]>,
}

impl State {
    fn get(&self, hash: &[u8; 32]) -> Option<&Record> {
        self.stored
            .get(hash)
            .or_else(|| self.memo.get(hash).map(|(_, record)| record))
    }

    fn get_mut(&mut self, hash: &[u8; 32]) -> Option<&mut Record> {
        self.stored
            .get_mut(hash)
            .or_else(|| self.memo.get_mut(hash).map(|(_, record)| record))
    }

    /// The attestation the persistent store holds for `hash` in `ns`: what its
    /// file states.
    fn stored_entry(&self, hash: &[u8; 32], ns: &NamespaceId) -> Option<&Held> {
        self.stored.get(hash)?.entry(ns)
    }

    /// Put `record` into the memo as its newest one, and drop the oldest past
    /// [`MEMO_CAPACITY`].
    fn memoize(&mut self, hash: [u8; 32], record: Record) {
        let position = self.next_position;
        self.next_position = position.wrapping_add(1);
        self.memo.insert(hash, (position, record));
        self.order.push_back((hash, position));
        while self.memo.len() > MEMO_CAPACITY {
            let Some((oldest, at)) = self.order.pop_front() else {
                break;
            };
            if self.memo.get(&oldest).is_some_and(|(now, _)| *now == at) {
                self.memo.remove(&oldest);
            }
        }
        // A hash offered again, or moved to the store, leaves its old position
        // behind. Drop those before they outgrow the memo.
        if self.order.len() > MEMO_CAPACITY.saturating_mul(2) {
            let memo = &self.memo;
            self.order
                .retain(|(hash, at)| memo.get(hash).is_some_and(|(now, _)| now == at));
        }
    }

    /// Move `hash` from the memo to the store. Returns whether it was there.
    fn promote(&mut self, hash: &[u8; 32]) -> bool {
        let Some((_, record)) = self.memo.remove(hash) else {
            return false;
        };
        self.stored.insert(*hash, record);
        true
    }
}

/// What a failed refresh left held for its hash
/// ([`Attestations::refresh_failed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshFailed {
    /// The node still holds a valid attestation. The refresh retries later.
    Live,
    /// The node holds attestations, and none is valid: each one expired, or
    /// its signer may no longer attest. The node does not serve the hash, and
    /// the refresh retries later.
    Lapsed {
        /// The first failed refresh that found no valid one.
        first: bool,
    },
    /// The node holds no attestation for the hash.
    Gone,
}

/// A hash whose refresh is due and starts now ([`Attestations::claim`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshDue {
    /// The hash.
    pub hash: [u8; 32],
    /// The valid attestation the node holds that expires last. `None` when it
    /// holds no valid one.
    pub best: Option<OriginAttestation>,
    /// The namespaces to ask for a fresh attestation in, each with the signer
    /// of the attestation held there: the namespace of the request first, then
    /// the held ones, the valid and longest-lived first.
    pub namespaces: Vec<(NamespaceId, Option<Address>)>,
}

impl RefreshDue {
    /// Whether `fresh` improves on what the node held when the refresh
    /// started: it expires after [`Self::best`], or there is none.
    #[must_use]
    pub fn improved_by(&self, fresh: &OriginAttestation) -> bool {
        self.best
            .as_ref()
            .is_none_or(|best| fresh.expires_at_us() > best.expires_at_us())
    }
}

/// The attestations this node holds, by hash.
#[derive(Debug)]
pub struct Attestations {
    verifier: AttestationVerifier,
    state: Arc<RwLock<State>>,
    /// The writer of the persistent store's files. `None` for a store in
    /// memory only.
    files: Option<Files>,
    /// Told of each hash [`Attestations::want`] queues.
    requested: tokio::sync::Notify,
    /// Seeds the per-hash refresh jitter. Random per process, so holders of
    /// one hash spread their refreshes over the jitter window.
    jitter: std::collections::hash_map::RandomState,
    origin: Option<SelfOrigin>,
}

impl Attestations {
    /// Open the store under `data_dir`, loading every attestation file. A
    /// directory that cannot be created leaves the store memory-only, with a
    /// warning.
    #[must_use]
    pub fn open(
        verifier: AttestationVerifier,
        data_dir: &Path,
        origin: Option<SelfOrigin>,
    ) -> Self {
        let mut store = Self::with(verifier, origin);
        let dir = data_dir.join(ATTESTATIONS_DIR);
        if let Err(err) = std::fs::create_dir_all(&dir) {
            warn!(
                error = %err,
                dir = %dir.display(),
                "origin attestations: cannot create the store directory; holding them in memory only"
            );
            return store;
        }
        let loaded = files::load_dir(&dir, &store.verifier);
        store.files = Files::start(dir, Arc::clone(&store.state));
        let files: Vec<_> = loaded.iter().map(|h| (h.hash, h.namespace())).collect();
        let now = now_us();
        let mut state = store.write();
        for held in loaded {
            let record = state.stored.entry(held.hash).or_default();
            store.admit(record, held, now);
        }
        // A file past the namespace bound goes.
        for (hash, ns) in files {
            if state.stored_entry(&hash, &ns).is_none() {
                store.sync(&hash, [ns]);
            }
        }
        drop(state);
        store
    }

    /// A memory-only store, for tests.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn in_memory(verifier: AttestationVerifier, origin: Option<SelfOrigin>) -> Self {
        Self::with(verifier, origin)
    }

    fn with(verifier: AttestationVerifier, origin: Option<SelfOrigin>) -> Self {
        Self {
            verifier,
            state: Arc::default(),
            files: None,
            requested: tokio::sync::Notify::new(),
            jitter: std::collections::hash_map::RandomState::new(),
            origin,
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue the files of `hash` in `namespaces` for the writer. It never
    /// waits for the disk.
    fn sync(&self, hash: &[u8; 32], namespaces: impl IntoIterator<Item = NamespaceId>) {
        if let Some(files) = &self.files {
            files.sync(hash, namespaces);
        }
    }

    /// Wait until every file change so far is on disk. It blocks, so an async
    /// caller runs it on a blocking thread.
    pub fn flush(&self) {
        if let Some(files) = &self.files {
            files.flush();
        }
    }

    /// The verifier attestations are checked with.
    #[must_use]
    pub const fn verifier(&self) -> &AttestationVerifier {
        &self.verifier
    }

    /// Whether this node's operator may sign its own attestations: it is
    /// configured to, and its operator may attest in at least one namespace.
    #[must_use]
    pub fn can_attest_own(&self) -> bool {
        self.origin
            .as_ref()
            .is_some_and(|origin| self.verifier.may_attest_any(&origin.signer.address()))
    }

    /// Whether this node's operator may sign its own attestations in `ns`:
    /// it is configured to, and [`AttestationVerifier::may_attest`] admits it
    /// there.
    #[must_use]
    pub fn may_attest_own_in(&self, ns: NamespaceId) -> bool {
        self.origin.as_ref().is_some_and(|origin| {
            self.verifier
                .may_attest(U256::from_be_bytes(ns), &origin.signer.address())
        })
    }

    fn valid(&self, held: &Held, now: u64) -> bool {
        self.verifier
            .still_valid(&held.attestation, &held.signer, now)
    }

    /// The valid attestation of `record` that expires last.
    fn best<'a>(&self, record: &'a Record, now: u64) -> Option<&'a Held> {
        record
            .entries
            .iter()
            .filter(|held| self.valid(held, now))
            .max_by_key(|held| held.attestation.expires_at_us())
    }

    /// Add `new` to `record`, and return the namespaces whose entry changed.
    /// It replaces the entry of its namespace when that one is no longer valid
    /// or expires earlier. Past [`MAX_NAMESPACES`] the entry that ranks lowest
    /// goes ([`Self::rank`]), which can be `new` itself. A change ends the wait
    /// of an earlier failed refresh.
    fn admit(&self, record: &mut Record, new: Held, now: u64) -> Vec<NamespaceId> {
        let ns = new.namespace();
        let mut changed = vec![ns];
        if let Some(held) = record
            .entries
            .iter_mut()
            .find(|held| held.namespace() == ns)
        {
            if held.attestation.expires_at_us() >= new.attestation.expires_at_us()
                && self.valid(held, now)
            {
                return Vec::new();
            }
            *held = new;
        } else {
            record.entries.push(new);
            if record.entries.len() > MAX_NAMESPACES {
                let lowest = record
                    .entries
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, held)| self.rank(held, now))
                    .map(|(at, _)| at);
                if let Some(at) = lowest {
                    let dropped = record.entries.swap_remove(at).namespace();
                    if dropped == ns {
                        return Vec::new();
                    }
                    changed.push(dropped);
                }
            }
        }
        record.retry_at = None;
        record.lapsed = false;
        changed
    }

    /// How useful `held` is among the attestations of its hash: a valid one
    /// before a dead one, this node's own signature before another operator's,
    /// then the one that expires last.
    fn rank(&self, held: &Held, now: u64) -> (bool, bool, u64) {
        let own = self
            .origin
            .as_ref()
            .is_some_and(|origin| origin.signer.address() == held.signer);
        (self.valid(held, now), own, held.attestation.expires_at_us())
    }

    fn verified(&self, hash: [u8; 32], attestation: OriginAttestation, now: u64) -> Option<Held> {
        let signer = self.verifier.verify_at(hash, &attestation, now)?;
        Some(Held {
            hash,
            attestation,
            signer,
        })
    }

    /// Keep `attestation` for `hash` in the persistent store when it is valid
    /// now, and return whether it is. For a blob the node holds: a refresh and
    /// the node's own signature end here. What the memo holds for `hash` moves
    /// to the store with it.
    pub fn keep(&self, hash: [u8; 32], attestation: OriginAttestation) -> bool {
        let now = now_us();
        let Some(held) = self.verified(hash, attestation, now) else {
            return false;
        };
        let changed = {
            let mut state = self.write();
            let promoted = state.promote(&hash);
            let record = state.stored.entry(hash).or_default();
            let changed = self.admit(record, held, now);
            if promoted {
                record.namespaces()
            } else {
                changed
            }
        };
        self.sync(&hash, changed);
        true
    }

    /// Hold the attestation an upstream offered for `hash` as this node opened
    /// it (`UpstreamPullHeader::origin_attestation`), when it is valid now. It
    /// goes into the memo, or into the store when the store holds the hash
    /// already. Returns whether the node holds a live attestation for `hash`
    /// afterwards: a pull from an upstream that offered none, or an invalid
    /// one, leaves the node unable to serve what it pulls unless it already
    /// held one.
    pub fn keep_offered(&self, hash: [u8; 32], offered: Option<&OriginAttestation>) -> bool {
        let now = now_us();
        let Some(held) = offered.and_then(|offered| self.verified(hash, offered.clone(), now))
        else {
            return self.live(&hash, ANY_NAMESPACE).is_some();
        };
        let changed = {
            let mut state = self.write();
            if let Some(record) = state.stored.get_mut(&hash) {
                self.admit(record, held, now)
            } else {
                let mut record = state
                    .memo
                    .remove(&hash)
                    .map_or_default(|(_, record)| record);
                self.admit(&mut record, held, now);
                state.memoize(hash, record);
                Vec::new()
            }
        };
        self.sync(&hash, changed);
        true
    }

    /// Verified bytes of `hash` landed in the cache: move what the memo holds
    /// for it to the persistent store. Cheap enough to call for each chunk
    /// group: it takes a write lock only while the memo holds the hash.
    pub fn landed(&self, hash: &[u8; 32]) {
        if !self.read().memo.contains_key(hash) {
            return;
        }
        let namespaces = {
            let mut state = self.write();
            state.promote(hash);
            state.stored.get(hash).map_or_default(Record::namespaces)
        };
        self.sync(hash, namespaces);
    }

    /// The cache gave up its hold on `hash` to make room, or holds none of its
    /// bytes any more: delete the files of its attestations and move them to
    /// the memo. The node serves the blob until garbage collection removes it,
    /// and a pull that brings it back moves them to the store again.
    pub fn release(&self, hash: &[u8; 32]) {
        let namespaces = {
            let mut state = self.write();
            let record = match state.stored.remove(hash) {
                Some(record) => record,
                None if state.get(hash).is_some_and(|r| r.entries.is_empty()) => {
                    state.memo.remove(hash);
                    return;
                }
                None => return,
            };
            let namespaces = record.namespaces();
            if !record.entries.is_empty() {
                state.memoize(
                    *hash,
                    Record {
                        entries: record.entries,
                        ..Record::default()
                    },
                );
            }
            namespaces
        };
        self.sync(hash, namespaces);
    }

    /// Drop every attestation held for `hash`, from the memo and the store: the
    /// node refuses the blob from now on.
    pub fn forget(&self, hash: &[u8; 32]) {
        let removed = {
            let mut state = self.write();
            state.memo.remove(hash);
            state.stored.remove(hash)
        };
        if let Some(record) = removed {
            self.sync(hash, record.namespaces());
        }
    }

    /// The live, valid attestation to serve, forward and publish `hash` with
    /// for a request in `ns`: the one held in `ns` when `ns` is not
    /// [`ANY_NAMESPACE`] and that one is live, else the live one across every
    /// namespace that expires last. A namespace is a routing hint, so any
    /// live attestation of the hash serves it. `None` means the node neither
    /// serves nor publishes `hash`. The signer recovered once, when the node
    /// took the attestation, so this reads no signature and is cheap enough
    /// for every frame a delivery sends.
    #[must_use]
    pub fn live(&self, hash: &[u8; 32], ns: NamespaceId) -> Option<OriginAttestation> {
        let now = now_us();
        let state = self.read();
        let record = state.get(hash)?;
        (ns != ANY_NAMESPACE)
            .then(|| record.entry(&ns))
            .flatten()
            .filter(|held| self.valid(held, now))
            .or_else(|| self.best(record, now))
            .map(|held| held.attestation.clone())
    }

    /// The live, valid attestation held for `hash` in exactly `ns`.
    fn live_in(&self, hash: &[u8; 32], ns: &NamespaceId, now: u64) -> Option<OriginAttestation> {
        self.read()
            .get(hash)?
            .entry(ns)
            .filter(|held| self.valid(held, now))
            .map(|held| held.attestation.clone())
    }

    /// The attestation held for `hash` in `ns`, valid or not.
    #[must_use]
    pub fn held(&self, hash: &[u8; 32], ns: NamespaceId) -> Option<OriginAttestation> {
        self.read()
            .get(hash)?
            .entry(&ns)
            .map(|held| held.attestation.clone())
    }

    /// Sign and keep this node's own attestation for `hash` in `namespaces`:
    /// the namespaces whose origin roots hold the hash. The caller reads the
    /// backend. It signs in the first [`MAX_NAMESPACES`] of them its operator
    /// may attest in. An entry still short of its half-life is kept as it is,
    /// so a busy origin signs once per half-life per namespace. Returns the
    /// live attestation for `hash` afterwards ([`Self::live`] in
    /// [`ANY_NAMESPACE`]), or `None` when the node holds none.
    pub fn attest_own(
        &self,
        hash: [u8; 32],
        namespaces: &[NamespaceId],
    ) -> Option<OriginAttestation> {
        let now = now_us();
        if let Some(origin) = &self.origin {
            let admitted = namespaces
                .iter()
                .filter(|ns| self.may_attest_own_in(**ns))
                .take(MAX_NAMESPACES);
            for &ns in admitted {
                if self
                    .live_in(&hash, &ns, now)
                    .is_some_and(|live| now < live.half_life_at_us())
                {
                    continue;
                }
                match crate::dht::attestation::sign_attestation(
                    origin.signer.as_ref(),
                    self.verifier.domain(),
                    hash,
                    U256::from_be_bytes(ns),
                    now,
                    origin.ttl_sec,
                ) {
                    Ok(attestation) => {
                        self.keep(hash, attestation);
                    }
                    Err(err) => warn!(error = %err, "origin attestation: self-sign failed"),
                }
            }
        }
        self.live(&hash, ANY_NAMESPACE)
    }

    /// Whether `record`'s refresh may start at `now`: its retry time passed,
    /// and either it holds no valid attestation, or half the lifetime of the
    /// best one passed, plus a per-hash jitter of up to a quarter of the
    /// lifetime.
    fn is_due(&self, hash: &[u8; 32], best: Option<&Held>, record: &Record, now: u64) -> bool {
        record.retry_at.is_none_or(|at| now >= at)
            && best.is_none_or(|best| {
                let half_life = best.attestation.half_life_at_us();
                now >= half_life.saturating_add(self.jitter_us(hash, &best.attestation))
            })
    }

    /// The stored hashes whose refresh is due at `now_us`. Those that hold a
    /// valid attestation come first, the soonest to expire first, so hashes
    /// with no source left never hold back a refresh that keeps a hash served.
    /// While the seat or registration snapshot is empty every attestation
    /// reads as dead, so nothing is due.
    #[must_use]
    pub fn refresh_due(&self, now_us: u64) -> Vec<[u8; 32]> {
        if !self.verifier.knows_origins() {
            return Vec::new();
        }
        let mut due: Vec<(u64, [u8; 32])> = self
            .read()
            .stored
            .iter()
            .filter_map(|(hash, record)| {
                let best = self.best(record, now_us);
                self.is_due(hash, best, record, now_us).then(|| {
                    let expires = best.map_or(u64::MAX, |best| best.attestation.expires_at_us());
                    (expires, *hash)
                })
            })
            .collect();
        due.sort_unstable();
        due.into_iter().map(|(_, hash)| hash).collect()
    }

    /// Start a refresh of the stored `hash` at `now_us`, when it is still due.
    /// The hash is not due again for [`REFRESH_RETRY_US`], or until it takes a
    /// fresh attestation, so no second refresh of it starts beside this one.
    pub fn claim(&self, hash: &[u8; 32], now_us: u64) -> Option<RefreshDue> {
        let mut state = self.write();
        let record = state.stored.get_mut(hash)?;
        self.start(hash, record, now_us)
    }

    /// Start a refresh of the hash that waits longest in the queue of requested
    /// hashes ([`Self::want`]), skipping those that took a valid attestation
    /// since. `None` once the queue is empty.
    pub fn claim_requested(&self, now_us: u64) -> Option<RefreshDue> {
        let mut state = self.write();
        while let Some(hash) = state.requests.pop_front() {
            let due = state
                .get_mut(&hash)
                .filter(|record| record.requested.is_some())
                .and_then(|record| self.start(&hash, record, now_us));
            if due.is_some() {
                return due;
            }
        }
        None
    }

    fn start(&self, hash: &[u8; 32], record: &mut Record, now: u64) -> Option<RefreshDue> {
        let requested = record.requested.take();
        let best = self.best(record, now);
        if !self.verifier.knows_origins() || !self.is_due(hash, best, record, now) {
            return None;
        }
        let best = best.map(|held| held.attestation.clone());
        let mut held: Vec<&Held> = record.entries.iter().collect();
        held.sort_by_key(|held| {
            std::cmp::Reverse((
                Some(held.namespace()) == requested,
                self.valid(held, now),
                held.attestation.expires_at_us(),
            ))
        });
        let mut namespaces: Vec<_> = held
            .into_iter()
            .map(|held| (held.namespace(), Some(held.signer)))
            .collect();
        if let Some(ns) = requested
            && ns != ANY_NAMESPACE
            && record.entry(&ns).is_none()
        {
            namespaces.insert(0, (ns, None));
        }
        record.retry_at = Some(now.saturating_add(REFRESH_RETRY_US));
        Some(RefreshDue {
            hash: *hash,
            best,
            namespaces,
        })
    }

    /// Record that a refresh of `hash`, whose blob the node holds, found
    /// nothing better by `now_us`: the hash stays in the persistent store, its
    /// next try waits [`REFRESH_RETRY_US`], and the answer says what the node
    /// holds now. It reads the record held now, not the one the refresh
    /// started from, so an attestation taken while the refresh ran counts.
    pub fn refresh_failed(&self, hash: &[u8; 32], now_us: u64) -> RefreshFailed {
        let mut state = self.write();
        let promoted = state.promote(hash);
        let Some(record) = state.stored.get_mut(hash) else {
            return RefreshFailed::Gone;
        };
        record.retry_at = Some(now_us.saturating_add(REFRESH_RETRY_US));
        let outcome = if self.best(record, now_us).is_some() {
            RefreshFailed::Live
        } else if record.entries.is_empty() {
            RefreshFailed::Gone
        } else {
            let first = !record.lapsed;
            record.lapsed = true;
            RefreshFailed::Lapsed { first }
        };
        let namespaces = if promoted {
            record.namespaces()
        } else {
            Vec::new()
        };
        drop(state);
        self.sync(hash, namespaces);
        outcome
    }

    /// This hash's refresh jitter: up to a quarter of the attestation's
    /// lifetime, fixed per hash for this process.
    fn jitter_us(&self, hash: &[u8; 32], attestation: &OriginAttestation) -> u64 {
        let window = u64::from(attestation.ttl_sec)
            .saturating_mul(1_000_000)
            .saturating_div(4);
        self.jitter
            .hash_one(hash)
            .checked_rem(window.saturating_add(1))
            .unwrap_or(0)
    }

    /// A request in namespace `ns` asked for `hash`, which the node holds with
    /// no valid attestation: queue the hash for a refresh ahead of the others,
    /// which also asks the origins of `ns`. It does nothing while a valid one
    /// is held, while the hash is queued, and while an earlier refresh makes it
    /// wait. Beyond [`MAX_WANTED`] queued hashes a new one is dropped. While
    /// the seat or registration snapshot is empty nothing is queued.
    pub fn want(&self, hash: [u8; 32], ns: NamespaceId) {
        if !self.verifier.knows_origins() {
            return;
        }
        let now = now_us();
        {
            let mut state = self.write();
            if let Some(record) = state.get_mut(&hash) {
                if let Some(requested) = &mut record.requested {
                    if *requested == ANY_NAMESPACE {
                        *requested = ns;
                    }
                    return;
                }
                if self.best(record, now).is_some() || record.retry_at.is_some_and(|at| now < at) {
                    return;
                }
            }
            if state.requests.len() >= MAX_WANTED {
                return;
            }
            if state.get(&hash).is_none() {
                state.memoize(hash, Record::default());
            }
            if let Some(record) = state.get_mut(&hash) {
                record.requested = Some(ns);
            }
            state.requests.push_back(hash);
        }
        self.requested.notify_one();
    }

    /// Wait until [`Self::want`] queued a hash since the last call.
    pub async fn requested(&self) {
        self.requested.notified().await;
    }

    /// How many hashes wait in the queue of requested hashes.
    #[must_use]
    pub fn requests_waiting(&self) -> usize {
        self.read().requests.len()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
