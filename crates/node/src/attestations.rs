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
//!   namespace whose origin roots hold the hash and that it may attest in, at
//!   most [`MAX_NAMESPACES`], with its configured lifetime.
//! - **Refresh.** A held hash comes due for refresh, and the refresh task gets
//!   it a fresher attestation (`crate::node_origin::attestation_refresh`).
//!
//! # Two places
//!
//! An offered attestation goes into a memo: at most [`MEMO_CAPACITY`] hashes,
//! in memory only, the oldest dropped first. An open costs its sender nothing,
//! so it writes no file, unless the persistent store holds the hash already.
//! Once the cache stores the first verified bytes of the blob, the hash moves
//! to the persistent store ([`Attestations::landed`]), which keeps one file per
//! hash and namespace under `<data_dir>/attestations/`. So a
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
//! At most one refresh of a hash starts in [`REFRESH_RETRY_US`]. A request for
//! a hash the node holds with nothing valid puts the hash ahead of the others
//! ([`Attestations::want`]). An attestation that died stays held, unserved, for
//! its namespace: the refresh asks the origins there, and in the namespaces the
//! last requests named.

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
/// microseconds (10 minutes). A failed refresh starts the wait anew as it ends.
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
    /// Whether the hash waits in [`State::requests`].
    queued: bool,
    /// The namespaces requests asked for the hash in while it held no valid
    /// attestation, the last one first: at most [`MAX_NAMESPACES`], so one with
    /// no origin never keeps out the one that has one. A valid attestation
    /// clears them.
    requested: Vec<NamespaceId>,
}

impl Record {
    fn entry(&self, ns: &NamespaceId) -> Option<&Held> {
        self.entries.iter().find(|held| held.namespace() == *ns)
    }

    fn namespaces(&self) -> Vec<NamespaceId> {
        self.entries.iter().map(Held::namespace).collect()
    }

    /// Note that a request asked for the hash in `ns`.
    fn request(&mut self, ns: NamespaceId) {
        if ns != ANY_NAMESPACE {
            self.requested.retain(|earlier| *earlier != ns);
            self.requested.insert(0, ns);
            self.requested.truncate(MAX_NAMESPACES);
        }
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

/// A hash whose refresh is due and starts now ([`Attestations::claim`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshDue {
    /// The hash.
    pub hash: [u8; 32],
    /// The valid attestation the node holds that expires last. `None` when it
    /// holds no valid one.
    pub best: Option<OriginAttestation>,
    /// The namespaces to ask for a fresh attestation in, each with the signer
    /// of the attestation held there: those of the last requests first, then
    /// the other held ones, the valid and longest-lived first.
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

/// A record whose refresh may start now.
struct Due<'a> {
    /// Its valid attestation that expires last. `None` when it holds no valid
    /// one.
    best: Option<&'a Held>,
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

    /// Wait until the writer has tried every file change so far. A write that
    /// failed is logged, not reported here. It blocks for as long as the disk
    /// does, so an async caller runs it on a blocking thread.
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
    /// goes ([`Self::rank`]), which can be `new` itself. The wait of an earlier
    /// refresh goes on, so no second one starts beside one that runs.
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
        record.lapsed = false;
        record.requested.clear();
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

    /// Offer `attestation` for `hash` to the persistent store, and return
    /// whether it is valid now. A valid one can still lose its place to those
    /// held, in [`MAX_NAMESPACES`] namespaces. For a blob the node holds: a refresh and the
    /// node's own signature end here. What the memo holds for `hash` moves to
    /// the store with it.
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

    /// Verified bytes of `hash` went to the cache store: move what the memo
    /// holds for it to the persistent store. Cheap enough to call for each
    /// chunk group: it takes a write lock only while the memo holds the hash.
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
                state.memoize(*hash, record);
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
    #[cfg(test)]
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
    /// may attest in, and asks for an early seat re-read when it may not attest
    /// in one: its seat there can be new. An entry still short of its half-life is kept as it is,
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
            if !namespaces.iter().all(|ns| self.may_attest_own_in(*ns)) {
                self.verifier.request_seat_refresh();
            }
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

    /// `record` as [`Due`] when its refresh may start at `now`: its retry time
    /// passed, and either it holds no valid attestation, or half the lifetime
    /// of the best one passed, plus a per-hash jitter of up to a quarter of the
    /// lifetime.
    fn due<'a>(&self, hash: &[u8; 32], record: &'a Record, now: u64) -> Option<Due<'a>> {
        // First, because it needs no look at the attestations.
        if record.retry_at.is_some_and(|at| now < at) {
            return None;
        }
        let best = self.best(record, now);
        best.is_none_or(|best| {
            let half_life = best.attestation.half_life_at_us();
            now >= half_life.saturating_add(self.jitter_us(hash, &best.attestation))
        })
        .then_some(Due { best })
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
                let due = self.due(hash, record, now_us)?;
                let expires = due
                    .best
                    .map_or(u64::MAX, |best| best.attestation.expires_at_us());
                Some((expires, *hash))
            })
            .collect();
        due.sort_unstable();
        due.into_iter().map(|(_, hash)| hash).collect()
    }

    /// Start a refresh of the stored `hash` at `now_us`, when it is still due.
    /// The hash is not due again for [`REFRESH_RETRY_US`], so no second refresh
    /// of it starts beside this one.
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
                .filter(|record| record.queued)
                .and_then(|record| self.start(&hash, record, now_us));
            if due.is_some() {
                return due;
            }
        }
        None
    }

    fn start(&self, hash: &[u8; 32], record: &mut Record, now: u64) -> Option<RefreshDue> {
        record.queued = false;
        if !self.verifier.knows_origins() {
            return None;
        }
        let due = self.due(hash, record, now)?;
        let best = due.best.map(|held| held.attestation.clone());
        let mut held: Vec<&Held> = record
            .entries
            .iter()
            .filter(|held| !record.requested.contains(&held.namespace()))
            .collect();
        held.sort_by_key(|held| {
            std::cmp::Reverse((self.valid(held, now), held.attestation.expires_at_us()))
        });
        let namespaces = record
            .requested
            .iter()
            .map(|ns| (*ns, record.entry(ns).map(|held| held.signer)))
            .chain(
                held.into_iter()
                    .map(|held| (held.namespace(), Some(held.signer))),
            )
            .collect();
        record.retry_at = Some(now.saturating_add(REFRESH_RETRY_US));
        Some(RefreshDue {
            hash: *hash,
            best,
            namespaces,
        })
    }

    /// Record that a refresh of `hash`, whose blob the node holds, found
    /// nothing better by `now_us`: the hash stays in the persistent store, and
    /// its next try waits [`REFRESH_RETRY_US`]. Returns whether the hash
    /// lapsed: it holds attestations, none is valid, and no earlier failed
    /// refresh found it so. It reads the record held now, not the one the
    /// refresh started from, so an attestation taken while the refresh ran
    /// counts.
    pub fn refresh_failed(&self, hash: &[u8; 32], now_us: u64) -> bool {
        let known = self.verifier.knows_origins();
        self.retry_at(hash, now_us.saturating_add(REFRESH_RETRY_US), |record| {
            // While the node knows no origin, a dead attestation says nothing.
            if !known {
                return false;
            }
            let dead = !record.entries.is_empty() && self.best(record, now_us).is_none();
            let before = std::mem::replace(&mut record.lapsed, dead);
            dead && !before
        })
        .unwrap_or(false)
    }

    /// Put off the refresh of `hash`, whose blob the node holds, until `at_us`:
    /// it could not run yet. The hash stays in the persistent store.
    pub fn postpone(&self, hash: &[u8; 32], at_us: u64) {
        self.retry_at(hash, at_us, |_| ());
    }

    /// Hold `hash` in the persistent store with its next refresh at `at`, and
    /// run `then` on its record. `None` when the node holds no record of it.
    fn retry_at<T>(
        &self,
        hash: &[u8; 32],
        at: u64,
        then: impl FnOnce(&mut Record) -> T,
    ) -> Option<T> {
        let (answer, namespaces) = {
            let mut state = self.write();
            let promoted = state.promote(hash);
            let record = state.stored.get_mut(hash)?;
            record.retry_at = Some(at);
            let answer = then(record);
            let namespaces = if promoted {
                record.namespaces()
            } else {
                Vec::new()
            };
            (answer, namespaces)
        };
        self.sync(hash, namespaces);
        Some(answer)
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

    /// The node holds `hash` with no valid attestation: queue it for a refresh
    /// ahead of the others. `ns` is the namespace of the request that asked for
    /// it, whose origins the refresh also asks, or [`ANY_NAMESPACE`]. While an
    /// earlier refresh makes the hash wait, this notes `ns` for the next one
    /// and queues nothing. It does nothing while a valid attestation is held.
    /// Beyond [`MAX_WANTED`] queued hashes a new one is dropped. While the seat
    /// or registration snapshot is empty nothing is queued.
    pub fn want(&self, hash: [u8; 32], ns: NamespaceId) {
        if !self.verifier.knows_origins() {
            return;
        }
        let now = now_us();
        {
            let mut state = self.write();
            let full = state.requests.len() >= MAX_WANTED;
            if state.get(&hash).is_none() {
                if full {
                    return;
                }
                state.memoize(hash, Record::default());
            }
            let Some(record) = state.get_mut(&hash) else {
                return;
            };
            if self.best(record, now).is_some() {
                return;
            }
            record.request(ns);
            if full || record.queued || record.retry_at.is_some_and(|at| now < at) {
                return;
            }
            record.queued = true;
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
