//! `cdn/client/v1` handler — paid blob delivery (ADR 005 §`cdn/client/v1`).
//!
//! Serves the revenue path: a payer opens one bidirectional QUIC stream per
//! blob, the node answers with a signed [`StreamResponse`], then streams
//! [`ChunkData`](decdn_protocol::client::ChunkData) frames, collecting one
//! hash-chain preimage per delivered
//! `CHUNK_BYTES` chunk — with a signed `Voucher` to open a chain, to roll one,
//! and to settle a sub-chunk residual — and pausing a stream only when the
//! stream's credit (`paid − sent`) cannot cover the next frame — the payer
//! pays ahead of delivery, so payment pipelines rather than stopping at each
//! chunk — and
//! finishing with [`ClientMessage::StreamEnd`]. A delivery fault rides in the
//! initial response (`ok: false` + [`StreamError`]); a mid-stream voucher
//! rejection is sent as a [`ClientMessage::StreamError`] and the stream is
//! closed **cleanly** (no QUIC reset, unless the client leaves the message no
//! room) so the client can read the reason. An
//! open that does no fill work answers before funding admission, which runs at
//! the payer's first proof. A refusal there, or of a fill that then cannot run,
//! rides in a [`ClientMessage::StreamError`] before any `ChunkData` (see
//! `admission`).
//!
//! # Scope (#317 / #327)
//!
//! This handler validates vouchers per **lane** — a `(pool_id, signer,
//! provider)` triple keyed by [`LaneKey`] — against the persisted
//! [`PoolStateStore`]. A lane's watermark is hydrated from the store at
//! construction (see [`ClientHandler::new`]) and, for a lane first seen live,
//! created on the first voucher from its off-chain capability handle. A voucher
//! whose `pool_id` names an unknown pool is rejected with
//! [`VoucherRejectReason::WrongPool`]. After accepting a voucher the handler
//! emits a redeem hint (via the `redeem_hint` sender wired on
//! [`ClientHandlerDeps`]) so the settlement service can redeem the accrued claim
//! once it crosses its threshold.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The live set of peers a node quotes zero (`payment.free_peers`, ADR 005 §
/// Quote rules). The handler reads it per request; the config reload swaps
/// it whole.
pub type FreePeers = Arc<arc_swap::ArcSwap<HashSet<PublicKey>>>;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use dashmap::DashMap;
use decdn_cache::{CHUNK_GROUP_BYTES, CacheEngine, Hash};
use decdn_incentive::rate::{RateError, min_payment, verify_rate};
use decdn_incentive::store::{PoolStateStore, StoreError};
use decdn_incentive::{
    Capability, Deployment, LaneKey, LaneState, SignedCapability, SignedVoucher, StreamSigData,
    verify_binding, voucher_reject_reason, wire_voucher_to_signed,
};
use decdn_protocol::client::{
    ClientMessage, StreamError, StreamRequest, StreamRequestExt, StreamResponse,
    StreamResponseBody, StreamResponseExt, VoucherRejectReason, WatermarkBundle,
};
use decdn_protocol::{
    ALPN_CLIENT, APP_ERR_RATE_LIMITED, CHUNK_BYTES, FrameError, decode_message, encode_message,
    is_unknown_variant, read_frame, write_frame,
};
use iroh::PublicKey;
use iroh::endpoint::{Connection, RecvStream, SendStream, VarInt};
use iroh::protocol::{AcceptError, ProtocolHandler};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc};

use crate::dispatch::ConnectionLimiter;
use crate::metrics::Metrics;
use crate::node_origin::NodeOrigin;
use crate::warn_throttle::WarnThrottle;
use outcome::ServeStop;

// The paid-delivery methods are split across concern-focused submodules, each
// a bare `impl ClientHandler` block over the fields defined here. Support
// types, consts, and free functions stay in this module so every submodule
// (and the test module) can reach them via `use super::*` — Rust makes a
// module's private items visible to its descendants (#1254).
mod admission;
mod credit;
mod delivery;
mod dispatch;
mod fill;
mod outcome;
mod proof_wait;
mod serve_encoder;
mod serve_leg;
mod serve_waits;
mod voucher;
mod window;
mod wire;

pub(crate) use proof_wait::PROOF_WAIT_CEILING;

/// Default per-connection concurrent-stream cap for `cdn/client/v1` (ADR 005
/// §Concurrent stream limits). The QUIC transport config also caps bidi
/// streams at this value; the application semaphore makes the per-ALPN bound
/// explicit and testable.
pub const MAX_CLIENT_STREAMS: usize = 100;

// Per-stage timeouts so a stalled peer cannot pin a stream task indefinitely.
/// How long a stream may take to deliver its request frame (at most
/// `MAX_CLIENT_CONTROL_FRAME`, 4 KiB, one round trip for an honest peer). A
/// peer that drips it keeps its connection's work slot no longer than this.
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the serve loop waits for a proof while the connection sends no new
/// STREAM frame. The proofs of one owed chunk never wait past
/// [`proof_wait::PROOF_WAIT_CEILING`] in total, from the chunk's first proof
/// wait (see [`proof_wait`]). Traffic on sibling streams of the same
/// connection counts as progress, so it can hold a wait up to that ceiling.
const VOUCHER_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a stream with no proof waits for the payer's first one, from the answer (ADR 005 § Unpaid streams). No transport
/// progress extends it. A payer that takes the answer pays about one round
/// trip after it, so an unpaid stream ends within seconds.
const FIRST_VOUCHER_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a connection on which no payment proof has credited the lane
/// stays open once its last stream ends (ADR 005 § Unpaid streams). A
/// connection with a crediting proof keeps the [`APP_IDLE_TIMEOUT`] idle
/// close while it waits in the dispatch idle pool.
const UNPAID_IDLE_TIMEOUT: Duration = Duration::from_secs(3);
/// After a clean `StreamEnd`, how long the serve waits for the client's FIN while
/// draining its send half (see [`drain_recv_to_fin`]). A conforming client
/// finishes its send right after its last voucher, so the FIN lands within a round
/// trip; this only bounds a client that completes delivery but never FINs from
/// pinning the serve task.
const POST_END_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the last `StreamError` of a stream may take to leave.
/// A client that does not read can leave no room for it, and the stream keeps
/// its load-shed slot and its pin until the write returns.
const FINAL_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
/// Fallback overall deadline for opening a window-paced pull (#856) when no
/// pull-through deadline is configured. In practice the runtime always sets
/// one alongside the window provider, so this only guards a misconfiguration.
const WINDOW_PULL_FALLBACK_DEADLINE: Duration = Duration::from_mins(1);
/// The largest first frame a serve writes ([`ClientHandler::first_frame_target`]):
/// four bao chunk groups. It sits above the one-group floor the pull side
/// reserves for a prefetch past a shut window (`decdn_client::PULL_WINDOW_FLOOR`),
/// so the miss leg's pairing holds.
const FIRST_FRAME_BYTES: u64 = 4 * decdn_bao_range::CHUNK_GROUP_BYTES;

/// Application-layer idle-close ceiling (ADR 005 §Connection lifetime): a served
/// connection is closed this long after its last stream closes — or after it is
/// accepted, if no stream ever opens. Distinct from
/// the QUIC transport idle timeout (`runtime::QUIC_MAX_IDLE_TIMEOUT`, also 30s
/// today — the two are independent constants that happen to match): keep-alive
/// PINGs refresh the transport timer, so a peer can hold a connection open
/// indefinitely while sending zero streams — only this app-layer clock reclaims
/// it. ADR 005's "no unacknowledged vouchers in flight" clause never delays the
/// reaper here: vouchers only ever flow *inside* a stream, so a connection with
/// no stream in flight has no voucher in flight either (sent or received), and
/// the rule reduces to purely stream-idle.
pub(crate) const APP_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

// QUIC application error codes (ADR 005 § Application error codes). A clean
// voucher rejection does NOT use these — it writes a `StreamError` frame and
// finishes the stream so the reason survives.
const APP_ERR_NO_ERROR: u32 = 0x00;
const APP_ERR_UNSUPPORTED_MESSAGE: u32 = 0x01;
const APP_ERR_MESSAGE_TOO_LARGE: u32 = 0x02;
const APP_ERR_MALFORMED_MESSAGE: u32 = 0x03;

/// One `PaymentPool` this node accepts, with every per-pool service the serve
/// path calls (ADR 005 § Payment pool routing). A request names its pool in
/// `StreamRequest.payment_pool`; the handler routes it to the matching
/// [`PoolRoute`] before any pool read, and refuses a pool it has no route for.
pub struct PoolRoute {
    /// The pool: payment chain id and contract address.
    pub deployment: Deployment,
    /// Durable per-lane cumulative state of this pool. Fences voucher replay
    /// across a restart (ADR 003 §Off-chain voucher state persistence).
    pub store: Arc<dyn PoolStateStore>,
    /// Cached `getPool` view (owner + remaining) of this pool, read by the
    /// floor-`M` solvency gate and the ADR 011 funder gate. `None` (tests)
    /// disables both gates — they fail open.
    pub pool_view: Option<Arc<dyn crate::pool_view::PoolView>>,
    /// Best-effort nudge to this pool's settlement service that a lane's
    /// accrued claim advanced; sent on every accepted voucher. `None` when no
    /// settlement service is wired.
    pub redeem_hint: Option<mpsc::Sender<LaneKey>>,
    /// The pool's operator share (`PaymentPool.operatorBps()`), the `(1 − f)`
    /// numerator the ADR 041 serve credit realizes. Zero (tests) credits
    /// nothing.
    pub operator_shares: crate::fee_shares::OperatorShares,
    /// The voucher and capability EIP-712 domain of [`Self::deployment`].
    voucher_domain: Eip712Domain,
}

impl PoolRoute {
    /// A route for `deployment` over `store`, with no pool view, no redeem
    /// hint and a zero operator share; the runtime sets each.
    #[must_use]
    pub fn new(deployment: Deployment, store: Arc<dyn PoolStateStore>) -> Self {
        Self {
            deployment,
            store,
            pool_view: None,
            redeem_hint: None,
            operator_shares: crate::fee_shares::OperatorShares::new(0),
            voucher_domain: deployment.voucher_domain(),
        }
    }

    /// The voucher and capability EIP-712 domain of this pool.
    #[must_use]
    pub const fn voucher_domain(&self) -> &Eip712Domain {
        &self.voucher_domain
    }
}

impl std::fmt::Debug for PoolRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolRoute")
            .field("deployment", &self.deployment)
            .finish_non_exhaustive()
    }
}

/// The lanes one cleanup pass could not drop because the lane store refused,
/// for one log line per pass.
#[derive(Default)]
pub(crate) struct RefusedDrops {
    lanes: usize,
    first: Option<StoreError>,
}

impl RefusedDrops {
    /// Count one lane the store refused to drop.
    pub(crate) fn add(&mut self, error: StoreError) {
        self.lanes = self.lanes.saturating_add(1);
        self.first.get_or_insert(error);
    }

    /// Log the refused drops of the `pass` over `deployment`, if it had any.
    pub(crate) fn warn(&self, deployment: Deployment, pass: &str) {
        if let Some(error) = &self.first {
            tracing::warn!(
                chain_id = deployment.chain_id,
                payment_pool = %deployment.payment_pool,
                pass,
                lanes = self.lanes,
                first_error = %error,
                "the lane store refused to drop lanes; they stay until a later pass"
            );
        }
    }
}

/// A seller lane on one pool: the pool's [`Deployment`] and the
/// [`LaneKey`] within it. Pool ids repeat across deployments, so the handler
/// keys its lane registry by this pair. Dereferences to the [`LaneKey`], so
/// its fields read as `lane.pool_id`, `lane.signer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LaneId {
    /// The pool's deployment.
    pub deployment: Deployment,
    /// The lane within that pool.
    pub key: LaneKey,
}

impl std::ops::Deref for LaneId {
    type Target = LaneKey;

    fn deref(&self) -> &LaneKey {
        &self.key
    }
}

impl LaneId {
    /// The pool this lane draws on.
    #[must_use]
    pub const fn pool(&self) -> PoolKey {
        (self.deployment, self.key.pool_id)
    }
}

/// One pool on one deployment: the `PaymentPool` contract and the pool id on
/// it.
pub type PoolKey = (Deployment, B256);

/// Per-lane delivery state: the validated voucher watermark, the lane-wide
/// cumulative bytes its claim covers, and the bytes of that
/// payment the lane's streams have claimed (ADR 003 § Credit Window).
///
/// Credit belongs to a stream. Each proof claims a share of the lane's payment
/// for the stream that carries it, and [`Self::claim`] grants it only out of
/// the paid bytes no stream has claimed. So the sum of every stream's credit
/// never exceeds what the lane paid, however the payer splits it and in
/// whatever order sibling streams' proofs arrive.
#[derive(Debug)]
struct LaneDeliveryState {
    state: LaneState,
    /// Lane-wide cumulative bytes the lane's claim covers: the signed bytes
    /// extended by the chunks the chain has proved.
    paid_bytes: U256,
    /// The bytes of [`Self::paid_bytes`] that streams have claimed. In memory
    /// only: a lane this process loads starts with every paid byte claimed,
    /// so no stream draws a payment made before the load.
    claimed: U256,
    /// Wall-clock (Unix milliseconds) of the last accepted voucher on this lane,
    /// or `0` when this process has accepted none since it hydrated the lane
    /// (issue #1733). Stamped by [`ClientHandler::commit_one_proof`] under the
    /// per-lane lock it already holds — a field write, not a separate global
    /// mutex — and read back by [`LaneActivityClock::ages`] for the admin
    /// "seconds since last voucher" readout. Best-effort liveness bookkeeping:
    /// it gates nothing, and the stamp lifecycle follows the lane row (a
    /// forgotten lane drops it automatically).
    last_voucher_at: AtomicU64,
    /// Unix seconds when this process registered the lane, or `0` for a lane
    /// it loaded from disk. In memory only.
    /// [`ClientHandler::forget_unpaid_lanes`] drops a lane that has paid
    /// nothing once it is old.
    registered_at: u64,
}

impl LaneDeliveryState {
    /// The delivery state for a lane this process loads or registers at
    /// `registered_at`. Every byte the lane has paid so far counts as claimed:
    /// credit lives with the streams that claimed it, and those streams did
    /// not survive the load.
    fn hydrated(state: LaneState, registered_at: u64) -> Self {
        let paid_bytes = state.owed_bytes();
        Self {
            state,
            paid_bytes,
            claimed: paid_bytes,
            last_voucher_at: AtomicU64::new(0),
            registered_at,
        }
    }

    /// The paid bytes no stream has claimed yet.
    fn unclaimed(&self) -> u64 {
        u64::try_from(self.paid_bytes.saturating_sub(self.claimed)).unwrap_or(u64::MAX)
    }

    /// Whether a proof that brings the lane's paid bytes to `paid_bytes` finds
    /// its whole `share` of them unclaimed. A proof replayed on another stream,
    /// or a share the payer overstates, finds less.
    fn covers_share(&self, paid_bytes: U256, share: u64) -> bool {
        paid_bytes.saturating_sub(self.claimed) >= U256::from(share)
    }

    /// Claim up to `want` bytes of the lane's payment for one stream, and
    /// return the bytes granted: never more than [`Self::unclaimed`].
    fn claim(&mut self, want: u64) -> u64 {
        let granted = want.min(self.unclaimed());
        self.claimed = self.claimed.saturating_add(U256::from(granted));
        granted
    }

    /// Return `bytes` that [`Self::claim`] granted to a stream the node refuses
    /// before any `ChunkData`. The payer takes such a refusal as one of its
    /// proof and rewinds it, so the proof it sends again on its next stream must
    /// find these bytes unclaimed.
    fn unclaim(&mut self, bytes: u64) {
        self.claimed = self.claimed.saturating_sub(U256::from(bytes));
    }
}

/// Read handle over the client handler's live lane registry, exposing each
/// lane's whole-seconds age since its last accepted voucher for the admin
/// `lanes` surface (issue #1733). Cloning shares the same registry `Arc`, so
/// the admin surface and the handler observe one set of lanes. The timestamp
/// lives on the lane's own delivery state, stamped under the per-lane lock the
/// voucher-accept path already holds, so reading liveness needs no separate
/// global lock.
#[derive(Clone)]
pub struct LaneActivityClock {
    lanes: Arc<DashMap<LaneId, Arc<Mutex<LaneDeliveryState>>>>,
}

impl std::fmt::Debug for LaneActivityClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaneActivityClock").finish_non_exhaustive()
    }
}

impl LaneActivityClock {
    /// An activity clock over an empty registry — reports "never" for every
    /// lane. Used where no client handler is wired (a node with no payment
    /// surface, and admin unit tests).
    #[must_use]
    pub fn empty() -> Self {
        Self {
            lanes: Arc::new(DashMap::new()),
        }
    }

    /// Whole seconds since each live lane last accepted a voucher, keyed by
    /// [`LaneId`]. A lane whose stamp is `0` (none accepted since this process
    /// hydrated it) is omitted, so a caller reads it back as "never" rather than
    /// a bogus zero age. Best-effort: `Instant`-free wall-clock arithmetic, so a
    /// clock that stepped backwards can only under-report the age — the safe
    /// direction for a diagnostic.
    pub async fn ages(&self) -> HashMap<LaneId, u64> {
        let now_ms = unix_millis();
        // Snapshot the live lane handles first (cloning the per-lane `Arc`s
        // releases the registry's shard guards), then read each stamp with only
        // its own (brief) lane lock held — never a shard guard across an await.
        let handles: Vec<(LaneId, Arc<Mutex<LaneDeliveryState>>)> = self
            .lanes
            .iter()
            .map(|e| (*e.key(), Arc::clone(e.value())))
            .collect();
        let mut out = HashMap::with_capacity(handles.len());
        for (key, lane) in handles {
            let stamped = lane.lock().await.last_voucher_at.load(Ordering::Relaxed);
            if stamped != 0 {
                out.insert(key, now_ms.saturating_sub(stamped) / 1000);
            }
        }
        out
    }

    /// Test-only: a clock whose registry holds each `lane` already stamped
    /// "now", so [`ages`](Self::ages) reports a near-zero age for it. Mirrors
    /// what the voucher-accept path does to a live lane, without a running
    /// handler. Used to drive the admin `lanes` ordering test.
    #[cfg(test)]
    pub(crate) fn with_stamped_lanes(lanes: &[LaneId]) -> Self {
        let now = unix_millis();
        let map = DashMap::new();
        for &key in lanes {
            let state = LaneState::hydrate(
                key.pool_id,
                key.signer,
                key.provider,
                U256::MAX,
                u64::MAX,
                U256::ZERO,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            );
            map.insert(
                key,
                Arc::new(Mutex::new(LaneDeliveryState {
                    state,
                    paid_bytes: U256::ZERO,
                    claimed: U256::ZERO,
                    last_voucher_at: AtomicU64::new(now),
                    registered_at: 0,
                })),
            );
        }
        Self {
            lanes: Arc::new(map),
        }
    }
}

/// Wall-clock now in milliseconds since the Unix epoch, or `0` if the system
/// clock is before the epoch. Stamps [`LaneDeliveryState::last_voucher_at`] on
/// each accepted voucher and is read back by [`LaneActivityClock::ages`] (issue
/// #1733). The `0` fallback doubles as the "never stamped" sentinel and only
/// makes a lane look staler than it is — the safe direction for a best-effort
/// diagnostic.
pub(super) fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

impl ClientHandler {
    /// A read handle over this handler's live lane registry for the admin
    /// `lanes` surface (issue #1733): the last-voucher clock the operator's
    /// "seconds since last voucher" readout reads. Shares the registry `Arc`, so
    /// it observes every stamp the voucher-accept path writes without a separate
    /// shared structure.
    #[must_use]
    pub fn lane_activity_clock(&self) -> LaneActivityClock {
        LaneActivityClock {
            lanes: Arc::clone(&self.lanes),
        }
    }

    /// The live lanes of `deployment`, as pool → signers: every lane that
    /// accepted a voucher within `window`. A stream pays before it receives a
    /// byte, so every stream that delivers has stamped its lane. The settlement
    /// service re-reads these pools and signers on its refresh cadence, so a
    /// live stream's solvency and signer-cap re-checks read recent chain state.
    pub async fn live_lanes(
        &self,
        deployment: Deployment,
        window: std::time::Duration,
    ) -> HashMap<B256, std::collections::HashSet<Address>> {
        let mut live: HashMap<B256, std::collections::HashSet<Address>> = HashMap::new();
        let since =
            unix_millis().saturating_sub(u64::try_from(window.as_millis()).unwrap_or(u64::MAX));
        for (lane, state) in self.lane_handles(deployment) {
            let stamped = state.lock().await.last_voucher_at.load(Ordering::Relaxed);
            if stamped != 0 && stamped >= since {
                live.entry(lane.key.pool_id)
                    .or_default()
                    .insert(lane.key.signer);
            }
        }
        live
    }
}

/// Why capability intake returned no lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CapabilityDrop {
    /// No capability can register: none presented, malformed, an expiry of 0,
    /// or signed by neither the pool owner nor an active issuer.
    Unusable,
    /// The issuer read faulted or found no read round in time, so nothing says
    /// whether the capability can register.
    IssuerUnconfirmed,
}

/// Server-side classification of a `serve_stream` refusal, used to pick the
/// per-reason reject counter (#876). Finer-grained than the wire `StreamError`,
/// which carries only the three open-time refusal classes (ADR 005 §Open-time
/// refusal classes): `CacheMiss`, `UnknownLane`, and `OwnerMismatch` all
/// ship as `NotFound` (to avoid leaking lane existence), but are distinct
/// here so an operator can, e.g., isolate an unknown-lane abuse campaign.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServeRejectReason {
    /// The node withdrew the blob: an operator evict or a corruption
    /// quarantine with no blacklist entry behind it.
    Withdrawn,
    CacheMiss,
    /// The request names a `payment_pool` this node does not accept (ADR 005
    /// § Payment pool routing). Refused `Declined` at admission, the first
    /// proof, before any pool read or chain call. The open's answer already
    /// listed the pools the node accepts.
    UnacceptedPool,
    /// A fault in this node: a local store fault, or a fill that faulted on
    /// this node's own side. Signed `Declined`, never a false absence.
    InternalError,
    UnknownLane,
    OwnerMismatch,
    /// The pool's on-chain remaining deposit, minus the node's refundable floor
    /// `M`, can no longer price one chunk (ADR 003 §Pool solvency). It is
    /// reachable only past the lane-ownership proof (a known lane keyed to a
    /// verified signer holding an owner-signed capability), so its audience is the
    /// proven requester — never an unauthenticated prober — and it ships the wire
    /// [`StreamError::Unfunded`], which counts toward that requester's funding
    /// recovery (see [`Self::wire_error`]).
    InsufficientDeposit,
    /// A wired `PoolView` could not confirm the request's pool on-chain: the pool
    /// has no on-chain record, is closed/reclaimed, or the admit-path `getPool`
    /// faulted; or the admit-path `getAuthorization` faulted for a signer the node
    /// holds no cached registered read of. The node refuses rather than serve a
    /// pool it cannot confirm is live and solvent, or a signer it cannot confirm
    /// can pay (ADR 003 §Pool solvency). Collapses to `NotFound` on the wire
    /// (see [`Self::wire_error`]) — this refusal can precede any lane-ownership
    /// proof, and an RPC fault is "not now", so it stays a plain miss: a client
    /// cannot tell an unconfirmed pool from an absent blob, while an operator can
    /// tell a chain/RPC problem from real deposit exhaustion.
    PoolUnconfirmed,
    /// The request's pool is `Closing` on-chain: it takes no top-up, and its
    /// redemption ends at the dispute deadline (ADR 003 §Pool solvency).
    /// `proven` says the requester holds a lane on the pool, so it passed the
    /// lane-ownership proof: it hears `Unfunded` and its owner opens a new pool.
    /// Anyone else hears `NotFound`, so pool state stays unmappable.
    PoolClosing {
        /// Whether the requester passed the lane-ownership proof.
        proven: bool,
    },
    /// The request's voucher signer cannot pay: its live on-chain registration
    /// has `cap − spent` below a serve floor. A signer's `cap` is shared across
    /// every provider (ADR 003 §Pool solvency), so a "spent" capability — one
    /// whose signer has already drawn its full `cap` at other nodes — is
    /// uncashable here: the node would serve for vouchers it could never redeem.
    /// The owner raises the signer's cap or delegates a fresh capability. Ships
    /// [`StreamError::Unfunded`] (see [`Self::wire_error`]): the gate runs only
    /// for a requester that holds a lane here or presents a verified capability,
    /// so the requester is proven.
    SignerCapExhausted,
    /// The pool holds no registration for the request's voucher signer, and no
    /// capability can register it: the request presents none this node can
    /// register, or the lane keeps one whose issuer is no longer active. The
    /// client needs a capability from the pool owner or an active issuer. Ships
    /// [`StreamError::Unfunded`]: only a request on a lane this node holds gets
    /// it, so the requester is proven.
    SignerUnregistered,
    /// The request's voucher signer holds an on-chain registration at or past
    /// its expiry, or its lane's capability is inside this node's expiry margin
    /// (ADR 003 §Revocation). No voucher it signs can redeem in time, so the
    /// owner delegates a fresh capability; a larger cap does not help. Ships
    /// [`StreamError::Unfunded`] (see [`Self::wire_error`]), the same class as
    /// [`Self::SignerCapExhausted`], so the split never reaches the wire and
    /// survives in the per-reason metric and the span `reason`: both gates key
    /// on a verified binding for a registered signer or a lane, so the
    /// requester is proven.
    CapabilityExpired,
    /// A serve in the hit tier (a cache hit, or an own-origin serve in a namespace
    /// this node holds a seat in) shed under node overload — egress saturation, or this
    /// client's fair-share cap while the node is pressured. Distinct from
    /// [`Self::LoadShedMiss`] for the per-reason metric ONLY — both collapse to
    /// `NotFound` on the wire (see [`Self::wire_error`]) so a client cannot
    /// read node load, and both are reputation-benign (a client scores
    /// `NotFound` as no fault).
    LoadShedHit,
    /// A serve in the miss tier shed under node overload — concurrency pressure,
    /// per-client fairness, egress saturation, a low free disk, or, on an
    /// origin-only node, a spent presence-read budget. See [`Self::LoadShedHit`].
    LoadShedMiss,
    /// The requested range starts at or past the blob's proven size. Ships
    /// [`StreamError::Declined`] (ADR 005 §Open-time refusal classes).
    RangeNotSatisfiable,
    /// A pull-through request this node cannot land under its `max_blob_size`
    /// cap on bytes held for one blob (ADR 005 § Error Handling and Retry Semantics):
    /// the node already holds the cap's worth before it commits, or its fill
    /// ends at the cap mid-stream. The node reads only its own store, never
    /// the upstream's `total_bytes` (#1895), and never the request's offset. Ships the wire [`StreamError::Declined`] (see
    /// [`Self::wire_error`]), so the requester drops this node for the blob.
    BlobTooLarge,
    /// The blob is on this operator's local denylist (ADR 011 §Local Denylist).
    HashDenied,
    /// The client's direct IP maps to a country or subdivision on this
    /// operator's `security.deny_regions` list. Ships [`StreamError::Declined`] (see
    /// [`Self::wire_error`]): this node will not serve the client, and the
    /// client asks other nodes.
    RegionDenied,
    /// The blob's deny tag is on a regional notice list this node follows
    /// (ADR 011 § Regional notice lists).
    /// Separate from [`Self::HashDenied`] for the operator's metrics ONLY — the
    /// two are deliberately one and the same on the wire, see
    /// [`Self::wire_error`].
    ChainHashDenied,
    /// The origin-only policy (#1759, `cache.relay_foreign_namespaces = false`)
    /// declined a hash this node's own backend does not hold, by a live read or
    /// by the root's shard listing. Ships
    /// [`StreamError::Declined`] (see [`Self::wire_error`]): this node will not
    /// relay the hash during this fetch, and another node may (ADR 002
    /// §Retrieval by namespace).
    ForeignNamespaceDeclined,
    /// The node holds the blob but no live, valid origin attestation for it,
    /// and cannot sign its own (ADR 022 § Origin Attestation): its origin
    /// stopped attesting the hash, lost its seat or came onto the origin
    /// deny-set, or this node is an unseated origin serving its own backend.
    /// Ships
    /// [`StreamError::Declined`] (see [`Self::wire_error`]): this node will not
    /// serve the hash until it holds a live attestation again.
    Unattested,
    /// The node has been unable to reach the chain for longer than
    /// `blockchain.chain_staleness_grace_sec` (ADR 011 § Serving while
    /// chain-stale), so its deny-set, pool-solvency, and signer-cap guards are
    /// all reading stale state. It refuses rather than sign a serve it can no
    /// longer vouch for. Collapses to `NotFound` on the wire (see
    /// [`Self::wire_error`]): the refusal is reputation-benign and the client
    /// should re-route to a peer whose chain reads are live, exactly as for a
    /// miss.
    ChainStale,
}

impl ServeRejectReason {
    /// The wire class a refusal for this reason signs to the client (ADR 005
    /// §Open-time refusal classes). The reason is the single source of truth;
    /// keeping the mapping on the type makes an inconsistent class/reason
    /// pairing unrepresentable at the call sites, and the finer split survives
    /// only in the per-reason metric (#876).
    ///
    /// The requester side of this mapping is `decdn_client::UpstreamRefused`,
    /// which recovers the class — and ONLY the class — from a refusal (#1144).
    /// A requester never ends a fetch on one node's refusal, and no class scores
    /// the node as degraded.
    const fn wire_error(self) -> StreamError {
        match self {
            // "No at the current funding". Spoken only to a proven requester: the
            // floor gate runs past the lane-ownership proof, the signer gates run
            // for a requester that holds a lane or presents a verified capability,
            // and a closing pool names its audience in `proven`. That requester
            // already reads the pool's `remaining` and its signer's
            // `{cap, expiry, spent}`, so the class leaks it nothing (ADR 003
            // §Pool solvency).
            Self::InsufficientDeposit
            | Self::SignerCapExhausted
            | Self::SignerUnregistered
            | Self::CapabilityExpired
            | Self::PoolClosing { proven: true } => StreamError::Unfunded,
            // "Not now": try other nodes, and this one may answer differently
            // later. One code for a miss, a load shed, a stale chain, an
            // unconfirmable pool, and every lane-existence refusal, so none of
            // them can be told apart off the wire.
            Self::CacheMiss
            | Self::UnknownLane
            | Self::OwnerMismatch
            | Self::PoolUnconfirmed
            | Self::PoolClosing { proven: false }
            | Self::LoadShedHit
            | Self::LoadShedMiss
            | Self::ChainStale => StreamError::NotFound,
            // "This node will not serve this hash during this fetch". The
            // requester drops this node for the hash and asks no further. One
            // code for all of them means a client cannot tell a local denylist
            // from a governance entry or a withdrawn blob, so it cannot map an
            // operator's private legal exposure (ADR 011 §StreamRequest Response).
            Self::Withdrawn
            | Self::UnacceptedPool
            | Self::InternalError
            | Self::RangeNotSatisfiable
            | Self::BlobTooLarge
            | Self::HashDenied
            | Self::RegionDenied
            | Self::ChainHashDenied
            | Self::ForeignNamespaceDeclined
            | Self::Unattested => StreamError::Declined,
        }
    }
}

/// The serve-miss exit that refused a request. It names the cause in the
/// refusal's log line only: the wire answer depends on the refusal's reason,
/// never on its path ([`ServeRejectReason::wire_error`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MissPath {
    /// This node runs no network miss path: no pull-through is wired.
    NoPullThrough,
    /// The requester is a participating operator, so this node runs no network miss
    /// path for it (ADR 005 § Discovery opens).
    ParticipatingRequester,
    /// The pull leg opened, but its ranked candidates do not cover part of the
    /// range this node does not hold (#2195).
    CoverageGate(CoverageShortfall),
    /// The pull leg open ended without a target, for the reason the
    /// [`PullMiss`](crate::node_origin::PullMiss) names: no reachable provider
    /// or every candidate declined (`clean_miss`), every candidate quoted above
    /// the buy ceiling (`below_margin`), a fault in this node (`local_fault`),
    /// this node's own wallet unable to fund a pool (`funding_needed`), or every
    /// candidate refusing this node's funding with no recovery step left
    /// (`unfunded`). It carries the walk's
    /// [`PullLegTrail`](crate::node_origin::PullLegTrail), which the refusal's
    /// log line records (#2366).
    PullLegMiss(crate::node_origin::PullLegMiss),
    /// The pull leg open ran past its deadline: the configured pull-through
    /// timeout, or [`WINDOW_PULL_FALLBACK_DEADLINE`] when none is set.
    PullLegTimeout,
    /// The pull leg opened, but no proof of the blob size is at hand: the
    /// upstream's proof could not be kept, or the live fill this request
    /// coalesces onto kept none. The response would state a size it cannot
    /// prove (ADR 005 § Bounded byte ranges).
    UnprovenSize,
}

impl MissPath {
    /// Whether the exit runs no network miss path, so any remote peer reaches
    /// it at will with a free discovery open, and its log line is throttled.
    const fn is_peer_reachable(self) -> bool {
        matches!(self, Self::NoPullThrough | Self::ParticipatingRequester)
    }

    /// The `path` value the refusal's log line records.
    const fn as_str(self) -> &'static str {
        match self {
            Self::NoPullThrough => "no_pull_through",
            Self::ParticipatingRequester => "participating_requester",
            Self::UnprovenSize => "unproven_size",
            Self::CoverageGate(_) => "coverage_gate",
            Self::PullLegMiss(_) => "pull_leg_miss",
            Self::PullLegTimeout => "pull_leg_timeout",
        }
    }
}

/// Why the coverage gate refused: the part of the pull range no ranked
/// candidate covers (#2195).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CoverageShortfall {
    /// Start of the range the pull would fetch. It differs from the request's
    /// start when this serve attaches to a live fill for the front of it.
    pull_offset: u64,
    /// Length of the range the pull would fetch.
    pull_len: u64,
    /// How many ranked candidates the pull leg holds.
    candidates: usize,
    /// The first 1 KiB chunk no candidate covers.
    first_uncovered_chunk: Option<u64>,
}

/// A terminal serve-miss refusal: the reject reason and the exit that
/// refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MissRefusal {
    /// The reason the refusal carries: `CacheMiss`, or `InternalError` when a
    /// tier this request attempted hit a hard fault.
    reason: ServeRejectReason,
    /// The exit that refused.
    path: MissPath,
}

impl MissRefusal {
    /// The refusal `path` sends, given whether any tier attempted for this
    /// request hit a hard fault (#1129). A fault seen on an earlier tier is
    /// kept rather than overwritten by a later clean miss: `InternalError`
    /// (wire `Declined`) says this node is degraded, where `CacheMiss` (wire
    /// `NotFound`) would say it is merely empty, and the per-reason metric is
    /// the only server-side place the true cause shows.
    const fn new(fault_seen: bool, path: MissPath) -> Self {
        Self {
            reason: if fault_seen {
                ServeRejectReason::InternalError
            } else {
                ServeRejectReason::CacheMiss
            },
            path,
        }
    }
}

/// Construction bundle for [`ClientHandler`] — the 16 required runtime deps plus
/// every optional wiring hook, so a handler's full configuration is one literal
/// at its call site instead of a `new()` call followed by a setter chain.
///
/// Build it with [`ClientHandlerDeps::new`] (required fields only; every optional
/// defaults to `None`), set the `Some` optionals the deployment enables, then
/// pass it to [`ClientHandler::new`]. Each optional field's runtime semantics are
/// documented on the matching [`ClientHandler`] field.
pub struct ClientHandlerDeps {
    /// This node's iroh identity. Carried for diagnostics — the handler does
    /// not put it on the wire; `StreamResponseBody` has no node-id field.
    pub node_id: PublicKey,
    /// Shared metrics registry the serve path records into.
    pub metrics: Arc<Metrics>,
    /// Connection concurrency gate, applied before any work is done.
    pub limiter: Arc<ConnectionLimiter>,
    /// Overload-protection gate: sheds new serves under resource pressure.
    pub shed: Arc<crate::load_shed::LoadShedController>,
    /// Blob store the serve path reads from, and the pull-through target on a
    /// miss.
    pub cache: CacheEngine,
    /// The operator's Ethereum key. Signs the `operator_sig` on each
    /// `StreamResponse`; every other use reads it only for its address.
    /// Client bindings are verified here, never signed.
    pub eth_signer: Arc<PrivateKeySigner>,
    /// `OperatorRegistry` EIP-712 domain for the `StreamResponse` `operator_sig`.
    pub stream_domain: Eip712Domain,
    /// EIP-712 domain for lane bindings.
    pub bind_domain: Eip712Domain,
    /// The payment pools this node accepts, in configuration order, each with
    /// its own store, pool view, redeem hint and operator share. A request on
    /// any other pool is refused `Declined` with these pools listed (the first
    /// `decdn_protocol::MAX_PAYMENT_POOLS`).
    pub pools: Vec<PoolRoute>,
    /// Per-request rate limiter (`[serve.rate_limit]`, ADR 005 §Request rate
    /// limiting), checked once per stream before its request is read. `None`
    /// (tests) admits every stream the stream cap admits.
    pub request_limiter: Option<Arc<crate::handlers::serve_rate_limit::ServeRateLimiter>>,
    /// Refundable minimum-remaining-deposit floor `M` (token base units). The
    /// seller refuses to serve a lane's pool once its on-chain remaining
    /// (`getPool.deposit − getPool.totalRedeemed`) minus this floor can no
    /// longer price one chunk. Threaded from config by E4/F; here
    /// it is a plain field the floor-M guard reads.
    pub pool_min_remaining_deposit: U256,
    /// The served per-MB price, fixed at startup. Reprice by restarting the
    /// daemon (see `runtime::reload::warn_restart_required_sections`).
    pub rate_per_mb: u64,
    /// Peers this node quotes zero (`payment.free_peers`,
    /// ADR 005 § Quote rules). A hot reload swaps the set in place, and each request reads
    /// it once. Empty quotes `rate_per_mb` to every peer.
    pub free_peers: FreePeers,
    /// Cap on concurrently served streams within one connection — the
    /// semaphore is built per accepted connection, not per node.
    pub max_concurrent_streams: usize,
    /// Liveness of the node's chain reads (ADR 011 § Serving while chain-stale).
    /// `Some` only when the blacklist watcher is wired; the admit path refuses a
    /// serve once this reads stale. `None` (dev/test, no chain) disables the
    /// gate — the same fail-open shape as an unwired [`PoolRoute::pool_view`].
    pub chain_freshness: Option<crate::chain_freshness::ChainFreshness>,
    /// The origin attestations this node holds (ADR 022 § Origin
    /// Attestation). The node serves a hash only while it holds a live one,
    /// and an `ok: true` response forwards it in
    /// `StreamResponseExt.origin_attestation`, so a pulling relay can serve
    /// and advertise what it pulls. `None` (tests without a DHT) disables the
    /// gate and forwards none.
    pub attestations: Option<Arc<crate::attestations::Attestations>>,
    // Optional wiring — `None` unless the deployment enables the feature.
    /// Deadline for the node-to-node cache-miss pull leg's open, so a slow
    /// upstream cannot pin the answer. `None` uses
    /// `WINDOW_PULL_FALLBACK_DEADLINE`.
    pub pull_through: Option<Duration>,
    /// The credit-paced node-to-node pull leg, which draws upstream only what
    /// the downstream stream has paid for. `None` runs no network miss path:
    /// a miss answers `NotFound`.
    pub pull_through_origin: Option<Arc<NodeOrigin>>,
    /// Target wire-frame size in bytes for the serve path (ADR 005
    /// §`cdn/client/v1`). Node-local policy, never negotiated: the payer accepts
    /// any non-empty frame, and neither payment nor bao verification is defined
    /// over frame boundaries. Defaults to `DEFAULT_FRAME_TARGET_BYTES` (1 MiB);
    /// the runtime sets it from `payment.frame_target_bytes`. The serve loop
    /// clamps each request to the stream's credit, so this is a ceiling on frame
    /// size rather than an exact size.
    pub frame_target_bytes: u64,
    /// Application-layer idle-close ceiling for a whole connection (ADR 005
    /// §Connection lifetime). `None` — the production path — reads as
    /// `APP_IDLE_TIMEOUT` (30s); tests set a shorter one.
    pub idle_timeout: Option<Duration>,
    /// Wall-clock cadence for the mid-stream pool-solvency re-check (ADR 003
    /// §Pool solvency). `None` (the default and production path) reads as
    /// [`crate::pool_view::POOL_RECHECK_INTERVAL`]; a shorter value is set at
    /// construction only by tests, so a drain case need not wait a real interval.
    pub pool_recheck_interval: Option<Duration>,
    /// ADR 041 serve-credit boundary in front of the per-source warming
    /// allowance — the ledger the buy loop
    /// ([`crate::node_origin::NodeOriginConfig`]) debits and eviction forgets. On
    /// each clean serve the handler enqueues the realized operator margin for the
    /// source that speculatively warmed the blob (a no-op for an untagged /
    /// non-speculative hash), so the stream task never waits on the ledger lock.
    /// Defaults to the inert [`crate::warming_allowance::NoopWarmingCreditSink`];
    /// the runtime overwrites it with the channel sink from
    /// [`crate::warming_allowance::spawn_warming_creditor`], and a handler left
    /// with the default simply applies no warming credit.
    pub warming_credit: Arc<dyn crate::warming_allowance::WarmingCreditSink>,
    /// Origin-only policy (#1759). When `false`, `serve_stream` declines any
    /// hash its own backend does not hold — including a cache HIT for a
    /// foreign hash — before any discovery, lane accounting, or spend. `true`
    /// (the default) serves and relays foreign hashes as well.
    pub relay_foreign_namespaces: bool,
    /// Coarse wall clock for the two reads the voucher-accept path takes under
    /// the per-lane lock — the capability-expiry gate and the `last_voucher_at`
    /// stamp (issue #1792 item 4). `None` (the default and every test) means the
    /// handler builds its own unrefreshed clock, which reads the live wall clock
    /// on every call. The runtime sets `Some` with a refresher running, so each
    /// of those two reads becomes a relaxed atomic load instead of a
    /// `SystemTime::now()` syscall in the critical section.
    pub coarse_clock: Option<Arc<crate::coarse_clock::CoarseClock>>,
    /// The redeemer's self-tick interval in seconds
    /// (`blockchain.redeem_interval_secs`). The voucher-accept path stops
    /// accepting vouchers this interval plus the redeemer's landing slack before
    /// a capability expires ([`decdn_common::config::capability_expiry_margin_secs`],
    /// ADR 003 §Revocation). Defaults to the config default.
    pub redeem_interval_secs: u64,
}

impl std::fmt::Debug for ClientHandlerDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientHandlerDeps")
            .field("node_id", &self.node_id)
            .field("max_concurrent_streams", &self.max_concurrent_streams)
            .finish_non_exhaustive()
    }
}

impl ClientHandlerDeps {
    /// The required runtime deps; every optional wiring hook defaults to `None`.
    #[allow(clippy::too_many_arguments)] // required runtime state; optionals set on the returned value.
    pub fn new(
        node_id: PublicKey,
        metrics: Arc<Metrics>,
        limiter: Arc<ConnectionLimiter>,
        cache: CacheEngine,
        eth_signer: Arc<PrivateKeySigner>,
        stream_domain: Eip712Domain,
        bind_domain: Eip712Domain,
        pool: PoolRoute,
        rate_per_mb: u64,
        max_concurrent_streams: usize,
        pool_min_remaining_deposit: U256,
        shed: Arc<crate::load_shed::LoadShedController>,
    ) -> Self {
        Self {
            node_id,
            metrics,
            limiter,
            shed,
            cache,
            eth_signer,
            stream_domain,
            bind_domain,
            pools: vec![pool],
            request_limiter: None,
            pool_min_remaining_deposit,
            rate_per_mb,
            free_peers: FreePeers::default(),
            max_concurrent_streams,
            chain_freshness: None,
            attestations: None,
            pull_through: None,
            pull_through_origin: None,
            frame_target_bytes: decdn_common::config::DEFAULT_FRAME_TARGET_BYTES,
            idle_timeout: None,
            pool_recheck_interval: None,
            warming_credit: Arc::new(crate::warming_allowance::NoopWarmingCreditSink),
            relay_foreign_namespaces: decdn_common::config::DEFAULT_RELAY_FOREIGN_NAMESPACES,
            coarse_clock: None,
            redeem_interval_secs: decdn_common::config::DEFAULT_REDEEM_INTERVAL_SECS,
        }
    }
}

/// Capacity of the capability-verification cache (#1789 item 2). Bounded so a
/// flood of distinct capability sends cannot grow it without limit; `ecrecover`
/// is expensive enough that a 1024-entry cache still pays for itself across a
/// client that re-sends the same capability on every request.
///
/// The bound is on memory, not on attacker CPU: a flood of distinct garbage
/// signatures thrashes the entries and still pays one `ecrecover` per miss, so
/// the cache is a hit-path saving rather than an admission control.
const CAPABILITY_VERIFY_CACHE_CAPACITY: usize = 1024;

/// Cached outcome of a capability owner recovery: the recovered owner, or
/// `Invalid` for a signature that does not recover (high-`s`, bad recovery
/// id). Both are deterministic per `(digest, signature)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CapabilityVerifyOutcome {
    /// `ecrecover` succeeded and recovered this owner.
    Owner(Address),
    /// The signature is malformed and recovers nothing (deterministic).
    Invalid,
}

/// Bounded LRU cache of capability owner-recovery outcomes, keyed by the full
/// signed material `(EIP-712 signing hash, signature bytes)`.
///
/// Ownership verification in [`ClientHandler::verify_capability`] runs
/// `ecrecover` on every capability-carrying request; `ecrecover` is a pure
/// function of `(digest, signature)`, so the same signed material always
/// recovers the same owner and the result can be cached deterministically.
/// Entry is only ever made for the canonical 65-byte EOA signature shape the
/// intake path already accepts; an `Invalid` value means "this signature is
/// malformed" — also deterministic, also cached, so a repeated malformed
/// capability is not re-recovered either.
///
/// Holds no I/O, and a hit is one hash lookup under one short lock, so the
/// cache never lengthens the open path it exists to shorten. It carries no TTL — unlike the TTL-anchored `dht::negative_cache`, an entry
/// lives until the capacity evicts it. That is safe because the value is the
/// recovered ADDRESS, not a verdict: [`ClientHandler::verify_capability`]
/// re-compares it against the live pool owner on every call, so an on-chain
/// owner transfer takes effect immediately.
#[derive(Debug)]
struct CapabilityVerifyCache {
    /// `(signing_hash, signature bytes)` → recovered outcome and the tick at
    /// which it was last used. Recency lives in the value rather than in the
    /// map's order, so a hit is one hash lookup and a field write — no
    /// reordering, no memmove.
    entries: HashMap<(B256, [u8; 65]), (CapabilityVerifyOutcome, u64)>,
    /// Monotonic use counter. Only the ORDER of these values matters, and
    /// `u64` at one tick per capability verification does not wrap.
    tick: u64,
    cap: usize,
}

impl Default for CapabilityVerifyCache {
    fn default() -> Self {
        Self::with_capacity(CAPABILITY_VERIFY_CACHE_CAPACITY)
    }
}

impl CapabilityVerifyCache {
    fn with_capacity(cap: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(cap),
            tick: 0,
            cap: cap.max(1),
        }
    }

    /// The cached recovery outcome for `(signing_hash, signature)`, or `None`
    /// on a miss. A hit re-stamps the entry as most-recently-used.
    fn get(&mut self, signing_hash: B256, signature: [u8; 65]) -> Option<CapabilityVerifyOutcome> {
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let (outcome, last_used) = self.entries.get_mut(&(signing_hash, signature))?;
        *last_used = tick;
        Some(*outcome)
    }

    /// Record `outcome` for `(signing_hash, signature)`, evicting the
    /// least-recently-used entry when full.
    ///
    /// The eviction scan is linear in `cap`, but it runs only on an insert that
    /// would overflow — i.e. on a path that has just paid an `ecrecover`, which
    /// costs orders of magnitude more than a 1024-entry scan. The hit path,
    /// which is the one this cache exists to shorten, stays O(1).
    fn insert(
        &mut self,
        signing_hash: B256,
        signature: [u8; 65],
        outcome: CapabilityVerifyOutcome,
    ) {
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let key = (signing_hash, signature);
        if self.entries.insert(key, (outcome, tick)).is_some() {
            return;
        }
        while self.entries.len() > self.cap {
            let Some(least_recent) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, last_used))| *last_used)
                .map(|(k, _)| *k)
            else {
                break;
            };
            self.entries.remove(&least_recent);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// `cdn/client/v1` paid-delivery handler.
pub struct ClientHandler {
    node_id: PublicKey,
    metrics: Arc<Metrics>,
    limiter: Arc<ConnectionLimiter>,
    /// Overload-protection gate: sheds new serves under resource pressure.
    shed: Arc<crate::load_shed::LoadShedController>,
    cache: CacheEngine,
    eth_signer: Arc<PrivateKeySigner>,
    /// `OperatorRegistry` EIP-712 domain for `StreamResponse.operator_sig`.
    stream_domain: Eip712Domain,
    /// Held origin attestations, forwarded on `ok: true` responses.
    attestations: Option<Arc<crate::attestations::Attestations>>,
    /// `OperatorRegistry` EIP-712 domain for ephemeral `BindNodeId` verification.
    bind_domain: Eip712Domain,
    /// The pools this node accepts, in configuration order (see
    /// [`ClientHandlerDeps::pools`]). Fixed at construction.
    pools: Vec<PoolRoute>,
    /// Refundable minimum-remaining-deposit floor `M` for the floor-M serving
    /// guard (see [`ClientHandlerDeps::pool_min_remaining_deposit`]).
    pool_min_remaining_deposit: U256,
    /// See [`ClientHandlerDeps::request_limiter`].
    request_limiter: Option<Arc<crate::handlers::serve_rate_limit::ServeRateLimiter>>,
    /// Liveness of the node's chain reads (ADR 011 § Serving while chain-stale).
    /// `Some` only when the blacklist watcher is wired; the admit path refuses
    /// once it reads stale. `None` (tests) disables the gate.
    chain_freshness: Option<crate::chain_freshness::ChainFreshness>,
    /// Per-lane state of every pool, hydrated from each pool's store at
    /// construction. The sharded map
    /// resolves independent lanes concurrently — a lookup keyed by [`LaneId`]
    /// is a point read that only locks that key's shard; each inner mutex
    /// serializes voucher application for one lane across its concurrent streams
    /// (ADR 003 §concurrent streams). No call site holds a map entry across an
    /// `.await`, so lane lookup never blocks an unrelated lane's admission.
    lanes: Arc<DashMap<LaneId, Arc<Mutex<LaneDeliveryState>>>>,
    /// Live-lane count backing `decdn_lanes_open` (#1789 item 3): `fetch_add`
    /// on a real insert, `fetch_sub` on a real remove, seeded once at
    /// construction from the hydrated map. Holding the count in an atomic keeps
    /// the gauge off an ordered walk of the (possibly large) lane map on the
    /// registration path.
    lane_count: AtomicUsize,
    /// Test-only: a lane [`ClientHandler::register_lane_after_next_resolution`]
    /// armed, registered right after the next request resolves its lane.
    #[cfg(any(test, feature = "test-support"))]
    lane_after_resolution: std::sync::Mutex<Option<(Deployment, LaneState)>>,
    /// Serializes the read-and-publish half of [`Self::tune_lane_gauge`], so
    /// two concurrent lane-lifecycle calls cannot publish `decdn_lanes_open`
    /// out of order. The atomic alone fixes the count, not the publication:
    /// without this the slower task's `set_lanes_open` overwrites a
    /// fresher lane count with its own staler one, and the gauge stays wrong
    /// until the next lifecycle event. Held across one atomic RMW and one gauge
    /// store, never across an `.await` or a map walk.
    lane_gauge_publish: std::sync::Mutex<()>,
    /// Bounded cache of capability owner-recovery outcomes keyed by the full
    /// signed material (#1789 item 2), so a client that re-sends the same
    /// capability on every request skips the per-request `ecrecover` in
    /// [`ClientHandler::verify_capability`].
    capability_verify_cache: std::sync::Mutex<CapabilityVerifyCache>,
    /// Deadline for the node-to-node pull leg's open (#831), set at
    /// construction via [`ClientHandlerDeps`], so a slow upstream can't pin the
    /// answer. `None` uses `WINDOW_PULL_FALLBACK_DEADLINE`.
    pull_through: Option<Duration>,
    /// Window-paced node→node pull-through provider (#856), set at construction
    /// via [`ClientHandlerDeps`]. When `Some`, a cache miss from a requester that
    /// is not a participating operator looks upstream before it answers, and after the
    /// stream's first credit fuses a progressive upstream pull with downstream delivery,
    /// forwarding each chunk to the paying client and teeing it into the cache,
    /// so per-request upstream spend is bounded to the credit the downstream
    /// stream holds. Admission proves lane authority before any upstream
    /// spend: a client without authority over a lane cannot make this node
    /// front upstream egress. `None` answers every miss `NotFound`.
    pull_through_origin: Option<Arc<NodeOrigin>>,
    /// Target wire-frame size in bytes, set at construction via
    /// [`ClientHandlerDeps`]. Read through [`Self::frame_target`], which clamps it
    /// to the stream's credit.
    frame_target_bytes: u64,
    /// Served per-MB price, fixed at startup (see
    /// [`ClientHandlerDeps::rate_per_mb`]).
    rate_per_mb: u64,
    /// Peers quoted zero ([`ClientHandlerDeps::free_peers`]).
    free_peers: FreePeers,
    max_concurrent_streams: usize,
    /// Throttle for the insufficient-deposit refusal `warn!` (#1520). Unkeyed:
    /// the aggregate answers the triage question — "one client ran dry" versus
    /// "I am refusing everyone" — and the per-lane detail lives in the
    /// `debug!` beside it and in the counter.
    deposit_refusal_warn: WarnThrottle,
    /// Throttle for the `warn!` on a client binding whose signature is invalid
    /// or recovers a different address. A remote peer triggers it at will. The
    /// two causes share one window on purpose: both are the same client fault
    /// with the same remedy (the client signs its binding wrongly), and each
    /// event also counts into `decdn_serve_stream_rejected_bad_binding_total`.
    binding_warn: WarnThrottle,
    /// Throttle for the `warn!` on a stream request whose `timestamp_us` is
    /// beyond the clock-skew bound (`crate::handlers::timestamp_skew`). Its own
    /// window: the remedy is a clock fix (the requester's, or this node's when
    /// every request refuses), and a remote peer triggers it at will. Each
    /// event also counts into
    /// `decdn_serve_stream_rejected_timestamp_skew_total`.
    timestamp_skew_warn: WarnThrottle,
    /// Throttle for the `warn!` on a stream request that carries no verified
    /// binding. A remote peer triggers it at will.
    unbound_request_warn: WarnThrottle,
    /// Throttle for the `warn!` on a stream request that names no known lane. A
    /// remote peer triggers it at will.
    unknown_lane_warn: WarnThrottle,
    /// Throttle for the `warn!` on a capability whose owner signature recovers
    /// a key that is neither the pool owner nor a confirmed issuer of the pool.
    /// A remote peer triggers it at will.
    /// Each event also counts on the `wrong_owner` reason of
    /// `decdn_capability_intake_dropped_total`.
    wrong_owner_warn: WarnThrottle,
    /// Throttle for the serve-miss refusal line on a miss this node runs no
    /// network miss path for ([`MissPath::NoPullThrough`],
    /// [`MissPath::ParticipatingRequester`]). A remote
    /// peer triggers it at will, with a free discovery open.
    no_miss_path_log: WarnThrottle,
    /// Throttle for the `warn!` on a mid-stream pool re-check that reads the
    /// pool view while [`Self::chain_freshness`] is stale: the node cannot reach
    /// the chain, so the projection may be frozen. Each event also counts into
    /// `decdn_serve_pool_recheck_stale_total`.
    pool_recheck_stale_warn: WarnThrottle,
    /// Application-layer idle-close ceiling (ADR 005 §Connection lifetime).
    /// `None` (the default and production path) reads as [`APP_IDLE_TIMEOUT`]
    /// (30s); a shorter value is set at construction via [`ClientHandlerDeps`]
    /// only by tests, so an idle-close case need not wait a real 30s.
    idle_timeout: Option<Duration>,
    /// Wall-clock cadence for the mid-stream pool-solvency re-check (ADR 003
    /// §Pool solvency), read through [`Self::pool_recheck_interval`]. `None` (the
    /// default and production path) reads as
    /// [`crate::pool_view::POOL_RECHECK_INTERVAL`]; a shorter value is set at
    /// construction via [`ClientHandlerDeps`] only by tests.
    pool_recheck_interval: Option<Duration>,
    /// ADR 041 serve-credit sink in front of the per-source warming allowance the
    /// buy loop and eviction share. Enqueues the realized operator margin on each
    /// clean serve (a no-op for an untagged hash) without taking the ledger lock.
    warming_credit: Arc<dyn crate::warming_allowance::WarmingCreditSink>,
    /// Origin-only policy (#1759), set at construction via
    /// [`ClientHandlerDeps::relay_foreign_namespaces`]. Read by the gate at the
    /// top of `serve_stream`.
    relay_foreign_namespaces: bool,
    /// Coarse wall clock for the voucher-accept path's two under-lock reads —
    /// the capability-expiry gate and the `last_voucher_at` stamp (issue #1792
    /// item 4). The runtime supplies one with a background refresher; a handler
    /// built without one (tests) gets a fresh [`CoarseClock`](crate::coarse_clock::CoarseClock)
    /// that reads the live wall clock on every call, so behavior is unchanged
    /// there.
    coarse_clock: Arc<crate::coarse_clock::CoarseClock>,
    /// How long before a capability's expiry the voucher-accept path stops
    /// accepting vouchers, in seconds: one redeem interval plus the redeemer's
    /// landing slack ([`decdn_common::config::capability_expiry_margin_secs`]).
    capability_expiry_margin_secs: u64,
}

impl std::fmt::Debug for ClientHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientHandler")
            .field("node_id", &self.node_id)
            .field("max_concurrent_streams", &self.max_concurrent_streams)
            .finish_non_exhaustive()
    }
}

impl ClientHandler {
    /// The ALPN this handler answers on: `cdn/client/v1`, the single paid
    /// delivery protocol for both client-to-node and node-to-node transfers.
    pub const ALPN: &'static [u8] = ALPN_CLIENT;

    /// Construct the handler from [`ClientHandlerDeps`], hydrating per-lane
    /// state from each pool's store.
    ///
    /// All optional runtime wiring (settlement redeem hints, pull-through
    /// deadlines, the window/leech providers, …) is supplied on `deps` as
    /// `Some`/`None` at construction — there is no post-construction attach step,
    /// so a handler's full wiring is one reviewable literal at its call site.
    ///
    /// # Errors
    ///
    /// Propagates a [`decdn_incentive::StoreError`] if the persisted lane
    /// state cannot be loaded — the node must not serve paid delivery without
    /// knowing prior voucher state (the #527 replay guard). Errors on a
    /// deployment listed twice in [`ClientHandlerDeps::pools`].
    pub fn new(deps: ClientHandlerDeps) -> anyhow::Result<Self> {
        let map: DashMap<LaneId, Arc<Mutex<LaneDeliveryState>>> = DashMap::new();
        let mut seen = std::collections::HashSet::new();
        for pool in &deps.pools {
            anyhow::ensure!(
                seen.insert(pool.deployment),
                "payment pool {} is configured twice",
                pool.deployment.pool_account()
            );
            for state in pool.store.load_all()? {
                map.insert(
                    LaneId {
                        deployment: pool.deployment,
                        key: state.key(),
                    },
                    Arc::new(Mutex::new(LaneDeliveryState::hydrated(state, 0))),
                );
            }
        }
        // Seed the atomic lane counter once at hydrate; `register_lane`,
        // `forget_lane` and `forget_lane_if` tune it from then on (#1789 item 3). The pool deposit
        // behind these lanes is published separately, by the redeemer tick that
        // can actually see it (#2072).
        let open_lanes = map.len();
        let lane_count = AtomicUsize::new(open_lanes);
        deps.metrics.set_lanes_open(open_lanes);
        Ok(Self {
            node_id: deps.node_id,
            metrics: deps.metrics,
            limiter: deps.limiter,
            shed: deps.shed,
            cache: deps.cache,
            eth_signer: deps.eth_signer,
            stream_domain: deps.stream_domain,
            bind_domain: deps.bind_domain,
            pools: deps.pools,
            pool_min_remaining_deposit: deps.pool_min_remaining_deposit,
            request_limiter: deps.request_limiter,
            chain_freshness: deps.chain_freshness,
            attestations: deps.attestations,
            lanes: Arc::new(map),
            lane_count,
            #[cfg(any(test, feature = "test-support"))]
            lane_after_resolution: std::sync::Mutex::new(None),
            lane_gauge_publish: std::sync::Mutex::new(()),
            capability_verify_cache: std::sync::Mutex::new(CapabilityVerifyCache::default()),
            pull_through: deps.pull_through,
            pull_through_origin: deps.pull_through_origin,
            frame_target_bytes: deps.frame_target_bytes,
            rate_per_mb: deps.rate_per_mb,
            free_peers: deps.free_peers,
            max_concurrent_streams: deps.max_concurrent_streams,
            deposit_refusal_warn: WarnThrottle::new(Self::DEPOSIT_REFUSAL_WARN_INTERVAL),
            binding_warn: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            timestamp_skew_warn: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            unbound_request_warn: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            unknown_lane_warn: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            wrong_owner_warn: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            no_miss_path_log: WarnThrottle::new(Self::PEER_FAULT_WARN_INTERVAL),
            pool_recheck_stale_warn: WarnThrottle::new(Self::POOL_RECHECK_STALE_WARN_INTERVAL),
            idle_timeout: deps.idle_timeout,
            pool_recheck_interval: deps.pool_recheck_interval,
            warming_credit: deps.warming_credit,
            relay_foreign_namespaces: deps.relay_foreign_namespaces,
            // A handler with no clock wired (tests) reads the live wall clock on
            // every call.
            coarse_clock: deps
                .coarse_clock
                .unwrap_or_else(|| Arc::new(crate::coarse_clock::CoarseClock::new())),
            capability_expiry_margin_secs: decdn_common::config::capability_expiry_margin_secs(
                deps.redeem_interval_secs,
            ),
        })
    }

    /// ADR 041 serve credit: return the realized operator margin to the source that
    /// speculatively warmed `hash`, for a clean serve of `served_bytes`. The credit
    /// is `(operator_bps / 10_000) · P_sell · MB(served_bytes)`, matching the
    /// buy-loop debit's units. A no-op for an untagged hash (own-namespace or
    /// non-speculative), so calling it unconditionally on every serve is correct.
    ///
    /// The arithmetic runs here and the ledger update is handed to the wired
    /// [`crate::warming_allowance::WarmingCreditSink`], so this — the stream
    /// task's last act on a clean completion — costs whatever that sink costs.
    /// The runtime's channel sink is one tag-map shard read and one bounded
    /// `try_send`, and never waits on the bucket lock the buy loop takes, which
    /// is what the sink contract requires of anything on this path. The
    /// operator share is that of the pool the serve was paid on.
    /// The rate this node quotes `peer`: zero for a peer in
    /// `payment.free_peers`, `rate_per_mb` for every other peer (ADR 005 §
    /// Quote rules). The public rate is never zero, so a zero quote marks a
    /// free stream.
    pub(super) fn quote_for(&self, peer: &PublicKey) -> u64 {
        if self.free_peers.load().contains(peer) {
            0
        } else {
            self.rate_per_mb
        }
    }

    fn credit_warming_serve(&self, deployment: Deployment, hash: Hash, served_bytes: u64) {
        let operator_bps = self
            .pool_route(deployment)
            .map_or(0, |route| route.operator_shares.bps());
        let sell_rate = self.rate_per_mb;
        let margin_per_mb = sell_rate
            .saturating_mul(u64::from(operator_bps))
            .saturating_div(10_000);
        let mb = served_bytes.div_ceil(decdn_protocol::MB_BYTES);
        self.warming_credit
            .credit(hash, mb.saturating_mul(margin_per_mb));
    }

    /// The wall-clock cadence for the mid-stream pool-solvency re-check (ADR 003
    /// §Pool solvency): the configured test override, else
    /// [`crate::pool_view::POOL_RECHECK_INTERVAL`].
    pub(super) fn pool_recheck_interval(&self) -> Duration {
        self.pool_recheck_interval
            .unwrap_or(crate::pool_view::POOL_RECHECK_INTERVAL)
    }

    /// The route of `deployment`, or `None` when this node does not accept
    /// that pool.
    pub(super) fn pool_route(&self, deployment: Deployment) -> Option<&PoolRoute> {
        self.pools
            .iter()
            .find(|route| route.deployment == deployment)
    }

    /// The pool view of `deployment`, or `None` when the node does not accept
    /// that pool or wired no view for it.
    pub(super) fn pool_view(
        &self,
        deployment: Deployment,
    ) -> Option<&Arc<dyn crate::pool_view::PoolView>> {
        self.pool_route(deployment)?.pool_view.as_ref()
    }

    /// Whether any accepted pool has a pool view wired. Without one (dev/test)
    /// admission reads no chain state.
    pub(super) fn wires_pool_views(&self) -> bool {
        self.pools.iter().any(|route| route.pool_view.is_some())
    }

    /// The pools this node accepts as wire accounts, in configuration order.
    pub(super) fn accepted_pools(&self) -> Vec<decdn_protocol::PoolAccount> {
        self.pools
            .iter()
            .map(|route| route.deployment.pool_account())
            .collect()
    }

    /// The `payment_pools` hint every answer carries: the first
    /// [`decdn_protocol::MAX_PAYMENT_POOLS`] pools this node accepts
    /// ([`Self::accepted_pools`]), or `None` when it accepts none. The limit
    /// keeps the answer inside its frame; the config resolver refuses a node
    /// that accepts more.
    pub(super) fn payment_pools_hint(&self) -> Option<Vec<decdn_protocol::PoolAccount>> {
        let mut pools = self.accepted_pools();
        pools.truncate(decdn_protocol::MAX_PAYMENT_POOLS);
        (!pools.is_empty()).then_some(pools)
    }

    /// Count a pool re-check that reads the pool view while
    /// [`Self::chain_freshness`] reads stale, and log a throttled `warn!` naming
    /// the stream. [`Self::pool_recheck_stop`] calls it once it has a view.
    fn count_stale_pool_recheck(&self, lane_key: &LaneId, hash: &Hash) {
        if self
            .chain_freshness
            .as_ref()
            .is_some_and(crate::chain_freshness::ChainFreshness::is_stale)
        {
            self.metrics.serve_pool_recheck_stale();
            if let Some(suppressed) = self.pool_recheck_stale_warn.admit() {
                tracing::warn!(
                    pool_id = %lane_key.pool_id,
                    signer = %lane_key.signer,
                    %hash,
                    suppressed,
                    interval = ?self.pool_recheck_stale_warn.interval(),
                    "mid-stream pool-solvency re-check read a projection that may be frozen: \
                     the node has not reached the chain within its staleness grace window, so \
                     a pool drained or closed on-chain since then still passes and the stream continues"
                );
            }
        }
    }

    /// The mid-stream pool re-check (ADR 003 §Pool solvency): the stop a live
    /// stream on `lane_key`'s pool must take now, or `None` to keep serving. It
    /// runs at a voucher boundary at most once per [`Self::pool_recheck_interval`]
    /// and reads [`crate::pool_view::PoolView::cached_status`], which must not
    /// block: every view in the tree answers it from memory and never issues a
    /// `getPool` `eth_call`, so it cannot stall the serve loop when the RPC is
    /// slow.
    ///
    /// - No pool view wired (dev/test, no chain): `None`. There is nothing to
    ///   check, so the stream fails open.
    /// - The pool is not `Open`: [`ServeStop::PoolClosed`]. This is the
    ///   admission rule, held for the whole stream: a `Closing` pool takes no
    ///   top-up, so its owner is winding it down, and a pool the view no
    ///   longer holds closed under this stream (admission puts every admitted
    ///   stream's pool in the view, and the view drops it only once a refresh
    ///   read finds it closed or absent).
    /// - The pool's remaining deposit no longer sits above the refundable
    ///   floor `M` ([`Self::pool_funds_committed`]): [`ServeStop::PoolExhausted`].
    ///
    /// The lifecycle check runs first, because a closed pool's `remaining` pays
    /// nothing. The caller sends `PoolExhausted` on the wire for either stop: the
    /// client's recovery is the same funding step, and the stop keeps its own
    /// counter. The re-check logs a `warn!` for each stop, which names the
    /// stream. Each stream stops once, so the line needs no throttle. A
    /// `PoolReclaimed` that a reorg later drops leaves a live pool forgotten, so
    /// this stop can hit a pool that still pays; the client's next request
    /// re-resolves it with one `getPool` and re-seeds the projection, so the
    /// false stop heals itself within one request.
    ///
    /// With a view wired, a re-check that runs while [`Self::chain_freshness`]
    /// reads stale counts `decdn_serve_pool_recheck_stale_total` and logs a
    /// throttled `warn!` naming the stream. The node cannot reach the chain, so
    /// the projection may be frozen, and a drain or close that landed on-chain
    /// since does not show. The staleness itself ends nothing: the re-check
    /// still reads the projection, and its usual verdict on that data applies.
    async fn pool_recheck_stop(&self, lane_key: &LaneId, hash: &Hash) -> Option<ServeStop> {
        let view = self.pool_view(lane_key.deployment)?;
        self.count_stale_pool_recheck(lane_key, hash);
        let status = view.cached_status(lane_key.pool_id).await;
        let Some(status) = status.filter(|s| s.lifecycle == crate::pool_view::Lifecycle::Open)
        else {
            tracing::warn!(
                pool_id = %lane_key.pool_id, stopped_signer = %lane_key.signer, %hash,
                "mid-stream pool closed: this pool is Closing or closed, so the node stops serving it, as admission does. The owner opens a new pool"
            );
            return Some(ServeStop::PoolClosed);
        };
        if !self.pool_funds_committed(status.remaining) {
            // A paying in-flight download is being terminated, so make the stop
            // observable rather than silent.
            tracing::warn!(
                pool_id = %lane_key.pool_id, stopped_signer = %lane_key.signer, %hash,
                "mid-stream PoolExhausted: the pool's remaining deposit has reached the refundable floor M; owner should top up the deposit. This is the POOL level — stopped_signer names the terminated stream, not the cause"
            );
            return Some(ServeStop::PoolExhausted);
        }
        None
    }

    /// The signer's total on-chain `spent` across every provider in `pool_id`, read
    /// from what the pool view already holds (never a fresh `getAuthorization`),
    /// for the mid-stream signer cap-headroom re-check. `None` when no pool-view is wired
    /// (dev/test, no chain) or the view holds no projection — the re-check then skips
    /// and delivery continues. The signer re-check runs only after
    /// [`Self::pool_recheck_stop`] returns `None`, so with a view wired the view
    /// still holds the pool and this `spent` is not the `0` of a forgotten pool.
    /// See [`crate::pool_view::PoolView::signer_spent_cached`].
    pub(super) async fn signer_spent_cached(&self, pool: PoolKey, signer: Address) -> Option<u64> {
        self.pool_view(pool.0)?
            .signer_spent_cached(pool.1, signer)
            .await
    }

    /// Whether a live stream must stop because its voucher `signer` has drained its
    /// shared on-chain `cap` at other nodes since admission (ADR 003 §Pool solvency,
    /// mid-stream re-check). A signer's `cap` is shared across every provider, so a
    /// signer that spends it elsewhere leaves `held_cap − spent` unable to cover a
    /// serve floor here, and further vouchers redeem `min(desired, cap − spent) ≈ 0`
    /// — the node would eat the delivered bytes, unbounded for a large blob.
    ///
    /// `held_cap` is the `cap` the node already holds on the lane (the admit-time
    /// capability). `spent` is the admit-time `getAuthorization` read (#1958) plus
    /// what the projection has folded for the signer since, the same number the
    /// admit-time gate reads; with no registered read held it is the projection's
    /// fold alone. The floor is one chunk price, the SAME quantity the admit-time
    /// gate confirms (`ClientHandler::serve_stream`), so the mid-stream threshold
    /// matches admission.
    ///
    /// Error bounds: on a pool seeded from one `getPool`, a lane's first fold
    /// after the read counts its whole cumulative, including what the read's
    /// `spent` already holds, so `spent` can run high by up to the read's `spent`
    /// (about twice the true spend at worst). That stops a stream early, possibly
    /// well short of the cap, and never over-delivers; admission reads the same
    /// number, so it refuses the signer's next stream the same way. With no
    /// projection wired, `signer_spent_cached` returns `None` and the stop is
    /// skipped; with no registered read held (evicted from the bounded cache, or
    /// the signer was unregistered at admit) the fold alone can run low by the
    /// signer's spend before the pool was seeded, on lanes that have not redeemed
    /// since. The on-chain `redeemMany` `min(desired, cap − spent)` is the
    /// backstop; this re-check only BOUNDS over-delivery, it is not a correctness
    /// gate. The caller ends the stream as `Stopped { SignerCapExhausted }`, which
    /// the dispatch sink counts on the mid-stream metric.
    pub(super) async fn signer_cap_drained_midstream(
        &self,
        pool: PoolKey,
        signer: Address,
        held_cap: U256,
        rate_per_mb: u64,
    ) -> bool {
        let Some(spent) = self.signer_spent_cached(pool, signer).await else {
            return false;
        };
        let headroom = held_cap.saturating_sub(U256::from(spent));
        let floor_micro = decdn_incentive::min_payment(CHUNK_BYTES, rate_per_mb);
        headroom < floor_micro
    }

    /// Recover an owner-signed capability's EIP-712 signer (ADR 003
    /// §Capability delegation), short-circuiting on the capability-verification
    /// cache (#1789 item 2). The caller compares the result against the pool
    /// owner; recovery says who signed, not whether the grant is accepted.
    ///
    /// `ecrecover` is a pure function of `(digest, signature)`, so the
    /// recovered owner for a given signed material is deterministic and can be
    /// cached safely: [`Self::capability_verify_cache`] maps the full
    /// `(signing hash, signature bytes)` to the recovered owner, and a client
    /// that re-sends the same capability (the documented recovery path) hits
    /// the cache instead of paying a fresh `ecrecover` per request. A
    /// tampered signature is a different key, so it can never be served a
    /// stale cached owner. Caching the recovered ADDRESS rather than an
    /// accept/reject verdict is what keeps this sound across an on-chain owner
    /// transfer: the comparison is re-made against the live owner every call.
    fn recover_capability_owner(
        &self,
        grant: &SignedCapability,
        domain: &Eip712Domain,
    ) -> CapabilityVerifyOutcome {
        let signing_hash = grant.capability.signing_hash(domain);
        let signature = grant.signature.as_bytes();
        // The lock is held only for the cache lookup/insert — a hash lookup plus
        // an `IndexMap` shift. The expensive `recover_owner` (secp256k1
        // ecrecover) runs OUTSIDE the lock, so a burst of distinct
        // capabilities at session open does not serialize on the cache mutex
        // and block a Tokio worker for the crypto. Concurrent races on the
        // same key re-run the recovery and overwrite the entry — duplicate
        // work under races is acceptable for a deterministic result.
        let recovered = {
            let mut cache = self
                .capability_verify_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.get(signing_hash, signature)
        };
        if let Some(outcome) = recovered {
            return outcome;
        }
        let outcome = match grant.recover_owner(domain) {
            Ok(owner) => CapabilityVerifyOutcome::Owner(owner),
            Err(_) => CapabilityVerifyOutcome::Invalid,
        };
        self.capability_verify_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(signing_hash, signature, outcome);
        outcome
    }

    /// Verify a capability presented at session start (ADR 003 §Capability
    /// delegation) against the on-chain pool owner and its issuers, and return
    /// the lane it authorizes, or why the grant drops. The caller
    /// registers the lane ([`Self::register_grant`]) once the request passes its
    /// funding gates, so the voucher path serves it and the redeemer can
    /// land it with the lane's next redemption. `signer` is the
    /// request's bound Ethereum address; `deployment` is the routed pool
    /// deployment with [`StreamRequest::pool_id`]; `pool_owner` is
    /// `getPool.owner` from the cached pool-view. The capability verifies against
    /// that deployment's EIP-712 domain.
    ///
    /// The check is authoritative here, not deferred: the on-chain
    /// `PaymentPool.redeemMany` skips a capability signed by neither the owner
    /// nor an issuer, so a voucher would redeem only under terms already
    /// registered for the signer, or not at all. So a grant whose signature does
    /// not verify is DROPPED — never persisted, never lane-registered.
    ///
    /// Capability signatures are ECDSA only, as on-chain. The verification
    /// recovers the 65-byte signature via [`Self::recover_capability_owner`]
    /// (canonical-`s` ecrecover, matching the contract's verifiable set) and
    /// accepts it when the recovered key is `pool_owner` — the confirmed on-chain
    /// owner the admit path already resolved (the dispatcher calls this only past
    /// the refuse-on-unknown-pool gate) — or an issuer the pool view confirms
    /// ([`Self::is_issuer`]). A signature of any other length drops.
    ///
    /// Each drop logs and counts on one `reason` of
    /// `decdn_capability_intake_dropped_total`: to a client with no lane, a drop
    /// is an unknown-lane refusal, the same as an ordinary miss. On a held lane
    /// it refuses only an unregistered signer. A peer can present a
    /// wrong-owner grant at any rate, so that `warn!` line is throttled.
    // Linear decode → recover → compare sequence.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    async fn verify_capability(
        &self,
        deployment: Deployment,
        pool_id: B256,
        signer: Address,
        pool_owner: Address,
        capability: &decdn_protocol::client::WireCapability,
        priority: crate::pool_view::ReadPriority,
    ) -> Result<LaneState, CapabilityDrop> {
        use crate::metrics::CapabilityIntakeDropReason;
        let route = self
            .pool_route(deployment)
            .ok_or(CapabilityDrop::Unusable)?;
        let spending_cap = capability.spending_cap;
        let expiry = capability.expiry;
        // The on-chain `PaymentPool` reads an expiry of `0` as already expired
        // (`block.timestamp >= expiry`), so a `0`-expiry grant can never redeem.
        // Drop it: the node registers no lane, the request
        // refuses as an unknown lane, and the client must present a valid
        // capability.
        if expiry == 0 {
            tracing::debug!(%pool_id, %signer, "dropping capability: expiry 0 is never redeemable");
            self.metrics
                .capability_intake_dropped(CapabilityIntakeDropReason::ExpiryZero);
            return Err(CapabilityDrop::Unusable);
        }
        // Only the common EOA (65-byte) owner signature is recoverable off-chain;
        // a contract-wallet signature is dropped rather than persisted unverified.
        let Ok(sig_bytes) = <[u8; 65]>::try_from(capability.owner_signature.as_slice()) else {
            tracing::debug!(%pool_id, %signer, "dropping capability: owner signature is not a recoverable EOA signature");
            self.metrics
                .capability_intake_dropped(CapabilityIntakeDropReason::NotEoaSignature);
            return Err(CapabilityDrop::Unusable);
        };
        let Ok(signature) = alloy::primitives::Signature::from_raw(&sig_bytes) else {
            tracing::debug!(%pool_id, %signer, "dropping capability: malformed owner signature");
            self.metrics
                .capability_intake_dropped(CapabilityIntakeDropReason::MalformedSignature);
            return Err(CapabilityDrop::Unusable);
        };
        let grant = SignedCapability {
            capability: Capability {
                signer,
                spending_cap,
                pool_id,
                expiry,
            },
            signature,
        };
        // #1789 item 2: the ecrecover is cached keyed by the full signed
        // material, so a client that re-sends the same capability on every
        // request (the documented recovery path for a lost lane) skips it. The
        // drop reasons stay distinct in the log. A signature that recovers to
        // no address is a client-side signing bug. A key the chain confirms is
        // neither the owner nor an active issuer is operator-actionable at
        // `warn` — usually a client still signing against an owner the pool
        // has since transferred away. An issuer read that faults or finds no
        // round in time logs at `debug` and counts on `issuer_unconfirmed`.
        let recovered = self.recover_capability_owner(&grant, route.voucher_domain());
        match recovered {
            CapabilityVerifyOutcome::Owner(owner) if owner == pool_owner => {}
            CapabilityVerifyOutcome::Owner(recovered) => {
                match self
                    .is_issuer(deployment, &grant, recovered, priority)
                    .await
                {
                    Some(true) => {}
                    Some(false) => {
                        if let Some(suppressed) = self.wrong_owner_warn.admit() {
                            tracing::warn!(
                                %pool_id,
                                %signer,
                                error = %decdn_incentive::capability::CapabilityError::WrongOwner {
                                    expected: pool_owner,
                                    recovered,
                                },
                                suppressed,
                                interval = ?self.wrong_owner_warn.interval(),
                                "dropping capability: owner verification failed"
                            );
                        }
                        self.metrics
                            .capability_intake_dropped(CapabilityIntakeDropReason::WrongOwner);
                        return Err(CapabilityDrop::Unusable);
                    }
                    None => {
                        tracing::debug!(
                            %pool_id,
                            %signer,
                            %recovered,
                            "dropping capability: issuer read unconfirmed"
                        );
                        self.metrics.capability_intake_dropped(
                            CapabilityIntakeDropReason::IssuerUnconfirmed,
                        );
                        return Err(CapabilityDrop::IssuerUnconfirmed);
                    }
                }
            }
            CapabilityVerifyOutcome::Invalid => {
                tracing::debug!(
                    %pool_id,
                    %signer,
                    error = %decdn_incentive::capability::CapabilityError::InvalidSignature,
                    "dropping capability: owner verification failed"
                );
                self.metrics
                    .capability_intake_dropped(CapabilityIntakeDropReason::InvalidSignature);
                return Err(CapabilityDrop::Unusable);
            }
        }

        // The grant is authentic. Its lane lets the voucher path accept
        // vouchers for `(pool_id, signer, this operator)` once registered.
        //
        // The verified owner signature rides the lane record itself, alongside
        // the `cap`/`expiry` it authorizes: it is the `ownerSig` the redeemer
        // submits as a `CapabilityReg` with the lane's next redemption. Stored
        // in the canonical 65-byte form (`as_bytes`, v = 27 + parity), never the
        // raw wire bytes: `from_raw` also accepts the raw-parity (0/1) and
        // EIP-155 recovery-byte forms, so this gives one signature one stored
        // form.
        // Kept ON the lane — not in a side table — so it is written in the same
        // durable transaction as the voucher frontier and can never be lost while
        // the frontier survives (#1906).
        let mut lane = LaneState::hydrate(
            pool_id,
            signer,
            self.eth_signer.address(),
            // `LaneState.cap` stays a `U256`; the capability's `u64` cap
            // zero-extends into it losslessly.
            U256::from(spending_cap),
            expiry,
            U256::ZERO,
            U256::ZERO,
            None,
            decdn_incentive::LaneChain::NONE,
        );
        lane.owner_sig = Some(signature.as_bytes());
        Ok(lane)
    }

    /// Why the capability `lane` holds can no longer register its signer, or
    /// `None` while it can. Checked like a presented one
    /// ([`Self::verify_capability`]).
    async fn held_capability_drop(
        &self,
        deployment: Deployment,
        pool_id: B256,
        signer: Address,
        pool_owner: Address,
        lane: &Arc<Mutex<LaneDeliveryState>>,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<CapabilityDrop> {
        let held = {
            let lane = lane.lock().await;
            decdn_protocol::client::WireCapability {
                spending_cap: lane.state.cap.saturating_to(),
                expiry: lane.state.expiry,
                owner_signature: lane.state.owner_sig.map_or_else(Vec::new, Vec::from),
            }
        };
        self.verify_capability(deployment, pool_id, signer, pool_owner, &held, priority)
            .await
            .err()
    }

    /// Whether `key` is an active issuer of `pool_id`: `Some(true)` when the
    /// pool view's `issuerValidUntil` read is `u64::MAX`. A key never set or a
    /// revoked key answers `Some(false)`, and so does a node with no pool view,
    /// since no chain is wired. A read that faults or finds no read round in
    /// time answers `None`: the issuer status is unconfirmed. The grant drops
    /// on any answer but `Some(true)`.
    ///
    /// The deadline a revocation sets is for capabilities nodes took before
    /// it: a lane that already holds one still lands it with its next
    /// redemption.
    ///
    /// The requester picks the key that signs its capability, so the read keeps
    /// the requester's `priority` only for the capability its lane already
    /// holds. That is one key per lane. Any other capability reads as
    /// [`ReadPriority::Other`](crate::pool_view::ReadPriority::Other), or one
    /// paid lane could queue any number of keys ahead of everyone.
    async fn is_issuer(
        &self,
        deployment: Deployment,
        grant: &SignedCapability,
        key: Address,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<bool> {
        let Some(view) = self.pool_view(deployment) else {
            return Some(false);
        };
        let pool_id = grant.capability.pool_id;
        let priority = if self.lane_holds(deployment, grant).await {
            priority
        } else {
            crate::pool_view::ReadPriority::Other
        };
        view.issuer_valid_until(pool_id, key, priority)
            .await
            .map(|valid_until| valid_until == u64::MAX)
    }

    /// Whether the signer's lane on this node holds exactly `grant`: its cap,
    /// expiry and signature.
    async fn lane_holds(&self, deployment: Deployment, grant: &SignedCapability) -> bool {
        let Capability {
            signer,
            spending_cap,
            pool_id,
            expiry,
        } = grant.capability;
        let key = LaneId {
            deployment,
            key: LaneKey {
                pool_id,
                signer,
                provider: self.eth_signer.address(),
            },
        };
        let Some(lane) = self.lanes.get(&key).map(|e| Arc::clone(e.value())) else {
            return false;
        };
        let lane = lane.lock().await;
        (lane.state.cap, lane.state.expiry, lane.state.owner_sig)
            == (
                U256::from(spending_cap),
                expiry,
                Some(grant.signature.as_bytes()),
            )
    }

    /// Register the lane of a grant [`Self::verify_capability`] accepted, so the
    /// voucher path accepts vouchers for it. Without this a brand-new lane's
    /// first request is never served, since the serve gate admits only known
    /// lanes. A buffered in-memory insert like every lane `record`; the row
    /// lands on disk in the periodic lane flush's fsynced commit, not a
    /// per-request fsync on the intake path.
    ///
    /// A lane this node already tracks takes the grant's terms when they lower
    /// neither of its own ([`LaneState::adopt_capability`]), so the redeemer
    /// lands them. It does NOT reset the accepted-voucher watermark (#527).
    ///
    /// Best-effort: a store that refuses the lane logs and counts on the
    /// `store_failed` reason of `decdn_capability_intake_dropped_total`. The
    /// request then refuses as an unknown lane, or runs on the terms the lane
    /// already holds.
    async fn register_grant(&self, deployment: Deployment, grant: LaneState) {
        let (pool_id, signer) = (grant.pool_id, grant.signer);
        let id = LaneId {
            deployment,
            key: grant.key(),
        };
        let tracked = self.lanes.get(&id).map(|e| Arc::clone(e.value()));
        let registered = match tracked {
            Some(handle) => {
                let mut lane = handle.lock().await;
                if self.lane_is_live(id, &handle) {
                    let mut next = lane.state.clone();
                    if !next.adopt_capability(&grant) {
                        return;
                    }
                    // Recorded under the lane's lock, as a voucher is, and before
                    // the live lane changes: it never holds terms the store refused.
                    let recorded = self.record_lane(deployment, &next);
                    if recorded.is_ok() {
                        lane.state = next;
                    }
                    recorded
                } else {
                    // The lane was dropped after the lookup: the capability
                    // registers a fresh lane.
                    drop(lane);
                    self.register_lane(deployment, grant)
                }
            }
            None => self.register_lane(deployment, grant),
        };
        if let Err(e) = registered {
            tracing::warn!(%pool_id, %signer, error = %e, "recording a capability's lane failed; the request runs on the lane's earlier terms, or refuses as an unknown lane and the client retries");
            self.metrics
                .capability_intake_dropped(crate::metrics::CapabilityIntakeDropReason::StoreFailed);
        }
    }

    /// Log a request that carries no verified binding, throttled: it names no
    /// lane, so it can never be served.
    pub(super) fn warn_unbound_request(&self, peer: &PublicKey) {
        if let Some(suppressed) = self.unbound_request_warn.admit() {
            tracing::warn!(
                %peer,
                suppressed,
                interval = ?self.unbound_request_warn.interval(),
                "stream request with no verified binding; refusing it"
            );
        }
    }

    /// Register a lane so the voucher path accepts vouchers for it — its
    /// capability handle is registered on-chain and its [`LaneState`] recorded
    /// in the lane store, then inserted into the live map. Called from the
    /// seller-side capability intake (`register_grant`) for every
    /// request whose verified capability passes the funding gates, so an
    /// already-tracked lane is registered again whenever its client re-sends
    /// the capability.
    ///
    /// **Idempotent:** a re-observed registration for an already-tracked lane is
    /// a no-op — it MUST NOT reset the accepted-voucher watermark and reopen the
    /// #527 replay window. The live map (hydrated from the store at
    /// construction, updated here) is the authority.
    ///
    /// # Errors
    ///
    /// Propagates a [`StoreError`] if the store `record` fails, and refuses a
    /// `deployment` this node does not accept.
    pub fn register_lane(
        &self,
        deployment: Deployment,
        state: LaneState,
    ) -> Result<(), StoreError> {
        let Some(route) = self.pool_route(deployment) else {
            return Err(StoreError::Backend(format!(
                "no accepted payment pool {}",
                deployment.pool_account()
            )));
        };
        let key = LaneId {
            deployment,
            key: state.key(),
        };
        if self.lanes.contains_key(&key) {
            return Ok(());
        }
        // Only the stream that wins the vacant slot records the fresh lane, and
        // it records while it holds the entry guard. A racing first stream
        // finds the slot occupied and records nothing, so it cannot overwrite a
        // voucher the winner's lane has already recorded with this zero state.
        // The gauge moves on a real insertion only, so racing first streams
        // count the lane once.
        //
        // #1789 item 4: call the store's `record` inline. `register_lane` sits
        // ON the per-stream open path (the first capability of every stream
        // reaches it), so it cannot afford a `spawn_blocking` hop — and does
        // not need one: `PoolStateStore::record` is contractually non-blocking,
        // a buffered insert into the store's in-memory working set, with the
        // periodic lane flush doing the disk work. It never touches `lanes`, so
        // calling it under the entry guard cannot invert a lock order.
        if let dashmap::mapref::entry::Entry::Vacant(entry) = self.lanes.entry(key) {
            // A failed record leaves the slot vacant: the live map never holds
            // a lane the store did not accept.
            route.store.record(&state)?;
            let now = self.coarse_clock.unix_seconds();
            entry.insert(Arc::new(Mutex::new(LaneDeliveryState::hydrated(
                state, now,
            ))));
            self.tune_lane_gauge(1);
        }
        Ok(())
    }

    /// Record `state` in the lane store of `deployment`'s pool. Non-blocking
    /// (see [`PoolStateStore::record`]).
    ///
    /// # Errors
    ///
    /// The store's error, or a [`StoreError::Backend`] for a pool this node
    /// does not accept.
    pub(super) fn record_lane(
        &self,
        deployment: Deployment,
        state: &LaneState,
    ) -> Result<(), StoreError> {
        match self.pool_route(deployment) {
            Some(route) => route.store.record(state),
            None => Err(StoreError::Backend(format!(
                "no accepted payment pool {}",
                deployment.pool_account()
            ))),
        }
    }

    /// Hint the lane's pool settlement service that the lane's accrued claim
    /// advanced (#749/#327). Best-effort: an absent sender or a full channel
    /// just skips.
    pub(super) fn hint_redeem(&self, lane: LaneId) {
        if let Some(tx) = self
            .pool_route(lane.deployment)
            .and_then(|route| route.redeem_hint.as_ref())
            && let Err(mpsc::error::TrySendError::Full(_)) = tx.try_send(lane.key)
        {
            self.metrics.redeem_hint_dropped();
        }
    }

    /// Test-only: register `state` right after the next `serve_stream` resolves
    /// its lane. It stands in for a sibling stream whose capability intake lands
    /// while this request is past its lane resolution, the window in which the
    /// request must keep the answer it resolved.
    #[cfg(any(test, feature = "test-support"))]
    pub fn register_lane_after_next_resolution(&self, deployment: Deployment, state: LaneState) {
        if let Ok(mut armed) = self.lane_after_resolution.lock() {
            *armed = Some((deployment, state));
        }
    }

    /// Test-only: register the lane [`Self::register_lane_after_next_resolution`]
    /// armed, if any. `serve_stream` calls it once its lane is resolved.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn fire_lane_after_resolution(&self) {
        let armed = self
            .lane_after_resolution
            .lock()
            .ok()
            .and_then(|mut armed| armed.take());
        if let Some((deployment, state)) = armed
            && let Err(e) = self.register_lane(deployment, state)
        {
            tracing::warn!(error = %e, "test seam: armed lane registration failed");
        }
    }

    /// Drop a lane no voucher can redeem on from the live map and the lane store,
    /// where the removal is a buffered tombstone that the next flush applies to
    /// disk. Waits for the lane's lock, but not for a stream that holds the lane:
    /// such a stream stops at its next proof or mid-stream re-check. Idempotent —
    /// forgetting an unknown lane is a no-op.
    ///
    /// # Errors
    ///
    /// Returns the [`StoreError`] of a store that refuses to drop the row. The
    /// lane is kept.
    pub async fn forget_lane(&self, lane: LaneId) -> Result<(), StoreError> {
        // Removing the lane row drops its `last_voucher_at` stamp with it (issue
        // #1733): the timestamp lives on the lane's delivery state, so its
        // lifecycle follows the lane automatically — no separate activity-map
        // eviction. Only a real removal tunes the lane gauge down.
        //
        // The drop holds the lane's lock. A proof commits under the same lock and
        // records only while its lane is live (`lane_is_live`), so no stream
        // writes the row back (#3291). The store row goes while the map entry is
        // locked, as `register_lane` records it, so a client that returns during
        // the drop registers after it and keeps both its entry and its row.
        let Some(route) = self.pool_route(lane.deployment) else {
            return Ok(());
        };
        loop {
            let held = self.lanes.get(&lane).map(|e| Arc::clone(e.value()));
            let _committing = match &held {
                Some(state) => Some(state.lock().await),
                None => None,
            };
            match self.lanes.entry(lane) {
                dashmap::mapref::entry::Entry::Occupied(entry) => {
                    // A lane registered after the lookup is not the one locked
                    // here: look it up again.
                    if !held.as_ref().is_some_and(|h| Arc::ptr_eq(h, entry.get())) {
                        continue;
                    }
                    route.store.forget(lane.key)?;
                    entry.remove();
                    self.tune_lane_gauge(-1);
                }
                dashmap::mapref::entry::Entry::Vacant(_slot) => route.store.forget(lane.key)?,
            }
            return Ok(());
        }
    }

    /// Whether `state` is still the live map's entry for `lane`. A caller asks
    /// while it holds `state`'s lock, and records the lane only on `true`:
    /// [`Self::forget_lane`] drops a lane under that lock, so a stream that
    /// still holds a dropped lane never writes its row back.
    fn lane_is_live(&self, lane: LaneId, state: &Arc<Mutex<LaneDeliveryState>>) -> bool {
        self.lanes
            .get(&lane)
            .is_some_and(|entry| Arc::ptr_eq(entry.value(), state))
    }

    /// Drop every lane of `deployment` that has paid nothing
    /// ([`LaneState::owed`] is zero) and that this process registered at least
    /// `older_than` ago, or loaded from disk, from the live map and the lane
    /// store (#2770). Returns how many it dropped.
    ///
    /// Capability intake registers a lane before its first voucher, and that
    /// voucher can open a chain at zero, so neither costs the payer anything. A
    /// pool owner can sign a new signer for every request, so without this pass
    /// such lanes grow without bound. A claim worth zero collects nothing, so
    /// dropping the lane loses nothing. A lane that a stream holds or locks is
    /// kept: the map entry goes only while no other handle to it exists, so
    /// no stream can pay into a dropped lane. A later request that presents
    /// its capability again registers the lane again. A stream names its chain in
    /// a root voucher before its first reveal, so a payer whose chain is still
    /// live continues it on the new lane.
    pub async fn forget_unpaid_lanes(
        &self,
        deployment: Deployment,
        older_than: std::time::Duration,
    ) -> usize {
        let cutoff = self
            .coarse_clock
            .unix_seconds()
            .saturating_sub(older_than.as_secs());
        let mut dropped = 0usize;
        let mut refused = RefusedDrops::default();
        for (lane, state) in self.lane_handles(deployment) {
            let old_and_unpaid = |lane: &LaneDeliveryState| {
                lane.state.owed().is_zero() && lane.registered_at <= cutoff
            };
            match self.forget_lane_if(lane, &state, old_and_unpaid).await {
                Ok(true) => dropped = dropped.saturating_add(1),
                Ok(false) => {}
                Err(e) => refused.add(e),
            }
        }
        refused.warn(deployment, "unpaid");
        if dropped > 0 {
            self.metrics
                .lanes_dropped_unpaid_by(u64::try_from(dropped).unwrap_or(u64::MAX));
            tracing::info!(
                chain_id = deployment.chain_id,
                payment_pool = %deployment.payment_pool,
                dropped,
                "dropped lanes that have paid nothing"
            );
        }
        dropped
    }

    /// Drop `lane` from the live map and the lane store if its claim still stands
    /// at `owed`, which gives that claim up. A lane that a stream holds or locks
    /// is kept, as in [`Self::forget_unpaid_lanes`]. Returns whether it dropped
    /// the lane.
    ///
    /// If a client replays the vouchers of the dropped lane, the node serves
    /// their bytes again. A returning client registers the lane again, and its
    /// next voucher, with the next preimage if its chain is live, restores its
    /// whole claim. The node refuses that voucher if it has raised its rate since
    /// the client paid (#3280).
    ///
    /// # Errors
    ///
    /// Returns the [`StoreError`] of a store that refuses to drop the row. The
    /// lane is kept.
    pub async fn forget_dust_lane(&self, lane: LaneId, owed: U256) -> Result<bool, StoreError> {
        let Some(state) = self.lanes.get(&lane).map(|entry| Arc::clone(entry.value())) else {
            return Ok(false);
        };
        self.forget_lane_if(lane, &state, |lane| lane.state.owed() == owed)
            .await
    }

    /// Every lane of `deployment` with a handle to its state.
    fn lane_handles(&self, deployment: Deployment) -> Vec<(LaneId, Arc<Mutex<LaneDeliveryState>>)> {
        self.lanes
            .iter()
            .filter(|e| e.key().deployment == deployment)
            .map(|e| (*e.key(), Arc::clone(e.value())))
            .collect()
    }

    /// Drop `lane` from the live map and the lane store if `condition` holds
    /// under its lock and nothing but the map and the caller's `state` holds a
    /// handle to it, so no stream can pay into a dropped lane. Returns whether
    /// it dropped the lane.
    ///
    /// The store row goes while the map entry is locked, as
    /// [`Self::register_lane`] records it. A client that returns during the drop
    /// therefore registers after it, and keeps both its entry and its row.
    ///
    /// # Errors
    ///
    /// Returns the [`StoreError`] of a store that refuses to drop the row. The
    /// lane is kept.
    async fn forget_lane_if(
        &self,
        lane: LaneId,
        state: &Arc<Mutex<LaneDeliveryState>>,
        condition: impl FnOnce(&LaneDeliveryState) -> bool,
    ) -> Result<bool, StoreError> {
        // A pass can drop thousands of lanes, so it yields between them.
        tokio::task::consume_budget().await;
        let Some(route) = self.pool_route(lane.deployment) else {
            return Ok(false);
        };
        let Ok(guard) = state.try_lock() else {
            return Ok(false);
        };
        if !condition(&guard) {
            return Ok(false);
        }
        let mut refused = None;
        let removed = self.lanes.remove_if(&lane, |_, held| {
            Arc::strong_count(held) == 2
                && route
                    .store
                    .forget(lane.key)
                    .map_err(|e| refused = Some(e))
                    .is_ok()
        });
        if let Some(e) = refused {
            return Err(e);
        }
        if removed.is_none() {
            return Ok(false);
        }
        self.tune_lane_gauge(-1);
        Ok(true)
    }

    /// Minimum gap between insufficient-deposit `warn!` lines (#1520).
    ///
    /// A module const, not a config field: a log cadence does not justify the five
    /// config sites (schema, resolver, validate summary, template, docs) a
    /// `[payment]` knob costs, and no operator needs to tune it.
    pub(super) const DEPOSIT_REFUSAL_WARN_INTERVAL: Duration = Duration::from_mins(5);

    /// Minimum gap between `warn!` lines a remote peer can trigger at will: a bad
    /// binding, a request with no binding, a request on an unknown lane. Each
    /// line carries the offending `peer` and the `suppressed` count.
    pub(super) const PEER_FAULT_WARN_INTERVAL: Duration = Duration::from_mins(1);

    /// Minimum gap between `warn!` lines for a mid-stream pool re-check that
    /// reads a possibly frozen projection. Each live stream fires once per
    /// re-check interval while the chain reads are stale, so the line carries
    /// the `suppressed` count.
    pub(super) const POOL_RECHECK_STALE_WARN_INTERVAL: Duration = Duration::from_mins(1);

    /// Emit the observable side of an insufficient-deposit refusal (#1520).
    ///
    /// Unconditional `debug!` so a support ticket is answerable at all, plus a
    /// throttled `warn!` ([`WarnThrottle`]). The wire class is deliberately
    /// lossy — it carries no reason and no amount — so without these the only
    /// trace of a refusal's numbers is a counter.
    ///
    /// `headroom` and `ceiling` are both in payment-token base units.
    pub(super) fn log_deposit_refusal(
        &self,
        pool_id: B256,
        hash: Hash,
        headroom: U256,
        ceiling: U256,
    ) {
        tracing::debug!(
            %pool_id, %hash, %headroom, %ceiling,
            "refusing delivery: pool's refundable remaining deposit cannot cover the reserved cost"
        );
        if let Some(suppressed) = self.deposit_refusal_warn.admit() {
            tracing::warn!(
                %pool_id, %headroom, %ceiling, suppressed,
                interval = ?self.deposit_refusal_warn.interval(),
                "refusing paying clients: pool's refundable remaining deposit below the reserved cost. \
                 A sustained rate here is either a client running dry (no action) or this \
                 node's pool read older than an on-chain top-up (check RPC health) \
                 — see docs/runbook.md"
            );
        }
    }

    /// The frame size to request from a frame producer, given `into_chunk` — the
    /// bytes this stream has sent since its last payment-chunk boundary — and
    /// `interval_bytes`, the payment quantum.
    ///
    /// **A frame never crosses a payment-chunk boundary.** The payer releases one
    /// hash-chain preimage per `interval_bytes` of the byte stream it receives. A
    /// frame that straddled a boundary would land the payer's counter PAST it,
    /// which is settled with a signed voucher for the residual instead of a
    /// preimage: a per-frame signature on the hot path, and a cadence the two sides
    /// no longer agree on. Cutting at the boundary keeps the preimage path exact,
    /// whatever the target.
    ///
    /// `room` is the stream's credit, and it caps the request as well. The cap is
    /// load-bearing on the **cache-miss** leg. The producer is fed by an upstream
    /// pull that draws only what the stream's credit covers
    /// ([`decdn_client::PULL_AHEAD_BYTES`] past it). Asking for a frame larger than
    /// the credit would park the producer on bytes the pull may not draw.
    ///
    /// **The room is floored at one bao chunk group, and the pull reserves
    /// [`decdn_client::PULL_AHEAD_BYTES`] for that frame.** A lane with a sliver of
    /// credit still cuts a frame of one group, and the serve loop then waits for the
    /// proof that pays for it. Raising the floor here without raising the pull's
    /// slack parks the serve leg on bytes the pull may not draw. That is a hang,
    /// not a failed assertion. `frame_target_room_floor_matches_the_pull_slack`
    /// pins the pair.
    pub(super) fn frame_target(&self, into_chunk: u64, interval_bytes: u64, room: u64) -> usize {
        // `into_chunk < interval_bytes` at every call site, because the loops
        // reduce it modulo the interval. Were that ever to break, a saturating `0`
        // would ask for one-byte frames forever, with no error and no metric. Fall
        // back to a whole interval instead, which is wrong in the same direction
        // as the rest of the clamp rather than catastrophically.
        debug_assert!(
            into_chunk < interval_bytes,
            "into_chunk {into_chunk} must stay below the {interval_bytes}-byte interval"
        );
        let to_boundary = interval_bytes
            .checked_sub(into_chunk)
            .filter(|remaining| *remaining > 0)
            .unwrap_or(interval_bytes);
        let want = self
            .frame_target_bytes
            .min(to_boundary)
            .min(room.max(decdn_bao_range::CHUNK_GROUP_BYTES));
        // Saturating toward `usize::MAX` would tell a producer to buffer without
        // bound — the O(blob size) behaviour the framers exist to avoid. Every term
        // above is already `<= CHUNK_BYTES`, so this only ever runs on a 16-bit
        // target, where one chunk group is the safe answer.
        usize::try_from(want)
            .unwrap_or_else(|_| usize::try_from(decdn_bao_range::CHUNK_GROUP_BYTES).unwrap_or(1))
    }

    /// The target size of a stream's first frame: [`Self::frame_target`] at the
    /// start of an interval, capped at [`FIRST_FRAME_BYTES`]. A serve writes no
    /// byte until its first frame is full, so the cap is what the first byte
    /// waits for: a few chunk groups of store read on a hit, or of upstream pull
    /// on a miss, rather than a whole interval. Every later frame keeps the
    /// full target, so the frames still land on the interval boundary.
    pub(super) fn first_frame_target(&self, interval_bytes: u64, opening_window: u64) -> usize {
        let cap = usize::try_from(FIRST_FRAME_BYTES).unwrap_or(usize::MAX);
        self.frame_target(0, interval_bytes, opening_window)
            .min(cap)
    }

    /// The refundable floor-`M` serving guard (shared-payment-pool model): the
    /// seller keeps serving a pool only while its on-chain **remaining**
    /// (`getPool.deposit − getPool.totalRedeemed`) minus the configured
    /// minimum-remaining-deposit floor `M` can still cover the span the caller
    /// prices — one chunk, capped by the request's own aligned span — i.e.
    /// `remaining − M ≥ min_payment(reserved_bytes, rate)`. `M` is
    /// the refundable minimum the pool owner is guaranteed to keep, so the node
    /// refuses to serve into it. Pure and total (saturating), so it is testable
    /// without any chain access.
    ///
    /// `remaining` is a chain quantity read from `getPool`; the handler does not
    /// hold an RPC client, so every call site passes `remaining` in from the
    /// pool view's held `getPool` read. This method owns only the policy
    /// arithmetic.
    pub(super) fn pool_remaining_covers_window(
        &self,
        remaining: U256,
        reserved_bytes: u64,
        rate_per_mb: u64,
    ) -> bool {
        let refundable_headroom = remaining.saturating_sub(self.pool_min_remaining_deposit);
        refundable_headroom >= min_payment(reserved_bytes, rate_per_mb)
    }

    /// Mid-stream pool-solvency stop condition: `true` while the pool's remaining
    /// deposit sits above the refundable floor `M` (ADR 003 § Pool solvency:
    /// delivery stops once `remaining ≤ M`). `M` covers every voucher in flight, so
    /// nothing else bounds the pool: a node sends only what a stream has paid for.
    pub(super) fn pool_funds_committed(&self, remaining: U256) -> bool {
        remaining > self.pool_min_remaining_deposit
    }

    /// Has a takedown landed on this stream since it opened (ADR 011: an
    /// in-flight stream for a refused hash ends at the next frame)?
    ///
    /// The open-time gate is not enough on its own: a multi-GB blob can still
    /// be streaming minutes after a one-hour removal order took effect. A
    /// refusal can land mid-stream through the local denylist reload, a
    /// regional notice list, or an eviction.
    ///
    /// Cheap enough for a per-frame call: a few atomic loads, hash-set probes
    /// and one 32-byte BLAKE3 `derive_key`, against a boundary that already
    /// takes a lane lock and a network round trip to collect a voucher.
    pub(super) fn takedown_landed(&self, hash: Hash) -> bool {
        self.cache.refuses(hash)
    }

    /// Cut off an in-flight delivery whose hash or funder was taken down
    /// mid-stream, by resetting both directions.
    ///
    /// A reset, not a `StreamError` frame: the client's cue is the absence of the
    /// `StreamEnd` sentinel. The QUIC code is [`APP_ERR_NO_ERROR`] because this
    /// is a compliance action, not a protocol fault by either party, and ADR 005
    /// § Application error codes reserves
    /// `0x03` for peers that misbehaved; coding it as a fault would have the
    /// client penalise this node's reputation for discharging a takedown. A
    /// client that re-requests the hash gets the signed `Declined`
    /// refusal from the open-time gate, which is where the reason belongs. The
    /// caller returns `Stopped { Takedown }`, which the dispatch sink counts on
    /// `decdn_serve_stream_terminated_takedown_total`.
    pub(super) fn terminate_for_takedown(send: &mut SendStream, recv: &mut RecvStream, hash: Hash) {
        tracing::warn!(
            %hash,
            "terminating an in-flight delivery: a takedown landed after the stream opened"
        );
        reset_stream(send, recv, APP_ERR_NO_ERROR);
    }

    /// Cut off an in-flight delivery of a hash the node no longer holds a live
    /// origin attestation for, by resetting both directions (ADR 005 § Serving
    /// rule).
    ///
    /// The same reset as [`Self::terminate_for_takedown`], for the same
    /// reasons: [`APP_ERR_NO_ERROR`] keeps the client from scoring the node as
    /// faulty for a lapse it did not cause. A client that re-requests the hash
    /// gets the signed `Declined` refusal from the open-time gate. The caller returns
    /// `Stopped { Unattested }`, which the dispatch sink counts on
    /// `decdn_serve_stream_terminated_unattested_total`.
    pub(super) fn terminate_unattested(send: &mut SendStream, recv: &mut RecvStream, hash: Hash) {
        tracing::info!(
            %hash,
            "terminating an in-flight delivery: the node no longer holds a live origin attestation for the hash"
        );
        reset_stream(send, recv, APP_ERR_NO_ERROR);
    }

    /// Apply one lane-lifecycle `delta` to the live-lane count and publish the
    /// resulting `decdn_lanes_open` gauge.
    ///
    /// The count comes from the atomic RMW's own result rather than a re-read,
    /// and [`Self::lane_gauge_publish`] orders the publish, so the gauge always
    /// reflects the most recent lifecycle event. The pool deposit behind these
    /// lanes is a pool-level on-chain quantity no lane carries, so it is
    /// published by the redeemer tick instead (#2072).
    fn tune_lane_gauge(&self, delta: isize) {
        let _publish = self
            .lane_gauge_publish
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let open = if delta >= 0 {
            self.lane_count
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1)
        } else {
            self.lane_count
                .fetch_sub(1, Ordering::Relaxed)
                .saturating_sub(1)
        };
        self.metrics.set_lanes_open(open);
    }
}

/// Terminal disposition of one voucher collected by
/// [`ClientHandler::commit_one_proof`].
enum VoucherStop {
    /// Verified and advanced in memory; keep serving. `credited_bytes` is the
    /// wire bytes the proof credited to the stream that carried it: the share
    /// it claims, within what the lane has paid and no stream has claimed. A
    /// proof that claims nothing, such as an anchor voucher, credits zero.
    Continue { credited_bytes: u64 },
    /// Rejected — the reject frame was written and the stream finishes cleanly;
    /// the loop returns `Ok(())`.
    Rejected,
    /// The node dropped the stream's lane, so it took no proof. Nothing was
    /// written.
    LaneDropped,
    /// No proof came, and the stalled stream must end: to make room for another on
    /// a pressured node, or because free disk is low. Nothing was written.
    Stalled,
}

/// Router-facing `ProtocolHandler` for `cdn/client/v1`.
///
/// Wraps the shared `Arc<ClientHandler>` so the serve loop can hand every
/// per-stream task a `'static` clone of the handler and `tokio::spawn` it
/// (#1788). The iroh [`ProtocolHandler::accept`] signature borrows `&self`, so
/// the handler itself cannot spawn tasks that outlive the borrow; owning the
/// `Arc` here and cloning it into `ClientHandler::serve` bridges that gap. The
/// wrapper is cheap to clone (one `Arc` bump) and the router holds one for the
/// process lifetime.
#[derive(Clone, Debug)]
pub struct ClientProtocol(Arc<ClientHandler>);

impl ClientProtocol {
    /// The `cdn/client/v1` ALPN this handler answers.
    pub const ALPN: &'static [u8] = ALPN_CLIENT;

    /// Wrap a shared handler for registration on the iroh `Router`.
    #[must_use]
    pub const fn new(handler: Arc<ClientHandler>) -> Self {
        Self(handler)
    }
}

impl ProtocolHandler for ClientProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        Arc::clone(&self.0)
            .serve(connection)
            .await
            .map_err(|e| AcceptError::from_boxed(e.into()))
    }
}

/// Error from the request read path carrying the ADR 005 app error code to
/// propagate to the peer.
struct StreamReadError {
    err: anyhow::Error,
    app_code: u32,
}

const fn frame_err_code(e: &FrameError) -> u32 {
    match e {
        FrameError::TooLarge { .. } => APP_ERR_MESSAGE_TOO_LARGE,
        FrameError::Io(_) => APP_ERR_NO_ERROR,
        FrameError::Varint | FrameError::Decode(_) => APP_ERR_MALFORMED_MESSAGE,
    }
}

fn reset_stream(send: &mut SendStream, recv: &mut RecvStream, code: u32) {
    let v = VarInt::from_u32(code);
    let _ = send.reset(v);
    let _ = recv.stop(v);
}

/// After a clean completion (`StreamEnd` written, send half finished), read the
/// client's send half to its FIN — bounded by [`POST_END_DRAIN_TIMEOUT`] —
/// discarding whatever is left, then return so `recv` drops cleanly.
///
/// Dropping an un-finished [`RecvStream`] issues an implicit `STOP_SENDING(0)` to
/// the peer. `StreamEnd` is written only once every interval, the closing voucher
/// included, is credited, but the client finishes its send half after that. Without
/// this drain the node's drop can stop the client's send before its FIN — surfacing
/// to the client as an opaque write failure at the very end of an otherwise
/// complete, fully-paid fetch. Draining to FIN first lets both halves close cleanly.
/// The bound keeps a client that finishes delivery but never FINs from pinning the
/// serve task here.
pub(super) async fn drain_recv_to_fin(recv: &mut RecvStream) {
    // Read to FIN and discard. Every proof is already read, so only the FIN is
    // expected; the cap leaves room for a few stray frames. A client that keeps
    // sending past it makes
    // `read_to_end` error, which — like the timeout — just ends the drain and lets
    // `recv` drop. Buffering onto the heap keeps this future small (no large stack
    // scratch array to inflate the serve future — `clippy::large_futures`).
    let _ = tokio::time::timeout(POST_END_DRAIN_TIMEOUT, recv.read_to_end(64 * 1024)).await;
}

/// The first message on a fresh `cdn/client/v1` stream: a paid delivery
/// request. It opens a bidirectional stream and leads with one
/// [`ClientMessage::StreamRequest`].
enum FirstMessage {
    /// A paid delivery: [`StreamRequest`] plus its [`StreamRequestExt`].
    Delivery(StreamRequest, StreamRequestExt),
}

/// Read the first framed [`ClientMessage`] on a stream with a timeout. A
/// [`ClientMessage::StreamRequest`] yields [`FirstMessage::Delivery`] (with its
/// [`StreamRequestExt`] parsed from the trailing bytes,
/// ADR 005 § Wire framing; an absent extension yields `StreamRequestExt::default()`). Any other
/// variant is a protocol fault.
///
/// The read is capped at [`decdn_protocol::MAX_CLIENT_CONTROL_FRAME`]. A request
/// is a few hundred bytes, so a length prefix past the ceiling is refused with
/// `MESSAGE_TOO_LARGE` before the payload is buffered: a stalled oversized
/// frame cannot pin memory for the read timeout (ADR 005 § Frame ceilings).
async fn read_first_message(recv: &mut RecvStream) -> Result<FirstMessage, StreamReadError> {
    let frame = match tokio::time::timeout(
        REQUEST_READ_TIMEOUT,
        read_frame(recv, decdn_protocol::MAX_CLIENT_CONTROL_FRAME),
    )
    .await
    {
        Err(_) => {
            return Err(StreamReadError {
                err: anyhow::anyhow!("stream request timed out after {REQUEST_READ_TIMEOUT:?}"),
                app_code: APP_ERR_NO_ERROR,
            });
        }
        Ok(Err(e)) => {
            let app_code = frame_err_code(&e);
            return Err(StreamReadError {
                err: anyhow::anyhow!("stream request frame read failed: {e}"),
                app_code,
            });
        }
        Ok(Ok(frame)) => frame,
    };
    match decode_message::<ClientMessage>(&frame) {
        Ok((ClientMessage::StreamRequest(req), remainder)) => {
            let ext = decdn_protocol::parse_stream_request_ext(remainder).map_err(|e| {
                StreamReadError {
                    err: anyhow::anyhow!("stream request ext decode failed: {e}"),
                    app_code: APP_ERR_MALFORMED_MESSAGE,
                }
            })?;
            // Value checks are kept out of the parse so decode does not
            // couple to them (ADR 005 § Wire framing). Gate here
            // rather than at each use: a malformed client binding or capability
            // signature is a protocol error, and this wire boundary is its only
            // enforcement point.
            ext.validate().map_err(|e| StreamReadError {
                err: anyhow::anyhow!("stream request ext rejected: {e}"),
                app_code: APP_ERR_MALFORMED_MESSAGE,
            })?;
            Ok(FirstMessage::Delivery(req, ext))
        }
        Ok((_, _)) => Err(StreamReadError {
            err: anyhow::anyhow!("expected StreamRequest"),
            app_code: APP_ERR_UNSUPPORTED_MESSAGE,
        }),
        Err(e) => {
            // ADR 005: an unknown enum discriminant closes with
            // UNSUPPORTED_MESSAGE (0x01), not MALFORMED_MESSAGE (0x03). A
            // genuine parse fault (in-range discriminant, bad payload) stays
            // MALFORMED.
            let app_code = if is_unknown_variant::<ClientMessage>(&frame) {
                APP_ERR_UNSUPPORTED_MESSAGE
            } else {
                APP_ERR_MALFORMED_MESSAGE
            };
            Err(StreamReadError {
                err: anyhow::anyhow!("stream request decode failed: {e}"),
                app_code,
            })
        }
    }
}

/// How many proofs the recoup phase will read for ONE outstanding chunk before
/// it gives up.
///
/// The budget counts every proof that leaves the chunk unsettled. That includes
/// a voucher that credits nothing and one whose share is smaller than the frame.
/// The remainder stays owed, and the next proof answers it. A proof that does
/// not find its whole share unclaimed is rejected, not counted.
///
/// A whole chunk is paid by exactly one reveal, but the payer may legitimately
/// send metering vouchers ahead of it — the epoch's root voucher when this
/// stream has not carried it yet, and a rollover voucher when the chain is
/// spent. A metering voucher never credits a whole chunk, even when its
/// rollover advances the lane's watermark, so the outstanding chunk stays
/// outstanding until its reveal lands. Three messages is the real worst case for
/// a well-behaved payer: two zero-credit vouchers (re-anchor, roll) and then the
/// reveal. The rest of the budget of 8 is slack.
///
/// The bound matters because without it a payer could hold a stream open
/// indefinitely with a run of zero-credit vouchers, each one refreshing the
/// no-progress timeout while the stream's credit never rises enough to cover
/// the next frame — the
/// same shape of stall the non-empty-`ChunkData` floor closes on the delivery
/// side. This budget bounds the number of proofs for one owed chunk, not the
/// time. [`proof_wait::ChunkProofs`] counts them, and it also holds the chunk's
/// time bound: every proof wait for the chunk ends at
/// [`proof_wait::PROOF_WAIT_CEILING`] after the chunk's first wait. So one owed
/// chunk holds the stream for at most that long, however many proofs it takes.
/// A stream that owes several chunks waits up to that long for each of them.
const MAX_PROOFS_PER_CHUNK: u32 = 8;

/// One payment proof off the wire: a signed voucher, or a released hash-chain
/// preimage (ADR 003 §Two payment resolutions).
///
/// The two resolve different things and cost differently, which is why the
/// protocol keeps both rather than making either do the other's work. A
/// **voucher** settles any residual exactly, down to one token base unit, and
/// costs one signature. A **preimage** settles whole chunks past the anchor and
/// costs one keccak — no signature, no acknowledgement, nothing to persist
/// before the node sends the next chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Proof {
    Voucher(decdn_protocol::client::Voucher),
    Preimage(decdn_protocol::client::ChunkPreimage),
}

/// Cancellation-safe, buffered reader for `cdn/client/v1` payment-proof frames. Owns
/// a byte buffer that PERSISTS across [`Self::read`] calls, so a `read` future
/// dropped mid-frame loses no bytes: any partial frame stays buffered for the
/// next call.
///
/// [`read_frame`] is built on `read_exact` and is NOT cancellation-safe — a
/// `timeout` firing mid-frame would drop already-consumed bytes and desync the
/// stream. Reading instead via the cancel-safe [`tokio::io::AsyncReadExt::read`]
/// into an owned buffer, then splitting whole frames off it with
/// [`decdn_protocol::framing::parse_frame`], keeps every byte. Borrows the
/// `RecvStream` per call so the caller retains it for stream teardown.
///
/// All proof reads on a given stream MUST go through ONE instance: it may read
/// ahead (buffering the next pipelined proof, #1486) while the current one is
/// verified and recorded, and a second reader on the same `RecvStream` would
/// lose those buffered bytes.
#[derive(Default)]
pub(super) struct BufferedProofReader {
    /// Unconsumed bytes read from the stream, at a frame boundary or partway
    /// into the next frame's header/body.
    buf: Vec<u8>,
    /// A proof [`Self::fill_one`] decoded and the next [`Self::read`] returns.
    pending: Option<Proof>,
    /// Whether a whole frame came off the stream, a proof or not.
    frame_seen: bool,
}

impl BufferedProofReader {
    /// Read one framed payment proof — a [`ClientMessage::Voucher`] or a
    /// [`ClientMessage::ChunkPreimage`] — filling the buffer incrementally.
    /// **Cancellation-safe:** if the returned future is dropped (the proof wait
    /// faulted, or the stream is torn down), bytes already read stay in
    /// `self.buf` for the next call — no frame is torn.
    ///
    /// These two variants are the entire payer→node vocabulary after the
    /// opening `StreamRequest`, so this is the one place every proof passes
    /// through. Anything else on this stream is a protocol error.
    ///
    /// # Errors
    ///
    /// Everything the peer controls — a reset stream, a hang-up mid-frame, a
    /// malformed frame, an undecodable or unexpected message — carries
    /// [`PeerFault`](wire::PeerFault), so the dispatch sink logs it at `debug!`.
    /// The two bounds checks do not: those are this node's own invariants.
    pub(super) async fn read(&mut self, recv: &mut RecvStream) -> anyhow::Result<Proof> {
        if let Some(proof) = self.pending.take() {
            return Ok(proof);
        }
        loop {
            if let Some(result) = self.take_buffered()? {
                return result;
            }
            // Need more bytes. Use tokio's `AsyncReadExt::read` (explicitly, since
            // iroh's inherent Quinn `read` shadows it) — it is documented
            // cancel-safe: a dropped future consumes nothing, and on `Ready(n)` we
            // append to `self.buf` before the next await, so no bytes are ever lost
            // when the caller drops the read. `0` is EOF.
            let mut scratch = [0u8; 4096];
            let n = AsyncReadExt::read(recv, &mut scratch).await.map_err(|e| {
                anyhow::Error::new(wire::PeerFault)
                    .context(format!("proof stream read failed: {e}"))
            })?;
            if n == 0 {
                // The dominant abandon shape: the client finished its send side
                // and walked away between intervals.
                return Err(
                    anyhow::Error::new(wire::PeerFault).context("proof stream closed mid-frame")
                );
            }
            let chunk = scratch
                .get(..n)
                .ok_or_else(|| anyhow::anyhow!("short read length out of range"))?;
            self.buf.extend_from_slice(chunk);
        }
    }

    /// Wait until one whole proof is buffered, without handing it out: the
    /// next [`Self::read`] returns it. The deferred admission waits here for
    /// the payer's first proof, and the serve loop then consumes that proof
    /// as usual. **Cancellation-safe**, as [`Self::read`] is.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::read`].
    pub(super) async fn fill_one(&mut self, recv: &mut RecvStream) -> anyhow::Result<()> {
        if self.pending.is_none() {
            let proof = self.read(recv).await?;
            self.pending = Some(proof);
        }
        Ok(())
    }

    /// Whether a whole frame came off the stream: a proof, or a frame that
    /// failed to decode as one. A stream that ends with this `false` ended
    /// before its payer sent anything after the request.
    pub(super) const fn frame_seen(&self) -> bool {
        self.frame_seen
    }

    /// Take the next whole frame out of the buffer, if one is there.
    ///
    /// `Ok(None)` means the buffer holds less than a frame and the caller must
    /// read more. The inner `Result` is the frame's own outcome: its bytes are
    /// consumed either way, so one bad frame cannot wedge the buffer.
    ///
    /// A malformed length prefix, a length past
    /// [`decdn_protocol::MAX_CLIENT_CONTROL_FRAME`], an undecodable body, and a
    /// message that is neither a `Voucher` nor a `ChunkPreimage` are all the
    /// peer's doing and carry [`PeerFault`](wire::PeerFault). The ceiling is
    /// checked on the length prefix alone, so the buffer never holds more than
    /// one ceiling's worth of frame plus one read. The bounds check between them is this
    /// node's own invariant and carries no marker.
    fn take_buffered(&mut self) -> anyhow::Result<Option<anyhow::Result<Proof>>> {
        let Some((header_len, payload_len)) = decdn_protocol::framing::parse_frame(
            &self.buf,
            decdn_protocol::MAX_CLIENT_CONTROL_FRAME,
        )
        .map_err(|e| {
            anyhow::Error::new(wire::PeerFault).context(format!("proof frame parse failed: {e}"))
        })?
        else {
            return Ok(None);
        };
        let total = header_len.saturating_add(payload_len);
        let payload = self
            .buf
            .get(header_len..total)
            .ok_or_else(|| anyhow::anyhow!("proof frame bounds out of range"))?;
        let decoded = decode_message::<ClientMessage>(payload);
        let result =
            match decoded {
                Ok((ClientMessage::Voucher(v), _)) => Ok(Proof::Voucher(v)),
                Ok((ClientMessage::ChunkPreimage(p), _)) => Ok(Proof::Preimage(p)),
                Ok((_, _)) => Err(anyhow::Error::new(wire::PeerFault)
                    .context("expected ClientMessage::Voucher or ClientMessage::ChunkPreimage")),
                Err(e) => Err(anyhow::Error::new(wire::PeerFault)
                    .context(format!("proof decode failed: {e}"))),
            };
        self.buf.drain(..total);
        self.frame_seen = true;
        Ok(Some(result))
    }
}

/// A load-shed controller that never sheds, for handler-layer tests that are
/// not exercising the load-shed gate itself. Keeps every existing serve test
/// admitting exactly as it did before the gate was wired in.
#[cfg(test)]
fn always_admit_shed() -> Arc<crate::load_shed::LoadShedController> {
    crate::load_shed::LoadShedController::from_config(&decdn_common::config::ResolvedLoadShed {
        policy: decdn_common::config::LoadShedPolicyKind::AlwaysAdmit,
        ..Default::default()
    })
}

/// The one payment pool the handler-layer tests route to.
#[cfg(test)]
pub(super) const TEST_DEPLOYMENT: Deployment = Deployment {
    chain_id: 31_337,
    payment_pool: Address::repeat_byte(0x34),
};

/// Build a `ClientHandler` over an arbitrary [`PoolStateStore`] for the
/// sibling-module tests (e.g. `voucher.rs`'s #527 durability tests need a
/// fault-injecting store). Kept at module level (not inside `mod tests`) so a
/// child module's `#[cfg(test)]` can reach it as `super::handler_over_store`.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(super) async fn handler_over_store(
    metrics: &Arc<Metrics>,
    store: Arc<dyn PoolStateStore>,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16)
        .await
        .expect("cache");
    let domain = alloy::sol_types::eip712_domain! { name: "t", version: "1", };
    let deps = ClientHandlerDeps::new(
        iroh::SecretKey::generate().public(),
        Arc::clone(metrics),
        Arc::new(ConnectionLimiter::new(
            &decdn_common::config::ResolvedSecurity {
                max_concurrent_handlers: u32::MAX,
                ..Default::default()
            },
            Arc::clone(metrics),
        )),
        cache,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        domain.clone(),
        domain,
        PoolRoute::new(TEST_DEPLOYMENT, store),
        1,
        16,
        U256::ZERO,
        always_admit_shed(),
    );
    let handler = ClientHandler::new(deps).expect("handler");
    (Arc::new(handler), dir)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
