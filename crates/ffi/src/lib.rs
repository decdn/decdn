//! [UniFFI](https://mozilla.github.io/uniffi-rs/) bindings for the deCDN
//! client SDK, for applications in Kotlin, Swift and Python: download a
//! `decdn:` URI to files, or read it at any offset, and pay the nodes that
//! serve it.
//!
//! The application holds the key that pays, and names for each download whose
//! money it spends ([`Funds`]): a publisher's, under its capability token, or
//! the key's own USDC.
//!
//! For Python, [maturin](https://www.maturin.rs) builds the `decdn` package
//! into `target/wheels`, from `pyproject.toml` and `python/` beside this crate:
//!
//! ```bash
//! uvx maturin@1.16.0 build --release --manifest-path crates/ffi/Cargo.toml
//! ```
//!
//! For Kotlin and Swift, generate the bindings from the built library:
//!
//! ```bash
//! cargo build -p decdn-ffi --features bindgen
//! target/debug/uniffi-bindgen generate --language kotlin --out-dir out \
//!     target/debug/libdecdn_ffi.so
//! ```

use std::fmt::Display;
use std::num::NonZeroU64;
use std::str::FromStr;
use std::sync::Arc;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_client::bundle::{BlobPart, BlobRead};
use decdn_client::session::{ChainConfig, GovernanceChain, PaymentPoolChain};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::config::{
    DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC, DEFAULT_MAX_RATE_PER_MB, check_max_rate_per_mb,
};
use decdn_incentive::{CapabilityGrant, Deployment, SignedCapability};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::{CancellationToken, DropGuard};

mod deposits;
mod halt;
mod locks;
mod payment;
mod state;
mod worker;

pub use halt::Halt;

use locks::Locks;
use payment::Payment;
use state::State;
use worker::{Job, Settings, Work};

uniffi::setup_scaffolding!();

/// The network to download from, and where to keep the client's state.
#[derive(Debug, Clone, uniffi::Record)]
pub struct ClientConfig {
    /// The directory of the client's payment records. Let the client create
    /// it, and keep nothing else there. Keep it for as long as a key pays: it
    /// records what each key has spent, and without it a capability that runs
    /// low can go unnoticed. Never use a copy of it: the nodes refuse payments
    /// that go back on recorded ones.
    ///
    /// It also needs room for what each open [`BlobReader`] has read and its
    /// read-ahead. That is deleted once the reader has stopped, or, when the
    /// application was killed, as a client next opens the directory. The file
    /// list of each bundle a reader read from stays, so it is paid for once.
    pub data_dir: String,
    /// The JSON-RPC endpoint of the chain the nodes are registered on.
    pub governance_rpc_url: String,
    /// Its chain id.
    pub governance_chain_id: u64,
    /// The address of its `OperatorRegistry` contract.
    pub operator_registry: String,
    /// The JSON-RPC endpoint of the chain the paying pool is on.
    pub payment_rpc_url: String,
    /// Its chain id.
    pub payment_chain_id: u64,
    /// The address of its `PaymentPool` contract.
    pub payment_pool: String,
    /// The iroh relays to dial nodes through. Empty uses iroh's own.
    #[uniffi(default = [])]
    pub relay_urls: Vec<String>,
    /// The most to pay a node for a MiB, in micro-USDC, from 1 to 1000. `None`
    /// is 20, about 0.019 USDC for a GB and twice the default price of a node.
    /// 1000 accepts any price. Content that every node sells for more fails
    /// with [`GetError::PriceLimit`]. A file of a bundle that every node sells
    /// for more is one of [`GetError::Files`], with the price in its reason.
    #[uniffi(default = None)]
    pub max_rate_per_mb: Option<u64>,
    /// The slowest node to stay with, in bytes of content per second. 0 is an
    /// error. When only one node still delivers, its last 30 seconds were below
    /// this, and another one can take over, the rest of the content moves to
    /// that one. A standby node or an origin takes over only once the slow node
    /// was alone for 30 seconds. Each node gives way at most once per attempt at
    /// a blob. In a bundle this applies only while the whole download is below
    /// the value. `None` stays with a slow node that is alone.
    #[uniffi(default = None)]
    pub min_throughput_bps: Option<u64>,
    /// What a download that pays with [`Funds::Own`] deposits into its key's
    /// pool, in micro-USDC. `None` is 10 USDC. It tops the pool up to this as
    /// it spends, so this limits no download's cost. Keep it at least 1.25
    /// times the sum of a node's floor (1 USDC by default) and the price of one
    /// MiB: a node refuses a pool that is down to its floor, and a shortfall
    /// under a fifth of this deposit is not topped up.
    #[uniffi(default = None)]
    pub deposit: Option<u64>,
    /// The address of the `OriginAssignment` contract, on the chain the nodes
    /// are registered on. With it, a download whose URI names a namespace
    /// asks that namespace's origins once no node serves it. `None` leaves
    /// that fallback out.
    #[uniffi(default = None)]
    pub origin_assignment: Option<String>,
}

impl TryFrom<ClientConfig> for Settings {
    type Error = GetError;

    fn try_from(config: ClientConfig) -> Result<Self, GetError> {
        let pool = Deployment {
            chain_id: config.payment_chain_id,
            payment_pool: parse("payment_pool", &config.payment_pool)?,
        };
        let chain = ChainConfig::new(
            GovernanceChain {
                rpc_url: config.governance_rpc_url,
                chain_id: config.governance_chain_id,
                operator_registry: parse("operator_registry", &config.operator_registry)?,
                origin_assignment: config
                    .origin_assignment
                    .as_deref()
                    .map(|address| parse("origin_assignment", address))
                    .transpose()?,
            },
            vec![PaymentPoolChain {
                rpc_url: config.payment_rpc_url,
                deployment: pool,
            }],
        )
        .map_err(|err| GetError::other(&err))?;
        if config.deposit == Some(0) {
            return Err(invalid("deposit", "a pool takes no deposit of 0"));
        }
        Ok(Self {
            chain,
            pool,
            data_dir: config.data_dir.into(),
            relays: config
                .relay_urls
                .iter()
                .map(|url| parse("relay_urls", url))
                .collect::<Result<_, _>>()?,
            max_rate_per_mb: config
                .max_rate_per_mb
                .map_or(Ok(DEFAULT_MAX_RATE_PER_MB), |rate| {
                    check_max_rate_per_mb(rate).map_err(|why| invalid("max_rate_per_mb", why))
                })?,
            min_throughput_bps: config
                .min_throughput_bps
                .map(|target| {
                    NonZeroU64::new(target).ok_or_else(|| {
                        invalid(
                            "min_throughput_bps",
                            "0 is not a speed; leave it out to keep a slow node",
                        )
                    })
                })
                .transpose()?,
            deposit: U256::from(
                config
                    .deposit
                    .unwrap_or(DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC),
            ),
        })
    }
}

/// `text` as the value of `setting`.
fn parse<T: FromStr<Err: Display>>(setting: &str, text: &str) -> Result<T, GetError> {
    text.parse().map_err(|e| invalid(setting, e))
}

/// The error of a `setting` that is wrong because of `why`.
fn invalid(setting: &str, why: impl Display) -> GetError {
    GetError::InvalidArgument {
        reason: format!("{setting}: {why}"),
    }
}

/// `key` as the key that pays.
fn parse_key(key: &[u8]) -> Result<Arc<PrivateKeySigner>, GetError> {
    // `from_slice` would pad one that is a few bytes short into another key.
    B256::try_from(key)
        .ok()
        .and_then(|key| PrivateKeySigner::from_bytes(&key).ok())
        .map(Arc::new)
        // The cause is left out: it is about a secret.
        .ok_or_else(|| invalid("key", "not a 32-byte secp256k1 private key"))
}

/// The Ethereum address of `key`, a secp256k1 private key of 32 bytes. A
/// publisher's backend issues a capability to this address, and
/// [`Funds::Own`] spends the USDC it holds.
#[uniffi::export]
pub fn address_of(key: &[u8]) -> Result<String, GetError> {
    Ok(parse_key(key)?.address().to_string())
}

/// `token` as the capability it holds.
fn parse_capability(token: &str) -> Result<SignedCapability, GetError> {
    CapabilityGrant::from_token(token)
        .map(|grant| grant.to_signed_capability())
        .map_err(|e| invalid("capability", e))
}

/// Whose money pays for a download.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum Funds {
    /// A publisher's: its pool pays, up to the cap of a capability.
    Capability {
        /// The publisher's `dcap1:` token for the key that pays.
        token: String,
    },
    /// The key's own USDC. The download **spends it**: it deposits
    /// [`ClientConfig::deposit`] into a pool of the key's and tops it up as
    /// needed, and the key pays the gas. What a deposit does not spend stays in
    /// the pool, and later downloads use it.
    Own,
}

/// Why a client or a download failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum GetError {
    /// The download or reader was cancelled, or its client shut down. Starting
    /// a download again resumes it. A new reader starts from nothing.
    #[error("the download was cancelled")]
    Cancelled,
    /// A setting or an argument is wrong. The same call fails again.
    #[error("{reason}")]
    InvalidArgument {
        /// Which one, and why.
        reason: String,
    },
    /// Another download or reader pays with the key of a swap, has paid with
    /// it, or waits for it. The swap works once that one has ended.
    #[error("another download pays with this key")]
    KeyInUse,
    /// Another client is using the data directory.
    #[error("another client is using this data directory")]
    Busy,
    /// The capability is spent, expired or refused. Starting the download again
    /// with a new one resumes it. A reader takes a new one by
    /// [`BlobReader::swap`], and the next read goes on.
    #[error("{reason}")]
    NewCapability {
        /// What the nodes refused.
        reason: String,
    },
    /// The nodes refuse the publisher's pool, although the capability covers
    /// the download: the pool is short of funds or closed, or another client
    /// of the key spent the capability. The publisher tops the pool up, or
    /// issues a new capability.
    #[error("{reason}")]
    PublisherPool {
        /// What the nodes refused.
        reason: String,
    },
    /// The key's own USDC does not pay: it holds too little for the deposit, it
    /// has no ETH for the gas, or the nodes refuse its pool, as when
    /// [`ClientConfig::deposit`] is too small for them.
    #[error("{reason}")]
    OwnFunds {
        /// What the key lacks.
        reason: String,
    },
    /// Every node and origin that has the content asks for more than
    /// [`ClientConfig::max_rate_per_mb`]. A client with a higher limit resumes
    /// the download. A bundle fails with it only for its list of files: a file is
    /// one of [`Self::Files`].
    #[error("{reason}")]
    PriceLimit {
        /// The lowest price seen, the limit, and why other nodes did not serve.
        reason: String,
        /// The lowest price seen for a MiB, in micro-USDC. A limit of this much
        /// accepts it.
        lowest_quote: u64,
        /// The client's limit for a MiB, in micro-USDC.
        limit: u64,
    },
    /// No byte arrived for 10 minutes, as when no node has the content.
    /// Starting the download again resumes it, and the next read of a reader
    /// tries again.
    #[error("{reason}")]
    NoProgress {
        /// What went wrong.
        reason: String,
    },
    /// A deposit of the key's own USDC was sent, and it is not known to have
    /// arrived. The key's next download on the same client waits up to a
    /// minute for it. It deposits again only once that deposit has arrived or
    /// is lost, and otherwise fails the same way. A client opened anew does
    /// not know of it. It comes
    /// before any other result, so the content can be in place.
    #[error("{reason}")]
    DepositUnconfirmed {
        /// The deposit.
        reason: String,
    },
    /// These files failed, and every other file is in place. Starting the
    /// download again retries them.
    #[error("{} of the files failed", .files.len())]
    Files {
        /// The files that failed.
        files: Vec<FileFailure>,
    },
    /// Anything else.
    #[error("{reason}")]
    Other {
        /// What went wrong.
        reason: String,
    },
}

/// One file of a bundle that could not be downloaded.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FileFailure {
    /// Its path in the bundle.
    pub path: String,
    /// Why.
    pub reason: String,
}

/// A capability that is about to stop paying for its download.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct RunningLow {
    /// What it can still pay, in micro-USDC.
    pub headroom: u64,
    /// What the rest of the download costs, at the highest price of a node, in
    /// micro-USDC. A capability's cap counts what the key has spent already, so
    /// raise the old cap by more than this: payment runs a little ahead of
    /// delivery. For a reader it is the cost from where it reads to
    /// the end of the file, also when the application reads less.
    pub projected_need: u64,
    /// When it expires, in Unix seconds.
    pub expires_at: u64,
}

/// A payment pool of the paying key that no longer takes deposits, and the
/// pool that replaces it. A download pays out of the key's current pool. When
/// that one is closing or closed, or the chain has no record of it, the
/// download adopts another open pool of the key or opens one. That happens as
/// the download starts, or when a top-up is refused partway.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct PoolReplaced {
    /// The pool that no longer takes deposits, as `0x` and 64 hex digits. It
    /// may still hold USDC, which the key's owner reclaims on chain once its
    /// dispute window ends.
    pub closed: String,
    /// The pool the download pays out of instead, adopted or opened, in the
    /// same form.
    pub opened: String,
}

impl From<&decdn_client::PoolReplaced> for PoolReplaced {
    fn from(replaced: &decdn_client::PoolReplaced) -> Self {
        Self {
            closed: replaced.closed.to_string(),
            opened: replaced.opened.to_string(),
        }
    }
}

/// Why the application could not answer a [`FundingListener`] call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum ListenerError {
    /// It failed.
    #[error("{reason}")]
    Failed {
        /// Why.
        reason: String,
    },
}

/// An exception the application did not declare.
impl From<uniffi::UnexpectedUniFFICallbackError> for ListenerError {
    fn from(e: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed { reason: e.reason }
    }
}

/// Hears what a download meets that the application may act on: a capability
/// that runs low, a pool of the key that is replaced, and a fault that does
/// not end the download by itself. The application implements it.
///
/// Each call runs on a thread other than the download's. A call that fails is
/// ignored. Calls of different methods can come in any order, and two calls
/// can run at the same time, so the listener must be thread-safe.
#[uniffi::export(with_foreign)]
pub trait FundingListener: Send + Sync {
    /// The capability's cap or time runs out, or the nodes refuse it. Get one
    /// with a higher cap and a later expiry from the publisher's backend, and
    /// hand it to [`Download::swap`] or [`BlobReader::swap`], here or later.
    ///
    /// It is called once for each capability, and the download goes on
    /// meanwhile. Once nothing is left to pay with, the download waits a
    /// minute for the swap and then fails with [`GetError::NewCapability`]. Of
    /// a reader, only the read that waits fails. It is never called with
    /// [`Funds::Own`].
    fn running_low(&self, event: RunningLow) -> Result<(), ListenerError>;

    /// The key's pool `event.closed` no longer takes deposits, so the download
    /// pays out of `event.opened`, which it adopted or opened. The closed pool
    /// may still hold USDC to reclaim.
    /// It is called once for each replacement, in the order they were made,
    /// as the download or reader ends, also when it fails or is cancelled. It
    /// is called only with [`Funds::Own`]: a publisher's pool is the
    /// publisher's to replace.
    ///
    /// The calls at the end of a download run one after another. The download
    /// waits up to 10 seconds for them, and then ends while they go on. So a
    /// call that waits for its own download or client holds it up for 10
    /// seconds at most.
    /// A process that exits before the download ends does not hear of it.
    fn pool_replaced(&self, event: PoolReplaced) -> Result<(), ListenerError>;

    /// The download met a fault that does not end it by itself. `message` says
    /// what it was. The download can still fail later, as when its key runs out
    /// of USDC: its result says so. A cached file list of a bundle that cannot be read or
    /// written is told at once, and the download goes on meanwhile. A file
    /// whose size differs from what its bundle declares is told as the
    /// download ends. So is a key too short of USDC to top its pool up. Those
    /// come after each [`Self::pool_replaced`], and the download waits for
    /// them as it does for those.
    fn warning(&self, message: String) -> Result<(), ListenerError>;
}

/// How far a download is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct Progress {
    /// The verified bytes. Those of a bundle's files that were already in
    /// place count once the download succeeds, if `total` is known.
    pub received: u64,
    /// The bytes of the whole download, once known. A bundle's are the sizes
    /// its manifest declares, if it does.
    pub total: Option<u64>,
}

/// Downloads `decdn:` URIs. The downloads of one key run one at a time, in the
/// order they were started, and those of different keys run at once. A bundle
/// fetches several files at once. A [`BlobReader`] counts as a download for as
/// long as it is open.
///
/// End with `shutdown`. A Python interpreter that exits with a client open can
/// crash.
#[derive(Debug, uniffi::Object)]
pub struct Client {
    jobs: mpsc::UnboundedSender<Job>,
    closed: CancellationToken,
    done: CancellationToken,
    /// The keys its downloads pay with.
    keys: Arc<Locks<Address>>,
    /// Stops the worker of a client nothing names any more.
    _on_drop: DropGuard,
}

#[uniffi::export]
impl Client {
    /// Open a client. Nothing is downloaded or paid until the first `get` or `stream`.
    #[uniffi::constructor]
    pub async fn open(config: ClientConfig) -> Result<Arc<Self>, GetError> {
        Self::open_under(config, &Halt::default()).await
    }

    /// Start a download of the `decdn:` URI `uri`. It waits for every download
    /// and reader started before it with the same `key`. Two downloads into the
    /// same `out` never run at once, and either can go first.
    ///
    /// A blob lands at the file `out`, and replaces a file or a link that is
    /// there. A bundle, or one file of a bundle, lands in the directory `out` at its
    /// path in the bundle. It keeps hidden state there, and replaces the files
    /// of another bundle, such as an older version. It fails before it replaces
    /// a file that did not come from a bundle, or that changed since.
    ///
    /// `key` is the secp256k1 private key that pays, 32 bytes, and `funds` is
    /// whose money it pays with. `listener` hears of a capability that runs
    /// low, of a pool of the key that is replaced, and of a fault that does not
    /// end the download by itself. Without one, the application learns of
    /// none of them.
    ///
    /// Use a key with one client at a time: two clients on one capability
    /// spoil each other's payments.
    #[uniffi::method(default(listener = None))]
    pub fn get(
        self: Arc<Self>,
        uri: &str,
        out: String,
        key: &[u8],
        funds: Funds,
        listener: Option<Arc<dyn FundingListener>>,
    ) -> Result<Arc<Download>, GetError> {
        let uri: DecdnUri = parse("uri", uri)?;
        let handle = self.handle(key, funds)?;
        // A client that is shut down drops the job, which cancels it.
        let _ = handle.client.jobs.send(Job {
            uri,
            work: Work::Files { out: out.into() },
            listener,
            state: Arc::clone(&handle.state),
        });
        Ok(Arc::new(Download { handle }))
    }

    /// Read the `decdn:` URI `uri` at any offset, for a player or a file view.
    /// It names a blob or one file of a bundle.
    ///
    /// `key`, `funds` and `listener` are as in [`Self::get`], and so is the
    /// wait for what was started before with the same `key`: an open reader
    /// holds its key until it is released or cancelled. To read two files at
    /// once, use two keys.
    ///
    /// The reader pays for what is read and for up to `read_ahead` bytes past
    /// it, 16 MiB by default and 1 MiB at least, and stops there until the next
    /// read. Before the first one it pays only for the file list of a bundle
    /// that no reader has read from yet. Each read elsewhere starts another
    /// read-ahead. One in the middle of a fetch also loses what is paid for and
    /// not stored yet: up to `read_ahead` bytes, paid for again if read later.
    #[uniffi::method(default(listener = None, read_ahead = None))]
    pub fn stream(
        self: Arc<Self>,
        uri: &str,
        key: &[u8],
        funds: Funds,
        listener: Option<Arc<dyn FundingListener>>,
        read_ahead: Option<u64>,
    ) -> Result<Arc<BlobReader>, GetError> {
        let uri: DecdnUri = parse("uri", uri)?;
        if matches!(uri.target, UriTarget::Bundle) {
            return Err(invalid(
                "uri",
                "it names a whole bundle, not one of its files",
            ));
        }
        let handle = self.handle(key, funds)?;
        let (reads, queue) = mpsc::channel(1);
        // A client that is shut down drops the job, which cancels it.
        let _ = handle.client.jobs.send(Job {
            uri,
            work: Work::Stream {
                reads: Some(queue),
                read_ahead,
            },
            listener,
            state: Arc::clone(&handle.state),
        });
        Ok(Arc::new(BlobReader { handle, reads }))
    }

    /// Cancel every download and reader and stop, which can take up to a
    /// minute. Once this returns, another client can open the data directory.
    pub async fn shutdown(&self) {
        self.closed.cancel();
        self.done.cancelled().await;
    }
}

impl Client {
    /// [`Self::open`] a client that `halt` stops.
    pub async fn open_under(config: ClientConfig, halt: &Halt) -> Result<Arc<Self>, GetError> {
        let (jobs, queue) = mpsc::unbounded_channel();
        let (closed, done) = (halt.halted().child_token(), CancellationToken::new());
        let on_drop = closed.clone().drop_guard();
        worker::start(
            config.try_into()?,
            queue,
            closed.clone(),
            done.clone(),
            halt,
        )
        .await?;
        Ok(Arc::new(Self {
            jobs,
            closed,
            done,
            keys: Arc::default(),
            _on_drop: on_drop,
        }))
    }

    /// A job of this client that `key` pays for.
    fn handle(self: Arc<Self>, key: &[u8], funds: Funds) -> Result<Handle, GetError> {
        let payment = Payment::new(key, funds, &self.keys)?;
        Ok(Handle {
            state: Arc::new(State::new(self.closed.child_token(), payment)),
            client: self,
        })
    }
}

/// The application's hold on one job of a [`Client`]. Dropping it cancels the
/// job.
#[derive(Debug)]
struct Handle {
    state: Arc<State>,
    /// Keeps the client running: a garbage collector may release the
    /// application's own reference as soon as the job has started.
    client: Arc<Client>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.state.cancel();
    }
}

/// One download of a [`Client`]. Releasing it cancels the download.
#[derive(Debug, uniffi::Object)]
pub struct Download {
    handle: Handle,
}

#[uniffi::export]
impl Download {
    /// How far the download is.
    #[must_use]
    pub fn progress(&self) -> Progress {
        self.handle.state.progress()
    }

    /// Stop the download. [`Self::wait`] returns once it has stopped, which
    /// can take up to a minute. What reached the disk is kept, and the same
    /// `get` resumes from it.
    pub fn cancel(&self) {
        self.handle.state.cancel();
    }

    /// The download's result, once it ends. Cancelling the wait leaves the
    /// download running: [`Self::cancel`] stops it.
    ///
    /// A download fails with [`GetError::NoProgress`] after 10 minutes without
    /// a new byte, as when no node has its content, and those of its key started
    /// after it wait until then.
    pub async fn wait(&self) -> Result<(), GetError> {
        self.handle.state.ended().await
    }

    /// Pay with `capability` for `key` from now on. A capability for the same
    /// key must raise the cap or the expiry of the one before it, and lower
    /// neither. What the key has spent counts against its cap. The key before it
    /// stays in use until this download ends.
    ///
    /// Fails with [`GetError::KeyInUse`] for a key that another download or
    /// reader uses, which can work later. It never works for a download that
    /// pays with [`Funds::Own`], which fails with
    /// [`GetError::InvalidArgument`], or for one that has ended, which fails
    /// with [`GetError::Other`].
    pub fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        self.handle.state.payment.swap(key, capability)
    }
}

/// Reads one blob of a [`Client`] at any offset. End with [`Self::finish`].
/// Releasing it ends it too, but hides a deposit that may not have arrived.
/// What it fetched is deleted either way.
#[derive(Debug, uniffi::Object)]
pub struct BlobReader {
    handle: Handle,
    reads: mpsc::Sender<BlobRead>,
}

#[uniffi::export]
impl BlobReader {
    /// The blob's size, in bytes. It waits and fails as [`Self::read`] does.
    pub async fn size(&self) -> Result<u64, GetError> {
        Ok(self.part(0, 0).await?.total_bytes)
    }

    /// Up to `max_bytes` verified bytes from `offset`: at least one, and none
    /// only at or past the end or for a `max_bytes` of 0. It returns the first
    /// that are there, at most 1 MiB, so read on from where they end.
    ///
    /// Reads are answered one at a time. Reading on is fast, as the next bytes
    /// are fetched ahead. A read elsewhere fetches from there. It leaves out
    /// what lies between, unless that is about 1 MiB or less. Bytes read before are read again for free, also
    /// when no node can be reached or paid.
    ///
    /// A read first waits for what was started before the reader with its key.
    /// It fails with [`GetError::NoProgress`] after 10 minutes without a new
    /// byte, as when no node has the content. Cancelling a read loses nothing,
    /// but the reader still fetches what it asked for, and the read-ahead.
    ///
    /// A read that fails does not end the reader, and the next one tries again:
    /// after [`GetError::NewCapability`], [`Self::swap`] first. A reader that
    /// was cancelled, that left a deposit unconfirmed, or that could not start
    /// has ended. It gives every read the same error, and refuses a swap: open
    /// another. One that could not get the file list of its bundle, as when the
    /// capability does not pay for it, could not start.
    pub async fn read(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, GetError> {
        if max_bytes == 0 {
            return Ok(Vec::new());
        }
        Ok(self.part(offset, max_bytes).await?.bytes.into())
    }

    /// Pay with `capability` for `key` from now on, as [`Download::swap`]
    /// does.
    pub fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        self.handle.state.payment.swap(key, capability)
    }

    /// End the reader, and the reads that wait on it. It lets go of its key and
    /// its disk space once it has stopped, which can take up to a minute:
    /// [`Self::finish`] waits for that.
    pub fn cancel(&self) {
        self.handle.state.cancel();
    }

    /// End the reader as [`Self::cancel`] does, and wait until it has stopped.
    /// Fails with what ended the reader before, or with
    /// [`GetError::DepositUnconfirmed`] when it left a deposit in doubt.
    pub async fn finish(&self) -> Result<(), GetError> {
        self.cancel();
        match self.handle.state.ended().await {
            Err(GetError::Cancelled) => Ok(()),
            result => result,
        }
    }
}

impl BlobReader {
    async fn part(&self, offset: u64, max_bytes: u32) -> Result<BlobPart, GetError> {
        let (reply, answer) = oneshot::channel();
        let read = BlobRead {
            offset,
            max_len: usize::try_from(max_bytes).unwrap_or(usize::MAX),
            reply,
        };
        if self.reads.send(read).await.is_ok()
            && let Ok(answer) = answer.await
        {
            return answer.map_err(|err| {
                let err = GetError::of(&err);
                let in_doubt = self.handle.state.deposit_in_doubt(Some(&err));
                in_doubt.unwrap_or(err)
            });
        }
        // The reader has ended, or is about to.
        self.handle.state.ended().await?;
        Err(GetError::Cancelled)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
