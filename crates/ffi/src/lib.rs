//! [UniFFI](https://mozilla.github.io/uniffi-rs/) bindings for the deCDN
//! client SDK, for applications in Kotlin, Swift and Python: download a
//! `decdn:` URI to files, or read it at any offset, and pay the nodes that
//! serve it.
//!
//! The application holds the key that pays. With a capability token from a
//! publisher, the publisher's pool pays. Without one, the key's own USDC does.
//!
//! The bindings are generated from the built library:
//!
//! ```bash
//! cargo build -p decdn-ffi --features bindgen
//! target/debug/uniffi-bindgen generate --language python --out-dir out \
//!     target/debug/libdecdn_ffi.so
//! ```

use std::fmt::Display;
use std::str::FromStr;
use std::sync::Arc;

use alloy::primitives::{Address, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_client::bundle::{BlobPart, BlobRead};
use decdn_client::session::{ChainConfig, GovernanceChain, PaymentPoolChain};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::config::DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC;
use decdn_incentive::{CapabilityGrant, Deployment, SignedCapability};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::{CancellationToken, DropGuard};

mod deposits;
mod locks;
mod payment;
mod state;
mod worker;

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
    /// It also needs room for what each open [`BlobReader`] has read, which is
    /// deleted once the reader is released.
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
    /// The most to pay a node for a MiB, in micro-USDC. `0` sets no limit.
    #[uniffi(default = 0)]
    pub max_rate_per_mb: u64,
    /// What a download without a capability deposits into its key's pool, in
    /// micro-USDC. `None` is 10 USDC. It tops the pool up to this as it spends,
    /// so this limits no download's cost.
    #[uniffi(default = None)]
    pub deposit: Option<u64>,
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
            max_rate_per_mb: config.max_rate_per_mb,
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
    PrivateKeySigner::from_slice(key)
        .map(Arc::new)
        // The cause is left out: it is about a secret.
        .map_err(|_| invalid("key", "not a 32-byte secp256k1 private key"))
}

/// `token` as the capability it holds.
fn parse_capability(token: &str) -> Result<SignedCapability, GetError> {
    CapabilityGrant::from_token(token)
        .and_then(|grant| grant.to_signed_capability())
        .map_err(|e| invalid("capability", e))
}

/// Why a client or a download failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum GetError {
    /// The download was cancelled, or its client shut down. Starting it again
    /// resumes it.
    #[error("the download was cancelled")]
    Cancelled,
    /// A setting or an argument is wrong. The same call fails again.
    #[error("{reason}")]
    InvalidArgument {
        /// Which one, and why.
        reason: String,
    },
    /// Another client is using the data directory.
    #[error("another client is using this data directory")]
    Busy,
    /// The capability is spent, expired or refused. Another download with a
    /// new one resumes.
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
    /// has no ETH for the gas, or the nodes refuse its pool.
    #[error("{reason}")]
    OwnFunds {
        /// What the key lacks.
        reason: String,
    },
    /// No byte arrived for 10 minutes, as when no node has the content.
    /// Starting the download again resumes it.
    #[error("{reason}")]
    NoProgress {
        /// What went wrong.
        reason: String,
    },
    /// A deposit of the key's own USDC was sent, and it is not known to have
    /// arrived. The key's next download waits for it, up to a minute, before
    /// it deposits again. A client opened anew does not know of it.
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
    /// micro-USDC. A new capability must cover more: payment runs a little
    /// ahead of delivery.
    pub projected_need: u64,
    /// When it expires, in Unix seconds.
    pub expires_at: u64,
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

/// Hears that a download's capability runs low. The application implements it.
#[uniffi::export(with_foreign)]
pub trait FundingListener: Send + Sync {
    /// The capability's cap or time runs out, or the nodes refuse it. Get one
    /// with a higher cap and a later expiry from the publisher's backend, and
    /// hand it to [`Download::swap`], here or later.
    ///
    /// It is called once for each capability, on a thread of its own. The
    /// download goes on meanwhile. Once nothing is left to pay with, it waits a
    /// minute for the swap and then fails with [`GetError::NewCapability`]. A
    /// call that fails is ignored.
    fn running_low(&self, event: RunningLow) -> Result<(), ListenerError>;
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
    /// Open a client. Nothing is downloaded or paid until the first `get`.
    #[uniffi::constructor]
    pub async fn open(config: ClientConfig) -> Result<Arc<Self>, GetError> {
        let (jobs, queue) = mpsc::unbounded_channel();
        let (closed, done) = (CancellationToken::new(), CancellationToken::new());
        let on_drop = closed.clone().drop_guard();
        worker::start(config.try_into()?, queue, closed.clone(), done.clone()).await?;
        Ok(Arc::new(Self {
            jobs,
            closed,
            done,
            keys: Arc::default(),
            _on_drop: on_drop,
        }))
    }

    /// Start a download of the `decdn:` URI `uri`. It waits for every download
    /// started before it with the same `key` or into the same `out`.
    ///
    /// A blob lands at the file `out`, and replaces one that is there. A
    /// bundle, or one file of a bundle, lands in the directory `out` at its
    /// path in the bundle. It keeps hidden state there, and replaces the files
    /// of another bundle, such as an older version. It fails before it replaces
    /// a file that did not come from a bundle, or that changed since.
    ///
    /// `key` is the secp256k1 private key that pays, 32 bytes. `capability` is
    /// the publisher's `dcap1:` token for that key. Without one, the download
    /// **spends the key's own USDC**: it deposits [`ClientConfig::deposit`]
    /// into a pool of the key's and tops it up as needed, and the key pays the
    /// gas. What a deposit does not spend stays in the pool, and later
    /// downloads use it.
    ///
    /// Use a key with one client at a time: two clients on one capability
    /// spoil each other's payments.
    #[uniffi::method(default(capability = None, listener = None))]
    pub fn get(
        self: Arc<Self>,
        uri: &str,
        out: String,
        key: &[u8],
        capability: Option<String>,
        listener: Option<Arc<dyn FundingListener>>,
    ) -> Result<Arc<Download>, GetError> {
        let uri: DecdnUri = parse("uri", uri)?;
        let handle = self.handle(key, capability)?;
        // A client that is shut down drops the job, which cancels it.
        let _ = handle.client.jobs.send(Job {
            uri,
            work: Work::Files { out: out.into() },
            payment: Arc::clone(&handle.payment),
            listener,
            state: Arc::clone(&handle.state),
        });
        Ok(Arc::new(Download { handle }))
    }

    /// Read the `decdn:` URI `uri` at any offset, for a player or a file view.
    /// It names a blob or one file of a bundle.
    ///
    /// `key`, `capability` and `listener` are as in [`Self::get`], and so is the
    /// wait for what was started before with the same `key`: an open reader
    /// holds its key until it is released or cancelled. To read two files at
    /// once, use two keys.
    ///
    /// The reader pays for what is read and for up to `read_ahead` bytes past
    /// it, 16 MiB by default and 1 MiB at least, and stops there until the next
    /// read. Before the first one it pays only for the manifest of a bundle it
    /// has not read from yet.
    #[uniffi::method(default(capability = None, listener = None, read_ahead = None))]
    pub fn stream(
        self: Arc<Self>,
        uri: &str,
        key: &[u8],
        capability: Option<String>,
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
        let handle = self.handle(key, capability)?;
        let (reads, queue) = mpsc::channel(1);
        // A client that is shut down drops the job, which cancels it.
        let _ = handle.client.jobs.send(Job {
            uri,
            work: Work::Stream {
                reads: queue,
                read_ahead,
            },
            payment: Arc::clone(&handle.payment),
            listener,
            state: Arc::clone(&handle.state),
        });
        Ok(Arc::new(BlobReader { handle, reads }))
    }

    /// Cancel every download and reader and stop, which can take up to a minute. Once this
    /// returns, another client can open the data directory.
    pub async fn shutdown(&self) {
        self.closed.cancel();
        self.done.cancelled().await;
    }
}

impl Client {
    /// A job of this client that `key` pays for.
    fn handle(self: Arc<Self>, key: &[u8], capability: Option<String>) -> Result<Handle, GetError> {
        Ok(Handle {
            payment: Arc::new(Payment::new(key, capability, &self.keys)?),
            state: Arc::new(State::new(self.closed.child_token())),
            client: self,
        })
    }
}

/// The application's hold on one job of a [`Client`]. Dropping it cancels the
/// job.
#[derive(Debug)]
struct Handle {
    state: Arc<State>,
    payment: Arc<Payment>,
    /// Keeps the client running: a garbage collector may release the
    /// application's own reference as soon as the job has started.
    client: Arc<Client>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.state.cancel();
    }
}

impl Handle {
    /// Pay with `capability` for `key` from now on ([`Payment::swap`]).
    fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        if self.state.is_over() {
            // The job may still wait in the queue to be dropped.
            self.payment.release();
        }
        self.payment.swap(key, capability)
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
    /// neither. What the key has spent counts against its cap. Fails for a key
    /// that another download pays with or waits for, for a download that has
    /// ended, and for one without a capability, which pays by itself.
    pub fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        self.handle.swap(key, capability)
    }
}

/// Reads one blob of a [`Client`] at any offset. Releasing it ends it, and
/// deletes what it fetched.
#[derive(Debug, uniffi::Object)]
pub struct BlobReader {
    handle: Handle,
    reads: mpsc::Sender<BlobRead>,
}

#[uniffi::export]
impl BlobReader {
    /// The blob's size, in bytes.
    pub async fn size(&self) -> Result<u64, GetError> {
        Ok(self.part(0, 0).await?.total_bytes)
    }

    /// Up to `max_bytes` verified bytes from `offset`: at least one, and none
    /// only at or past the end. It returns the first that are there, at most
    /// 1 MiB, so read on from where they end.
    ///
    /// Reads are answered one at a time. Reading on is fast, as the next bytes
    /// are fetched ahead. A read elsewhere fetches from there, and leaves out
    /// what lies between. Bytes read before are read again for free.
    ///
    /// A read that fails does not end the reader, and the next one tries again:
    /// after [`GetError::NewCapability`], [`Self::swap`] first. A reader that
    /// could not start, that was cancelled, or that left a deposit unconfirmed
    /// has ended, and gives every read the same error. Cancelling a read is
    /// safe.
    pub async fn read(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, GetError> {
        if max_bytes == 0 {
            return Ok(Vec::new());
        }
        Ok(self.part(offset, max_bytes).await?.bytes.into())
    }

    /// Pay with `capability` for `key` from now on, as [`Download::swap`]
    /// does.
    pub fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        self.handle.swap(key, capability)
    }

    /// End the reader, and the reads that wait on it. It lets go of its key and
    /// its disk space once it has stopped, which can take up to a minute.
    pub fn cancel(&self) {
        self.handle.state.cancel();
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
            return answer.map_err(|err| GetError::of(&err));
        }
        // The reader has ended, or is about to.
        self.handle.state.ended().await?;
        Err(GetError::Cancelled)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
