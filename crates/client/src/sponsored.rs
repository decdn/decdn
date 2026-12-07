//! A client whose downloads a publisher pays for.
//!
//! An application that embeds a [`SponsoredClient`] owns no pool and holds no
//! USDC. Its publisher runs a pool and a backend that signs capabilities (the
//! `decdn` CLI's `sponsor` command). The client makes a throwaway key, asks
//! the application for a `dcap1:` capability token issued to that key
//! ([`TokenSource`]), and pays the nodes with it. When the capability runs
//! out it makes a new key, asks again, and goes on from the bytes it has.
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use alloy::primitives::Address;
//! use decdn_client::sponsored::{
//!     BoxError, PullRequest, SponsoredClient, SponsoredConfig, TokenSource,
//! };
//!
//! /// Asks the publisher's backend.
//! struct Backend;
//!
//! #[async_trait::async_trait]
//! impl TokenSource for Backend {
//!     async fn token(&self, address: Address) -> Result<String, BoxError> {
//!         todo!("POST {address} to the backend, and return its dcap1: token")
//!     }
//! }
//!
//! async fn download(config: SponsoredConfig) -> Result<(), Box<dyn std::error::Error>> {
//!     let client = SponsoredClient::open(config, Arc::new(Backend)).await?;
//!     let uri = "decdn:1111111111111111111111111111111111111111111111111111111111111111/".parse()?;
//!     let pull = client.pull(PullRequest::new(uri, "downloads"));
//!     pull.wait().await?;
//!     client.close().await;
//!     Ok(())
//! }
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::Address;
use iroh::RelayUrl;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::FundingNeeded;
use crate::bundle::EntryFailure;
use crate::session::{DiscoveryOptions, GovernanceChain, PaymentPoolChain};
use crate::uri::DecdnUri;

mod asking;
mod keyring;
mod pull;
mod state;

use state::{Job, PullState};

/// Any error an application's [`TokenSource`] fails with.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why a [`SponsoredClient`] or one of its pulls failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SponsoredError {
    /// The pull was cancelled, or its client closed. A later pull of the same
    /// URI into the same directory resumes.
    #[error("the pull was cancelled")]
    Cancelled,
    /// Another client has the data directory open.
    #[error("another client is using this data directory")]
    Busy,
    /// The application's [`TokenSource`] failed.
    #[error("the application could not get a capability token: {0}")]
    Token(String),
    /// The application's token does not pay for this client's key on the
    /// configured payment pool.
    #[error("the capability token cannot pay: {0}")]
    BadToken(String),
    /// No node serves the pull at its funding. For
    /// [`FundingNeeded::PublisherPool`], only the publisher can fix it.
    #[error(transparent)]
    Funding(FundingNeeded),
    /// These files failed, and every other file is in place. A later pull
    /// retries them.
    #[error("{}", first_failure(.0))]
    Entries(Vec<EntryFailure>),
    /// Anything else, with secrets redacted.
    #[error("{0}")]
    Other(String),
}

/// The first of `failures`, and how many more there are.
fn first_failure(failures: &[EntryFailure]) -> String {
    let Some((EntryFailure { path, error }, more)) = failures.split_first() else {
        return "no file failed".to_owned();
    };
    match more.len() {
        0 => format!("{path}: {error}"),
        1 => format!("{path}: {error} (and 1 more file failed)"),
        more => format!("{path}: {error} (and {more} more files failed)"),
    }
}

/// Where a [`SponsoredClient`] gets its capability tokens.
#[async_trait::async_trait]
pub trait TokenSource: Send + Sync {
    /// The `dcap1:` token of a capability issued to `address`, from the
    /// application's backend.
    ///
    /// The client calls it for a key that has paid for nothing yet. It calls
    /// it again for the same address when the call failed or was dropped, or
    /// when it could not check the token on-chain, so the backend must be able
    /// to answer for one address twice. After a token it refuses
    /// ([`SponsoredError::BadToken`]), it asks for a new address. A pull waits
    /// as long as the call takes, and a cancelled pull drops it.
    async fn token(&self, address: Address) -> Result<String, BoxError>;
}

/// The network a [`SponsoredClient`] downloads from, and where it keeps its
/// state.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SponsoredConfig {
    /// The chain the nodes are registered on.
    pub governance: GovernanceChain,
    /// The payment pool contract the publisher's pool is on.
    pub pool: PaymentPoolChain,
    /// The directory of the client's key and payment records. Let the client
    /// create it, and keep nothing else there: on Unix it refuses a symlink,
    /// and a directory that other users can access. Use one for each
    /// publisher: a capability pays from one publisher's pool.
    ///
    /// The key is not encrypted. Keep the directory in private storage, and
    /// out of backups: a copy on another device pays with the same key, and
    /// the two spoil each other's payments.
    pub data_dir: PathBuf,
    /// The iroh relays to dial nodes through. Empty uses iroh's own.
    pub relays: Vec<RelayUrl>,
    /// How a pull finds the nodes that hold its content.
    pub discovery: DiscoveryOptions,
    /// The most to pay a node for a MiB, in micro-USDC. A pull leaves out a
    /// node that asks more. `0` sets no limit.
    pub max_rate_per_mb: u64,
}

impl SponsoredConfig {
    /// A config with no relays of its own, no price limit, and the default
    /// discovery with a registry read bounded by 30 seconds.
    #[must_use]
    pub fn new(
        governance: GovernanceChain,
        pool: PaymentPoolChain,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            governance,
            pool,
            data_dir: data_dir.into(),
            relays: Vec::new(),
            discovery: DiscoveryOptions {
                registry_timeout: Duration::from_secs(30),
                ..DiscoveryOptions::default()
            },
            max_rate_per_mb: 0,
        }
    }
}

/// A client whose downloads a publisher pays for. See the [module
/// docs](self).
///
/// It runs on a thread of its own, so it works from any async runtime or from
/// none. Its pulls run one at a time, in the order they were started: two
/// pulls under one key would race its voucher totals. Dropping the client
/// cancels what still runs.
pub struct SponsoredClient {
    jobs: mpsc::UnboundedSender<Job>,
    /// Stops the thread.
    closing: CancellationToken,
    /// Fired once the thread has stopped.
    stopped: CancellationToken,
}

impl std::fmt::Debug for SponsoredClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SponsoredClient").finish_non_exhaustive()
    }
}

impl SponsoredClient {
    /// Open a client, which gets its capability tokens from `tokens`. Nothing
    /// is asked or downloaded until the first [`Self::pull`].
    ///
    /// # Errors
    ///
    /// [`SponsoredError::Busy`] when another client has `config.data_dir`
    /// open, or [`SponsoredError::Other`] when the directory cannot be used.
    pub async fn open(
        config: SponsoredConfig,
        tokens: Arc<dyn TokenSource>,
    ) -> Result<Self, SponsoredError> {
        let (jobs, queue) = mpsc::unbounded_channel();
        let (ready, opened) = oneshot::channel();
        let client = Self {
            jobs,
            closing: CancellationToken::new(),
            stopped: CancellationToken::new(),
        };
        let closing = client.closing.clone();
        let stopped = client.stopped.clone().drop_guard();
        std::thread::Builder::new()
            .name("decdn-sponsored".to_owned())
            .spawn(move || {
                // Declared first, so it drops after all that `run` holds.
                let _stopped = stopped;
                pull::run(config, tokens, queue, &closing, ready);
            })
            .map_err(other)?;
        opened.await.unwrap_or_else(|_| {
            Err(SponsoredError::Other("the client did not start".to_owned()))
        })?;
        Ok(client)
    }

    /// Start a pull, after every pull started before it.
    #[must_use = "dropping the handle cancels the pull"]
    pub fn pull(&self, request: PullRequest) -> SponsoredPull {
        let state = PullState::new(self.closing.child_token());
        // A job the thread no longer takes ends as it drops.
        let _ = self.jobs.send(Job {
            request,
            state: Arc::clone(&state),
        });
        // A job sent while the thread drops its queue can stay in it.
        if self.closing.is_cancelled() {
            state.cancel();
        }
        SponsoredPull { state }
    }

    /// Cancel every pull and stop. Once this returns, another client can open
    /// the data directory.
    pub async fn close(&self) {
        self.closing.cancel();
        self.stopped.cancelled().await;
    }
}

impl Drop for SponsoredClient {
    fn drop(&mut self) {
        self.closing.cancel();
    }
}

/// One pull of a [`SponsoredClient`]. Dropping it cancels the pull.
#[derive(Debug)]
pub struct SponsoredPull {
    state: Arc<PullState>,
}

impl SponsoredPull {
    /// How far the pull is.
    #[must_use]
    pub fn progress(&self) -> Progress {
        self.state.progress()
    }

    /// Stop the pull. [`Self::wait`] returns once it has stopped. What reached
    /// the disk is kept, which can be a few MiB less than was received, and a
    /// later pull of the same URI into the same directory resumes from it.
    pub fn cancel(&self) {
        self.state.cancel();
    }

    /// The pull's result, once it ends. Dropping the wait leaves the pull
    /// running: [`Self::cancel`] stops it.
    ///
    /// A pull fails after 10 minutes without a new byte, as when no node has
    /// its content, and the pulls started after it wait until then. The wait
    /// for a token does not count.
    ///
    /// # Errors
    ///
    /// Why the pull failed.
    pub async fn wait(&self) -> Result<Summary, SponsoredError> {
        self.state.ended().await
    }
}

impl Drop for SponsoredPull {
    fn drop(&mut self) {
        self.state.cancel();
    }
}

/// What a pull downloads, and where to.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PullRequest {
    /// A blob, a bundle, or one file of a bundle.
    pub uri: DecdnUri,
    /// The directory the files land in. A pull replaces a file of the same
    /// name there, and keeps its own state there in hidden files, so use one
    /// the application owns.
    pub out_dir: PathBuf,
    /// The name a blob or one file of a bundle lands at, directly in
    /// `out_dir`. Without one, a blob lands at its hash, and a file of a
    /// bundle at its path in the bundle. A whole bundle takes none.
    pub file_name: Option<String>,
}

impl PullRequest {
    /// A pull of `uri` into `out_dir`.
    #[must_use]
    pub fn new(uri: DecdnUri, out_dir: impl Into<PathBuf>) -> Self {
        Self {
            uri,
            out_dir: out_dir.into(),
            file_name: None,
        }
    }
}

/// What a pull is doing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Phase {
    /// Waiting for the client's earlier pulls.
    #[default]
    Queued,
    /// Finding the nodes, and fetching a bundle's list of files, until the
    /// first bytes of a file arrive.
    Finding,
    /// Waiting for the application's [`TokenSource`].
    AwaitingToken,
    /// Downloading.
    Downloading,
    /// Ended, with a success or an error.
    Done,
}

/// How far a pull is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Progress {
    /// What the pull is doing.
    pub phase: Phase,
    /// The verified bytes of its files. Those already in place count once the
    /// pull succeeds, if `total` is known.
    pub received: u64,
    /// The bytes of its files, once known: as the bundle declares them, or
    /// else as the nodes prove them. A file the bundle declares no size for
    /// can be missing from it, and a lone blob that was already in place
    /// never gets one. A blob that lands at several paths counts once.
    pub total: Option<u64>,
    /// The files it has downloaded. Those already in place count once the
    /// pull succeeds, and only then is every file in place.
    pub files_done: u64,
    /// How many files it lands, once known.
    pub files_total: Option<u64>,
}

/// What a pull that succeeded did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Summary {
    /// The files in place, those already there included.
    pub files: u64,
    /// The bytes downloaded for files that were not there.
    pub downloaded_bytes: u64,
    /// The bytes of those files that an interrupted download had left, from
    /// an earlier pull or from before a new capability. Never part of
    /// `downloaded_bytes`.
    pub resumed_bytes: u64,
}

/// How long a pull waits for the payment chain's RPC to answer.
const CHAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// What `reads` of the payment chain give.
///
/// # Errors
///
/// They take longer than [`CHAIN_TIMEOUT`].
async fn in_time<T>(reads: impl Future<Output = T>) -> anyhow::Result<T> {
    tokio::time::timeout(CHAIN_TIMEOUT, reads)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "the payment chain's RPC did not answer within {}s",
                CHAIN_TIMEOUT.as_secs()
            )
        })
}

/// `err` as the funding it says is needed, or else as [`other`].
fn failed(err: anyhow::Error) -> SponsoredError {
    match err.downcast_ref::<FundingNeeded>() {
        Some(needed) => SponsoredError::Funding(*needed),
        None => other(err),
    }
}

/// `err` as a [`SponsoredError::Other`], with secrets redacted.
fn other(err: impl Into<anyhow::Error>) -> SponsoredError {
    SponsoredError::Other(decdn_common::redact::sanitize_err_chain(&err.into()))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
