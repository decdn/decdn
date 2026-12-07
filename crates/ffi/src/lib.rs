//! [UniFFI](https://mozilla.github.io/uniffi-rs/) bindings for the deCDN
//! client SDK: [`decdn_client::sponsored`], for applications in Kotlin, Swift
//! and Python. An application downloads to files, and its publisher pays.
//!
//! The bindings are generated from the built library:
//!
//! ```bash
//! cargo build -p decdn-ffi --features bindgen
//! target/debug/uniffi-bindgen generate --language python --out-dir out \
//!     target/debug/libdecdn_ffi.so
//! ```
//!
//! A Python application calls `uniffi_set_default_event_loop(loop)` first:
//! the client calls its [`TokenSource`] from a thread of its own, which has no
//! event loop. See [`SponsoredClient::open`].

use std::fmt::Display;
use std::str::FromStr;
use std::sync::Arc;

use alloy::primitives::Address;
use decdn_client::session::{GovernanceChain, PaymentPoolChain};
use decdn_client::sponsored;
use decdn_client::uri::DecdnUri;
use decdn_incentive::Deployment;

uniffi::setup_scaffolding!();

/// The network to download from, and where to keep the client's state.
#[derive(Debug, Clone, uniffi::Record)]
pub struct ClientConfig {
    /// The directory of the client's key and payment records. Let the client
    /// create it, and keep nothing else there: on Unix it refuses a symlink,
    /// and a directory that other users can access. Use one for each
    /// publisher.
    ///
    /// The key is not encrypted. Keep the directory in private storage, and
    /// out of backups: a copy on another device pays with the same key, and
    /// the two spoil each other's payments.
    pub data_dir: String,
    /// The JSON-RPC endpoint of the chain the nodes are registered on.
    pub governance_rpc_url: String,
    /// Its chain id.
    pub governance_chain_id: u64,
    /// The address of its `OperatorRegistry` contract.
    pub operator_registry: String,
    /// The JSON-RPC endpoint of the chain the publisher's pool is on.
    pub payment_rpc_url: String,
    /// Its chain id.
    pub payment_chain_id: u64,
    /// The address of its `PaymentPool` contract.
    pub payment_pool: String,
    /// The iroh relays to dial nodes through. Empty uses iroh's own.
    #[uniffi(default = [])]
    pub relay_urls: Vec<String>,
    /// The most to pay a node for a MiB, in micro-USDC. A pull leaves out a
    /// node that asks more. `0` sets no limit.
    #[uniffi(default = 0)]
    pub max_rate_per_mb: u64,
}

impl TryFrom<ClientConfig> for sponsored::SponsoredConfig {
    type Error = ClientError;

    fn try_from(config: ClientConfig) -> Result<Self, ClientError> {
        let governance = GovernanceChain {
            rpc_url: config.governance_rpc_url,
            chain_id: config.governance_chain_id,
            operator_registry: parse("operator_registry", &config.operator_registry)?,
        };
        let pool = PaymentPoolChain {
            rpc_url: config.payment_rpc_url,
            deployment: Deployment {
                chain_id: config.payment_chain_id,
                payment_pool: parse("payment_pool", &config.payment_pool)?,
            },
        };
        let mut parsed = Self::new(governance, pool, config.data_dir);
        for url in &config.relay_urls {
            parsed.relays.push(parse("relay_urls", url)?);
        }
        parsed.max_rate_per_mb = config.max_rate_per_mb;
        Ok(parsed)
    }
}

/// `text` as the value of `setting`.
fn parse<T: FromStr<Err: Display>>(setting: &str, text: &str) -> Result<T, ClientError> {
    text.parse().map_err(|e| ClientError::Other {
        reason: format!("{setting}: {e}"),
    })
}

/// Why the client or a pull failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum ClientError {
    /// The pull was cancelled, or its client shut down. A later pull of the
    /// same URI into the same directory resumes.
    #[error("the pull was cancelled")]
    Cancelled,
    /// Another client is using the data directory.
    #[error("another client is using this data directory")]
    Busy,
    /// The application's [`TokenSource`] failed.
    #[error("{reason}")]
    Token {
        /// What it said.
        reason: String,
    },
    /// The application's token does not pay for this client's key on the
    /// configured payment pool.
    #[error("{reason}")]
    BadToken {
        /// Why not.
        reason: String,
    },
    /// No node serves the pull with what the publisher pays. Another pull may
    /// not help: the publisher's pool may be empty, or its tokens too small.
    #[error("{reason}")]
    Funding {
        /// What is missing.
        reason: String,
    },
    /// These files failed, and every other file is in place. A later pull
    /// retries them.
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

impl From<sponsored::SponsoredError> for ClientError {
    fn from(err: sponsored::SponsoredError) -> Self {
        use sponsored::SponsoredError as E;
        match err {
            E::Cancelled => Self::Cancelled,
            E::Busy => Self::Busy,
            E::Token(reason) => Self::Token { reason },
            E::BadToken(reason) => Self::BadToken { reason },
            E::Funding(needed) => Self::Funding {
                reason: needed.to_string(),
            },
            E::Entries(failures) => Self::Files {
                files: failures
                    .into_iter()
                    .map(|failure| FileFailure {
                        path: failure.path,
                        reason: failure.error,
                    })
                    .collect(),
            },
            err => Self::Other {
                reason: err.to_string(),
            },
        }
    }
}

/// One file a pull could not land.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct FileFailure {
    /// Its path.
    pub path: String,
    /// Why.
    pub reason: String,
}

/// Why the application has no token.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum TokenError {
    /// It could not get one.
    #[error("{reason}")]
    Failed {
        /// Why not.
        reason: String,
    },
}

/// An exception the application did not declare.
impl From<uniffi::UnexpectedUniFFICallbackError> for TokenError {
    fn from(e: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed { reason: e.reason }
    }
}

/// Where a client gets its capability tokens. The application implements it.
#[uniffi::export(with_foreign)]
#[async_trait::async_trait]
pub trait TokenSource: Send + Sync {
    /// The `dcap1:` token of a capability issued to `address`, from the
    /// application's backend.
    ///
    /// The client calls it for a key that has paid for nothing yet. It calls
    /// it again for the same address when the call failed or the pull was
    /// cancelled, or when it could not check the token on-chain, so the
    /// backend must be able to answer for one address twice. After a token it
    /// refuses ([`ClientError::BadToken`]), it asks for a new address. A pull
    /// waits as long as the call takes, so give the call a time limit.
    async fn token(&self, address: String) -> Result<String, TokenError>;
}

/// A [`TokenSource`] as the client SDK calls it.
struct Tokens(Arc<dyn TokenSource>);

#[async_trait::async_trait]
impl sponsored::TokenSource for Tokens {
    async fn token(&self, address: Address) -> Result<String, sponsored::BoxError> {
        Ok(self.0.token(address.to_string()).await?)
    }
}

/// What a pull is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum Phase {
    /// Waiting for the client's earlier pulls.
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct PullProgress {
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Record)]
pub struct Summary {
    /// The files in place, those already there included.
    pub files: u64,
    /// The bytes downloaded for files that were not there.
    pub downloaded_bytes: u64,
    /// The bytes of those files that an interrupted download had left. Never
    /// part of `downloaded_bytes`.
    pub resumed_bytes: u64,
}

/// A client whose downloads a publisher pays for. Its pulls run one at a
/// time, in the order they were started. It stops at `shutdown`, or once it
/// and every pull of it are released.
#[derive(Debug, uniffi::Object)]
pub struct SponsoredClient(sponsored::SponsoredClient);

#[uniffi::export]
impl SponsoredClient {
    /// Open a client, which gets its tokens from `tokens`. Nothing is asked
    /// or downloaded until the first [`Self::pull`].
    ///
    /// In Python, call `uniffi_set_default_event_loop` with the running event
    /// loop first, and keep that loop running while the client is open: a
    /// token is asked for on it, and a pull that cannot ask waits forever.
    /// End with `shutdown`, also after an error: an interpreter that exits
    /// with a client open can crash.
    #[uniffi::constructor]
    pub async fn open(
        config: ClientConfig,
        tokens: Arc<dyn TokenSource>,
    ) -> Result<Arc<Self>, ClientError> {
        let client =
            sponsored::SponsoredClient::open(config.try_into()?, Arc::new(Tokens(tokens))).await?;
        Ok(Arc::new(Self(client)))
    }

    /// Start a pull of the `decdn:` URI `uri` into the directory `out_dir`,
    /// after every pull started before it. The pull replaces a file of the
    /// same name there, and keeps its own state there in hidden files, so use
    /// a directory the application owns.
    ///
    /// `file_name` is the name a blob or one file of a bundle lands at,
    /// directly in `out_dir`. Without one, a blob lands at its hash, and a
    /// file of a bundle at its path in the bundle. A whole bundle takes none.
    #[uniffi::method(default(file_name = None))]
    pub fn pull(
        self: Arc<Self>,
        uri: &str,
        out_dir: String,
        file_name: Option<String>,
    ) -> Result<Arc<SponsoredPull>, ClientError> {
        let uri: DecdnUri = parse("uri", uri)?;
        let mut request = sponsored::PullRequest::new(uri, out_dir);
        request.file_name = file_name;
        Ok(Arc::new(SponsoredPull {
            pull: self.0.pull(request),
            _client: self,
        }))
    }

    /// Cancel every pull and stop. Once this returns, another client can open
    /// the data directory.
    pub async fn shutdown(&self) {
        self.0.close().await;
    }
}

/// One pull of a [`SponsoredClient`]. Releasing it cancels the pull.
#[derive(Debug, uniffi::Object)]
pub struct SponsoredPull {
    pull: sponsored::SponsoredPull,
    /// Keeps the client running: a garbage collector may release the
    /// application's own reference as soon as the pull has started.
    _client: Arc<SponsoredClient>,
}

#[uniffi::export]
impl SponsoredPull {
    /// How far the pull is.
    #[must_use]
    pub fn progress(&self) -> PullProgress {
        let progress = self.pull.progress();
        PullProgress {
            phase: match progress.phase {
                sponsored::Phase::Queued => Phase::Queued,
                sponsored::Phase::Finding => Phase::Finding,
                sponsored::Phase::AwaitingToken => Phase::AwaitingToken,
                sponsored::Phase::Downloading => Phase::Downloading,
                sponsored::Phase::Done => Phase::Done,
            },
            received: progress.received,
            total: progress.total,
            files_done: progress.files_done,
            files_total: progress.files_total,
        }
    }

    /// Stop the pull. [`Self::wait`] returns once it has stopped. What reached
    /// the disk is kept, which can be a few MiB less than was received, and a
    /// later pull of the same URI into the same directory resumes from it.
    pub fn cancel(&self) {
        self.pull.cancel();
    }

    /// The pull's result, once it ends. Cancelling the wait leaves the pull
    /// running: [`Self::cancel`] stops it.
    ///
    /// A pull fails after 10 minutes without a new byte, as when no node has
    /// its content, and the pulls started after it wait until then. The wait
    /// for a token does not count.
    pub async fn wait(&self) -> Result<Summary, ClientError> {
        let summary = self.pull.wait().await?;
        Ok(Summary {
            files: summary.files,
            downloaded_bytes: summary.downloaded_bytes,
            resumed_bytes: summary.resumed_bytes,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
