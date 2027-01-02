//! The Node.js addon behind the `@decdn/client` npm package: the API of
//! [`decdn_ffi`], which says what each call does, over Node-API.
//!
//! The package's TypeScript, in `js/`, is what an application sees. It makes
//! typed errors of this crate's, and keeps a running download from being
//! garbage-collected.
//!
//! ```bash
//! pnpm -C crates/napi install && pnpm -C crates/napi build
//! ```

#![expect(
    clippy::needless_pass_by_value,
    reason = "a JavaScript string reaches a `#[napi]` function by value only"
)]

use std::fmt::Display;
use std::sync::Arc;

use decdn_ffi::{FundingListener, GetError, Halt, ListenerError};
use napi::bindgen_prelude::{Error, Result, Uint8Array};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi::{Env, Status};
use napi_derive::napi;

/// The JavaScript error the package's `DecdnError` is made of. Its message
/// starts with the `code`: an error that rejects a promise has no other place
/// for one.
fn error(code: &str, reason: impl Display) -> Error {
    Error::from_reason(format!("{code} {reason}"))
}

fn failed(err: &GetError) -> Error {
    let code = match err {
        GetError::Cancelled => "CANCELLED",
        GetError::InvalidArgument { .. } => "INVALID_ARGUMENT",
        GetError::KeyInUse => "KEY_IN_USE",
        GetError::Busy => "BUSY",
        GetError::NewCapability { .. } => "NEW_CAPABILITY",
        GetError::PublisherPool { .. } => "PUBLISHER_POOL",
        GetError::OwnFunds { .. } => "OWN_FUNDS",
        GetError::PriceLimit { .. } => "PRICE_LIMIT",
        GetError::NoProgress { .. } => "NO_PROGRESS",
        GetError::DepositUnconfirmed { .. } => "DEPOSIT_UNCONFIRMED",
        GetError::Files { .. } => "FILES",
        GetError::Other { .. } => "OTHER",
    };
    error(code, err)
}

/// The largest integer below which a JavaScript number skips none.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// `value` as the count `name` is. Node-API's own integers make 0 of `NaN`.
fn whole(name: &str, value: f64) -> Result<u64> {
    if !(0.0..=MAX_SAFE_INTEGER).contains(&value) || value.fract() != 0.0 {
        return Err(error(
            "INVALID_ARGUMENT",
            format_args!("{name}: {value} is not a whole number from 0 to 2^53 - 1"),
        ));
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a whole number in the range of a u64, as checked above"
    )]
    Ok(value as u64)
}

/// `count` as a JavaScript number.
#[expect(
    clippy::cast_precision_loss,
    reason = "exact up to 2^53: 9 PB, or 9 billion USDC"
)]
const fn number(count: u64) -> f64 {
    count as f64
}

/// The network to download from, and where to keep the client's state.
#[napi(object)]
#[derive(Debug)]
pub struct ClientConfig {
    /// The directory of the client's payment records.
    pub data_dir: String,
    /// The JSON-RPC endpoint of the chain the nodes are registered on.
    pub governance_rpc_url: String,
    /// Its chain id.
    pub governance_chain_id: f64,
    /// The address of its `OperatorRegistry` contract.
    pub operator_registry: String,
    /// The JSON-RPC endpoint of the chain the paying pool is on.
    pub payment_rpc_url: String,
    /// Its chain id.
    pub payment_chain_id: f64,
    /// The address of its `PaymentPool` contract.
    pub payment_pool: String,
    /// The iroh relays to dial nodes through.
    pub relay_urls: Option<Vec<String>>,
    /// The most to pay a node for a MiB, in micro-USDC, from 1 to 1000; 20 by
    /// default.
    pub max_rate_per_mb: Option<f64>,
    /// The slowest node to stay with when it is the only one that delivers and
    /// another can take over, in bytes of content per second, at least 1; none
    /// by default.
    pub min_throughput_bps: Option<f64>,
    /// What a download out of the key's own USDC deposits, in micro-USDC.
    pub deposit: Option<f64>,
    /// The address of the `OriginAssignment` contract, on the chain the nodes
    /// are registered on. It lets a download ask a namespace's origins once no
    /// node serves it.
    pub origin_assignment: Option<String>,
}

impl TryFrom<ClientConfig> for decdn_ffi::ClientConfig {
    type Error = Error;

    fn try_from(config: ClientConfig) -> Result<Self> {
        Ok(Self {
            data_dir: config.data_dir,
            governance_rpc_url: config.governance_rpc_url,
            governance_chain_id: whole("governanceChainId", config.governance_chain_id)?,
            operator_registry: config.operator_registry,
            payment_rpc_url: config.payment_rpc_url,
            payment_chain_id: whole("paymentChainId", config.payment_chain_id)?,
            payment_pool: config.payment_pool,
            relay_urls: config.relay_urls.unwrap_or_default(),
            max_rate_per_mb: config
                .max_rate_per_mb
                .map(|rate| whole("maxRatePerMb", rate))
                .transpose()?,
            min_throughput_bps: config
                .min_throughput_bps
                .map(|target| whole("minThroughputBps", target))
                .transpose()?,
            deposit: config
                .deposit
                .map(|deposit| whole("deposit", deposit))
                .transpose()?,
            origin_assignment: config.origin_assignment,
        })
    }
}

/// Whose money pays for a download.
#[napi]
#[derive(Debug)]
pub enum Funds {
    /// A publisher's.
    Capability {
        /// Its `dcap1:` token for the key that pays.
        token: String,
    },
    /// The key's own USDC.
    Own,
}

impl From<Funds> for decdn_ffi::Funds {
    fn from(funds: Funds) -> Self {
        match funds {
            Funds::Capability { token } => Self::Capability { token },
            Funds::Own => Self::Own,
        }
    }
}

/// One file of a bundle that could not be downloaded.
#[napi(object)]
#[derive(Debug)]
pub struct FileFailure {
    /// Its path in the bundle.
    pub path: String,
    /// Why.
    pub reason: String,
}

/// A capability that is about to stop paying for its download.
#[napi(object)]
#[derive(Debug)]
pub struct RunningLow {
    /// What it can still pay, in micro-USDC.
    pub headroom: f64,
    /// What the rest of the download costs, in micro-USDC.
    pub projected_need: f64,
    /// When it expires, in Unix seconds.
    pub expires_at: f64,
}

/// How far a download is.
#[napi(object)]
#[derive(Debug)]
pub struct Progress {
    /// The verified bytes.
    pub received: f64,
    /// The bytes of the whole download, once known.
    pub total: Option<f64>,
}

/// What a download or reader tells the package, which warns the process of it.
#[napi]
#[derive(Debug)]
pub enum Notice {
    /// A pool of the key no longer takes deposits, and a new one replaces it.
    /// The closed pool may still hold USDC.
    PoolReplaced {
        /// The closed pool.
        closed: String,
        /// The pool that replaces it.
        opened: String,
    },
    /// The download or reader met a fault that does not end it by itself.
    Warning {
        /// What it was.
        message: String,
    },
}

/// The application's `onRunningLow`. Weak: an application that waits for
/// nothing else can exit.
type OnRunningLow = ThreadsafeFunction<RunningLow, (), RunningLow, Status, false, true>;

/// The package's callback for each [`Notice`]. Weak, as [`OnRunningLow`] is.
type OnNotice = ThreadsafeFunction<Notice, (), Notice, Status, false, true>;

/// Posts each event to JavaScript's thread, and does not wait for the answer.
struct Listener {
    on_notice: OnNotice,
    on_running_low: Option<OnRunningLow>,
}

/// The listener's answer for a call posted to JavaScript with `status`.
fn posted(status: Status) -> std::result::Result<(), ListenerError> {
    match status {
        Status::Ok => Ok(()),
        status => Err(ListenerError::Failed {
            reason: format!("JavaScript did not take the call: {status}"),
        }),
    }
}

impl Listener {
    fn notice(&self, notice: Notice) -> std::result::Result<(), ListenerError> {
        posted(
            self.on_notice
                .call(notice, ThreadsafeFunctionCallMode::NonBlocking),
        )
    }
}

impl FundingListener for Listener {
    fn running_low(&self, event: decdn_ffi::RunningLow) -> std::result::Result<(), ListenerError> {
        let Some(on_running_low) = &self.on_running_low else {
            return Ok(());
        };
        let event = RunningLow {
            headroom: number(event.headroom),
            projected_need: number(event.projected_need),
            expires_at: number(event.expires_at),
        };
        posted(on_running_low.call(event, ThreadsafeFunctionCallMode::NonBlocking))
    }

    fn pool_replaced(
        &self,
        event: decdn_ffi::PoolReplaced,
    ) -> std::result::Result<(), ListenerError> {
        self.notice(Notice::PoolReplaced {
            closed: event.closed,
            opened: event.opened,
        })
    }

    fn warning(&self, message: String) -> std::result::Result<(), ListenerError> {
        self.notice(Notice::Warning { message })
    }
}

fn listener(on_notice: OnNotice, on_running_low: Option<OnRunningLow>) -> Arc<dyn FundingListener> {
    Arc::new(Listener {
        on_notice,
        on_running_low,
    })
}

/// The Ethereum address of `key`.
#[napi]
pub fn address_of(key: &[u8]) -> Result<String> {
    decdn_ffi::address_of(key).map_err(|err| failed(&err))
}

/// The clients of one JavaScript environment: the main thread, or a worker.
#[napi]
#[derive(Debug)]
pub struct Clients(Arc<Halt>);

#[napi]
impl Clients {
    /// None yet. They stop with the environment.
    ///
    /// Node.js calls the hook as an environment ends, also of a worker that is
    /// terminated. It does not as `process.exit()` or an uncaught error ends
    /// the process: [`Self::halt`] is for those.
    #[napi(constructor)]
    pub fn new(env: Env) -> Result<Self> {
        let halt = Arc::new(Halt::default());
        env.add_env_cleanup_hook(Arc::clone(&halt), |halt| halt.now())?;
        Ok(Self(halt))
    }

    /// Open a client.
    #[napi]
    pub async fn open(&self, config: ClientConfig) -> Result<Client> {
        let client = decdn_ffi::Client::open_under(config.try_into()?, &self.0).await;
        client.map(Client).map_err(|err| failed(&err))
    }

    /// Stop them all at once, and wait until their threads have ended.
    #[napi]
    pub fn halt(&self) {
        self.0.now();
    }
}

/// Downloads `decdn:` URIs.
#[napi]
#[derive(Debug)]
pub struct Client(Arc<decdn_ffi::Client>);

#[napi]
impl Client {
    /// Start a download of `uri` to `out`.
    #[napi]
    pub fn get(
        &self,
        uri: String,
        out: String,
        key: &[u8],
        funds: Funds,
        #[napi(ts_arg_type = "(notice: Notice) => void")] on_notice: OnNotice,
        #[napi(ts_arg_type = "(event: RunningLow) => void")] on_running_low: Option<OnRunningLow>,
    ) -> Result<Download> {
        let client = Arc::clone(&self.0);
        let listener = listener(on_notice, on_running_low);
        let download = client.get(&uri, out, key, funds.into(), Some(listener));
        download.map(Download).map_err(|err| failed(&err))
    }

    /// Read `uri` at any offset.
    #[napi]
    pub fn stream(
        &self,
        uri: String,
        key: &[u8],
        funds: Funds,
        #[napi(ts_arg_type = "(notice: Notice) => void")] on_notice: OnNotice,
        #[napi(ts_arg_type = "(event: RunningLow) => void")] on_running_low: Option<OnRunningLow>,
        read_ahead: Option<f64>,
    ) -> Result<BlobReader> {
        let read_ahead = read_ahead
            .map(|bytes| whole("readAhead", bytes))
            .transpose()?;
        let client = Arc::clone(&self.0);
        let listener = listener(on_notice, on_running_low);
        let reader = client.stream(&uri, key, funds.into(), Some(listener), read_ahead);
        reader.map(BlobReader).map_err(|err| failed(&err))
    }

    /// Cancel every download and reader, and stop.
    #[napi]
    pub async fn shutdown(&self) {
        self.0.shutdown().await;
    }
}

/// One download of a [`Client`].
#[napi]
#[derive(Debug)]
pub struct Download(Arc<decdn_ffi::Download>);

#[napi]
impl Download {
    /// How far the download is.
    #[napi]
    pub fn progress(&self) -> Progress {
        let progress = self.0.progress();
        Progress {
            received: number(progress.received),
            total: progress.total.map(number),
        }
    }

    /// Stop the download.
    #[napi]
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Wait until the download ends. It gives the files that failed, as a
    /// JavaScript error has no place for them.
    #[napi]
    pub async fn wait(&self) -> Result<Vec<FileFailure>> {
        // The download lives for as long as this waits, also once JavaScript
        // has let go of it.
        let download = Arc::clone(&self.0);
        match download.wait().await {
            Ok(()) => Ok(Vec::new()),
            Err(GetError::Files { files }) => Ok(files
                .into_iter()
                .map(|file| FileFailure {
                    path: file.path,
                    reason: file.reason,
                })
                .collect()),
            Err(err) => Err(failed(&err)),
        }
    }

    /// Pay with `capability` for `key` from now on.
    #[napi]
    pub fn swap(&self, key: &[u8], capability: String) -> Result<()> {
        let swapped = self.0.swap(key, &capability);
        swapped.map_err(|err| failed(&err))
    }
}

/// Reads one blob of a [`Client`] at any offset.
#[napi]
#[derive(Debug)]
pub struct BlobReader(Arc<decdn_ffi::BlobReader>);

#[napi]
impl BlobReader {
    /// The blob's size, in bytes.
    #[napi]
    pub async fn size(&self) -> Result<f64> {
        let size = self.0.size().await;
        size.map(number).map_err(|err| failed(&err))
    }

    /// Up to `max_bytes` verified bytes from `offset`.
    #[napi]
    pub async fn read(&self, offset: f64, max_bytes: f64) -> Result<Uint8Array> {
        let offset = whole("offset", offset)?;
        // A read gives 1 MiB at most.
        let max_bytes = u32::try_from(whole("maxBytes", max_bytes)?).unwrap_or(u32::MAX);
        let bytes = self.0.read(offset, max_bytes).await;
        bytes.map(Into::into).map_err(|err| failed(&err))
    }

    /// Pay with `capability` for `key` from now on.
    #[napi]
    pub fn swap(&self, key: &[u8], capability: String) -> Result<()> {
        let swapped = self.0.swap(key, &capability);
        swapped.map_err(|err| failed(&err))
    }

    /// End the reader, and the reads that wait on it.
    #[napi]
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// End the reader, and wait until it has stopped.
    #[napi]
    pub async fn finish(&self) -> Result<()> {
        self.0.finish().await.map_err(|err| failed(&err))
    }
}
