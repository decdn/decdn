//! The thread that runs a client's downloads: those of one key one at a time,
//! in start order, and those of different keys beside each other.
//!
//! It owns the client's runtime, payment store and endpoint. A pull's future
//! is not `Send`, so every one runs on this thread, under `block_on`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::U256;
use anyhow::Context as _;
use decdn_client::bundle::{
    BundleEnd, BundleManifest, BundlePuller, ForeignReason, Funding, foreign_paths, select_nodes,
};
use decdn_client::buyer_pool::{
    EscrowUntracked, OpenUnconfirmed, TopUpUnconfirmed, UnconfirmedEscrows, WalletShortfall,
};
use decdn_client::fault::LaneBuildFault;
use decdn_client::provider::build_read_provider;
use decdn_client::session::{
    ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, PoolOpen, PullSite,
};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_client::{FundingEvent, FundingNeeded, GaveUp, NoAffordableSource, endpoint};
use decdn_common::config::ResolvedDiscovery;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
use decdn_incentive::{Deployment, StoreError};
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use iroh::{Endpoint, RelayUrl};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::deposits::{Counts, Deposits};
use crate::locks::Locks;
use crate::payment::{Payer, Payment};
use crate::state::{Observer, State};
use crate::{FileFailure, FundingListener, GetError, RunningLow};

/// The bound on one read of the node registry. A download falls back to the
/// nodes an earlier one found.
const REGISTRY_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a running-low signal holds before the application hears of it. A
/// download that takes a new capability needs a moment to judge it: until
/// then, the signal is still the one for the capability before it.
const LOW_SETTLES: Duration = Duration::from_secs(1);

/// The stack of the worker thread: what a pull has on a main thread.
const STACK_BYTES: usize = 8 << 20;

/// A client's configuration, parsed.
#[derive(Debug)]
pub(crate) struct Settings {
    pub(crate) chain: ChainConfig,
    pub(crate) pool: Deployment,
    pub(crate) data_dir: PathBuf,
    pub(crate) relays: Vec<RelayUrl>,
    pub(crate) max_rate_per_mb: u64,
    pub(crate) deposit: U256,
}

/// One download of the queue. One that is dropped unfinished was cancelled, or
/// its worker died.
pub(crate) struct Job {
    pub(crate) uri: DecdnUri,
    pub(crate) out: PathBuf,
    pub(crate) payment: Arc<Payment>,
    pub(crate) listener: Option<Arc<dyn FundingListener>>,
    pub(crate) state: Arc<State>,
}

impl Job {
    /// End with `result`, unless the job has ended. Whoever learns of it can
    /// pay with the job's keys at once.
    fn end(&self, result: Result<(), GetError>) {
        self.payment.release();
        self.state.end(result);
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        self.end(Err(if self.state.cancel.is_cancelled() {
            GetError::Cancelled
        } else {
            GetError::Other {
                reason: "the client stopped by a fault of its own: open another".to_owned(),
            }
        }));
    }
}

/// Start a client's worker thread, and wait until it is ready. It runs the
/// jobs of `jobs` until `closed` fires, and fires `done` once it has let go of
/// the data directory.
pub(crate) async fn start(
    settings: Settings,
    jobs: mpsc::UnboundedReceiver<Job>,
    closed: CancellationToken,
    done: CancellationToken,
) -> Result<(), GetError> {
    let (ready, opened) = oneshot::channel();
    std::thread::Builder::new()
        .name("decdn-client".to_owned())
        .stack_size(STACK_BYTES)
        .spawn(move || {
            let _done = done.drop_guard();
            run(settings, jobs, &closed, ready);
        })
        .map_err(|e| GetError::other(&anyhow::Error::new(e).context("start the client thread")))?;
    match opened.await {
        Ok(opened) => opened,
        Err(_) => Err(GetError::Other {
            reason: "the client stopped as it opened".to_owned(),
        }),
    }
}

/// The worker thread.
fn run(
    settings: Settings,
    jobs: mpsc::UnboundedReceiver<Job>,
    closed: &CancellationToken,
    ready: oneshot::Sender<Result<(), GetError>>,
) {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            let err = anyhow::Error::new(e).context("start the client runtime");
            let _ = ready.send(Err(GetError::other(&err)));
            return;
        }
    };
    runtime.block_on(async {
        match Worker::open(settings).await {
            Err(err) => {
                let _ = ready.send(Err(err));
            }
            Ok(worker) => {
                // An application that no longer waits for the client has none
                // to use.
                if ready.send(Ok(())).is_ok() {
                    worker.serve(jobs, closed).await;
                }
                worker.endpoint.close().await;
            }
        }
    });
    // A listener can still be in the application's code.
    runtime.shutdown_background();
}

/// What a client's downloads share.
struct Worker {
    settings: Settings,
    endpoint: Endpoint,
    store: Arc<dyn BuyerPoolStore>,
    deposits: Deposits,
    /// The destinations in use: two downloads into one would share its files.
    outs: Locks<PathBuf>,
}

impl Worker {
    async fn open(settings: Settings) -> Result<Self, GetError> {
        let store = RedbBuyerPoolStore::open(&settings.data_dir).map_err(|err| match err {
            StoreError::AlreadyOpen { .. } => GetError::Busy,
            err => GetError::other(&anyhow::Error::new(err).context("open the data directory")),
        })?;
        let endpoint = endpoint::client_endpoint(&settings.relays, &ResolvedDiscovery::default())
            .await
            .map_err(|err| GetError::other(&err))?;
        Ok(Self {
            settings,
            endpoint,
            store: Arc::new(store),
            deposits: Deposits::default(),
            outs: Locks::default(),
        })
    }

    /// Run the jobs of `jobs` until `closed` fires, and the ones it started to
    /// their end.
    async fn serve(&self, mut jobs: mpsc::UnboundedReceiver<Job>, closed: &CancellationToken) {
        let mut running = FuturesUnordered::new();
        loop {
            tokio::select! {
                biased;
                () = closed.cancelled() => break,
                Some(()) = running.next() => {}
                job = jobs.recv() => match job {
                    Some(job) => running.push(Box::pin(self.run(job))),
                    None => break,
                },
            }
        }
        // Those that wait in the queue end now.
        drop(jobs);
        while running.next().await.is_some() {}
    }

    /// Run `job` once no job before it uses its key or its destination.
    fn run(&self, job: Job) -> impl Future<Output = ()> + use<'_> {
        // The key's queue is in the order of these calls.
        let key = job.payment.hold();
        async move {
            let cancel = job.state.cancel.clone();
            let ready = async {
                key.await;
                let out = std::path::absolute(&job.out).unwrap_or_else(|_| job.out.clone());
                self.outs.hold(out).await
            };
            let Some(_out) = cancel.run_until_cancelled(ready).await else {
                return;
            };
            if job.state.begin() {
                let result = Box::pin(self.download(&job)).await;
                job.end(result);
            }
        }
    }

    async fn download(&self, job: &Job) -> Result<(), GetError> {
        let ready = async {
            self.settle(&job.payment.payer).await?;
            self.puller(job).await.map_err(|err| GetError::of(&err))
        };
        let mut puller = job
            .state
            .cancel
            .run_until_cancelled(ready)
            .await
            .ok_or(GetError::Cancelled)??;
        let escrows = puller.unconfirmed_escrows().clone();
        let result = {
            let fetch = self.fetch(&mut puller, job);
            match (&job.payment.payer, &job.listener) {
                (Payer::Capability(slot), Some(listener)) => {
                    let told = tell_running_low(
                        slot.funding_events(),
                        || slot.generation(),
                        Arc::clone(listener),
                    );
                    tokio::select! {
                        result = fetch => result,
                        never = told => match never {},
                    }
                }
                _ => fetch.await,
            }
        };
        puller.finish().await;
        if let Payer::Own(key) = &job.payment.payer {
            self.deposits.hold(key.address(), escrows.pending());
        }
        result
    }

    /// Wait until no earlier deposit of `payer` is in the way of a new one.
    async fn settle(&self, payer: &Payer) -> Result<(), GetError> {
        let Payer::Own(key) = payer else {
            return Ok(());
        };
        let owner = key.address();
        let counts = async || {
            let chain = self.settings.chain.pool(self.settings.pool);
            let chain = chain.context("the payment pool is not configured")?;
            Counts::read(&build_read_provider(&chain.rpc_url)?, owner).await
        };
        self.deposits.settle(owner, counts).await
    }

    async fn puller(&self, job: &Job) -> anyhow::Result<BundlePuller> {
        let settings = &self.settings;
        let site = PullSite {
            data_dir: settings.data_dir.clone(),
            region: None,
            region_allowlist: Vec::new(),
        };
        let discovery = DiscoveryOptions {
            registry_timeout: REGISTRY_TIMEOUT,
            ..DiscoveryOptions::default()
        };
        let nodes = select_nodes(&settings.chain, &site, &discovery).await?;
        let funding = match &job.payment.payer {
            Payer::Capability(slot) => Funding::Delegated {
                slot: slot.clone(),
                pool: settings.pool,
            },
            Payer::Own(owner) => Funding::SelfOwned {
                owner: Arc::clone(owner),
                deposit: DepositPolicy {
                    working_deposit: settings.deposit,
                    max_approve: false,
                    adoption: ChainAdoption::Allowed,
                    open: PoolOpen::Allowed,
                },
            },
        };
        BundlePuller::builder(
            settings.chain.clone(),
            site,
            self.endpoint.clone(),
            Arc::clone(&self.store),
            funding,
            discovery,
            nodes,
        )
        .relays(settings.relays.clone())
        .namespace(job.uri.namespace)
        .max_rate_per_mb(settings.max_rate_per_mb)
        .observer(Arc::new(Observer(Arc::clone(&job.state))))
        .build()
        .await
    }

    async fn fetch(&self, puller: &mut BundlePuller, job: &Job) -> Result<(), GetError> {
        let cancel = &job.state.cancel;
        let escrows = puller.unconfirmed_escrows().clone();
        let (hash, out) = (job.uri.hash, job.out.as_path());
        let entry = match &job.uri.target {
            UriTarget::Blob => {
                let state = Arc::clone(&job.state);
                let progress = move |received, total| {
                    state.plan(Some(total));
                    state.delivered("", received);
                };
                let end = puller.fetch_blob(hash, out, Some(&progress), cancel).await;
                return ended(end, Vec::new(), &escrows);
            }
            UriTarget::Bundle => None,
            UriTarget::BundleEntry(path) => Some(path),
            target => {
                return Err(GetError::Other {
                    reason: format!("a URI that names {target:?} is not supported"),
                });
            }
        };
        let fetched = cancel
            .run_until_cancelled(puller.fetch_manifest(hash, out, true))
            .await;
        let mut manifest = match fetched {
            None => return ended(BundleEnd::Interrupted, Vec::new(), &escrows),
            Some(manifest) => manifest.map_err(|err| GetError::of(&err))?,
        };
        if let Some(path) = entry {
            manifest.entries.retain(|entry| entry.path == *path);
            if manifest.entries.is_empty() {
                return Err(GetError::Other {
                    reason: format!("the bundle has no file {path}"),
                });
            }
        }
        refuse_foreign(&manifest, out)?;
        let outcome = puller.pull(&manifest, out, false, cancel).await;
        let failures = outcome
            .report
            .failures
            .into_iter()
            .map(|failure| FileFailure {
                path: failure.path,
                reason: failure.error,
            })
            .collect();
        ended(outcome.end, failures, &escrows)
    }
}

/// What a pull that ended with `end` gives the application. A cancel that left
/// a deposit unconfirmed names it, by the pull's `escrows`: nothing else does.
pub(crate) fn ended(
    end: BundleEnd,
    failures: Vec<FileFailure>,
    escrows: &UnconfirmedEscrows,
) -> Result<(), GetError> {
    match end {
        BundleEnd::Complete if failures.is_empty() => Ok(()),
        BundleEnd::Complete => Err(GetError::Files { files: failures }),
        BundleEnd::Interrupted => {
            let (pending, untracked) = (escrows.pending(), escrows.untracked());
            let held: Vec<String> = pending
                .iter()
                .map(ToString::to_string)
                .chain(untracked.iter().map(ToString::to_string))
                .collect();
            if held.is_empty() {
                return Err(GetError::Cancelled);
            }
            Err(GetError::DepositUnconfirmed {
                reason: format!("cancelled in the middle of a deposit: {}", held.join("; ")),
            })
        }
        BundleEnd::FundingNeeded { error, .. } | BundleEnd::Stopped(error) => {
            Err(GetError::of(&error))
        }
        end => Err(GetError::Other {
            reason: format!("the download ended: {end:?}"),
        }),
    }
}

/// Refuse a pull of `manifest` into `out` that would replace a file from
/// elsewhere. A file that a pull of another bundle put there, such as an older
/// version of this one, is not. Nor is one with the entry's own bytes: a
/// process that is killed leaves files it landed and did not record.
pub(crate) fn refuse_foreign(manifest: &BundleManifest, out: &Path) -> Result<(), GetError> {
    let foreign = foreign_paths(manifest, out).into_iter().find(|found| {
        let from_bundle = matches!(found.reason, ForeignReason::OtherSource(_));
        let landed = || {
            manifest
                .entries
                .iter()
                .any(|entry| entry.path == found.path && holds(&out.join(&entry.path), entry.hash))
        };
        !from_bundle && !landed()
    });
    match foreign {
        None => Ok(()),
        Some(found) => Err(GetError::Other {
            reason: format!(
                "{} is in the way: it did not come from a bundle, or it changed since",
                out.join(found.path).display()
            ),
        }),
    }
}

/// Whether `path` is a file of the blob `hash`.
fn holds(path: &Path, hash: [u8; 32]) -> bool {
    let mut hasher = blake3::Hasher::new();
    std::fs::symlink_metadata(path).is_ok_and(|meta| meta.is_file())
        && std::fs::File::open(path).is_ok_and(|file| hasher.update_reader(file).is_ok())
        && hasher.finalize() == hash
}

/// Call `listener` once for each capability that runs low, by the `events` of
/// its download. `generation` counts the capabilities the download has had.
///
/// The signal itself changes as the capability's headroom shrinks. The call
/// runs on a thread of its own, so one that waits for a backend does not hold
/// the download up.
pub(crate) async fn tell_running_low(
    mut events: watch::Receiver<Option<FundingEvent>>,
    generation: impl Fn() -> u64,
    listener: Arc<dyn FundingListener>,
) -> std::convert::Infallible {
    let mut told = None;
    loop {
        if events.borrow_and_update().is_some() && told != Some(generation()) {
            tokio::time::sleep(LOW_SETTLES).await;
            let event = *events.borrow_and_update();
            let current = generation();
            if let Some(event) = event.and_then(running_low)
                && told != Some(current)
            {
                told = Some(current);
                let listener = Arc::clone(&listener);
                let call = tokio::task::spawn_blocking(move || listener.running_low(event));
                match call.await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        tracing::warn!(error = %err, "the funding listener failed");
                    }
                    Err(err) => tracing::warn!(error = %err, "the funding listener panicked"),
                }
                // The signal may be of the capability this call replaced.
                continue;
            }
        }
        if events.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// `event` as the application sees it.
fn running_low(event: FundingEvent) -> Option<RunningLow> {
    match event {
        FundingEvent::RunningLow {
            headroom,
            projected_need,
            expires_at,
        } => Some(RunningLow {
            headroom: headroom.saturating_to(),
            projected_need: projected_need.saturating_to(),
            expires_at,
        }),
        _ => None,
    }
}

impl GetError {
    /// `err` with no meaning of its own to the application. Its text can name
    /// an RPC URL, which can hold a key.
    pub(crate) fn other(err: &anyhow::Error) -> Self {
        Self::Other {
            reason: decdn_common::redact::sanitize_err_chain(err),
        }
    }

    /// `err` about a deposit that may or may not mine.
    pub(crate) fn unconfirmed(err: &anyhow::Error) -> Self {
        Self::DepositUnconfirmed {
            reason: decdn_common::redact::sanitize_err_chain(err),
        }
    }

    /// `err`, which ended a download.
    pub(crate) fn of(err: &anyhow::Error) -> Self {
        let reason = decdn_common::redact::sanitize_err_chain(err);
        // It hides the error that failed the lane.
        let err = match err.downcast_ref::<LaneBuildFault>() {
            Some(LaneBuildFault(inner)) => inner,
            None => err,
        };
        let is_unconfirmed = err.downcast_ref::<OpenUnconfirmed>().is_some()
            || err.downcast_ref::<TopUpUnconfirmed>().is_some()
            || err.downcast_ref::<EscrowUntracked>().is_some();
        let is_short = err.downcast_ref::<NoAffordableSource>().is_some()
            || err.downcast_ref::<WalletShortfall>().is_some();
        // A deposit comes first: a retry can send another.
        if is_unconfirmed {
            return Self::DepositUnconfirmed { reason };
        }
        match err.downcast_ref::<FundingNeeded>() {
            Some(FundingNeeded::NewCapability { .. }) => Self::NewCapability { reason },
            Some(FundingNeeded::PublisherPool { .. }) => Self::PublisherPool { reason },
            _ if is_short => Self::OwnFunds { reason },
            _ if err.downcast_ref::<GaveUp>().is_some() => Self::NoProgress { reason },
            _ => Self::Other { reason },
        }
    }
}
