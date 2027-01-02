//! The thread that runs a client's downloads: those of one key one at a time,
//! in start order, and those of different keys beside each other.
//!
//! It owns the client's runtime, payment store and endpoint. A pull's future
//! is not `Send`, so every one runs on this thread, under `block_on`.

use std::num::NonZeroU64;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy::primitives::U256;
use anyhow::Context as _;
use decdn_client::bundle::{
    BlobRead, BundleEnd, BundleManifest, BundlePuller, ForeignReason, Funding, foreign_paths,
    select_nodes,
};
use decdn_client::buyer_pool::{
    EscrowUntracked, OpenUnconfirmed, TopUpUnconfirmed, WalletShortfall,
};
use decdn_client::fault::LaneBuildFault;
use decdn_client::provider::build_read_provider;
use decdn_client::session::{
    ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, PoolOpen, PullSite,
};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_client::{
    FundingEvent, FundingNeeded, GaveUp, NoAffordableSource, PriceAboveLimit, endpoint,
};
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
use crate::halt::{GRACE, Halt};
use crate::locks::{Guard, Locks};
use crate::payment::Payer;
use crate::state::{Observer, State};
use crate::{FileFailure, FundingListener, GetError, ListenerError, PoolReplaced, RunningLow};

/// The bound on one read of the node registry. A download falls back to the
/// nodes an earlier one found.
const REGISTRY_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a running-low signal holds before the application hears of it. A
/// download that takes a new capability needs a moment to judge it: until
/// then, the signal is still the one for the capability before it.
const LOW_SETTLES: Duration = Duration::from_secs(1);

/// Where a client keeps the bytes of its open readers, under its data
/// directory: one directory each.
const STREAMS_DIR: &str = "streams";

/// Where a client keeps the manifests its readers found their files in.
const BUNDLES_DIR: &str = "bundles";

/// The name of every thread of a client, those of its runtime included: an
/// application sees them beside its own.
const THREAD_NAME: &str = "decdn-client";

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
    pub(crate) min_throughput_bps: Option<NonZeroU64>,
    pub(crate) deposit: U256,
}

/// What a job does with the content of its URI.
pub(crate) enum Work {
    /// Write it to files.
    Files { out: PathBuf },
    /// Answer `reads` of it.
    Stream {
        /// `None` once the job has taken them.
        reads: Option<mpsc::Receiver<BlobRead>>,
        read_ahead: Option<u64>,
    },
}

/// One download or reader of the queue. One that is dropped unfinished was
/// cancelled, or its worker died.
pub(crate) struct Job {
    pub(crate) uri: DecdnUri,
    pub(crate) work: Work,
    pub(crate) listener: Option<Arc<dyn FundingListener>>,
    pub(crate) state: Arc<State>,
}

impl Drop for Job {
    fn drop(&mut self) {
        self.state.end(Err(if self.state.cancel.is_cancelled() {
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
/// the data directory. `halt` ends it at once.
pub(crate) async fn start(
    settings: Settings,
    jobs: mpsc::UnboundedReceiver<Job>,
    closed: CancellationToken,
    done: CancellationToken,
    halt: &Halt,
) -> Result<(), GetError> {
    let (ready, opened) = oneshot::channel();
    let halted = halt.halted().clone();
    let worker = std::thread::Builder::new()
        .name(THREAD_NAME.to_owned())
        .stack_size(STACK_BYTES);
    halt.spawn(|| {
        worker.spawn(move || {
            let _done = done.drop_guard();
            run(settings, jobs, &closed, &halted, ready);
        })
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
    halted: &CancellationToken,
    ready: oneshot::Sender<Result<(), GetError>>,
) {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .thread_name(THREAD_NAME)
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
    let work = async {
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
    };
    let finished = runtime.block_on(halted.run_until_cancelled(work));
    if finished.is_some() {
        // A listener can still be in the application's code.
        runtime.shutdown_background();
    } else {
        // This waits for the threads of the runtime too.
        runtime.shutdown_timeout(GRACE);
    }
}

/// What a client's downloads share.
struct Worker {
    settings: Settings,
    endpoint: Endpoint,
    store: Arc<dyn BuyerPoolStore>,
    deposits: Deposits,
    /// The destinations in use: two downloads into one would share its files.
    outs: Locks<PathBuf>,
    /// The readers so far: each one's number names its directory.
    readers: AtomicU64,
}

impl Worker {
    async fn open(settings: Settings) -> Result<Self, GetError> {
        let store = RedbBuyerPoolStore::open(&settings.data_dir).map_err(|err| match err {
            StoreError::AlreadyOpen { .. } => GetError::Busy,
            err => GetError::other(&anyhow::Error::new(err).context("open the data directory")),
        })?;
        // The store's lock is held, so these are a client's that was killed.
        let streams = settings.data_dir.join(STREAMS_DIR);
        match tokio::fs::remove_dir_all(&streams).await {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
                let err = anyhow::Error::new(err).context("clear the readers' directory");
                return Err(GetError::other(&err));
            }
            _ => {}
        }
        let endpoint = endpoint::client_endpoint(&settings.relays, &ResolvedDiscovery::default())
            .await
            .map_err(|err| GetError::other(&err))?;
        Ok(Self {
            settings,
            endpoint,
            store: Arc::new(store),
            deposits: Deposits::default(),
            outs: Locks::default(),
            readers: AtomicU64::new(0),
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

    /// Run `job` once every job before it is done with its key, and no job uses
    /// its destination.
    fn run(&self, mut job: Job) -> impl Future<Output = ()> + use<'_> {
        // The key's queue is in the order of these calls.
        let key = job.state.payment.hold();
        async move {
            let cancel = job.state.cancel.clone();
            let ready = async {
                key.await;
                match &job.work {
                    Work::Files { out } => Some(self.place(out).await),
                    Work::Stream { .. } => None,
                }
            };
            let Some(_place) = cancel.run_until_cancelled(ready).await else {
                return;
            };
            if job.state.begin() {
                let result = Box::pin(self.download(&mut job)).await;
                job.state.end(result);
            }
        }
    }

    /// A hold on the destination `out`, once no other job uses it.
    #[must_use = "dropping the hold lets the next job in"]
    async fn place(&self, out: &Path) -> Guard {
        let out = std::path::absolute(out).unwrap_or_else(|_| out.to_owned());
        self.outs.hold(out).await
    }

    async fn download(&self, job: &mut Job) -> Result<(), GetError> {
        let ready = async {
            self.settle(&job.state.payment.payer).await?;
            self.puller(job).await.map_err(|err| GetError::of(&err))
        };
        let mut puller = job
            .state
            .cancel
            .run_until_cancelled(ready)
            .await
            .ok_or(GetError::Cancelled)??;
        let escrows = puller.unconfirmed_escrows().clone();
        // A worker that dies still names them.
        let _ = job.state.deposits.set(escrows.clone());
        let (payment, listener) = (Arc::clone(&job.state.payment), job.listener.clone());
        let mut report = None;
        let result = {
            let fetch = self.fetch(&mut puller, job, &mut report);
            match (&payment.payer, listener) {
                (Payer::Capability(slot), Some(listener)) => {
                    let told =
                        tell_running_low(slot.funding_events(), || slot.generation(), listener);
                    tokio::select! {
                        result = fetch => result,
                        never = told => match never {},
                    }
                }
                _ => fetch.await,
            }
        };
        let warnings = end_warnings(report, puller.funding_shortfall().as_deref());
        let listener = job.listener.clone();
        tell_end(listener, puller.replacements(), warnings, END_WAIT).await;
        puller.finish().await;
        if let Payer::Own(key) = &payment.payer {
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
        let funding = match &job.state.payment.payer {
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
        .min_throughput_bps(settings.min_throughput_bps)
        .observer(Arc::new(Observer::of(job)))
        .build()
        .await
    }

    /// Fetch what `job` asks for. The warnings of a bundle's report go to
    /// `report`.
    async fn fetch(
        &self,
        puller: &mut BundlePuller,
        job: &mut Job,
        report: &mut Option<Vec<String>>,
    ) -> Result<(), GetError> {
        let (uri, state) = (&job.uri, &job.state);
        match &mut job.work {
            Work::Files { out } => Self::fetch_files(puller, uri, out, state, report).await,
            Work::Stream { reads, read_ahead } => {
                let reads = reads.take().ok_or(GetError::Cancelled)?;
                self.stream(puller, uri, (reads, *read_ahead), &state.cancel)
                    .await
            }
        }
    }

    /// Write the content of `uri` to `out`. A bundle's report puts its warnings
    /// in `report`.
    async fn fetch_files(
        puller: &mut BundlePuller,
        uri: &DecdnUri,
        out: &Path,
        state: &Arc<State>,
        report: &mut Option<Vec<String>>,
    ) -> Result<(), GetError> {
        let cancel = &state.cancel;
        let entry = match &uri.target {
            UriTarget::Blob => {
                let state = Arc::clone(state);
                let progress = move |received, total| {
                    state.plan(Some(total));
                    state.delivered("", received);
                };
                let end = puller
                    .fetch_blob(uri.hash, out, Some(&progress), cancel)
                    .await;
                return ended(end, Vec::new());
            }
            UriTarget::Bundle => None,
            UriTarget::BundleEntry(path) => Some(path),
            target => return Err(unsupported(target)),
        };
        let mut manifest = manifest(puller, uri.hash, out, cancel).await?;
        if let Some(path) = entry {
            keep_entry(&mut manifest, path)?;
        }
        // It can read whole files, and the other jobs run on this thread.
        let check = {
            let (manifest, out) = (manifest.clone(), out.to_owned());
            tokio::task::spawn_blocking(move || refuse_foreign(&manifest, &out))
        };
        match cancel.run_until_cancelled(check).await {
            None => return Err(GetError::Cancelled),
            Some(Ok(checked)) => checked?,
            Some(Err(err)) => return Err(GetError::other(&err.into())),
        }
        let outcome = puller.pull(&manifest, out, false, cancel).await;
        *report = Some(outcome.report.warnings);
        let failures = outcome
            .report
            .failures
            .into_iter()
            .map(|failure| FileFailure {
                path: failure.path,
                reason: failure.error,
            })
            .collect();
        ended(outcome.end, failures)
    }

    /// Answer `reads` of the one file `uri` names, until they close or
    /// `cancel` fires. What they fetch is deleted at the end.
    async fn stream(
        &self,
        puller: &mut BundlePuller,
        uri: &DecdnUri,
        (reads, read_ahead): (mpsc::Receiver<BlobRead>, Option<u64>),
        cancel: &CancellationToken,
    ) -> Result<(), GetError> {
        let data_dir = &self.settings.data_dir;
        let hash = match &uri.target {
            UriTarget::Blob => uri.hash,
            UriTarget::BundleEntry(path) => {
                let bundles = data_dir.join(BUNDLES_DIR);
                // Two fetches of one manifest would share its file.
                let name = blake3::Hash::from_bytes(uri.hash).to_hex();
                let place = bundles.join(name.as_str());
                let wait = self.place(&place);
                let Some(_place) = cancel.run_until_cancelled(wait).await else {
                    return Err(GetError::Cancelled);
                };
                let mut manifest = manifest(puller, uri.hash, &bundles, cancel).await?;
                keep_entry(&mut manifest, path)?;
                // Every entry of one path is the same file.
                let entry = manifest.entries.first();
                entry.ok_or_else(|| no_file(path))?.hash
            }
            target => return Err(unsupported(target)),
        };
        let reader = self.readers.fetch_add(1, Ordering::Relaxed);
        let scratch = data_dir.join(STREAMS_DIR).join(reader.to_string());
        let end = puller
            .stream_blob(hash, &scratch, read_ahead, reads, cancel)
            .await;
        if let Err(error) = tokio::fs::remove_dir_all(&scratch).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "what a reader fetched could not be deleted");
        }
        ended(end, Vec::new())
    }
}

/// The manifest of the bundle `hash`, kept in `dir`.
async fn manifest(
    puller: &mut BundlePuller,
    hash: [u8; 32],
    dir: &Path,
    cancel: &CancellationToken,
) -> Result<BundleManifest, GetError> {
    let fetched = cancel
        .run_until_cancelled(puller.fetch_manifest(hash, dir, true))
        .await;
    match fetched {
        Some(manifest) => manifest.map_err(|err| GetError::of(&err)),
        None => Err(GetError::Cancelled),
    }
}

/// Leave only the file at `path` in `manifest`.
fn keep_entry(manifest: &mut BundleManifest, path: &str) -> Result<(), GetError> {
    manifest.entries.retain(|entry| entry.path == path);
    if manifest.entries.is_empty() {
        return Err(no_file(path));
    }
    Ok(())
}

fn no_file(path: &str) -> GetError {
    GetError::Other {
        reason: format!("the bundle has no file {path}"),
    }
}

fn unsupported(target: &UriTarget) -> GetError {
    GetError::Other {
        reason: format!("a URI that names {target:?} is not supported"),
    }
}

/// What a pull that ended with `end` gives the application.
pub(crate) fn ended(end: BundleEnd, failures: Vec<FileFailure>) -> Result<(), GetError> {
    match end {
        BundleEnd::Complete if failures.is_empty() => Ok(()),
        BundleEnd::Complete => Err(GetError::Files { files: failures }),
        BundleEnd::Interrupted => Err(GetError::Cancelled),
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
                call_listener(Arc::clone(&listener), move |listener| {
                    listener.running_low(event)
                })
                .await;
                // The signal may be of the capability this call replaced.
                continue;
            }
        }
        if events.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// How long the end of a download waits for its listener ([`tell_end`]).
pub(crate) const END_WAIT: Duration = Duration::from_secs(10);

/// The warnings the end of a download tells: those of its bundle `report`,
/// which hold the funding shortfall, or else the puller's `shortfall`, one
/// line for each distinct warning.
pub(crate) fn end_warnings(report: Option<Vec<String>>, shortfall: Option<&str>) -> Vec<String> {
    report.unwrap_or_else(|| {
        let lines = shortfall.into_iter().flat_map(str::lines);
        lines.map(str::to_owned).collect()
    })
}

/// Tell `listener` what the end of a download leaves the application to act
/// on: each pool that its funding recovery `replaced`, in order, then each of
/// its `warnings`. The calls run one after another on a thread of their own.
/// The download waits for them up to `wait`, so the application hears of them
/// before its wait for the download returns. Past `wait`, the download ends
/// and the calls go on: a listener that waits for its own download or client
/// holds neither up for longer.
pub(crate) async fn tell_end(
    listener: Option<Arc<dyn FundingListener>>,
    replaced: Vec<decdn_client::PoolReplaced>,
    warnings: Vec<String>,
    wait: Duration,
) {
    let Some(listener) = listener else {
        return;
    };
    if replaced.is_empty() && warnings.is_empty() {
        return;
    }
    let calls = tokio::task::spawn_blocking(move || {
        for replaced in &replaced {
            let event = PoolReplaced::from(replaced);
            answered(std::panic::catch_unwind(AssertUnwindSafe(|| {
                listener.pool_replaced(event)
            })));
        }
        for message in warnings {
            answered(std::panic::catch_unwind(AssertUnwindSafe(|| {
                listener.warning(message)
            })));
        }
    });
    match tokio::time::timeout(wait, calls).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(error = %err, "the funding listener's thread failed"),
        Err(_) => tracing::warn!("the funding listener holds up the end of a download"),
    }
}

/// Log a listener call that failed or panicked.
fn answered(answer: std::thread::Result<Result<(), ListenerError>>) {
    match answer {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(error = %err, "the funding listener failed"),
        Err(_) => tracing::warn!("the funding listener panicked"),
    }
}

/// Run `call` with `listener` on a thread of its own, since the application's
/// code can block, and log a call that fails or panics.
pub(crate) async fn call_listener(
    listener: Arc<dyn FundingListener>,
    call: impl FnOnce(&dyn FundingListener) -> Result<(), ListenerError> + Send + 'static,
) {
    match tokio::task::spawn_blocking(move || call(listener.as_ref())).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(error = %err, "the funding listener failed"),
        Err(err) => tracing::warn!(error = %err, "the funding listener panicked"),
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
            _ => match err.downcast_ref::<PriceAboveLimit>() {
                Some(price) => Self::PriceLimit {
                    reason,
                    lowest_quote: price.lowest_quote,
                    limit: price.limit,
                },
                None if err.downcast_ref::<GaveUp>().is_some() => Self::NoProgress { reason },
                None => Self::Other { reason },
            },
        }
    }
}
