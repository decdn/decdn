//! The thread a sponsored client runs on, and its pulls.

use std::sync::Arc;
use std::time::Duration;

use decdn_common::config::ResolvedDiscovery;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
use decdn_incentive::store::StoreError;
use iroh::Endpoint;
use tokio::sync::{OnceCell, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::asking::{Attempted, Credentials, run_attempts};
use super::keyring::{Keyring, OnChain};
use super::state::{Job, Observer, PullState, serve};
use super::{
    Phase, PullRequest, SponsoredConfig, SponsoredError, Summary, TokenSource, failed, in_time,
    other,
};
use crate::bundle::{
    BundleEnd, BundleManifest, BundleOutcome, BundlePuller, Funding, ManifestEntry, NodeSelection,
    path_segment_problem, select_nodes,
};
use crate::credential::{Credential, CredentialSlot};
use crate::session::{ChainConfig, PullSite};
use crate::uri::{DecdnUri, UriTarget};

/// Run a client until `closing` fires, then drop all it holds. `ready` gets
/// whether it opened.
pub(super) fn run(
    config: SponsoredConfig,
    tokens: Arc<dyn TokenSource>,
    mut queue: mpsc::UnboundedReceiver<Job>,
    closing: &CancellationToken,
    ready: oneshot::Sender<Result<(), SponsoredError>>,
) {
    let opened = Worker::open(config, tokens).and_then(|worker| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(other)?;
        Ok((worker, runtime))
    });
    let (worker, runtime) = match opened {
        Ok(opened) => opened,
        Err(e) => {
            let _ = ready.send(Err(e));
            return;
        }
    };
    // A caller that dropped the open fired `closing`.
    let _ = ready.send(Ok(()));
    runtime.block_on(async {
        serve(&mut queue, closing, async |job: &Job| {
            Box::pin(worker.pull(job)).await
        })
        .await;
        // Ends the pulls still queued.
        drop(queue);
        if let Some(endpoint) = worker.endpoint.get() {
            endpoint.close().await;
        }
    });
}

/// What every pull of a client shares.
struct Worker {
    config: SponsoredConfig,
    chain: ChainConfig,
    tokens: Arc<dyn TokenSource>,
    store: Arc<dyn BuyerPoolStore>,
    /// Bound by the first pull.
    endpoint: OnceCell<Endpoint>,
}

/// What a pull's attempts hand on to the next.
#[derive(Default)]
struct Found {
    nodes: Option<NodeSelection>,
    /// The files to land. Fetched once for the pull: a second fetch would
    /// verify the same bytes again, and count as progress.
    manifest: Option<BundleManifest>,
    /// What every attempt downloaded so far.
    summary: Summary,
}

impl Worker {
    fn open(config: SponsoredConfig, tokens: Arc<dyn TokenSource>) -> Result<Self, SponsoredError> {
        let chain = ChainConfig::new(config.governance.clone(), vec![config.pool.clone()])
            .map_err(other)?;
        let store = RedbBuyerPoolStore::open(&config.data_dir).map_err(|e| match e {
            StoreError::AlreadyOpen { .. } => SponsoredError::Busy,
            e => other(e),
        })?;
        Ok(Self {
            config,
            chain,
            tokens,
            store: Arc::new(store),
            endpoint: OnceCell::new(),
        })
    }

    async fn pull(&self, job: &Job) -> Result<Summary, SponsoredError> {
        check(&job.request)?;
        // Before the first read of a chain, the capability's included.
        unless_cancelled(&job.state, self.chain.verify()).await?;
        let mut asking = Asking {
            keyring: Keyring::open(
                &self.config.data_dir,
                self.config.pool.deployment,
                Arc::clone(&self.tokens),
                OnChain(self.config.pool.clone()),
            )?,
            state: &job.state,
        };
        let mut found = Found::default();
        run_attempts(&mut asking, async |credential| {
            self.attempt(job, &mut found, credential).await
        })
        .await
    }

    /// One attempt, under one credential.
    async fn attempt(
        &self,
        job: &Job,
        found: &mut Found,
        credential: Credential,
    ) -> Attempted<Summary> {
        let built = Box::pin(self.puller(job, &mut found.nodes, credential));
        let mut puller = match unless_cancelled(&job.state, built).await {
            Ok(puller) => puller,
            Err(e) => {
                return Attempted {
                    verified: 0,
                    end: Err(e),
                };
            }
        };
        let end = fetch(&mut puller, job, found).await;
        let verified = puller.verified_bytes();
        puller.finish().await;
        Attempted { verified, end }
    }

    async fn puller(
        &self,
        job: &Job,
        nodes: &mut Option<NodeSelection>,
        credential: Credential,
    ) -> anyhow::Result<BundlePuller> {
        let SponsoredConfig {
            pool,
            data_dir,
            relays,
            discovery,
            max_rate_per_mb,
            ..
        } = &self.config;
        let site = PullSite {
            data_dir: data_dir.clone(),
            region: None,
            region_allowlist: Vec::new(),
        };
        let endpoint = self
            .endpoint
            .get_or_try_init(async || {
                crate::endpoint::client_endpoint(relays, &ResolvedDiscovery::default()).await
            })
            .await?;
        let nodes = if let Some(nodes) = nodes {
            nodes.clone()
        } else {
            let found = select_nodes(&self.chain, &site, discovery).await?;
            nodes.insert(found).clone()
        };
        // No wait for a swap: the next attempt runs under a new slot.
        let slot = CredentialSlot::new(credential.signer, credential.capability)?
            .with_swap_wait(Duration::ZERO);
        let funding = Funding::Delegated {
            slot,
            pool: pool.deployment,
        };
        let puller = BundlePuller::builder(
            self.chain.clone(),
            site,
            endpoint.clone(),
            Arc::clone(&self.store),
            funding,
            discovery.clone(),
            nodes,
        )
        .relays(relays.clone())
        .max_rate_per_mb(*max_rate_per_mb)
        .namespace(job.request.uri.namespace)
        .staging_target(staging_target(&job.request.uri))
        .observer(Arc::new(Observer(Arc::clone(&job.state))));
        in_time(puller.build()).await?
    }
}

/// Fetch what `job` names, and land it.
async fn fetch(
    puller: &mut BundlePuller,
    job: &Job,
    found: &mut Found,
) -> Result<Summary, SponsoredError> {
    let Job { request, state } = job;
    let manifest = if let Some(manifest) = &found.manifest {
        manifest
    } else {
        let manifest = match &request.uri.target {
            UriTarget::Blob => blob_manifest(request),
            UriTarget::Bundle | UriTarget::BundleEntry(_) => {
                let fetched = puller.fetch_manifest(request.uri.hash, &request.out_dir, true);
                select(unless_cancelled(state, fetched).await?, request)?
            }
        };
        state.plan(manifest.entries.len());
        found.manifest.insert(manifest)
    };
    let outcome = puller
        .pull(manifest, &request.out_dir, false, &state.cancel)
        .await;
    conclude(outcome, &mut found.summary)
}

/// What a pull's attempt that ended with `outcome` came to. Adds what it
/// downloaded to `summary`, the pull's so far.
pub(super) fn conclude(
    outcome: BundleOutcome,
    summary: &mut Summary,
) -> Result<Summary, SponsoredError> {
    let report = outcome.report;
    summary.downloaded_bytes = summary.downloaded_bytes.saturating_add(report.downloaded);
    summary.resumed_bytes = summary.resumed_bytes.saturating_add(report.resumed_bytes);
    match outcome.end {
        BundleEnd::Complete if report.failures.is_empty() => {
            summary.files = [report.fetched, report.linked, report.skipped, report.reused]
                .into_iter()
                .fold(0, u64::saturating_add);
            Ok(*summary)
        }
        BundleEnd::Complete => Err(SponsoredError::Entries(report.failures)),
        BundleEnd::Interrupted => Err(SponsoredError::Cancelled),
        BundleEnd::FundingNeeded { needed, .. } => Err(SponsoredError::Funding(needed)),
        BundleEnd::Stopped(e) => Err(failed(e)),
    }
}

/// `work`'s result, or [`SponsoredError::Cancelled`] once the pull is
/// cancelled, which drops `work`.
async fn unless_cancelled<T>(
    state: &PullState,
    work: impl Future<Output = anyhow::Result<T>>,
) -> Result<T, SponsoredError> {
    tokio::select! {
        biased;
        () = state.cancel.cancelled() => Err(SponsoredError::Cancelled),
        result = work => result.map_err(failed),
    }
}

/// The client's key and capability, as one pull asks for them.
struct Asking<'a> {
    keyring: Keyring<OnChain>,
    state: &'a PullState,
}

impl Credentials for Asking<'_> {
    type Credential = Credential;

    async fn stored(&self) -> Option<Credential> {
        tokio::select! {
            biased;
            // The renewal that follows ends the pull.
            () = self.state.cancel.cancelled() => None,
            stored = self.keyring.stored() => stored,
        }
    }

    async fn renew(&mut self) -> Result<Credential, SponsoredError> {
        self.state.set_phase(Phase::AwaitingToken);
        let credential = tokio::select! {
            biased;
            () = self.state.cancel.cancelled() => return Err(SponsoredError::Cancelled),
            credential = self.keyring.renew() => credential?,
        };
        self.state.set_phase(Phase::Finding);
        Ok(credential)
    }
}

/// Refuse a file name the pull cannot use.
pub(super) fn check(request: &PullRequest) -> Result<(), SponsoredError> {
    let Some(name) = &request.file_name else {
        return Ok(());
    };
    let problem = if request.uri.target == UriTarget::Bundle {
        Some("a whole bundle keeps its own file names")
    } else if name.contains('/') {
        Some("it is a path, and not one name")
    } else {
        path_segment_problem(name)
    };
    problem.map_or(Ok(()), |problem| {
        Err(SponsoredError::Other(format!(
            "the file name {name:?} cannot be used: {problem}"
        )))
    })
}

/// The directory name a pull of `uri` stages under, one per thing a pull can
/// land: a pull resumes from it, whatever else lands in the same directory.
pub(super) fn staging_target(uri: &DecdnUri) -> String {
    let lands = DecdnUri::new(uri.hash, uri.target.clone(), None);
    blake3::hash(lands.to_string().as_bytes())
        .to_hex()
        .to_string()
}

/// What a pull of a lone blob lands: it, as the one file of a bundle.
pub(super) fn blob_manifest(request: &PullRequest) -> BundleManifest {
    let hash = request.uri.hash;
    let name = request
        .file_name
        .clone()
        .unwrap_or_else(|| alloy::hex::encode(hash));
    BundleManifest::new(hash, vec![ManifestEntry::new(name, hash, None)])
}

/// What `request` lands of the bundle `manifest`: all of it, or its one file.
pub(super) fn select(
    mut manifest: BundleManifest,
    request: &PullRequest,
) -> Result<BundleManifest, SponsoredError> {
    let UriTarget::BundleEntry(path) = &request.uri.target else {
        return Ok(manifest);
    };
    let Some(entry) = manifest.entries.into_iter().find(|e| e.path == *path) else {
        return Err(SponsoredError::Other(format!(
            "the bundle has no file {path:?}"
        )));
    };
    manifest.entries = vec![match &request.file_name {
        Some(name) => entry.land_at(name),
        None => entry,
    }];
    Ok(manifest)
}
