//! The blob route of `decdn get` (`decdn:<hash>`): the client-side paid pull
//! of a single content-addressed blob over `cdn/client/v1` (issues #391, #940).
//!
//! The turnkey paid pull: dial a node by explicit
//! `--node-id`/`--addr`/`--relay-url` (or auto-discover the holders, #936),
//! **auto-open-or-reuse** the caller's own `PaymentPool` deposit, take the
//! blob's proven size (the winning holder's answer to a voucher-less open,
//! whose stream the first leg adopts, or the header of the first leg's open
//! when there is none), and fetch it through the acquire loop
//! ([`decdn_client::acquire`]) across one [`decdn_client::PeerSource`] lane
//! per holder (signing cumulative vouchers, resuming each lane's persisted
//! watermark, verifying the `operator_sig` recovers to the provider, ADR 005 § Signer binding).
//! Every byte is bao-verified; each lane's new watermark is persisted, and the
//! file is exported once every byte is verified. A holder that faults cools and
//! returns; the command ends on done, a fault only the user can fix, or the stop
//! policy.
//!
//! Pool lifecycle: the caller's live pool in the persistent
//! [`decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore`] is reused (the `(signer, provider)` lane watermark is
//! resumed) — and topped up on-chain via `topUp` (best effort) when its
//! pool-wide remaining deposit has run low, so a sustained series of fetches
//! isn't stranded;
//! otherwise one is opened on-chain (USDC `approve` if needed → `openPool`) via
//! the shared [`decdn_client::buyer_pool::open_pool`] kernel and recorded.
//! One pool fans out to every provider the caller pays (ADR 003) — there is no
//! per-provider open. The chain coordinates resolve flag >
//! `[blockchain]`/`[identity]` config > default.
//!
//! Discovery, lane building and pool funding are `decdn-client`'s engine
//! seams ([`decdn_client::targets`], [`decdn_client::lanes`],
//! [`decdn_client::funding`], [`decdn_client::lane_sources`]), which
//! the bundle route ([`super::bundle_pull`]) drives too. This module resolves the command's flags
//! and config into their inputs, and renders what the fetch did.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

use alloy::primitives::U256;
use anyhow::Context as _;
use decdn_client::ProvenSize;
use decdn_client::bundle::{BundleManifest, MalformedManifest};
use decdn_client::buyer_pool::{OwnedPayer, UnconfirmedEscrows, WalletShortfall};
use decdn_client::funding::{PoolFunder, RunFunding, cached_pool_token, discovery_ctx};
use decdn_client::lane_sources::{FaultContext, FirstLeg, LaneSources, discovery_span};
use decdn_client::lanes::{LaneDeps, LanePayer, STALL_WINDOW, SettleOnDrop};
use decdn_client::payer_window::PayAheadPolicy;
use decdn_client::pool_route::{PoolPasses, PoolRoute};
use decdn_client::receipt::ReceiptEvidence;
use decdn_client::session::{
    ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, GovernanceChain, PinnedNode,
    PoolOpen, ProxyWarmingParams, PullSite,
};
use decdn_client::targets::{
    OpenOpts, OpenSpec, ResolveConfigFault, holders_or_none, resolve_or_end, resolve_target_node,
};
use decdn_client::unseal::{KeySet, UnsealReader};
use decdn_client::{
    Connections, CredentialSlot, DownloadTarget, Downloader, Holder, LaneLedgers,
    NoAffordableSource, NoCache, OriginsNote, PeerHealth, PeerStore, PoolContext, PoolReplaced,
    PriceAboveLimit, ProgressCallback, ProgressClock, PullConfig, PullDeadlines, RecoveryGate,
    ScratchStores, SourceRole, StopPolicy, StreamStores, Streamer, UpstreamRefused,
    UpstreamVoucherRejected,
};
use decdn_common::cli::{self, common::expand_tilde};
use decdn_common::config::{FileConfig, load_file_config};
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::eth_identity::{PasswordUse, load_signer};
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::rate::min_payment;
use decdn_incentive::{CapabilityGrant, PoolId, operator_registry_domain};
use decdn_protocol::client::StreamError;
use decdn_seal::Layout;
use iroh::{Endpoint, PublicKey, RelayUrl};

use decdn_client::endpoint as client_endpoint;
use decdn_client::provider;

use super::activity::ActivityRecorder;
use super::buyer_store::{DataDirSource, chain_adoption_for_buy, open_client_store_for_buy};
use super::chain_ctx;
use super::fetch_timings::{FetchTimings, Mark};
use super::interrupt::{Interrupt, Interrupted, name_held_escrows, stop_signal};
use super::seal::{UnsealError, UnsealFault};
use super::tab_progress::TabProgress;
use decdn_client::ordered_writes::OrderedWrites;

use decdn_client::uri::{DecdnUri, UriTarget};

/// Build the blob `decdn get` delivery progress bar (#1118). Drawn to stderr and
/// TTY-aware — `indicatif` hides it automatically when stderr is not a terminal,
/// so a piped/redirected fetch emits no bar. A steady tick animates the spinner
/// during the pre-byte connect/handshake so the command never looks hung. The
/// bar counts verified **content** bytes against the blob's `total_bytes` — the
/// unit the [`decdn_client::ProgressCallback`] reports — so length and
/// position share one unit and the bar fills to exactly 100%. The acquire loop
/// reports one monotonic total the lanes fold their per-leg deltas into, so
/// the bar never jumps between lanes' divergent local positions.
fn new_progress_bar() -> indicatif::ProgressBar {
    let style = indicatif::ProgressStyle::with_template(
        // Rate/ETA come from `{msg}` (see `delivery_progress`), not the built-in
        // `{bytes_per_sec}`/`{eta}` — those swing wildly on bursty chunk arrival.
        "{spinner:.green} {bytes}/{total_bytes} {msg}[{wide_bar:.cyan/blue}]",
    )
    // A bad template is a programming error, not a runtime one; fall back to the
    // built-in bar rather than panic (clippy forbids `unwrap`/`expect`).
    .unwrap_or_else(|_| indicatif::ProgressStyle::default_bar())
    .progress_chars("=>-");
    // When client logging is enabled, share stderr with the tracing subscriber
    // through its `MultiProgress` so log lines do not corrupt the bar; a no-op
    // (returns the bar unchanged) on the default no-subscriber path. The bar is
    // attached before it is styled or ticked: either would draw a detached bar
    // straight to stderr, leaving an orphan line the container never clears.
    // `AndClear`: a bar dropped unfinished (a Ctrl-C) clears its line too.
    let bar = crate::logging::attach_progress_bar(
        indicatif::ProgressBar::new(0).with_finish(indicatif::ProgressFinish::AndClear),
    );
    bar.set_style(style);
    bar.enable_steady_tick(Duration::from_millis(120));
    bar
}

/// Chain coordinates resolved flag > `[blockchain]`/`[identity]` config >
/// default. Pure (parse-only) so the precedence is unit-testable.
#[derive(Debug)]
pub(crate) struct ResolvedChain {
    /// The governance chain and the payment pools the command can pay
    /// through. The governance `operator_registry` comes from the flag or
    /// `blockchain.operator_registry_address`, and resolving fails without it.
    pub(crate) config: ChainConfig,
    /// Where the command keeps its state, and the client's region. The data
    /// dir holds the buyer-pool redb store and (by default) the keystore. It
    /// is client-scoped (`~/.decdn/client`) unless an explicit
    /// `--data-dir`/`identity.data_dir` is given. The region is `--region` >
    /// `identity.region`. The region allowlist is `[client] region_allowlist`;
    /// invalid entries (fail `Region::parse`) are dropped with a
    /// `tracing::warn!` in [`resolve_chain`] rather than failing config
    /// resolution — a typo'd region code shrinks the filter, it does not
    /// break the fetch.
    pub(crate) site: PullSite,
    pub(crate) keystore: PathBuf,
    /// File holding the keystore password, consulted after the
    /// `DECDN_KEYSTORE_PASSWORD` env var and before a prompt. CLI/env-only, like
    /// the daemon's `ResolvedBlockchain::keystore_password_file` — passwords do
    /// not belong in a config file even by reference.
    pub(crate) keystore_password_file: Option<PathBuf>,
    /// Which step of the ladder produced the data dir. A node's data dir
    /// is acceptable when the operator named it and not when it merely fell out
    /// of the config file, so the guard needs the provenance, not just the path
    /// (#2082).
    pub(crate) data_dir_source: DataDirSource,
    /// Deposit to escrow when OPENING a pool, and the target a reused pool's
    /// proactive refill restores toward once it has served verified bytes.
    pub(crate) working_deposit: U256,
    pub(crate) max_approve: bool,
}

impl ResolvedChain {
    /// How the command funds its pool. A delegated command (`--capability`)
    /// opens no pool, so it adopts none either. A self-owned one adopts the
    /// wallet's live pool only when neither the data dir nor the keystore
    /// belongs to a node ([`chain_adoption_for_buy`]), and opens a pool when
    /// it has none; `decdn get --dry-run` narrows that ([`PoolOpen::Refused`]).
    ///
    /// # Errors
    ///
    /// The owner of the data dir or the keystore's dir cannot be told.
    pub(crate) fn deposit_policy(&self, delegated: bool) -> anyhow::Result<DepositPolicy> {
        let (adoption, open) = if delegated {
            (ChainAdoption::Refused, PoolOpen::Refused)
        } else {
            (
                chain_adoption_for_buy(&self.site.data_dir, &self.keystore)?,
                PoolOpen::Allowed,
            )
        };
        Ok(DepositPolicy {
            working_deposit: self.working_deposit,
            max_approve: self.max_approve,
            adoption,
            open,
        })
    }
}

/// Parse `[client] region_allowlist` into [`decdn_protocol::Region`]s.
/// Parsed here — not carried as raw strings — so an invalid code is reported
/// once at config-resolution time rather than on every fetch's discovery
/// path. An entry that fails `Region::parse` is dropped, not fatal: it costs
/// the filter one entry, not the whole fetch. Absent `[client]` or an absent
/// `region_allowlist` both yield an empty `Vec`, which is a no-op filter.
fn parse_region_allowlist(file: &FileConfig) -> Vec<decdn_protocol::Region> {
    file.client
        .as_ref()
        .and_then(|c| c.region_allowlist.as_ref())
        .into_iter()
        .flatten()
        .filter_map(|code| {
            let parsed = decdn_protocol::Region::parse(code);
            if parsed.is_none() {
                tracing::warn!(
                    "client.region_allowlist entry {code:?} is not a recognized \
                     region code; dropping it from the filter"
                );
            }
            parsed
        })
        .collect()
}

/// The governance chain's id and RPC endpoint: the flag, else
/// `[blockchain]`. The id defaults to the initial network's; the endpoint is
/// required, because the registry and the signature domains live there.
///
/// # Errors
///
/// No governance RPC endpoint is named.
fn resolve_governance(
    args: &cli::GovernanceChainArgs,
    file: &FileConfig,
) -> anyhow::Result<(u64, String)> {
    let chain_id = chain_ctx::resolve_chain_id(args.governance_chain_id, file);
    let rpc_url = args
        .governance_rpc_url
        .clone()
        .or_else(|| file.blockchain.as_ref().and_then(|b| b.rpc_url.clone()))
        .context(
            "governance rpc_url not set (--governance-rpc-url or blockchain.rpc_url): the \
             node registry and the signature domains live on the governance chain",
        )?;
    Ok((chain_id, rpc_url))
}

pub(crate) fn resolve_chain(
    args: &cli::ClientFetchArgs,
    file: &FileConfig,
) -> anyhow::Result<ResolvedChain> {
    let bc = file.blockchain.as_ref();
    let (governance_chain_id, governance_rpc_url) = resolve_governance(&args.governance, file)?;
    let payment_pools = chain_ctx::resolve_payment_pools(&args.payment, file, governance_chain_id)?;

    // Required: every answer's signature verifies under the `OperatorRegistry`
    // domain, and auto-discovery reads its registry.
    let cb_raw = args
        .operator_registry_address
        .clone()
        .or_else(|| bc.and_then(|b| b.operator_registry_address.clone()))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "operator_registry_address not set (--operator-registry-address or \
                 blockchain.operator_registry_address)"
            )
        })?;
    let operator_registry =
        super::chain_ctx::parse_nonzero_address(&cb_raw, "operator_registry_address")?;
    // Optional: without it, a fetch that no node serves asks no origins.
    let origin_assignment = bc
        .and_then(|b| b.origin_assignment_address.as_deref())
        .filter(|raw| !raw.is_empty())
        .map(|raw| chain_ctx::parse_nonzero_address(raw, "origin_assignment_address"))
        .transpose()?;

    let region = args
        .region
        .clone()
        .or_else(|| file.identity.as_ref().and_then(|i| i.region.clone()));

    // The `[client] region_allowlist` pre-filters discovery/probing.
    let region_allowlist = parse_region_allowlist(file);

    // Client data dir: an explicit `--data-dir`/`identity.data_dir` wins,
    // otherwise the client-scoped `~/.decdn/client` (not the node-shaped
    // `~/.decdn`, so a pure client install doesn't masquerade as a node).
    // Which step won is carried forward: on a node host `identity.data_dir`
    // points at the daemon's dir, and buying from there under the node's own
    // keystore is a refusal unless the operator asked for it by name (#2082).
    let (data_dir, data_dir_source) =
        chain_ctx::resolve_data_dir(args.data_dir.as_deref(), file, cli::default_client_data_dir)?;

    // Keystore: an explicit `--keystore`/`blockchain.eth_keystore` wins; otherwise
    // `keystore.json` under the (client-scoped) data dir.
    let keystore = chain_ctx::resolve_keystore(args.keystore.as_deref(), file, &data_dir);

    // The deposit knob carries the same invariant the daemon resolver
    // (`resolve_blockchain_into`) enforces, and it must be checked HERE too: this
    // path resolves the raw `[blockchain]` table plus the CLI flags without going
    // through that resolver, so without this the client would accept a config file
    // `decdn config validate` rejects, and `--working-deposit-micro-usdc 0` would
    // surface as an opaque `openPool` `ZeroAmount` revert instead of a load-time
    // message. Keep the wording in step with `resolve_blockchain_into`.
    let working_deposit_micro_usdc = args
        .working_deposit_micro_usdc
        .or_else(|| bc.and_then(|b| b.buyer_working_deposit_micro_usdc))
        .unwrap_or(decdn_common::config::DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC);
    anyhow::ensure!(
        working_deposit_micro_usdc > 0,
        "buyer_working_deposit_micro_usdc must be > 0 (openPool reverts ZeroAmount on a \
         zero deposit) — set --working-deposit-micro-usdc or \
         blockchain.buyer_working_deposit_micro_usdc"
    );
    let working_deposit = U256::from(working_deposit_micro_usdc);
    // Client default: exact (deposit-sized) USDC approval, not an unlimited
    // standing allowance. `buyer_max_approve = true` opts a power user back into
    // the node/operator posture. (The daemon's own default stays unlimited.)
    let max_approve = bc.and_then(|b| b.buyer_max_approve).unwrap_or(false);

    Ok(ResolvedChain {
        config: ChainConfig::new(
            GovernanceChain {
                rpc_url: governance_rpc_url,
                chain_id: governance_chain_id,
                operator_registry,
                origin_assignment,
            },
            payment_pools,
        )?,
        site: PullSite {
            data_dir,
            region,
            region_allowlist,
        },
        keystore,
        keystore_password_file: args.keystore_password_file.as_deref().map(expand_tilde),
        data_dir_source,
        working_deposit,
        max_approve,
    })
}

/// Every retrieval flag at its default, as clap parses an empty command
/// line: the base a command that takes only some of `decdn get`'s flags
/// (`decdn probe`) fills its own into, so the defaults have one definition.
///
/// # Errors
///
/// Never in practice: the defaults parse.
pub(crate) fn default_fetch_args() -> anyhow::Result<cli::ClientFetchArgs> {
    use clap::{Args as _, FromArgMatches as _};
    let matches = cli::ClientFetchArgs::augment_args(clap::Command::new("decdn"))
        .try_get_matches_from(["decdn"])
        .context("the retrieval flags' defaults")?;
    cli::ClientFetchArgs::from_arg_matches(&matches).context("the retrieval flags' defaults")
}

/// Client-side proxy-warming knobs (#1174, ADR 037), distilled from
/// [`cli::ClientFetchArgs`]. RTT thresholds are held as `f64` ms to compare
/// directly against discovery RTTs.
pub(crate) fn proxy_warming(args: &cli::ClientFetchArgs) -> ProxyWarmingParams {
    // Widen through u32 so the u64 → f64 cast is lossless (ms knobs are
    // small); saturate the implausible overflow rather than lose precision.
    let ms = |v: u64| f64::from(u32::try_from(v).unwrap_or(u32::MAX));
    ProxyWarmingParams {
        enabled: args.proxy_warming,
        rtt_threshold_ms: ms(args.proxy_warming_rtt_threshold_ms),
        margin_ms: ms(args.proxy_warming_margin_ms),
    }
}

/// The pull tunables the payer-window flags name: how far this payer pays
/// ahead of delivery, per node, and how it treats a node that loses it credit
/// (ADR 003 § Credit Window).
pub(crate) const fn pull_config(args: &cli::ClientFetchArgs) -> PullConfig {
    PullConfig::new().with_pay_ahead(PayAheadPolicy {
        cap_micro_usdc: args.pay_ahead_cap,
        divisor: args.pay_ahead_divisor,
        loss_weight: args.loss_weight,
    })
}

/// Seeds the process's payer windows from the peer store when a fetch starts
/// and writes them back when it ends, so a node's earned window and recorded
/// losses outlive the process.
struct PayerTrust {
    store: PeerStore,
}

impl PayerTrust {
    fn open(data_dir: &std::path::Path) -> Self {
        let store = PeerStore::open(data_dir);
        store.seed_windows(decdn_client::payer_window::PayerWindows::process());
        Self { store }
    }
}

impl Drop for PayerTrust {
    fn drop(&mut self) {
        if let Err(e) = self
            .store
            .save_windows(decdn_client::payer_window::PayerWindows::process())
        {
            tracing::warn!(error = %format_args!("{e:#}"), "could not save the payer window record");
        }
    }
}

/// How the command finds a blob's holders, from its flags: the `--node-id`
/// it pins (with any `--addr`), or discovery.
///
/// # Errors
///
/// A [`ResolveConfigFault`] for a malformed `--node-id`.
pub(crate) fn discovery_options(args: &cli::ClientFetchArgs) -> anyhow::Result<DiscoveryOptions> {
    pull_config(args).apply_pay_ahead();
    Ok(DiscoveryOptions {
        pinned: pinned_node(args)?,
        rediscover: args.rediscover,
        max_sources: args.max_sources,
        registry_timeout: args.discovery_cap(),
        proxy_warming: proxy_warming(args),
    })
}

/// The node `--node-id` pins, or `None` to discover.
fn pinned_node(args: &cli::ClientFetchArgs) -> anyhow::Result<Option<PinnedNode>> {
    let Some(raw) = &args.node_id else {
        return Ok(None);
    };
    let node_id = PublicKey::from_str(raw).map_err(|e| {
        anyhow::Error::new(ResolveConfigFault(format!(
            "invalid --node-id {raw:?}: {e}"
        )))
    })?;
    Ok(Some(PinnedNode {
        node_id,
        addr: args.addr,
    }))
}

/// Reconnect an opaque `delivery refused: NotFound` to its likely cause: the
/// pool cannot cover what the node reserves before serving. The node collapses
/// that refusal onto a bare `NotFound` — indistinguishable, without this, from
/// a genuinely absent/blacklisted/wrong hash. Scoped to a signed `NotFound`
/// refusal — a size or blacklist refusal is not fixed by a larger deposit — so
/// every other error is returned verbatim.
pub(crate) fn annotate_cache_miss(err: anyhow::Error, ctx: &PoolContext) -> anyhow::Error {
    // The signed refusal carries the node's quoted `rate_per_mb`, and the
    // pool's own deposit and cumulative paid amount on this lane are right
    // here, so the comparison uses only OUR pool and data the node already
    // sent us — it does not weaken the deliberate collapse of seven reject
    // reasons onto `NotFound` (which exists so a prober cannot map other
    // clients' balances).
    let Some(quoted_rate) = err
        .downcast_ref::<UpstreamRefused>()
        .filter(|refused| matches!(refused.error(), StreamError::NotFound))
        .and_then(UpstreamRefused::evidence)
        .map(|resp| resp.body.rate_per_mb)
    else {
        return err;
    };
    // The node's pre-flight reservation is one chunk (the ramp floor); the window
    // only widens as this pool pays, so one chunk is the true lower bound on what
    // it reserves before serving. Estimated with the fixed `CHUNK_BYTES`, since we
    // cannot read the node's config — and because `CHUNK_BYTES == BYTES_PER_MB`,
    // that estimate is exactly the quoted per-MB rate. The miss direction is "we
    // stay silent when we could have spoken" — never a fabricated shortfall — so
    // it is phrased as a possibility and as a lower bound.
    // A zero quoted rate estimates 0, which any headroom covers, so a free
    // quote is never annotated.
    let headroom = ctx.deposit.saturating_sub(ctx.prior_amount);
    let estimate = min_payment(decdn_protocol::client::CHUNK_BYTES, quoted_rate);
    if headroom >= estimate {
        return err;
    }
    err.context(format!(
        "this pool's remaining deposit ({headroom}) is below the ~{estimate} the node \
         reserves before serving at its quoted rate of {quoted_rate} per MB. The fetch \
         path already auto-refills below a low-water mark, so reaching this means the \
         configured working deposit is itself too small: raise \
         `--working-deposit-micro-usdc` (or `blockchain.buyer_working_deposit_micro_usdc`) \
         and retry"
    ))
}

/// The largest bundle manifest that the gateway and
/// `decdn get decdn:<hash>/<path> -o -` read into memory, in bytes and in MiB
/// (the unit of `--max-blob-mb`). A bundle pull's manifest fetch takes the
/// same cap.
pub(crate) use decdn_client::bundle::{MAX_MANIFEST_BYTES, MAX_MANIFEST_MB};

/// The context of a [`MalformedManifest`] error: the raw blob is the same
/// manifest bytes, so only the publisher can fix it.
pub(crate) const MALFORMED_MANIFEST: &str =
    "the bundle's manifest is malformed; its publisher must publish a fixed manifest";

/// The [`BundleManifest::parse`] error `err` with its context:
/// [`MALFORMED_MANIFEST`] for a malformed manifest, else `not_a_manifest`.
pub(crate) fn manifest_parse_context<C>(err: anyhow::Error, not_a_manifest: C) -> anyhow::Error
where
    C: std::fmt::Display + Send + Sync + 'static,
{
    if err.is::<MalformedManifest>() {
        err.context(MALFORMED_MANIFEST)
    } else {
        err.context(not_a_manifest)
    }
}

/// The `--max-blob-mb` a manifest fetch runs with, given the caller's. The cap
/// bounds what the lanes request, and so pay for, to the largest manifest.
/// `0` is no cap, so it takes the manifest cap too.
pub(crate) fn manifest_cap_mb(max_blob_mb: u64) -> u64 {
    match max_blob_mb {
        0 => MAX_MANIFEST_MB,
        mb => mb.min(MAX_MANIFEST_MB),
    }
}

/// `decdn get decdn:<hash>`: fetch the blob `uri` names over `cdn/client/v1`,
/// auto-opening/reusing the caller's `PaymentPool` deposit, and write it
/// to `output` once every byte is verified (or stream it to stdout when `output`
/// is `-`). `config_path`
/// (the global `--config`) supplies relays (#935), discovery (#936), and chain
/// coordinates.
///
/// `decdn get decdn:<hash>/<path> -o -` runs here too. It fetches the bundle
/// manifest into memory, then streams the blob of the entry `<path>` names to
/// stdout. Both fetches share one host and one payer, so the keystore unlocks
/// once.
///
/// With `--node-id` the node is dialed explicitly. Without it, `fetch`
/// auto-discovers (#936): read the active set from `OperatorRegistry`, open a
/// random, region-first sample of candidates, and pay each node's lane to the
/// operator its answer recovers to, striping across them (#1174).
///
/// # Errors
///
/// [`Interrupted`] on Ctrl-C, [`decdn_client::GaveUp`] once the stop policy's
/// no-progress limit passes, or the fault that ended the fetch. A fetch that
/// ends with an `openPool` or `topUp` that no local record credits yet, or with
/// one that escrowed with no local record crediting it, carries
/// [`super::interrupt::UnreconciledEscrows`], as context on any of those or as the
/// error of a fetch that otherwise succeeded. A pending transaction the error
/// carries, or an untracked one whose tx a failure's text names, is not
/// repeated there. A Ctrl-C or a give-up names every untracked one, because
/// `main` prints only its stop line.
pub(crate) async fn fetch(
    args: &cli::GetArgs,
    output: &Path,
    uri: &DecdnUri,
    config_path: Option<&Path>,
    evidence: &Arc<ReceiptEvidence>,
    activity: Option<&Arc<ActivityRecorder>>,
    unseal: Option<KeySet>,
) -> anyhow::Result<()> {
    let timings = FetchTimings::start();
    let (host, delegation) = FetchHost::open(&args.common, config_path, false).await?;
    timings.mark(Mark::Endpoint);
    let payer = Payer::keystore(delegation).with_receipt(Arc::clone(evidence));
    // A Ctrl-C drops the fetch mid-transfer: each drive's drop guard queues
    // what it paid for recording, and the store beside the output is the next
    // run's resume prefix. The handle outlives the fetch, so an `openPool` or `topUp` that a
    // Ctrl-C or a fault dropped before its record committed is still named.
    let mut interrupt = Interrupt::watch(host.escrows.clone());
    let result = tokio::select! {
        result = fetch_target(
            &host,
            &payer,
            (args, activity, unseal.as_ref()),
            output,
            uri,
            &timings,
        ) => result,
        () = interrupt.wait() => Err(Interrupted.into()),
    };
    // On every exit, a Ctrl-C's included: the gate lists a replacement whose
    // fetch was dropped too.
    print_reclaim_notes(&payer.replacements());
    let result = name_held_escrows(result, &host.escrows);
    let output = if wants_stdout(output) {
        "stdout"
    } else {
        "file"
    };
    timings.log(output, result.is_ok());
    // On every exit, a Ctrl-C's included: what the drives queued is durable
    // before the command returns.
    host.close().await;
    result
}

/// Fetch what `uri` names on `host` to `output`: the blob itself, or for an
/// entry URI the blob of that bundle entry. With `unseal`, the blob is a
/// sealed one and its plaintext goes to `output`.
async fn fetch_target(
    host: &FetchHost,
    payer: &Payer,
    (args, activity, unseal): (
        &cli::GetArgs,
        Option<&Arc<ActivityRecorder>>,
        Option<&KeySet>,
    ),
    output: &Path,
    uri: &DecdnUri,
    timings: &FetchTimings,
) -> anyhow::Result<()> {
    let progress = activity.map(|activity| {
        let activity = Arc::clone(activity);
        Arc::new(move |received, expected| activity.progress(received, expected))
            as Arc<ProgressCallback>
    });
    let blob = |hash| BlobFetch {
        progress: progress.clone(),
        estimate: true,
        read_ahead: None,
        size_cap: None,
        range: None,
        size_only: false,
        end_without_holder: false,
        hash,
        namespace: uri.namespace,
        output: output.to_path_buf(),
        common: args.common.clone(),
        unseal: unseal.cloned(),
    };
    match &uri.target {
        UriTarget::Blob => fetch_to_output(host, payer, blob(uri.hash), timings).await,
        UriTarget::BundleEntry(path) => {
            let hash = fetch_entry_hash(host, payer, args, uri, path).await?;
            fetch_to_output(host, payer, blob(hash), timings)
                .await
                .with_context(|| {
                    format!(
                        "fetch bundle entry {path:?} (blob {})",
                        blake3::Hash::from_bytes(hash).to_hex()
                    )
                })
        }
        _ => anyhow::bail!("only a blob or one bundle entry streams as one blob"),
    }
}

/// Fetch `blob` to its `--output`: stdout for `-`, else the file.
///
/// With `--unseal`, a file fetch first downloads the sealed blob to
/// [`sealed_path`], resuming like any file download, then opens it into the
/// file and removes it. A sealed blob that does not open stays. A run that finds
/// the sealed blob there, or at the output itself where a run without
/// `--unseal` put it, opens it without a fetch.
///
/// # Errors
///
/// The fetch or the open fails, or a file that may hold the blob cannot be
/// read. [`Interrupted`] when a signal stops the open.
async fn fetch_to_output(
    host: &FetchHost,
    payer: &Payer,
    mut blob: BlobFetch,
    timings: &FetchTimings,
) -> anyhow::Result<()> {
    let keys = match &blob.unseal {
        Some(keys) if !wants_stdout(&blob.output) => keys.clone(),
        _ => return fetch_on(host, payer, &blob, &mut Sink::Output, timings).await,
    };
    let sealed = sealed_path(&blob.output)?;
    let dest = std::mem::replace(&mut blob.output, sealed.clone());
    let held = held_blob(&sealed, &dest, blob.hash).await?;
    if held.is_none() {
        fetch_on(host, payer, &blob, &mut Sink::Output, timings).await?;
    }
    open_download(held.unwrap_or(&sealed), keys, &dest, stop_signal()).await
}

/// Where an unsealed download to the file `dest` keeps the sealed blob until it
/// opens: `<dest>.decdn-sealed`, beside `dest`.
fn sealed_path(dest: &Path) -> anyhow::Result<PathBuf> {
    let mut name = dest
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("{} names no file", dest.display()))?
        .to_os_string();
    name.push(".decdn-sealed");
    Ok(dest.with_file_name(name))
}

/// The file that already holds the blob `hash`: `sealed`, or else `dest`.
///
/// # Errors
///
/// As [`holds_blob`].
async fn held_blob<'a>(
    sealed: &'a Path,
    dest: &'a Path,
    hash: [u8; 32],
) -> anyhow::Result<Option<&'a Path>> {
    for path in [sealed, dest] {
        if holds_blob(path, hash).await? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

/// Whether `path` is a file that holds the blob `hash`.
///
/// # Errors
///
/// `path` is there and cannot be read: to take it for another blob would pay
/// for this one again.
async fn holds_blob(path: &Path, hash: [u8; 32]) -> anyhow::Result<bool> {
    let unreadable = || {
        format!(
            "check whether {} holds the blob; make it readable, or remove it to fetch the blob",
            path.display()
        )
    };
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Ok(false),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err).with_context(unreadable),
    }
    let file = path.to_path_buf();
    let found = tokio::task::spawn_blocking(move || super::seal::hash_file(&file))
        .await
        .context("the hash task failed")?
        .with_context(unreadable)?;
    Ok(*found.as_bytes() == hash)
}

/// Open the sealed blob `sealed` with `keys` into the file `dest`, remove it
/// and print the summary line. A blob that does not open stays. `sealed` may be
/// `dest`, which the plaintext then replaces. `stop`, which a signal resolves,
/// ends the open and removes the plaintext's temp file.
///
/// # Errors
///
/// The blob does not open or `dest` cannot be written; the error says what
/// another run needs. [`Interrupted`] when `stop` resolves.
async fn open_download(
    sealed: &Path,
    keys: KeySet,
    dest: &Path,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let opened = tokio::select! {
        biased;
        () = stop => return Err(Interrupted.into()),
        opened = super::seal::open_to_file(sealed, keys, dest, "--unseal") => opened,
    };
    let opened = opened.map_err(|err| {
        let kept = kept_blob_advice(&err, sealed);
        err.context(kept)
    })?;
    // No await follows the rename to `dest`: a Ctrl-C there would report a
    // finished run as one to run again, and that run would pay for the blob
    // again.
    if sealed != dest
        && let Err(err) = std::fs::remove_file(sealed)
    {
        eprintln!(
            "warning: could not remove the sealed blob {}: {err}",
            sealed.display()
        );
    }
    println!("opened {opened} bytes -> {}", dest.display());
    Ok(())
}

/// What to do about the open of `sealed` that failed with `err`. Only a blob
/// that a key may open asks for another key.
fn kept_blob_advice(err: &anyhow::Error, sealed: &Path) -> String {
    let sealed = sealed.display();
    match err.downcast_ref::<UnsealError>().map(UnsealError::fault) {
        Some(UnsealFault::NotSealed) => format!(
            "the blob is not a sealed blob, so no key opens it; its own bytes are at {sealed}"
        ),
        Some(UnsealFault::DoesNotOpen) => format!(
            "the sealed blob is kept at {sealed}; run the command again with keys that open it, \
             and nothing is fetched again"
        ),
        None => format!(
            "the sealed blob is kept at {sealed}; fix this and run the command again, and \
             nothing is fetched again"
        ),
    }
}

/// The file a staged output for `dest` replaces, with its metadata: `dest`, or
/// the file that a symlink at `dest` names. No metadata when there is none yet.
///
/// # Errors
///
/// `dest` is something else than a regular file, such as a directory or a
/// device, which a rename would replace rather than write to; or it cannot be
/// read.
pub(crate) fn replaced_file(dest: &Path) -> anyhow::Result<(PathBuf, Option<std::fs::Metadata>)> {
    let unreadable = || format!("look up the output {}", dest.display());
    match std::fs::metadata(dest) {
        Ok(meta) => {
            anyhow::ensure!(
                meta.is_file(),
                "the output {} is not a regular file; name a file, or `-o -` for stdout",
                dest.display()
            );
            Ok((dest.canonicalize().with_context(unreadable)?, Some(meta)))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok((dest.to_path_buf(), None)),
        Err(err) => Err(err).with_context(unreadable),
    }
}

/// A temp file in the directory of a destination file, which `decdn get
/// --unseal`, `decdn seal` and `decdn seal open` fill before [`Self::persist`]
/// renames it to the destination. Dropping it unpersisted removes it, so a
/// failed run leaves the destination as it was.
///
/// On unix only its owner can read it while it fills. The destination keeps
/// the mode of a file already there, and has 0666 less the process umask
/// otherwise, as `File::create` gives.
pub(crate) struct StagedOutput {
    temp: tempfile::NamedTempFile,
    /// The file to replace: see [`replaced_file`].
    dest: PathBuf,
    /// The mode the destination gets.
    #[cfg(unix)]
    mode: std::fs::Permissions,
}

impl StagedOutput {
    /// A fresh temp file in the directory of `dest`.
    ///
    /// # Errors
    ///
    /// As [`replaced_file`], or the directory takes no file.
    pub(crate) fn beside(dest: &Path) -> anyhow::Result<Self> {
        let (dest, replaced) = replaced_file(dest)?;
        let dir = dest
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let no_temp = || format!("create a temp file in {}", dir.display());
        #[cfg(unix)]
        let mode = match &replaced {
            Some(meta) => {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::Permissions::from_mode(meta.permissions().mode() & 0o777)
            }
            None => new_file_mode(dir).with_context(no_temp)?,
        };
        #[cfg(not(unix))]
        let _ = replaced;
        // `tempfile` creates it 0600, so no one else ever opens it.
        let temp = tempfile::Builder::new()
            .prefix(".decdn-staged-")
            .tempfile_in(dir)
            .with_context(no_temp)?;
        Ok(Self {
            temp,
            dest,
            #[cfg(unix)]
            mode,
        })
    }

    /// A handle that writes into the temp file.
    pub(crate) fn writer(&self) -> anyhow::Result<std::fs::File> {
        self.temp
            .as_file()
            .try_clone()
            .context("open the temp file for writing")
    }

    /// Sync the temp file to disk, then rename it to the destination,
    /// replacing a file there. Returns the length of the file.
    pub(crate) fn persist(self) -> anyhow::Result<u64> {
        let dest = self.dest;
        self.temp
            .as_file()
            .sync_all()
            .context("sync the output to disk")?;
        #[cfg(unix)]
        self.temp
            .as_file()
            .set_permissions(self.mode)
            .context("set the output's mode")?;
        let file = self
            .temp
            .persist(&dest)
            .map_err(|err| anyhow::Error::new(err.error))
            .with_context(|| format!("move the output to {}", dest.display()))?;
        Ok(file.metadata().context("read the output's length")?.len())
    }
}

/// The mode `File::create` gives a new file in `dir`, 0666 less the process
/// umask, read from an empty temp file: a process cannot read its umask without
/// setting it.
#[cfg(unix)]
fn new_file_mode(dir: &Path) -> std::io::Result<std::fs::Permissions> {
    use std::os::unix::fs::PermissionsExt as _;
    let probe = tempfile::Builder::new()
        .prefix(".decdn-mode-")
        .permissions(std::fs::Permissions::from_mode(0o666))
        .tempfile_in(dir)?;
    Ok(probe.as_file().metadata()?.permissions())
}

/// Fetch the bundle manifest `uri` names into memory, at most
/// [`MAX_MANIFEST_BYTES`], and return the blob hash of its entry `path`. The
/// manifest fetch logs its own `fetch timings` event, with
/// `output = "manifest"`.
async fn fetch_entry_hash(
    host: &FetchHost,
    payer: &Payer,
    args: &cli::GetArgs,
    uri: &DecdnUri,
    path: &str,
) -> anyhow::Result<[u8; 32]> {
    let mut common = args.common.clone();
    common.max_blob_mb = Some(manifest_cap_mb(common.max_blob_mb()));
    let manifest = BlobFetch {
        progress: None,
        estimate: false,
        read_ahead: None,
        size_cap: None,
        range: None,
        size_only: false,
        end_without_holder: false,
        hash: uri.hash,
        namespace: uri.namespace,
        output: PathBuf::from("-"),
        common,
        unseal: None,
    };
    let buf = ManifestBuf::default();
    let mut sink = Sink::Writer(Box::new(buf.clone()));
    let timings = FetchTimings::start();
    let fetched = fetch_on(host, payer, &manifest, &mut sink, &timings).await;
    timings.log("manifest", fetched.is_ok());
    fetched.map_err(|err| {
        if err.downcast_ref::<decdn_client::BlobTooLarge>().is_some() {
            err.context(format!(
                "the blob is larger than a bundle manifest can be ({MAX_MANIFEST_MB} MiB); \
                 drop the path to fetch the raw blob"
            ))
        } else {
            err.context("fetch the bundle manifest")
        }
    })?;
    let bytes = std::mem::take(&mut *buf.0.lock().unwrap_or_else(PoisonError::into_inner));
    entry_hash(&bytes, path)
}

/// The blob hash of the entry `path` in the bundle manifest `bytes`.
fn entry_hash(bytes: &[u8], path: &str) -> anyhow::Result<[u8; 32]> {
    let manifest = BundleManifest::parse(bytes).map_err(|e| {
        manifest_parse_context(
            e,
            "the URI's `/<path>` names a bundle entry, but this blob is not a bundle manifest; \
             drop the path to fetch the raw blob",
        )
    })?;
    manifest
        .entries
        .iter()
        .find(|e| e.path == path)
        .map(|e| e.hash)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "the bundle has no entry {path:?}; a URI path names one manifest `path` exactly"
            )
        })
}

/// An in-memory [`Sink::Writer`] for a bundle manifest. It holds at most
/// [`MAX_MANIFEST_BYTES`] and fails a write past that.
#[derive(Clone, Default)]
struct ManifestBuf(Arc<Mutex<Vec<u8>>>);

impl tokio::io::AsyncWrite for ManifestBuf {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let mut bytes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if bytes.len().saturating_add(buf.len()) > MAX_MANIFEST_BYTES {
            return Poll::Ready(Err(std::io::Error::other(format!(
                "the manifest is larger than {MAX_MANIFEST_BYTES} bytes"
            ))));
        }
        bytes.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// One blob fetch: what `decdn get decdn:<hash>` and the gateway each hand
/// [`fetch_on`].
pub(crate) struct BlobFetch {
    /// The blob's BLAKE3 hash.
    pub(crate) hash: [u8; 32],
    /// The namespace routing hint (ADR 002).
    pub(crate) namespace: Option<u64>,
    /// `-o`, or its `./<hash>` default: the destination file, or `-` for stdout. Read only for
    /// [`Sink::Output`].
    pub(crate) output: PathBuf,
    /// The retrieval flags.
    pub(crate) common: cli::ClientFetchArgs,
    /// The read-ahead window of a streamed fetch, in bytes: how far the pull
    /// runs, and pays, ahead of what the sink has taken. `None` is the
    /// client's default. A gateway sets a small one, so a response its client
    /// drops leaves little paid and undelivered.
    pub(crate) read_ahead: Option<u64>,
    /// The blob's size as the caller knows it (a bundle manifest's entry
    /// size), in bytes: the fetch holds and pays for no more, and a longer
    /// blob ends it with [`decdn_client::BlobTooLarge`]. `None` leaves the
    /// `--max-blob-mb` cap alone.
    pub(crate) size_cap: Option<u64>,
    /// The byte window `(offset, len)` to stream, or `None` for the whole
    /// blob. Read only when the fetch streams: a window cannot be downloaded
    /// to a file.
    pub(crate) range: Option<(u64, u64)>,
    /// Learn the blob's size and write no byte: the first size a holder
    /// proves (its answer to a discovery open, or the header of the first leg's open,
    /// ADR 005 § Bounded byte ranges) joins the host's verified sizes
    /// ([`FetchHost::verified_size`]). A fault before it (such as no holder)
    /// fails the fetch. Never set with `range`.
    pub(crate) size_only: bool,
    /// End at once when the first discovery round finds no holder: every node
    /// that answered refused with a signed `NotFound`
    /// ([`decdn_client::NoSourceHasBlob`]), or the round itself failed.
    /// Without it the fetch starts on the nodes that refused and keeps
    /// looking under the stop policy. Set by a gateway, whose request holds a
    /// pull slot for as long as its fetch looks.
    pub(crate) end_without_holder: bool,
    /// Print the fetch's one-line cost estimate on stderr before the first
    /// paid byte (#2600): set for the blob a user asked for, and not for a
    /// manifest or a gateway response.
    pub(crate) estimate: bool,
    /// Where the fetch also reports its verified content bytes, beside its
    /// own bar: set for the blob a `decdn get` run records for the dashboard.
    pub(crate) progress: Option<Arc<ProgressCallback>>,
    /// The keys that open the blob as a sealed one (`--unseal`). A blob whose
    /// size no sealed blob has fails before its bytes are fetched. A streamed
    /// fetch writes the plaintext; a download to a file writes the sealed blob,
    /// which the caller opens. `None` writes the blob's own bytes. Never set
    /// with `range`.
    pub(crate) unseal: Option<KeySet>,
}

/// A delegate credential held in memory: the key that signs vouchers and the
/// capability issued to it. Takes the place of `--keystore` and
/// `--capability`.
#[derive(Clone)]
pub(crate) struct Credential {
    /// The delegate key.
    pub(crate) signer: Arc<alloy::signers::local::PrivateKeySigner>,
    /// The capability the pool owner issued to `signer`.
    pub(crate) grant: CapabilityGrant,
    /// The configured `PaymentPool` contract of the capability's pool: its
    /// fetches pay through it only.
    pub(crate) pool: decdn_incentive::Deployment,
}

/// Where a fetch's verified bytes go.
pub(crate) enum Sink {
    /// `--output`: a file, or stdout for `-`.
    Output,
    /// A caller's byte stream, filled in order as `-o -` fills stdout. The
    /// gateway hands one per HTTP response, and `decdn get` hands one to read
    /// an entry URI's manifest.
    Writer(Box<dyn tokio::io::AsyncWrite + Send + Unpin>),
}

impl Sink {
    /// Whether the fetch streams in order (stdout or a writer) rather than
    /// downloading to a file.
    fn streams(&self, output: &Path) -> bool {
        match self {
            Self::Output => wants_stdout(output),
            Self::Writer(_) => true,
        }
    }
}

/// What every blob fetch on it shares, built once: the chain, the relays, the
/// buyer-pool store, one discovery-enabled endpoint with one connection per
/// node, the holder health table, and the queue of peer-record and watermark
/// writes. `decdn get` builds one for its fetch, or for the manifest fetch
/// and the entry fetch of an entry URI to stdout; the gateway builds one for
/// its whole run and fetches on it concurrently from one thread.
pub(crate) struct FetchHost {
    relays: Vec<RelayUrl>,
    chain: ResolvedChain,
    store: Arc<dyn BuyerPoolStore>,
    endpoint: Endpoint,
    connections: Connections,
    health: Arc<PeerHealth>,
    writes: OrderedWrites,
    /// Each `openPool` and `topUp` no local record credits yet, and each that
    /// escrowed with no local record crediting it, across every fetch.
    pub(crate) escrows: UnconfirmedEscrows,
    /// Each payment pool's settlement token, `PaymentPool.usdc()`, read once.
    tokens: PerPool<tokio::sync::OnceCell<alloy::primitives::Address>>,
    /// The proven sizes of blobs fetches on this host learned, up to
    /// [`MAX_SIZE_HINTS`].
    sizes: Mutex<SizeHints>,
    /// Where a streamed fetch fills: the gateway's cache, so a later request
    /// for the blob is served from it, or `None` for a scratch directory the
    /// stream removes when it ends.
    stream_cache: Option<CacheStores>,
}

/// The most blob sizes a [`FetchHost`] remembers.
const MAX_SIZE_HINTS: usize = 4096;

/// One `T` per payment pool, made on first use. A pool id is unique only
/// inside one `PaymentPool` contract, so funding facts, recovery gates and
/// lane ledgers never cross pools.
pub(crate) struct PerPool<T>(Mutex<std::collections::HashMap<decdn_incentive::Deployment, Arc<T>>>);

impl<T> Default for PerPool<T> {
    fn default() -> Self {
        Self(Mutex::new(std::collections::HashMap::new()))
    }
}

impl<T> PerPool<T> {
    /// The `T` of `deployment`, made by `make` on first use.
    fn get(&self, deployment: decdn_incentive::Deployment, make: impl FnOnce() -> T) -> Arc<T> {
        let mut map = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(map.entry(deployment).or_insert_with(|| Arc::new(make())))
    }

    /// Every `T` made so far.
    fn all(&self) -> Vec<Arc<T>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/// Blob sizes by hash, each one a size a holder proved or a whole fetch
/// verified ([`BlobFetch::size_only`]), oldest first out
/// within [`MAX_SIZE_HINTS`] entries. A hash fixes its blob's size, so a hit
/// is a later fetch's size, and a pinned node is not opened for it before
/// its lane opens.
#[derive(Default)]
pub(crate) struct SizeHints {
    sizes: std::collections::HashMap<[u8; 32], ProvenSize>,
    /// Insertion order, oldest first.
    order: std::collections::VecDeque<[u8; 32]>,
}

impl SizeHints {
    /// The size a holder proved for `hash`, if one did.
    pub(crate) fn get(&self, hash: &[u8; 32]) -> Option<ProvenSize> {
        self.sizes.get(hash).copied()
    }

    /// Remember that `hash`'s blob is `size` bytes. A hash fixes its blob's
    /// size, so a hash already known keeps its size and its place.
    pub(crate) fn insert(&mut self, hash: [u8; 32], size: ProvenSize) {
        let std::collections::hash_map::Entry::Vacant(entry) = self.sizes.entry(hash) else {
            return;
        };
        entry.insert(size);
        self.order.push_back(hash);
        while self.order.len() > MAX_SIZE_HINTS {
            if let Some(evicted) = self.order.pop_front() {
                self.sizes.remove(&evicted);
            }
        }
    }
}

/// The size a fetch of `hash` starts from: one a holder proved on this host.
/// A declared size (a bundle manifest's entry size) only caps the fetch
/// ([`held_cap`]).
pub(crate) fn known_size(hash: &[u8; 32], sizes: &Mutex<SizeHints>) -> Option<ProvenSize> {
    sizes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(hash)
}

impl FetchHost {
    /// Resolve `common` and the config at `config_path`, open the buyer-pool
    /// store and bind the endpoint. With `held_key`, every fetch pays with a
    /// key it is handed ([`Payer::held`]), so the capability flags are not
    /// read and no pool is funded; otherwise the returned delegation is the
    /// `--capability`/`--capability-file` one, if any, with its pool
    /// resolved.
    ///
    /// # Errors
    ///
    /// A flag combination clap cannot express, unresolvable chain
    /// coordinates or relays, an unreadable capability or one no configured
    /// pool's owner signed, a refused data dir, or an endpoint that cannot
    /// bind.
    pub(crate) async fn open(
        common: &cli::ClientFetchArgs,
        config_path: Option<&Path>,
        held_key: bool,
    ) -> anyhow::Result<(Self, Option<Delegation>)> {
        // Relays: `--relay-url` overrides `network.relay_urls` (#935). Discovery:
        // `[network.discovery]` composes operator resolution legs, else N0 (#936).
        let relays = client_endpoint::resolve_relays(common.relay_url.as_deref(), config_path)?;
        let disc = client_endpoint::client_discovery(config_path)?;

        let file = load_file_config(config_path)?;
        let mut chain = resolve_chain(common, &file)?;

        // Delegated adoption: `--capability`/`--capability-file` names a pool the
        // caller does NOT own and a capability authorizing this client's key to
        // spend against it. `None` => the unchanged self-owned pool path. Zeroes
        // the working deposit in `chain` (a delegate cannot fund an owner's pool).
        // A held key is the same delegation, with its key in hand.
        let delegation = if held_key {
            chain.working_deposit = U256::ZERO;
            None
        } else {
            resolve_delegation(common, &mut chain).await?
        };

        // The buyer-pool store, opened once and recorded into by open-or-reuse.
        // The guard runs here, before the keystore password prompt: the answer
        // depends only on the data dir, and a refusal must not cost a prompt first.
        // Shared, so a lane's watermark write runs off the runtime thread.
        let store: Arc<dyn BuyerPoolStore> = Arc::new(open_client_store_for_buy(
            &chain.site.data_dir,
            chain.data_dir_source,
            "fetch",
        )?);
        // Before the first chain read, and after the data-dir guard, which
        // needs no network: every configured RPC must serve the chain the
        // configuration names.
        chain.config.verify().await?;

        // One discovery-enabled endpoint, reused for probing and every delivery
        // dial.
        let endpoint = client_endpoint::client_endpoint(&relays, &disc).await?;
        let host = Self {
            relays,
            chain,
            store,
            connections: Connections::new(endpoint.clone()),
            endpoint,
            health: Arc::new(PeerHealth::default()),
            writes: OrderedWrites::default(),
            escrows: UnconfirmedEscrows::default(),
            tokens: PerPool::default(),
            sizes: Mutex::new(SizeHints::default()),
            stream_cache: None,
        };
        Ok((host, delegation))
    }

    /// Fill every streamed fetch on this host into `cache` rather than a
    /// scratch directory.
    pub(crate) fn with_stream_cache(mut self, cache: Option<CacheStores>) -> Self {
        self.stream_cache = cache;
        self
    }

    /// The buyer-pool store every fetch on this host records into.
    pub(crate) fn store(&self) -> Arc<dyn BuyerPoolStore> {
        Arc::clone(&self.store)
    }

    /// The queue every fetch on this host writes its lanes' watermarks
    /// through.
    pub(crate) const fn writes(&self) -> &OrderedWrites {
        &self.writes
    }

    /// The chain this host pays on, and its site.
    pub(crate) const fn chain(&self) -> &ResolvedChain {
        &self.chain
    }

    /// The relays the host's endpoint dials through.
    pub(crate) fn relays(&self) -> &[RelayUrl] {
        &self.relays
    }

    /// The host's endpoint.
    pub(crate) const fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The host's connection per node, which every fetch and discovery open
    /// on the host shares.
    pub(crate) const fn connections(&self) -> &Connections {
        &self.connections
    }

    /// The size of `hash` a whole fetch on this host verified, or a size
    /// proof on it proved, if one did.
    pub(crate) fn verified_size(&self, hash: &[u8; 32]) -> Option<u64> {
        known_size(hash, &self.sizes).map(ProvenSize::get)
    }

    /// Wait for every queued peer-record and watermark write to land, then
    /// close the endpoint, so its open connections end cleanly instead of
    /// being aborted on drop.
    pub(crate) async fn close(self) {
        self.writes.settle().await;
        self.endpoint.close().await;
    }
}

/// Who pays for a fetch, and what fetches under that payer share: the
/// funding recovery gate, the open-or-reuse lock, and for a held key the
/// per-lane voucher ledgers, so concurrent fetches under one capability
/// advance each lane's cumulative voucher through one issuer.
pub(crate) struct Payer {
    key: PayerKey,
    /// The lane ledgers concurrent fetches share, one registry per payment
    /// pool; `None` for a keystore payer, whose fetches run one at a time,
    /// each lane starting from its persisted watermark.
    ledgers: Option<PerPool<LaneLedgers>>,
    /// The funding recovery gate of each payment pool.
    recovery: PerPool<RecoveryGate>,
    open_lock: tokio::sync::Mutex<()>,
    /// Where every lane keeps the signed messages a pull receipt holds, and
    /// every fetch records the blob it landed; `None` keeps nothing.
    evidence: Option<Arc<ReceiptEvidence>>,
}

enum PayerKey {
    /// The keystore the flags name, with the `--capability` delegation when
    /// there is one. The first use of the payer loads it, before any
    /// discovery open, and every later use reuses it.
    Keystore {
        delegation: Option<Box<Delegation>>,
        loaded: tokio::sync::OnceCell<(Arc<alloy::signers::local::PrivateKeySigner>, PayerKeys)>,
    },
    /// A key in hand, the capability issued to it, and the contract of the
    /// capability's pool.
    Held {
        signer: Arc<alloy::signers::local::PrivateKeySigner>,
        slot: CredentialSlot,
        pool: decdn_incentive::Deployment,
    },
}

/// What a loaded payer's lanes sign under.
#[derive(Clone)]
enum PayerKeys {
    /// The buyer's own pool: the keystore key owns it, and the lanes sign
    /// under the key [`OwnedPayer::for_store`] derives for this data dir.
    Owned(OwnedPayer),
    /// A pool another owner funds, under the slot's credential.
    Delegated(CredentialSlot),
}

impl PayerKeys {
    const fn lane_payer(&self) -> LanePayer<'_> {
        match self {
            Self::Owned(payer) => LanePayer::Owned(payer),
            Self::Delegated(slot) => LanePayer::Delegated(slot),
        }
    }
}

impl Payer {
    /// The fetches of one `decdn get` run, paying from the keystore the flags
    /// name, under `delegation` when it is delegated.
    pub(crate) fn keystore(delegation: Option<Delegation>) -> Self {
        Self {
            key: PayerKey::Keystore {
                delegation: delegation.map(Box::new),
                loaded: tokio::sync::OnceCell::new(),
            },
            ledgers: None,
            recovery: PerPool::default(),
            open_lock: tokio::sync::Mutex::new(()),
            evidence: None,
        }
    }

    /// This payer, with every fetch it pays for keeping its receipt evidence
    /// in `evidence`.
    pub(crate) fn with_receipt(mut self, evidence: Arc<ReceiptEvidence>) -> Self {
        self.evidence = Some(evidence);
        self
    }

    /// The key that signs and what its lanes sign under: the held key and its
    /// slot, or the keystore loaded once (password from the environment, else
    /// `--keystore-password-file`, else a TTY) and reused by every later fetch
    /// under the payer. A keystore payer on its own pool derives the data
    /// dir's lane key at the first load.
    async fn keys(
        &self,
        host: &FetchHost,
    ) -> anyhow::Result<(Arc<alloy::signers::local::PrivateKeySigner>, PayerKeys)> {
        match &self.key {
            PayerKey::Held { signer, slot, .. } => {
                Ok((Arc::clone(signer), PayerKeys::Delegated(slot.clone())))
            }
            PayerKey::Keystore { delegation, loaded } => loaded
                .get_or_try_init(|| async {
                    let password = super::chain_ctx::read_keystore_password(
                        &super::chain_ctx::password_sources(
                            host.chain.keystore_password_file.as_deref(),
                            PasswordUse::Unlock,
                        ),
                        "eth keystore password",
                    )?
                    .into_secret();
                    let signer = Arc::new(load_signer(&host.chain.keystore, &password)?);
                    let keys = match delegation {
                        Some(delegation) => PayerKeys::Delegated(delegated_slot(
                            &delegation.grant,
                            Arc::clone(&signer),
                        )?),
                        None => PayerKeys::Owned(OwnedPayer::for_store(
                            Arc::clone(&signer),
                            host.store.as_ref(),
                        )?),
                    };
                    anyhow::Ok((signer, keys))
                })
                .await
                .cloned(),
        }
    }

    /// The key that signs for this payer on `host`: the held key, or the
    /// keystore, unlocked at the first call ([`Self::keys`]).
    ///
    /// # Errors
    ///
    /// The keystore's password cannot be read, or the keystore does not
    /// unlock; the capability names another signer.
    pub(crate) async fn signer(
        &self,
        host: &FetchHost,
    ) -> anyhow::Result<Arc<alloy::signers::local::PrivateKeySigner>> {
        Ok(self.keys(host).await?.0)
    }

    /// The context a discovery open of this payer sends on `host`
    /// ([`discovery_pool`]): the payer's pool, lane key, binding and
    /// capability. It unlocks the keystore at the first call, as
    /// [`fetch_on`] does, and sends no transaction.
    ///
    /// # Errors
    ///
    /// The keystore does not unlock, or the pool cannot be named
    /// ([`decdn_client::funding::discovery_ctx`]).
    pub(crate) async fn discovery_ctx(&self, host: &FetchHost) -> anyhow::Result<PoolContext> {
        let (signer, keys) = self.keys(host).await?;
        let owner = match &keys {
            PayerKeys::Owned(payer) => Some(payer.owner().address()),
            PayerKeys::Delegated(_) => None,
        };
        let deployment = self.route(host, owner)?.first();
        discovery_pool(host, &signer, &keys, deployment).await
    }

    /// Fetches paying with `credential`, sharing its lanes' voucher ledgers.
    ///
    /// # Errors
    ///
    /// The capability names another signer.
    pub(crate) fn held(credential: Credential) -> anyhow::Result<Self> {
        let slot = delegated_slot(&credential.grant, Arc::clone(&credential.signer))?;
        Ok(Self {
            key: PayerKey::Held {
                signer: credential.signer,
                slot,
                pool: credential.pool,
            },
            ledgers: Some(PerPool::default()),
            recovery: PerPool::default(),
            open_lock: tokio::sync::Mutex::new(()),
            evidence: None,
        })
    }

    /// Every pool replacement a funding recovery step of this payer made, on
    /// any payment pool ([`RecoveryGate::replacements`]).
    pub(crate) fn replacements(&self) -> Vec<PoolReplaced> {
        self.recovery
            .all()
            .iter()
            .flat_map(|gate| gate.replacements())
            .collect()
    }

    /// Each lane the payer's fetches share a ledger on, with what it has
    /// committed so far; nothing for a keystore payer, whose lanes live only
    /// as long as each fetch.
    pub(crate) fn committed_lanes(
        &self,
    ) -> Vec<(decdn_incentive::LaneKey, decdn_client::Cumulative)> {
        self.ledgers.as_ref().map_or_else(Vec::new, |ledgers| {
            ledgers
                .all()
                .iter()
                .flat_map(|ledgers| ledgers.committed_lanes())
                .collect()
        })
    }

    /// The bytes the payer's fetches paid for since it was made, summed over
    /// the lanes they share ([`LaneLedgers::paid_bytes`]); zero for a
    /// keystore payer, whose lanes live only as long as each fetch.
    pub(crate) fn paid_bytes(&self) -> alloy::primitives::U256 {
        let zero = alloy::primitives::U256::ZERO;
        self.ledgers.as_ref().map_or(zero, |ledgers| {
            ledgers
                .all()
                .iter()
                .map(|ledgers| ledgers.paid_bytes())
                .fold(zero, alloy::primitives::U256::saturating_add)
        })
    }

    /// The route of a fetch this payer pays for. A keystore payer on its own
    /// pools prefers each contract `host`'s store records a pool of `owner`
    /// in ([`PoolRoute::for_buyer`]). A delegated payer pays through its
    /// capability's contract only: a held credential names it, and a
    /// `--capability` delegation resolved it ([`resolve_delegation`]).
    fn route(
        &self,
        host: &FetchHost,
        owner: Option<alloy::primitives::Address>,
    ) -> anyhow::Result<PoolRoute> {
        match &self.key {
            PayerKey::Held { pool, .. } => Ok(PoolRoute::single(*pool)),
            PayerKey::Keystore {
                delegation: Some(delegation),
                ..
            } => Ok(PoolRoute::single(delegation.pool)),
            PayerKey::Keystore {
                delegation: None, ..
            } => PoolRoute::for_buyer(&host.chain.config, host.store.as_ref(), owner),
        }
    }

    /// Whether the fetch pays from a pool another owner funds.
    const fn delegated(&self) -> bool {
        match &self.key {
            PayerKey::Keystore { delegation, .. } => delegation.is_some(),
            PayerKey::Held { .. } => true,
        }
    }
}

/// The context `keys`' discovery opens send on `host`, before any lane is
/// built ([`decdn_client::funding::discovery_ctx`]): the pool on `deployment`
/// the lanes pay from (the capability's, the store's record, or the pool the
/// owner's next `openPool` opens), the lane key, the client binding and the
/// capability. `signer` reads the chain.
///
/// # Errors
///
/// `deployment` is not configured, the buyer store cannot be read, the
/// `ownerPoolNonce` read fails, or a key cannot sign.
async fn discovery_pool(
    host: &FetchHost,
    signer: &Arc<alloy::signers::local::PrivateKeySigner>,
    keys: &PayerKeys,
    deployment: decdn_incentive::Deployment,
) -> anyhow::Result<PoolContext> {
    let config = &host.chain.config;
    let pool = config.pool(deployment).with_context(|| {
        format!(
            "payment pool {} is not configured",
            deployment.pool_account()
        )
    })?;
    let rpc = provider::build_provider(&pool.rpc_url, deployment.chain_id, signer)?;
    let contract = PaymentPool::new(deployment.payment_pool, rpc);
    discovery_ctx(
        host.store.as_ref(),
        &contract,
        keys.lane_payer(),
        (&config.governance, deployment),
        &host.endpoint,
        &deployment.voucher_domain(),
        None,
    )
    .await
}

/// Fetch the blob `args` names on `host`, paid by `payer`, with its verified
/// bytes going to `sink`: unlock the payer, resolve the holders with
/// voucher-less opens that name the payer's pool, take the proven size (the
/// winning holder's answer, whose stream the first leg adopts, or the header of
/// the first leg's open when there is none), then fetch it through the acquire
/// loop. `--output` names the destination only for
/// [`Sink::Output`]. The fetch ends on done, a fault only the user can fix,
/// or the stop policy: a terminal waits for Ctrl-C, a script gives up after
/// 10 minutes without progress, and `--give-up-after-secs` overrides both.
///
/// The future is not `Send`: run it in place, or as a local task.
///
/// # Errors
///
/// [`decdn_client::GaveUp`] once the stop policy's no-progress limit passes,
/// or the fault that ended the fetch.
#[allow(clippy::too_many_lines)]
pub(crate) async fn fetch_on(
    host: &FetchHost,
    payer: &Payer,
    args: &BlobFetch,
    sink: &mut Sink,
    timings: &FetchTimings,
) -> anyhow::Result<()> {
    let FetchHost {
        relays,
        chain,
        store,
        endpoint,
        connections,
        health,
        writes,
        escrows,
        tokens,
        sizes,
        stream_cache,
    } = host;
    let hash = args.hash;
    let common = &args.common;
    let streams = sink.streams(&args.output);
    anyhow::ensure!(
        args.range.is_none() || streams,
        "a byte window streams; it cannot be downloaded to a file"
    );
    anyhow::ensure!(
        !(args.size_only && args.range.is_some()),
        "a size lookup takes no byte window"
    );
    anyhow::ensure!(
        args.unseal.is_none() || args.range.is_none(),
        "a sealed blob is fetched whole"
    );
    // Before any node is asked, which can open a pool.
    if !streams {
        decdn_client::ranged_store::check_store_dir(&args.output).await?;
    }
    // The holders to start from: the explicit `--node-id`, or auto-discovery.
    // A malformed `--node-id` ends the fetch here, before the keystore prompts
    // for a password; with no holder yet, the first open discovers them. The
    // round streams: the fetch starts at the first verified holder, and the
    // holders that answer later join it.
    let discovery = discovery_options(common)?;
    // The payer's credit window toward each node follows the track record the
    // peer store keeps per operator address; the guard writes it back once this
    // fetch ends, whatever ends it.
    let _trust = PayerTrust::open(&chain.site.data_dir);

    // Buyer key: the held delegate key, else the keystore. A discovery open
    // carries the payer's pool, binding and capability like any open, so the
    // key loads before discovery. A delegated payer signs under one
    // credential slot across every fetch it pays for, both passes of each
    // fetch included.
    let (signer, keys) = payer.keys(host).await?;
    timings.mark(Mark::Unlocked);
    let self_address = signer.address();

    let config = &chain.config;
    // Every discovery answer and stream response verifies on the governance
    // chain.
    let stream_dom = operator_registry_domain(
        config.governance.chain_id,
        config.governance.operator_registry,
    );

    let max_blob_bytes = held_cap(common.max_blob_mb(), args.size_cap);
    // The namespace routing hint (ADR 005 § Namespace routing): the URI's
    // `?ns=<id>` → big-endian `uint256`; absent => `NO_NAMESPACE` (best-effort
    // cache/DHT).
    let namespace_id = args
        .namespace
        .map_or(decdn_protocol::client::NO_NAMESPACE, |n| {
            alloy::primitives::U256::from(n).to_be_bytes()
        });
    // The drive's first leg: a size lookup's is the blob's first byte, so its
    // open pays for one chunk group at most, and a size an answer proves
    // needs no open at all. Discovery opens ask for this span, so the
    // winner's stream is the first leg.
    let first_leg = if args.size_only {
        FirstLeg::Size
    } else if streams {
        FirstLeg::Streamed {
            window: args.range.unwrap_or((0, 0)),
            read_ahead: stream_read_ahead(args.read_ahead),
        }
    } else {
        FirstLeg::Whole
    };

    // Which payment pool pays each node (ADR 005 § Payment pool routing): a
    // pass pays through one pool, and pays only the nodes routed to it. The
    // discovery opens name the route's first pool, and every answer names
    // the pools its node accepts. The first pass is the first pool of the
    // route that a holder is routed to.
    let owner = match &keys {
        PayerKeys::Owned(payer) => Some(payer.owner().address()),
        PayerKeys::Delegated(_) => None,
    };
    let passes = PoolPasses::new(payer.route(host, owner)?);
    // The pool the discovery opens name. A failed chain read starts the
    // fetch with no holder, and the acquire loop's discovery asks again.
    let open_ctx = discovery_pool(host, &signer, &keys, passes.route().first()).await;
    let asks_origins = chain.config.asks_origins(namespace_id, &discovery);
    let start = (&chain.config, &chain.site);
    let resolved = match &open_ctx {
        Ok(ctx) => {
            // A size an earlier fetch on the host proved is the first size,
            // and a pinned node is not opened for it.
            let open = OpenOpts {
                marks: Some(timings),
                known_size: known_size(&hash, sizes),
                spec: OpenSpec {
                    conns: connections,
                    ctx,
                    namespace_id,
                    span: discovery_span(hash, first_leg, max_blob_bytes),
                    max_rate_per_mb: common.max_rate_per_mb,
                },
            };
            if args.end_without_holder {
                resolve_or_end(&discovery, start, relays, hash, open).await?
            } else {
                holders_or_none(
                    resolve_target_node(&discovery, start, relays, hash, open).await,
                    asks_origins,
                )?
            }
        }
        Err(err) => {
            let err =
                anyhow::anyhow!("could not name the pool the discovery opens pay from: {err:#}");
            if args.end_without_holder {
                return Err(err);
            }
            holders_or_none(Err(err), asks_origins)?
        }
    };
    timings.mark(Mark::Resolved);
    // Read before the pass loop: the holders' rates as this resolve and the
    // peer store know them, for the estimate the first pass prints.
    let rate_hints = args
        .estimate
        .then(|| resolved.rate_hints(&PeerStore::open(&chain.site.data_dir)));

    // A node that accepts the connection and never answers is as dead as one that
    // stops mid-stream, so the same window answers both (#1134). The pull carries
    // no overall wall-clock cap: it completes for any blob size as long as the
    // upstream keeps feeding it bytes.
    let deadlines = PullDeadlines::new(STALL_WINDOW, STALL_WINDOW, 0)?;

    // Each fetch keeps its own progress clock, so one that stalls gives up
    // alone while the host's other fetches carry on.
    let clock = Arc::new(ProgressClock::new());
    let stop = StopPolicy::new(
        std::io::IsTerminal::is_terminal(&std::io::stderr()),
        common.give_up_after(),
        clock,
    );
    let deposit = chain.deposit_policy(payer.delegated())?;
    let mut pass_pool = resolved.first_pass(&passes);
    // Set once a funding recovery step's replacement ended the first pass of a
    // file fetch on a pool: the next pass then runs the remaining work against
    // the new pool, and resumes from the store beside the output.
    let mut replaced: Option<PoolReplaced> = None;
    let mut first = true;
    loop {
        let pool = config.pool(pass_pool).with_context(|| {
            format!(
                "payment pool {} is not configured",
                pass_pool.pool_account()
            )
        })?;
        let rpc = provider::build_provider(&pool.rpc_url, pass_pool.chain_id, &signer)?;
        let contract = PaymentPool::new(pass_pool.payment_pool, rpc.clone());
        let voucher_dom = pass_pool.voucher_domain();
        // The pool's token is `PaymentPool.usdc()`, immutable per contract, so
        // the host reads it once per pool. A repeat fetch already holds it in
        // the persisted pool row, so read it there and skip the eth_call; only
        // a first-ever pool (no row) pays the `usdc()` round-trip. The reuse
        // branch of `open_or_reuse_pool` already trusts this same
        // `state.token`, so this only makes the top-level value consistent
        // with it.
        let token = *tokens
            .get(pass_pool, tokio::sync::OnceCell::new)
            .get_or_try_init(|| async {
                match cached_pool_token(store.as_ref(), self_address, pass_pool)? {
                    Some(token) => anyhow::Ok(token),
                    None => contract
                        .usdc()
                        .call()
                        .await
                        .map_err(|e| anyhow::Error::new(e).context("read PaymentPool.usdc()")),
                }
            })
            .await?;
        // One funding recovery state per pool for everything the payer pays
        // for, every pass on the pool included.
        let recovery = payer.recovery.get(pass_pool, RecoveryGate::new);
        // A replacement the gate carries from an earlier fetch under this
        // payer (an entry URI's manifest fetch) names the pool this pass's
        // lanes reuse; the gate still lists it for the command to name. A
        // keystore payer runs its fetches one after another, so no fetch is
        // still on the closed pool. A held payer funds nothing, so its gate
        // never holds one. Only a payer whose fetches run one after another
        // clears a carried replacement: a fetch of a shared payer may still
        // be in its pass on the closed pool, and would open yet another one.
        if payer.ledgers.is_none() && replaced.is_none() {
            recovery.leave_carried();
        }
        // Per pass: the funding facts, the lanes and their handles all name the
        // pool the pass pays from. The escrow handle guards this pool's
        // contract only, so a pending `topUp` on another pool refuses nothing
        // here.
        let funding = Arc::new(RunFunding::reporting_escrows_to(
            escrows.for_pool(pass_pool),
        ));
        let ledgers = payer
            .ledgers
            .as_ref()
            .map(|ledgers| ledgers.get(pass_pool, LaneLedgers::new));
        // The shared pull/funding deps every lane borrows for the whole pass.
        let deps = LaneDeps {
            endpoint,
            store,
            contract: &contract,
            rpc: &rpc,
            stream_dom: &stream_dom,
            self_address,
            token,
            chain: config,
            pool,
            passes: &passes,
            site: &chain.site,
            deposit,
            namespace_id,
            max_rate_per_mb: common.max_rate_per_mb,
            max_blob_bytes,
            deadlines,
            connections,
            writes,
            funding: &funding,
            recovery: &recovery,
            marks: Some(timings),
            evidence: payer.evidence.as_deref(),
        };
        // The fetch's lanes build concurrently and every one opens or reuses the
        // one pool on-chain, so the open-or-reuse runs one lane at a time across
        // every fetch the payer pays for, as it does across a bundle pull's
        // entries.
        let sources = LaneSources::new(
            &deps,
            &discovery,
            relays,
            keys.lane_payer(),
            &voucher_dom,
            Some(&payer.open_lock),
            ledgers.as_deref(),
            None,
            &recovery,
        );
        passes.start(pass_pool);
        let holders = sources.holders_from(&resolved);
        if first {
            let active = holders
                .iter()
                .filter(|h| h.role != SourceRole::Standby && h.over_limit.is_none());
            timings.set_holders_start(active.count());
        }
        // A fetch dropped by Ctrl-C queues every lane's vouchers for recording too.
        let on_drop = SettleOnDrop::new(|| sources.persist_watermarks_detached());
        let result = async {
            // The blob's size, proven: the winning holder's answer, whose
            // stream the drive's first leg adopts, or the header of an open of
            // that leg.
            let claim = sources
                .first_claim(hash, holders, first_leg, health, &stop)
                .await?;
            if first
                && replaced.is_none()
                && let Some(hints) = &rate_hints
            {
                // A whole blob is one range, so its wire bytes follow from
                // its size; an unencodable size prints no estimate.
                let size = claim.total_bytes.get();
                if let Ok(wire) = decdn_client::quote::wire_bytes(size) {
                    super::price::print_estimate((size, wire), hints, common);
                }
            }
            let total_bytes = claim.total_bytes;
            // Every size a holder states arrives with its proof, which the
            // client verified before `first_claim` returned it, so the size
            // joins the host's verified sizes now.
            sizes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(hash, total_bytes);
            if args.size_only {
                return Ok(());
            }
            if args.unseal.is_some()
                && let Err(err) = ensure_sealed_size(total_bytes.get())
            {
                // The blob itself is the fault: no other pool helps.
                passes.end_here();
                return Err(err);
            }
            let landed = if streams {
                // Bytes written to a stream cannot be taken back.
                passes.end_here();
                stream_out(
                    &deps,
                    &sources,
                    claim.holders,
                    Arc::clone(health),
                    hash,
                    total_bytes,
                    stop.clone(),
                    common,
                    (args.read_ahead, args.range, timings),
                    args.progress.as_deref(),
                    &mut *sink,
                    stream_cache.as_ref(),
                    args.unseal.as_ref(),
                )
                .await
            } else {
                download_to_file(
                    &deps,
                    &sources,
                    claim.holders,
                    Arc::clone(health),
                    DownloadTarget {
                        hash,
                        total_bytes,
                        dest: &args.output,
                    },
                    &stop,
                    (common, timings, args.progress.as_deref()),
                )
                .await
            };
            // A whole blob that landed verified against its hash is a receipt
            // entry, at the length it verified to; a byte window is not the
            // blob.
            if let Ok(verified) = landed
                && args.range.is_none()
                && let Some(evidence) = &payer.evidence
            {
                evidence.note_landed(hash, verified);
            }
            landed.map(drop)
        }
        .await;
        on_drop.disarm();
        sources.persist_watermarks().await;
        if let Some(shortfall) = funding.shortfall() {
            eprintln!("warning: {shortfall}");
        }
        let result = result.map_err(|err| annotate(err, &sources.fault_context()));
        match next_pass(result, &mut replaced, streams) {
            Some(Err(err)) => match passes.next() {
                // The nodes routed to another pool, and those that refused
                // this one and named another, are paid in that pool's pass.
                // A file pass resumes from the store beside the output.
                Some(next) => {
                    tracing::info!(
                        failed_pool = %pass_pool.pool_account(),
                        next_pool = %next.pool_account(),
                        error = %decdn_common::redact::sanitize_err_chain(&err),
                        "the pass on this payment pool ended; the fetch goes on with the \
                         nodes that take payment through the next pool"
                    );
                    pass_pool = next;
                    replaced = None;
                    // The pass that ended can have used up the no-progress
                    // limit.
                    stop.clock.tick();
                }
                None => return Err(err),
            },
            Some(pass_result) => return pass_result,
            None => recovery.start_next_pass(),
        }
        first = false;
    }
}

/// Refuse a blob of `size` bytes that `--unseal` cannot open: the size of a
/// sealed blob follows from its plaintext's length, and no length gives `size`.
fn ensure_sealed_size(size: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        Layout::from_ciphertext_len(size).is_ok(),
        "unseal: the blob is {size} bytes, which no sealed blob is; drop --unseal to fetch its \
         own bytes"
    );
    Ok(())
}

/// The cap on bytes a fetch holds for its blob: `--max-blob-mb` (`0` for no
/// cap), and under it `size_cap`, the size the caller knows the blob to
/// have. A declared size never lifts the cap: zero caps at one byte, so a
/// blob a manifest calls empty still ends at its first chunk group.
pub(crate) fn held_cap(max_blob_mb: u64, size_cap: Option<u64>) -> u64 {
    let cap = max_blob_mb.saturating_mul(1024 * 1024);
    match size_cap {
        Some(size) if cap == 0 => size.max(1),
        Some(size) => cap.min(size).max(1),
        None => cap,
    }
}

/// What a fetch pass that ended with `result` does next: `None` to run the
/// remaining work again against the pool a funding recovery step just opened,
/// or the command's result (ADR 003 § Funding recovery). `replaced` is the
/// replacement that ended an earlier pass, which a rerun sets.
///
/// Only a pass that a [`PoolReplaced`] ended runs again, and at most once: a
/// second replacement in one command ends it "funding needed". A replacement
/// that an untracked escrow ended the pass over survives in `result` only as
/// text, and runs nothing again. A stream (stdout or a writer) never runs
/// again, because the bytes it already wrote cannot be taken back; its
/// replacement ends the command with the new pool named. The command names
/// each closed pool as it ends, from the gate ([`print_reclaim_notes`]).
fn next_pass(
    result: anyhow::Result<()>,
    replaced: &mut Option<PoolReplaced>,
    streams: bool,
) -> Option<anyhow::Result<()>> {
    let now_replaced = result
        .as_ref()
        .err()
        .and_then(|err| err.downcast_ref::<PoolReplaced>().copied());
    if let Some(new) = now_replaced
        && replaced.is_none()
        && !streams
    {
        eprintln!("note: {new}");
        *replaced = Some(new);
        return None;
    }
    Some(result.map_err(|err| match (now_replaced, *replaced) {
        (Some(_), Some(_)) => err.context(
            "funding needed: the pool this command opened accepts no more funds either; run \
             the command again",
        ),
        (Some(new), None) => err.context(format!(
            "pool {} is now the current pool; run the command again to stream from it",
            new.opened
        )),
        _ => err,
    }))
}

/// Name each pool in `replacements` that a funding recovery step closed
/// ([`decdn_client::RecoveryGate::replacements`]): it may still hold a
/// balance, and the note gives the command that reclaims it.
pub(crate) fn print_reclaim_notes(replacements: &[PoolReplaced]) {
    for replaced in replacements {
        eprintln!(
            "note: pool {} accepts no more funds and may still hold a balance; once its \
             dispute window ends, reclaim it with: decdn pool reclaim --pool-id {}",
            replaced.closed, replaced.closed
        );
    }
}

/// Reconnect a delegated fetch that ended "funding needed" (ADR 003 §Funding
/// recovery) to the owner-side remedy: the delegate holds no wallet on this
/// pool, so it cannot `topUp`, raise its own cap, or mint itself a fresh
/// capability. A [`decdn_client::FundingNeeded::PublisherPool`] stop names the
/// pool owner's top-up: the capability still covers the fetch. A
/// [`decdn_client::FundingNeeded::NewCapability`] stop, any other
/// [`NoAffordableSource`] stop, or a funding voucher rejection
/// (`SpendingCapExhausted`, `CapabilityExpired`, `PoolExhausted`,
/// `SignerCapExhausted`) names a fresh capability, for a new signer
/// key or with larger terms for the same one. A terminal `Underpaid`
/// (the resync budget ran out) gets its own next step. Any other error passes
/// through verbatim (a stall, a transport fault, a "no node will serve this",
/// or a `NotFound` already annotated by [`annotate_cache_miss`]).
pub(crate) fn annotate_delegated_exhaustion(err: anyhow::Error) -> anyhow::Error {
    use decdn_protocol::client::VoucherRejectReason;

    let funding_rejection = err
        .downcast_ref::<UpstreamVoucherRejected>()
        .is_some_and(|rejected| {
            matches!(
                rejected.reason,
                VoucherRejectReason::SpendingCapExhausted
                    | VoucherRejectReason::CapabilityExpired
                    | VoucherRejectReason::PoolExhausted
                    | VoucherRejectReason::SignerCapExhausted
            )
        });
    let underpaid = err
        .downcast_ref::<UpstreamVoucherRejected>()
        .is_some_and(|rejected| rejected.reason == VoucherRejectReason::Underpaid);
    if let Some(&decdn_client::FundingNeeded::PublisherPool { pool }) = err.downcast_ref() {
        return err.context(format!(
            "ask the owner of pool {pool} to top it up: the capability still covers the fetch, \
             and a delegated client cannot top up a pool it does not own. If the signer key \
             spent its cap elsewhere, nodes refuse it the same way: the owner then issues a \
             capability for a new signer key, or one for the same key with a higher cap and no \
             earlier expiry"
        ));
    }
    if funding_rejection
        || err.downcast_ref::<NoAffordableSource>().is_some()
        || err.downcast_ref::<decdn_client::FundingNeeded>().is_some()
    {
        err.context(
            "funding needed: no provider serves this capability at its current funding. Ask \
             the pool owner to top up the pool or issue a fresh capability: one for a new signer \
             key, or one for the same key that raises its cap or its expiry and lowers neither \
             (a delegated client cannot top up a pool it does not own)",
        )
    } else if underpaid {
        err.context(
            "the node kept refusing this lane's vouchers as underpaid after the resync attempts \
             ran out — retry the fetch; a lane with no accepted voucher yet means the signed \
             price is below the node's quote",
        )
    } else {
        err
    }
}

/// What lets a fetch that has no `OriginAssignment` address
/// ([`OriginsNote::NotConfigured`]) ask origins.
pub(crate) const ORIGINS_HINT: &str = "to let a fetch ask the namespace's origins, set \
     blockchain.origin_assignment_address in the client config";

/// Reconnect `err` to what the user can do about it: origins that no setting
/// lets the fetch ask ([`ORIGINS_HINT`]), sources that all ask for more than
/// the price limit ([`PriceAboveLimit`]), an underfunded cache
/// miss ([`annotate_cache_miss`]), and a pool no
/// provider's voucher fits — the owner-side remedy on a delegated pool
/// ([`annotate_delegated_exhaustion`]), else the top-up command.
pub(crate) fn annotate(err: anyhow::Error, at: &FaultContext) -> anyhow::Error {
    let err = match err.downcast_ref::<OriginsNote>() {
        Some(OriginsNote::NotConfigured) => err.context(ORIGINS_HINT),
        _ => err,
    };
    let price = err.downcast_ref::<PriceAboveLimit>().copied();
    let err = match price {
        Some(price) => err.context(format!(
            "to accept this price, run again with --max-rate-per-mb {}",
            price.lowest_quote
        )),
        None => err,
    };
    let err = match &at.first_lane {
        Some(ctx) => annotate_with(err, ctx),
        None => err,
    };
    if at.delegated {
        return annotate_delegated_exhaustion(err);
    }
    with_top_up_hint(err, at.pool_id)
}

/// Name the top-up command on a self-owned pool no provider's voucher fits, and
/// the working deposit, which a fetch restores the pool toward: one that is too
/// small for the nodes leaves the next fetch short again. A wallet short of USDC
/// ([`WalletShortfall`]) gets the command alone, because a larger working
/// deposit needs more USDC.
pub(crate) fn with_top_up_hint(err: anyhow::Error, pool_id: Option<PoolId>) -> anyhow::Error {
    if err.downcast_ref::<NoAffordableSource>().is_none() {
        return err;
    }
    let pool = pool_id.map_or_else(|| "<pool id>".to_string(), |id| id.to_string());
    let mut hint =
        format!("top up with: decdn pool top-up --pool-id {pool} --amount-micro-usdc <MICRO_USDC>");
    if err.downcast_ref::<WalletShortfall>().is_none() {
        hint.push_str(
            "; if fetches keep stopping here, raise `--working-deposit-micro-usdc` (or \
             `blockchain.buyer_working_deposit_micro_usdc`), for example to 2000000 (2 USDC): it \
             must be at least 1.25 times the sum of a node's reserve (1 USDC unless its operator \
             changes it) and the price of one MiB",
        );
    }
    err.context(hint)
}

/// [`annotate_cache_miss`] against the lane context `ctx`.
fn annotate_with(err: anyhow::Error, ctx: &Mutex<PoolContext>) -> anyhow::Error {
    match ctx.lock() {
        Ok(guard) => annotate_cache_miss(err, &guard),
        Err(_) => err,
    }
}

/// Copy a [`decdn_client::VerifiedReader`]'s verified bytes to `sink`,
/// feeding `on_progress` the cumulative content bytes drained, from `0` before
/// the first read: a stream resumes nothing. Returns the total drained. Only
/// bao-verified bytes ever leave the reader, so `sink` (stdout or a writer)
/// is safe to pipe.
async fn copy_verified<R, W>(
    reader: &mut R,
    sink: &mut W,
    total_bytes: u64,
    on_progress: Option<&dyn Fn(u64, u64)>,
) -> anyhow::Result<u64>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + ?Sized,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buf = vec![0u8; 256 * 1024];
    let mut drained: u64 = 0;
    if let Some(cb) = on_progress {
        cb(0, total_bytes);
    }
    loop {
        let n = reader.read(&mut buf).await.map_err(|e| read_error(&e))?;
        if n == 0 {
            break;
        }
        let chunk = buf
            .get(..n)
            .ok_or_else(|| anyhow::anyhow!("read returned more than the buffer holds"))?;
        sink.write_all(chunk)
            .await
            .map_err(|e| anyhow::anyhow!("write verified bytes: {e}"))?;
        drained = drained.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        if let Some(cb) = on_progress {
            cb(drained, total_bytes);
        }
    }
    sink.flush()
        .await
        .map_err(|e| anyhow::anyhow!("flush verified bytes: {e}"))?;
    Ok(drained)
}

/// The error of a failed read in [`copy_verified`]. A seal failure of an
/// unsealed blob reads as an unseal error ([`super::seal::unseal_error`]); any
/// other failure is a stream read error.
fn read_error(err: &std::io::Error) -> anyhow::Error {
    super::seal::unseal_error(err, "--unseal")
        .unwrap_or_else(|| anyhow::anyhow!("read verified stream: {err}"))
}

/// The scratch dir a stream's fill store lives in for the stream's lifetime:
/// a streamed blob is not kept, so a temp dir (removed on drop) under the
/// data dir is its natural home.
fn stream_scratch<P>(deps: &LaneDeps<'_, P>) -> anyhow::Result<tempfile::TempDir> {
    tempfile::tempdir_in(&deps.site.data_dir).context("open stream scratch dir")
}

/// A [`Streamer`] over `sources`, from `holders`, filling the stores `stores`
/// opens.
fn streamer_over<'a, 'b, P, O>(
    deps: &LaneDeps<'_, P>,
    sources: &'a LaneSources<'b, P>,
    holders: Vec<Holder>,
    health: Arc<PeerHealth>,
    stores: O,
) -> Streamer<'a, &'a LaneSources<'b, P>, PoolFunder<'a, P>, O>
where
    P: alloy::providers::Provider + Clone + 'static,
{
    let mut streamer = Streamer::with_stores(sources, sources.funder(), stores)
        .holders(holders)
        .health(health)
        .recovery(Arc::clone(sources.recovery()))
        .max_blob_bytes(deps.max_blob_bytes);
    if let Some(slot) = sources.credentials() {
        streamer = streamer.credentials(slot);
    }
    streamer
}

/// The read-ahead a streamed fetch runs under: the outstanding-spend bound
/// for an abandoned pipe, the client's default or the caller's own.
fn stream_read_ahead(read_ahead: Option<u64>) -> u64 {
    read_ahead.unwrap_or(PullConfig::new().read_ahead_bytes)
}

/// Stream `hash`'s verified bytes in order to `sink` (stdout for
/// [`Sink::Output`]) via the [`Streamer`] consumption face (#1848 4b). Only
/// bao-verified bytes ever reach the pipe — safe to `| tar x` — the fetch is
/// consumption-paced (a slow or early-quit consumer stops the pull and the
/// spend within one read-ahead window), and a source that faults mid-stream
/// cools while another carries on, with no re-pull or re-pay.
///
/// `common` names the front lane cap and the speed target. For stdout, progress
/// draws on stderr, only when stderr is a terminal; stdout carries nothing but
/// the verified bytes. The caller persists each lane's voucher watermark after the stream.
/// Returns the verified bytes streamed.
///
/// The stream fills `stream_cache` when the host has one, so the bytes it
/// pays for stay for a later request; otherwise a scratch directory under the
/// data dir that it removes when it ends.
///
/// With `unseal`, the blob is a sealed one: `sink` takes its plaintext, as
/// [`copy_stream`] describes.
#[allow(clippy::too_many_arguments)]
async fn stream_out<P>(
    deps: &LaneDeps<'_, P>,
    sources: &LaneSources<'_, P>,
    holders: Vec<Holder>,
    health: Arc<PeerHealth>,
    hash: [u8; 32],
    total_bytes: ProvenSize,
    stop: StopPolicy,
    common: &cli::ClientFetchArgs,
    (read_ahead, range, timings): (Option<u64>, Option<(u64, u64)>, &FetchTimings),
    also: Option<&ProgressCallback>,
    sink: &mut Sink,
    stream_cache: Option<&CacheStores>,
    unseal: Option<&KeySet>,
) -> anyhow::Result<u64>
where
    P: alloy::providers::Provider + Clone + 'static,
{
    let pull_config = PullConfig::new()
        .with_streamer_lane_cap(common.max_sources.max(1))
        .with_min_throughput_bps(common.min_throughput_bps)
        .with_read_ahead_bytes(stream_read_ahead(read_ahead));
    let what = (hash, total_bytes, range, stop);
    if let Some(stores) = stream_cache {
        let streamer = streamer_over(deps, sources, holders, health, stores.clone());
        copy_stream(streamer, what, &pull_config, (timings, also), sink, unseal).await
    } else {
        let scratch = stream_scratch(deps)?;
        let stores = ScratchStores::new(scratch.path());
        let streamer = streamer_over(deps, sources, holders, health, stores);
        copy_stream(streamer, what, &pull_config, (timings, also), sink, unseal).await
    }
}

/// Open `streamer` on `hash` (the byte window `range`, or the whole blob) and
/// copy its verified bytes to `sink`, as [`stream_out`] describes. Returns
/// the blob bytes the stream verified.
///
/// With `unseal`, the whole blob is a sealed one: an [`UnsealReader`] over
/// the verified bytes hands `sink` each chunk's plaintext once the chunk
/// authenticates, and progress counts plaintext bytes against the plaintext
/// length the blob's size fixes. A chunk that fails, or an epoch with no key,
/// ends the copy with an error naming it, after the chunks before it.
async fn copy_stream<Pv, F, O>(
    streamer: Streamer<'_, Pv, F, O>,
    (hash, total_bytes, range, stop): ([u8; 32], ProvenSize, Option<(u64, u64)>, StopPolicy),
    pull_config: &PullConfig,
    (timings, also): (&FetchTimings, Option<&ProgressCallback>),
    sink: &mut Sink,
    unseal: Option<&KeySet>,
) -> anyhow::Result<u64>
where
    Pv: decdn_client::SourceProvider,
    F: decdn_client::Funder,
    O: StreamStores,
{
    anyhow::ensure!(
        unseal.is_none() || range.is_none(),
        "an unsealed blob streams whole"
    );
    // A window streams exactly its bytes, paid for by the aligned span around
    // them; the whole blob otherwise.
    let (mut reader, mut drive) = match range {
        Some(window) => {
            streamer
                .open_range(
                    hash,
                    total_bytes,
                    window,
                    pull_config,
                    Arc::new(NoCache),
                    stop,
                )
                .await?
        }
        None => {
            streamer
                .open(hash, total_bytes, pull_config, Arc::new(NoCache), stop)
                .await?
        }
    };
    let expected = range.map_or(total_bytes.get(), |(_, len)| len);
    // An unsealed stream counts plaintext. A size no sealed blob has keeps
    // the blob's own count; the first read fails on it.
    let shown_total = match unseal {
        Some(_) => Layout::from_ciphertext_len(expected).map_or(expected, |l| l.plaintext_len),
        None => expected,
    };

    // The bar draws on stderr, so it shows only when stderr is a terminal and
    // the bytes go to stdout, which carries nothing but the verified bytes.
    let bar = (matches!(sink, Sink::Output)
        && std::io::IsTerminal::is_terminal(&std::io::stderr()))
    .then(delivery_progress);
    // `copy_verified` reports after each write, so the first report with a
    // byte is the first byte on stdout.
    let on_progress = |received: u64, expected: u64| {
        if received > 0 {
            timings.mark(Mark::FirstByte);
        }
        if let Some((_, cb, _)) = &bar {
            cb(received, expected);
        }
        if let Some(also) = also {
            also(received, expected);
        }
    };

    // The drive runs beside the copy, not inside its reads: a blocked stdout
    // must not stop an open paid leg from paying and draining. The read-ahead
    // window bounds how far it runs ahead of the pipe.
    let mut stdout;
    let out: &mut (dyn tokio::io::AsyncWrite + Send + Unpin) = match sink {
        Sink::Writer(writer) => writer.as_mut(),
        Sink::Output => {
            stdout = tokio::io::stdout();
            &mut stdout
        }
    };
    let copy = async {
        match unseal {
            // Every chunk opened, so the stream verified the whole blob.
            Some(keys) => {
                let mut plain = UnsealReader::new(&mut reader, expected, keys.clone());
                copy_verified(&mut plain, out, shown_total, Some(&on_progress))
                    .await
                    .map(|_| expected)
            }
            None => copy_verified(&mut reader, out, expected, Some(&on_progress)).await,
        }
    };
    let copy_result = drive.alongside(copy).await;

    if let Some((bar, _, _)) = &bar {
        bar.finish_and_clear();
    }
    let copied = copy_result.map_err(|read_err| stream_error(read_err, drive.take_error()))?;
    // Every verified byte is out, but the fetch can still be awaiting a lane
    // build: one that may have escrowed USDC no record credits fails the stream,
    // as it fails a fetch to a file.
    drive.finish().await?;
    tracing::info!("streamed {copied} verified bytes");
    Ok(copied)
}

/// The error a failed stdout stream ends with: the fetch's own typed error when
/// the drive ended with one (so a give-up, a fatal fault or a unanimous verdict
/// keeps its type for the exit code and the remedy hints), else the read or
/// write error itself.
fn stream_error(read_err: anyhow::Error, fetch_err: Option<anyhow::Error>) -> anyhow::Error {
    fetch_err.unwrap_or(read_err)
}

/// Fetch `hash` to `output` via the [`Downloader`] consumption face (#1848 4c),
/// striping across `holders` with at most `--max-sources` lanes at once (a
/// holder discovery adds later can take a free lane), and print the summary
/// line. The store beside `output` (`<output>.decdn`) stays in place on a
/// failure for a later resume. A store that holds a lost export of the blob
/// is removed instead. The caller persists each lane's voucher watermark
/// after the fetch. Returns the size of the finished file, which the verified bytes
/// prove.
async fn download_to_file<P>(
    deps: &LaneDeps<'_, P>,
    sources: &LaneSources<'_, P>,
    holders: Vec<Holder>,
    health: Arc<PeerHealth>,
    target: DownloadTarget<'_>,
    stop: &StopPolicy,
    (common, timings, also): (
        &cli::ClientFetchArgs,
        &FetchTimings,
        Option<&ProgressCallback>,
    ),
) -> anyhow::Result<u64>
where
    P: alloy::providers::Provider + Clone + 'static,
{
    let (bar, on_bar, meter) = delivery_progress();
    let on_progress = |received: u64, expected: u64| {
        if received > 0 {
            timings.mark(Mark::FirstByte);
        }
        on_bar(received, expected);
        if let Some(also) = also {
            also(received, expected);
        }
    };
    let mut downloader = Downloader::new(sources, sources.funder())
        .holders(holders)
        .health(health)
        .recovery(Arc::clone(sources.recovery()))
        .max_lanes(common.max_sources)
        .min_throughput_bps(common.min_throughput_bps)
        .max_blob_bytes(deps.max_blob_bytes);
    if let Some(slot) = sources.credentials() {
        downloader = downloader.credentials(slot);
    }
    let result =
        Box::pin(downloader.fetch_to_paths_until(&[target], Some(&on_progress), stop)).await;
    bar.finish_and_clear();
    result?;
    // The finished file holds exactly the proven size, which can differ from
    // a declared size the fetch started from.
    let proven = tokio::fs::metadata(target.dest)
        .await
        .map_or(target.total_bytes.get(), |m| m.len());
    print_fetch_summary(proven, &meter, target.dest);
    Ok(proven)
}

/// Whether `--output` names the stdout stream rather than a file. Exactly a
/// single dash (`-o -`) streams verified bytes to stdout; a file literally named
/// `-` is written by addressing it as `./-`, the usual convention (#1848 4b).
fn wants_stdout(output: &Path) -> bool {
    output == Path::new("-")
}

/// Time constant for the smoothed delivery rate (seconds). Larger holds the
/// readout steadier across bursty arrival; smaller tracks real speed changes
/// faster. A few seconds keeps the number legible without lagging a genuine
/// slowdown for long.
const RATE_SMOOTHING_TAU_SECS: f64 = 3.0;

/// Rolling delivery-rate estimate behind a progress bar's `{msg}`, and the
/// running totals the end-of-fetch summary reads back. A blob `get` feeds it
/// from the delivery bar; a bundle `get` feeds it from its bottom total bar, so
/// the rate there is whole-download throughput rather than one file's.
///
/// The bar's positions are cumulative verified **content** bytes — what the
/// [`decdn_client::ProgressCallback`] reports — so the rate is content
/// throughput (the interleaved bao proof nodes the wire also carries are not
/// counted).
///
/// Each `set_position` on the bar is bursty — many chunks land in one instant,
/// then a gap — so a naive `delta / dt` per callback spikes and collapses. This
/// holds a time-weighted exponential moving average instead: each sample folds
/// in with weight `1 - exp(-dt / tau)`, so the estimate is stable regardless of
/// how unevenly callbacks are spaced.
#[derive(Default)]
pub(crate) struct SpeedState {
    /// Instant and cumulative-byte position at the first observed sample. The
    /// summary measures elapsed and bytes-moved from here, so a resumed fetch
    /// (which starts at a non-zero `base_present`) reports only what this run
    /// actually transferred rather than dividing already-present bytes by this
    /// run's short window.
    started: Option<(Instant, u64)>,
    /// Instant and cumulative received content bytes at the previous sample.
    last: Option<(Instant, u64)>,
    /// Smoothed rate in bytes/sec. `None` until the second sample gives a `dt`.
    ewma_bps: Option<f64>,
}

impl SpeedState {
    /// Fold one sample — cumulative content bytes `received` as of `now` — into
    /// the estimate and return the current smoothed rate in bytes/sec (`0.0`
    /// until a second sample gives a `dt`).
    pub(crate) fn observe(&mut self, now: Instant, received: u64) -> f64 {
        self.started.get_or_insert((now, received));
        if let Some((prev_at, prev_bytes)) = self.last {
            let dt = now.saturating_duration_since(prev_at).as_secs_f64();
            // Skip same-instant callbacks (a burst): they carry no usable `dt`
            // and would divide by ~zero into a spike.
            if dt > 0.0 {
                let inst = bytes_as_f64(received.saturating_sub(prev_bytes)) / dt;
                let alpha = 1.0 - (-dt / RATE_SMOOTHING_TAU_SECS).exp();
                // Seed from 0, not `inst`: on the first sample a tiny `dt` makes
                // `inst` huge, but `alpha * inst = (1 - exp(-dt/tau)) * (delta/dt)
                // -> delta/tau` as `dt -> 0`, so the estimate stays bounded
                // instead of spiking, then converges upward.
                let prev_bps = self.ewma_bps.unwrap_or(0.0);
                self.ewma_bps = Some(prev_bps + alpha * (inst - prev_bps));
            }
        }
        self.last = Some((now, received));
        self.ewma_bps.unwrap_or(0.0)
    }
}

/// Widen a byte count to `f64` for rate arithmetic. A single transfer never
/// approaches 2^53 bytes, so the precision the cast lint guards against is not
/// at risk here.
#[expect(
    clippy::cast_precision_loss,
    reason = "byte counts stay far below f64's 2^53 exact-integer ceiling"
)]
pub(crate) const fn bytes_as_f64(n: u64) -> f64 {
    n as f64
}

/// Format a non-negative bytes/sec rate as e.g. `12.3 MiB/s`. A rate at or
/// below zero (no data yet, or a stall) renders as `--`.
pub(crate) fn fmt_rate(bps: f64) -> String {
    if bps.is_finite() && bps >= 1.0 {
        // The rate is a small non-negative value; clamp before the cast so the
        // `HumanBytes` argument can never wrap or lose sign.
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "bps is finite and >= 1.0 here; the cast cannot wrap or go negative"
        )]
        let whole = bps.min(bytes_as_f64(u64::MAX)) as u64;
        format!("{}/s", indicatif::HumanBytes(whole))
    } else {
        "--".to_string()
    }
}

/// Estimate remaining time from the smoothed rate, formatted like `ETA 8s`.
/// Below a usable rate it reports `ETA --` rather than a divide-by-tiny blowup.
pub(crate) fn fmt_eta(remaining_bytes: u64, bps: f64) -> String {
    if bps >= 1.0 {
        // Clamp the projection so `from_secs_f64` never overflows `Duration`.
        let secs = (bytes_as_f64(remaining_bytes) / bps).clamp(0.0, 8.64e7);
        format!(
            "ETA {}",
            indicatif::HumanDuration(Duration::from_secs_f64(secs))
        )
    } else {
        "ETA --".to_string()
    }
}

/// Reads the transfer duration and bytes moved this run back from a
/// [`SpeedState`] after the bar finishes, for the end-of-fetch summary.
#[derive(Clone)]
pub(crate) struct DeliveryMeter {
    state: Arc<Mutex<SpeedState>>,
}

impl DeliveryMeter {
    /// `(elapsed across this run, content bytes this run transferred)`, or
    /// `None` if no byte ever arrived (a failure before delivery) or the lock is
    /// poisoned. Both are measured from the first observed sample, so a resumed
    /// fetch excludes the already-present `base_present` bytes it did not move.
    fn summary(&self) -> Option<(Duration, u64)> {
        let state = self.state.lock().ok()?;
        let (start_at, start_bytes) = state.started?;
        let (last_at, last_bytes) = state.last?;
        Some((
            last_at.saturating_duration_since(start_at),
            last_bytes.saturating_sub(start_bytes),
        ))
    }
}

/// The blob `decdn get` delivery progress bar, the callback that drives it, and a
/// [`DeliveryMeter`] the caller reads after `finish_and_clear` for the terminal
/// summary (#1118). The callback advances the bar, folds each update into the
/// shared [`SpeedState`] so `{msg}` shows a steady rate/ETA, and mirrors the
/// percent into the terminal's tab bar ([`TabProgress`]) where supported; the
/// tab indicator is removed when the callback drops.
fn delivery_progress() -> (
    indicatif::ProgressBar,
    impl Fn(u64, u64) + 'static,
    DeliveryMeter,
) {
    let bar = new_progress_bar();
    // `ProgressBar` is `Arc`-backed, so the clone the callback owns drives the
    // same bar the caller clears.
    let (on_progress, meter) = bar_callback(bar.clone(), TabProgress::detect(true));
    (bar, on_progress, meter)
}

/// Build the callback that drives `bar` (it sets the bar's length to the
/// fetch's current size bound whenever it changes, advances its position to
/// the cumulative verified content-byte count, and folds each update into a
/// [`SpeedState`] for the rate/ETA `{msg}`), and return it with the
/// [`DeliveryMeter`] the caller reads after the bar finishes. `tab`, when set,
/// shows the same percent in the terminal's tab bar.
///
/// The callback's `received`/`expected` are content bytes, per
/// [`decdn_client::ProgressCallback`]. `expected` is the size bound: a size
/// claim the fetch grows or shrinks until a leg proves the size. Both the bar
/// length and its position are in the same unit.
fn bar_callback(
    bar: indicatif::ProgressBar,
    tab: Option<Arc<TabProgress>>,
) -> (impl Fn(u64, u64) + 'static, DeliveryMeter) {
    // Setting the length takes a write lock, so it is set only when the bound
    // moves, not on every chunk in the hot receive loop. `u64::MAX` is never a
    // bound, so the first report always sets it.
    let length = std::sync::atomic::AtomicU64::new(u64::MAX);
    let state = Arc::new(Mutex::new(SpeedState::default()));
    let cb_state = Arc::clone(&state);
    let on_progress = move |received: u64, expected: u64| {
        if length.swap(expected, std::sync::atomic::Ordering::Relaxed) != expected {
            bar.set_length(expected);
        }
        bar.set_position(received);
        if let Some(tab) = &tab {
            tab.update(received, expected);
        }

        // A poisoned lock only costs this one rate update; the bar still advances.
        if let Ok(mut s) = cb_state.lock() {
            let bps = s.observe(Instant::now(), received);
            bar.set_message(format!(
                "({}, {}) ",
                fmt_rate(bps),
                fmt_eta(expected.saturating_sub(received), bps)
            ));
        }
    };
    (on_progress, DeliveryMeter { state })
}

/// Print the terminal line after a successful fetch: content bytes, and — when
/// the [`DeliveryMeter`] captured any delivery — the elapsed time and average
/// transfer rate over the content bytes this run moved. Falls back to the bare
/// byte/output line when nothing was delivered on this leg (e.g. a fully
/// resumed transfer that re-pulled no bytes).
fn print_fetch_summary(content_bytes: u64, meter: &DeliveryMeter, output: &Path) {
    println!("{}", fetch_summary_line(content_bytes, meter, output));
}

/// The line [`print_fetch_summary`] prints.
fn fetch_summary_line(content_bytes: u64, meter: &DeliveryMeter, output: &Path) -> String {
    match meter.summary() {
        Some((elapsed, moved_bytes)) if elapsed > Duration::ZERO && moved_bytes > 0 => {
            let avg_bps = bytes_as_f64(moved_bytes) / elapsed.as_secs_f64();
            format!(
                "fetched {content_bytes} bytes in {} (avg {}) -> {}",
                indicatif::HumanDuration(elapsed),
                fmt_rate(avg_bps),
                output.display()
            )
        }
        _ => format!("fetched {content_bytes} bytes -> {}", output.display()),
    }
}

/// The credential slot of a delegated pull (`--capability`): the grant's
/// capability for the loaded delegate key. The CLI swaps in no new
/// credential, so the slot waits for none, and an exhausted capability ends
/// the command at once with a typed [`decdn_client::FundingNeeded`].
///
/// # Errors
///
/// The loaded key is not the signer the capability authorizes: the client can
/// sign vouchers only as that key, and a node would refuse every one as
/// `WrongSigner`.
pub(crate) fn delegated_slot(
    grant: &CapabilityGrant,
    signer: Arc<alloy::signers::local::PrivateKeySigner>,
) -> anyhow::Result<CredentialSlot> {
    let slot = CredentialSlot::new(signer, grant.to_signed_capability()).map_err(|mismatch| {
        let (authorized, loaded) = (mismatch.capability_signer, mismatch.key);
        anyhow::anyhow!(
            "this capability authorizes signer {authorized}, but the loaded key is {loaded} — \
             load the delegate keystore the pool owner assigned (--keystore / \
             blockchain.eth_keystore), or ask for a capability issued to {loaded}"
        )
    })?;
    Ok(slot.with_swap_wait(std::time::Duration::ZERO))
}

/// A `--capability` delegation: the grant, and the configured `PaymentPool`
/// contract of its pool.
#[derive(Debug, Clone)]
pub(crate) struct Delegation {
    /// The capability the pool owner issued to the delegate key.
    pub(crate) grant: CapabilityGrant,
    /// The configured contract whose on-chain owner of the grant's pool
    /// signed it ([`super::capability_pool::capability_pool`]). Every fetch
    /// under the delegation pays through it.
    pub(crate) pool: decdn_incentive::Deployment,
}

/// Resolve the delegated `--capability`/`--capability-file` token into a
/// [`Delegation`], and, when one is present, zero the working deposit in
/// `chain`: a delegate owns no pool it could `topUp`, so its funding
/// recovery step has nothing to add ([`decdn_client::funding::PoolFunder`]).
/// The grant's pool is the first configured contract under whose EIP-712
/// domain its owner signature recovers to the pool's on-chain owner, as the
/// gateway resolves a registered capability. `None` selects the unchanged
/// self-owned pool path. Shared by the blob and bundle routes of `decdn get`.
///
/// # Errors
///
/// When `--capability-file` cannot be read, the token fails to decode, or no
/// configured pool's owner signed it.
pub(crate) async fn resolve_delegation(
    common: &cli::ClientFetchArgs,
    chain: &mut ResolvedChain,
) -> anyhow::Result<Option<Delegation>> {
    let Some(grant) = common
        .resolve_capability_token()?
        .map(|token| CapabilityGrant::from_token(&token))
        .transpose()
        .map_err(|e| anyhow::anyhow!("invalid --capability token: {e}"))?
    else {
        return Ok(None);
    };
    chain.working_deposit = U256::ZERO;
    // The owner read below runs on the configured RPCs.
    chain.config.verify().await?;
    let pool = super::capability_pool::capability_pool(
        &grant,
        &chain.config.payment_pools,
        |pool, pool_id, key| {
            let pool = pool.clone();
            async move {
                super::capability_pool::read_pool_signer(&pool, pool_id, key)
                    .await
                    .map_err(|e| format!("{e:#}"))
            }
        },
    )
    .await
    .map_err(|e| {
        anyhow::anyhow!(
            "the --capability pool is on no configured payment pool: {e}. Configure the \
             payment pool the capability was signed for (--pool, or \
             blockchain.payment_chains)"
        )
    })?
    .deployment;
    Ok(Some(Delegation { grant, pool }))
}

mod cache_store;
pub(crate) use cache_store::CacheStores;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
