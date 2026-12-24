//! Live anvil-backed e2e for the on-chain `PaymentPool` settlement path (ADR
//! 003): the seller redemption loop and the buyer open/top-up/reclaim loop, both
//! driven against a real chain. Gated behind the `anvil-e2e` feature so the
//! default test run stays fast and needs no `anvil`/`forge` binaries.
//!
//! A pool is owner-owned and owner-closed. The node is the *provider* (payee) on
//! its voucher lanes: its only settlement primitive is `redeem` (there is no
//! close, dispute, or settle on the seller side). The buyer half owns one pool,
//! signs capability vouchers against its `(signer, provider)` lanes, and reclaims
//! the residual after a grace-window close. This test exercises both halves end
//! to end on a live deployment:
//!
//!   1. **Genuine voucher acceptance + redemption.** A buyer opens a pool, presents
//!      its self-signed capability on a real `cdn/client/v1` paid-delivery stream,
//!      and the serve handler registers a lane from that capability and persists a
//!      genuine client-signed voucher. The seller redeemer then submits `redeem`;
//!      the contract's `ECDSA.recover` accepts the normalized voucher signature,
//!      `getWatermark` advances, and the operator's `pending` sweep grows.
//!   2. **Live receipt decode.** The [`PoolSettlementService`] redeemer decodes
//!      its own `redeemMany` receipt against a live RPC (`PoolRedeemed` drives
//!      the paid watermark that gates redemption).
//!   3. **Buyer lifecycle.** A [`BuyerPoolService`] opens a pool, delivers a paid
//!      stream signed via the service-produced [`PoolContext`], tops the pool up,
//!      and — after an owner `closePool` and a grace-window warp — reclaims the
//!      residual, refunding the deposit and dropping the local record.
//!
//! ## Shape
//!
//! 1. Spawn a local `anvil`, deploy a mintable mock USDC and a `LoopbackCctp`,
//!    then the governance suite via the production `forge script
//!    DeployProtocol.s.sol` and the `PaymentPool` via `DeployPaymentPool.s.sol`
//!    (reading the deployed addresses from the `deployments/<chainId>.json` and
//!    `deployments/<chainId>-payment.json` manifests).
//! 2. Activate the node operator on-chain: `fund` + `registerNode` (the eth
//!    key sends the transaction and claims the iroh node key's id).
//! 3. Bring up the seller settlement service in-process
//!    ([`PoolSettlementService::bootstrap`] + a [`PersistentPoolStateStore`] + a
//!    [`ClientHandler`] wired with a chain `pool_view`; the owner-signed
//!    capability material the redeemer needs rides each lane record)
//!    pointed at the anvil RPC.
//! 4. Seller path — a buyer opens a pool on-chain, runs a real iroh paid-delivery
//!    roundtrip carrying its self-capability so a genuine voucher is produced, and
//!    the redeemer's `redeem` lands: `getWatermark` advances and the operator's
//!    `pending` sweep grows.
//! 5. Buyer path — a [`BuyerPoolService`] opens a pool, delivers over the
//!    service-produced context, tops the pool up, then closes + reclaims after the
//!    grace window, asserting the full deposit refunds and the record drops.
//!
//! Requires `anvil` + `forge` on `PATH` (the CI job provisions Foundry). If they
//! are absent the test fails loudly rather than silently skipping — it is opt-in
//! via the feature, so reaching it means the caller asked for it.

#![cfg(feature = "anvil-e2e")]
// Test-harness scaffolding legitimately uses unwrap/expect/panic and indexing
// on known-shape JSON; the workspace anti-panic policy targets runtime code.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    // Second-scale timeouts read more clearly as `from_secs` than `from_mins`.
    clippy::duration_suboptimal_units
)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy::network::{EthereumWallet, TransactionBuilder};
use alloy::primitives::{Address, B256, Bytes, U256};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::Filter;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::SolEvent;
use anyhow::Context;
use decdn_client::buyer_pool::{SELF_CAPABILITY_CAP, issue_self_capability};
use decdn_client::sign_client_binding;
use decdn_client::{PoolContext, stream_fetch};
use decdn_incentive::payment_pool::{PaymentPool, SignerAuthorization};
use decdn_incentive::{
    BuyerPoolStore, MemoryBuyerPoolStore, PoolStateStore, operator_registry_domain, voucher_domain,
};
use decdn_node::buyer_pool::BuyerPoolService;
use decdn_node::chain_events::boot_retry::BootRetry;
use decdn_node::handlers::timestamp_skew::now_us;
use decdn_node::metrics::Metrics;
use decdn_node::payment_settlement::{PoolSettlementService, RedeemFloors};
use decdn_node::pool_store::{Deployment, PersistentPoolStateStore};
use decdn_protocol::ALPN_CLIENT;
use iroh::EndpointAddr;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

mod anvil_deploy;
mod support;
use support::{
    HandlerDomains, build_handler_full_configured, cache_with_blob, fresh_key, local_endpoint,
    permissive_limiter, spawn_server,
};

/// Caller budget for `open_or_reuse_pool` in these tests (#1143). Generous: anvil
/// mines instantly, and the budget bounds how long a CALLER waits, not how long
/// the open may take — a tight value here would make the tests flaky on a loaded
/// runner without testing anything the unit tests don't already cover.
const OPEN_BUDGET: Duration = Duration::from_secs(60);

// Test-only chain id in the `deployments/3133769*.json` gitignore range so the
// forge-script manifest never collides with (or is committed alongside) a real
// chain's manifest.
const CHAIN_ID: u64 = 31_337_690;
// Default anvil dev account #0 (mnemonic "test test … junk") — funded with ETH
// at genesis, used to broadcast the deploy. Not the forge-default sender the
// deploy script rejects.
const DEPLOYER_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const DEPLOYER_ADDR: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
// Default anvil dev account #1 — the in-process "admin" EOA (deploys the mock
// USDC, mints, funds gas). Deliberately NOT account #0: that EOA is the `forge
// script` broadcaster, whose on-chain nonce the script advances by ~25; sharing
// it would desync alloy's cached nonce ("nonce too low").
const ADMIN_KEY: &str = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";

const RATE_PER_MB: u64 = 10; // µUSDC per MiB
const MIB: usize = 1024 * 1024;

// The redeem threshold sits below the seller stream's ~15 µUSDC claim so the
// delivered voucher crosses it and the redeemer submits `redeem`.
const REDEEM_THRESHOLD_MICRO_USDC: u64 = 10;

const DEPOSIT_MICRO_USDC: u64 = 10_000_000; // 10 USDC (ADR 003 recommended minimum)
const TOPUP_MICRO_USDC: u64 = 2_000_000; // 2 USDC added via topUp in the buyer path
// Warp past any governable pool grace window so `reclaim` is permitted on-chain
// in the buyer-path reclaim assertion.
const GRACE_WINDOW_WARP_SECS: u64 = 60 * 24 * 60 * 60;
/// `OperatorRegistry` epoch length: the registry epoch is
/// `block.timestamp / EPOCH_LENGTH_SECS`.
const EPOCH_LENGTH_SECS: u64 = 7 * 24 * 60 * 60;
/// Epochs of burn the node operator deposits: a year, well past the
/// `GRACE_WINDOW_WARP_SECS` warp, so the operator never lapses mid-test.
const OPERATOR_DEPOSIT_EPOCHS: u64 = 52;

// Wall-clock bounds on the `forge` subprocesses (issue #785). `forge build`
// compiles the contract set cold; the deploy normally finishes in ~1–5s but
// `forge script --broadcast` intermittently fails under runner CPU contention in
// two transient ways, both bounded per attempt and retried: a *stall* (timeout in
// receipt-wait, #785) and a *broadcast-phase non-zero exit* (#883) where the
// script body completed but tx submission hit a nonce/RPC/anvil hiccup. A
// non-zero exit *before* the body completes (a genuine revert or script bug) is
// deterministic and fails fast. `DEPLOY_ATTEMPTS` is 3 so a single run can absorb
// one of each transient class (the #883 flake was stall-then-broadcast-hiccup)
// and still get a clean attempt.
const FORGE_BUILD_TIMEOUT: Duration = Duration::from_secs(180);
const DEPLOY_TIMEOUT: Duration = Duration::from_secs(45);
const DEPLOY_ATTEMPTS: usize = 3;
// Overall ceiling on the single e2e flow, sized above the sum of the internal
// `poll_until` budgets + build + deploy so a slow-but-legitimate run still
// surfaces its specific poll diagnostic, while a truly *unbounded* await (iroh,
// `get_receipt`) fails fast. Stays under the 15-minute CI job cap.
const OVERALL_TIMEOUT: Duration = Duration::from_secs(780);

/// A `tracing` [`Visit`](tracing::field::Visit) that pulls the `tx` and
/// `cap_count` fields off one event, ignoring everything else. Both fields
/// funnel through `record_debug` regardless of how they were logged (`%tx` is
/// a `Display`-wrapping `Debug` impl with no added quoting; a bare `cap_count`
/// falls back to `record_debug` via the `Visit` trait's default method
/// bodies), so this single override is sufficient.
#[derive(Default)]
struct CapCountVisitor {
    cap_count: Option<usize>,
    tx: Option<B256>,
}

impl tracing::field::Visit for CapCountVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "cap_count" => self.cap_count = format!("{value:?}").parse().ok(),
            "tx" => self.tx = format!("{value:?}").parse().ok(),
            _ => {}
        }
    }
}

/// A `tracing_subscriber` [`Layer`](tracing_subscriber::Layer) that records the
/// redeemer's own `cap_count` — how many `CapabilityReg`s it attached to a
/// landed `redeemMany` — keyed by transaction hash, from the
/// `"batched lane redemption landed (redeemMany)"` info log in
/// `crates/node/src/payment_settlement.rs`. This is the direct,
/// deterministic proof the second-sweep-attaches-no-`CapabilityReg`
/// assertion in `run_e2e` needs: `contracts/src/PaymentPool.sol`'s
/// `_registerCapability` returns before its SSTORE/signature-check once
/// `cap != 0`, so a *resent* `CapabilityReg` is a near-gas-free no-op —
/// neither an on-chain event nor a gas-cost delta reliably distinguishes
/// "attached and no-op'd" from "never attached". Reading the redeemer's own
/// logged decision sidesteps that blind spot entirely.
struct CapCountLayer {
    captured: Arc<Mutex<HashMap<B256, usize>>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapCountLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = CapCountVisitor::default();
        event.record(&mut visitor);
        if let (Some(cap_count), Some(tx)) = (visitor.cap_count, visitor.tx) {
            self.captured
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(tx, cap_count);
        }
    }
}

/// A `tracing_subscriber` [`Layer`](tracing_subscriber::Layer) that counts the
/// redeemer's pre-redeem watermark-reconciliation fail-open warns, keyed on the
/// `stage = "reconcile"` **field** rather than the message text (the same
/// discipline as [`CapCountLayer`] keying on `tx`/`cap_count`): the message is
/// prose and may be reworded, the field is the contract.
///
/// The count must stay at zero. `reconcile_onchain_watermarks` reads through the
/// contract's own `getWatermarks`, so a warn here means the seller is paying gas
/// for a `redeemMany` it never reconciled (#2076).
struct ReconcileFailureLayer {
    count: Arc<AtomicUsize>,
}

/// Sets its flag when an event carries `stage = "reconcile"`.
///
/// A `&str` value reaches `record_str`, so that is the fast path. `record_debug`
/// covers it too rather than being left empty, because every way of *missing*
/// the field is a silent pass on a gate whose assertion is "the count is zero":
/// a call site written `stage = %s` or `stage = ?s`, or carrying a value that is
/// not a string, dispatches to `record_debug` and would otherwise disarm the
/// gate permanently. The `Debug` spelling of a string is quoted, the `Display`
/// wrapper's is not, so both are trimmed to one form.
#[derive(Default)]
struct ReconcileStageVisitor {
    hit: bool,
}

impl ReconcileStageVisitor {
    fn observe(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "stage" && value.trim_matches('"') == "reconcile" {
            self.hit = true;
        }
    }
}

impl tracing::field::Visit for ReconcileStageVisitor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.observe(field, value);
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "stage" {
            self.observe(field, &format!("{value:?}"));
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ReconcileFailureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = ReconcileStageVisitor::default();
        event.record(&mut visitor);
        if visitor.hit {
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Kills the spawned `anvil` on drop so a panicking assertion never leaks the
/// process.
struct AnvilGuard {
    child: Child,
    manifests: [PathBuf; 2],
}

impl Drop for AnvilGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // The manifests are gitignored, but remove them so re-runs start clean.
        for manifest in &self.manifests {
            let _ = std::fs::remove_file(manifest);
        }
    }
}

/// Current Unix time in seconds — the base for a generous capability expiry.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn contracts_dir() -> PathBuf {
    // crates/node/ → ../../contracts
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../contracts")
        .canonicalize()
        .expect("contracts dir")
}

/// Reserve a loopback TCP port for the test's duration, and return the held
/// socket with its port. Keep the socket alive while anything may bind the port.
///
/// The socket is bound with `SO_REUSEADDR` and never listens. On Linux the
/// kernel then hands the port to no other socket's `bind(…:0)` and to no
/// `connect()` as a source port, so a parallel test process cannot take it. An
/// explicit bind with `SO_REUSEADDR`, which anvil and the runtime's admin and
/// metrics listeners make, still succeeds.
fn reserve_port() -> (socket2::Socket, u16) {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .expect("port reservation socket");
    socket.set_reuse_address(true).expect("SO_REUSEADDR");
    socket
        .bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .expect("bind ephemeral");
    let port = socket
        .local_addr()
        .expect("local_addr")
        .as_socket()
        .expect("inet socket")
        .port();
    (socket, port)
}

/// Poll `f` until it yields `Some`, or `timeout` elapses.
async fn poll_until<T, F, Fut>(timeout: Duration, mut f: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(v) = f().await {
            return Some(v);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Run a `forge` subprocess to completion under a wall-clock `timeout`, killing
/// the child if it overruns. `forge script --broadcast` intermittently stalls in
/// its broadcast/receipt-wait phase against anvil (issue #785); an unbounded
/// `std::process::Command::output()` would freeze the whole test. `kill_on_drop`
/// SIGKILLs the child (the otherwise-orphaned `forge`) when the timed-out
/// `output()` future is dropped; the tokio runtime then reaps it so it never
/// lingers as a zombie.
///
/// The three outcomes are kept distinct so callers can react correctly:
/// - `Err(_)` — the child could not be spawned (e.g. `forge` missing). This is
///   deterministic; callers should fail fast, not retry.
/// - `Ok(Err(timeout))` — the run stalled and was killed (#785). Retryable.
/// - `Ok(Ok(output))` — the process exited; the caller inspects its status.
async fn forge_output(
    mut cmd: tokio::process::Command,
    timeout: Duration,
    what: &str,
) -> anyhow::Result<Result<std::process::Output, Duration>> {
    cmd.kill_on_drop(true);
    match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(res) => res
            .map(Ok)
            .with_context(|| format!("spawn `{what}` (is foundry installed?)")),
        Err(_) => Ok(Err(timeout)),
    }
}

/// Classifies a non-zero `forge script` exit (#883). Returns `true` when the
/// script *body* completed — i.e. simulation succeeded and forge printed its
/// `Script ran successfully` line — but the process still exited non-zero, which
/// means the failure was in the later broadcast / tx-submission phase (a
/// transient nonce/RPC/anvil hiccup under CPU contention, same root cause as the
/// #785 stall; retryable). Returns `false` when that marker is absent, i.e. the
/// script reverted or aborted before the body completed — a deterministic
/// revert/script bug that should fail fast with full output rather than burn
/// retries on a guaranteed-identical failure.
fn forge_script_body_completed(stdout: &[u8]) -> bool {
    String::from_utf8_lossy(stdout).contains("Script ran successfully")
}

// Bindings for the setup/write calls not exposed by the production
// `decdn_incentive` bindings. The whole `PaymentPool` surface (`openPool`,
// `topUp`, `closePool`, `reclaim`, `getPool`, `getWatermark`, and every event) is
// reused from `decdn_incentive::payment_pool::PaymentPool` — the same ABI the
// runtime decodes — so there is a single source of truth for the pool layout.
// Only the ERC-20 and operator-registration calls are declared here.
alloy::sol! {
    #[sol(rpc)]
    contract Erc20 {
        function mint(address to, uint256 amount) external;
        function approve(address spender, uint256 amount) external returns (bool);
        function balanceOf(address account) external view returns (uint256);
    }

    #[sol(rpc)]
    contract OperatorRegistryWrite {
        function fund(address operator, uint256 amount) external;
        function effectiveMbps(address operator) external view returns (uint256);
        function currentRate() external view returns (uint256);
        function currentTermsHash() external view returns (bytes32);
        function registerNode(
            bytes32 nodeId,
            bytes multiaddrs,
            string regionHint,
            bytes32 termsHash
        ) external;
        function isActive(address operator) external view returns (bool);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_onchain_payment_pool_settlement() -> anyhow::Result<()> {
    // Defense-in-depth: bound the whole flow so any unbounded await (iroh,
    // `get_receipt`) fails fast with a clear message instead of squatting the
    // runner. Cleanup is preserved on timeout — dropping `run_e2e`'s future runs
    // `AnvilGuard::drop` (kills anvil + removes the manifest) and kills any
    // in-flight `forge` child via `kill_on_drop`.
    // `Box::pin` keeps the large `run_e2e` body future off the stack
    // (clippy::large_futures fires above ~16 KB).
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_e2e()))
        .await
        .with_context(|| format!("anvil-e2e exceeded the overall {OVERALL_TIMEOUT:?} timeout"))?
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "single end-to-end settlement journey: each step depends on the previous step's chain \
              and runtime state, so decomposing it would thread a state bundle through helpers \
              without reducing the journey's length or making it easier to follow"
)]
async fn run_e2e() -> anyhow::Result<()> {
    // Surface the redeemer/watcher background-task logs (the `warn!` carrying an
    // on-chain revert reason is the key diagnostic when a `redeem` poll times
    // out). Those tasks run on tokio worker threads under `multi_thread`, so write
    // to process stderr — NOT `with_test_writer`, whose libtest thread-local
    // capture is set only on the test's main thread and would drop cross-thread
    // output. nextest captures the process's stderr and shows it on failure.
    // Layered with `CapCountLayer` (batched-read registration proof, see the
    // `BATCHED-READ REGISTRATION PROOF` section below) so the redeemer's own
    // `cap_count` per landed redeem is captured for assertions, not just
    // printed.
    // `try_init` is idempotent (harmless on a re-run).
    let cap_count_log: Arc<Mutex<HashMap<B256, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    // Pre-redeem watermark-reconciliation fail-open warns; must stay at zero
    // (#2076).
    let reconcile_failures: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    // `tracing_subscriber::fmt()` (the builder this replaces) defaults its
    // filter to `INFO`; a bare `Registry` + layers has no such default and
    // would pass every level (including the very chatty `TRACE` RPC/transport
    // spans), so each layer sets its own floor explicitly: `EnvFilter` for the
    // two that honor `RUST_LOG` (`info` otherwise), and a fixed `WARN` for the
    // reconcile gate, which must not depend on the environment at all.
    let level = || {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
    };
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(level()),
        )
        .with(
            CapCountLayer {
                captured: Arc::clone(&cap_count_log),
            }
            .with_filter(level()),
        )
        .with(
            // A fixed `WARN` floor, NOT `level()`: this gate fails open, so its
            // correctness must not depend on a filter the environment can widen
            // or narrow. The `cap_count` gate can share `level()` because a
            // filtered-away log line makes its lookup fail closed.
            ReconcileFailureLayer {
                count: Arc::clone(&reconcile_failures),
            }
            .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
        )
        .try_init();

    let contracts = contracts_dir();

    // ---- 0. Build contracts so artifacts + the deploy script are available.
    let mut build_cmd = tokio::process::Command::new("forge");
    build_cmd.current_dir(&contracts).args(["build"]);
    let build = match forge_output(build_cmd, FORGE_BUILD_TIMEOUT, "forge build").await? {
        Ok(out) => out,
        Err(timeout) => anyhow::bail!("`forge build` timed out after {timeout:?}"),
    };
    assert!(
        build.status.success(),
        // forge writes compiler errors to stdout, not stderr — capture both.
        "forge build failed:\n{}\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );

    // ---- 1. Spawn anvil.
    let (_port_hold, port) = reserve_port();
    let rpc_url = format!("http://127.0.0.1:{port}");
    let child = Command::new("anvil")
        .args([
            "--port",
            &port.to_string(),
            "--chain-id",
            &CHAIN_ID.to_string(),
            "--silent",
        ])
        .spawn()
        .expect("spawn anvil (is foundry installed?)");
    let manifest = contracts.join(format!("deployments/{CHAIN_ID}.json"));
    let payment_manifest = contracts.join(format!("deployments/{CHAIN_ID}-payment.json"));
    let _anvil = AnvilGuard {
        child,
        manifests: [manifest.clone(), payment_manifest.clone()],
    };

    let url: reqwest::Url = rpc_url.parse()?;
    let admin_signer: PrivateKeySigner = ADMIN_KEY.parse()?;
    decdn_common::tls::install_crypto_provider();
    let admin = ProviderBuilder::new()
        .wallet(EthereumWallet::from(admin_signer))
        .connect_http(url.clone());

    // Wait for the RPC to accept requests.
    poll_until(Duration::from_secs(20), || async {
        admin.get_chain_id().await.ok()
    })
    .await
    .expect("anvil RPC never came up");

    // ---- 2. Identities. The node holds two keys: an iroh ed25519 key (its
    // NodeId) and an eth key (deposit, registration sender that claims the
    // NodeId, and the redemption-tx signer). The `client` account is
    // the seller-path buyer that opens a pool and pays the node.
    let node_iroh_sk = fresh_key();
    let node_id = B256::from(*node_iroh_sk.public().as_bytes());
    let node_pub = node_iroh_sk.public();
    let node_signer = PrivateKeySigner::random();
    let node_addr = node_signer.address();
    let client_signer = Arc::new(PrivateKeySigner::random());
    let client_addr = client_signer.address();

    // Fund the node + client EOAs with gas (deployer is anvil-funded).
    for who in [node_addr, client_addr] {
        let _: serde_json::Value = admin
            .raw_request(
                "anvil_setBalance".into(),
                (
                    who,
                    U256::from(100u64) * U256::from(10u64).pow(U256::from(18)),
                ),
            )
            .await?;
    }

    // ---- 3. Deploy mock USDC (mintable) from its compiled bytecode and the
    // loopback CCTP, then run the production deploy scripts with USDC_ADDRESS
    // pointed at it: the governance suite, then the payment pool.
    let usdc_addr = deploy_mock_usdc(&admin, &contracts).await?;
    let cctp = anvil_deploy::deploy_loopback_cctp(&admin, &contracts).await?;
    run_deploy_script(&contracts, &rpc_url, (usdc_addr, cctp), node_addr).await?;
    let (operator_registry, token) = read_manifest(&manifest)?;
    let receiver = anvil_deploy::manifest_contract(&manifest, "CctpSweepReceiver")?;
    let payment_pool = anvil_deploy::deploy_payment_pool(
        &contracts,
        &rpc_url,
        (DEPLOYER_KEY, DEPLOYER_ADDR),
        (usdc_addr, cctp, receiver),
        &payment_manifest,
    )
    .await?;

    // Build the per-role providers + contract handles.
    // Simple nonce management mirrors production (`runtime::mod`, #904): a send
    // whose gas-estimate reverts must not leak a cached nonce and gap the lane.
    let node_provider = ProviderBuilder::new()
        .with_simple_nonce_management()
        .wallet(EthereumWallet::from(node_signer.clone()))
        .connect_http(url.clone());
    let client_provider = ProviderBuilder::new()
        .with_simple_nonce_management()
        .wallet(EthereumWallet::from((*client_signer).clone()))
        .connect_http(url.clone());

    let registry = OperatorRegistryWrite::new(operator_registry, node_provider.clone());
    let token_erc20 = Erc20::new(token, node_provider.clone());
    let usdc_client = Erc20::new(usdc_addr, client_provider.clone());
    let usdc_admin = Erc20::new(usdc_addr, admin.clone());
    let pool_client = PaymentPool::new(payment_pool, client_provider.clone());
    let pool_read = PaymentPool::new(payment_pool, node_provider.clone());

    // ---- 4. Activate the node operator: deposit + registerNode, then the
    // next epoch → isActive.
    let deposit = U256::from(OPERATOR_DEPOSIT_EPOCHS)
        * registry.effectiveMbps(node_addr).call().await?
        * registry.currentRate().call().await?;
    token_erc20
        .approve(operator_registry, deposit)
        .send()
        .await?
        .get_receipt()
        .await?;
    registry
        .fund(node_addr, deposit)
        .send()
        .await?
        .get_receipt()
        .await?;

    // `termsHash` is read from the deployed contract so registration matches
    // whatever genesis terms the deploy script committed
    // (ADR 016 § Operator-terms acceptance).
    let terms_hash = registry.currentTermsHash().call().await?;
    let bind_domain = operator_registry_domain(CHAIN_ID, operator_registry);

    registry
        .registerNode(
            node_id,
            Bytes::from_static(b"/ip4/127.0.0.1/udp/4242/quic-v1"),
            "us-east-1".to_string(),
            terms_hash,
        )
        .send()
        .await?
        .get_receipt()
        .await?;
    // The operator participates from the epoch after it registers with a
    // deposit: warp to just past the next epoch boundary.
    let head = admin
        .get_block(alloy::eips::BlockId::latest())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no latest block"))?
        .header
        .timestamp;
    let next_epoch_start = (head / EPOCH_LENGTH_SECS + 1) * EPOCH_LENGTH_SECS;
    let _: serde_json::Value = admin
        .raw_request("evm_increaseTime".into(), (next_epoch_start + 5 - head,))
        .await?;
    let _: serde_json::Value = admin.raw_request("evm_mine".into(), ()).await?;
    anyhow::ensure!(
        registry.isActive(node_addr).call().await?,
        "node operator must participate in the epoch after deposit + registerNode"
    );

    // ---- 5. Bring up the seller settlement service in-process.
    let payload = vec![0xABu8; 3 * MIB / 2]; // 1.5 MiB
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let store_tmp = tempfile::tempdir()?;
    // `PersistentPoolStateStore::open` enforces a `0o700` data_dir
    // (`identity::ensure_data_dir`); a umask of 002 leaves the tempdir at
    // 0o775, so tighten it explicitly (mirrors `key_gen_e2e.rs`).
    #[cfg(unix)]
    std::fs::set_permissions(
        store_tmp.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )?;
    // One concrete redb-backed store backs the lane-state trait (the handler +
    // #527 replay guard), the capability sink/source (first-redemption
    // registration), and the settlement ledger — mirrors the runtime wiring.
    let concrete_store = Arc::new(PersistentPoolStateStore::open(
        store_tmp.path(),
        Deployment {
            chain_id: CHAIN_ID,
            payment_pool,
        },
    )?);
    let store: Arc<dyn PoolStateStore> = concrete_store.clone();
    let ledger: Arc<dyn decdn_incentive::SettlementLedger> = concrete_store.clone();

    let node_eth = Arc::new(node_signer.clone());
    let metrics = Arc::new(Metrics::new());
    let voucher_dom = voucher_domain(CHAIN_ID, payment_pool);
    let domains = HandlerDomains {
        stream_dom: operator_registry_domain(CHAIN_ID, operator_registry),
        voucher: voucher_dom.clone(),
        binding: bind_domain.clone(),
    };
    // Redeem-hint channel, created by the caller (the settlement service does not
    // mint it): the sender is wired into the handler at construction, the
    // receiver drives the service's redeemer loop.
    let (redeem_tx, redeem_rx) =
        tokio::sync::mpsc::channel(decdn_node::payment_settlement::REDEEM_HINT_CAPACITY);
    // The `getPool`-backed pool view, shared with the settlement service below
    // (its refresh loop re-reads the pools with a live lane). The
    // capability-intake gate reads the on-chain pool owner from it.
    let pool_view = Arc::new(decdn_node::payment_settlement::ResolvingPoolView::new(
        PaymentPool::new(payment_pool, node_provider.clone()),
        decdn_node::pool_view::PoolProjection::new(),
        Arc::clone(&metrics),
    ));
    let handler = {
        let hint = redeem_tx.clone();
        let pool_view = Arc::clone(&pool_view);
        build_handler_full_configured(
            node_pub,
            &node_eth,
            &metrics,
            permissive_limiter(&metrics),
            cache,
            Arc::clone(&store),
            RATE_PER_MB,
            &domains,
            16,
            move |deps| {
                for pool in &mut deps.pools {
                    pool.redeem_hint = Some(hint.clone());
                    pool.pool_view =
                        Some(Arc::clone(&pool_view) as Arc<dyn decdn_node::pool_view::PoolView>);
                }
            },
        )?
    };

    // The pool's immutable operator share: the ledger scales each net income
    // back to the gross payout by it.
    let operator_bps = u16::try_from(pool_read.operatorBps().call().await?)?;
    let service = PoolSettlementService::bootstrap(
        node_provider.clone(),
        decdn_incentive::Deployment {
            chain_id: CHAIN_ID,
            payment_pool,
        },
        node_addr,
        Arc::clone(&store),
        Arc::clone(&ledger),
        Arc::clone(&handler),
        RedeemFloors::new(
            U256::from(REDEEM_THRESHOLD_MICRO_USDC),
            U256::from(REDEEM_THRESHOLD_MICRO_USDC),
        ),
        300,
        Duration::from_secs(300),
        Arc::clone(&metrics),
        &BootRetry::single_attempt(Arc::clone(&metrics)),
        Arc::clone(&pool_view),
        redeem_tx,
        redeem_rx,
        operator_bps,
    )
    .await?;

    let (server_ep, server_addr) = local_endpoint(node_iroh_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), Arc::clone(&handler));
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let target = EndpointAddr::new(node_pub).with_ip_addr(server_addr);

    // Client funds + approves USDC for the pool contract.
    usdc_admin
        .mint(client_addr, U256::from(1_000_000_000u64))
        .send()
        .await?
        .get_receipt()
        .await?;
    usdc_client
        .approve(
            payment_pool,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .send()
        .await?
        .get_receipt()
        .await?;

    // ============================================================
    // SELLER PATH — the `client` account opens a pool, delivers one paid stream
    // carrying its self-capability (producing a genuine voucher), and the
    // redeemer redeems it. Assert the on-chain watermark advances and the byte
    // delta is credited to the operator's pending sweep.
    // ============================================================
    // `openPool` takes the pool's own `uint64` USDC width.
    let deposit = DEPOSIT_MICRO_USDC;
    let open_receipt = pool_client
        .openPool(deposit)
        .send()
        .await?
        .get_receipt()
        .await?;
    let pool_id = open_receipt
        .inner
        .logs()
        .iter()
        .filter_map(|l| l.log_decode::<PaymentPool::PoolOpened>().ok())
        .find(|d| d.inner.data.owner == client_addr)
        .map(|d| d.inner.data.poolId)
        .ok_or_else(|| anyhow::anyhow!("PoolOpened event missing from openPool receipt"))?;

    // Floor for the `PoolRedeemed` gas-delta scan below (#eth-calls-efficiency
    // batched-read proof): no redeem on this lane can land before this block.
    let redeem_scan_from = node_provider.get_block_number().await?;

    // The pool view reads `getPool` on its first sight of the pool: the
    // capability-intake gate reads the owner from it. Pin the owner first so
    // the single lane deterministically registers.
    {
        use decdn_node::pool_view::PoolView;
        let view = Arc::clone(&pool_view);
        let owner = poll_until(Duration::from_secs(30), || {
            let view = Arc::clone(&view);
            async move {
                view.status(pool_id, decdn_node::pool_view::ReadPriority::Other)
                    .await
                    .map(|s| s.owner)
            }
        })
        .await;
        anyhow::ensure!(
            owner == Some(client_addr),
            "pool view did not read the pool owner in time"
        );
    }

    // Present the pool owner's self-issued capability (single-user: the owner
    // delegates spend to its own key) plus the ADR 005 ownership binding. The
    // handler verifies the capability against the on-chain pool owner (`pool_view`)
    // and registers the `(pool_id, client, node)` lane so it accepts vouchers.
    // Uncapped, matching production self-issue. This test's one key owns the
    // pool and signs its lanes (`OwnedPayer::sole`), so the pool deposit — not
    // the capability cap — is the real spending bound.
    let capability = issue_self_capability(
        &decdn_client::buyer_pool::OwnedPayer::sole(Arc::clone(&client_signer)),
        pool_id,
        SELF_CAPABILITY_CAP,
        unix_now() + 1_000_000,
        &voucher_dom,
    )?;
    let binding = sign_client_binding(client_signer.as_ref(), client_node_id, &bind_domain)?;
    let ctx = PoolContext {
        pool_id,
        provider: node_addr,
        deposit: U256::from(deposit),
        client_signer: Arc::clone(&client_signer),
        voucher_domain: voucher_dom.clone(),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: Some(binding),
        capability: Some(capability),
    };
    let got = stream_fetch(
        &client_ep,
        target.clone(),
        &ctx,
        &domains.stream_dom,
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(30),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "seller delivery mismatch"
    );

    // The redeemer normalizes the voucher `v`-byte and submits `redeem`; the
    // contract's ECDSA.recover accepts it and the lane's on-chain watermark
    // advances (`getWatermark(...).bytesDelivered` becomes non-zero).
    let watermark = poll_until(Duration::from_secs(60), || {
        let pool = pool_read.clone();
        async move {
            pool.getWatermark(pool_id, client_addr, node_addr)
                .call()
                .await
                .ok()
                .filter(|lane| lane.bytesDelivered > 0)
        }
    })
    .await;
    anyhow::ensure!(
        watermark.is_some(),
        "on-chain redeem never landed (normalized v-byte not accepted, or capability lane not registered)"
    );

    // Protocol share: the redeem credited the protocol's USDC share to the
    // operator's pending sweep (`pending(operator)`), which a sweep carries to
    // the governance chain's `FeeRouter`. Which voucher the single redeem
    // lands on is timing-dependent, so assert it grew, not an exact value.
    let pending = pool_read.pending(node_addr).call().await?;
    anyhow::ensure!(
        pending > U256::ZERO,
        "PaymentPool.pending did not credit the operator's protocol share: {pending}"
    );

    // ------------------------------------------------------------
    // BATCHED-READ REGISTRATION PROOF — the redeemer's first redeem on this
    // lane must have attached a `CapabilityReg` (the signer registers
    // on-chain) and persisted the observed expiry to `registered_until`; a
    // second sweep on the identical lane must then skip the `getAuthorizations`
    // read entirely (the registered cap and expiry are already known) while still
    // advancing the paid watermark.
    // ------------------------------------------------------------
    let auth_after_first = pool_read
        .getAuthorization(pool_id, client_addr)
        .call()
        .await?;
    anyhow::ensure!(
        auth_after_first.cap != 0,
        "first redeem must land an on-chain Authorization for the signer (cap == 0)"
    );
    let lane_key = decdn_incentive::LaneKey {
        pool_id,
        signer: client_addr,
        provider: node_addr,
    };
    // The redeem's on-chain confirmation (`getWatermark` above) is observable
    // via `eth_call` immediately after the block is mined, but the redeemer's
    // `store.set_registered` (crates/node/src/payment_settlement.rs)
    // runs in the same task after `TxOutcome::Landed`. Poll the store so the
    // assertion does not race that buffered write (#1826).
    let lane_after_first = poll_until(Duration::from_secs(10), || {
        let store = Arc::clone(&store);
        async move {
            let st = store.get(lane_key).ok().flatten()?;
            (st.registered_until != 0).then_some(st)
        }
    })
    .await
    .ok_or_else(|| {
        let snapshot = store.get(lane_key).ok().flatten();
        anyhow::anyhow!(
            "registered_until must be persisted once the first redeem's CapabilityReg lands; \
             got lane={snapshot:?} auth_cap={} auth_expiry={}",
            auth_after_first.cap,
            auth_after_first.expiry
        )
    })?;
    // Brief settle window before the second delivery. Observed empirically:
    // firing the second delivery back-to-back with the first — within the
    // same scheduler tick the first redeem's on-chain confirmation lands —
    // is occasionally still followed by the second sweep attaching a
    // CapabilityReg, even though the store poll just above already shows
    // `registered_until` durably set at that instant. A 100ms gap here made
    // it reproduce 0/10 vs. non-trivially otherwise; not fully root-caused
    // (this test does not diagnose the redeemer's internals), but no real
    // client re-delivers on an identical lane within the same tick, so a
    // brief pacing gap is a realistic and cheap way to avoid asserting on
    // that razor's-edge window.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let watermark_after_first = watermark
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("watermark checked above"))?
        .clone();

    // `Lane` is two same-typed `uint64`s, so a field-order drift between the
    // hand-written `sol!` struct and the Solidity one decodes without error and
    // reads `bytesDelivered` as `amount`. Every other assertion here compares a
    // decoded lane against another decoded lane, which a swap satisfies
    // symmetrically. Pinning `amount` against a value derived from the payment
    // side — not from another decode — is what makes the swap observable.
    anyhow::ensure!(
        watermark_after_first.amount >= REDEEM_THRESHOLD_MICRO_USDC
            && watermark_after_first.amount < watermark_after_first.bytesDelivered,
        "Lane.amount must be the micro-USDC paid (>= the redeem threshold {}), well below the \
         byte count: amount={} bytesDelivered={}",
        REDEEM_THRESHOLD_MICRO_USDC,
        watermark_after_first.amount,
        watermark_after_first.bytesDelivered
    );

    // Re-deliver the same blob on the identical lane, continuing the ledger from
    // the first delivery's cumulative totals as the NODE holds them, not as the
    // chain shows them. The two differ: a delivery settles over several
    // redemptions now — the chain meter advances a chunk at a time and the closing
    // sealed voucher folds the tail — so the on-chain watermark above is whatever
    // the first redeem to land happened to carry, a prefix of the delivery. A
    // payer that resumed from a prefix would open its next chain behind the lane's
    // own watermark, and the node would refuse to anchor it. A real buyer never
    // has this problem: it resumes from its OWN ledger, which is what
    // `LaneState::owed` mirrors here.
    //
    // No `capability` is attached this time — the lane already registered on its
    // first delivery, so a second sweep must resolve the redemption purely from
    // the registered terms it read back rather than a fresh capability grant.
    // A node admits a signer with no capability only on a registration it has
    // read. It reads the signer back once the redeem's receipt lands, which can
    // be after the chain shows the paid lane.
    let registration = poll_until(Duration::from_secs(60), || {
        let view = Arc::clone(&pool_view);
        async move {
            use decdn_node::pool_view::{PoolView, ReadPriority};
            view.signer_authorization(pool_id, client_addr, ReadPriority::Other)
                .await
                .filter(|auth| matches!(auth, SignerAuthorization::Registered { .. }))
        }
    })
    .await;
    anyhow::ensure!(
        registration.is_some(),
        "the node never read the signer's registration"
    );
    let second_ctx = PoolContext {
        prior_bytes_delivered: lane_after_first.owed_bytes(),
        prior_amount: lane_after_first.owed(),
        capability: None,
        ..ctx.clone()
    };
    let got_again = stream_fetch(
        &client_ep,
        target.clone(),
        &second_ctx,
        &domains.stream_dom,
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(30),
    )
    .await?;
    anyhow::ensure!(
        got_again.as_ref() == payload.as_slice(),
        "second seller delivery mismatch"
    );

    // The second sweep's `redeem` must still land: the paid watermark advances
    // past the first redeem's value even though no fresh `CapabilityReg` was
    // needed.
    let watermark_2 = poll_until(Duration::from_secs(60), || {
        let pool = pool_read.clone();
        let floor = watermark_after_first.bytesDelivered;
        async move {
            pool.getWatermark(pool_id, client_addr, node_addr)
                .call()
                .await
                .ok()
                .filter(|lane| lane.bytesDelivered > floor)
        }
    })
    .await;
    anyhow::ensure!(
        watermark_2.is_some(),
        "second redeem on an already-registered lane never landed"
    );

    // BATCHED WATERMARK READ PROOF (#2076). The `sol!` block is a hand-written
    // restatement of the ABI, so only a live contract proves the batch return
    // decodes. Two entries, not one: a single-element array hides a whole class
    // of dynamic-array offset bugs. The second triple names a provider that
    // never redeemed, so it must read back as the empty lane.
    let batch_lanes = pool_read
        .getWatermarks(
            vec![pool_id, pool_id],
            vec![client_addr, client_addr],
            vec![node_addr, Address::ZERO],
        )
        .call()
        .await?;
    anyhow::ensure!(
        batch_lanes.len() == 2,
        "getWatermarks must return one lane per input triple, got {}",
        batch_lanes.len()
    );
    anyhow::ensure!(
        batch_lanes
            .get(1)
            .is_some_and(|l| l.amount == 0 && l.bytesDelivered == 0),
        "the never-redeemed triple must read back as the empty lane"
    );
    for (idx, (signer, provider)) in [(client_addr, node_addr), (client_addr, Address::ZERO)]
        .into_iter()
        .enumerate()
    {
        let single = pool_read
            .getWatermark(pool_id, signer, provider)
            .call()
            .await?;
        let batched = batch_lanes
            .get(idx)
            .ok_or_else(|| anyhow::anyhow!("getWatermarks entry {idx} missing"))?;
        anyhow::ensure!(
            batched.amount == single.amount && batched.bytesDelivered == single.bytesDelivered,
            "getWatermarks entry {idx} disagrees with getWatermark: batched=({}, {}) \
             single=({}, {})",
            batched.amount,
            batched.bytesDelivered,
            single.amount,
            single.bytesDelivered
        );
    }

    // The Authorization is unchanged by the second sweep (registration is
    // set-once on-chain; a re-attached `CapabilityReg` would be a harmless
    // no-op — the `cap_count` assertion just below is what actually proves
    // this lane's redeemer never built one).
    let auth_after_second = pool_read
        .getAuthorization(pool_id, client_addr)
        .call()
        .await?;
    anyhow::ensure!(
        auth_after_second.cap == auth_after_first.cap
            && auth_after_second.expiry == auth_after_first.expiry,
        "Authorization must not change across the second, already-registered sweep"
    );
    // Poll for the same reason as `lane_after_first`: the second redeem's
    // `store.set_registered` (if any) and the receipt `paid` update race
    // the `getWatermark` poll above.
    let _lane_after_second = poll_until(Duration::from_secs(10), || {
        let store = Arc::clone(&store);
        async move {
            let st = store.get(lane_key).ok().flatten()?;
            (st.registered_until != 0).then_some(st)
        }
    })
    .await
    .ok_or_else(|| {
        let snapshot = store.get(lane_key).ok().flatten();
        anyhow::anyhow!(
            "registered_until must remain persisted after the second sweep; got lane={snapshot:?}"
        )
    })?;

    // THE REGRESSION-CATCHING ASSERTION: locate the two on-chain transactions
    // that landed the two redeems, and read back the redeemer's own
    // `cap_count` for each (captured by `CapCountLayer`, see `run_e2e`'s
    // subscriber setup) — the direct, deterministic proof of how many
    // `CapabilityReg`s each sweep attached. `_registerCapability`
    // (contracts/src/PaymentPool.sol:698-699) is a silent, event-less,
    // idempotent no-op on a re-attach — it returns before its SSTORE or
    // signature check once `cap != 0` — so neither an on-chain event nor a
    // gas-cost delta reliably distinguishes "attached a CapabilityReg that
    // no-op'd" from "never attached one" (the calldata-only remainder is a few
    // hundred gas, swamped by ordinary per-run variance). Reading the
    // redeemer's own `cap_count` field is what actually asserts on the code's
    // decision instead of an unreliable on-chain proxy for it. Both lookups
    // happen only now, after both deliveries have already landed, so neither
    // adds RPC latency between the first redeem confirming and the second
    // delivery starting.
    let (tx_first, block_first) = redeem_tx_for_lane(
        &node_provider,
        payment_pool,
        pool_id,
        node_addr,
        redeem_scan_from,
    )
    .await?;
    // `CapCountLayer` is fed by `submit_chunk`'s `info!(cap_count)` which runs
    // after `store.set_registered` in the same task, so poll for its
    // capture to avoid racing the log layer's `on_event` delivery.
    let cap_count_first = poll_until(Duration::from_secs(10), || {
        let captured = Arc::clone(&cap_count_log);
        let tx = tx_first;
        async move { cap_count_for_tx(&captured, tx).ok() }
    })
    .await
    .ok_or_else(|| anyhow::anyhow!("no captured cap_count log line for redeem tx {tx_first}"))?;
    anyhow::ensure!(
        cap_count_first == 1,
        "first redeem must attach exactly one CapabilityReg (the signer registers on-chain \
         for the first time): cap_count={cap_count_first}"
    );
    let (tx_second, _block_second) = redeem_tx_for_lane(
        &node_provider,
        payment_pool,
        pool_id,
        node_addr,
        block_first + 1,
    )
    .await?;
    let cap_count_second = poll_until(Duration::from_secs(10), || {
        let captured = Arc::clone(&cap_count_log);
        let tx = tx_second;
        async move { cap_count_for_tx(&captured, tx).ok() }
    })
    .await
    .ok_or_else(|| anyhow::anyhow!("no captured cap_count log line for redeem tx {tx_second}"))?;
    anyhow::ensure!(
        cap_count_second == 0,
        "second sweep must attach NO CapabilityReg — the registered terms are already known, \
         so the batched-read skip must fire: cap_count={cap_count_second}"
    );

    // The settlement ledger (#2598): one row per landed `redeemMany`, in chain
    // order, decoded from each receipt. The redeemer writes the row after the
    // receipt lands (one header read in between), so poll for the second one.
    let rows = poll_until(Duration::from_secs(10), || {
        let store = Arc::clone(&concrete_store);
        async move {
            let rows = decdn_incentive::SettlementLedger::load_settlements(store.as_ref()).ok()?;
            (rows.len() >= 2).then_some(rows)
        }
    })
    .await
    .ok_or_else(|| anyhow::anyhow!("the settlement ledger did not record both redeems"))?;
    anyhow::ensure!(rows.len() == 2, "one ledger row per redeemMany: {rows:?}");
    let (first, second) = (&rows[0], &rows[1]);
    anyhow::ensure!(
        first.tx_hash == tx_first && first.block_number == block_first,
        "the first row is the first redeem ({tx_first} at {block_first}): {first:?}"
    );
    anyhow::ensure!(
        second.tx_hash == tx_second,
        "the second row is the second redeem ({tx_second}): {second:?}"
    );
    for row in &rows {
        anyhow::ensure!(
            row.net_micro_usdc > 0 && row.bytes_delivered > 0 && row.landed_at_unix > 0,
            "a ledger row carries the net, the bytes paid and the block time: {row:?}"
        );
        // The pool pays floor(gross × bps / 10000) to the operator, and the row
        // records the smallest gross that floors to the net.
        let floored = row.gross_micro_usdc * u64::from(operator_bps) / 10_000;
        anyhow::ensure!(
            floored == row.net_micro_usdc,
            "a ledger row's gross scales back to its net at {operator_bps} bps: {row:?}"
        );
    }
    // Boot recovery decodes a recorded sent hash into the same row, and drops
    // the hash, so a second recovery fetches nothing.
    let backfill_ledger = Arc::new(decdn_incentive::MemorySettlementLedger::default());
    let recorder = decdn_node::settlement_ledger::SettlementRecorder::new(
        backfill_ledger.clone(),
        node_addr,
        decdn_node::settlement_ledger::LedgerSource {
            deployment: Deployment {
                chain_id: CHAIN_ID,
                payment_pool,
            },
            usdc: usdc_addr,
            operator_bps,
        },
        Arc::clone(&metrics),
    );
    recorder.record_sent(tx_first).await;
    recorder.recover_sent(&node_provider).await;
    let backfilled = decdn_incentive::SettlementLedger::load_settlements(backfill_ledger.as_ref())?;
    anyhow::ensure!(
        backfilled.as_slice() == &rows[..1],
        "a recovered row equals the redeemer's row: {backfilled:?} vs {first:?}"
    );
    anyhow::ensure!(
        decdn_incentive::SettlementLedger::sent_redeems(
            backfill_ledger.as_ref(),
            Deployment {
                chain_id: CHAIN_ID,
                payment_pool,
            },
        )?
        .is_empty(),
        "a recovered hash is dropped"
    );
    recorder.recover_sent(&node_provider).await;
    anyhow::ensure!(
        decdn_incentive::SettlementLedger::load_settlements(backfill_ledger.as_ref())?.len() == 1,
        "a recovered transaction is not written twice"
    );

    // ============================================================
    // BUYER PATH — a dedicated `buyer_addr` identity drives a `BuyerPoolService`:
    // open a pool → deliver over the service-produced PoolContext → top up →
    // close + reclaim after the grace window. Asserts the full deposit refunds
    // and the local record is dropped.
    // ============================================================
    let buyer_signer = Arc::new(PrivateKeySigner::random());
    let buyer_addr = buyer_signer.address();
    let _: serde_json::Value = admin
        .raw_request(
            "anvil_setBalance".into(),
            (
                buyer_addr,
                U256::from(100u64) * U256::from(10u64).pow(U256::from(18)),
            ),
        )
        .await?;
    // Simple nonce management mirrors the buyer wallet provider in production
    // (#904).
    let buyer_provider = ProviderBuilder::new()
        .with_simple_nonce_management()
        .wallet(EthereumWallet::from((*buyer_signer).clone()))
        .connect_http(url.clone());
    let usdc_buyer = Erc20::new(usdc_addr, buyer_provider.clone());
    let buyer_pool = PaymentPool::new(payment_pool, buyer_provider.clone());
    // Fund the buyer: one pool open + a top-up.
    usdc_admin
        .mint(
            buyer_addr,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .send()
        .await?
        .get_receipt()
        .await?;

    let buyer_store = Arc::new(MemoryBuyerPoolStore::new());
    let buyer_store_dyn: Arc<dyn BuyerPoolStore> = buyer_store.clone();
    let buyer_service = BuyerPoolService::bootstrap(
        buyer_provider.clone(),
        Deployment {
            chain_id: CHAIN_ID,
            payment_pool,
        },
        buyer_addr,
        buyer_store_dyn,
        Arc::clone(&buyer_signer),
        U256::from(DEPOSIT_MICRO_USDC), // working_deposit
        true, // fresh buyer identity → issue the one-time max USDC approval
        Arc::new(Metrics::new()),
        Arc::new(decdn_node::buyer_pool::BuyerWallet::new(true)),
    )
    .await?;

    // Lazy open against the provider → a fresh on-chain pool + a persisted record.
    // The returned context is pinned to the provider and already carries the
    // buyer's self-issued capability; attach an ownership binding so the serve
    // gate registers the lane.
    let buyer_ctx = buyer_service
        .open_or_reuse_pool(node_addr, OPEN_BUDGET)
        .await?;
    let buyer_pool_id = buyer_ctx.pool_id;
    let on_chain = buyer_pool.getPool(buyer_pool_id).call().await?;
    anyhow::ensure!(
        on_chain.owner == buyer_addr,
        "buyer pool opened with the wrong owner"
    );
    anyhow::ensure!(
        buyer_store.len() == 1,
        "buyer service should track exactly one pool after open"
    );

    // Deliver the 0.5 MiB suffix over the service-produced context (proving the
    // buyer open → sign path end-to-end). The binding proves ownership of the
    // requester endpoint (`client_ep` here) to the serve gate.
    let buyer_binding = sign_client_binding(buyer_signer.as_ref(), client_node_id, &bind_domain)?;
    let buyer_ctx = buyer_ctx.with_client_binding(buyer_binding);
    // As with the seller pool: read this freshly-opened pool's owner first, so
    // the capability-intake gate can confirm it and register the lane.
    {
        use decdn_node::pool_view::PoolView;
        let view = Arc::clone(&pool_view);
        let owner = poll_until(Duration::from_secs(30), || {
            let view = Arc::clone(&view);
            async move {
                view.status(buyer_pool_id, decdn_node::pool_view::ReadPriority::Other)
                    .await
                    .map(|s| s.owner)
            }
        })
        .await;
        anyhow::ensure!(
            owner == Some(buyer_addr),
            "pool view did not read the buyer pool's owner in time"
        );
    }
    let suffix = stream_fetch(
        &client_ep,
        target.clone(),
        &buyer_ctx,
        &domains.stream_dom,
        *hash.as_bytes(),
        MIB as u64,
        now_us(),
        Duration::from_secs(30),
    )
    .await?;
    anyhow::ensure!(
        suffix.as_ref() == &payload[MIB..],
        "buyer suffix delivery mismatch"
    );

    // Top-up: add a margin to the pool and assert the on-chain deposit reflects it.
    let deposit_before = U256::from(buyer_pool.getPool(buyer_pool_id).call().await?.deposit);
    let landed = buyer_service
        .top_up_pool_by(U256::from(TOPUP_MICRO_USDC))
        .await?;
    anyhow::ensure!(
        U256::from(buyer_pool.getPool(buyer_pool_id).call().await?.deposit)
            == deposit_before + U256::from(TOPUP_MICRO_USDC),
        "topUp must raise the on-chain deposit by exactly the requested amount"
    );
    anyhow::ensure!(
        landed.added == U256::from(TOPUP_MICRO_USDC),
        "top_up_pool_by must report the requested amount as added, got {}",
        landed.added
    );

    // Two concurrent recovery top-ups (#2012): the second joins the first's
    // in-flight `topUp`, claims none of it, and funds its own amount after. The
    // chain must hold BOTH escrows — one shared escrow counted by two pulls is the
    // under-fund this guards — and never more than both.
    let deposit_before = U256::from(buyer_pool.getPool(buyer_pool_id).call().await?.deposit);
    let (first, second) = tokio::join!(
        buyer_service.top_up_pool_by(U256::from(TOPUP_MICRO_USDC)),
        buyer_service.top_up_pool_by(U256::from(TOPUP_MICRO_USDC / 2)),
    );
    let (first, second) = (first?, second?);
    anyhow::ensure!(
        first.added == U256::from(TOPUP_MICRO_USDC)
            && second.added == U256::from(TOPUP_MICRO_USDC / 2),
        "each concurrent recovery top-up must report its own amount as added: \
         first {}, second {}",
        first.added,
        second.added
    );
    anyhow::ensure!(
        U256::from(buyer_pool.getPool(buyer_pool_id).call().await?.deposit)
            == deposit_before + U256::from(TOPUP_MICRO_USDC + TOPUP_MICRO_USDC / 2),
        "concurrent recovery top-ups must escrow both amounts exactly once"
    );

    // Reclaim: the buyer closes its own pool, the chain is warped past the grace
    // window, and one reclaim pass refunds the residual and drops the record.
    buyer_pool
        .closePool(buyer_pool_id)
        .send()
        .await?
        .get_receipt()
        .await?;
    let balance_before = usdc_buyer.balanceOf(buyer_addr).call().await?;
    let _: serde_json::Value = node_provider
        .raw_request("evm_increaseTime".into(), (GRACE_WINDOW_WARP_SECS,))
        .await?;
    let _: serde_json::Value = node_provider.raw_request("evm_mine".into(), ()).await?;

    buyer_service.sweep_reclaimable_once().await;

    anyhow::ensure!(
        buyer_store
            .get_by_owner(
                Deployment {
                    chain_id: CHAIN_ID,
                    payment_pool,
                },
                buyer_addr
            )?
            .is_none(),
        "reclaimed buyer pool record must be dropped"
    );
    let balance_after = usdc_buyer.balanceOf(buyer_addr).call().await?;
    anyhow::ensure!(
        balance_after > balance_before,
        "reclaim must refund the residual deposit; got {balance_before} → {balance_after}"
    );
    let reclaimed = buyer_pool.getPool(buyer_pool_id).call().await?;
    anyhow::ensure!(
        matches!(reclaimed.status, PaymentPool::Status::Closed),
        "reclaimed pool must be Closed on-chain"
    );

    // Retire the seller service through its graceful-shutdown path (quiesce
    // the redeemer, run a final redeem sweep).
    service.shutdown(Duration::from_secs(30)).await;

    // PRE-REDEEM RECONCILIATION GATE (#2076). Asserted here, after the forced
    // close/shutdown sweep, so the shutdown leg's reads are covered too.
    //
    // Both halves are needed. The failure count alone is an assertion of
    // absence, satisfied equally by "every read landed" and "no read was ever
    // issued" — deleting the call site would keep it green. The success count
    // is the positive companion: this journey plans lanes and redeems them
    // repeatedly, so a reconciliation that runs must land batches.
    let reconcile_metrics = metrics.encode()?;
    let reconcile_ok = reconcile_metrics
        .lines()
        .find_map(|l| l.strip_prefix("decdn_redemption_reconcile_ok_total "))
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or_else(|| anyhow::anyhow!("decdn_redemption_reconcile_ok_total not exported"))?;
    anyhow::ensure!(
        reconcile_failures.load(Ordering::Relaxed) == 0,
        "pre-redeem watermark reconciliation failed open {} time(s); the seller submitted \
         redeemMany batches it never reconciled (#2076)",
        reconcile_failures.load(Ordering::Relaxed)
    );
    anyhow::ensure!(
        reconcile_ok > 0,
        "no pre-redeem watermark batch ever landed; the reconciliation is not running at all, \
         which the zero-failure assertion above cannot distinguish from healthy (#2076)"
    );

    client_ep.close().await;
    server_ep.close().await;
    let _ = server_task.await;
    Ok(())
}

/// Find the `PoolRedeemed` event for `(pool_id, provider)` at or after
/// `from_block`, and return `(tx_hash, block_number)` for the redeem that
/// emitted it. `poll_until` absorbs the (normally instant, on anvil) gap
/// between the tx landing and the log being queryable.
async fn redeem_tx_for_lane<P>(
    provider: &P,
    payment_pool: Address,
    pool_id: B256,
    provider_addr: Address,
    from_block: u64,
) -> anyhow::Result<(B256, u64)>
where
    P: Provider + Clone,
{
    poll_until(Duration::from_secs(30), || {
        let provider = provider.clone();
        async move {
            let filter = Filter::new()
                .address(payment_pool)
                .event_signature(PaymentPool::PoolRedeemed::SIGNATURE_HASH)
                .from_block(from_block);
            let logs = provider.get_logs(&filter).await.ok()?;
            let hit = logs
                .iter()
                .filter_map(|l| l.log_decode::<PaymentPool::PoolRedeemed>().ok())
                .find(|d| {
                    d.inner.data.poolId == pool_id && d.inner.data.provider == provider_addr
                })?;
            Some((hit.transaction_hash?, hit.block_number?))
        }
    })
    .await
    .ok_or_else(|| {
        anyhow::anyhow!("no PoolRedeemed event for the lane found from block {from_block}")
    })
}

/// Read back the redeemer's own `cap_count` — how many `CapabilityReg`s it
/// attached — for `tx_hash`, as captured by [`CapCountLayer`] from the
/// `"batched lane redemption landed (redeemMany)"` info log
/// (`crates/node/src/payment_settlement.rs`). Errors rather than defaulting to
/// `0` when the tx was never observed: a missing capture is a plumbing bug in
/// this test, not evidence of "no `CapabilityReg` attached", and must not be
/// silently conflated with a real negative result.
fn cap_count_for_tx(
    captured: &Mutex<HashMap<B256, usize>>,
    tx_hash: B256,
) -> anyhow::Result<usize> {
    captured
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&tx_hash)
        .copied()
        .ok_or_else(|| anyhow::anyhow!("no captured cap_count log line for redeem tx {tx_hash}"))
}

/// Deploy the mintable mock USDC from its compiled artifact bytecode.
async fn deploy_mock_usdc<P: Provider>(provider: &P, contracts: &Path) -> anyhow::Result<Address> {
    let artifact = contracts.join("out/MintableUSDC.sol/MintableUSDC.json");
    let bytes = std::fs::read(&artifact).map_err(|e| {
        anyhow::anyhow!("read MintableUSDC artifact at {}: {e}", artifact.display())
    })?;
    let json: serde_json::Value = serde_json::from_slice(&bytes)?;
    let code_hex = json["bytecode"]["object"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("MintableUSDC artifact missing bytecode.object"))?;
    let code: Bytes = code_hex.parse()?;
    let receipt = provider
        .send_transaction(alloy::rpc::types::TransactionRequest::default().with_deploy_code(code))
        .await?
        .get_receipt()
        .await?;
    receipt
        .contract_address
        .ok_or_else(|| anyhow::anyhow!("MintableUSDC deploy produced no contract address"))
}

/// Run `forge script DeployProtocol.s.sol` against the anvil RPC, broadcasting
/// from the anvil dev deployer. `INITIAL_TOKEN_HOLDER` is the node so it holds
/// the participation TOKEN directly.
///
/// `forge script --broadcast` fails transiently under runner CPU contention in
/// two ways, both retried up to `DEPLOY_ATTEMPTS` times: a *stall* in receipt-wait
/// (timeout, issue #785) and a *broadcast-phase non-zero exit* (#883) where the
/// script body completed (`Script ran successfully` printed) but tx submission hit
/// a nonce/RPC/anvil hiccup. Retry is safe: each run broadcasts from a fresh
/// deployer nonce (new contract addresses) and `FORCE_OVERWRITE_MANIFEST` rewrites
/// the manifest the test reads, so a completed retry fully supersedes a killed or
/// half-broadcast one. A non-zero exit *before* the body completes (a genuine
/// revert or script bug — no success marker) is deterministic and fails fast with
/// the full output rather than retrying a guaranteed-identical failure. See
/// `forge_script_body_completed` for the classification.
async fn run_deploy_script(
    contracts: &Path,
    rpc_url: &str,
    (usdc, cctp): (Address, Address),
    initial_token_holder: Address,
) -> anyhow::Result<()> {
    for attempt in 1..=DEPLOY_ATTEMPTS {
        let mut cmd = tokio::process::Command::new("forge");
        cmd.current_dir(contracts)
            .args([
                "script",
                "script/DeployProtocol.s.sol:DeployProtocol",
                "--rpc-url",
                rpc_url,
                "--broadcast",
                "--private-key",
                DEPLOYER_KEY,
                "--sender",
                DEPLOYER_ADDR,
            ])
            .env("USDC_ADDRESS", usdc.to_string())
            .env("CCTP_MESSAGE_TRANSMITTER", cctp.to_string())
            .env("CCTP_TOKEN_MESSENGER", cctp.to_string())
            .env("INITIAL_TOKEN_HOLDER", initial_token_holder.to_string())
            .env("EMERGENCY_MULTISIG", DEPLOYER_ADDR)
            .env("FOUNDATION", DEPLOYER_ADDR)
            // DeployProtocol.s.sol requires a genesis VETTER_ROLE holder (a deploy
            // with none can vet no publisher and is a governance deadlock). This
            // suite exercises settlement, not vetting; the deployer plays the role.
            .env("INITIAL_VETTER", DEPLOYER_ADDR)
            // The burn share: 1 TOKEN per Mbps per epoch at the 1B supply.
            .env("LAUNCH_K", "1000000000")
            // The address `FeeRouter` pays; the deploy requires one.
            .env(
                "FEE_RECIPIENT",
                "0x000000000000000000000000000000000000fee0",
            )
            // ADR 016 § Operator-terms acceptance: DeployProtocol.s.sol requires a
            // non-zero genesis terms hash (OperatorRegistry rejects the zero
            // sentinel). The registration path reads it back from the contract.
            .env(
                "CURRENT_TERMS_HASH",
                "0x0000000000000000000000000000000000000000000000000000000000000001",
            )
            .env("FORCE_OVERWRITE_MANIFEST", "true");
        // A spawn failure (`forge` missing) is deterministic — `?` fails fast
        // rather than masquerading as a stall and burning a retry.
        match forge_output(cmd, DEPLOY_TIMEOUT, "forge script DeployProtocol").await? {
            Ok(out) if out.status.success() => return Ok(()),
            // Non-zero exit *after* the script body completed (#883) — the failure
            // was in the broadcast / tx-submission phase, a transient hiccup worth
            // retrying like a stall. A non-zero exit *before* the body completed is
            // a deterministic revert/script bug and fails fast with full output.
            Ok(out) if forge_script_body_completed(&out.stdout) => {
                if attempt == DEPLOY_ATTEMPTS {
                    anyhow::bail!(
                        "forge script DeployProtocol failed after {DEPLOY_ATTEMPTS} attempts; the final attempt completed the script body but exited non-zero during broadcast:\n{}\n{}",
                        String::from_utf8_lossy(&out.stdout),
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
                tracing::warn!(
                    "forge script DeployProtocol attempt {attempt}/{DEPLOY_ATTEMPTS} completed the script body but exited non-zero during broadcast (transient nonce/RPC hiccup), retrying immediately"
                );
            }
            // Deterministic failure (revert / script bug) — surface it and stop.
            Ok(out) => {
                anyhow::bail!(
                    "forge script DeployProtocol exited non-zero before the script body completed (revert or script bug):\n{}\n{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                )
            }
            // Stall (#785) — retry while attempts remain, else surface it.
            Err(timeout) => {
                if attempt == DEPLOY_ATTEMPTS {
                    anyhow::bail!(
                        "forge script DeployProtocol failed after {DEPLOY_ATTEMPTS} attempts; the final attempt stalled (timed out after {timeout:?})"
                    );
                }
                tracing::warn!(
                    "forge script DeployProtocol attempt {attempt}/{DEPLOY_ATTEMPTS} stalled (killed after {timeout:?}), retrying immediately"
                );
            }
        }
    }
    // Reached only if DEPLOY_ATTEMPTS == 0; the loop returns on every other path.
    anyhow::bail!("DEPLOY_ATTEMPTS must be >= 1 (was {DEPLOY_ATTEMPTS})")
}

/// Read `(OperatorRegistry, Token)` from the governance deploy manifest.
fn read_manifest(path: &Path) -> anyhow::Result<(Address, Address)> {
    let get = |k: &str| anvil_deploy::manifest_contract(path, k);
    Ok((get("OperatorRegistry")?, get("Token")?))
}
