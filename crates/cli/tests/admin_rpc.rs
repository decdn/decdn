//! Integration tests for the loopback admin JSON-RPC surface (`appendix-binaries.md` § Admin surface).
//!
//! Spawns the admin server directly and verifies each RPC method round-
//! trips through real HTTP via jsonrpsee's generated client bindings.
//! Unit tests for individual response shapes live next to the server
//! impl in `admin.rs`; this file owns the wire-level checks and the
//! CLI-side error-classification paths.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod common;

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use decdn_cache::CacheEngine;
use decdn_cli::commands::node as commands;
use decdn_common::admin::{AdminRpcClient, DrainRequest};
use decdn_common::admin_token::{AdminToken, TOKEN_HEADER};
use decdn_common::cli::{HealthArgs, StatusArgs};
use decdn_incentive::buyer_pool::{BuyerPoolState, BuyerPoolStore};
use decdn_incentive::{LaneState, MemoryBuyerPoolStore, MemoryPoolStateStore, PoolStateStore};
use decdn_node::admin::pool_owners::PoolOwners;
use decdn_node::admin::{
    self, AdminState, DhtStatusHandles, DrainTrigger, LaneActivityClock, LaneStatusHandles,
};
use decdn_node::dht::routing::NodeId;
use decdn_node::dht::{
    ConfigParticipatingSet, ParticipatingSet, RecordStore, RecordStoreConfig, RepublishScheduler,
};
use decdn_node::metrics::Metrics;
use decdn_node::pool_view::{Lifecycle, PoolProjection, PoolStatus};
use decdn_protocol::{ContentHash, Coverage};
use jsonrpsee::RpcModule;
use jsonrpsee::core::ClientError;
use jsonrpsee::core::client::ClientT;
use jsonrpsee::rpc_params;
use jsonrpsee::server::{Server, ServerConfig};
use jsonrpsee_http_client::{HeaderMap, HttpClient, HttpClientBuilder};
use std::assert_matches;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// The token every admin server here asks for.
static TOKEN: LazyLock<AdminToken> = LazyLock::new(AdminToken::generate);

/// A client that sends [`TOKEN`] to the admin server at `url`.
fn admin_client(url: &str) -> anyhow::Result<HttpClient> {
    let mut headers = HeaderMap::new();
    headers.insert(TOKEN_HEADER, TOKEN.expose().parse()?);
    Ok(HttpClientBuilder::default()
        .set_headers(headers)
        .build(url)?)
}

/// A node's data directory that holds `token`, with the config that names it.
/// The CLI finds the token through the config.
fn node_dir(token: Option<&AdminToken>) -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf)> {
    let dir = tempfile::tempdir()?;
    if let Some(token) = token {
        token.write_to(dir.path())?;
    }
    let config = dir.path().join("node.toml");
    std::fs::write(
        &config,
        format!("[identity]\ndata_dir = '{}'\n", dir.path().display()),
    )?;
    Ok((dir, config))
}

/// Run `decdn node drain --wait` against the admin server at `url`. The binary
/// has a home of its own and no `DECDN_*` variable, so it finds the token
/// through `config` alone, whatever the shell that runs the test sets.
async fn decdn_drain(
    url: &str,
    config: &std::path::Path,
    wait_timeout_secs: u64,
    wait_poll_ms: u64,
) -> anyhow::Result<std::process::Output> {
    let home = tempfile::tempdir()?;
    let mut cmd = common::decdn_command(home.path());
    cmd.args(["node", "drain", "--wait", "--admin-url", url])
        .arg("--config")
        .arg(config)
        .args(["--wait-timeout-secs", &wait_timeout_secs.to_string()])
        .args(["--wait-poll-ms", &wait_poll_ms.to_string()]);
    tokio::task::spawn_blocking(move || {
        let out = cmd.output();
        drop(home);
        Ok(out?)
    })
    .await?
}

/// An error with what the command printed, unless it succeeded.
fn succeeded(out: &std::process::Output) -> anyhow::Result<()> {
    let stderr = String::from_utf8_lossy(&out.stderr);
    anyhow::ensure!(out.status.success(), "{stderr}");
    Ok(())
}

async fn bind_loopback() -> anyhow::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

/// Build a throwaway cache engine for tests that don't exercise cache
/// behavior — `AdminState::new` requires one and most of these tests only
/// check other RPC methods. The returned `TempDir` must outlive the
/// engine; callers bind it with `_tmp` to keep RAII in scope.
async fn test_cache() -> anyhow::Result<(CacheEngine, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let cache = CacheEngine::open(tmp.path(), Vec::new(), 1).await?;
    Ok((cache, tmp))
}

/// Build `DhtStatusHandles` seeded with two peers in distinct buckets
/// (0 and 255), two participants, one provider record, one scheduled republish,
/// and a fixed refresh clock — enough for an end-to-end `admin_v1_status`
/// round-trip over real HTTP. Mirrors the unit-level seed in `admin.rs`.
fn seeded_dht_handles() -> DhtStatusHandles {
    let mut table = decdn_node::dht::RoutingTable::new(NodeId::from_bytes([0u8; 32]));
    let mut high = [0u8; 32];
    high[0] = 0x80; // bucket 255
    let mut low = [0u8; 32];
    low[31] = 0x01; // bucket 0
    table.insert(NodeId::from_bytes(high));
    table.insert(NodeId::from_bytes(low));

    let mut participants = std::collections::HashSet::new();
    participants.insert(NodeId::from_bytes([1u8; 32]));
    participants.insert(NodeId::from_bytes([2u8; 32]));
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participants));

    let mut store = RecordStore::new(RecordStoreConfig::default());
    store.insert_at(
        NodeId::from_bytes([5u8; 32]),
        ContentHash::from_bytes([7u8; 32]),
        Coverage::full(1),
        decdn_node::dht::AttestedBy {
            attestation: decdn_protocol::OriginAttestation {
                namespace_id: [1; 32],
                timestamp_us: 1,
                ttl_sec: decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
                sig: vec![0; decdn_protocol::message::OPERATOR_SIG_LEN],
            },
            signer: alloy::primitives::Address::ZERO,
        },
        1_000,
        |_, _| true,
    );

    let republish = Arc::new(RepublishScheduler::new());
    republish.schedule_steady(ContentHash::from_bytes([9u8; 32]));

    DhtStatusHandles {
        routing: Arc::new(std::sync::Mutex::new(table)),
        participating_set,
        record_store: Arc::new(std::sync::Mutex::new(store)),
        republish,
        refresh_clock: Arc::new(std::sync::atomic::AtomicU64::new(1_700_000_000_000_000)),
        refresh_interval: std::time::Duration::from_hours(1),
    }
}

/// Spawn an admin server with the given state, returning its URL and a
/// `(stop_tx, join)` pair. The join handle must be awaited after
/// sending on `stop_tx` so the test doesn't leak a background task.
async fn spawn_admin(
    state: AdminState,
) -> anyhow::Result<(String, oneshot::Sender<()>, tokio::task::JoinHandle<()>)> {
    let (listener, addr) = bind_loopback().await?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        admin::serve(listener, state, TOKEN.clone(), stop_rx)
            .await
            .ok();
    });
    Ok((format!("http://{addr}"), stop_tx, join))
}

#[tokio::test]
async fn health_returns_hex_node_id_and_uptime() -> anyhow::Result<()> {
    let id = [0xABu8; 32];
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        id,
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.health().await?;
    assert_eq!(resp.node_id, "ab".repeat(32));
    // `uptime_s` is whole-seconds-since-`started_at`; on a fast test
    // host this is almost always 0. Just assert the type-correct
    // round-trip — `health` returning at all proves the wire format.
    assert!(
        resp.uptime_s < 60,
        "uptime_s suspiciously large: {}",
        resp.uptime_s
    );

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// JSON-RPC `-32601 Method not found` is the equivalent of the old
/// HTTP `404` for an unknown route. Confirm the server returns it for
/// a method name outside the `admin_v1_` namespace.
#[tokio::test]
async fn unknown_method_returns_method_not_found() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let result: Result<serde_json::Value, ClientError> =
        client.request("admin_v1_nonexistent", rpc_params![]).await;
    match result {
        Err(ClientError::Call(obj)) => {
            // JSON-RPC 2.0 method-not-found code.
            assert_eq!(obj.code(), -32601, "code was {}: {:?}", obj.code(), obj);
        }
        other => panic!("expected Call(-32601), got: {other:?}"),
    }

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `admin_v1_lanes` round-trips through real HTTP via jsonrpsee's
/// generated client (issue #749): a store seeded with two lanes
/// surfaces both, ordered by descending outstanding (no activity
/// recorded), with the configured threshold echoed and eligibility
/// computed against it.
#[tokio::test]
async fn lanes_round_trips_seeded_store() -> anyhow::Result<()> {
    use alloy::primitives::{Address, B256, U256};

    // A lane is keyed by `(pool_id, signer, provider)`; the admin surface
    // reports the pool id as the lane id, the lane signer as the voucher
    // signer, and the pool owner (read from the node's pool view) as the
    // counterparty. A `decdn get` lane signs with a derived key, so the owner
    // here is distinct from either signer.
    let pool_id = |pool_byte: u8| -> B256 {
        let mut id = [0u8; 32];
        id[31] = pool_byte;
        id.into()
    };
    let mk = |pool_byte: u8, signer_byte: u8, last_amount: u64| -> LaneState {
        let id = pool_id(pool_byte);
        let mut signer = [0u8; 20];
        signer[19] = signer_byte;
        let provider = Address::repeat_byte(0xEE);
        LaneState::hydrate(
            id,
            Address::from(signer),
            provider,
            U256::from(1_000_000_000u64), // cap — irrelevant to the snapshot
            u64::MAX,                     // expiry — irrelevant to the snapshot
            U256::from(last_amount),
            Some([0u8; 65]), // signature — `owed()` is 0 on a lane holding none
            decdn_incentive::LaneChain::NONE,
        )
    };

    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&mk(1, 0xAA, 2_000_000))?;
    store.record(&mk(2, 0xBB, 100_000))?;

    // The node holds a read of pool 1. Pool 2 is not in its pool view, and
    // this state wires no chain source to read it from, so its owner is
    // unknown.
    let owner = Address::repeat_byte(0x0F);
    let pool_view = PoolProjection::new();
    pool_view.record_read(
        pool_id(1),
        PoolStatus {
            owner,
            remaining: U256::from(10_000_000u64),
            lifecycle: Lifecycle::Open,
        },
    );

    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    )
    .with_lanes(LaneStatusHandles {
        pools: vec![decdn_node::admin::AdminPool {
            deployment: decdn_incentive::Deployment {
                chain_id: 31_337,
                payment_pool: Address::repeat_byte(0x34),
            },
            store: store as Arc<dyn PoolStateStore>,
            owners: PoolOwners::new(pool_view, None),
        }],
        lane_activity: LaneActivityClock::empty(),
        redeem_threshold_micro_usdc: 1_000_000,
    });
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.lanes().await?;
    assert_eq!(resp.redeem_threshold_micro_usdc, 1_000_000);
    assert_eq!(resp.lanes.len(), 2);
    // No activity → ordered by descending outstanding.
    let first = resp
        .lanes
        .first()
        .ok_or_else(|| anyhow::anyhow!("missing first lane"))?;
    assert_eq!(first.outstanding_micro_usdc, 2_000_000);
    assert!(first.settlement_eligible, "2 USDC >= 1 USDC threshold");
    assert!(first.pool_id.starts_with("0x"));
    assert_eq!(
        first.counterparty,
        Some(owner.to_string()),
        "the counterparty is the pool owner, not the signer"
    );
    assert_eq!(
        first.voucher_signer,
        Address::with_last_byte(0xAA).to_string()
    );
    assert_eq!(first.seconds_since_last_voucher, None);
    let second = resp
        .lanes
        .get(1)
        .ok_or_else(|| anyhow::anyhow!("missing second lane"))?;
    assert_eq!(second.outstanding_micro_usdc, 100_000);
    assert!(!second.settlement_eligible, "0.1 USDC < 1 USDC threshold");
    assert_eq!(
        second.counterparty, None,
        "an unseen pool's owner is unknown, never the signer"
    );

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `admin_v1_lanes` on a node with no lane handles wired returns
/// an empty list and a zero threshold over the wire — exercising the
/// `with_lanes`-absent path end-to-end.
#[tokio::test]
async fn lanes_without_handles_returns_empty_over_http() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.lanes().await?;
    assert!(resp.lanes.is_empty());
    assert_eq!(resp.redeem_threshold_micro_usdc, 0);

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `admin_v1_pools` round-trips through real HTTP (#2078): a seeded buyer
/// store surfaces every pool, sorted by id, with its deposit intact.
#[tokio::test]
async fn pools_round_trips_seeded_store() -> anyhow::Result<()> {
    use alloy::primitives::{Address, B256, U256};

    let store = Arc::new(MemoryBuyerPoolStore::new());
    let deployment = decdn_incentive::Deployment {
        chain_id: 421_614,
        payment_pool: Address::repeat_byte(0x9c),
    };
    // Two owners, so both rows survive the store's owner index.
    store.record(&BuyerPoolState::new(
        B256::repeat_byte(0xbb),
        deployment,
        Address::repeat_byte(0x22),
        Address::repeat_byte(0xcd),
        U256::from(9_000_000u64),
    ))?;
    store.record(&BuyerPoolState::new(
        B256::repeat_byte(0xaa),
        deployment,
        Address::repeat_byte(0x11),
        Address::repeat_byte(0xcd),
        U256::from(10_000_000u64),
    ))?;

    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    )
    .with_buyer_pools(store as Arc<dyn BuyerPoolStore>);
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.pools().await?;
    assert_eq!(resp.pools.len(), 2);
    assert!(resp.skipped.is_empty());
    let first = resp
        .pools
        .first()
        .ok_or_else(|| anyhow::anyhow!("missing first pool"))?;
    assert_eq!(first.pool_id, format!("{:#x}", B256::repeat_byte(0xaa)));
    assert_eq!(first.deposit_micro_usdc, 10_000_000);
    assert_eq!(first.chain_id, deployment.chain_id);
    assert!(first.owner.starts_with("0x"));

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `admin_v1_pools` on a node with no buyer leg wired is an error over the
/// wire, not an empty list. A node that never pays for pulls and a node that
/// owns no pools demand opposite responses from an operator chasing a
/// stranded deposit, and the CLI must be able to tell them apart (#2078).
#[tokio::test]
async fn pools_without_buyer_leg_is_an_error_over_http() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let err = client
        .pools()
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected an unavailable error"))?
        .to_string();
    assert!(
        err.contains("no buyer payment-pool store is attached"),
        "error should name the missing store, not blame config, got: {err}"
    );

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// The CLI's connection-refused branch is the single most operator-
/// visible error path (mistyped `--admin-url`, node not running). Bind
/// a loopback socket, drop it, and call `commands::health` against its
/// address: the kernel will return `ECONNREFUSED` and the CLI should
/// surface that with the "is the node running?" hint. Every admin
/// subcommand builds its client and classifies its errors the same way.
#[tokio::test]
async fn cli_health_surfaces_connection_refused() -> anyhow::Result<()> {
    let (listener, addr) = bind_loopback().await?;
    drop(listener);

    let args = HealthArgs {
        admin_url: Some(format!("http://{addr}")),
        config: None,
        json: false,
        timeout_ms: 2_000,
    };
    let err = commands::health(&args, None)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected connection-refused error"))?
        .to_string();
    assert!(
        err.contains("refused"),
        "error should mention 'refused', got: {err}"
    );
    Ok(())
}

#[tokio::test]
async fn cli_health_rejects_zero_timeout() -> anyhow::Result<()> {
    let args = HealthArgs {
        admin_url: Some("http://127.0.0.1:1".to_string()),
        config: None,
        json: false,
        timeout_ms: 0,
    };
    let err = commands::health(&args, None)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected zero-timeout error"))?
        .to_string();
    assert!(
        err.contains("--timeout-ms"),
        "error should mention the flag, got: {err}"
    );
    Ok(())
}

/// `admin_v1_drain` over a live server fires the trigger and returns
/// `initiated: true`. The trigger itself wakes up the `wait()` call on the
/// other end — here we check just the wire-level response because wiring
/// the trigger into a real runtime is the runtime's integration test
/// territory (that would require starting `run()` in a background task,
/// which is test-infrastructure cost). The unit tests in `admin.rs`
/// prove the trigger fires; this test proves the RPC path reaches it.
#[tokio::test]
async fn admin_v1_drain_returns_initiated_true() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let drain_trigger = Arc::new(DrainTrigger::new());
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::clone(&drain_trigger),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.drain(DrainRequest { wait_admin: false }).await?;
    assert!(resp.initiated, "expected initiated=true");
    assert!(
        !resp.wait_admin_honored,
        "wait_admin=false must report wait_admin_honored=false"
    );
    // wait_admin=false keeps the SIGTERM-equivalent ordering.
    assert!(
        !drain_trigger.wait_admin(),
        "wait_admin=false must not flip wait_admin on"
    );

    // The RPC handler should have fired the trigger.
    let waited =
        tokio::time::timeout(std::time::Duration::from_millis(100), drain_trigger.wait()).await;
    assert!(waited.is_ok(), "drain RPC did not fire the DrainTrigger");

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `admin_v1_drain` takes a required `DrainRequest`: a call with no
/// `params` (`curl`, a Python script) is refused with JSON-RPC
/// `-32602 Invalid params` and must NOT fire the drain. We bypass the
/// generated client (which always sends the request) and call the raw
/// `request` method with `rpc_params![]` to reproduce the
/// parameter-less wire shape.
#[tokio::test]
async fn admin_v1_drain_without_params_is_rejected() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let drain_trigger = Arc::new(DrainTrigger::new());
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::clone(&drain_trigger),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let res: Result<decdn_common::admin::DrainResponse, _> =
        client.request("admin_v1_drain", rpc_params![]).await;
    let err = res
        .err()
        .ok_or_else(|| anyhow::anyhow!("a no-params drain must be refused"))?;
    assert_matches!(
        &err,
        ClientError::Call(obj) if obj.code() == -32602,
        "expected -32602 Invalid params, got {err:?}"
    );
    let waited =
        tokio::time::timeout(std::time::Duration::from_millis(100), drain_trigger.wait()).await;
    assert!(waited.is_err(), "a refused drain must not fire the trigger");

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `decdn node drain --wait` succeeds when `in_flight_streams` is
/// already 0 — the server's gauge starts at 0 and the polling loop
/// returns on the first `health()` tick.
#[tokio::test]
async fn cli_drain_wait_returns_immediately_when_idle() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let drain_trigger = Arc::new(DrainTrigger::new());
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::clone(&drain_trigger),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let (_dir, config) = node_dir(Some(&TOKEN))?;
    succeeded(&decdn_drain(&url, &config, 10, 50).await?)?;

    // Server-side: drain RPC fired with wait_admin=true.
    assert!(
        drain_trigger.wait_admin(),
        "wait flag should be set on the server's trigger"
    );

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `decdn node drain --wait` fails fast (no polling) when the server
/// responds with `wait_admin_honored: false` — an earlier drain without
/// `wait_admin` won the first-writer-wins trigger, or a regression where
/// the runtime ordering wasn't reapplied. Without this guard, the imminent
/// ECONNREFUSED from the early admin tear-down would be misread as drain
/// completion while in-flight streams keep running — exactly the
/// false-success the reviewer flagged.
///
/// The simulated server is a minimal jsonrpsee `RpcModule` that hand-
/// rolls an `admin_v1_drain` returning `wait_admin_honored: false`. No
/// `admin_v1_health` is registered — the CLI must reject before ever
/// polling, so the absence proves the guard fired.
#[tokio::test]
async fn cli_drain_wait_refuses_unhonored_server() -> anyhow::Result<()> {
    let (listener, addr) = bind_loopback().await?;
    let std_listener = listener.into_std()?;
    let config = ServerConfig::builder().http_only().build();
    let server = Server::builder()
        .set_config(config)
        .build_from_tcp(std_listener)
        .map_err(|e| anyhow::anyhow!("build fake admin: {e}"))?;
    let mut module = RpcModule::new(());
    module.register_async_method("admin_v1_drain", |_params, _ctx, _ext| async move {
        // Server reports it will not keep admin alive through the drain,
        // triggering the CLI's safety guard.
        Ok::<_, jsonrpsee::types::ErrorObjectOwned>(serde_json::json!({
            "initiated": true,
            "wait_admin_honored": false,
        }))
    })?;
    let handle = server.start(module);

    let url = format!("http://{addr}");
    let (_dir, config) = node_dir(None)?;
    let out = decdn_drain(&url, &config, 30, 250).await?;
    assert!(!out.status.success(), "the drain fails");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("wait_admin_honored=false"),
        "error should mention wait_admin_honored=false, got: {err}"
    );

    handle.stop().ok();
    handle.stopped().await;
    Ok(())
}

/// `decdn node drain --wait` against a server that *does* honor
/// `wait_admin` but then closes admin mid-poll (the real
/// late-stop success terminal): the polling client's `health()`
/// call returns `ECONNREFUSED`, which the CLI treats as drain
/// completion. Without this test the ECONNREFUSED branch of the
/// polling loop is uncovered — a regression in
/// `is_admin_closed_transport_error`'s source-chain walk or in the
/// match-arm ordering would silently turn drain success into `Err`.
#[tokio::test]
async fn cli_drain_wait_treats_econnrefused_as_complete() -> anyhow::Result<()> {
    // Build a fake server that:
    //   1. Answers admin_v1_drain with wait_admin_honored=true.
    //   2. Stops the server as soon as the first admin_v1_health
    //      call lands, so the polling loop's *next* tick gets
    //      ECONNREFUSED — exactly the late-stop sequence the
    //      runtime executes in production.
    use std::sync::OnceLock;

    let (listener, addr) = bind_loopback().await?;
    let std_listener = listener.into_std()?;
    let config = ServerConfig::builder().http_only().build();
    let server = Server::builder()
        .set_config(config)
        .build_from_tcp(std_listener)
        .map_err(|e| anyhow::anyhow!("build fake admin: {e}"))?;
    let mut module = RpcModule::new(());
    module.register_async_method("admin_v1_drain", |_p, _c, _e| async move {
        Ok::<_, jsonrpsee::types::ErrorObjectOwned>(serde_json::json!({
            "initiated": true,
            "wait_admin_honored": true,
        }))
    })?;
    // Set lazily: `Server::start()` is called *after* the module is
    // built, so the closure can't capture the handle directly.
    let handle_holder: Arc<OnceLock<jsonrpsee::server::ServerHandle>> = Arc::new(OnceLock::new());
    let handle_for_health = Arc::clone(&handle_holder);
    let stop_guard: Arc<OnceLock<()>> = Arc::new(OnceLock::new());
    module.register_async_method("admin_v1_health", move |_p, _c, _e| {
        let h = Arc::clone(&handle_for_health);
        let g = Arc::clone(&stop_guard);
        async move {
            // First health() call schedules a stop; subsequent
            // calls (if any race in before the stop lands) no-op
            // via the OnceLock guard.
            if g.set(()).is_ok()
                && let Some(handle) = h.get().cloned()
            {
                tokio::spawn(async move {
                    // Brief sleep so *this* poll's response is fully
                    // serialized before the listener closes — the
                    // CLI must observe `in_flight_streams=1` first,
                    // then the *next* poll hits ECONNREFUSED.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    handle.stop().ok();
                });
            }
            Ok::<_, jsonrpsee::types::ErrorObjectOwned>(serde_json::json!({
                "node_id": "00".repeat(32),
                "uptime_s": 1,
                "in_flight_streams": 1,
                // `binding` and `registry_active` carry no `serde(default)`
                // (pre-mainnet, so no compatibility shims — see CLAUDE.md),
                // which makes this stub a real check that the DTO and its
                // producers stay in step.
                "binding": "unknown",
                "bound_node_id": null,
                // A node being drained is one that was serving, so it was in
                // the on-chain registry (#1030). The drain path does not read
                // this field; it is here because the DTO requires it.
                "registry_active": true,
            }))
        }
    })?;
    let handle = server.start(module);
    let _ = handle_holder.set(handle.clone());

    let url = format!("http://{addr}");
    let (_dir, config) = node_dir(None)?;
    // 25ms poll < 50ms server-side stop delay: the first poll
    // completes, the server then closes during the next sleep,
    // and the second poll fires ECONNREFUSED.
    succeeded(&decdn_drain(&url, &config, 10, 25).await?)?;

    handle.stopped().await;
    Ok(())
}

/// `decdn node drain --wait` exits non-zero with a `drain_timeout=true`
/// diagnostic on stderr when the in-flight count stays above zero past
/// the wait budget. Simulates the stuck-stream case by holding a
/// dispatch work slot for the duration of the test.
#[tokio::test]
async fn cli_drain_wait_times_out_on_stuck_stream() -> anyhow::Result<()> {
    use decdn_common::config::ResolvedSecurity;

    let (cache, _tmp) = test_cache().await?;
    let drain_trigger = Arc::new(DrainTrigger::new());
    let metrics = Arc::new(Metrics::new());
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::clone(&drain_trigger),
        Arc::clone(&metrics),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    // Hold one permit for the lifetime of the test — the limiter shares
    // the same metrics handle, so `dispatch_in_flight` reads 1 from the
    // CLI's `health()` polls.
    let limiter = decdn_node::dispatch::ConnectionLimiter::new(
        &ResolvedSecurity {
            max_concurrent_handlers: u32::MAX,
            ..Default::default()
        },
        Arc::clone(&metrics),
    );
    let _held = limiter
        .acquire_for_test(Some(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST)))
        .ok()
        .ok_or_else(|| anyhow::anyhow!("permit acquire"))?;

    let (_dir, config) = node_dir(Some(&TOKEN))?;
    // Sub-second wait budget so the test completes promptly.
    let out = decdn_drain(&url, &config, 1, 50).await?;
    assert!(!out.status.success(), "the drain fails");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("timed out"),
        "error should mention timeout, got: {err}"
    );
    assert!(
        err.contains("1 stream(s) still in flight") || err.contains("1 stream(s)"),
        "error should mention 1 in-flight, got: {err}"
    );

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

#[tokio::test]
async fn admin_shutdown_closes_listener() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    // Baseline: server is up.
    let client = admin_client(&url)?;
    client.health().await?;

    let _ = stop_tx.send(());
    join.await?;

    // After shutdown the port should refuse new connections fairly
    // quickly. A fresh client is needed because jsonrpsee's HttpClient
    // uses a connection pool that might otherwise retry silently.
    // Bound the wait so a stuck test fails instead of hanging.
    let client2 = admin_client(&url)?;
    let res = tokio::time::timeout(std::time::Duration::from_secs(2), client2.health()).await;
    match res {
        Ok(Ok(_)) => panic!("admin server still responding after shutdown"),
        // Either a jsonrpsee error or the outer timeout are acceptable
        // — both mean "no longer serving".
        Ok(Err(_)) | Err(_) => Ok(()),
    }
}

/// `admin_v1_status` round-trips through real HTTP: the seeded DHT health
/// (routing fills, participant count, record-store utilization, republish
/// depth, last-refresh timestamp) must survive serde + the generated
/// client bindings unchanged (issue #741).
#[tokio::test]
async fn status_round_trips_dht_health() -> anyhow::Result<()> {
    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0xABu8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    )
    .with_dht(seeded_dht_handles())
    .with_operator_address(
        "0x52908400098527886e0f7030069857d2e4169ee7"
            .parse()
            .expect("valid address"),
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client.status().await?;

    assert_eq!(resp.node_id, "ab".repeat(32));
    // The operator address survives the round-trip as an EIP-55 checksum.
    assert_eq!(
        resp.operator_address.as_deref(),
        Some("0x52908400098527886E0F7030069857D2E4169EE7")
    );
    assert_eq!(resp.routing.total_peers, 2);
    assert_eq!(resp.routing.non_empty_buckets, 2);
    let indices: Vec<u16> = resp.routing.buckets.iter().map(|b| b.index).collect();
    assert_eq!(indices, vec![0, 255]);
    assert_eq!(resp.routing.bucket_capacity, 20);
    assert_eq!(resp.routing.refresh_interval_s, 3_600);
    assert_eq!(resp.routing.last_refresh_us, Some(1_700_000_000_000_000));
    assert_eq!(resp.known_participants, 2);
    assert_eq!(resp.record_store.records, 1);
    assert_eq!(resp.record_store.capacity, 1_000_000);
    assert_eq!(resp.republish.scheduled_records, 1);

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// `decdn node status` against a dead port surfaces the friendly
/// connection-refused message (not a panic), mirroring the peers path.
#[tokio::test]
async fn cli_status_surfaces_connection_refused() -> anyhow::Result<()> {
    let (listener, addr) = bind_loopback().await?;
    drop(listener);

    let args = StatusArgs {
        admin_url: Some(format!("http://{addr}")),
        config: None,
        json: false,
        timeout_ms: 2_000,
    };
    let err = commands::status(&args, None)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected connection-refused error"))?
        .to_string();
    assert!(
        err.contains("refused"),
        "error should mention 'refused', got: {err}"
    );
    Ok(())
}

/// `decdn node status --timeout-ms 0` is rejected before the client is
/// built, same guard as the other admin subcommands.
#[tokio::test]
async fn cli_status_rejects_zero_timeout() -> anyhow::Result<()> {
    let args = StatusArgs {
        admin_url: Some("http://127.0.0.1:1".to_string()),
        config: None,
        json: false,
        timeout_ms: 0,
    };
    let err = commands::status(&args, None)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected zero-timeout error"))?
        .to_string();
    assert!(
        err.contains("--timeout-ms"),
        "error should mention the flag, got: {err}"
    );
    Ok(())
}

/// `admin_v1_earnings` round-trips a seeded ledger and lane store: the
/// three standard periods plus the requested `since`, the last settlement by
/// chain order, and the pending total as `owed − paid` over the lanes.
#[tokio::test]
async fn earnings_round_trips_seeded_ledger() -> anyhow::Result<()> {
    use alloy::primitives::{Address, B256, U256};
    use decdn_common::admin::EarningsRequest;
    use decdn_incentive::{MemorySettlementLedger, SettlementLedger, SettlementRecord};
    use decdn_node::admin::EarningsHandles;
    use decdn_node::payment_settlement::RedeemSchedule;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let ledger = Arc::new(MemorySettlementLedger::default());
    let row = |block: u64, landed_at: u64, net: u64| SettlementRecord {
        deployment: decdn_incentive::Deployment {
            chain_id: 31_337,
            payment_pool: Address::repeat_byte(0x9c),
        },
        block_number: block,
        log_index: 0,
        tx_hash: B256::repeat_byte(u8::try_from(block).unwrap_or(0)),
        landed_at_unix: landed_at,
        gross_micro_usdc: net * 10 / 6,
        net_micro_usdc: net,
        operator: Address::repeat_byte(0xEE),
    };
    ledger.record_settlement(&row(10, now - 40 * 86_400, 100))?;
    ledger.record_settlement(&row(20, now - 3 * 86_400, 200))?;
    ledger.record_settlement(&row(30, now - 60, 400))?;

    let mut lane = LaneState::hydrate(
        B256::repeat_byte(0x01),
        Address::repeat_byte(0xAA),
        Address::repeat_byte(0xEE),
        U256::from(1_000_000_000u64),
        u64::MAX,
        U256::from(900_000u64),
        Some([0u8; 65]),
        decdn_incentive::LaneChain::NONE,
    );
    lane.paid_cumulative = U256::from(300_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&lane)?;

    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    )
    .with_operator_address(Address::repeat_byte(0xEE))
    .with_earnings(EarningsHandles {
        ledger: ledger as Arc<dyn SettlementLedger>,
        pool_stores: vec![store as Arc<dyn PoolStateStore>],
        schedules: vec![RedeemSchedule::default()],
        ledger_started_at_unix: now - 50 * 86_400,
        pools: Vec::new(),
    });
    let (url, stop_tx, join) = spawn_admin(state).await?;

    let client = admin_client(&url)?;
    let resp = client
        .earnings(EarningsRequest {
            since_unix: Some(now - 10 * 86_400),
        })
        .await?;
    assert_eq!(
        resp.operator_address.as_deref(),
        Some(Address::repeat_byte(0xEE).to_string().as_str())
    );
    assert_eq!(resp.covered_from_unix, now - 50 * 86_400);
    let summary = |p: &decdn_common::admin::EarningsPeriod| (p.net_micro_usdc, p.settlements);
    assert_eq!(summary(&resp.last_24h), (400, 1));
    assert_eq!(summary(&resp.last_7d), (600, 2));
    assert_eq!(summary(&resp.since_ledger_start), (700, 3));
    assert_eq!(resp.since.as_ref().map(summary), Some((600, 2)));
    let last = resp.last_settlement.expect("last settlement");
    assert_eq!((last.block_number, last.net_micro_usdc), (30, 400));
    let pending = resp.pending.expect("daemon mode reports pending");
    assert_eq!((pending.micro_usdc, pending.lanes), (600_000, 1));
    assert_eq!(
        (pending.stranded_micro_usdc, pending.stranded_lanes),
        (0, 0),
        "the lane names the operator and its capability has no expiry"
    );
    assert_eq!(
        pending.next_sweep_at_unix, None,
        "no redeemer published a schedule"
    );
    assert_eq!(pending.last_sweep_at_unix, None);

    stop_tx.send(()).ok();
    join.await?;
    Ok(())
}

/// A hand-built `AdminState` with no ledger answers the dedicated code, not
/// an empty ledger: "this node cannot say" and "this node earned nothing"
/// call for different operator responses.
#[tokio::test]
async fn earnings_unavailable_without_handles() -> anyhow::Result<()> {
    use decdn_common::admin::{EARNINGS_UNAVAILABLE_CODE, EarningsRequest};

    let (cache, _tmp) = test_cache().await?;
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(Metrics::new()),
        None,
    );
    let (url, stop_tx, join) = spawn_admin(state).await?;
    let client = admin_client(&url)?;
    let err = client
        .earnings(EarningsRequest::default())
        .await
        .expect_err("no ledger attached");
    assert_matches!(err, ClientError::Call(ref obj) if obj.code() == EARNINGS_UNAVAILABLE_CODE);
    stop_tx.send(()).ok();
    join.await?;
    Ok(())
}

/// An admin server on a fresh loopback port, for the request-filter checks,
/// with the trigger its drain method fires.
async fn spawn_plain_admin() -> anyhow::Result<(
    SocketAddr,
    Arc<DrainTrigger>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
)> {
    let (cache, tmp) = test_cache().await?;
    let drain_trigger = Arc::new(DrainTrigger::new());
    let state = AdminState::new(
        [0u8; 32],
        Instant::now(),
        cache,
        None,
        Arc::clone(&drain_trigger),
        Arc::new(Metrics::new()),
        None,
    );
    let (listener, addr) = bind_loopback().await?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        admin::serve(listener, state, TOKEN.clone(), stop_rx)
            .await
            .ok();
    });
    Ok((addr, drain_trigger, stop_tx, join, tmp))
}

/// POST `body` to the admin server at `addr` with the extra `headers`, and
/// return the status and the body.
async fn post_admin(
    addr: SocketAddr,
    body: &'static str,
    headers: &[(&'static str, String)],
) -> anyhow::Result<(reqwest::StatusCode, String)> {
    decdn_common::tls::install_crypto_provider();
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body);
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = request.send().await?;
    let status = response.status();
    Ok((status, response.text().await?))
}

const HEALTH_CALL: &str = r#"{"jsonrpc":"2.0","id":1,"method":"admin_v1_health","params":[]}"#;

const DRAIN_CALL: &str =
    r#"{"jsonrpc":"2.0","id":1,"method":"admin_v1_drain","params":[{"wait_admin":false}]}"#;

/// Every method asks for the token, health included: a request without it,
/// with another one, or with a part of it gets a `401`, and a drain refused
/// this way does not run.
#[tokio::test]
async fn admin_rpc_refuses_a_request_without_its_token() -> anyhow::Result<()> {
    let (addr, drain_trigger, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let other = AdminToken::generate();
    let part = TOKEN.expose().get(..63).unwrap_or_default().to_owned();

    for headers in [
        vec![],
        vec![(TOKEN_HEADER, other.expose().to_owned())],
        vec![(TOKEN_HEADER, part)],
        vec![(TOKEN_HEADER, String::new())],
    ] {
        for call in [HEALTH_CALL, DRAIN_CALL] {
            let (status, body) = post_admin(addr, call, &headers).await?;
            assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED, "{body}");
            assert!(body.contains("x-decdn-token"), "{body}");
            assert!(!body.contains(TOKEN.expose()), "the token stays secret");
        }
    }
    let drained =
        tokio::time::timeout(std::time::Duration::from_millis(100), drain_trigger.wait()).await;
    assert!(drained.is_err(), "a refused drain does not run");

    let token = [(TOKEN_HEADER, TOKEN.expose().to_owned())];
    let (status, body) = post_admin(addr, DRAIN_CALL, &token).await?;
    assert_eq!(status, reqwest::StatusCode::OK, "{body}");
    let drained =
        tokio::time::timeout(std::time::Duration::from_millis(100), drain_trigger.wait()).await;
    assert!(drained.is_ok(), "the same drain runs with the token");

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// The `401` does not wait for the request body: it answers a request whose
/// body never comes.
#[tokio::test]
async fn admin_rpc_refuses_before_it_reads_the_body() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    stream
        .write_all(
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
              Content-Length: 1000\r\n\r\n",
        )
        .await?;
    let mut head = [0u8; 12];
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut head),
    )
    .await??;
    assert_eq!(&head, b"HTTP/1.1 401");

    drop(stream);
    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// The token is the whole check: a request that carries it is answered
/// whatever `Host` or `Origin` it names, as one through a tunnel may.
#[tokio::test]
async fn admin_rpc_answers_any_host_with_its_token() -> anyhow::Result<()> {
    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;

    for (name, value) in [
        ("host", "node.example:9191"),
        ("host", "127.0.0.1:19191"),
        ("origin", "http://node.example"),
    ] {
        let (status, body) = post_admin(
            addr,
            HEALTH_CALL,
            &[
                (TOKEN_HEADER, TOKEN.expose().to_owned()),
                (name, value.to_owned()),
            ],
        )
        .await?;
        assert_eq!(status, reqwest::StatusCode::OK, "{name}: {value}: {body}");
        assert!(body.contains("\"result\""), "{body}");
        let (status, _) = post_admin(addr, HEALTH_CALL, &[(name, value.to_owned())]).await?;
        assert_eq!(
            status,
            reqwest::StatusCode::UNAUTHORIZED,
            "{name}: {value}, without the token"
        );
    }

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// #2690: the admin server takes one call per request and refuses a batch.
#[tokio::test]
async fn admin_rpc_refuses_a_batch() -> anyhow::Result<()> {
    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;

    let (_, body) = post_admin(
        addr,
        r#"[{"jsonrpc":"2.0","id":1,"method":"admin_v1_health","params":[]},
            {"jsonrpc":"2.0","id":2,"method":"admin_v1_drain","params":[]}]"#,
        &[(TOKEN_HEADER, TOKEN.expose().to_owned())],
    )
    .await?;
    let reply: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(reply["error"]["code"], -32005, "{body}");

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// The `decdn` binary under an isolated home, which finds the node's token
/// through `env`.
fn decdn_health(
    url: &str,
    home: &std::path::Path,
    args: &[&str],
    env: &[(&str, &std::ffi::OsStr)],
) -> anyhow::Result<std::process::Output> {
    let mut cmd = common::decdn_command(home);
    cmd.args(["node", "health", "--admin-url", url]).args(args);
    for (name, value) in env {
        cmd.env(name, value);
    }
    Ok(cmd.output()?)
}

/// The CLI finds the token in each place it looks: `DECDN_ADMIN_TOKEN`, the
/// data directory `DECDN_DATA_DIR` names, the one the config names, and
/// `~/.decdn`. The first two win over the config.
#[tokio::test(flavor = "multi_thread")]
async fn the_cli_finds_the_token() -> anyhow::Result<()> {
    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let url = format!("http://{addr}");
    let home = tempfile::tempdir()?;
    let (dir, config) = node_dir(Some(&TOKEN))?;
    let (_other_dir, other_config) = node_dir(Some(&AdminToken::generate()))?;
    let config = config.to_string_lossy();
    let other_config = other_config.to_string_lossy();

    let run = |args: &[&str], env: &[(&str, &std::ffi::OsStr)]| -> anyhow::Result<()> {
        let out = decdn_health(&url, home.path(), args, env)?;
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::ensure!(out.status.success(), "{args:?} {env:?}: {stderr}");
        Ok(())
    };
    run(&["--config", &config], &[])?;
    run(
        &["--config", &other_config],
        &[("DECDN_DATA_DIR", dir.path().as_os_str())],
    )?;
    run(
        &["--config", &other_config],
        &[("DECDN_ADMIN_TOKEN", TOKEN.expose().as_ref())],
    )?;
    let default_dir = home.path().join(".decdn");
    std::fs::create_dir(&default_dir)?;
    TOKEN.write_to(&default_dir)?;
    run(&[], &[])?;

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// A `401` tells the operator what is wrong with the token and what to do,
/// and never shows a token.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_token_says_what_to_do() -> anyhow::Result<()> {
    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let url = format!("http://{addr}");
    let home = tempfile::tempdir()?;
    let stale = AdminToken::generate();
    let (stale_dir, stale_config) = node_dir(Some(&stale))?;
    let (empty_dir, empty_config) = node_dir(None)?;
    let broken = home.path().join("broken.toml");
    std::fs::write(&broken, "not toml at all")?;

    let path = |dir: &tempfile::TempDir| dir.path().join("admin.token").display().to_string();
    let malformed = format!("{}ff", stale.expose());
    let cases: [(&std::path::Path, Option<&str>, Vec<String>); 5] = [
        (
            &stale_config,
            None,
            vec![path(&stale_dir), "started again".to_owned()],
        ),
        (
            &empty_config,
            None,
            vec![
                format!("no token at {}", path(&empty_dir)),
                "as the node's user".to_owned(),
                "DECDN_DATA_DIR".to_owned(),
                "--config".to_owned(),
                "DECDN_ADMIN_TOKEN".to_owned(),
            ],
        ),
        (
            &broken,
            None,
            vec!["broken.toml".to_owned(), "DECDN_ADMIN_TOKEN".to_owned()],
        ),
        (
            &empty_config,
            Some(stale.expose()),
            vec!["the token in DECDN_ADMIN_TOKEN is not this node's".to_owned()],
        ),
        (
            &empty_config,
            Some(&malformed),
            vec!["DECDN_ADMIN_TOKEN does not hold a token".to_owned()],
        ),
    ];
    for (config, env_token, expected) in cases {
        let env: Vec<(&str, &std::ffi::OsStr)> = env_token
            .map(|token| ("DECDN_ADMIN_TOKEN", token.as_ref()))
            .into_iter()
            .collect();
        let config = config.to_string_lossy();
        let out = decdn_health(&url, home.path(), &["--config", &config], &env)?;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        assert!(stderr.contains("refused the request"), "{stderr}");
        for text in expected {
            assert!(stderr.contains(&text), "{text:?} is not in {stderr}");
        }
        for token in [stale.expose(), TOKEN.expose()] {
            assert!(!stderr.contains(token), "the token stays secret: {stderr}");
        }
    }

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// A token file the CLI may not read names the two users that can.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_token_names_who_can_read_it() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let (dir, config) = node_dir(Some(&TOKEN))?;
    let file = dir.path().join("admin.token");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000))?;
    // Root reads the file whatever its mode.
    if std::fs::read(&file).is_err() {
        let out = decdn_health(
            &format!("http://{addr}"),
            dir.path(),
            &["--config", &config.to_string_lossy()],
            &[],
        )?;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        assert!(stderr.contains("permission denied"), "{stderr}");
        assert!(stderr.contains("as root or as the node's user"), "{stderr}");
    }

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// The token of the file goes only to `127.0.0.1`, where `localhost` is dialed
/// too. `0.0.0.0` reaches the same server here without being that address, so it
/// stands for another host: the CLI sends it the token of `DECDN_ADMIN_TOKEN`,
/// and never the one in the file.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn another_host_gets_only_the_token_of_the_env_var() -> anyhow::Result<()> {
    let (addr, _drain, stop_tx, join, _tmp) = spawn_plain_admin().await?;
    let (dir, config) = node_dir(Some(&TOKEN))?;
    let config = config.to_string_lossy();

    let url = format!("http://localhost:{}", addr.port());
    let out = decdn_health(&url, dir.path(), &["--config", &config], &[])?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");

    let url = format!("http://0.0.0.0:{}", addr.port());
    let out = decdn_health(&url, dir.path(), &["--config", &config], &[])?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("does not name 127.0.0.1"), "{stderr}");
    assert!(stderr.contains("DECDN_ADMIN_TOKEN"), "{stderr}");

    let env = [("DECDN_ADMIN_TOKEN", TOKEN.expose().as_ref())];
    let out = decdn_health(&url, dir.path(), &["--config", &config], &env)?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");

    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}

/// A missing token does not hide that no node runs.
#[tokio::test(flavor = "multi_thread")]
async fn no_token_and_no_node_reads_as_no_node() -> anyhow::Result<()> {
    let (listener, addr) = bind_loopback().await?;
    drop(listener);
    let home = tempfile::tempdir()?;
    let out = decdn_health(&format!("http://{addr}"), home.path(), &[], &[])?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("refused the connection"), "{stderr}");
    assert!(!stderr.contains("token"), "{stderr}");
    Ok(())
}

/// A supervisor that starts the node again after a drain puts a daemon with a
/// new token on the port. `drain --wait` reads its `401` as the end of the
/// drain, not as an error to wait out.
#[tokio::test]
async fn cli_drain_wait_ends_when_the_node_starts_again() -> anyhow::Result<()> {
    let (listener, addr) = bind_loopback().await?;
    let server = Server::builder()
        .set_config(ServerConfig::builder().http_only().build())
        .build_from_tcp(listener.into_std()?)
        .map_err(|e| anyhow::anyhow!("build fake admin: {e}"))?;
    // The daemon that accepts the drain and keeps one stream open. Its first
    // health answer hands the port over.
    let first_poll = Arc::new(tokio::sync::Notify::new());
    let mut module = RpcModule::new(());
    module.register_async_method("admin_v1_drain", |_p, _c, _e| async move {
        Ok::<_, jsonrpsee::types::ErrorObjectOwned>(serde_json::json!({
            "initiated": true,
            "wait_admin_honored": true,
        }))
    })?;
    let polled = Arc::clone(&first_poll);
    module.register_async_method("admin_v1_health", move |_p, _c, _e| {
        polled.notify_one();
        async move {
            Ok::<_, jsonrpsee::types::ErrorObjectOwned>(serde_json::json!({
                "node_id": "00".repeat(32),
                "uptime_s": 1,
                "in_flight_streams": 1,
                "binding": "unknown",
                "bound_node_id": null,
                "registry_active": true,
            }))
        }
    })?;
    let first = server.start(module);

    let (dir, config) = node_dir(Some(&TOKEN))?;
    // Longer than the hand-over, so no poll meets a closed port.
    let url = format!("http://{addr}");
    let drained = decdn_drain(&url, &config, 20, 2_000);
    let hand_over = async {
        first_poll.notified().await;
        first.stop().ok();
        first.stopped().await;
        let (listener, token) = admin::bind_with_token(addr, dir.path())?;
        let (cache, tmp) = test_cache().await?;
        let state = AdminState::new(
            [0u8; 32],
            Instant::now(),
            cache,
            None,
            Arc::new(DrainTrigger::new()),
            Arc::new(Metrics::new()),
            None,
        );
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            admin::serve(listener, state, token, stop_rx).await.ok();
        });
        anyhow::Ok((stop_tx, join, tmp))
    };
    let started = Instant::now();
    let (drained, second) = tokio::join!(drained, hand_over);
    succeeded(&drained?)?;
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "the wait ended on the answer, not on its deadline"
    );

    let (stop_tx, join, _tmp) = second?;
    let _ = stop_tx.send(());
    join.await?;
    Ok(())
}
