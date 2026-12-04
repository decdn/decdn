use std::path::PathBuf;
use std::str::FromStr as _;
use std::sync::Mutex;

use super::*;
use decdn_common::cli::common::LogLevel;
use decdn_common::config::{
    ResolvedBlockchain, ResolvedCache, ResolvedConfig, ResolvedIdentity, ResolvedNetwork,
    ResolvedObservability, ResolvedPayment, ResolvedSecurity,
};

/// Build a no-op log-level setter that records the most recent level.
fn recording_setter() -> (LogLevelSetter, Arc<Mutex<Option<LogLevel>>>) {
    let last = Arc::new(Mutex::new(None));
    let captured = Arc::clone(&last);
    let setter: LogLevelSetter = Box::new(move |lvl| {
        *captured.lock().unwrap() = Some(lvl);
        Ok(LogLevelApply::Installed)
    });
    (setter, last)
}

/// Minimal `ResolvedConfig` for seeding the reload state. Only the
/// fields the reload path reads are populated meaningfully.
#[allow(clippy::too_many_lines)] // exhaustive struct literal, not real complexity
fn seed_resolved(rate: u64, level: LogLevel) -> ResolvedConfig {
    ResolvedConfig {
        identity: ResolvedIdentity {
            data_dir: PathBuf::from("/tmp/decdn-test"),
            region: None,
        },
        network: ResolvedNetwork {
            bind_port: 4433,
            relay_urls: Vec::new(),
            external_addrs: Vec::new(),
            discovery: decdn_common::config::ResolvedDiscovery::default(),
        },
        blockchain: ResolvedBlockchain {
            origin_assignment_address: None,
            publisher_registry_address: None,
            rpc_url: "http://localhost:8545".into(),
            eth_keystore: PathBuf::from("/tmp/keystore.json"),
            keystore_password_file: None,
            payment_chains: vec![decdn_common::config::ResolvedPaymentChain {
                rpc_url: "http://localhost:8545".into(),
                chain_id: decdn_common::config::DEFAULT_CHAIN_ID,
                payment_pools: vec![alloy::primitives::Address::with_last_byte(1)],
                redeem_idle_floor_micro_usdc: 10_000,
            }],
            cctp_sweep_receiver_address: None,
            operator_registry_address: "0x0000000000000000000000000000000000000002".into(),
            rpc_watchdog_interval_sec: 30,
            receipt_poll_interval_ms: 7000,
            redeem_threshold_micro_usdc: 1_000_000,
            redeem_max_vouchers_per_tx: 300,
            redeem_interval_secs: 300,
            buyer_working_deposit_micro_usdc: 10_000_000,
            buyer_max_approve: true,
            pool_min_remaining_deposit_micro_usdc: 1_000_000,
            deposit_warn_epochs: 4,
            content_blacklist_address: None,
            content_blacklist_poll_interval_sec: 600,
            chain_staleness_grace_sec: 1800,
            chain_id: decdn_common::config::DEFAULT_CHAIN_ID,
        },
        cache: ResolvedCache {
            cache_dir: PathBuf::from("/tmp/cache"),
            cache_size_mb: 1024,
            disk_headroom_mb: 8192,
            max_blob_size_mb: 128,
            max_rate_per_mb: 0,
            origins: Vec::new(),
            pinned_hashes: decdn_cache::PinnedHashes::empty(),
            origin_retry: decdn_cache::RetryPolicy::default(),
            circuit_breaker: decdn_cache::CircuitBreakerPolicy::default(),
            user_agent: decdn_cache::DEFAULT_USER_AGENT.to_string(),
            gc_interval_sec: 0,
            fs_rescan_interval_sec: 0,
            origin_probe_ttl_sec: decdn_common::config::DEFAULT_ORIGIN_PROBE_TTL_SEC,
            origin_probe_negative_ttl_sec:
                decdn_common::config::DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL_SEC,
            origin_probe_fault_ttl_sec: decdn_common::config::DEFAULT_ORIGIN_PROBE_FAULT_TTL_SEC,
            origin_probe_timeout_ms: decdn_common::config::DEFAULT_ORIGIN_PROBE_TIMEOUT_MS,
            origin_probe_memo_capacity: decdn_common::config::DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY,
            eviction_high_water_pct: 90,
            eviction_target_pct: 80,
            eviction_per_sweep_budget: 16,
            eviction_tick_secs: 1,
            node_to_node_pull_through_enabled: false,
            relay_foreign_namespaces: decdn_common::config::DEFAULT_RELAY_FOREIGN_NAMESPACES,
            attestation_ttl_sec: decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
            node_pull_open_fanout: decdn_common::config::DEFAULT_NODE_PULL_OPEN_FANOUT,
            node_pull_timeout_sec: decdn_common::config::DEFAULT_NODE_PULL_TIMEOUT_SEC,
            node_pull_stall_window_sec: decdn_common::config::DEFAULT_NODE_PULL_STALL_WINDOW_SEC,
            node_pull_min_throughput_bps:
                decdn_common::config::DEFAULT_NODE_PULL_MIN_THROUGHPUT_BPS,
            eviction_policy: decdn_common::config::DEFAULT_EVICTION_POLICY.to_string(),
            admission_policy: decdn_common::config::DEFAULT_ADMISSION_POLICY.to_string(),
            tinylfu: decdn_common::config::ResolvedTinyLfu {
                sketch_bytes: decdn_common::config::DEFAULT_TINYLFU_SKETCH_BYTES,
                promotion_threshold: decdn_common::config::DEFAULT_TINYLFU_PROMOTION_THRESHOLD,
                probation_target_pct: decdn_common::config::DEFAULT_TINYLFU_PROBATION_TARGET_PCT,
                aging_halflife_sec: decdn_common::config::DEFAULT_TINYLFU_AGING_HALFLIFE_SEC,
            },
            serve_economics: decdn_common::config::ResolvedServeEconomics {
                policy: decdn_common::config::DEFAULT_SERVE_ECONOMICS_POLICY.to_string(),
                discount_bps: decdn_common::config::DEFAULT_SERVE_ECONOMICS_DISCOUNT_BPS,
                n_max: decdn_common::config::DEFAULT_SERVE_ECONOMICS_N_MAX,
                warming_budget: decdn_common::config::DEFAULT_SERVE_ECONOMICS_WARMING_BUDGET,
                warming_refill: decdn_common::config::DEFAULT_SERVE_ECONOMICS_WARMING_REFILL,
            },
        },
        payment: ResolvedPayment {
            rate_per_mb: rate,
            free_peers: std::collections::HashSet::new(),
            frame_target_bytes: decdn_common::config::DEFAULT_FRAME_TARGET_BYTES,
            voucher_commit_interval_ms: decdn_common::config::DEFAULT_VOUCHER_COMMIT_INTERVAL_MS,
        },
        observability: ResolvedObservability {
            log_level: level,
            log_format: decdn_common::cli::common::LogFormat::Pretty,
            metrics_port: 9090,
            metrics_bind: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            admin_port: Some(9191),
            otlp_endpoint: None,
        },
        security: ResolvedSecurity {
            max_concurrent_handlers: 256,
            ..Default::default()
        },
        load_shed: decdn_common::config::ResolvedLoadShed::default(),
        dht: decdn_common::config::ResolvedDht::default(),
        serve: decdn_common::config::ResolvedServe::default(),
        content: decdn_common::config::ResolvedContent::default(),
    }
}

fn write_config(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join("node.toml");
    std::fs::write(&path, body).unwrap();
    path
}

/// A reload whose file also changes the restart-required
/// `payment.rate_per_mb` still applies the reloadable sections (here
/// `log_level`) and succeeds. The restart-required *notice* is covered by
/// the SIGHUP integration test in `crates/node/tests/sighup_signal.rs`.
#[tokio::test]
async fn reload_applies_log_level_and_ignores_rate_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[payment]\nrate_per_mb = 99\n\n[observability]\nlog_level = \"debug\"\n",
    );

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    state.reload(&path).await.unwrap();

    assert_eq!(*captured.lock().unwrap(), Some(LogLevel::Debug));
}

#[tokio::test]
async fn reload_skips_log_level_when_unchanged() {
    // First reload always applies (cache starts as `None` to handle
    // a startup `RUST_LOG` override). The skip-when-unchanged
    // behaviour is observable on the *second* reload, when the
    // cached level matches the file.
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[payment]\nrate_per_mb = 5\n\n[observability]\nlog_level = \"info\"\n",
    );

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    // First reload applies (forces apply on `None` cache).
    state.reload(&path).await.unwrap();
    assert_eq!(*captured.lock().unwrap(), Some(LogLevel::Info));
    // Drop the captured value to detect a no-op on the second pass.
    *captured.lock().unwrap() = None;
    // Second reload sees the cached level and skips the setter.
    state.reload(&path).await.unwrap();
    assert!(captured.lock().unwrap().is_none());
}

/// A setter that keeps a `RUST_LOG` filter must not make the reload report
/// the file level as live: the snapshot stays `None`, and the next reload
/// asks the setter again rather than skipping it as unchanged.
#[tokio::test]
async fn kept_rust_log_filter_is_not_reported_as_the_live_level() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[observability]\nlog_level = \"debug\"\n");
    let calls = Arc::new(Mutex::new(0_u32));
    let counted = Arc::clone(&calls);
    let setter: LogLevelSetter = Box::new(move |_| {
        *counted.lock().unwrap() += 1;
        Ok(LogLevelApply::KeptRustLog)
    });
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &seed_resolved(1, LogLevel::Info),
        setter,
    );

    state.reload(&path).await.unwrap();
    assert_eq!(state.current().log_level, None);
    state.reload(&path).await.unwrap();
    assert_eq!(state.current().log_level, None);
    assert_eq!(
        *calls.lock().unwrap(),
        2,
        "each reload asks the setter again"
    );
}

/// Fail-stop guarantee: when the setter errors, the reload surfaces the
/// error rather than partially applying. Inject a setter that always
/// returns an error and assert the reload fails.
#[tokio::test]
async fn reload_errors_when_log_level_setter_fails() {
    let dir = tempfile::tempdir().unwrap();
    // Log level differs from the cached value (None, i.e. force-apply
    // path) so the setter is actually called and gets the chance to fail.
    let path = write_config(dir.path(), "[observability]\nlog_level = \"debug\"\n");

    let failing_setter: LogLevelSetter =
        Box::new(|_| Err(anyhow::anyhow!("simulated tracing-reload failure")));

    let initial = seed_resolved(42, LogLevel::Info);
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        failing_setter,
    );
    let metrics = Arc::new(crate::metrics::Metrics::new());
    state.attach_metrics(Arc::clone(&metrics));

    let err = state.reload(&path).await.unwrap_err();
    assert!(format!("{err:#}").contains("simulated tracing-reload failure"));
    // The failed reload is counted once.
    let text = metrics.encode().unwrap();
    assert!(
        text.lines()
            .any(|l| l == "decdn_config_reload_failures_total 1"),
        "{text}"
    );
}

/// Transactional contract for the *log-level* mutex: a poisoned
/// `current_log_level` must surface as an error from the reload function
/// rather than committing a partial reload.
#[tokio::test]
async fn reload_errors_when_log_level_mutex_poisoned() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[observability]\nlog_level = \"debug\"\n");

    let initial = seed_resolved(33, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    // Poison the log-level mutex by holding the lock in a thread
    // that panics. A normal `JoinHandle` lets us discard the panic
    // payload — `std::thread::scope` would rethrow on join and
    // abort the test before the assertion runs.
    let st = Arc::new(state);
    let st_for_thread = Arc::clone(&st);
    let join = std::thread::spawn(move || {
        let _guard = st_for_thread.log_level.current.lock().unwrap();
        panic!("intentional panic to poison mutex");
    });
    let _ = join.join(); // discard the panic payload
    assert!(st.log_level.current.is_poisoned());

    let err = st.reload(&path).await.unwrap_err();
    assert!(format!("{err:#}").contains("log-level mutex poisoned"));
}

/// A reload waits for the one in progress: the `reload_lock` covers the
/// whole reload, origin `prepare` included, so a second reload starts only
/// once the first has swapped.
#[tokio::test]
async fn reload_waits_for_the_reload_in_progress() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[observability]\nlog_level = \"debug\"\n");

    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    // Hold the lock as a reload in progress would.
    let st = Arc::new(state);
    let in_progress = st.reload_lock.lock().await;
    let waiting = {
        let st = Arc::clone(&st);
        tokio::spawn(async move { st.reload(&path).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "the second reload waits");
    assert_eq!(*captured.lock().unwrap(), None, "and applies nothing yet");

    drop(in_progress);
    waiting.await.unwrap().expect("the waiting reload runs");
    assert_eq!(captured.lock().unwrap().as_ref(), Some(&LogLevel::Debug));
}

/// `payment.*` is restart-required, so the reload path leaves it unparsed:
/// even a `rate_per_mb = 0` (which the startup resolver rejects) reloads
/// cleanly. Startup validation catches the invalid value.
fn free_peers_state() -> RuntimeReloadState {
    let (setter, _captured) = recording_setter();
    RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &seed_resolved(10, LogLevel::Info),
        setter,
    )
}

/// `payment.free_peers` reloads in place: the set the handler reads takes
/// the new list, so a node joins the trusted set with no restart. Dropping
/// the key empties the set.
#[tokio::test]
async fn reload_swaps_free_peers() {
    let dir = tempfile::tempdir().unwrap();
    let peer = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let state = free_peers_state();
    let live = state.free_peers();
    assert!(live.load().is_empty());

    let path = write_config(
        dir.path(),
        &format!("[payment]\nfree_peers = [\"{peer}\"]\n"),
    );
    state.reload(&path).await.unwrap();
    assert_eq!(**live.load(), std::collections::HashSet::from([peer]));

    let path = write_config(dir.path(), "[payment]\n");
    state.reload(&path).await.unwrap();
    assert!(live.load().is_empty());
}

/// An invalid `free_peers` entry fails the reload and keeps the running set.
#[tokio::test]
async fn reload_rejects_an_invalid_free_peer_and_keeps_the_set() {
    let dir = tempfile::tempdir().unwrap();
    let peer = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let state = free_peers_state();
    let live = state.free_peers();
    let path = write_config(
        dir.path(),
        &format!("[payment]\nfree_peers = [\"{peer}\"]\n"),
    );
    state.reload(&path).await.unwrap();

    let path = write_config(dir.path(), "[payment]\nfree_peers = [\"nope\"]\n");
    assert!(state.reload(&path).await.is_err());
    assert_eq!(**live.load(), std::collections::HashSet::from([peer]));
}

#[tokio::test]
async fn reload_ignores_invalid_rate_since_payment_is_restart_required() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[payment]\nrate_per_mb = 0\n");

    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    state
        .reload(&path)
        .await
        .expect("a restart-required payment field must not fail the reload");
}

#[tokio::test]
async fn reload_returns_error_on_missing_file() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("does-not-exist.toml");

    let initial = seed_resolved(7, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    let err = state.reload(&missing).await.unwrap_err();
    assert!(format!("{err:#}").contains("failed to read config file"));
}

/// A malformed TOML body must reject the reload before any commit
/// side-effect runs: the setter is never called. Without this test the
/// transactional guarantees only get exercised on the *resolution*
/// failure paths, not on the parse failure path.
#[tokio::test]
async fn reload_returns_error_on_malformed_toml() {
    let dir = tempfile::tempdir().unwrap();
    // Unterminated section header + dangling assignment — guaranteed
    // to fail the TOML parser without depending on any specific
    // diagnostic message.
    let path = write_config(dir.path(), "[payment\nrate_per_mb = ");

    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    let err = state.reload(&path).await.unwrap_err();
    // Don't bind the test to a specific TOML diagnostic; just check
    // the call failed.
    assert!(!format!("{err:#}").is_empty());

    assert!(captured.lock().unwrap().is_none());
}

// ----- content denylist hot-reload (ADR 011 §Local Denylist, #1168) -----

fn denylist_state(initial: &decdn_common::config::ResolvedConfig) -> RuntimeReloadState {
    RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        initial,
        recording_setter().0,
    )
}

/// The point of making `[content]` reloadable: an operator discharging a
/// one-hour removal order must not have to bounce the daemon (dropping
/// every in-flight paid stream) to do it.
///
/// Asserts through `CacheEngine::is_denied`, not the deny-set handle,
/// because reaching the cache is the whole fix — that is what suppresses
/// DHT republish and the fill paths alongside the serve gate.
#[tokio::test]
async fn reload_applies_content_denylist_to_the_cache_lever() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_hex_hash(7);
    let path = write_config(
        dir.path(),
        &format!("[content]\ndenied_hashes = [\"{h}\"]\n"),
    );

    let initial = seed_resolved(10, LogLevel::Info);
    let state = denylist_state(&initial);
    let (engine, _tmp) = build_test_cache().await;
    state.attach_cache(Some(engine.clone()));
    let hash = decdn_cache::Hash::from_str(&h).unwrap();

    assert!(!engine.is_denied(hash), "nothing denied before reload");
    assert!(!engine.refuses(hash), "and nothing refused");

    state.reload(&path).await.expect("reload succeeds");

    assert!(engine.is_denied(hash), "hash denied after reload");
    assert!(
        engine.refuses(hash),
        "and therefore refused by DHT republish and the fill paths too"
    );
}

/// A malformed entry must fail the whole reload rather than committing a
/// partial (or empty) denylist — un-denying content mid-takedown is the
/// failure mode the two-phase commit exists to prevent.
#[tokio::test]
async fn reload_rejects_malformed_denied_hash_and_keeps_prior_set() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_hex_hash(7);
    let good = write_config(
        dir.path(),
        &format!("[content]\ndenied_hashes = [\"{h}\"]\n"),
    );
    let initial = seed_resolved(10, LogLevel::Info);
    let state = denylist_state(&initial);
    let (engine, _tmp) = build_test_cache().await;
    state.attach_cache(Some(engine.clone()));
    state.reload(&good).await.expect("first reload succeeds");

    let bad = dir.path().join("bad.toml");
    std::fs::write(&bad, "[content]\ndenied_hashes = [\"zzz-not-hex\"]\n").unwrap();
    let err = state.reload(&bad).await.expect_err("malformed entry fails");
    assert!(
        format!("{err:#}").contains("denied_hashes"),
        "error names the field: {err:#}"
    );

    assert!(
        engine.is_denied(decdn_cache::Hash::from_str(&h).unwrap()),
        "the prior denylist must survive a failed reload"
    );
}

/// Emptying the section un-denies — the operator's own lever works in both
/// directions (a wrongful takedown must be reversible without a restart).
/// This is the property that rules out reusing the sticky `evict` latch.
#[tokio::test]
async fn reload_clears_content_denylist_when_emptied() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_hex_hash(7);
    let with = write_config(
        dir.path(),
        &format!("[content]\ndenied_hashes = [\"{h}\"]\n"),
    );
    let initial = seed_resolved(10, LogLevel::Info);
    let state = denylist_state(&initial);
    let (engine, _tmp) = build_test_cache().await;
    state.attach_cache(Some(engine.clone()));
    state.reload(&with).await.unwrap();
    let hash = decdn_cache::Hash::from_str(&h).unwrap();
    assert!(engine.is_denied(hash));

    let without = dir.path().join("empty.toml");
    std::fs::write(&without, "[content]\n").unwrap();
    state.reload(&without).await.unwrap();

    assert!(!engine.is_denied(hash), "denylist cleared");
    assert!(!engine.refuses(hash), "and no longer refused anywhere");
}

// ----- pinned_hashes hot-reload (#276) -----

/// Build a 64-char lowercase hex hash for tests.
fn make_hex_hash(seed: u8) -> String {
    use std::fmt::Write as _;

    let mut bytes = [0u8; 32];
    for (i, b) in bytes.iter_mut().enumerate() {
        let i_u8 = u8::try_from(i).unwrap_or(0);
        *b = i_u8.wrapping_add(seed);
    }
    let mut s = String::with_capacity(64);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Construct a real (filesystem-backed) cache engine in a temp dir
/// for pinning-reload tests. Tests that don't need a full cache
/// just leave the engine unattached.
async fn build_test_cache() -> (decdn_cache::CacheEngine, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let engine = decdn_cache::CacheEngine::open(tmp.path(), Vec::new(), 16)
        .await
        .unwrap();
    (engine, tmp)
}

#[tokio::test]
async fn reload_swaps_pinned_hashes_on_attached_cache() {
    let dir = tempfile::tempdir().unwrap();
    let h1 = make_hex_hash(1);
    let h2 = make_hex_hash(2);
    let body = format!("[cache]\npinned_hashes = [\"{h1}\", \"{h2}\"]\n");
    let path = write_config(dir.path(), &body);

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    let (cache, _tmp_cache) = build_test_cache().await;
    state.attach_cache(Some(cache.clone()));

    // Before reload: empty pinned set.
    assert_eq!(cache.pinned_snapshot().len(), 0);

    state.reload(&path).await.unwrap();

    // After reload: both hashes pinned.
    let pinned = cache.pinned_snapshot();
    assert_eq!(pinned.len(), 2, "expected both hashes pinned");
}

#[tokio::test]
async fn reload_rejects_invalid_pinned_hash_and_keeps_previous_set() {
    let dir = tempfile::tempdir().unwrap();
    let h_good = make_hex_hash(3);
    // First reload: pin a valid hash.
    let path = write_config(
        dir.path(),
        &format!("[cache]\npinned_hashes = [\"{h_good}\"]\n"),
    );

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    let (cache, _tmp_cache) = build_test_cache().await;
    state.attach_cache(Some(cache.clone()));
    state.reload(&path).await.unwrap();
    assert_eq!(cache.pinned_snapshot().len(), 1);

    // Second reload: invalid hash. Must reject and keep the previous set.
    let bad_path = write_config(dir.path(), "[cache]\npinned_hashes = [\"zzz-not-hex\"]\n");
    let err = state.reload(&bad_path).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("pinned_hashes") || format!("{err:#}").contains("64 hex"),
        "error should reference the invalid pinned hash: {err:#}"
    );
    // Previous pinned set retained.
    assert_eq!(
        cache.pinned_snapshot().len(),
        1,
        "previous pinned set must survive a rejected reload"
    );
}

#[tokio::test]
async fn reload_without_attached_cache_is_noop_for_pinning() {
    // Confirms the reload path doesn't blow up when no cache has
    // been attached yet (early startup window) — `attach_cache(None)`
    // is the default, and parse_pinned_hashes still runs but the
    // ArcSwap never happens.
    let dir = tempfile::tempdir().unwrap();
    let h = make_hex_hash(9);
    let path = write_config(dir.path(), &format!("[cache]\npinned_hashes = [\"{h}\"]\n"));

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    // Intentionally NOT calling attach_cache.

    // Reload should still succeed; pinned hashes are parsed (so a
    // malformed entry would still reject), they just don't land
    // anywhere.
    state.reload(&path).await.unwrap();
}

/// N → 0 transition: operator removes pinned hashes between
/// reloads. Without this test, a regression where `set_pinned`
/// short-circuits on empty input (e.g. `if new.is_empty() {
/// return; }`) would slip through silently — pinned hashes would
/// stay pinned forever, resisting eviction even after the operator
/// took them off the list.
#[tokio::test]
async fn reload_unpins_when_pinned_hashes_emptied() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_hex_hash(11);

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    let (cache, _tmp_cache) = build_test_cache().await;
    state.attach_cache(Some(cache.clone()));

    // First reload pins one hash.
    let pin_path = write_config(dir.path(), &format!("[cache]\npinned_hashes = [\"{h}\"]\n"));
    state.reload(&pin_path).await.unwrap();
    assert_eq!(cache.pinned_snapshot().len(), 1);

    // Second reload presents an empty list — the engine's pinned
    // set must shrink to zero.
    let empty_path = write_config(dir.path(), "[cache]\npinned_hashes = []\n");
    state.reload(&empty_path).await.unwrap();
    assert!(
        cache.pinned_snapshot().is_empty(),
        "pinned set must be empty after operator removes all entries"
    );
}

/// Direct test for the poison-recovery branch in `attach_cache`.
/// `reload_errors_when_log_level_mutex_poisoned` poisons the
/// log-level slot, but never the cache slot itself. This locks in the
/// recovery path that commit `a148c02` introduced — silently
/// no-op'ing on a poisoned cache mutex would turn every subsequent
/// reload into a silent no-op for pinning.
#[tokio::test]
async fn attach_cache_recovers_from_poisoned_mutex() {
    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = Arc::new(RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    ));

    // Poison the cache mutex by panicking inside a held guard.
    let st_for_thread = Arc::clone(&state);
    let join = std::thread::spawn(move || {
        let _guard = st_for_thread.pinned.engine.lock().unwrap();
        panic!("intentional panic to poison cache mutex");
    });
    let _ = join.join();
    assert!(
        state.pinned.engine.is_poisoned(),
        "test setup: cache mutex should be poisoned"
    );

    // Recovery path: `attach_cache` must accept the new engine
    // despite the poison.
    let (cache, _tmp_cache) = build_test_cache().await;
    state.attach_cache(Some(cache.clone()));

    let stored = state
        .pinned
        .engine
        .lock()
        .map_or_else(|p| p.into_inner().is_some(), |g| g.is_some());
    assert!(stored, "attach_cache must store engine despite poison");
}

// ----- security hot-reload (#235) -----

/// Build a `ConnectionLimiter` with the same defaults `seed_resolved`
/// uses for `ResolvedSecurity`. Returned by `Arc` so tests can clone
/// it into both `attach_limiter` and assertions about the live state.
fn build_test_limiter() -> Arc<crate::dispatch::ConnectionLimiter> {
    use crate::dispatch::ConnectionLimiter;
    use crate::metrics::Metrics;
    use decdn_common::config::ResolvedSecurity;
    let metrics = Arc::new(Metrics::new());
    Arc::new(ConnectionLimiter::new(
        &ResolvedSecurity {
            max_concurrent_handlers: 256,
            ..Default::default()
        },
        metrics,
    ))
}

#[tokio::test]
async fn reload_applies_security_when_limiter_attached() {
    // Tighten the global cap from the seed 256 down to 1; after reload the
    // live limiter must reject a second concurrent acquire.
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[security]\nmax_concurrent_handlers = 1\n");

    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    let limiter = build_test_limiter();
    state.attach_limiter(Some(Arc::clone(&limiter)));

    state.reload(&path).await.unwrap();

    // The global cap is now 1.
    let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 1));
    let _p1 = limiter.acquire_for_test(Some(ip)).expect("first acquire");
    let err = limiter
        .acquire_for_test(Some(ip))
        .expect_err("second concurrent acquire must reject after reload");
    assert_eq!(err, crate::dispatch::RejectReason::GlobalFull);
}

#[tokio::test]
async fn reload_without_attached_limiter_is_noop_for_security() {
    // No limiter attached → reload still parses + validates security
    // but doesn't blow up. Equivalent of the cache "noop for pinning"
    // test that already exists.
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[security]\nmax_concurrent_handlers = 5\n");
    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    // Intentionally NOT calling attach_limiter.
    state.reload(&path).await.unwrap();
}

#[tokio::test]
async fn reload_rejects_an_invalid_section_and_keeps_previous() {
    // A load-shed high-water mark below its low-water mark is invalid; reload
    // must reject *and* the rate atomic and log-level setter must NOT have
    // moved (all-or-nothing reload — one invalid section blocks every other
    // field too).
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[payment]\n\
         rate_per_mb = 99\n\
         [observability]\n\
         log_level = \"debug\"\n\
         [load_shed]\n\
         max_concurrent_serves_high = 1\n\
         max_concurrent_serves_low = 2\n",
    );
    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    state.attach_limiter(Some(build_test_limiter()));

    let err = state.reload(&path).await.unwrap_err();
    assert!(format!("{err:#}").contains("load_shed.max_concurrent_serves_high"));
    // "Previous values retained on error" applies to the whole reload:
    // the log-level setter must not have run when a section rejected.
    assert!(
        captured.lock().unwrap().is_none(),
        "log-level setter must not have run when a section rejected"
    );
}

/// SIGHUP aggregates problems across sections into one error;
/// all-or-nothing — no section's previous value moves and the
/// log-level setter is never called.
#[tokio::test]
async fn reload_aggregates_problems_across_sections() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[cache]\n\
         pinned_hashes = [\"notahash\"]\n\
         [load_shed]\n\
         max_concurrent_serves_high = 1\n\
         max_concurrent_serves_low = 2\n",
    );

    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    let err = state.reload(&path).await.unwrap_err();
    let msg = format!("{err:#}");
    // Aggregated envelope from `ConfigDiagnostics::into_result`. `[payment]`
    // is restart-required and never resolved on reload, so it cannot
    // contribute a problem here — the two reloadable sections do.
    assert!(
        msg.contains("configuration has 2 problem(s)"),
        "expected 2-problem envelope, got: {msg}"
    );
    // Every offending field is named in the same error.
    assert!(
        msg.contains("cache.pinned_hashes"),
        "missing pinned-hashes field: {msg}"
    );
    assert!(
        msg.contains("load_shed.max_concurrent_serves_high"),
        "missing load_shed field: {msg}"
    );

    // All-or-nothing: the log-level setter must not have run.
    assert!(
        captured.lock().unwrap().is_none(),
        "log-level setter must not have run when any section rejected"
    );
}

/// Setter-failure case extended with security: the log-level setter
/// returning Err must rollback before the limiter reload runs.
#[tokio::test]
async fn reload_keeps_security_when_log_level_setter_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[observability]\nlog_level = \"debug\"\n\
         [security]\n\
         max_concurrent_handlers = 1\n",
    );
    let failing_setter: LogLevelSetter =
        Box::new(|_| Err(anyhow::anyhow!("simulated tracing-reload failure")));
    let initial = seed_resolved(10, LogLevel::Info);
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        failing_setter,
    );
    let limiter = build_test_limiter();
    state.attach_limiter(Some(Arc::clone(&limiter)));

    let err = state.reload(&path).await.unwrap_err();
    assert!(format!("{err:#}").contains("simulated tracing-reload failure"));

    // Limiter must NOT have been mutated — the global cap stays at the
    // seed_resolved value (256), so two concurrent acquires still succeed.
    let _p1 = limiter
        .acquire_for_test(Some(std::net::IpAddr::V4(std::net::Ipv4Addr::new(
            10, 0, 0, 1,
        ))))
        .expect("setter failure must not have shrunk the global cap");
    let _p2 = limiter
        .acquire_for_test(Some(std::net::IpAddr::V4(std::net::Ipv4Addr::new(
            10, 0, 0, 2,
        ))))
        .expect("seed cap (256) still in effect → second succeeds");
}

/// Mirror of `attach_cache_recovers_from_poisoned_mutex` for the
/// limiter slot — silent no-op on a poisoned mutex would turn every
/// subsequent reload into a silent no-op for security.
#[tokio::test]
async fn attach_limiter_recovers_from_poisoned_mutex() {
    let initial = seed_resolved(10, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = Arc::new(RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    ));

    let st_for_thread = Arc::clone(&state);
    let join = std::thread::spawn(move || {
        let _guard = st_for_thread.security.limiter.lock().unwrap();
        panic!("intentional panic to poison limiter mutex");
    });
    let _ = join.join();
    assert!(
        state.security.limiter.is_poisoned(),
        "test setup: limiter mutex should be poisoned"
    );

    let limiter = build_test_limiter();
    state.attach_limiter(Some(Arc::clone(&limiter)));

    let stored = state
        .security
        .limiter
        .lock()
        .map_or_else(|p| p.into_inner().is_some(), |g| g.is_some());
    assert!(stored, "attach_limiter must store engine despite poison");
}

/// A non-reloadable section present in the file only earns a
/// "requires restart" notice — it must not gate the reload. A file
/// carrying `[identity]` (restart-only) alongside a reloadable
/// `log_level` change still applies the reloadable field.
#[tokio::test]
async fn reload_applies_despite_restart_only_section_present() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        "[observability]\nlog_level = \"debug\"\n\n[identity]\nregion = \"US\"\n",
    );

    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );

    state.reload(&path).await.expect("reload applies");
    assert_eq!(*captured.lock().unwrap(), Some(LogLevel::Debug));
}

/// The `[cache]` restart notice is gated on a *non-reloadable* field
/// being set: a `pinned_hashes`-only edit (the section's sole
/// hot-reloadable field) must not trip it, while any other field must.
#[test]
fn cache_notice_gate_ignores_pinned_hashes_only() {
    use decdn_common::config::types::CacheConfig;

    // Only the hot-reloadable field set -> no restart notice.
    let pinned_only = CacheConfig {
        pinned_hashes: Some(vec!["deadbeef".to_string()]),
        ..CacheConfig::default()
    };
    assert!(!cache_has_restart_required_field(&pinned_only));
    // Empty section -> no restart notice.
    assert!(!cache_has_restart_required_field(&CacheConfig::default()));
    // A non-reloadable field set -> notice.
    let with_dir = CacheConfig {
        cache_dir: Some(PathBuf::from("/tmp/decdn-cache")),
        ..CacheConfig::default()
    };
    assert!(cache_has_restart_required_field(&with_dir));
}

/// The `[observability]` restart notice diffs resolved values against
/// startup: an unchanged value or a `log_level`-only edit (hot-reloadable)
/// stays silent, and each changed restart-required field is named.
#[test]
fn observability_restart_notice_names_only_changed_fields() {
    let startup_resolved = seed_resolved(10, LogLevel::Info).observability;
    let startup = StartupObservability::from_resolved(&startup_resolved);

    let unchanged = seed_resolved(10, LogLevel::Debug).observability;
    assert!(observability_restart_required_changes(&startup, &unchanged).is_empty());

    let mut reloaded = seed_resolved(10, LogLevel::Info).observability;
    reloaded.otlp_endpoint = Some("http://collector:4317".to_string());
    reloaded.metrics_port = 9999;
    assert_eq!(
        observability_restart_required_changes(&startup, &reloaded),
        ["metrics_port", "otlp_endpoint"]
    );

    // One field at a time, so a name paired with the wrong comparison fails.
    for field in [
        "log_format",
        "metrics_port",
        "metrics_bind",
        "admin_port",
        "otlp_endpoint",
    ] {
        let mut reloaded = seed_resolved(10, LogLevel::Info).observability;
        match field {
            "log_format" => reloaded.log_format = decdn_common::cli::common::LogFormat::Json,
            "metrics_port" => reloaded.metrics_port = 9999,
            "metrics_bind" => {
                reloaded.metrics_bind = std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
            }
            "admin_port" => reloaded.admin_port = None,
            _ => reloaded.otlp_endpoint = Some("http://collector:4317".to_string()),
        }
        assert_eq!(
            observability_restart_required_changes(&startup, &reloaded),
            [field],
            "changing only {field}"
        );
    }
}

/// SIGHUP with a `[load_shed]` block swaps the live controller's policy:
/// a controller pinned to `resource-pressure` with a single-slot high
/// water mark sheds a second concurrent miss, and after reloading to
/// `always-admit` the same shape of request admits.
#[tokio::test]
async fn load_shed_section_swaps_policy_on_reload() {
    let start = decdn_common::config::ResolvedLoadShed {
        policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
        egress_budget_mbps: 0,
        max_concurrent_serves_high: 1,
        max_concurrent_serves_low: 0,
        per_client_serve_cap: 0,
    };
    let controller = crate::load_shed::LoadShedController::from_config(&start);
    // Occupy the single slot so ResourcePressure would shed a new miss.
    let _held = controller
        .try_admit(
            crate::load_shed::RequestClass::CacheHit,
            alloy::primitives::B256::ZERO,
        )
        .unwrap();
    assert!(
        controller
            .try_admit(
                crate::load_shed::RequestClass::CacheMiss,
                alloy::primitives::B256::from([1u8; 32])
            )
            .is_err(),
        "a full slot must shed a new miss under resource-pressure"
    );

    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), "[load_shed]\npolicy = \"always-admit\"\n");
    let initial = seed_resolved(42, LogLevel::Info);
    let (setter, _captured) = recording_setter();
    let state = RuntimeReloadState::new(
        ObservabilityArgs {
            log_level: None,
            log_format: None,
            metrics_port: None,
            metrics_bind: None,
            admin_port: None,
            otlp_endpoint: None,
        },
        NetworkArgs::default(),
        &initial,
        setter,
    );
    state.attach_load_shed(Some(Arc::clone(&controller)));

    state.reload(&path).await.unwrap();

    // Now always-admit: the previously-shed miss admits.
    assert!(
        controller
            .try_admit(
                crate::load_shed::RequestClass::CacheMiss,
                alloy::primitives::B256::from([2u8; 32])
            )
            .is_ok(),
        "reload to always-admit must let a previously-shed miss through"
    );
}

// ----- [network] validation and diff (#2979) ------------------------------

/// Resolve `toml_body` (a whole config file) for the `[network]` notice, with
/// no observability CLI overrides.
fn network_notice(
    cli: &NetworkArgs,
    toml_body: &str,
) -> anyhow::Result<(ResolvedNetwork, Vec<ConfigNotice>)> {
    let file: FileConfig = toml::from_str(toml_body).unwrap();
    let observability_cli = ObservabilityArgs {
        log_level: None,
        log_format: None,
        metrics_port: None,
        metrics_bind: None,
        admin_port: None,
        otlp_endpoint: None,
    };
    resolve_network_for_notice(cli, &observability_cli, &file)
}

#[test]
fn resolve_network_for_notice_accepts_a_valid_table() {
    let resolved = network_notice(
        &NetworkArgs::default(),
        "[network]\nbind_port = 5555\nexternal_addrs = [\"8.8.8.8:4433\"]\n",
    )
    .unwrap()
    .0;
    assert_eq!(resolved.bind_port, 5555);
    assert_eq!(resolved.external_addrs.len(), 1);
}

/// The CLI/env overrides the node started with keep precedence over the
/// reloaded file, as at startup.
#[test]
fn resolve_network_for_notice_keeps_cli_precedence() {
    let cli = NetworkArgs {
        bind_port: Some(7777),
        relay_url: None,
    };
    let resolved = network_notice(&cli, "[network]\nbind_port = 5555\n")
        .unwrap()
        .0;
    assert_eq!(resolved.bind_port, 7777);
}

/// A reloaded `bind_port` equal to the reloaded `metrics_port` is the clash
/// startup rejects, so the reload reports it.
#[test]
fn resolve_network_for_notice_reports_a_port_clash() {
    let err = network_notice(
        &NetworkArgs::default(),
        "[network]\nbind_port = 7000\n\n[observability]\nmetrics_port = 7000\n",
    )
    .unwrap_err();
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("network.bind_port vs observability.metrics_port"),
        "{rendered}"
    );
}

#[test]
fn network_restart_required_changes_is_empty_when_unchanged() {
    let startup = seed_resolved(10, LogLevel::Info).network;
    let reloaded = network_notice(&NetworkArgs::default(), "[network]\nbind_port = 4433\n")
        .unwrap()
        .0;
    assert!(network_restart_required_changes(&startup, &reloaded).is_empty());
}

#[test]
fn network_restart_required_changes_names_each_changed_field() {
    let startup = seed_resolved(10, LogLevel::Info).network;

    let reloaded = network_notice(&NetworkArgs::default(), "[network]\nbind_port = 5555\n")
        .unwrap()
        .0;
    assert_eq!(
        network_restart_required_changes(&startup, &reloaded),
        vec!["bind_port"]
    );

    let reloaded = network_notice(
        &NetworkArgs::default(),
        "[network]\nexternal_addrs = [\"8.8.8.8:4433\"]\n",
    )
    .unwrap()
    .0;
    assert_eq!(
        network_restart_required_changes(&startup, &reloaded),
        vec!["external_addrs"]
    );

    let reloaded = network_notice(
        &NetworkArgs::default(),
        "[network]\nbind_port = 5555\nrelay_urls = [\"https://relay.example\"]\n\
         external_addrs = [\"8.8.8.8:4433\"]\n",
    )
    .unwrap()
    .0;
    assert_eq!(
        network_restart_required_changes(&startup, &reloaded),
        vec!["bind_port", "relay_urls", "external_addrs"]
    );
}

/// A `[network]` table removed from the file resolves to the defaults, so it
/// is a change against a startup that set non-default values.
#[test]
fn a_removed_network_table_diffs_against_the_defaults() {
    let mut startup = seed_resolved(10, LogLevel::Info).network;
    let reloaded = network_notice(&NetworkArgs::default(), "").unwrap().0;
    assert!(network_restart_required_changes(&startup, &reloaded).is_empty());

    startup.bind_port = 5555;
    assert_eq!(
        network_restart_required_changes(&startup, &reloaded),
        vec!["bind_port"]
    );
}

#[test]
fn network_restart_required_changes_names_a_discovery_change() {
    let startup = seed_resolved(10, LogLevel::Info).network;
    let reloaded = network_notice(
        &NetworkArgs::default(),
        "[network.discovery]\npkarr_url = \"https://pkarr.example\"\n\
         dns_origin = \"dns.example\"\n",
    )
    .unwrap()
    .0;
    assert_eq!(
        network_restart_required_changes(&startup, &reloaded),
        vec!["discovery"]
    );
}

/// `--relay-url` overrides a reloaded `relay_urls` list as at startup: the
/// table is valid, nothing changes, and the override notice comes back for
/// the reload to emit.
#[test]
fn resolve_network_for_notice_returns_the_relay_override_notice() {
    let cli = NetworkArgs {
        bind_port: None,
        relay_url: Some("https://cli-relay.example".to_string()),
    };
    let mut startup = seed_resolved(10, LogLevel::Info).network;
    startup.relay_urls = vec!["https://cli-relay.example".to_string()];
    let (reloaded, notices) = network_notice(
        &cli,
        "[network]\nrelay_urls = [\"https://a.example\", \"https://b.example\"]\n",
    )
    .unwrap();
    assert!(network_restart_required_changes(&startup, &reloaded).is_empty());
    assert_eq!(notices.len(), 1);
    assert_eq!(notices.first().unwrap().field, "network.relay_url");
}

/// The problems name each bad key, and a relay URL's userinfo never reaches
/// them.
#[test]
fn resolve_network_for_notice_names_each_key_redacted() {
    let err = network_notice(
        &NetworkArgs::default(),
        "[network]\nrelay_urls = [\"relay://user:hunter2@bad host\"]\n\
         external_addrs = [\"10.0.0.5:4433\"]\n",
    )
    .unwrap_err();
    let rendered = format!("{err:#}");
    assert!(rendered.contains("network.relay_urls[0]: "), "{rendered}");
    assert!(
        rendered.contains("network.external_addrs[0]: "),
        "{rendered}"
    );
    assert!(!rendered.contains("hunter2"), "{rendered}");
}

// ----- cache.origins hot-reload (#3039) -----

/// Seed `dir` as a filesystem origin root holding one blob derived from
/// `seed`: its `.meta` and its data at `blob.bin`.
fn seed_origin_root(dir: &Path, seed: u8) -> decdn_cache::test_util::MetaObject {
    let data: Vec<u8> = (0..70_000u32)
        .map(|i| u8::try_from(i % 251).unwrap() ^ seed)
        .collect();
    let object = decdn_cache::test_util::meta_object(&data, &["blob.bin"]).unwrap();
    let meta = dir.join(&object.key);
    std::fs::create_dir_all(meta.parent().unwrap()).unwrap();
    std::fs::write(&meta, &object.bytes).unwrap();
    std::fs::write(dir.join("blob.bin"), &data).unwrap();
    object
}

/// A filesystem origin entry over `path` serving namespace 1.
fn fs_origin_entry(path: &Path) -> decdn_common::config::ResolvedOriginEntry {
    decdn_common::config::ResolvedOriginEntry {
        backend: decdn_common::config::ResolvedOrigin::Fs {
            path: path.to_path_buf(),
        },
        namespaces: vec![alloy::primitives::U256::from(1u64)],
    }
}

/// A `[[cache.origins]]` file body with one filesystem entry per path, each
/// serving namespace 1.
fn origins_toml(paths: &[&Path]) -> String {
    use std::fmt::Write as _;

    let mut body = String::new();
    for path in paths {
        let _ = write!(
            body,
            "[[cache.origins]]\nkind = \"fs\"\npath = \"{}\"\nnamespaces = [1]\n",
            path.display()
        );
    }
    body
}

/// A reload state with an engine attached over `entries`, as the runtime
/// brings them up: each backend built once, the engine opened over them,
/// and the list seeded with `attach_origins`.
async fn origins_state(
    entries: Vec<decdn_common::config::ResolvedOriginEntry>,
) -> (
    RuntimeReloadState,
    decdn_cache::CacheEngine,
    tempfile::TempDir,
) {
    let initial = seed_resolved(10, LogLevel::Info);
    let state = denylist_state(&initial);
    let mut built = Vec::new();
    for entry in entries {
        let backend = crate::runtime::build_origin(&entry.backend, decdn_cache::DEFAULT_USER_AGENT)
            .await
            .unwrap();
        built.push(BuiltOrigin { entry, backend });
    }
    let tmp = tempfile::tempdir().unwrap();
    let engine = decdn_cache::CacheEngine::open(
        tmp.path(),
        built.iter().map(BuiltOrigin::root).collect(),
        16,
    )
    .await
    .unwrap();
    state.attach_cache(Some(engine.clone()));
    state.attach_origins(built);
    (state, engine, tmp)
}

/// The backends the reload state holds as running, in order.
fn running_backends(state: &RuntimeReloadState) -> Vec<Arc<dyn decdn_cache::Origin>> {
    state
        .origins
        .current
        .lock()
        .unwrap()
        .iter()
        .map(|built| Arc::clone(&built.backend))
        .collect()
}

/// A reload that adds an origin store makes the engine serve a hash only the
/// new store holds, with no restart.
#[tokio::test]
async fn reload_adds_an_origin_the_engine_serves_from() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let object = seed_origin_root(b.path(), 3);
    let (state, engine, _tmp) = origins_state(vec![fs_origin_entry(a.path())]).await;
    let any = decdn_cache::origin::ANY_NAMESPACE;
    assert_eq!(
        engine.origin_presence(object.hash, any).await,
        decdn_cache::OriginPresence::Absent
    );

    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), &origins_toml(&[a.path(), b.path()]));
    state.reload(&path).await.expect("reload succeeds");

    assert_eq!(
        engine.origin_presence(object.hash, any).await,
        decdn_cache::OriginPresence::Present(object.size)
    );
    assert_eq!(running_backends(&state).len(), 2);
}

/// A new origin whose backend fails to build aborts the whole reload: the
/// previous origin list stands, every other section keeps its previous
/// value, and the error names the entry.
#[tokio::test]
async fn reload_with_an_origin_that_fails_to_build_keeps_everything() {
    let a = tempfile::tempdir().unwrap();
    let object = seed_origin_root(a.path(), 4);
    let (state, engine, _tmp) = origins_state(vec![fs_origin_entry(a.path())]).await;
    let before = running_backends(&state);
    let missing = a.path().join("no-such-store");

    let h = make_hex_hash(9);
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        &format!(
            "[content]\ndenied_hashes = [\"{h}\"]\n{}",
            origins_toml(&[a.path(), &missing])
        ),
    );
    let err = state.reload(&path).await.expect_err("the reload aborts");
    assert!(
        format!("{err:#}").contains("cache.origins[1]"),
        "the error names the entry: {err:#}"
    );

    let after = running_backends(&state);
    assert_eq!(after.len(), 1, "the previous list stands");
    assert!(Arc::ptr_eq(before.first().unwrap(), after.first().unwrap()));
    assert!(
        !engine.is_denied(decdn_cache::Hash::from_str(&h).unwrap()),
        "the denylist keeps its previous value"
    );
    assert_eq!(
        engine
            .origin_presence(object.hash, decdn_cache::origin::ANY_NAMESPACE)
            .await,
        decdn_cache::OriginPresence::Present(object.size),
        "the engine still serves the previous origin"
    );
}

/// A reload whose origin list equals the running one reuses each running
/// backend rather than building it again, and the engine keeps that root.
#[tokio::test]
async fn reload_with_an_unchanged_origin_list_reuses_the_backend() {
    let a = tempfile::tempdir().unwrap();
    let (state, _engine, _tmp) = origins_state(vec![fs_origin_entry(a.path())]).await;
    let before = running_backends(&state);

    let text = reload_capturing_log(&state, &origins_toml(&[a.path()])).await;

    let after = running_backends(&state);
    assert_eq!(after.len(), 1);
    assert!(
        Arc::ptr_eq(before.first().unwrap(), after.first().unwrap()),
        "the running backend is reused"
    );
    let applied = text
        .lines()
        .find(|line| line.contains("origins_kept="))
        .unwrap_or_else(|| panic!("no origins swap line in:\n{text}"));
    assert!(applied.contains("origins_kept=1"), "{applied}");
    assert!(applied.contains("origins_added=0"), "{applied}");
    assert!(applied.contains("origins_removed=0"), "{applied}");
}

/// A reload that adds a valid origin but carries an invalid value in another
/// section aborts whole: the origin list stays as it was.
#[tokio::test]
async fn reload_with_a_valid_origin_and_an_invalid_section_keeps_the_origins() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let object = seed_origin_root(b.path(), 5);
    let (state, engine, _tmp) = origins_state(vec![fs_origin_entry(a.path())]).await;

    let dir = tempfile::tempdir().unwrap();
    let path = write_config(
        dir.path(),
        &format!(
            "[load_shed]\npolicy = \"no-such-policy\"\n{}",
            origins_toml(&[a.path(), b.path()])
        ),
    );
    let err = state.reload(&path).await.expect_err("the reload aborts");
    assert!(format!("{err:#}").contains("load_shed.policy"), "{err:#}");

    assert_eq!(
        running_backends(&state).len(),
        1,
        "the origins stay unapplied"
    );
    assert_eq!(
        engine
            .origin_presence(object.hash, decdn_cache::origin::ANY_NAMESPACE)
            .await,
        decdn_cache::OriginPresence::Absent,
        "the engine does not serve the new origin"
    );
}

/// Collects a `fmt` subscriber's output so a test can read the logged text.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Reload an origin-less node, with an engine attached and no origin, from a
/// file of `body`, and return the log the reload wrote.
async fn reload_origin_less_node(body: &str) -> String {
    let (state, _engine, _tmp) = origins_state(Vec::new()).await;
    reload_capturing_log(&state, body).await
}

/// Reload `state` from a file of `body`, and return the log the reload wrote.
async fn reload_capturing_log(state: &RuntimeReloadState, body: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(dir.path(), body);
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        state.reload(&path).await.expect("reload succeeds");
    }
    String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
}

/// A reload that gives an origin-less node its first origin warns that the
/// role-derived defaults keep their startup value, naming each one the file
/// leaves unset.
#[tokio::test]
async fn reload_adding_the_first_origin_warns_about_role_derived_defaults() {
    let a = tempfile::tempdir().unwrap();
    let text = reload_origin_less_node(&origins_toml(&[a.path()])).await;
    let warning = text
        .lines()
        .find(|line| line.contains("keep their startup value until a restart"))
        .unwrap_or_else(|| panic!("no role-derived warning in:\n{text}"));
    assert!(warning.contains("WARN"), "{warning}");
    assert!(
        warning.contains("cache.node_to_node_pull_through_enabled"),
        "{warning}"
    );
    assert!(
        warning.contains("cache.relay_foreign_namespaces"),
        "{warning}"
    );
}

/// A field the file sets is the operator's value, not role-derived, so the
/// warning leaves it out, and says nothing when the file sets both.
#[tokio::test]
async fn reload_adding_the_first_origin_skips_fields_the_file_sets() {
    let a = tempfile::tempdir().unwrap();
    let one = reload_origin_less_node(&format!(
        "[cache]\nrelay_foreign_namespaces = false\n{}",
        origins_toml(&[a.path()])
    ))
    .await;
    let warning = one
        .lines()
        .find(|line| line.contains("keep their startup value until a restart"))
        .unwrap_or_else(|| panic!("no role-derived warning in:\n{one}"));
    assert!(
        warning.contains("cache.node_to_node_pull_through_enabled"),
        "{warning}"
    );
    assert!(
        !warning.contains("cache.relay_foreign_namespaces"),
        "{warning}"
    );

    let both = reload_origin_less_node(&format!(
        "[cache]\nrelay_foreign_namespaces = false\nnode_to_node_pull_through_enabled = false\n{}",
        origins_toml(&[a.path()])
    ))
    .await;
    assert!(
        !both.contains("keep their startup value until a restart"),
        "{both}"
    );
}

/// `[cache.origin]` and `[[cache.origins]]` are hot-reloadable, so a file
/// that sets only them draws no restart notice.
#[test]
fn origins_are_not_restart_required() {
    use decdn_common::config::types::CacheConfig;

    let file: FileConfig = toml::from_str(&origins_toml(&[Path::new("/srv/dist")])).unwrap();
    let cache = file.cache.unwrap_or_default();
    assert!(!cache_has_restart_required_field(&cache));
    assert!(!cache_has_restart_required_field(&CacheConfig::default()));
}
