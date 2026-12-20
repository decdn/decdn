use super::*;

/// The resolved fields land in their own slots, and not a default. The
/// exhaustive `Resolved*` literals and the exhaustive pattern make a field added
/// on either side a compile error here until this test pins it.
#[test]
fn resolved_config_reaches_the_engine_config() {
    let dht = RateLimitConfig::from(&decdn_common::config::ResolvedDht {
        per_peer_rate_per_sec: 11.0,
        per_peer_burst: 22,
        max_tracked_per_peer: 88,
    });
    let serve = RateLimitConfig::from(&decdn_common::config::ResolvedServe {
        per_peer_rate_per_sec: 11.0,
        per_peer_burst: 22,
        max_tracked_per_peer: 88,
    });
    for RateLimitConfig {
        per_peer_rate_per_sec,
        per_peer_burst,
        max_tracked_per_peer,
    } in [dht, serve]
    {
        assert_eq!(per_peer_rate_per_sec, 11.0);
        assert_eq!(per_peer_burst, 22);
        assert_eq!(max_tracked_per_peer, 88);
    }
}

/// Counts nothing.
struct NoMetrics;

impl RateLimitMetricsSink for NoMetrics {
    fn rejected(&self) {}
    fn prune_sweep_per_peer(&self) {}
    fn set_tracked_per_peer(&self, _n: usize) {}
}

/// A `NodeId` costs nothing, so no number of peers that flood may refuse
/// another one. Under the default settings of both protocols, 60 peers each
/// spend their whole bucket and are refused, and a new peer still gets every
/// token of its own.
#[test]
fn a_flood_of_peers_leaves_another_peer_its_whole_bucket() {
    for cfg in [
        RateLimitConfig::from(&decdn_common::config::ResolvedDht::default()),
        RateLimitConfig::from(&decdn_common::config::ResolvedServe::default()),
    ] {
        let limiter = PeerRateLimiter::new(&cfg, Arc::new(NoMetrics));
        // A bucket earns tokens while the test drains it, so drain it until it
        // refuses.
        for flooder in 1..=60u8 {
            let peer = NodeId::from_bytes([flooder; 32]);
            let admitted = (0..cfg.per_peer_burst.saturating_mul(10))
                .take_while(|_| limiter.check(&peer).is_ok())
                .count();
            assert!(admitted >= usize::try_from(cfg.per_peer_burst).unwrap());
            assert!(
                admitted < usize::try_from(cfg.per_peer_burst).unwrap() * 10,
                "the flooder is refused in the end"
            );
        }
        let honest = NodeId::from_bytes([0xFF; 32]);
        for _ in 0..cfg.per_peer_burst {
            assert_eq!(limiter.check(&honest), Ok(()));
        }
    }
}

/// `RateLimitConfig::default()` must stay equal to the DHT resolved
/// defaults, as this module's docs claim (the engine `Default` is
/// documented as "the ADR 022 DHT values").
///
/// The two live in different crates with no shared constant, so nothing but
/// this test ties them together. Drift would mean every fixture that builds
/// a limiter from `RateLimitConfig::default()` silently exercises a
/// configuration the resolver never produces.
#[test]
fn dht_default_matches_engine_default() {
    let from_resolved = RateLimitConfig::from(&decdn_common::config::ResolvedDht::default());
    let engine = RateLimitConfig::default();
    assert_eq!(
        engine.per_peer_rate_per_sec,
        from_resolved.per_peer_rate_per_sec
    );
    assert_eq!(engine.per_peer_burst, from_resolved.per_peer_burst);
    assert_eq!(
        engine.max_tracked_per_peer,
        from_resolved.max_tracked_per_peer
    );
}

/// A panic inside the guarded section must still release the single-flight
/// flag via `Drop`. Without this, a single panic inside `retain_recent` would
/// permanently disable the prune codepath for the lifetime of the process
/// — the unbounded-keyspace failure #645 exists to prevent.
#[test]
fn prune_guard_resets_flag_on_panic() {
    let flag = AtomicBool::new(false);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert!(
            flag.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        );
        let _guard = PruneGuard(&flag);
        panic!("simulated panic inside retain_recent");
    }));
    assert!(result.is_err(), "panic was caught");
    assert!(
        !flag.load(Ordering::Acquire),
        "PruneGuard::drop must release the flag during unwind"
    );
}
