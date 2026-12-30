use super::*;
use crate::dht::attestation::test_support::{ORIGIN, attest, verifier};
use crate::dht::participating_set::{AllParticipating, ConfigParticipatingSet};
use std::collections::HashSet as StdHashSet;

fn nid(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 32])
}
fn h(byte: u8) -> Hash {
    Hash::from_bytes([byte; 32])
}
/// Wrap test nodes in `CloserNodes` (all test inputs are within cap).
fn closer(nodes: Vec<NodeId>) -> decdn_protocol::dht::CloserNodes {
    decdn_protocol::dht::CloserNodes::try_new(nodes)
        .expect("test closer_nodes within MAX_CLOSER_NODES")
}
fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("test literal is non-zero")
}
/// A one-block-full `Coverage`, used by every test that doesn't care
/// about the specific coverage value.
fn cov() -> Coverage {
    Coverage::full(1)
}
/// A wire `Provider` for `node` with `cov()` and a valid attestation for
/// `h(0)`, the target every fold test looks up.
fn provider(node: NodeId) -> decdn_protocol::dht::Provider {
    decdn_protocol::dht::Provider {
        node,
        coverage: cov(),
        attestation: attest([0; 32]),
    }
}

#[test]
fn filter_xor_closer_drops_at_or_beyond_responder_distance() {
    // target = 0x00…00. Distance from peer X is just X itself.
    let target = h(0);
    let responder = nid(0x10);
    // 0x05/0x01 closer; 0x10 equal → drop; 0x20 further → drop.
    let input = vec![nid(0x05), nid(0x10), nid(0x20), nid(0x01)];
    let kept = filter_xor_closer(input, &target, &responder);
    let kept_set: StdHashSet<NodeId> = kept.into_iter().collect();
    assert_eq!(kept_set, StdHashSet::from([nid(0x05), nid(0x01)]));
}

#[test]
fn filter_participating_drops_non_participating() {
    let mut participating = StdHashSet::new();
    participating.insert(nid(1));
    participating.insert(nid(3));
    let set: Arc<dyn ParticipatingSet> = Arc::new(ConfigParticipatingSet::new(participating));
    let input = vec![nid(1), nid(2), nid(3), nid(4)];
    let kept = filter_participating(input, set.as_ref());
    assert_eq!(kept, vec![nid(1), nid(3)]);
}

#[test]
fn filter_negative_cache_drops_only_active_pairs_for_target() {
    let cache = NegativeCandidateCache::new();
    let target = h(0xAA);
    cache.record_failure(nid(1), target);
    cache.record_failure(nid(2), h(0xBB)); // different target → no effect

    let input = vec![nid(1), nid(2), nid(3)];
    let kept = filter_negative_cache(input, &target, &cache);
    assert_eq!(kept, vec![nid(2), nid(3)]);
}

#[test]
fn lookup_state_pick_returns_closest_alpha_marks_queried() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let target = h(0);
    let cfg = LookupConfig {
        alpha: nz(2),
        k: nz(20),
        round_timeout: Duration::from_secs(1),
        final_batch: true,
    };
    let mut state = LookupState::new(&routing, &AllParticipating, &target, nid(0xFF), cfg);
    state.add_candidate(nid(0x10));
    state.add_candidate(nid(0x02));
    state.add_candidate(nid(0x40));

    let first = state.pick_round_batch(2);
    assert_eq!(first, vec![nid(0x02), nid(0x10)]);
    let second = state.pick_round_batch(2);
    assert_eq!(second, vec![nid(0x40)]);
    let third = state.pick_round_batch(2);
    assert!(third.is_empty());
}

#[test]
fn lookup_state_add_candidate_tracks_strictly_closer() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let target = h(0);
    let cfg = LookupConfig::default();
    let mut state = LookupState::new(&routing, &AllParticipating, &target, nid(0xFF), cfg);

    // best_queried_distance starts at 0xFF…FF, so any peer wins.
    assert!(state.add_candidate(nid(0x80)));
    let _ = state.pick_round_batch(DEFAULT_ALPHA.get());
    assert!(state.add_candidate(nid(0x40)));
    // 0xC0 is further than 0x80, so not strictly closer.
    assert!(!state.add_candidate(nid(0xC0)));
}

#[test]
fn lookup_state_record_provider_dedupes() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let cfg = LookupConfig::default();
    let mut state = LookupState::new(&routing, &AllParticipating, &h(0), nid(0xFF), cfg);
    state.record_provider(nid(1), cov());
    state.record_provider(nid(2), cov());
    state.record_provider(nid(1), cov());
    let providers_in_order: Vec<NodeId> = state.providers.keys().copied().collect();
    assert_eq!(providers_in_order, vec![nid(1), nid(2)]);
}

#[test]
fn into_randomised_providers_truncates_to_k_and_shuffles() {
    // With 20 providers truncated to 10, a real Fisher-Yates
    // yields ~16 distinct orderings across 16 runs (the sample
    // space is 20!/10! ≈ 6.7e11, collisions are negligible).
    // A 1-or-2-element-cycle shuffle yields ≤ 6 orderings; a
    // fully degenerate (identity) shuffle yields 1. Threshold
    // of 8 catches both classes while leaving margin for a
    // real-but-unlucky shuffle to pass.
    let canonical = (1u8..=20).map(nid).collect::<Vec<_>>();
    let mut seen_orderings: StdHashSet<Vec<NodeId>> = StdHashSet::new();
    for _ in 0..16 {
        let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
        let cfg = LookupConfig {
            alpha: nz(3),
            k: nz(10),
            round_timeout: Duration::from_secs(1),
            final_batch: true,
        };
        let mut state = LookupState::new(&routing, &AllParticipating, &h(0), nid(0xFF), cfg);
        for &p in &canonical {
            state.record_provider(p, cov());
        }
        let out = state.into_lookup().providers;
        assert_eq!(out.len(), 10);
        assert!(
            out.iter().all(|(p, _)| canonical.contains(p)),
            "shuffle invented elements not in the canonical set"
        );
        let ids: Vec<NodeId> = out.into_iter().map(|(p, _)| p).collect();
        seen_orderings.insert(ids);
    }
    assert!(
        seen_orderings.len() >= 8,
        "providers produced fewer than 8 distinct orderings across 16 runs — \
         shuffle is degenerate or only permutes a tiny prefix"
    );
}

/// ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup) mandates that the
/// negative-cache filter applies only to `providers`, never `closer_nodes`. A peer that
/// previously denied holding `target` may still legitimately
/// route towards it, so dropping it from `closer_nodes` would
/// silently strand lookups whose only path passes through that
/// peer. Pin the asymmetry against a future "tidy-up" that
/// extends Filter-3 to both fields.
#[test]
fn fold_response_negative_cache_does_not_drop_closer_nodes() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let target = h(0);
    let cfg = LookupConfig::default();
    let mut state = LookupState::new(&routing, &AllParticipating, &target, nid(0xFF), cfg);

    let participating: StdHashSet<NodeId> = [nid(0x05), nid(0x10), nid(0x20)].into_iter().collect();
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));

    let cache = NegativeCandidateCache::new();
    // Both 0x05 and 0x10 are flagged negative for `target`.
    cache.record_failure(nid(0x05), target);
    cache.record_failure(nid(0x10), target);

    // Responder 0x20 returns 0x05 + 0x10 in BOTH fields. Per
    // ADR 022 § FIND_VALUE Flow (Cache Miss → DHT Lookup) only `providers` is
    // filtered.
    let resp = decdn_protocol::dht::FindValueResponse {
        hash: target,
        providers: vec![provider(nid(0x05)), provider(nid(0x10))],
        closer_nodes: closer(vec![nid(0x05), nid(0x10)]),
    };
    fold_response(
        &target,
        participating_set.as_ref(),
        &verifier(),
        &cache,
        resp,
        nid(0x20),
        &mut state,
    );

    // Providers were dropped by Filter 3.
    assert_eq!(state.providers.len(), 0);
    // Closer_nodes survived — they appear as candidates.
    assert!(state.candidates.values().any(|v| v == &nid(0x05)));
    assert!(state.candidates.values().any(|v| v == &nid(0x10)));
}

/// Filter 4: a provider whose attestation does not recover to a seated
/// origin is dropped, and the drop is counted. A valid attestation names its
/// origin even when filter 3 drops the provider, so a stale record still
/// routes the fallback to its origin.
#[test]
fn fold_response_drops_unattested_providers_and_keeps_their_origins() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let target = h(0);
    let mut state = LookupState::new(
        &routing,
        &AllParticipating,
        &target,
        nid(0xFF),
        LookupConfig::default(),
    );
    let cache = NegativeCandidateCache::new();
    cache.record_failure(nid(0x03), target);

    let unattested = decdn_protocol::dht::Provider {
        attestation: attest([9; 32]),
        ..provider(nid(0x02))
    };
    let resp = decdn_protocol::dht::FindValueResponse {
        hash: target,
        providers: vec![provider(nid(0x01)), unattested, provider(nid(0x03))],
        closer_nodes: closer(Vec::new()),
    };
    let folded = fold_response(
        &target,
        &AllParticipating,
        &verifier(),
        &cache,
        resp,
        nid(0x40),
        &mut state,
    );

    assert_eq!(folded.dropped, 1, "one attestation signs another hash");
    let providers: Vec<NodeId> = state.providers.keys().copied().collect();
    assert_eq!(providers, vec![nid(0x01)], "0x03 is negative-cached");
    assert_eq!(state.into_lookup().origins, vec![ORIGIN.address()]);
}

/// A round can surface providers while no candidate is strictly
/// closer than the current best. `fold_response` must still fold
/// the providers into state, and the convergence signal it
/// returns is independent of provider presence.
#[test]
fn fold_response_records_providers_even_when_no_closer_node() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let target = h(0);
    let cfg = LookupConfig::default();
    let mut state = LookupState::new(&routing, &AllParticipating, &target, nid(0xFF), cfg);

    let participating: StdHashSet<NodeId> = [nid(0x05), nid(0x07)].into_iter().collect();
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));
    let cache = NegativeCandidateCache::new();

    // Responder at 0x05 returns provider 0x07 and a closer_node
    // 0x07 that is NOT strictly closer than the responder
    // (0x07 > 0x05 in XOR to target=0x00), so Filter 1 drops it.
    let resp = decdn_protocol::dht::FindValueResponse {
        hash: target,
        providers: vec![provider(nid(0x07))],
        closer_nodes: closer(vec![nid(0x07)]),
    };
    let observed_closer = fold_response(
        &target,
        participating_set.as_ref(),
        &verifier(),
        &cache,
        resp,
        nid(0x05),
        &mut state,
    )
    .observed_closer;

    assert!(!observed_closer, "no candidate was strictly closer");
    assert_eq!(state.providers.len(), 1, "provider must still be folded");
    assert!(state.providers.contains_key(&nid(0x07)));
}

/// Drives F1 + F2 + F3 + `LookupState`'s self-filter on a single
/// response. The per-filter tests cover each in isolation; this
/// one defends against filter-reorder, short-circuit-on-empty,
/// or wrong-field-routing regressions that none of the unit
/// tests would individually catch.
#[test]
fn fold_response_all_filters_compose() {
    // target = 0x00, requester = 0x01 (so self appears strictly
    // closer than the responder 0x40 and would survive F1 if
    // the self-filter weren't running). Participants include only
    // the would-be survivors plus requester / responder.
    let target = h(0x00);
    let requester = nid(0x01);
    let responder = nid(0x40);

    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let cfg = LookupConfig::default();
    let mut state = LookupState::new(&routing, &AllParticipating, &target, requester, cfg);

    let participating: StdHashSet<NodeId> = [requester, responder, nid(0x10), nid(0x12)]
        .into_iter()
        .collect();
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));

    // (nid(0x10), target) flagged negative — should drop from
    // providers but NOT from closer_nodes.
    let cache = NegativeCandidateCache::new();
    cache.record_failure(nid(0x10), target);

    let resp = decdn_protocol::dht::FindValueResponse {
        hash: target,
        // providers: [self, non-participating, neg-cached, survivor]
        providers: vec![
            provider(requester),
            provider(nid(0x05)),
            provider(nid(0x10)),
            provider(nid(0x12)),
        ],
        // closer_nodes: [self, non-participating, neg-cached (kept!),
        //                not-strictly-closer (0x80 > 0x40),
        //                survivor]
        closer_nodes: closer(vec![requester, nid(0x05), nid(0x10), nid(0x80), nid(0x12)]),
    };
    fold_response(
        &target,
        participating_set.as_ref(),
        &verifier(),
        &cache,
        resp,
        responder,
        &mut state,
    );

    // Providers: F2 drops 0x05, F3 drops 0x10, self-filter
    // drops requester → only 0x12 survives.
    let providers: Vec<NodeId> = state.providers.keys().copied().collect();
    assert_eq!(providers, vec![nid(0x12)]);

    // Closer_nodes: F1 drops 0x80, F2 drops 0x05, self-filter
    // drops requester → 0x10 (negative-cached but allowed here)
    // and 0x12 survive.
    let mut candidates: Vec<NodeId> = state.candidates.values().copied().collect();
    candidates.sort_unstable();
    assert_eq!(candidates, vec![nid(0x10), nid(0x12)]);
}

/// Only a peer that names a provider this node can pull from keeps the lookup
/// from widening. The requester's own records, a peer that names the requester
/// itself, and one that names a negative-cached holder do not.
#[test]
fn only_a_usable_provider_from_a_peer_counts_as_named() {
    let target = h(0);
    let (requester, peer) = (nid(0xFF), nid(0x40));
    let (holder, refused) = (nid(0x05), nid(0x06));
    let cache = NegativeCandidateCache::new();
    cache.record_failure(refused, target);
    for (responder, named, expected) in [
        (requester, holder, false),
        (peer, requester, false),
        (peer, refused, false),
        (peer, holder, true),
    ] {
        let mut state = LookupState::new(
            &Arc::new(Mutex::new(RoutingTable::new(requester))),
            &AllParticipating,
            &target,
            requester,
            LookupConfig::default(),
        );
        let resp = decdn_protocol::dht::FindValueResponse {
            hash: target,
            providers: vec![provider(named)],
            closer_nodes: closer(Vec::new()),
        };
        fold_response(
            &target,
            &AllParticipating,
            &verifier(),
            &cache,
            resp,
            responder,
            &mut state,
        );
        assert_eq!(
            state.peer_named_provider, expected,
            "{responder} names {named}"
        );
    }
}

/// `have_enough_providers` is `>= k`, not `> k`. Pin the
/// boundary so a regression at the comparison ships red.
#[test]
fn have_enough_providers_is_inclusive_at_k() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let cfg = LookupConfig {
        alpha: nz(3),
        k: nz(2),
        round_timeout: Duration::from_secs(1),
        final_batch: true,
    };
    let mut state = LookupState::new(&routing, &AllParticipating, &h(0), nid(0xFF), cfg);
    assert!(!state.have_enough_providers());
    state.record_provider(nid(1), cov());
    assert!(!state.have_enough_providers());
    state.record_provider(nid(2), cov());
    assert!(state.have_enough_providers());
    state.record_provider(nid(3), cov());
    assert!(state.have_enough_providers());
}

/// `add_candidate` and `record_provider` reject `requester_id`
/// even if the wire layer somehow let it through. The self-
/// filter lives on `LookupState` itself (not in
/// `process_response`) precisely so this can't regress.
#[test]
fn lookup_state_rejects_self_in_candidates_and_providers() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let cfg = LookupConfig::default();
    let me = nid(0xAA);
    let mut state = LookupState::new(&routing, &AllParticipating, &h(0), me, cfg);

    // Both methods silently no-op for self.
    assert!(!state.add_candidate(me));
    assert!(state.candidates.is_empty());
    state.record_provider(me, cov());
    assert!(state.providers.is_empty());

    // Non-self still flows through.
    assert!(state.add_candidate(nid(0x42)));
    state.record_provider(nid(0x43), cov());
    assert_eq!(state.candidates.len(), 1);
    assert_eq!(state.providers.len(), 1);
}

/// A peer whose dial timed out within the cooldown is left out of the seed
/// and is not added from a `closer_nodes` answer; the span count names both
/// skips (#2532).
#[test]
fn lookup_state_skips_cooling_peers_from_the_seed_and_from_responses() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    {
        let mut t = routing.lock().expect("fresh mutex");
        t.insert(nid(0x02));
        t.insert(nid(0x10));
        assert!(t.mark_unreachable(nid(0x02), Instant::now()));
    }
    let target = h(0);
    let mut state = LookupState::new(
        &routing,
        &AllParticipating,
        &target,
        nid(0xFF),
        LookupConfig::default(),
    );
    assert_eq!(
        state.pick_round_batch(DEFAULT_ALPHA.get()),
        vec![nid(0x10)],
        "the seed leaves out the cooling peer, closest or not"
    );
    assert!(
        !state.add_candidate(nid(0x02)),
        "a closer_nodes entry naming the cooling peer is not a candidate"
    );
    assert!(state.pick_round_batch(DEFAULT_ALPHA.get()).is_empty());
    assert_eq!(state.cooling_skipped, 2);
}

/// Cooling peers nearer the target than the seed count do not crowd a live
/// peer out of the seed: the seed is the nearest peers that are not cooling.
/// With α = 3 the seed count is 12; twelve cooling peers sit nearer the target
/// than the one live peer, and the live peer is still the whole seed.
#[test]
fn lookup_state_seed_is_the_nearest_peers_that_are_not_cooling() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    let live = nid(0x20);
    {
        let mut t = routing.lock().expect("fresh mutex");
        let now = Instant::now();
        for byte in 0x01..=0x0C {
            t.insert(nid(byte));
            assert!(t.mark_unreachable(nid(byte), now));
        }
        t.insert(live);
    }
    let target = h(0);
    let cfg = LookupConfig::default();
    assert_eq!(
        cfg.alpha.get() * 4,
        12,
        "the scenario is sized to the seed count"
    );
    let mut state = LookupState::new(&routing, &AllParticipating, &target, nid(0xFF), cfg);
    assert_eq!(
        state.pick_round_batch(DEFAULT_ALPHA.get()),
        vec![live],
        "the live peer seeds the lookup although twelve cooling peers are nearer"
    );
}

/// A peer that a `closer_nodes` answer named, and that is in no bucket, can
/// still be cooling: its dial timed out in an earlier lookup. The response
/// filter rejects it like a table peer.
#[test]
fn lookup_state_rejects_a_cooling_referral_that_is_not_in_the_table() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    {
        let mut t = routing.lock().expect("fresh mutex");
        t.insert(nid(0x10));
        assert!(!t.contains(&nid(0x02)));
        assert!(t.mark_unreachable(nid(0x02), Instant::now()));
    }
    let target = h(0);
    let mut state = LookupState::new(
        &routing,
        &AllParticipating,
        &target,
        nid(0xFF),
        LookupConfig::default(),
    );
    assert_eq!(state.pick_round_batch(DEFAULT_ALPHA.get()), vec![nid(0x10)]);
    assert!(!state.add_candidate(nid(0x02)));
    assert_eq!(state.cooling_skipped, 1);
}

/// A lapsed cooldown no longer skips the peer: the snapshot is taken at the
/// start of the lookup, from the table's clock.
#[test]
fn lookup_state_seeds_a_peer_whose_cooldown_lapsed() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0))));
    {
        let mut t = routing.lock().expect("fresh mutex");
        t.insert(nid(0x02));
        let long_ago = Instant::now()
            .checked_sub(crate::dht::routing::DIAL_FAILURE_COOLDOWN + Duration::from_secs(1))
            .expect("the process clock is past one cooldown");
        assert!(t.mark_unreachable(nid(0x02), long_ago));
    }
    let target = h(0);
    let mut state = LookupState::new(
        &routing,
        &AllParticipating,
        &target,
        nid(0xFF),
        LookupConfig::default(),
    );
    assert_eq!(state.pick_round_batch(DEFAULT_ALPHA.get()), vec![nid(0x02)]);
    assert_eq!(state.cooling_skipped, 0);
}

/// The first round and the final batch together ask the whole seed, so a
/// converged lookup reaches every candidate the routing table gave it.
#[test]
fn the_final_batch_and_the_first_round_cover_the_seed() {
    let routing = Arc::new(Mutex::new(RoutingTable::new(nid(0xFF))));
    for b in 1u8..=20 {
        routing.lock().expect("fresh mutex").insert(nid(b));
    }
    let mut state = LookupState::new(
        &routing,
        &AllParticipating,
        &h(0),
        nid(0xFF),
        LookupConfig::default(),
    );
    let alpha = DEFAULT_ALPHA.get();
    assert_eq!(state.pick_round_batch(alpha).len(), alpha);
    let last = state.pick_round_batch(alpha * FINAL_BATCH_ROUNDS);
    assert_eq!(last, (4u8..=12).map(nid).collect::<Vec<_>>());
    assert!(state.candidates.is_empty());
}
