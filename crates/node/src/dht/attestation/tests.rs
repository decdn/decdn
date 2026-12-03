use std::sync::Arc;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use decdn_protocol::{
    DEFAULT_ATTESTATION_TTL_SEC, MAX_ATTESTATION_FUTURE_SKEW_US, MAX_ATTESTATION_TTL_SEC,
    MIN_ATTESTATION_TTL_SEC,
};

use super::test_support::{NAMESPACE, ORIGIN, attest, attest_at, domain, registered, verifier};
use super::*;
use crate::dht::seated_origins::SeatedOriginSet;

const NOW: u64 = 1_800_000_000_000_000;

fn sign(ns: U256, timestamp_us: u64, ttl_sec: u32) -> OriginAttestation {
    sign_attestation(&*ORIGIN, &domain(), [7; 32], ns, timestamp_us, ttl_sec).unwrap()
}

#[test]
fn a_seated_origins_attestation_is_valid_for_its_hash() {
    let hash = [7; 32];
    assert_eq!(
        verifier().verify(hash, &attest(hash)),
        Some(ORIGIN.address())
    );
}

#[test]
fn an_attestation_does_not_carry_to_another_hash() {
    let att = attest([7; 32]);
    assert_ne!(
        verifier().recover([8; 32], &att),
        Some(ORIGIN.address()),
        "the hash is part of the signed body"
    );
    assert_eq!(verifier().verify([8; 32], &att), None);
}

#[test]
fn an_unseated_signer_attests_nothing() {
    let other = PrivateKeySigner::random();
    let hash = [7; 32];
    let att = sign_attestation(
        &other,
        &domain(),
        hash,
        NAMESPACE,
        NOW,
        DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert_eq!(verifier().recover(hash, &att), Some(other.address()));
    assert_eq!(verifier().verify_at(hash, &att, NOW), None);
}

/// A seat outlives its operator's registration until someone prunes it, so
/// a seated signer outside the registered set attests nothing (#2851), and
/// one that leaves the registered set stops attesting at the next check.
#[test]
fn a_seated_signer_outside_the_registered_set_attests_nothing() {
    let seated = Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())]));
    let unregistered = AttestationVerifier::new(seated.clone(), registered([]), domain());
    let att = sign(NAMESPACE, NOW, DEFAULT_ATTESTATION_TTL_SEC);
    assert_eq!(unregistered.verify_at([7; 32], &att, NOW), None);
    assert!(!unregistered.may_attest(NAMESPACE, &ORIGIN.address()));
    assert!(!unregistered.may_attest_any(&ORIGIN.address()));

    // Leaving the registered set cancels at the next check.
    let bindings = Arc::new(RwLock::new(HashMap::from([(
        ORIGIN.address(),
        NodeId::from_bytes([9; 32]),
    )])));
    let live = AttestationVerifier::new(
        seated,
        RegisteredOperators::new(Arc::clone(&bindings)),
        domain(),
    );
    assert_eq!(live.verify_at([7; 32], &att, NOW), Some(ORIGIN.address()));
    bindings.write().unwrap().clear();
    assert_eq!(live.verify_at([7; 32], &att, NOW), None);
}

/// An origin registers with no deposit and never participates, so a
/// registered, seated signer attests although no participating set holds its
/// `NodeId`.
#[test]
fn a_registered_origin_attests_without_participating() {
    let seated = Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())]));
    let v = AttestationVerifier::new(seated, registered([ORIGIN.address()]), domain());
    let att = sign(NAMESPACE, NOW, DEFAULT_ATTESTATION_TTL_SEC);
    assert_eq!(v.verify_at([7; 32], &att, NOW), Some(ORIGIN.address()));
    assert!(v.may_attest_any(&ORIGIN.address()));
}

/// A seated signer with no binding asks the registry for an early re-read.
#[tokio::test(start_paused = true)]
async fn an_unbound_seated_signer_requests_a_registry_refresh() {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    let trigger = RefreshTrigger::new();
    let registered = RegisteredOperators::new(Arc::new(RwLock::new(HashMap::new())))
        .with_refresh(trigger.clone(), Arc::new(AtomicU64::new(1)));
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let shutdown = tokio_util::sync::CancellationToken::new();
    tokio::spawn(crate::chain_events::refresh::run_refresh_loop(
        Duration::from_secs(300),
        Duration::from_secs(60),
        Some(trigger),
        shutdown.clone(),
        move || {
            counted.fetch_add(1, Ordering::SeqCst);
            std::future::ready(())
        },
    ));
    assert!(!registered.is_registered(&ORIGIN.address()));
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1, "a miss requests a re-read");
    shutdown.cancel();
}

/// A seat whose operator left the registry asks once per snapshot: the
/// snapshot that answers the ask silences it, and the next install lets it
/// ask once more.
#[tokio::test(start_paused = true)]
async fn an_unbound_signer_asks_once_per_installed_snapshot() {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    let trigger = RefreshTrigger::new();
    let installs = Arc::new(AtomicU64::new(1));
    let registered = RegisteredOperators::new(Arc::new(RwLock::new(HashMap::new())))
        .with_refresh(trigger.clone(), Arc::clone(&installs));
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let installed = Arc::clone(&installs);
    let shutdown = tokio_util::sync::CancellationToken::new();
    tokio::spawn(crate::chain_events::refresh::run_refresh_loop(
        Duration::from_secs(3600),
        Duration::from_secs(60),
        Some(trigger),
        shutdown.clone(),
        move || {
            counted.fetch_add(1, Ordering::SeqCst);
            installed.fetch_add(1, Ordering::SeqCst);
            std::future::ready(())
        },
    ));
    let gap = Duration::from_secs(61);

    // The first miss asks; repeats before the answer add nothing.
    assert!(!registered.is_registered(&ORIGIN.address()));
    assert!(!registered.is_registered(&ORIGIN.address()));
    tokio::time::sleep(gap).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the first miss asks");

    // Still absent from the fresh snapshot: no further ask.
    assert!(!registered.is_registered(&ORIGIN.address()));
    tokio::time::sleep(gap).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "the answering snapshot silences it"
    );

    // Another install (a periodic re-read) lets it ask once more.
    installs.fetch_add(1, Ordering::SeqCst);
    assert!(!registered.is_registered(&ORIGIN.address()));
    tokio::time::sleep(gap).await;
    assert_eq!(runs.load(Ordering::SeqCst), 2, "a later install asks again");

    // A different operator asks on its own account.
    assert!(!registered.is_registered(&Address::repeat_byte(5)));
    tokio::time::sleep(gap).await;
    assert_eq!(runs.load(Ordering::SeqCst), 3, "another operator asks");
    shutdown.cancel();
}

#[test]
fn asks_for_refresh_holds_back_through_the_answering_snapshot() {
    assert!(asks_for_refresh(None, 4), "a first miss asks");
    assert!(!asks_for_refresh(Some(4), 4), "the ask is pending");
    assert!(!asks_for_refresh(Some(4), 5), "the answering snapshot");
    assert!(asks_for_refresh(Some(4), 6), "one more install");
    assert!(!asks_for_refresh(Some(u64::MAX), u64::MAX));
}

#[test]
fn a_seat_in_another_namespace_attests_nothing_here() {
    let att = sign(U256::from(2), NOW, DEFAULT_ATTESTATION_TTL_SEC);
    assert_eq!(verifier().verify_at([7; 32], &att, NOW), None);
}

#[test]
fn namespace_zero_attests_nothing() {
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([(
            U256::ZERO,
            ORIGIN.address(),
        )])),
        registered([ORIGIN.address()]),
        domain(),
    );
    let att = sign(U256::ZERO, NOW, DEFAULT_ATTESTATION_TTL_SEC);
    assert_eq!(v.verify_at([7; 32], &att, NOW), None);
}

#[test]
fn unseating_the_signer_from_its_namespace_cancels_its_attestation() {
    let seated = Arc::new(SeatedOriginSet::from_seats([
        (NAMESPACE, ORIGIN.address()),
        (U256::from(2), ORIGIN.address()),
    ]));
    let v = AttestationVerifier::new(seated.clone(), registered([ORIGIN.address()]), domain());
    let att = sign(NAMESPACE, NOW, DEFAULT_ATTESTATION_TTL_SEC);
    assert!(v.verify_at([7; 32], &att, NOW).is_some());
    seated.unseat(NAMESPACE, ORIGIN.address());
    assert!(
        v.verify_at([7; 32], &att, NOW).is_none(),
        "a seat in namespace 2 does not keep a namespace-1 attestation alive"
    );
}

#[test]
fn an_attestation_expires_after_its_ttl() {
    let att = sign(NAMESPACE, NOW, MIN_ATTESTATION_TTL_SEC);
    let ttl_us = u64::from(MIN_ATTESTATION_TTL_SEC) * 1_000_000;
    assert!(
        verifier()
            .verify_at([7; 32], &att, NOW + ttl_us - 1)
            .is_some()
    );
    assert!(verifier().verify_at([7; 32], &att, NOW + ttl_us).is_none());
}

#[test]
fn a_future_timestamp_past_the_skew_bound_is_not_valid() {
    let att = sign(
        NAMESPACE,
        NOW + MAX_ATTESTATION_FUTURE_SKEW_US + 1,
        DEFAULT_ATTESTATION_TTL_SEC,
    );
    assert!(verifier().verify_at([7; 32], &att, NOW).is_none());
    assert!(verifier().verify_at([7; 32], &att, NOW + 1).is_some());
}

#[test]
fn a_ttl_out_of_bounds_is_not_valid() {
    for ttl in [MIN_ATTESTATION_TTL_SEC - 1, MAX_ATTESTATION_TTL_SEC + 1] {
        let att = sign(NAMESPACE, NOW, ttl);
        assert!(verifier().verify_at([7; 32], &att, NOW).is_none(), "{ttl}");
    }
}

#[test]
fn a_tampered_field_breaks_the_signature() {
    let mut att = attest_at([7; 32], NOW);
    att.timestamp_us += 1;
    assert_eq!(verifier().verify_at([7; 32], &att, NOW), None);
}

#[test]
fn a_seated_operator_may_attest_in_each_seat_namespace() {
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([
            (U256::from(9), ORIGIN.address()),
            (U256::from(4), ORIGIN.address()),
        ])),
        registered([ORIGIN.address()]),
        domain(),
    );
    assert!(v.may_attest(U256::from(4), &ORIGIN.address()));
    assert!(v.may_attest(U256::from(9), &ORIGIN.address()));
    assert!(!v.may_attest(U256::from(5), &ORIGIN.address()));
    assert!(v.may_attest_any(&ORIGIN.address()));
    let stranger = PrivateKeySigner::random().address();
    assert!(!v.may_attest(U256::from(4), &stranger));
    assert!(!v.may_attest_any(&stranger));
}
