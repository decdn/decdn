use std::sync::Arc;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use decdn_protocol::{DEFAULT_ATTESTATION_TTL_SEC, MIN_ATTESTATION_TTL_SEC};

use super::files::file_name;
use super::*;
use crate::dht::attestation::sign_attestation;
use crate::dht::attestation::test_support::{
    NAMESPACE, ORIGIN, attest, attest_at, domain, registered, verifier,
};
use crate::dht::seated_origins::SeatedOriginSet;

const HOUR_US: u64 = 3_600_000_000;

/// The fixture origin's namespace, as the store keys it.
fn ns1() -> NamespaceId {
    NAMESPACE.to_be_bytes()
}

fn origin(signer: PrivateKeySigner) -> SelfOrigin {
    SelfOrigin {
        signer: Arc::new(signer),
        ttl_sec: MIN_ATTESTATION_TTL_SEC,
    }
}

#[test]
fn keep_refuses_an_attestation_no_seated_origin_signed() {
    let store = Attestations::in_memory(verifier(), None);
    let other = PrivateKeySigner::random();
    let att = sign_attestation(
        &other,
        &domain(),
        [1; 32],
        NAMESPACE,
        now_us(),
        DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert!(!store.keep([1; 32], att));
    assert_eq!(store.held(&[1; 32], ns1()), None);
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), None);
}

#[test]
fn keep_refuses_an_expired_attestation() {
    let store = Attestations::in_memory(verifier(), None);
    let stale = attest_at([1; 32], now_us() - 13 * HOUR_US);
    assert!(!store.keep([1; 32], stale));
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), None);
}

#[test]
fn a_kept_attestation_is_live() {
    let store = Attestations::in_memory(verifier(), None);
    let att = attest([1; 32]);
    assert!(store.keep([1; 32], att.clone()));
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
}

#[test]
fn keep_holds_the_attestation_that_expires_last() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    let older = attest_at([1; 32], now - HOUR_US);
    let newer = attest_at([1; 32], now);
    assert!(store.keep([1; 32], newer.clone()));
    assert!(store.keep([1; 32], older), "an older one is still valid");
    assert_eq!(
        store.held(&[1; 32], ns1()),
        Some(newer.clone()),
        "but not kept"
    );
    let newest = attest_at([1; 32], now + 1);
    assert!(store.keep([1; 32], newest.clone()));
    assert_eq!(store.held(&[1; 32], ns1()), Some(newest));
}

#[test]
fn keep_offered_reports_whether_the_node_can_serve() {
    let store = Attestations::in_memory(verifier(), None);
    assert!(!store.keep_offered([1; 32], None));
    let stranger = sign_attestation(
        &PrivateKeySigner::random(),
        &domain(),
        [1; 32],
        NAMESPACE,
        now_us(),
        DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert!(!store.keep_offered([1; 32], Some(&stranger)));
    assert!(store.keep_offered([1; 32], Some(&attest([1; 32]))));
    assert!(
        store.keep_offered([1; 32], None),
        "an upstream that offers none leaves the held one live"
    );
}

#[test]
fn a_held_attestation_stops_being_live_once_its_origin_is_unseated() {
    let seated = Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())]));
    let v = AttestationVerifier::new(seated.clone(), registered([ORIGIN.address()]), domain());
    let store = Attestations::in_memory(v, None);
    assert!(store.keep([1; 32], attest([1; 32])));
    seated.unseat(NAMESPACE, ORIGIN.address());
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), None);
}

#[test]
fn a_seated_node_signs_its_own_attestation_in_its_seat_namespace() {
    let store = Attestations::in_memory(verifier(), Some(origin(ORIGIN.clone())));
    assert!(store.can_attest_own());
    let att = store.attest_own([2; 32], &[ns1()]).expect("self-signed");
    assert_eq!(att.namespace_id, NAMESPACE.to_be_bytes());
    assert_eq!(att.ttl_sec, MIN_ATTESTATION_TTL_SEC);
    assert_eq!(
        store.verifier().verify([2; 32], &att),
        Some(ORIGIN.address())
    );
    assert_eq!(store.live(&[2; 32], ANY_NAMESPACE), Some(att.clone()));
    assert_eq!(
        store.attest_own([2; 32], &[ns1()]),
        Some(att),
        "a fresh one is not re-signed"
    );
}

#[test]
fn a_seated_node_re_signs_past_half_life() {
    let store = Attestations::in_memory(
        verifier(),
        Some(SelfOrigin {
            signer: Arc::new(ORIGIN.clone()),
            ttl_sec: DEFAULT_ATTESTATION_TTL_SEC,
        }),
    );
    let aged = attest_at([2; 32], now_us() - 7 * HOUR_US);
    assert!(store.keep([2; 32], aged.clone()));
    let fresh = store.attest_own([2; 32], &[ns1()]).expect("re-signed");
    assert!(fresh.timestamp_us > aged.timestamp_us);
    assert_eq!(store.held(&[2; 32], ns1()), Some(fresh));
}

#[test]
fn an_unseated_node_does_not_self_sign() {
    let store = Attestations::in_memory(verifier(), Some(origin(PrivateKeySigner::random())));
    assert!(!store.can_attest_own());
    assert_eq!(store.attest_own([2; 32], &[ns1()]), None);
    assert_eq!(store.live(&[2; 32], ANY_NAMESPACE), None);
}

#[test]
fn refresh_is_due_between_half_life_and_three_quarters() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    let att = attest_at([4; 32], now);
    let ttl_us = u64::from(att.ttl_sec) * 1_000_000;
    assert!(store.keep([4; 32], att.clone()));
    assert!(store.refresh_due(now).is_empty());
    assert!(store.refresh_due(now + ttl_us / 2 - 1).is_empty());
    let late = now + ttl_us * 3 / 4;
    assert_eq!(store.refresh_due(late), vec![[4; 32]]);
    assert_eq!(store.claim(&[4; 32], now), None, "not due yet");
    assert_eq!(
        store.claim(&[4; 32], late),
        Some(RefreshDue {
            hash: [4; 32],
            best: Some(att),
            namespaces: vec![(ns1(), Some(ORIGIN.address()))],
        })
    );
    assert_eq!(store.claim(&[4; 32], late), None, "its refresh runs");
    assert!(store.refresh_due(late).is_empty());
}

#[test]
fn a_failed_refresh_waits_for_its_retry() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    assert!(store.keep([4; 32], attest_at([4; 32], now)));
    let late = now + u64::from(DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000 * 3 / 4;
    assert!(!store.refresh_failed(&[4; 32], late));
    assert!(store.refresh_due(late).is_empty());
    assert_eq!(store.refresh_due(late + REFRESH_RETRY_US).len(), 1);
}

/// An expired attestation stays held and due for refresh. Only the first
/// failed refresh past its expiry reports it as newly lapsed.
#[test]
fn a_lapsed_attestation_stays_held_and_reports_its_lapse_once() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    let att = attest_at([4; 32], now);
    assert!(store.keep([4; 32], att.clone()));
    let expired = att.expires_at_us() + 1;
    assert!(store.refresh_failed(&[4; 32], expired));
    let retry = expired + REFRESH_RETRY_US;
    assert_eq!(store.refresh_due(retry).len(), 1, "still due");
    assert!(!store.refresh_failed(&[4; 32], retry), "reported once");
    assert_eq!(store.held(&[4; 32], ns1()), Some(att));
    assert!(!store.refresh_failed(&[5; 32], retry), "it held none");

    // A fresh attestation starts over: its own lapse is reported again.
    let fresh = attest_at([4; 32], now + 1_000_000);
    assert!(store.keep([4; 32], fresh.clone()));
    assert!(store.refresh_failed(&[4; 32], fresh.expires_at_us()));
}

/// A held attestation that is no longer valid is replaced by a valid one,
/// even when the held one expires later: its signer lost its seat.
#[test]
fn keep_replaces_a_later_expiring_attestation_whose_signer_lost_its_seat() {
    let other = PrivateKeySigner::random();
    let seats = Arc::new(SeatedOriginSet::from_seats([
        (NAMESPACE, ORIGIN.address()),
        (NAMESPACE, other.address()),
    ]));
    let v = AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address(), other.address()]),
        domain(),
    );
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    let later = attest_at([4; 32], now);
    let earlier = sign_attestation(
        &other,
        &domain(),
        [4; 32],
        NAMESPACE,
        now - HOUR_US,
        DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert!(store.keep([4; 32], later));
    seats.unseat(NAMESPACE, ORIGIN.address());
    assert_eq!(store.live(&[4; 32], ANY_NAMESPACE), None);
    assert!(store.keep([4; 32], earlier.clone()));
    assert_eq!(store.live(&[4; 32], ANY_NAMESPACE), Some(earlier));
}

/// A `.tmp` file a crash left between write and rename does not load, and
/// the load removes it, so a forgotten attestation cannot come back from it.
#[test]
fn a_leftover_temporary_file_is_removed_at_load() {
    let dir = tempfile::tempdir().unwrap();
    let att = attest([3; 32]);
    {
        let store = Attestations::open(verifier(), dir.path(), None);
        assert!(store.keep([3; 32], att.clone()));
        store.flush();
    }
    let files = dir.path().join(ATTESTATIONS_DIR);
    let real = files.join(file_name(&[3; 32], &ns1()));
    let tmp = real.with_extension("tmp");
    std::fs::copy(&real, &tmp).unwrap();
    std::fs::remove_file(&real).unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], ns1()), None);
    assert!(!tmp.exists());
}

/// Due refreshes list the live attestations first, the soonest to expire
/// first, then the expired ones.
#[test]
fn refresh_due_lists_live_attestations_before_lapsed_ones() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    let soon = sign_attestation(
        &*ORIGIN,
        &domain(),
        [1; 32],
        NAMESPACE,
        now,
        MIN_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    let later = attest_at([2; 32], now);
    let later_still = attest_at([3; 32], now + 1_000_000);
    for (hash, att) in [([3; 32], &later_still), ([1; 32], &soon), ([2; 32], &later)] {
        assert!(store.keep(hash, att.clone()));
    }
    // Past `soon`'s expiry, and past the others' three quarters.
    let at = later.timestamp_us + u64::from(later.ttl_sec) * 1_000_000 * 7 / 8;
    assert!(at >= soon.expires_at_us());
    assert_eq!(store.refresh_due(at), vec![[2; 32], [3; 32], [1; 32]]);
}

/// Concurrent offers for one hash leave the one that expires last held, in
/// memory and on disk.
#[test]
fn concurrent_keeps_hold_the_attestation_that_expires_last() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Attestations::open(verifier(), dir.path(), None));
    let now = now_us();
    let offers: Vec<_> = (0..16u64)
        .map(|i| attest_at([6; 32], now - HOUR_US + i * 1_000_000))
        .collect();
    let newest = offers.last().unwrap().clone();
    std::thread::scope(|scope| {
        for offer in offers.iter().rev() {
            let store = Arc::clone(&store);
            scope.spawn(move || assert!(store.keep([6; 32], offer.clone())));
        }
    });
    assert_eq!(store.held(&[6; 32], ns1()), Some(newest.clone()));
    store.flush();
    drop(store);
    let reopened = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(reopened.held(&[6; 32], ns1()), Some(newest));
}

/// A file whose recorded signer is not the one its signature recovers to is
/// skipped at load.
#[test]
fn a_file_with_a_forged_signer_is_skipped_at_load() {
    let dir = tempfile::tempdir().unwrap();
    let att = attest([3; 32]);
    let forged = Held {
        hash: [3; 32],
        attestation: att,
        signer: PrivateKeySigner::random().address(),
    };
    let files = dir.path().join(ATTESTATIONS_DIR);
    std::fs::create_dir_all(&files).unwrap();
    std::fs::write(
        files.join(file_name(&[3; 32], &ns1())),
        postcard::to_allocvec(&forged).unwrap(),
    )
    .unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], ns1()), None);
}

#[test]
fn attestations_survive_a_restart_and_forget_removes_them() {
    let dir = tempfile::tempdir().unwrap();
    let att = attest([3; 32]);
    {
        let store = Attestations::open(verifier(), dir.path(), None);
        assert!(store.keep([3; 32], att.clone()));
        store.flush();
    }
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.live(&[3; 32], ANY_NAMESPACE), Some(att));
    store.forget(&[3; 32]);
    store.flush();
    drop(store);
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], ns1()), None);
}

const NS7: U256 = U256::from_limbs([7, 0, 0, 0]);
const NS9: U256 = U256::from_limbs([9, 0, 0, 0]);

/// A verifier that admits [`ORIGIN`] in namespaces 7 and 9, with the seat set
/// so a test can unseat one of them.
fn seated_in_7_and_9() -> (Arc<SeatedOriginSet>, AttestationVerifier) {
    let seats = Arc::new(SeatedOriginSet::from_seats([
        (NS7, ORIGIN.address()),
        (NS9, ORIGIN.address()),
    ]));
    let v = AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address()]),
        domain(),
    );
    (seats, v)
}

fn attest_in(hash: [u8; 32], ns: U256, timestamp_us: u64) -> OriginAttestation {
    sign_attestation(
        &*ORIGIN,
        &domain(),
        hash,
        ns,
        timestamp_us,
        DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap()
}

#[test]
fn keeps_one_per_namespace() {
    let (_seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    let in7 = attest_in([1; 32], NS7, now);
    let in9 = attest_in([1; 32], NS9, now - HOUR_US);
    assert!(store.keep([1; 32], in7.clone()));
    assert!(store.keep([1; 32], in9.clone()));
    assert_eq!(store.live(&[1; 32], NS7.to_be_bytes()), Some(in7.clone()));
    assert_eq!(store.live(&[1; 32], NS9.to_be_bytes()), Some(in9.clone()));
    assert_eq!(store.held(&[1; 32], NS7.to_be_bytes()), Some(in7.clone()));
    assert_eq!(store.held(&[1; 32], NS9.to_be_bytes()), Some(in9));
    assert_eq!(
        store.live(&[1; 32], ANY_NAMESPACE),
        Some(in7),
        "any namespace: the live one that expires last"
    );
}

/// Suspending one namespace leaves the content's attestation in another
/// namespace serving, for a request in either.
#[test]
fn suspended_namespace_falls_back() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    let in7 = attest_in([1; 32], NS7, now);
    let in9 = attest_in([1; 32], NS9, now - HOUR_US);
    assert!(store.keep([1; 32], in7));
    assert!(store.keep([1; 32], in9.clone()));
    seats.unseat(NS7, ORIGIN.address());
    assert_eq!(store.live(&[1; 32], NS7.to_be_bytes()), Some(in9.clone()));
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(in9.clone()));
    assert!(
        store.keep_offered([1; 32], None),
        "a ns 7 pull still serves"
    );
}

#[test]
fn attest_own_signs_only_admitted_listed_namespaces() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, Some(origin(ORIGIN.clone())));
    assert!(store.can_attest_own());
    let att = store
        .attest_own([2; 32], &[NS9.to_be_bytes()])
        .expect("signed in 9");
    assert_eq!(att.namespace_id, NS9.to_be_bytes());
    assert_eq!(store.held(&[2; 32], NS9.to_be_bytes()), Some(att));
    assert_eq!(store.held(&[2; 32], NS7.to_be_bytes()), None);

    // A listed namespace the operator holds no seat in is not signed.
    seats.unseat(NS7, ORIGIN.address());
    store.attest_own([3; 32], &[NS7.to_be_bytes(), NS9.to_be_bytes()]);
    assert_eq!(store.held(&[3; 32], NS7.to_be_bytes()), None);
    assert!(store.held(&[3; 32], NS9.to_be_bytes()).is_some());
    assert_eq!(store.attest_own([4; 32], &[NS7.to_be_bytes()]), None);
}

#[test]
fn persist_round_trip_per_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let now = now_us();
    let in7 = attest_in([3; 32], NS7, now);
    let in9 = attest_in([3; 32], NS9, now);
    {
        let (_seats, v) = seated_in_7_and_9();
        let store = Attestations::open(v, dir.path(), None);
        assert!(store.keep([3; 32], in7.clone()));
        assert!(store.keep([3; 32], in9.clone()));
        store.flush();
    }
    let files = dir.path().join(ATTESTATIONS_DIR);
    assert!(files.join(file_name(&[3; 32], &NS7.to_be_bytes())).exists());
    let (_seats, v) = seated_in_7_and_9();
    let store = Attestations::open(v.clone(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], NS7.to_be_bytes()), Some(in7));
    assert_eq!(store.held(&[3; 32], NS9.to_be_bytes()), Some(in9));
    store.forget(&[3; 32]);
    store.flush();
    drop(store);
    let store = Attestations::open(v, dir.path(), None);
    assert_eq!(
        store.live(&[3; 32], ANY_NAMESPACE),
        None,
        "forget drops both"
    );
}

/// A file named for its hash alone does not load, and the load removes it.
#[test]
fn a_hash_only_file_name_is_removed_at_load() {
    let dir = tempfile::tempdir().unwrap();
    let att = attest([3; 32]);
    {
        let store = Attestations::open(verifier(), dir.path(), None);
        assert!(store.keep([3; 32], att));
        store.flush();
    }
    let files = dir.path().join(ATTESTATIONS_DIR);
    let real = files.join(file_name(&[3; 32], &NAMESPACE.to_be_bytes()));
    let name = file_name(&[3; 32], &NAMESPACE.to_be_bytes());
    let hash_only = files.join(name.get(..64).unwrap());
    std::fs::rename(&real, &hash_only).unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], NAMESPACE.to_be_bytes()), None);
    assert!(!hash_only.exists());
}

#[test]
fn another_namespaces_seat_does_not_self_sign_here() {
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([(
            U256::from(5),
            ORIGIN.address(),
        )])),
        registered([ORIGIN.address()]),
        domain(),
    );
    let store = Attestations::in_memory(v, Some(origin(ORIGIN.clone())));
    let five = U256::from(5).to_be_bytes();
    assert_eq!(store.attest_own([6; 32], &[ns1()]), None, "no seat in 1");
    let att = store.attest_own([6; 32], &[five]).expect("seated in 5");
    assert_eq!(att.namespace_id, U256::from(5).to_be_bytes());
}

/// The attestation files on disk under `dir`.
fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir.join(ATTESTATIONS_DIR))
        .unwrap()
        .count()
}

/// An upstream's attestation serves at once and writes no file: nobody paid
/// for a byte of the blob yet.
#[test]
fn an_offered_attestation_serves_and_writes_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    let att = attest([1; 32]);
    assert!(store.keep_offered([1; 32], Some(&att)));
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
    store.flush();
    drop(store);
    assert_eq!(files_in(dir.path()), 0);
}

/// Unseating the signer of a hash's only attestation makes the hash due at
/// once, long before the half-life.
#[test]
fn an_unseated_signer_makes_the_hash_due_at_once() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    assert!(store.keep([1; 32], attest_in([1; 32], NS7, now)));
    assert!(store.refresh_due(now).is_empty());
    seats.unseat(NS7, ORIGIN.address());
    assert_eq!(store.refresh_due(now).len(), 1);
}

/// With no seat known, the node cannot tell a dead attestation from a live
/// one, so nothing is due.
#[test]
fn an_empty_seat_set_schedules_nothing() {
    let seats = Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())]));
    let v = AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address()]),
        domain(),
    );
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    assert!(store.keep([1; 32], attest_at([1; 32], now - 10 * HOUR_US)));
    assert_eq!(store.refresh_due(now).len(), 1);
    seats.unseat(NAMESPACE, ORIGIN.address());
    assert!(store.refresh_due(now).is_empty());
}

/// The first verified bytes move an offered attestation to the persistent
/// store, so a restarted node holds it.
#[test]
fn the_first_landed_bytes_persist_an_offered_attestation() {
    let dir = tempfile::tempdir().unwrap();
    let att = attest([1; 32]);
    let store = Attestations::open(verifier(), dir.path(), None);
    store.landed(&[1; 32]);
    assert!(store.keep_offered([1; 32], Some(&att)));
    store.landed(&[1; 32]);
    store.flush();
    assert_eq!(files_in(dir.path()), 1);
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att.clone()));
    store.flush();
    drop(store);
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
}

/// A fresher offer for a hash the store holds updates its file.
#[test]
fn an_offer_for_a_stored_hash_updates_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let now = now_us();
    let newer = attest_at([1; 32], now);
    {
        let store = Attestations::open(verifier(), dir.path(), None);
        assert!(store.keep([1; 32], attest_at([1; 32], now - HOUR_US)));
        assert!(store.keep_offered([1; 32], Some(&newer)));
        store.flush();
    }
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[1; 32], ns1()), Some(newer));
}

/// A capacity eviction deletes the file and keeps the attestation in the memo,
/// so the blob serves until garbage collection. A pull that brings the blob
/// back persists it again.
#[test]
fn a_released_hash_serves_from_the_memo_and_has_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    let now = now_us();
    let att = attest_at([1; 32], now - 10 * HOUR_US);
    assert!(store.keep([1; 32], att.clone()));
    store.flush();
    assert_eq!(files_in(dir.path()), 1);
    store.release(&[1; 32]);
    store.flush();
    assert_eq!(files_in(dir.path()), 0);
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
    assert!(
        store.refresh_due(now).is_empty(),
        "the memo is not refreshed"
    );
    assert_eq!(store.claim(&[1; 32], now), None);
    store.landed(&[1; 32]);
    store.flush();
    assert_eq!(files_in(dir.path()), 1);
    assert_eq!(store.refresh_due(now).len(), 1);
}

/// An operator or notice-list eviction drops the attestation from the store
/// and from the memo.
#[test]
fn a_forgotten_hash_is_in_neither_place() {
    let dir = tempfile::tempdir().unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    assert!(store.keep([1; 32], attest([1; 32])));
    assert!(store.keep_offered([2; 32], Some(&attest([2; 32]))));
    store.forget(&[1; 32]);
    store.forget(&[2; 32]);
    store.flush();
    assert_eq!(files_in(dir.path()), 0);
    assert_eq!(store.held(&[1; 32], ns1()), None);
    assert_eq!(store.held(&[2; 32], ns1()), None);
}

fn numbered(i: usize) -> [u8; 32] {
    let mut hash = [0; 32];
    hash[..8].copy_from_slice(&u64::try_from(i).unwrap().to_le_bytes());
    hash
}

/// The memo holds at most [`MEMO_CAPACITY`] hashes. The one offered longest ago
/// goes first, and an offer renews its hash.
#[test]
fn the_memo_drops_the_oldest_hash_past_its_bound() {
    let mut state = State::default();
    for i in 0..MEMO_CAPACITY {
        state.memoize(numbered(i), Record::default());
    }
    state.memoize(numbered(0), Record::default());
    assert_eq!(state.memo.len(), MEMO_CAPACITY);
    state.memoize(numbered(MEMO_CAPACITY), Record::default());
    assert_eq!(state.memo.len(), MEMO_CAPACITY);
    assert!(state.memo.contains_key(&numbered(0)), "renewed");
    assert!(!state.memo.contains_key(&numbered(1)), "the oldest");
    // Offers of one hash leave stale positions behind, which stay bounded too.
    for _ in 0..3 * MEMO_CAPACITY {
        state.memoize(numbered(2), Record::default());
    }
    assert_eq!(state.memo.len(), MEMO_CAPACITY);
    assert!(state.order.len() <= 2 * MEMO_CAPACITY);
}

/// A verifier that admits `signers` in namespaces 1 to 6.
fn seated_in_1_to_6(signers: &[&PrivateKeySigner]) -> (Arc<SeatedOriginSet>, AttestationVerifier) {
    let seats = Arc::new(SeatedOriginSet::from_seats((1..=6u64).flat_map(|ns| {
        signers
            .iter()
            .map(move |signer| (U256::from(ns), signer.address()))
    })));
    let v = AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered(signers.iter().map(|signer| signer.address())),
        domain(),
    );
    (seats, v)
}

/// The namespaces 1 to 6 the store holds an attestation for `hash` in.
fn held_in(store: &Attestations, hash: [u8; 32]) -> Vec<u64> {
    (1..=6u64)
        .filter(|ns| store.held(&hash, U256::from(*ns).to_be_bytes()).is_some())
        .collect()
}

/// A hash holds [`MAX_NAMESPACES`] attestations. Past that, a dead one goes
/// first, then another operator's, then the one that expires first. The files
/// follow.
#[test]
fn a_hash_holds_at_most_four_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let relay = PrivateKeySigner::random();
    let (seats, v) = seated_in_1_to_6(&[&ORIGIN, &relay]);
    let hash = [1; 32];
    let now = now_us();
    let signed = |signer: &PrivateKeySigner, ns: u64, at: u64| {
        sign_attestation(
            signer,
            &domain(),
            hash,
            U256::from(ns),
            at,
            DEFAULT_ATTESTATION_TTL_SEC,
        )
        .unwrap()
    };
    let store = Attestations::open(v.clone(), dir.path(), Some(origin(ORIGIN.clone())));
    // Namespace 1 is the node's own and expires first of all.
    assert!(store.keep(hash, signed(&ORIGIN, 1, now - 4 * HOUR_US)));
    assert!(store.keep(hash, signed(&relay, 2, now - 3 * HOUR_US)));
    assert!(store.keep(hash, signed(&relay, 3, now - 2 * HOUR_US)));
    assert!(store.keep(hash, signed(&relay, 4, now)));
    assert_eq!(held_in(&store, hash), vec![1, 2, 3, 4]);
    assert!(store.keep(hash, signed(&relay, 5, now - HOUR_US)));
    assert_eq!(held_in(&store, hash), vec![1, 3, 4, 5], "2 expired first");
    seats.unseat(U256::from(4), relay.address());
    assert!(store.keep(hash, signed(&relay, 6, now - HOUR_US)));
    assert_eq!(held_in(&store, hash), vec![1, 3, 5, 6], "4 was dead");
    assert!(store.keep(hash, signed(&relay, 2, now - 3 * HOUR_US)));
    assert_eq!(held_in(&store, hash), vec![1, 3, 5, 6], "2 ranks lowest");
    store.flush();
    assert_eq!(files_in(dir.path()), 4);
}

/// A load keeps the best [`MAX_NAMESPACES`] files of a hash and removes the
/// others.
#[test]
fn a_load_keeps_four_files_of_a_hash() {
    let dir = tempfile::tempdir().unwrap();
    let files = dir.path().join(ATTESTATIONS_DIR);
    std::fs::create_dir_all(&files).unwrap();
    let hash = [1; 32];
    let now = now_us();
    for ns in 1..=6u64 {
        let held = Held {
            hash,
            attestation: attest_in(hash, U256::from(ns), now - ns * HOUR_US),
            signer: ORIGIN.address(),
        };
        std::fs::write(
            files.join(file_name(&hash, &held.namespace())),
            postcard::to_allocvec(&held).unwrap(),
        )
        .unwrap();
    }
    let (_seats, v) = seated_in_1_to_6(&[&ORIGIN]);
    let store = Attestations::open(v, dir.path(), None);
    assert_eq!(held_in(&store, hash), vec![1, 2, 3, 4]);
    store.flush();
    assert_eq!(files_in(dir.path()), 4);
}

/// A hash is due once, at the time of the attestation that expires last, and
/// its refresh asks every namespace, the best one first.
#[test]
fn refresh_is_per_hash() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [4; 32];
    let now = now_us();
    let aged = attest_in(hash, NS7, now - 10 * HOUR_US);
    let fresh = attest_in(hash, NS9, now);
    assert!(store.keep(hash, aged.clone()));
    assert_eq!(store.refresh_due(now), vec![hash]);
    assert!(store.keep(hash, fresh.clone()));
    assert!(
        store.refresh_due(now).is_empty(),
        "9 is far from its half-life"
    );

    seats.unseat(NS9, ORIGIN.address());
    let due = store.claim(&hash, now).unwrap();
    assert_eq!(due.best, Some(aged), "7 is past its half-life");
    let signer = Some(ORIGIN.address());
    assert_eq!(
        due.namespaces,
        vec![(NS7.to_be_bytes(), signer), (NS9.to_be_bytes(), signer)]
    );
}

/// With no valid attestation left any valid one is an improvement, and with one
/// held only a later expiry is.
#[test]
fn a_refresh_without_a_valid_attestation_takes_any() {
    let now = now_us();
    let older = attest_at([1; 32], now - HOUR_US);
    let mut due = RefreshDue {
        hash: [1; 32],
        best: None,
        namespaces: Vec::new(),
    };
    assert!(due.improved_by(&older));
    due.best = Some(attest_at([1; 32], now));
    assert!(!due.improved_by(&older));
    assert!(due.improved_by(&attest_at([1; 32], now + 1)));
}

/// An offer that arrives while a refresh runs starts no second one beside it,
/// though the attestation it brings is past its own half-life or dies.
#[test]
fn one_refresh_of_a_hash_starts_per_retry_wait() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    let hash = [1; 32];
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    seats.unseat(NS7, ORIGIN.address());
    assert!(store.claim(&hash, now).is_some());
    let aged = attest_in(hash, NS9, now - 10 * HOUR_US);
    assert!(store.keep_offered(hash, Some(&aged)));
    assert!(store.refresh_due(now).is_empty());
    assert_eq!(store.claim(&hash, now), None);
    seats.unseat(NS9, ORIGIN.address());
    seats.seat(NAMESPACE, ORIGIN.address());
    assert!(store.refresh_due(now).is_empty());
    assert_eq!(store.refresh_due(now + REFRESH_RETRY_US), vec![hash]);
}

/// A capacity eviction during a refresh does not let a second one start once
/// the blob is back.
#[test]
fn a_released_hash_keeps_its_retry_wait() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    assert!(store.keep([1; 32], attest_at([1; 32], now - 10 * HOUR_US)));
    assert!(store.claim(&[1; 32], now).is_some());
    store.release(&[1; 32]);
    store.landed(&[1; 32]);
    assert!(store.refresh_due(now).is_empty());
    assert_eq!(store.refresh_due(now + REFRESH_RETRY_US), vec![[1; 32]]);
}

/// A request queues a held hash with only a dead attestation, and its refresh
/// asks the request's namespace first.
#[test]
fn a_request_queues_a_hash_with_a_dead_attestation() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    store.want(hash, NS9.to_be_bytes());
    assert_eq!(store.claim_requested(now), None, "a valid one is held");
    seats.unseat(NS7, ORIGIN.address());
    store.want(hash, ANY_NAMESPACE);
    store.want(hash, NS9.to_be_bytes());
    assert_eq!(store.requests_waiting(), 1, "queued once");
    let due = store.claim_requested(now).unwrap();
    assert_eq!(due.best, None);
    assert_eq!(
        due.namespaces,
        vec![
            (NS9.to_be_bytes(), None),
            (NS7.to_be_bytes(), Some(ORIGIN.address()))
        ]
    );
    store.want(hash, NS9.to_be_bytes());
    assert_eq!(store.requests_waiting(), 0, "waits for its retry");
}

/// The namespaces a refresh asks, without their signers.
fn asked(due: &RefreshDue) -> Vec<NamespaceId> {
    due.namespaces.iter().map(|(ns, _)| *ns).collect()
}

/// A request that comes while the hash waits for its retry starts nothing, and
/// the next refresh asks its namespace.
#[test]
fn a_request_during_the_retry_wait_adds_its_namespace() {
    let (_seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    store.want(hash, NS7.to_be_bytes());
    assert!(store.claim_requested(now).is_some());
    store.want(hash, NS9.to_be_bytes());
    assert_eq!(store.claim_requested(now), None, "waits for its retry");
    store.refresh_failed(&hash, now);
    let due = store.claim(&hash, now + REFRESH_RETRY_US).unwrap();
    assert_eq!(asked(&due), vec![NS9.to_be_bytes(), NS7.to_be_bytes()]);
}

/// A refresh asks the [`MAX_NAMESPACES`] namespaces requested last, so a
/// namespace with no origin never keeps out the one that has one. A valid
/// attestation ends the search.
#[test]
fn a_hash_remembers_the_namespaces_requested_last() {
    let store = Attestations::in_memory(verifier(), None);
    let hash = [1; 32];
    let now = now_us();
    let ns = |n: u64| U256::from(n).to_be_bytes();
    for n in 1..=6 {
        store.want(hash, ns(n));
    }
    store.want(hash, ns(4));
    store.want(hash, ANY_NAMESPACE);
    assert_eq!(store.requests_waiting(), 1, "queued once");
    let due = store.claim_requested(now).unwrap();
    assert_eq!(asked(&due), vec![ns(4), ns(6), ns(5), ns(3)]);

    assert!(store.keep(hash, attest_at(hash, now - 10 * HOUR_US)));
    let due = store.claim(&hash, now + REFRESH_RETRY_US).unwrap();
    assert_eq!(asked(&due), vec![ns1()]);
}

/// A capacity eviction and the pull that brings the blob back lose no request.
#[test]
fn a_released_hash_keeps_the_requested_namespaces() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    seats.unseat(NS7, ORIGIN.address());
    store.want(hash, NS9.to_be_bytes());
    store.release(&hash);
    store.landed(&hash);
    let due = store.claim_requested(now).unwrap();
    assert_eq!(asked(&due), vec![NS9.to_be_bytes(), NS7.to_be_bytes()]);
}

/// Reading a held attestation whose signer lost its seat asks for no early seat
/// read: the seat set was read since the node took it. An offer from an unknown
/// signer asks for one, because its seat can be new.
#[test]
fn only_a_new_attestation_asks_for_an_early_seat_read() {
    let (seats, v) = seated_in_7_and_9();
    let early_read = seats.refresh_trigger();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    seats.unseat(NS7, ORIGIN.address());
    assert_eq!(store.live(&hash, NS7.to_be_bytes()), None);
    assert_eq!(store.refresh_due(now), vec![hash]);
    assert!(store.claim(&hash, now).is_some());
    store.refresh_failed(&hash, now);
    store.want(hash, NS9.to_be_bytes());
    assert!(!early_read.take(), "a held attestation");
    assert!(!store.keep_offered([2; 32], Some(&attest_in([2; 32], NS7, now))));
    assert!(early_read.take(), "a new one");
}

/// A held hash with no attestation at all is queued on request, retries after a
/// failed refresh, and stops once an attestation is kept.
#[test]
fn a_requested_hash_retries_until_an_attestation_is_kept() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    store.want([7; 32], ns1());
    let due = store.claim_requested(now).unwrap();
    assert_eq!(due.namespaces, vec![(ns1(), None)]);
    assert_eq!(store.claim_requested(now), None);
    assert!(!store.refresh_failed(&[7; 32], now), "it held none");
    assert!(store.refresh_due(now).is_empty(), "waits for its retry");
    assert_eq!(store.refresh_due(now + REFRESH_RETRY_US), vec![[7; 32]]);
    assert!(store.keep([7; 32], attest([7; 32])));
    assert!(store.refresh_due(now + REFRESH_RETRY_US).is_empty());

    // The refresh found no byte of the blob: the store tracks it no more.
    store.want([8; 32], ns1());
    assert!(store.claim_requested(now).is_some());
    store.release(&[8; 32]);
    assert!(store.read().get(&[8; 32]).is_none());
}

/// At most [`MAX_WANTED`] requested hashes wait.
#[test]
fn the_request_queue_is_bounded() {
    let store = Attestations::in_memory(verifier(), None);
    for i in 0..=MAX_WANTED {
        store.want(numbered(i), ns1());
    }
    assert_eq!(store.requests_waiting(), MAX_WANTED);
    assert_eq!(store.read().memo.len(), MAX_WANTED);
}

/// With no seat known a request queues nothing.
#[test]
fn an_empty_seat_set_queues_no_request() {
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::default()),
        registered([ORIGIN.address()]),
        domain(),
    );
    let store = Attestations::in_memory(v, None);
    store.want([1; 32], ns1());
    assert_eq!(store.requests_waiting(), 0);
}

/// With no registration known nothing is due, as with no seat known.
#[test]
fn an_empty_registered_set_schedules_nothing() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = Attestations::open(verifier(), dir.path(), None);
        assert!(store.keep([1; 32], attest([1; 32])));
        store.flush();
    }
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())])),
        registered([]),
        domain(),
    );
    let store = Attestations::open(v, dir.path(), None);
    assert!(store.held(&[1; 32], ns1()).is_some());
    assert!(store.refresh_due(now_us()).is_empty());
}

/// A file the disk fails to return keeps: it can hold a good attestation, which
/// a later start reads. A file that decodes to nothing goes.
#[cfg(unix)]
#[test]
fn an_unreadable_file_stays_at_load() {
    let dir = tempfile::tempdir().unwrap();
    let files = dir.path().join(ATTESTATIONS_DIR);
    std::fs::create_dir_all(&files).unwrap();
    // A link to itself fails each read with ELOOP, for any user.
    let unreadable = files.join(file_name(&[1; 32], &ns1()));
    std::os::unix::fs::symlink(&unreadable, &unreadable).unwrap();
    let garbage = files.join(file_name(&[2; 32], &ns1()));
    std::fs::write(&garbage, b"no attestation").unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.held(&[1; 32], ns1()), None);
    assert!(unreadable.symlink_metadata().is_ok(), "kept");
    assert!(garbage.symlink_metadata().is_err(), "removed");
}

/// A write that hangs on a dead disk does not hold back the end of the node:
/// dropping the store waits for no file.
#[cfg(unix)]
#[test]
fn dropping_the_store_waits_for_no_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    // The temporary file is a pipe, so the writer stops there until the test
    // opens it.
    let pipe = dir
        .path()
        .join(ATTESTATIONS_DIR)
        .join(file_name(&[1; 32], &ns1()))
        .with_extension("tmp");
    nix::unistd::mkfifo(&pipe, nix::sys::stat::Mode::S_IRWXU).unwrap();
    assert!(store.keep([1; 32], attest([1; 32])));
    let (dropped, wait) = std::sync::mpsc::channel();
    let dropping = std::thread::spawn(move || {
        drop(store);
        let _ = dropped.send(());
    });
    let ended = wait.recv_timeout(std::time::Duration::from_secs(5));
    let _reader = crate::dht::attestation::test_support::open_pipe(&pipe).unwrap();
    dropping.join().unwrap();
    assert!(ended.is_ok(), "the drop waited for the write");
}

/// Holders of one hash refresh at different times: between half and three
/// quarters of the lifetime each hash has its own moment.
#[test]
fn refresh_times_spread_over_the_jitter_window() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    for i in 0..64 {
        assert!(store.keep(numbered(i), attest_at(numbered(i), now)));
    }
    let middle = now + u64::from(DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000 * 5 / 8;
    let due = store.refresh_due(middle).len();
    assert!((1..64).contains(&due), "{due} of 64 are due");
}

/// An attestation the node keeps for a hash in the memo takes the ones offered
/// before with it, in memory and on disk.
#[test]
fn keep_moves_the_offered_attestations_to_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let hash = [1; 32];
    let now = now_us();
    let (in7, in9) = (attest_in(hash, NS7, now), attest_in(hash, NS9, now));
    let store = Attestations::open(seated_in_7_and_9().1, dir.path(), None);
    assert!(store.keep_offered(hash, Some(&in7)));
    assert!(store.keep(hash, in9.clone()));
    assert_eq!(store.held(&hash, NS7.to_be_bytes()), Some(in7.clone()));
    store.flush();
    assert_eq!(files_in(dir.path()), 2);
    let store = Attestations::open(seated_in_7_and_9().1, dir.path(), None);
    assert_eq!(store.held(&hash, NS7.to_be_bytes()), Some(in7));
    assert_eq!(store.held(&hash, NS9.to_be_bytes()), Some(in9));
}

/// A second offer joins what the memo holds for the hash.
#[test]
fn an_offer_in_another_namespace_joins_the_first() {
    let store = Attestations::in_memory(seated_in_7_and_9().1, None);
    let hash = [1; 32];
    let now = now_us();
    let (in7, in9) = (attest_in(hash, NS7, now), attest_in(hash, NS9, now));
    assert!(store.keep_offered(hash, Some(&in7)));
    assert!(store.keep_offered(hash, Some(&in9)));
    assert_eq!(store.held(&hash, NS7.to_be_bytes()), Some(in7));
    assert_eq!(store.held(&hash, NS9.to_be_bytes()), Some(in9));
}

/// An origin with more listed namespaces than a hash can hold signs in the
/// first [`MAX_NAMESPACES`], and signs nothing again while those are fresh.
#[test]
fn an_origin_signs_in_at_most_four_namespaces() {
    let (_seats, v) = seated_in_1_to_6(&[&ORIGIN]);
    let store = Attestations::in_memory(v, Some(origin(ORIGIN.clone())));
    let hash = [1; 32];
    let listed: Vec<NamespaceId> = (1..=6u64).map(|ns| U256::from(ns).to_be_bytes()).collect();
    let signed = || -> Vec<_> { listed.iter().map(|ns| store.held(&hash, *ns)).collect() };
    assert!(store.attest_own(hash, &listed).is_some());
    let first = signed();
    assert_eq!(held_in(&store, hash), vec![1, 2, 3, 4]);
    assert!(store.attest_own(hash, &listed).is_some());
    assert_eq!(signed(), first, "none signed again");
}

/// An origin that may not attest in a namespace whose root holds the hash asks
/// for an early seat read, since its seat there can be new. One that may attest
/// in each asks for none.
#[test]
fn signing_asks_for_an_early_seat_read_only_without_a_seat() {
    let (seats, v) = seated_in_7_and_9();
    let early_read = seats.refresh_trigger();
    let store = Attestations::in_memory(v, Some(origin(ORIGIN.clone())));
    let listed = [NS7.to_be_bytes(), NS9.to_be_bytes()];
    assert!(store.attest_own([1; 32], &listed).is_some());
    assert!(!early_read.take());
    assert!(store.attest_own([1; 32], &[ns1()]).is_some());
    assert!(early_read.take());
}

/// A hash the scan found due starts no refresh once the seat set is empty, and
/// a refresh that ends then reports no lapse.
#[test]
fn an_empty_seat_set_starts_no_refresh_and_reports_no_lapse() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now - 10 * HOUR_US)));
    assert_eq!(store.refresh_due(now), vec![hash]);
    seats.replace([]);
    assert_eq!(store.claim(&hash, now), None);
    assert!(!store.refresh_failed(&hash, now), "says nothing about it");
    seats.replace([(NS9, ORIGIN.address())]);
    assert!(store.refresh_failed(&hash, now), "the seat in 7 is gone");
}

/// A signer that regains its seat and loses it again lapses again.
#[test]
fn a_lapse_ends_when_the_signer_is_seated_again() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    seats.unseat(NS7, ORIGIN.address());
    assert!(store.refresh_failed(&hash, now));
    seats.seat(NS7, ORIGIN.address());
    assert!(!store.refresh_failed(&hash, now), "valid again");
    seats.unseat(NS7, ORIGIN.address());
    assert!(store.refresh_failed(&hash, now));
}

/// A failed or a postponed refresh of a hash in the memo, whose blob the node
/// holds, moves the hash to the store with its file, so it retries.
#[test]
fn an_unsuccessful_refresh_moves_the_hash_to_the_store() {
    let now = now_us();
    for postponed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Attestations::open(verifier(), dir.path(), None);
        let hash = [1; 32];
        assert!(store.keep_offered(hash, Some(&attest_at(hash, now - 10 * HOUR_US))));
        if postponed {
            store.postpone(&hash, now + REFRESH_RETRY_US);
        } else {
            store.refresh_failed(&hash, now);
        }
        store.flush();
        assert_eq!(files_in(dir.path()), 1);
        assert!(store.refresh_due(now).is_empty());
        assert_eq!(store.refresh_due(now + REFRESH_RETRY_US), vec![hash]);
    }
}

/// A request in a namespace the hash holds an attestation in puts it first,
/// with the signer to ask.
#[test]
fn a_requested_namespace_goes_before_the_other_held_ones() {
    let (seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let hash = [1; 32];
    let now = now_us();
    assert!(store.keep(hash, attest_in(hash, NS7, now)));
    assert!(store.keep(hash, attest_in(hash, NS9, now - HOUR_US)));
    seats.replace([(NAMESPACE, ORIGIN.address())]);
    store.want(hash, NS9.to_be_bytes());
    let signer = Some(ORIGIN.address());
    assert_eq!(
        store.claim_requested(now).unwrap().namespaces,
        vec![(NS9.to_be_bytes(), signer), (NS7.to_be_bytes(), signer)]
    );
}

/// An attestation whose file cannot be written still serves.
#[test]
fn a_failed_write_leaves_the_attestation_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    // The temporary file is a directory, so the write fails.
    let tmp = dir
        .path()
        .join(ATTESTATIONS_DIR)
        .join(file_name(&[1; 32], &ns1()))
        .with_extension("tmp");
    std::fs::create_dir(&tmp).unwrap();
    let att = attest([1; 32]);
    assert!(store.keep([1; 32], att.clone()));
    store.flush();
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
}

/// A data directory that takes no store directory leaves the store in memory.
#[test]
fn a_store_without_a_directory_holds_attestations_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(ATTESTATIONS_DIR), b"a file").unwrap();
    let store = Attestations::open(verifier(), dir.path(), None);
    let att = attest([1; 32]);
    assert!(store.keep([1; 32], att.clone()));
    store.flush();
    assert_eq!(store.live(&[1; 32], ANY_NAMESPACE), Some(att));
}
