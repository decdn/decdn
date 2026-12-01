use std::sync::Arc;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use decdn_protocol::{DEFAULT_ATTESTATION_TTL_SEC, MIN_ATTESTATION_TTL_SEC};

use super::*;
use crate::content_deny::ContentDenylist;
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
    let v = AttestationVerifier::new(
        seated.clone(),
        registered([ORIGIN.address()]),
        Arc::new(ContentDenylist::empty()),
        domain(),
    );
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
    let due = store.refresh_due(now + ttl_us * 3 / 4);
    assert_eq!(
        due,
        vec![RefreshDue {
            hash: [4; 32],
            namespace: ns1(),
            attestation: att,
        }]
    );
}

#[test]
fn a_failed_refresh_waits_for_its_retry() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    assert!(store.keep([4; 32], attest_at([4; 32], now)));
    let late = now + u64::from(DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000 * 3 / 4;
    assert_eq!(
        store.refresh_failed([4; 32], ns1(), late),
        RefreshFailed::Live
    );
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
    assert_eq!(
        store.refresh_failed([4; 32], ns1(), expired),
        RefreshFailed::Lapsed { first: true }
    );
    let retry = expired + REFRESH_RETRY_US;
    assert_eq!(store.refresh_due(retry).len(), 1, "still due");
    assert_eq!(
        store.refresh_failed([4; 32], ns1(), retry),
        RefreshFailed::Lapsed { first: false }
    );
    assert_eq!(store.held(&[4; 32], ns1()), Some(att));
    assert_eq!(
        store.refresh_failed([5; 32], ns1(), retry),
        RefreshFailed::Gone
    );
    assert_eq!(
        store.refresh_failed([4; 32], ANY_NAMESPACE, retry),
        RefreshFailed::Gone,
        "no entry in that namespace"
    );
}

/// `forget_if_held` removes only the attestation the caller read, so a
/// different one kept while a refresh ran survives that refresh's drop.
#[test]
fn forget_if_held_keeps_a_replaced_entry() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    let old = attest_at([4; 32], now - HOUR_US);
    let fresh = attest_at([4; 32], now);
    assert!(store.keep([4; 32], old.clone()));
    assert!(store.keep([4; 32], fresh.clone()));
    assert!(!store.forget_if_held(&[4; 32], &old));
    assert_eq!(store.held(&[4; 32], ns1()), Some(fresh.clone()));
    assert!(store.forget_if_held(&[4; 32], &fresh));
    assert_eq!(store.held(&[4; 32], ns1()), None);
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
        Arc::new(ContentDenylist::empty()),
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

/// A wanted hash comes due once, then waits for its retry. Keeping an
/// attestation for it, or forgetting it, ends the want. A hash with any held
/// attestation is never wanted: its own refresh covers it.
#[test]
fn a_wanted_hash_is_looked_up_until_an_attestation_is_kept() {
    let store = Attestations::in_memory(verifier(), None);
    let now = now_us();
    store.want([7; 32]);
    assert_eq!(store.wanted_due(now, 8), vec![[7; 32]]);
    assert!(store.wanted_due(now, 8).is_empty(), "waits for its retry");
    assert_eq!(store.wanted_due(now + REFRESH_RETRY_US, 8), vec![[7; 32]]);
    assert!(store.keep([7; 32], attest([7; 32])));
    assert!(store.wanted_due(now + 2 * REFRESH_RETRY_US, 8).is_empty());

    store.want([7; 32]);
    assert!(
        store.wanted_due(now + 3 * REFRESH_RETRY_US, 8).is_empty(),
        "held"
    );

    store.want([8; 32]);
    store.forget(&[8; 32]);
    assert!(store.wanted_due(now, 8).is_empty());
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
    let order: Vec<_> = store.refresh_due(at).into_iter().map(|d| d.hash).collect();
    assert_eq!(order, vec![[2; 32], [3; 32], [1; 32]]);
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
    }
    let store = Attestations::open(verifier(), dir.path(), None);
    assert_eq!(store.live(&[3; 32], ANY_NAMESPACE), Some(att));
    store.forget(&[3; 32]);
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
        Arc::new(ContentDenylist::empty()),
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
    }
    let files = dir.path().join(ATTESTATIONS_DIR);
    assert!(files.join(file_name(&[3; 32], &NS7.to_be_bytes())).exists());
    let (_seats, v) = seated_in_7_and_9();
    let store = Attestations::open(v.clone(), dir.path(), None);
    assert_eq!(store.held(&[3; 32], NS7.to_be_bytes()), Some(in7));
    assert_eq!(store.held(&[3; 32], NS9.to_be_bytes()), Some(in9));
    store.forget(&[3; 32]);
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
fn refresh_due_is_per_namespace() {
    let (_seats, v) = seated_in_7_and_9();
    let store = Attestations::in_memory(v, None);
    let now = now_us();
    let in7 = attest_in([4; 32], NS7, now);
    let in9 = attest_in([4; 32], NS9, now - HOUR_US);
    assert!(store.keep([4; 32], in7.clone()));
    assert!(store.keep([4; 32], in9.clone()));
    let late = now + u64::from(DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000 * 3 / 4;
    let due = store.refresh_due(late);
    assert_eq!(
        due,
        vec![
            RefreshDue {
                hash: [4; 32],
                namespace: NS9.to_be_bytes(),
                attestation: in9.clone(),
            },
            RefreshDue {
                hash: [4; 32],
                namespace: NS7.to_be_bytes(),
                attestation: in7.clone(),
            },
        ]
    );
    assert_eq!(
        store.refresh_failed([4; 32], NS9.to_be_bytes(), late),
        RefreshFailed::Live
    );
    let due: Vec<_> = store
        .refresh_due(late)
        .into_iter()
        .map(|d| d.namespace)
        .collect();
    assert_eq!(due, vec![NS7.to_be_bytes()], "ns 9 waits for its retry");
    // `forget_if_held` matches in the attestation's own namespace.
    let mut refiled = in9.clone();
    refiled.namespace_id = NS7.to_be_bytes();
    assert!(!store.forget_if_held(&[4; 32], &refiled));
    assert!(store.forget_if_held(&[4; 32], &in9));
    assert_eq!(store.held(&[4; 32], NS9.to_be_bytes()), None);
    assert_eq!(store.held(&[4; 32], NS7.to_be_bytes()), Some(in7));
}

#[test]
fn another_namespaces_seat_does_not_self_sign_here() {
    let v = AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([(
            U256::from(5),
            ORIGIN.address(),
        )])),
        registered([ORIGIN.address()]),
        Arc::new(ContentDenylist::empty()),
        domain(),
    );
    let store = Attestations::in_memory(v, Some(origin(ORIGIN.clone())));
    let five = U256::from(5).to_be_bytes();
    assert_eq!(store.attest_own([6; 32], &[ns1()]), None, "no seat in 1");
    let att = store.attest_own([6; 32], &[five]).expect("seated in 5");
    assert_eq!(att.namespace_id, U256::from(5).to_be_bytes());
}
