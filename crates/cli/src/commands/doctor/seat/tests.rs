use alloy::primitives::U256;

use super::*;
use crate::commands::seat::OriginNamespaces;

const TOKEN: u128 = 1_000_000_000_000_000_000;

/// A participating operator at 100 Mbps and 1 TOKEN per Mbps: 100 TOKEN an
/// epoch, on a deposit of 2600 TOKEN (26 epochs).
fn seat() -> Seat {
    Seat {
        operator: Address::repeat_byte(0x0E),
        registered: true,
        participating: true,
        participating_since: 2_900,
        deposit: U256::from(2_600 * TOKEN),
        rate: U256::from(TOKEN),
        effective_mbps: U256::from(100u64),
        declared_mbps: U256::from(100u64),
        floor_mbps: U256::from(50u64),
        origin: OriginNamespaces::default(),
    }
}

/// `seat()` with no run, backed in `backed` and seated in `seated`.
fn origin(backed: &[u64], seated: &[u64]) -> Seat {
    Seat {
        participating: false,
        participating_since: 0,
        deposit: U256::ZERO,
        origin: OriginNamespaces {
            backed: backed.to_vec(),
            seated: Ok(seated.to_vec()),
        },
        ..seat()
    }
}

fn lapsed(deposit_token: u128) -> Seat {
    Seat {
        participating: false,
        participating_since: 0,
        deposit: U256::from(deposit_token * TOKEN),
        ..seat()
    }
}

#[test]
fn a_funded_participant_passes() {
    let f = classify_seat(&seat());
    assert_eq!(f.severity, Severity::Pass);
    assert!(f.remediation.is_none());
    let detail = f.detail.unwrap();
    assert!(detail.contains("participation=participating"), "{detail}");
    assert!(detail.contains("epochs_left=26"), "{detail}");
    assert!(detail.contains("burn_per_epoch_token=100"), "{detail}");
}

#[test]
fn a_joining_operator_passes() {
    let joining = Seat {
        participating: false,
        ..seat()
    };
    let f = classify_seat(&joining);
    assert_eq!(f.severity, Severity::Pass);
    assert!(f.title.contains("next epoch"), "{}", f.title);
}

#[test]
fn a_deposit_under_four_epochs_warns() {
    let low = Seat {
        deposit: U256::from(399 * TOKEN),
        ..seat()
    };
    let f = classify_seat(&low);
    assert_eq!(f.severity, Severity::Warn);
    assert!(f.remediation.unwrap().contains("decdn node deposit fund"));
}

#[test]
fn a_lapse_fails_with_fund_or_rejoin() {
    let short = classify_seat(&lapsed(50));
    assert_eq!(short.severity, Severity::Fail);
    assert!(short.title.contains("lapsed"), "{}", short.title);
    let fix = short.remediation.unwrap();
    assert!(fix.contains("decdn node deposit fund"), "{fix}");
    assert!(fix.contains("decdn node deposit rejoin"), "{fix}");

    let covered = classify_seat(&lapsed(500));
    assert_eq!(covered.severity, Severity::Fail);
    let fix = covered.remediation.unwrap();
    assert!(fix.contains("decdn node deposit rejoin"), "{fix}");
    assert!(!fix.contains("deposit fund"), "{fix}");
}

#[test]
fn an_unregistered_operator_fails() {
    let unregistered = Seat {
        registered: false,
        ..lapsed(0)
    };
    let f = classify_seat(&unregistered);
    assert_eq!(f.severity, Severity::Fail);
    assert!(f.remediation.unwrap().contains("decdn node register"));
}

#[test]
fn a_seated_origin_with_no_deposit_passes() {
    let s = origin(&[7], &[7]);
    let f = classify_seat(&s);
    assert_eq!(f.severity, Severity::Pass, "{}", f.title);
    assert!(f.title.contains("origin"), "{}", f.title);
    assert!(f.remediation.is_none());
    let detail = f.detail.unwrap();
    assert!(detail.contains("participation=origin"), "{detail}");
    assert!(
        detail.contains("backed_namespaces=7 seated_namespaces=7"),
        "{detail}"
    );
    assert!(classify_origin_mismatch(&s, true).is_empty());
}

#[test]
fn a_participating_origin_keeps_the_deposit_checks() {
    let low = Seat {
        deposit: U256::from(399 * TOKEN),
        origin: OriginNamespaces {
            backed: vec![7],
            seated: Ok(vec![7]),
        },
        ..seat()
    };
    let f = classify_seat(&low);
    assert_eq!(f.severity, Severity::Warn);
    assert!(f.remediation.unwrap().contains("decdn node deposit fund"));
}

#[test]
fn a_backed_namespace_that_does_not_seat_the_operator_warns() {
    let s = origin(&[3, 7], &[7]);
    assert_eq!(classify_seat(&s).severity, Severity::Pass);
    let [f] = classify_origin_mismatch(&s, true).try_into().unwrap();
    assert_eq!(f.id, "operator.origin_unseated");
    assert_eq!(f.severity, Severity::Warn);
    assert!(f.title.contains("namespaces 3,"), "{}", f.title);
    let fix = f.remediation.as_deref().unwrap();
    assert!(fix.contains("decdn publish assign"), "{fix}");

    let [unconfigured] = classify_origin_mismatch(&origin(&[3], &[]), false)
        .try_into()
        .unwrap();
    let fix = unconfigured.remediation.as_deref().unwrap();
    assert!(
        fix.contains("blockchain.origin_assignment_address"),
        "{fix}"
    );
}

#[test]
fn a_seat_with_no_backend_fails() {
    let s = origin(&[], &[9]);
    assert_eq!(classify_seat(&s).severity, Severity::Pass);
    let [f] = classify_origin_mismatch(&s, true).try_into().unwrap();
    assert_eq!(f.id, "operator.origin_unbacked");
    assert_eq!(f.severity, Severity::Fail);
    let fix = f.remediation.as_deref().unwrap();
    assert!(fix.contains("cache.origins"), "{fix}");
    assert!(fix.contains("decdn publish revoke"), "{fix}");
}

#[test]
fn a_registered_operator_that_is_no_origin_still_lapses() {
    let f = classify_seat(&origin(&[], &[]));
    assert_eq!(f.severity, Severity::Fail);
    assert!(f.title.contains("lapsed"), "{}", f.title);
    assert!(classify_origin_mismatch(&origin(&[], &[]), true).is_empty());
}

/// A seat list that could not be read warns beside the registry findings, and
/// the advice follows the cause.
#[test]
fn unread_seats_warn_with_advice_for_the_cause() {
    let unread = |version_mismatch| SeatsUnread {
        reason: "the reason".to_owned(),
        version_mismatch,
    };
    let fault = classify_unread_seats(&unread(false));
    assert_eq!(fault.id, "operator.origin_seats");
    assert_eq!(fault.severity, Severity::Warn);
    assert_eq!(fault.detail.as_deref(), Some("the reason"));
    assert!(fault.remediation.unwrap().starts_with("retry"));

    let mismatch = classify_unread_seats(&unread(true)).remediation.unwrap();
    assert!(!mismatch.contains("retry"), "{mismatch}");
    assert!(mismatch.contains("release that matches"), "{mismatch}");
}

/// With the seats unread, an operator with no run is not failed as lapsed,
/// and no namespace is reported as unseated.
#[test]
fn unread_seats_leave_the_participation_open() {
    let mut seat = origin(&[], &[]);
    seat.origin.seated = Err(SeatsUnread {
        reason: "the reason".to_owned(),
        version_mismatch: true,
    });
    let f = classify_seat(&seat);
    assert_eq!(f.severity, Severity::Warn);
    let detail = f.detail.unwrap();
    assert!(detail.contains("participation=no_run"), "{detail}");
    assert!(detail.contains("seated_namespaces=unread"), "{detail}");

    seat.origin.backed = vec![7];
    let findings = seat_findings(&seat, true);
    let got: Vec<_> = findings.iter().map(|f| (f.id, f.severity)).collect();
    assert_eq!(
        got,
        [
            ("operator.seat", Severity::Pass),
            ("operator.origin_seats", Severity::Warn)
        ]
    );
}
