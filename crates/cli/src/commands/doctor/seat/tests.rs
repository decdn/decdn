use alloy::primitives::U256;

use super::*;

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
