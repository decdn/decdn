use super::*;

fn plan(old: u64, new: u64) -> Plan {
    run_plan(old, new, 0, 0)
}

/// A plan with the run's floor (`0` for no live run) and the live minimum.
fn run_plan(old: u64, new: u64, run_floor: u64, min_declared: u64) -> Plan {
    Plan {
        operator: Address::repeat_byte(0x01),
        registry: Address::repeat_byte(0x02),
        old_mbps: U256::from(old),
        new_mbps: U256::from(new),
        run_floor: U256::from(run_floor),
        min_declared: U256::from(min_declared),
    }
}

fn rendered(p: &Plan, json: bool, tx: Option<B256>, dry_run: bool) -> String {
    let mut buf = Vec::new();
    write_plan(&mut buf, p, json, tx, dry_run).unwrap();
    String::from_utf8(buf).unwrap()
}

#[test]
fn an_unchanged_declaration_is_skipped() {
    assert!(!plan(500, 500).needs_declare());
    assert!(plan(500, 800).needs_declare());
    assert!(plan(0, 100).needs_declare());
}

/// `declareMbps` during a run lowers the run's floor to a lower live
/// minimum, so an unchanged figure under the old floor still declares.
#[test]
fn an_unchanged_declaration_under_a_cut_floor_declares() {
    let p = run_plan(200, 200, 500, 100);
    assert!(p.floor_cut());
    assert!(p.needs_declare());
    assert_eq!(p.effective_mbps(), U256::from(200u64));
}

#[test]
fn a_floor_cut_that_changes_nothing_sends_nothing() {
    // The figure is at or above the run's floor: the cut costs gas and
    // saves nothing.
    let p = run_plan(600, 600, 500, 100);
    assert!(!p.floor_cut());
    assert!(!p.needs_declare());
    // No live run: the floor is the one a join takes.
    let p = run_plan(200, 200, 0, 100);
    assert!(!p.floor_cut());
    assert!(!p.needs_declare());
    // No cut pending: the minimum is not below the run's floor.
    let p = run_plan(200, 200, 500, 500);
    assert!(!p.floor_cut());
    assert!(!p.needs_declare());
}

#[test]
fn effective_mbps_with_no_run_takes_the_join_floor() {
    assert_eq!(run_plan(0, 50, 0, 100).effective_mbps(), U256::from(100u64));
    assert_eq!(
        run_plan(0, 500, 0, 100).effective_mbps(),
        U256::from(500u64)
    );
}

#[test]
fn effective_mbps_during_a_run_keeps_or_lowers_the_floor() {
    // No declaration is sent: the run's own floor stands.
    assert_eq!(
        run_plan(250, 250, 200, 100).effective_mbps(),
        U256::from(250u64)
    );
    assert_eq!(
        run_plan(50, 50, 200, 200).effective_mbps(),
        U256::from(200u64)
    );
    // A declaration lowers the floor to a lower `minDeclaredMbps`.
    assert_eq!(
        run_plan(60, 50, 200, 100).effective_mbps(),
        U256::from(100u64)
    );
    // ...and never raises it.
    assert_eq!(
        run_plan(60, 50, 80, 100).effective_mbps(),
        U256::from(80u64)
    );
}

#[test]
fn report_names_old_and_new_and_the_next_epoch() {
    let tx = B256::repeat_byte(0xd4);
    let s = rendered(&plan(500, 800), false, Some(tx), false);
    for line in [
        format!("operator={:#x}", Address::repeat_byte(0x01)),
        format!("registry={:#x}", Address::repeat_byte(0x02)),
        "old_mbps=500".to_owned(),
        "new_mbps=800".to_owned(),
        "needs_declare=true".to_owned(),
        "floor_cut=false".to_owned(),
        "effective_mbps=800".to_owned(),
        "effective=next_epoch".to_owned(),
        format!("declare_tx={tx:#x}"),
        "submitted=true dry_run=false".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }
}

#[test]
fn a_noop_run_is_not_a_dry_run() {
    let s = rendered(&plan(500, 500), false, None, false);
    assert!(s.contains("needs_declare=false"), "{s}");
    assert!(s.contains("declare_tx=skipped"), "{s}");
    assert!(s.contains("submitted=false dry_run=false"), "{s}");
}

#[test]
fn json_shape() {
    let v: serde_json::Value =
        serde_json::from_str(&rendered(&plan(0, 100), true, None, true)).unwrap();
    assert_eq!(v["old_mbps"], "0");
    assert_eq!(v["new_mbps"], "100");
    assert_eq!(v["needs_declare"], true);
    assert_eq!(v["floor_cut"], false);
    assert_eq!(v["effective_mbps"], "100");
    assert_eq!(v["effective"], "next_epoch");
    assert!(v["declare_tx"].is_null());
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["submitted"], false);
}

#[test]
fn raises_run_only_for_a_raise_of_a_live_run() {
    assert!(run_plan(100, 500, 100, 100).raises_run());
    assert!(
        !plan(100, 500).raises_run(),
        "no run: the join checks the cover"
    );
    assert!(!run_plan(500, 100, 100, 100).raises_run(), "a cut");
    assert!(
        !run_plan(50, 80, 100, 100).raises_run(),
        "still under the floor"
    );
    assert!(
        !run_plan(300, 300, 100, 100).raises_run(),
        "nothing to send"
    );
}

#[test]
fn uncovered_raise_refuses_a_raise_the_deposit_does_not_cover() {
    let p = run_plan(100, 500, 100, 100);
    let rate = U256::from(10u64);
    let err = uncovered_raise(&p, U256::from(4_999u64), rate).unwrap();
    assert!(
        err.contains("does not cover one epoch at 500 Mbps (5000 base units)"),
        "{err}"
    );
    assert!(
        err.contains("decdn node deposit fund --amount 0.000000000000000001"),
        "{err}"
    );
    assert!(uncovered_raise(&p, U256::from(5_000u64), rate).is_none());
    assert!(uncovered_raise(&plan(100, 500), U256::ZERO, rate).is_none());
    assert!(uncovered_raise(&run_plan(500, 100, 100, 100), U256::ZERO, rate).is_none());
}
