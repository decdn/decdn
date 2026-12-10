use super::*;

fn plan(registered: bool, deposit: u64) -> Plan {
    Plan {
        registry: Address::repeat_byte(0xCB),
        registered,
        migrated: false,
        declared_mbps: 1000,
        deposit_before: U256::from(deposit),
        deposit_after: None,
    }
}

fn rendered(p: &Plan, json: bool, tx: Option<B256>, dry_run: bool) -> String {
    let mut buf = Vec::new();
    write_plan(&mut buf, p, json, tx, dry_run).expect("write to a Vec cannot fail");
    String::from_utf8(buf).expect("output is ASCII")
}

#[test]
fn unregistered_operator_gets_both_routes() {
    let err = ensure_registered(&plan(false, 0)).expect_err("unregistered must not proceed");
    let msg = format!("{err}");
    assert!(msg.contains("node register"), "names re-entry: {msg}");
    assert!(msg.contains("deposit withdraw"), "names the exit: {msg}");
}

/// A migrated-away address can never register again, so the message names
/// the address the registration moved to instead of re-entry.
#[test]
fn a_migrated_address_is_not_told_to_register() {
    let p = Plan {
        migrated: true,
        ..plan(false, 0)
    };
    let msg = format!("{}", ensure_registered(&p).unwrap_err());
    assert!(msg.contains("migrated"), "{msg}");
    assert!(!msg.contains("re-enters"), "{msg}");
}

#[test]
fn registered_operator_proceeds() {
    ensure_registered(&plan(true, 5_000)).expect("a registered node is deregisterable");
}

/// An operator reading "deregister" as "refund" is the misconception the
/// disclosure exists for.
#[test]
fn disclosure_names_the_deposit_and_the_withdrawal() {
    let mut buf = Vec::new();
    write_disclosure(&mut buf, &plan(true, 5_000)).expect("write to a Vec cannot fail");
    let s = String::from_utf8(buf).expect("output is ASCII");
    assert!(s.contains("5000 base units"), "{s}");
    assert!(s.contains("stays in the registry"), "{s}");
    assert!(s.contains("decdn node deposit withdraw"), "{s}");
    assert!(s.contains("decdn node register"), "{s}");
}

#[test]
fn withdraw_hint_only_when_a_deposit_is_left() {
    let hint = withdraw_hint(&plan(false, 7)).expect("a deposit is left");
    assert!(hint.contains("7 base units"), "{hint}");
    assert!(hint.contains("decdn node deposit withdraw"), "{hint}");
    assert!(withdraw_hint(&plan(false, 0)).is_none());
    // The read-back figure wins over the pre-flight one.
    let after = Plan {
        deposit_after: Some(U256::from(5u64)),
        ..plan(false, 7)
    };
    assert!(withdraw_hint(&after).unwrap().contains("5 base units"));
    let emptied = Plan {
        deposit_after: Some(U256::ZERO),
        ..plan(false, 7)
    };
    assert!(withdraw_hint(&emptied).is_none());
}

#[test]
fn dry_run_reports_no_tx_and_is_distinguishable_from_a_failed_send() {
    let dry = rendered(&plan(true, 1), false, None, true);
    assert!(dry.contains("deregister_tx=skipped"), "{dry}");
    assert!(dry.contains("deposit_before_base=1"), "{dry}");
    assert!(dry.contains("deposit_after_base=unknown"), "{dry}");
    assert!(dry.contains("submitted=false dry_run=true"), "{dry}");

    let failed = rendered(&plan(true, 1), false, None, false);
    assert!(
        failed.contains("submitted=false dry_run=false"),
        "a failed send is not a preview: {failed}"
    );
}

#[test]
fn json_carries_the_state_and_the_tx() {
    let tx = B256::repeat_byte(0xAB);
    let landed = Plan {
        deposit_after: Some(U256::from(4_000u64)),
        ..plan(true, 5_000)
    };
    let s = rendered(&landed, true, Some(tx), false);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert_eq!(v["submitted"], true);
    assert_eq!(v["registered"], true);
    assert_eq!(v["declared_mbps"], 1000);
    assert_eq!(
        v["deposit_before_base"], "5000",
        "base units are a decimal STRING: 1e18-scaled values overflow a JSON number"
    );
    assert_eq!(v["deposit_after_base"], "4000");
    assert_eq!(v["deregister_tx"], format!("{tx:#x}"));
}

#[test]
fn json_null_tx_on_a_dry_run() {
    let s = rendered(&plan(true, 0), true, None, true);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert!(v["deregister_tx"].is_null(), "{s}");
    assert!(v["deposit_after_base"].is_null(), "{s}");
    assert_eq!(v["dry_run"], true);
}
