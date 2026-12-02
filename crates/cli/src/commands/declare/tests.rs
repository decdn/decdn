use super::*;

fn plan(old: u64, new: u64) -> Plan {
    Plan {
        operator: Address::repeat_byte(0x01),
        registry: Address::repeat_byte(0x02),
        old_mbps: U256::from(old),
        new_mbps: U256::from(new),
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
    assert_eq!(v["effective"], "next_epoch");
    assert!(v["declare_tx"].is_null());
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["submitted"], false);
}
