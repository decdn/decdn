use super::*;

fn addr(b: u8) -> Address {
    Address::repeat_byte(b)
}

fn plan(states: &[(u8, RunState)]) -> Plan {
    Plan {
        registry: addr(0xee),
        operators: states.iter().map(|(b, s)| (addr(*b), *s)).collect(),
    }
}

fn rendered(p: &Plan, json: bool, tx: Option<B256>, dry_run: bool) -> String {
    let mut buf = Vec::new();
    write_plan(&mut buf, p, json, tx, dry_run).unwrap();
    String::from_utf8(buf).unwrap()
}

/// A live run is participating; a zero `participatingSince` with a floor is
/// a lapsed run not yet settled; with no floor there is no run.
#[test]
fn classify_reads_since_then_floor() {
    assert_eq!(
        RunState::classify(7, U256::from(100u64)),
        RunState::Participating
    );
    assert_eq!(RunState::classify(0, U256::from(100u64)), RunState::Lapsed);
    assert_eq!(RunState::classify(0, U256::ZERO), RunState::NoRun);
}

/// Only lapsed operators are poked, in the order given.
#[test]
fn only_lapsed_operators_are_poked() {
    let p = plan(&[
        (1, RunState::Lapsed),
        (2, RunState::Participating),
        (3, RunState::NoRun),
        (4, RunState::Lapsed),
    ]);
    assert_eq!(p.to_poke(), vec![addr(1), addr(4)]);
    assert!(plan(&[(2, RunState::Participating)]).to_poke().is_empty());
}

/// Repeats collapse to the first occurrence, and the zero address is refused.
#[test]
fn parse_operators_dedups_and_rejects_zero() {
    let a = format!("{:#x}", addr(1));
    let b = format!("{:#x}", addr(2));
    let parsed = parse_operators(&[a.clone(), b, a]).unwrap();
    assert_eq!(parsed, vec![addr(1), addr(2)]);
    assert!(parse_operators(&[format!("{:#x}", Address::ZERO)]).is_err());
    assert!(parse_operators(&["not-an-address".to_owned()]).is_err());
}

#[test]
fn text_output_lists_each_operator_and_the_poke() {
    let p = plan(&[(1, RunState::Lapsed), (2, RunState::Participating)]);
    let out = rendered(&p, false, None, true);
    assert!(out.contains(&format!("operator={:#x} state=lapsed", addr(1))));
    assert!(out.contains(&format!("operator={:#x} state=participating", addr(2))));
    assert!(out.contains("poke=1\n"));
    assert!(out.contains("poke_tx=skipped\n"));
    assert!(out.ends_with("submitted=false dry_run=true\n"));
}

#[test]
fn json_output_carries_states_and_tx() {
    let p = plan(&[(1, RunState::Lapsed), (3, RunState::NoRun)]);
    let tx = B256::repeat_byte(0xab);
    let v: serde_json::Value = serde_json::from_str(&rendered(&p, true, Some(tx), false)).unwrap();
    assert_eq!(v["operators"][0]["state"], "lapsed");
    assert_eq!(v["operators"][1]["state"], "no_run");
    assert_eq!(v["poke"][0], format!("{:#x}", addr(1)));
    assert_eq!(v["poke_tx"], format!("{tx:#x}"));
    assert_eq!(v["submitted"], true);
    assert_eq!(v["dry_run"], false);
}
