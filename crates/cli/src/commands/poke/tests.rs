use super::*;

fn addr(b: u8) -> Address {
    Address::repeat_byte(b)
}

fn plan(states: &[(u8, RunState)]) -> Plan {
    Plan {
        registry: addr(0xee),
        scanned: None,
        operators: states.iter().map(|(b, s)| (addr(*b), *s)).collect(),
    }
}

fn rendered(p: &Plan, json: bool, txs: &[B256], dry_run: bool) -> String {
    let mut buf = Vec::new();
    write_plan(&mut buf, p, json, txs, dry_run).unwrap();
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

/// A lapse set larger than one batch splits into `POKE_BATCH`-sized pokes.
#[test]
fn a_large_lapse_set_splits_into_batches() {
    let p = Plan {
        registry: addr(0xee),
        scanned: Some(250),
        operators: (0..250u16)
            .map(|i| {
                (
                    Address::left_padding_from(&i.to_be_bytes()),
                    RunState::Lapsed,
                )
            })
            .collect(),
    };
    let sizes: Vec<usize> = p
        .to_poke()
        .chunks(POKE_BATCH)
        .map(<[Address]>::len)
        .collect();
    assert_eq!(sizes, vec![100, 100, 50]);
}

#[test]
fn text_output_lists_each_operator_and_the_poke() {
    let p = plan(&[(1, RunState::Lapsed), (2, RunState::Participating)]);
    let out = rendered(&p, false, &[], true);
    assert!(out.contains(&format!("operator={:#x} state=lapsed", addr(1))));
    assert!(out.contains(&format!("operator={:#x} state=participating", addr(2))));
    assert!(!out.contains("scanned="));
    assert!(out.contains("poke=1\n"));
    assert!(out.contains("poke_tx=skipped\n"));
    assert!(out.ends_with("submitted=false dry_run=true\n"));
}

/// A scan reports how many operators it read and one line per sent batch.
#[test]
fn text_output_of_a_scan_reports_the_count_and_every_tx() {
    let mut p = plan(&[(1, RunState::Lapsed)]);
    p.scanned = Some(42);
    let txs = [B256::repeat_byte(0x01), B256::repeat_byte(0x02)];
    let out = rendered(&p, false, &txs, false);
    assert!(out.contains("scanned=42\n"));
    assert!(out.contains(&format!("poke_tx={:#x}\n", txs[0])));
    assert!(out.contains(&format!("poke_tx={:#x}\n", txs[1])));
    assert!(!out.contains("poke_tx=skipped"));
    assert!(out.ends_with("submitted=true dry_run=false\n"));
}

#[test]
fn json_output_carries_states_and_txs() {
    let mut p = plan(&[(1, RunState::Lapsed), (3, RunState::NoRun)]);
    let tx = B256::repeat_byte(0xab);
    let v: serde_json::Value = serde_json::from_str(&rendered(&p, true, &[tx], false)).unwrap();
    assert_eq!(v["scanned"], serde_json::Value::Null);
    assert_eq!(v["operators"][0]["state"], "lapsed");
    assert_eq!(v["operators"][1]["state"], "no_run");
    assert_eq!(v["poke"][0], format!("{:#x}", addr(1)));
    assert_eq!(v["poke_txs"][0], format!("{tx:#x}"));
    assert_eq!(v["submitted"], true);
    assert_eq!(v["dry_run"], false);

    p.scanned = Some(7);
    let v: serde_json::Value = serde_json::from_str(&rendered(&p, true, &[], true)).unwrap();
    assert_eq!(v["scanned"], 7);
    assert_eq!(v["poke_txs"].as_array().map(Vec::len), Some(0));
    assert_eq!(v["submitted"], false);
}

/// A removal between two pages moves the last row into a slot already read,
/// so the scan reads the list and each lapsed row's floor at one block.
#[tokio::test]
async fn a_scan_reads_every_page_at_one_block() {
    use alloy::primitives::{Bytes, U64};
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    asserter.push_success(&U64::from(0x2a));
    for rows in [100u8, 1] {
        let n = usize::from(rows);
        let page: Vec<_> = (0..rows)
            .map(|b| OperatorRegistry::NodeInfo {
                nodeId: B256::repeat_byte(b),
                ethAddress: addr(b),
                active: true,
                multiaddrs: Bytes::new(),
                regionHint: String::new(),
            })
            .collect();
        // The last page holds the one lapsed run.
        let since = vec![u64::from(rows != 1); n];
        asserter.push_success(&Bytes::from(
            OperatorRegistry::getParticipatingNodesCall::abi_encode_returns_tuple(&(
                page,
                vec![rows != 1; n],
                since,
                vec![0u64; n],
            )),
        ));
    }
    asserter.push_success(&Bytes::from(
        OperatorRegistry::floorMbpsCall::abi_encode_returns(&U256::from(100u64)),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());

    let plan = scan_plan(&OperatorRegistry::new(addr(0x11), provider))
        .await
        .unwrap();

    assert_eq!(plan.scanned, Some(101));
    assert_eq!(plan.operators, vec![(addr(0), RunState::Lapsed)]);
    let calls: Vec<String> = asserter
        .take_requests()
        .iter()
        .map(|r| format!("{r:?}"))
        .filter(|r| r.contains("eth_call"))
        .collect();
    assert_eq!(calls.len(), 3);
    for call in calls {
        assert!(call.contains("0x2a"), "{call}");
    }
}
