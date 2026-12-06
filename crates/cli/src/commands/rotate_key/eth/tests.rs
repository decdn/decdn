use alloy::signers::local::PrivateKeySigner;

use super::*;

fn plan(phase: Phase) -> Plan {
    Plan {
        registry: Address::repeat_byte(0xCB),
        old_operator: Address::repeat_byte(0x0E),
        new_operator: Address::repeat_byte(0x0F),
        phase,
        node_id: B256::repeat_byte(0x1D),
        deposit: U256::from(50_000u64),
        target_deposit: U256::ZERO,
        declared_mbps: 500,
    }
}

fn rendered(p: &Plan, json: bool, tx: Option<B256>, dry_run: bool) -> String {
    rendered_with(p, &SeatMoves::default(), json, tx, dry_run)
}

fn rendered_with(
    p: &Plan,
    seats: &SeatMoves,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> String {
    let mut buf = Vec::new();
    write_plan(&mut buf, p, seats, json, tx, dry_run).expect("write to a Vec cannot fail");
    String::from_utf8(buf).expect("output is ASCII")
}

fn moved_seats() -> SeatMoves {
    SeatMoves {
        assignment: Some(Address::repeat_byte(0x0A)),
        namespaces: vec![1, 7],
        txs: vec![B256::repeat_byte(0x01), B256::repeat_byte(0x07)],
    }
}

fn disclosure(p: &Plan) -> String {
    let mut buf = Vec::new();
    write_disclosure(&mut buf, p).expect("write to a Vec cannot fail");
    String::from_utf8(buf).expect("output is ASCII")
}

#[test]
fn same_address_migration_is_refused() {
    let addr = Address::repeat_byte(0xAA);
    let err = ensure_distinct_operator(addr, addr).expect_err("same address must be refused");
    assert!(
        format!("{err}").contains("SAME address"),
        "names the mistake: {err}"
    );
}

#[test]
fn distinct_address_migration_is_allowed() {
    ensure_distinct_operator(Address::repeat_byte(0xAA), Address::repeat_byte(0xBB))
        .expect("a genuinely different address is the whole point of this path");
}

/// A re-run after a landed migration reports `complete` only for the address
/// the registration moved to.
#[test]
fn the_complete_phase_checks_where_the_registration_went() {
    let (old, new, other) = (
        Address::repeat_byte(0x0E),
        Address::repeat_byte(0x0F),
        Address::repeat_byte(0x10),
    );
    ensure_migrated_here(old, new, new, true).expect("migrated here and registered");
    let never = ensure_migrated_here(old, Address::ZERO, new, true).unwrap_err();
    assert!(format!("{never}").contains("not registered"), "{never}");
    let elsewhere = ensure_migrated_here(old, other, new, true).unwrap_err();
    assert!(
        format!("{elsewhere}").contains(&format!("{other:#x}")),
        "names where it went: {elsewhere}"
    );
    let gone = ensure_migrated_here(old, new, new, false).unwrap_err();
    assert!(format!("{gone}").contains("deregistered"), "{gone}");
}

#[test]
fn a_fresh_target_has_no_problem() {
    assert_eq!(TargetState::default().problem(), None);
}

#[test]
fn every_used_target_state_is_named() {
    let cases = [
        (
            TargetState {
                has_record: true,
                ..TargetState::default()
            },
            "registered before",
        ),
        (
            TargetState {
                migrated: true,
                ..TargetState::default()
            },
            "migrated",
        ),
        (
            TargetState {
                has_node_id: true,
                ..TargetState::default()
            },
            "node id",
        ),
    ];
    for (state, needle) in cases {
        let problem = state.problem().expect("a used target is refused");
        assert!(problem.contains(needle), "{state:?}: {problem}");
    }
}

/// `migrate` folds a deposit the target already holds into the moved one, so
/// a target someone funded is still a valid target.
#[test]
fn a_target_deposit_joins_the_moved_deposit() {
    let silent = disclosure(&plan(Phase::Migrate));
    assert!(!silent.contains("already holds"), "{silent}");
    let s = disclosure(&Plan {
        target_deposit: U256::from(7u64),
        ..plan(Phase::Migrate)
    });
    assert!(
        s.contains(&format!(
            "{:#x} already holds 7 base units",
            Address::repeat_byte(0x0F)
        )),
        "names the target's deposit: {s}"
    );
    assert!(s.contains("joins the moved deposit"), "{s}");
}

#[test]
fn disclosure_names_what_moves_and_what_restarts() {
    let s = disclosure(&plan(Phase::Migrate));
    assert!(
        s.contains(&format!("{:#x}", B256::repeat_byte(0x1D))),
        "names the node id: {s}"
    );
    assert!(s.contains("50000 base units"), "names the deposit: {s}");
    assert!(s.contains("500 Mbps"), "names the declared capacity: {s}");
    assert!(s.contains("node id stays"), "{s}");
    assert!(s.contains("Tenure restarts"), "{s}");
    assert!(s.contains("can never register again"), "{s}");
    assert!(
        s.contains("pruneInactiveOrigin"),
        "names the seat move: {s}"
    );
    assert!(s.contains("identity.eth_keystore"), "{s}");
    assert!(s.contains("voucherSigner"), "{s}");
}

#[test]
fn report_lists_every_key() {
    let tx = B256::repeat_byte(0xAB);
    let s = rendered(&plan(Phase::Migrate), false, Some(tx), false);
    for line in [
        "key=eth".to_owned(),
        "phase=migrate".to_owned(),
        format!("registry={:#x}", Address::repeat_byte(0xCB)),
        format!("old_operator={:#x}", Address::repeat_byte(0x0E)),
        format!("new_operator={:#x}", Address::repeat_byte(0x0F)),
        format!("node_id={:#x}", B256::repeat_byte(0x1D)),
        "deposit_base=50000".to_owned(),
        "declared_mbps=500".to_owned(),
        format!("migrate_tx={tx:#x}"),
        "origin_assignment=none".to_owned(),
        "seat_namespaces=none".to_owned(),
        "seat_txs=none".to_owned(),
        "submitted=true dry_run=false".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }
}

#[test]
fn json_carries_the_phase_and_the_tx() {
    let s = rendered(&plan(Phase::Complete), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert_eq!(v["key"], "eth");
    assert_eq!(v["phase"], "complete");
    assert_eq!(v["submitted"], false);
    assert!(v["migrate_tx"].is_null(), "present-and-null: {s}");
    assert_eq!(
        v["deposit_base"], "50000",
        "base units are a decimal STRING: 1e18-scaled values overflow a JSON number"
    );
}

#[test]
fn dry_run_is_distinguishable_from_a_failed_send() {
    let dry = rendered(&plan(Phase::Migrate), false, None, true);
    assert!(dry.contains("submitted=false dry_run=true"), "{dry}");
    let failed = rendered(&plan(Phase::Migrate), false, None, false);
    assert!(failed.contains("submitted=false dry_run=false"), "{failed}");
}

/// The registry's digest is already the EIP-191 eth-signed-message hash, so
/// the acceptance is a raw signature over it: it must recover to the new key
/// as a prehash, with no second EIP-191 wrap.
#[tokio::test]
async fn the_acceptance_recovers_to_the_new_key_over_the_raw_digest() {
    let signer = PrivateKeySigner::random();
    let digest = B256::repeat_byte(0x42);
    let acceptance = sign_acceptance(&signer, digest).await.unwrap();
    assert_eq!(acceptance.len(), 65);
    let sig = alloy::primitives::Signature::try_from(acceptance.as_ref()).unwrap();
    assert_eq!(
        sig.recover_address_from_prehash(&digest).unwrap(),
        signer.address()
    );
    // A `sign_message` wrap would recover to a different address here.
    assert_ne!(
        sig.recover_address_from_msg(digest.as_slice()).ok(),
        Some(signer.address())
    );
}

/// `migrate` is the single transaction this path sends, with the new address
/// and the acceptance as its arguments.
#[tokio::test]
async fn send_migrate_sends_one_migrate_call() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let registry_addr = Address::repeat_byte(0xCB);
    let rpc = ScriptedRpc::mined(mined_receipt(registry_addr, Vec::new()));
    let registry = OperatorRegistry::new(registry_addr, rpc.clone().provider());
    let new_operator = Address::repeat_byte(0x0F);
    let acceptance = Bytes::from(vec![0x11; 65]);
    let mut tx = None;
    send_migrate(&registry, new_operator, acceptance.clone(), &mut tx)
        .await
        .unwrap();

    let sent = rpc.sent_inputs();
    assert_eq!(
        sent.iter().map(|b| b.to_vec()).collect::<Vec<_>>(),
        vec![
            OperatorRegistry::migrateCall {
                newAddress: new_operator,
                acceptance,
            }
            .abi_encode()
        ]
    );
    assert!(tx.is_some(), "the landed migrate is recorded");
}

#[test]
fn a_failed_migration_outranks_a_failed_receipt() {
    let mut stderr = Vec::new();
    let err = settle_receipt(
        Err(anyhow::anyhow!("migrate reverted")),
        Err(io::Error::from(io::ErrorKind::BrokenPipe)),
        &mut stderr,
    )
    .unwrap_err();
    assert!(format!("{err}").contains("migrate reverted"), "{err}");
    assert!(
        String::from_utf8(stderr)
            .unwrap()
            .contains("failed to write the result receipt"),
    );
}

#[test]
fn a_lost_receipt_after_a_landed_migration_is_an_error() {
    let err = settle_receipt(
        Ok(()),
        Err(io::Error::from(io::ErrorKind::BrokenPipe)),
        &mut Vec::new(),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("re-run"), "{err:#}");
}

/// The report names the namespaces whose seat moved and one prune per
/// namespace.
#[test]
fn report_lists_the_moved_seats() {
    let s = rendered_with(&plan(Phase::Complete), &moved_seats(), false, None, false);
    for line in [
        format!("origin_assignment={:#x}", Address::repeat_byte(0x0A)),
        "seat_namespaces=1,7".to_owned(),
        format!(
            "seat_txs={:#x},{:#x}",
            B256::repeat_byte(0x01),
            B256::repeat_byte(0x07)
        ),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }
}

#[test]
fn json_carries_the_moved_seats() {
    let s = rendered_with(&plan(Phase::Migrate), &moved_seats(), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert_eq!(
        v["origin_assignment"],
        format!("{:#x}", Address::repeat_byte(0x0A))
    );
    assert_eq!(v["seat_namespaces"], serde_json::json!([1, 7]));
    assert_eq!(
        v["seat_txs"],
        serde_json::json!([
            format!("{:#x}", B256::repeat_byte(0x01)),
            format!("{:#x}", B256::repeat_byte(0x07)),
        ])
    );

    let none = rendered(&plan(Phase::Migrate), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&none).expect("valid JSON");
    assert!(v["origin_assignment"].is_null(), "present-and-null: {none}");
    assert_eq!(v["seat_namespaces"], serde_json::json!([]));
    assert_eq!(v["seat_txs"], serde_json::json!([]));
}

/// A seat moves through one `pruneInactiveOrigin(namespace, old)` call: the
/// contract seats the address the old one migrated to.
#[tokio::test]
async fn send_prune_sends_one_prune_call() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let assignment_addr = Address::repeat_byte(0x0A);
    let rpc = ScriptedRpc::mined(mined_receipt(assignment_addr, Vec::new()));
    let assignment = OriginAssignment::new(assignment_addr, rpc.clone().provider());
    let old_operator = Address::repeat_byte(0x0E);
    let mut tx = None;
    send_prune(&assignment, 7, old_operator, &mut tx)
        .await
        .unwrap();

    let sent = rpc.sent_inputs();
    assert_eq!(
        sent.iter().map(|b| b.to_vec()).collect::<Vec<_>>(),
        vec![
            OriginAssignment::pruneInactiveOriginCall {
                namespaceId: U256::from(7u64),
                operator: old_operator,
            }
            .abi_encode()
        ]
    );
    assert!(tx.is_some(), "the landed prune is recorded");
}
