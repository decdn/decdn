use alloy::primitives::{address, b256, bytes};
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

const ASSIGNMENT: Address = Address::repeat_byte(0x0A);

/// Three seats: one moved, one gone before its prune, one never tried.
fn moved_seats() -> SeatMoves {
    SeatMoves {
        assignment: Some(ASSIGNMENT),
        seats: Some(vec![
            (1, PruneOutcome::Confirmed(B256::repeat_byte(0x01))),
            (7, PruneOutcome::Gone),
            (9, PruneOutcome::NotAttempted),
        ]),
    }
}

fn disclosure(p: &Plan) -> String {
    disclosure_with(p, Some(ASSIGNMENT))
}

fn disclosure_with(p: &Plan, assignment: Option<Address>) -> String {
    let mut buf = Vec::new();
    write_disclosure(&mut buf, p, assignment).expect("write to a Vec cannot fail");
    String::from_utf8(buf).expect("output is ASCII")
}

fn warning(seats: &SeatMoves) -> String {
    let mut buf = Vec::new();
    write_seat_warning(&mut buf, seats);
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
    assert!(
        s.contains(&format!("{ASSIGNMENT:#x}")),
        "names the contract: {s}"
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
        "seat_namespaces=unread".to_owned(),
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

/// The acceptance is a fixed vector made with Foundry, not with this crate:
///
/// ```bash
/// TAG=$(cast keccak "decdn.OperatorRegistry.migrate")
/// ENC=$(cast abi-encode "f(bytes32,uint256,address,address,address,bytes32)" \
///     $TAG 421614 0x$(printf 'cb%.0s' {1..20}) 0x$(printf '0e%.0s' {1..20}) \
///     0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A 0x$(printf '33%.0s' {1..32}))
/// MSG=$(cast keccak $ENC)
/// cast wallet sign --private-key 0x$(printf '11%.0s' {1..32}) $MSG
/// ```
///
/// `OperatorRegistry` at that address, on that chain and with those terms
/// accepts the signature: its `migrationDigest` is the EIP-191 hash of `MSG`.
#[tokio::test]
async fn the_acceptance_matches_the_registry_vector() {
    let signer = PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap();
    assert_eq!(
        signer.address(),
        address!("0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A")
    );
    let message = acceptance_message(
        421_614,
        Address::repeat_byte(0xCB),
        Address::repeat_byte(0x0E),
        signer.address(),
        B256::repeat_byte(0x33),
    );
    assert_eq!(
        message,
        b256!("0x49feae212d2553016f0e8868828340854693967bf45d41179fc07162c2f12687")
    );
    assert_eq!(
        sign_acceptance(&signer, message).await.unwrap(),
        bytes!(
            "0xea6e81135490d528f75dc5d378bf198e7f57fc119eeea4d94c17d710b10e3cdc"
            "4f9a7b976936c920ff2997d2ebc9bcfb1dd7e5e4ea4ec35d7c3a7cd821aaa233"
            "1b"
        )
    );
}

/// The new key signs a message built from the given chain id, the registry
/// address, both addresses and the embedded terms. `migrate` makes one contract
/// read, `currentTermsHash`, so the second scripted answer stays unread.
#[tokio::test]
async fn migrate_signs_only_the_message_it_computes() {
    use alloy::sol_types::{SolCall, SolValue};
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let signer = PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap();
    let mut plan = plan(Phase::Migrate);
    plan.new_operator = signer.address();
    let answer = B256::repeat_byte(0x42);
    let rpc = ScriptedRpc::mined(mined_receipt(plan.registry, Vec::new())).answering_calls([
        terms::terms_hash().abi_encode().into(),
        answer.abi_encode().into(),
    ]);
    let registry = OperatorRegistry::new(plan.registry, rpc.clone().provider());
    let mut tx = None;
    migrate(&registry, 421_614, &plan, &signer, true, &mut tx)
        .await
        .unwrap();

    let sent = rpc.sent_inputs();
    assert_eq!(sent.len(), 1, "one transaction");
    let call = OperatorRegistry::migrateCall::abi_decode(&sent[0]).unwrap();
    assert_eq!(call.newAddress, plan.new_operator);
    let message = acceptance_message(
        421_614,
        plan.registry,
        plan.old_operator,
        plan.new_operator,
        terms::terms_hash(),
    );
    let sig = alloy::primitives::Signature::try_from(call.acceptance.as_ref()).unwrap();
    assert_eq!(
        sig.recover_address_from_msg(message).unwrap(),
        signer.address(),
        "the acceptance covers the computed message"
    );
    assert!(!rpc.calls_drained(), "one contract read");
}

/// `migrate` signs and sends nothing unless the embedded terms are the
/// registry's current ones and the operator accepts them.
#[tokio::test]
async fn migrate_sends_nothing_without_accepted_current_terms() {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let signer = PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).unwrap();
    let mut plan = plan(Phase::Migrate);
    plan.new_operator = signer.address();
    for (current, accept) in [
        (B256::repeat_byte(0x33), true),
        (terms::terms_hash(), false),
    ] {
        let rpc = ScriptedRpc::mined(mined_receipt(plan.registry, Vec::new()))
            .answering_calls([current.abi_encode().into()]);
        let registry = OperatorRegistry::new(plan.registry, rpc.clone().provider());
        let mut tx = None;
        let err = migrate(&registry, 421_614, &plan, &signer, accept, &mut tx)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("operator terms"), "{err:#}");
        assert!(rpc.sent_inputs().is_empty(), "nothing is sent");
        assert!(tx.is_none());
    }
}

/// An endpoint that answers every read a migration makes, with `chain_ids` as
/// its successive `eth_chainId` answers (the last one repeats). It keeps each
/// raw transaction and refuses it.
struct Endpoint {
    old_operator: Address,
    /// The old address already migrated to this one, which is registered.
    migrated_to: Option<Address>,
    /// How the `assignedOrigins` read fails: with this message under the
    /// JSON-RPC error code `3`.
    page_error: &'static str,
    chain_ids: std::sync::Mutex<Vec<u64>>,
    methods: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    raw_txs: std::sync::Arc<std::sync::Mutex<Vec<Bytes>>>,
}

impl Endpoint {
    fn call(&self, data: &[u8]) -> Vec<u8> {
        use alloy::sol_types::SolCall as _;
        use decdn_incentive::operator_registry::OperatorRegistry as R;
        let (selector, args) = data.split_at(4);
        if selector == R::migratedToCall::SELECTOR {
            let old = args.ends_with(self.old_operator.as_slice());
            let to = self.migrated_to.filter(|_| old);
            return to.unwrap_or(Address::ZERO).abi_encode();
        }
        if selector == OriginAssignment::assignedNamespaceCountCall::SELECTOR {
            return U256::from(1u64).abi_encode();
        }
        if selector == R::getNodeByAddressCall::SELECTOR {
            let holder = self.migrated_to.unwrap_or(self.old_operator);
            let held = args.ends_with(holder.as_slice());
            return R::getNodeByAddressCall::abi_encode_returns(&R::NodeInfo {
                nodeId: if held {
                    B256::repeat_byte(0x1D)
                } else {
                    B256::ZERO
                },
                ethAddress: if held { holder } else { Address::ZERO },
                active: held,
                multiaddrs: Bytes::new(),
                regionHint: String::new(),
            });
        }
        if selector == R::currentTermsHashCall::SELECTOR {
            return R::currentTermsHashCall::abi_encode_returns(&terms::terms_hash());
        }
        // Every other read is a word, or two, that is zero for a fresh target.
        vec![0; 64]
    }
}

impl wiremock::Respond for Endpoint {
    fn respond(&self, request: &wiremock::Request) -> wiremock::ResponseTemplate {
        use alloy::sol_types::SolCall as _;
        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        let method = body["method"].as_str().unwrap();
        self.methods.lock().unwrap().push(method.to_owned());
        let result = match method {
            "eth_chainId" => {
                let mut ids = self.chain_ids.lock().unwrap();
                let id = if ids.len() > 1 { ids.remove(0) } else { ids[0] };
                serde_json::json!(format!("{id:#x}"))
            }
            "eth_call" => {
                let call = &body["params"][0];
                let data = call["input"].as_str().or(call["data"].as_str()).unwrap();
                let data = alloy::hex::decode(data).unwrap();
                if data.starts_with(&OriginAssignment::assignedOriginsCall::SELECTOR) {
                    return wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "error": {"code": 3, "message": self.page_error},
                    }));
                }
                let answer = self.call(&data);
                serde_json::json!(alloy::hex::encode_prefixed(answer))
            }
            "eth_blockNumber" => serde_json::json!("0x2a"),
            "eth_estimateGas" => serde_json::json!("0x5208"),
            "eth_getTransactionCount" => serde_json::json!("0x0"),
            "eth_feeHistory" => serde_json::json!({
                "oldestBlock": "0x1",
                "baseFeePerGas": ["0x1", "0x1"],
                "gasUsedRatio": [0.5],
                "reward": [["0x1"]],
            }),
            other => {
                if other == "eth_sendRawTransaction" {
                    let raw = body["params"][0].as_str().unwrap().parse().unwrap();
                    self.raw_txs.lock().unwrap().push(raw);
                }
                return wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "error": {"code": -32000, "message": format!("{other} is refused")},
                }));
            }
        };
        wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": body["id"],
            "result": result,
        }))
    }
}

/// What a run of the command asked of its endpoint.
struct Ran {
    result: anyhow::Result<()>,
    methods: Vec<String>,
    raw_txs: Vec<Bytes>,
    new_operator: Address,
    old_operator: Address,
}

/// Run `rotate-key --key eth` for the configured chain 421614 against an
/// endpoint that reports `chain_ids` in turn.
async fn run_against(chain_ids: &[u64], extra: &[&str]) -> Ran {
    run_on(chain_ids, extra, false, "").await
}

/// [`run_against`], with the old address already migrated when `migrated`,
/// and an `assignedOrigins` read that fails with `page_error`.
async fn run_on(
    chain_ids: &[u64],
    extra: &[&str],
    migrated: bool,
    page_error: &'static str,
) -> Ran {
    use clap::Parser as _;
    #[derive(clap::Parser)]
    struct Command {
        #[command(flatten)]
        args: cli::RotateKeyArgs,
    }

    let dir = tempfile::tempdir().unwrap();
    let password = dir.path().join("password");
    std::fs::write(&password, "pw").unwrap();
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let mut operators = Vec::new();
    for name in ["old", "new"] {
        let home = dir.path().join(name);
        decdn_common::identity::ensure_data_dir(&home).unwrap();
        operators
            .push(decdn_incentive::eth_identity::generate_and_persist(&home, "pw", false).unwrap());
    }

    let endpoint = Endpoint {
        old_operator: operators[0],
        migrated_to: migrated.then_some(operators[1]),
        page_error,
        chain_ids: std::sync::Mutex::new(chain_ids.to_vec()),
        methods: std::sync::Arc::default(),
        raw_txs: std::sync::Arc::default(),
    };
    let (methods, raw_txs) = (endpoint.methods.clone(), endpoint.raw_txs.clone());
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(endpoint)
        .mount(&server)
        .await;

    let path = |p: &str| dir.path().join(p).display().to_string();
    let (config, password) = (path("config.toml"), path("password"));
    let (old, new) = (path("old/keystore.json"), path("new/keystore.json"));
    let registry = format!("{REGISTRY:#x}");
    let uri = server.uri();
    let mut line = vec![
        "rotate-key",
        "--key",
        "eth",
        "--yes",
        "--accept-terms",
        "--config",
        &config,
        "--keystore-password-file",
        &password,
        "--keystore",
        &old,
        "--new-keystore",
        &new,
        "--rpc-url",
        &uri,
        "--chain-id",
        "421614",
        "--operator-registry-address",
        &registry,
    ];
    line.extend_from_slice(extra);
    let args = Command::try_parse_from(line).unwrap().args;
    let result = run(&args, None).await;
    let (methods, raw_txs) = (
        methods.lock().unwrap().clone(),
        raw_txs.lock().unwrap().clone(),
    );
    Ran {
        result,
        methods,
        raw_txs,
        old_operator: operators[0],
        new_operator: operators[1],
    }
}

const REGISTRY: Address = Address::repeat_byte(0xCB);

/// An endpoint of another chain is refused before any other request, in a dry
/// run too, and the error names both chain ids.
#[tokio::test]
async fn an_endpoint_of_another_chain_is_refused_first() {
    for extra in [&["--dry-run"][..], &[]] {
        let ran = run_against(&[42_161], extra).await;
        let err = format!("{:#}", ran.result.unwrap_err());
        assert!(err.contains("chain_id is 421614"), "{err}");
        assert!(err.contains("serves chain 42161"), "{err}");
        assert_eq!(ran.methods, ["eth_chainId"]);
    }
}

const ASSIGNMENT_FLAG: [&str; 2] = [
    "--origin-assignment-address",
    "0x2222222222222222222222222222222222222222",
];

/// A migration reads the origin seats before it sends anything, so a contract
/// it cannot read leaves the registration where it is.
#[tokio::test]
async fn unreadable_seats_stop_a_migration_before_it_sends() {
    for (page_error, mismatch) in [
        ("execution reverted", true),
        ("execution reverted: NotNow", false),
    ] {
        let ran = run_on(&[421_614], &ASSIGNMENT_FLAG, false, page_error).await;
        let err = format!("{:#}", ran.result.unwrap_err());
        assert!(ran.raw_txs.is_empty(), "{err}: {:?}", ran.methods);
        assert!(err.contains("sent nothing"), "{err}");
        assert_eq!(err.contains("different versions"), mismatch, "{err}");
        assert_eq!(err.contains("release that matches"), mismatch, "{err}");
        assert!(!err.contains("the registration moved"), "{err}");
    }
}

/// After a landed migration the advice follows the cause: a re-run finishes
/// the move after an RPC fault, and needs another release after a version
/// mismatch.
#[tokio::test]
async fn unreadable_seats_after_the_migration_say_what_helps() {
    for (page_error, mismatch) in [
        ("execution reverted", true),
        ("execution reverted: NotNow", false),
    ] {
        let ran = run_on(&[421_614], &ASSIGNMENT_FLAG, true, page_error).await;
        let err = format!("{:#}", ran.result.unwrap_err());
        assert!(err.contains("the registration moved"), "{err}");
        assert_eq!(err.contains("different versions"), mismatch, "{err}");
        assert_eq!(err.contains("release that matches"), mismatch, "{err}");
        assert_eq!(
            err.contains("re-run this command to move them"),
            !mismatch,
            "{err}"
        );
    }
}

/// The acceptance and the transaction carry the configured chain id, whatever
/// the endpoint reports after the first check.
#[tokio::test]
async fn a_migration_signs_for_the_configured_chain() {
    use alloy::consensus::{Transaction as _, TxEnvelope};
    use alloy::eips::eip2718::Decodable2718 as _;
    use alloy::sol_types::SolCall as _;

    let ran = run_against(&[421_614, 42_161], &[]).await;
    ran.result
        .expect_err("the endpoint refuses the transaction");
    assert_eq!(ran.raw_txs.len(), 1, "one transaction: {:?}", ran.methods);
    let tx = TxEnvelope::decode_2718(&mut ran.raw_txs[0].as_ref()).unwrap();
    assert_eq!(tx.chain_id(), Some(421_614));
    let call = OperatorRegistry::migrateCall::abi_decode(tx.input()).unwrap();
    assert_eq!(call.newAddress, ran.new_operator);
    let message = acceptance_message(
        421_614,
        REGISTRY,
        ran.old_operator,
        ran.new_operator,
        terms::terms_hash(),
    );
    let sig = alloy::primitives::Signature::try_from(call.acceptance.as_ref()).unwrap();
    assert_eq!(
        sig.recover_address_from_msg(message).unwrap(),
        ran.new_operator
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

/// The report names each namespace that seated the old address and what
/// happened to its prune.
#[test]
fn report_lists_each_seat_and_its_state() {
    let s = rendered_with(&plan(Phase::Complete), &moved_seats(), false, None, false);
    for line in [
        format!("origin_assignment={ASSIGNMENT:#x}"),
        "seat_namespaces=1,7,9".to_owned(),
        format!(
            "  namespace=1 state=confirmed tx={:#x}",
            B256::repeat_byte(0x01)
        ),
        "  namespace=7 state=gone".to_owned(),
        "  namespace=9 state=not_attempted".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }
}

/// Seats that were read and hold nothing read `none`; seats never read read
/// `unread`, so "nothing to move" and "not checked" stay apart.
#[test]
fn read_and_unread_seats_are_distinct() {
    let read_empty = SeatMoves {
        assignment: Some(ASSIGNMENT),
        seats: Some(Vec::new()),
    };
    let s = rendered_with(&plan(Phase::Complete), &read_empty, false, None, false);
    assert!(s.lines().any(|l| l == "seat_namespaces=none"), "{s}");
    let s = rendered(&plan(Phase::Complete), false, None, false);
    assert!(s.lines().any(|l| l == "seat_namespaces=unread"), "{s}");

    let v: serde_json::Value = serde_json::from_str(&rendered_with(
        &plan(Phase::Complete),
        &read_empty,
        true,
        None,
        false,
    ))
    .expect("valid JSON");
    assert_eq!(v["seats"], serde_json::json!([]));
    let unread = rendered(&plan(Phase::Complete), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&unread).expect("valid JSON");
    assert!(v["seats"].is_null(), "present-and-null: {unread}");
    assert!(
        v["origin_assignment"].is_null(),
        "present-and-null: {unread}"
    );
}

#[test]
fn json_carries_each_seat() {
    let s = rendered_with(&plan(Phase::Migrate), &moved_seats(), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert_eq!(v["origin_assignment"], format!("{ASSIGNMENT:#x}"));
    assert_eq!(
        v["seats"],
        serde_json::json!([
            {"namespace": 1, "state": "confirmed", "tx": format!("{:#x}", B256::repeat_byte(0x01))},
            {"namespace": 7, "state": "gone", "tx": null},
            {"namespace": 9, "state": "not_attempted", "tx": null},
        ])
    );
}

/// A re-run that sends no `migrate` but lands a prune still submitted a
/// transaction.
#[test]
fn a_seat_only_rerun_is_submitted() {
    let s = rendered_with(&plan(Phase::Complete), &moved_seats(), true, None, false);
    let v: serde_json::Value = serde_json::from_str(&s).expect("valid JSON");
    assert_eq!(v["submitted"], true, "{s}");

    let gone_only = SeatMoves {
        assignment: Some(ASSIGNMENT),
        seats: Some(vec![(7, PruneOutcome::Gone)]),
    };
    let s = rendered_with(&plan(Phase::Complete), &gone_only, false, None, false);
    assert!(s.contains("submitted=false dry_run=false"), "{s}");
}

/// Without a contract address the disclosure and stderr both say no seat
/// moves; with one, neither warns.
#[test]
fn a_missing_assignment_address_is_named() {
    let s = disclosure_with(&plan(Phase::Migrate), None);
    assert!(s.contains("no origin seat moves"), "{s}");
    assert!(s.contains("--origin-assignment-address"), "{s}");

    let w = warning(&SeatMoves::default());
    assert!(w.starts_with("warning:"), "{w}");
    assert!(w.contains("blockchain.origin_assignment_address"), "{w}");
    assert_eq!(warning(&moved_seats()), "");
}

/// The flag wins over the config, and an empty value counts as unset.
#[test]
fn the_assignment_address_resolves_flag_then_config() {
    let config_addr = Address::repeat_byte(0x0C);
    let flag_addr = Address::repeat_byte(0x0F);
    let file = |raw: &str| FileConfig {
        blockchain: Some(decdn_common::config::types::BlockchainConfig {
            origin_assignment_address: Some(raw.to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let config = file(&format!("{config_addr:#x}"));
    assert_eq!(
        resolve_assignment(None, &config).unwrap(),
        Some(config_addr)
    );
    assert_eq!(
        resolve_assignment(Some(&format!("{flag_addr:#x}")), &config).unwrap(),
        Some(flag_addr)
    );
    assert_eq!(resolve_assignment(None, &file("")).unwrap(), None);
    assert_eq!(
        resolve_assignment(None, &FileConfig::default()).unwrap(),
        None
    );
    assert!(resolve_assignment(Some("0xnot"), &config).is_err());
}

/// The two uncertain send shapes stay apart from a clean failure, because a
/// prune that may still land must not be sent again blindly.
#[test]
fn prune_outcomes_keep_the_uncertain_shapes() {
    let err = || Err(anyhow::anyhow!("send failed"));
    let h = B256::repeat_byte(0x33);
    let cases = [
        (SendOutcome::InFlight(h), PruneOutcome::InFlight(h), true),
        (
            SendOutcome::MaybeBroadcast,
            PruneOutcome::MaybeBroadcast,
            true,
        ),
        (SendOutcome::Reverted(h), PruneOutcome::Reverted(h), false),
        (SendOutcome::Rejected, PruneOutcome::Failed, false),
    ];
    for (recorded, expected, landed) in cases {
        let outcome = PruneOutcome::from_send(&err(), recorded);
        assert_eq!(outcome, expected);
        assert_eq!(outcome.may_have_landed(), landed, "{expected:?}");
        assert_eq!(outcome.is_clean_failure(), !landed, "{expected:?}");
    }
}

fn prune_call(namespace: u64, operator: Address) -> Vec<u8> {
    use alloy::sol_types::SolCall;
    OriginAssignment::pruneInactiveOriginCall {
        namespaceId: U256::from(namespace),
        operator,
    }
    .abi_encode()
}

/// The estimate revert a prune meets when the old address is not seated.
fn not_seated() -> alloy_json_rpc::ErrorPayload {
    alloy_json_rpc::ErrorPayload {
        code: 3,
        message: "execution reverted: NotAuthorizedOrigin".into(),
        data: None,
    }
}

fn pending(namespaces: &[u64]) -> Vec<(u64, PruneOutcome)> {
    namespaces
        .iter()
        .map(|n| (*n, PruneOutcome::NotAttempted))
        .collect()
}

/// One prune per seat, in order, each confirmed.
#[tokio::test]
async fn prune_each_sends_one_prune_per_seat() {
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc, mined_receipt};

    let rpc = ScriptedRpc::mined_in_order([
        mined_receipt(ASSIGNMENT, Vec::new()),
        mined_receipt(ASSIGNMENT, Vec::new()),
    ]);
    let assignment = OriginAssignment::new(ASSIGNMENT, rpc.clone().provider());
    let old = Address::repeat_byte(0x0E);
    let mut seats = pending(&[1, 7]);
    prune_each(&assignment, old, &mut seats).await.unwrap();

    assert_eq!(
        rpc.sent_inputs()
            .iter()
            .map(|b| b.to_vec())
            .collect::<Vec<_>>(),
        vec![prune_call(1, old), prune_call(7, old)]
    );
    assert_eq!(
        seats,
        vec![
            (1, PruneOutcome::Confirmed(SCRIPTED_TX)),
            (7, PruneOutcome::Confirmed(SCRIPTED_TX)),
        ]
    );
}

/// Another caller moved the seat after the read: the prune is refused, a
/// fresh read finds the old address gone, and the loop goes on.
#[tokio::test]
async fn prune_each_skips_a_seat_another_caller_moved() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc, mined_receipt};

    let new = Address::repeat_byte(0x0F);
    let rpc = ScriptedRpc::mined_in_order([
        mined_receipt(ASSIGNMENT, Vec::new()),
        mined_receipt(ASSIGNMENT, Vec::new()),
    ])
    .erroring_sends([None, Some(not_seated())])
    .answering_calls([
        OriginAssignment::isSuspendedCall::abi_encode_returns(&false).into(),
        OriginAssignment::getOriginsCall::abi_encode_returns(&vec![new]).into(),
    ]);
    let assignment = OriginAssignment::new(ASSIGNMENT, rpc.clone().provider());
    let old = Address::repeat_byte(0x0E);
    let mut seats = pending(&[1, 7, 9]);
    prune_each(&assignment, old, &mut seats).await.unwrap();

    assert_eq!(
        seats,
        vec![
            (1, PruneOutcome::Confirmed(SCRIPTED_TX)),
            (7, PruneOutcome::Gone),
            (9, PruneOutcome::Confirmed(SCRIPTED_TX)),
        ]
    );
    assert!(rpc.calls_drained(), "the refused prune re-read the seat");
}

/// A refused prune whose seat is still there stops the loop: the error names
/// the namespace and the re-run, and the later seats stay untried.
#[tokio::test]
async fn prune_each_stops_at_a_seat_that_did_not_move() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc, mined_receipt};

    let old = Address::repeat_byte(0x0E);
    let rpc = ScriptedRpc::mined_in_order([mined_receipt(ASSIGNMENT, Vec::new())])
        .erroring_sends([None, Some(not_seated())])
        .answering_calls([
            OriginAssignment::isSuspendedCall::abi_encode_returns(&false).into(),
            OriginAssignment::getOriginsCall::abi_encode_returns(&vec![old]).into(),
        ]);
    let assignment = OriginAssignment::new(ASSIGNMENT, rpc.clone().provider());
    let mut seats = pending(&[1, 7, 9]);
    let err = prune_each(&assignment, old, &mut seats).await.unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("namespace 7"), "{msg}");
    assert!(msg.contains("state=failed"), "{msg}");
    assert!(msg.contains("re-run"), "{msg}");
    assert_eq!(
        seats,
        vec![
            (1, PruneOutcome::Confirmed(SCRIPTED_TX)),
            (7, PruneOutcome::Failed),
            (9, PruneOutcome::NotAttempted),
        ]
    );
    assert_eq!(rpc.sent_inputs().len(), 1, "no prune after the failure");
}

/// A suspended namespace hides its seats, so a refused prune there cannot be
/// read as gone: it stops the loop.
#[tokio::test]
async fn prune_each_does_not_read_a_suspended_seat_as_gone() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let old = Address::repeat_byte(0x0E);
    let rpc = ScriptedRpc::mined_in_order([mined_receipt(ASSIGNMENT, Vec::new())])
        .erroring_sends([Some(not_seated())])
        .answering_calls([OriginAssignment::isSuspendedCall::abi_encode_returns(&true).into()]);
    let assignment = OriginAssignment::new(ASSIGNMENT, rpc.clone().provider());
    let mut seats = pending(&[7]);
    prune_each(&assignment, old, &mut seats).await.unwrap_err();
    assert_eq!(seats, vec![(7, PruneOutcome::Failed)]);
}
