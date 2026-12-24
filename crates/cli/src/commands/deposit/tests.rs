use super::*;

const TOKEN: u128 = 1_000_000_000_000_000_000;

fn base(token: u128) -> U256 {
    U256::from(token)
}

#[test]
fn parses_whole_and_fractional_token() {
    assert_eq!(parse_token_amount("150").unwrap(), base(150 * TOKEN));
    assert_eq!(
        parse_token_amount("150.5").unwrap(),
        base(150 * TOKEN + TOKEN / 2)
    );
    assert_eq!(parse_token_amount("0.000000000000000001").unwrap(), base(1));
    assert_eq!(parse_token_amount(".25").unwrap(), base(TOKEN / 4));
    assert_eq!(parse_token_amount("2.").unwrap(), base(2 * TOKEN));
    assert_eq!(parse_token_amount(" 3 ").unwrap(), base(3 * TOKEN));
}

#[test]
fn rejects_malformed_and_zero_amounts() {
    for raw in [
        "", ".", "-1", "+1", "1e18", "1,5", "1.2.3", "abc", "0", "0.0", "1 000",
    ] {
        assert!(parse_token_amount(raw).is_err(), "`{raw}` must be rejected");
    }
}

#[test]
fn rejects_more_than_eighteen_decimals() {
    let err = parse_token_amount("1.0000000000000000001").unwrap_err();
    assert!(format!("{err}").contains("19 decimals"), "{err}");
}

#[test]
fn rejects_amounts_past_u256() {
    let huge = "9".repeat(80);
    assert!(parse_token_amount(&huge).is_err());
}

#[test]
fn epochs_burn_is_the_product() {
    // 26 epochs × 100 Mbps × 1 TOKEN per Mbps.
    assert_eq!(
        epochs_burn(26, U256::from(100u64), base(TOKEN)),
        Some(base(2_600 * TOKEN))
    );
    assert_eq!(epochs_burn(5, U256::ZERO, base(TOKEN)), Some(U256::ZERO));
    assert_eq!(epochs_burn(2, U256::MAX, U256::from(1u64)), None);
}

#[test]
fn fund_amount_resolves_epochs_and_exact() {
    let effective = U256::from(100u64);
    let rate = base(TOKEN);
    assert_eq!(
        FundAmount::Epochs(26).resolve(effective, rate).unwrap(),
        base(2_600 * TOKEN)
    );
    assert_eq!(
        FundAmount::Exact(U256::from(7u64))
            .resolve(effective, rate)
            .unwrap(),
        U256::from(7u64)
    );
    // A zero rate makes the epoch amount zero, which `fund` reverts on.
    assert!(
        FundAmount::Epochs(26)
            .resolve(effective, U256::ZERO)
            .is_err()
    );
    assert!(
        FundAmount::Epochs(2)
            .resolve(U256::MAX, U256::from(2u64))
            .is_err()
    );
    assert_eq!(FundAmount::Epochs(3).epochs(), Some(3));
    assert_eq!(FundAmount::Exact(U256::from(1u64)).epochs(), None);
}

fn fund_plan(epochs: Option<u64>) -> FundPlan {
    FundPlan {
        operator: Address::repeat_byte(0x01),
        payer: Address::repeat_byte(0x02),
        registry: Address::repeat_byte(0x03),
        amount: U256::from(2_600u64),
        epochs,
        state: DepositState {
            token: Address::repeat_byte(0x04),
            rate: U256::from(1u64),
            effective_mbps: U256::from(100u64),
            deposit: U256::from(400u64),
            since: 0,
            registered: true,
        },
    }
}

fn render_fund(p: &FundPlan, json: bool, o: &FundOutcome, dry_run: bool) -> String {
    let mut buf = Vec::new();
    write_fund_plan(&mut buf, p, json, o, dry_run).unwrap();
    String::from_utf8(buf).unwrap()
}

#[test]
fn fund_report_lists_every_key() {
    let s = render_fund(&fund_plan(Some(26)), false, &FundOutcome::default(), true);
    for line in [
        "operator=0x0101010101010101010101010101010101010101",
        "token=0x0404040404040404040404040404040404040404",
        "registry=0x0303030303030303030303030303030303030303",
        "amount_base=2600",
        "epochs=26",
        "rate_base=1",
        "effective_mbps=100",
        "deposit_before_base=400",
        "deposit_after_base=3000",
        "participating_since=0",
        "approve_tx=skipped",
        "fund_tx=skipped",
        "submitted=false dry_run=true",
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }
}

#[test]
fn fund_report_with_exact_amount_has_no_epochs() {
    let s = render_fund(&fund_plan(None), false, &FundOutcome::default(), false);
    assert!(s.contains("epochs=none"), "{s}");
    assert!(s.contains("submitted=false dry_run=false"), "{s}");

    let v: serde_json::Value = serde_json::from_str(&render_fund(
        &fund_plan(None),
        true,
        &FundOutcome::default(),
        false,
    ))
    .unwrap();
    assert!(v["epochs"].is_null(), "{v}");
}

#[test]
fn fund_json_carries_hashes_and_base_unit_strings() {
    let outcome = FundOutcome {
        approve: Some(B256::repeat_byte(0xa1)),
        fund: Some(B256::repeat_byte(0xb2)),
        since_after: Some(12),
    };
    let v: serde_json::Value =
        serde_json::from_str(&render_fund(&fund_plan(Some(26)), true, &outcome, false)).unwrap();
    assert_eq!(v["submitted"], true);
    assert_eq!(v["dry_run"], false);
    assert_eq!(v["amount_base"], "2600");
    assert_eq!(v["deposit_before_base"], "400");
    assert_eq!(v["deposit_after_base"], "3000");
    assert_eq!(v["effective_mbps"], "100");
    assert_eq!(v["epochs"], 26);
    assert_eq!(
        v["participating_since"], 12,
        "the run read back after the send"
    );
    assert_eq!(v["approve_tx"], format!("{:#x}", B256::repeat_byte(0xa1)));
    assert_eq!(v["fund_tx"], format!("{:#x}", B256::repeat_byte(0xb2)));
}

/// An approve that landed before `fund` failed is a standing allowance, so
/// the report must say something was submitted.
#[test]
fn partial_fund_outcome_reports_the_approve() {
    let outcome = FundOutcome {
        approve: Some(B256::repeat_byte(0xa1)),
        ..FundOutcome::default()
    };
    let s = render_fund(&fund_plan(Some(26)), false, &outcome, false);
    assert!(s.contains("submitted=true dry_run=false"), "{s}");
    assert!(s.contains("fund_tx=skipped"), "{s}");
}

#[test]
fn fund_resume_hint_names_the_latest_step() {
    let approve = B256::repeat_byte(0xa1);
    let fund = B256::repeat_byte(0xb2);
    let both = fund_resume_hint(&FundOutcome {
        approve: Some(approve),
        fund: Some(fund),
        since_after: None,
    });
    assert!(both.contains(&format!("{fund:#x}")), "{both}");
    assert!(!both.contains(&format!("{approve:#x}")), "{both}");
    assert!(both.contains("Do NOT re-run until"), "{both}");
    assert!(both.contains("funds again"), "{both}");

    let only_approve = fund_resume_hint(&FundOutcome {
        approve: Some(approve),
        ..FundOutcome::default()
    });
    assert!(
        only_approve.contains(&format!("{approve:#x}")),
        "{only_approve}"
    );
    assert!(
        only_approve.contains("Do NOT re-run until"),
        "{only_approve}"
    );

    let nothing = fund_resume_hint(&FundOutcome::default());
    assert!(
        nothing.contains("no transaction is recorded as having taken effect"),
        "{nothing}"
    );
    assert!(nothing.contains("a send's outcome is unknown"), "{nothing}");
}

fn addr(b: u8) -> Address {
    Address::repeat_byte(b)
}

#[test]
fn withdraw_all_takes_the_projected_deposit_and_sends_max() {
    let p = WithdrawPlan::new(addr(1), addr(2), addr(1), U256::from(900u64), None).unwrap();
    assert!(p.all());
    assert_eq!(p.request, WithdrawAmount::All);
    assert_eq!(p.amount(), U256::from(900u64));
    assert_eq!(p.call_amount(), U256::MAX);
    assert_eq!(p.deposit_after(), U256::ZERO);
}

#[test]
fn withdraw_exact_sends_the_amount() {
    let p = WithdrawPlan::new(
        addr(1),
        addr(2),
        addr(3),
        U256::from(900u64),
        Some(U256::from(300u64)),
    )
    .unwrap();
    assert!(!p.all());
    assert_eq!(p.request, WithdrawAmount::Exact(U256::from(300u64)));
    assert_eq!(p.amount(), U256::from(300u64));
    assert_eq!(p.call_amount(), U256::from(300u64));
    assert_eq!(p.deposit_after(), U256::from(600u64));
}

#[test]
fn withdraw_refuses_an_empty_deposit_and_an_overdraw() {
    let empty = WithdrawPlan::new(addr(1), addr(2), addr(1), U256::ZERO, None).unwrap_err();
    assert!(format!("{empty}").contains("no deposit"), "{empty}");
    let over = WithdrawPlan::new(
        addr(1),
        addr(2),
        addr(1),
        U256::from(10u64),
        Some(U256::from(11u64)),
    )
    .unwrap_err();
    assert!(format!("{over}").contains("exceeds the deposit"), "{over}");
}

#[test]
fn withdraw_report_lists_every_key() {
    let p = WithdrawPlan::new(addr(1), addr(2), addr(3), U256::from(900u64), None).unwrap();
    let tx = B256::repeat_byte(0xc3);
    let mut buf = Vec::new();
    write_withdraw_plan(&mut buf, &p, false, Some(tx), false).unwrap();
    let s = String::from_utf8(buf).unwrap();
    for line in [
        format!("operator={:#x}", addr(1)),
        format!("registry={:#x}", addr(2)),
        format!("to={:#x}", addr(3)),
        "amount_base=900".to_owned(),
        "all=true".to_owned(),
        "deposit_before_base=900".to_owned(),
        "deposit_after_base=0".to_owned(),
        format!("withdraw_tx={tx:#x}"),
        "submitted=true dry_run=false".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }

    let mut buf = Vec::new();
    write_withdraw_plan(&mut buf, &p, true, None, true).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&buf).unwrap();
    assert_eq!(v["amount_base"], "900");
    assert_eq!(v["to"], format!("{:#x}", addr(3)));
    assert!(v["withdraw_tx"].is_null());
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["submitted"], false);
}

/// A live run includes one that joins from the next epoch: a withdrawal
/// right after onboarding ends it before it starts.
#[test]
fn short_deposit_note_only_for_a_live_run_left_short_of_one_epoch() {
    let p = WithdrawPlan::new(
        addr(1),
        addr(2),
        addr(1),
        U256::from(1_000u64),
        Some(U256::from(950u64)),
    )
    .unwrap();
    // One epoch burns 100; 50 is left.
    let burn = U256::from(100u64);
    assert!(leaves_run_short(&p, 8, burn));
    assert!(!leaves_run_short(&p, 0, burn), "no live run");
    assert!(
        !leaves_run_short(&p, 8, U256::from(50u64)),
        "the rest covers the epoch exactly"
    );

    let note = short_deposit_note(&p, Some(true), burn);
    assert!(note.contains("the withdrawal ends the run now"), "{note}");
    let note = short_deposit_note(&p, Some(false), burn);
    assert!(note.contains("the withdrawal ends the run"), "{note}");
    assert!(!note.contains("lapses"), "{note}");
    let note = short_deposit_note(&p, None, burn);
    assert!(note.contains("could not be read"), "{note}");
}

#[test]
fn the_live_rate_is_k_times_supply_over_one_token() {
    let wad = U256::from(10u64).pow(U256::from(18u64));
    // k = 2e-9 (2e9 wad-scaled) over a 1e27 supply: 2e18 base units per Mbps.
    let k = U256::from(2_000_000_000u64);
    let supply = U256::from(1_000_000_000u64) * wad;
    assert_eq!(live_rate(k, supply), Some(U256::from(2u64) * wad));
    // Rounds down, as `Math.mulDiv` does.
    assert_eq!(
        live_rate(U256::from(1u64), wad - U256::from(1u64)),
        Some(U256::ZERO)
    );
    assert_eq!(live_rate(U256::MAX, U256::from(2u64)), None);
}

#[test]
fn fund_amount_from_flags_defaults_and_conflicts() {
    assert_eq!(
        FundAmount::from_flags(None, None).unwrap(),
        FundAmount::Epochs(cli::DEFAULT_DEPOSIT_EPOCHS)
    );
    assert_eq!(
        FundAmount::from_flags(None, NonZeroU64::new(3)).unwrap(),
        FundAmount::Epochs(3)
    );
    assert_eq!(
        FundAmount::from_flags(Some("1.5"), None).unwrap(),
        FundAmount::Exact(U256::from(1_500_000_000_000_000_000u64))
    );
    assert!(FundAmount::from_flags(Some("0"), None).is_err());
    assert!(FundAmount::from_flags(Some("1"), NonZeroU64::new(2)).is_err());
}

#[test]
fn an_unregistered_for_target_is_named() {
    let mut p = fund_plan(None);
    p.state.registered = false;
    let note = unregistered_target_note(&p).unwrap();
    assert!(note.contains(&format!("{:#x}", addr(1))), "{note}");
    assert!(note.contains("--for"), "{note}");
    // Funding one's own address, or a registered operator, needs no note.
    p.payer = p.operator;
    assert!(unregistered_target_note(&p).is_none());
    assert!(unregistered_target_note(&fund_plan(None)).is_none());
}

#[test]
fn a_registered_operator_left_without_a_run_is_told() {
    let mut p = fund_plan(None);
    p.payer = p.operator;
    let no_run = FundOutcome {
        fund: Some(B256::repeat_byte(0xb2)),
        since_after: Some(0),
        ..FundOutcome::default()
    };
    let note = no_join_note(&p, &no_run).unwrap();
    assert!(note.contains("does not participate"), "{note}");
    assert!(
        note.contains("100 base units"),
        "names one epoch's burn: {note}"
    );
    assert!(
        !note.contains("rejoin"),
        "a self-fund needs more TOKEN: {note}"
    );
    let joined = FundOutcome {
        since_after: Some(7),
        ..no_run
    };
    assert!(no_join_note(&p, &joined).is_none());
    // An unread outcome, or an unregistered operator, says nothing.
    let unread = FundOutcome {
        since_after: None,
        ..no_run
    };
    assert!(no_join_note(&p, &unread).is_none());
    let mut origin = fund_plan(None);
    origin.state.registered = false;
    assert!(no_join_note(&origin, &no_run).is_none());
}

/// A `--for` top-up never starts a run, so the note sends the operator to
/// `rejoin` with its own key rather than to fund more.
#[test]
fn a_top_up_from_another_wallet_points_at_rejoin() {
    let p = fund_plan(None);
    assert_ne!(p.payer, p.operator);
    let no_run = FundOutcome {
        fund: Some(B256::repeat_byte(0xb2)),
        since_after: Some(0),
        ..FundOutcome::default()
    };
    let note = no_join_note(&p, &no_run).unwrap();
    assert!(note.contains(&format!("{:#x}", p.operator)), "{note}");
    assert!(note.contains("another wallet never starts one"), "{note}");
    assert!(note.contains("decdn node deposit rejoin"), "{note}");
    assert!(
        note.contains("100 base units"),
        "names one epoch's burn: {note}"
    );
    let joined = FundOutcome {
        since_after: Some(7),
        ..no_run
    };
    assert!(no_join_note(&p, &joined).is_none());
}

/// A `--for` fund of `amount` TOKEN for an operator that burns 100 TOKEN per
/// epoch.
fn top_up(amount: U256) -> FundPlan {
    let mut p = fund_plan(None);
    assert_ne!(p.payer, p.operator);
    p.state.rate = base(TOKEN);
    p.amount = amount;
    p
}

/// The registry refuses a top-up from another wallet that pays less than one
/// epoch, with a run and without one, so the CLI refuses it before the
/// `approve`. The refusal states amounts as `--amount` takes them.
#[test]
fn a_short_top_up_from_another_wallet_is_refused() {
    for since in [0, 7] {
        let mut p = top_up(base(99 * TOKEN + TOKEN / 2));
        p.state.since = since;
        let err = check_top_up_minimum(&p).unwrap_err().to_string();
        assert!(err.contains(&format!("{:#x}", p.operator)), "{err}");
        assert!(err.contains("99.5 TOKEN is too small"), "{err}");
        assert!(err.contains("`--amount 100`"), "names the minimum: {err}");
        assert!(
            err.contains("100 Mbps at 1 TOKEN per Mbps"),
            "names what priced it: {err}"
        );
        assert!(!err.contains("--epochs"), "`--for` takes no epochs: {err}");
        assert!(!err.contains("base units"), "{err}");

        p.amount = base(100 * TOKEN);
        check_top_up_minimum(&p).unwrap();
    }
}

/// The `--amount` the refusal names is exact, so the same command with that
/// amount passes.
#[test]
fn the_minimum_a_refusal_names_is_accepted() {
    let mut p = top_up(base(TOKEN));
    p.state.rate = base(TOKEN + 3);
    let err = check_top_up_minimum(&p).unwrap_err().to_string();
    let named = err
        .split_once("`--amount ")
        .and_then(|(_, rest)| rest.split_once('`'))
        .unwrap()
        .0;
    p.amount = parse_token_amount(named).unwrap();
    assert_eq!(p.amount, base(100 * (TOKEN + 3)), "{err}");
    check_top_up_minimum(&p).unwrap();
}

/// The minimum guards a deposit only against other wallets: the operator adds
/// any amount to its own.
#[test]
fn a_short_fund_from_the_operator_passes() {
    for since in [0, 7] {
        let mut own = top_up(U256::from(1u64));
        own.state.since = since;
        own.payer = own.operator;
        check_top_up_minimum(&own).unwrap();
    }
}

/// The refusal comes before any send, so no `approve` is left behind.
#[tokio::test]
async fn a_refused_top_up_sends_nothing() {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let p = top_up(base(99 * TOKEN));
    // The balance covers the amount and the allowance is empty, so a run that
    // checks the minimum too late sends an `approve` first.
    let rpc = ScriptedRpc::mined(mined_receipt(p.registry, Vec::new())).answering_calls([
        U256::MAX.abi_encode().into(),
        U256::ZERO.abi_encode().into(),
    ]);
    let provider = rpc.clone().provider();
    let registry = OperatorRegistry::new(p.registry, provider.clone());
    let mut outcome = FundOutcome::default();
    let err = execute_fund(&registry, provider, &p, &mut outcome)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("too small a top-up"), "{err:#}");
    assert!(rpc.sent_inputs().is_empty());
    assert!(!outcome.submitted());
}

/// A reverted `fund` names the minimum only to a wallet that has one.
#[test]
fn the_fund_revert_hint_names_the_minimum_to_another_wallet() {
    let mut p = top_up(base(100 * TOKEN));
    let hint = fund_revert_hint(&p);
    assert!(hint.contains("migrated away"), "{hint}");
    assert!(hint.contains("TopUpBelowOneEpoch"), "{hint}");

    p.payer = p.operator;
    let hint = fund_revert_hint(&p);
    assert!(hint.contains("migrated away"), "{hint}");
    assert!(!hint.contains("another wallet"), "{hint}");
}

/// A registered operator with no run, 100 Mbps at 1 TOKEN per Mbps, on a
/// deposit of 250 TOKEN: two and a half epochs.
fn lapsed_seat() -> Seat {
    Seat {
        operator: addr(1),
        registered: true,
        participating: false,
        participating_since: 0,
        deposit: base(250 * TOKEN),
        rate: base(TOKEN),
        effective_mbps: U256::from(100u64),
        declared_mbps: U256::from(100u64),
        floor_mbps: U256::from(50u64),
        origin: crate::commands::seat::OriginNamespaces::default(),
    }
}

#[test]
fn rejoin_accepts_a_lapsed_seat_that_covers_one_epoch() {
    let plan = RejoinPlan::new(addr(2), lapsed_seat()).unwrap();
    assert_eq!(plan.registry, addr(2));
    let exactly_one = Seat {
        deposit: base(100 * TOKEN),
        ..lapsed_seat()
    };
    RejoinPlan::new(addr(2), exactly_one).expect("one epoch's burn is enough");
}

#[test]
fn rejoin_refuses_what_the_contract_reverts() {
    let unregistered = Seat {
        registered: false,
        ..lapsed_seat()
    };
    let err = RejoinPlan::new(addr(2), unregistered).unwrap_err();
    assert!(format!("{err}").contains("decdn node register"), "{err}");

    let running = Seat {
        participating: true,
        participating_since: 2_900,
        ..lapsed_seat()
    };
    let err = RejoinPlan::new(addr(2), running).unwrap_err();
    assert!(format!("{err}").contains("epoch 2900"), "{err}");

    let joining = Seat {
        participating_since: 2_901,
        ..lapsed_seat()
    };
    let err = RejoinPlan::new(addr(2), joining).unwrap_err();
    assert!(format!("{err}").contains("nothing to rejoin"), "{err}");

    let short = Seat {
        deposit: base(99 * TOKEN),
        ..lapsed_seat()
    };
    let err = RejoinPlan::new(addr(2), short).unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("99 TOKEN"), "{msg}");
    assert!(msg.contains("100 TOKEN at 100 Mbps"), "{msg}");
    assert!(msg.contains("decdn node deposit fund"), "{msg}");
}

#[test]
fn rejoin_report_lists_every_key() {
    let plan = RejoinPlan::new(addr(2), lapsed_seat()).unwrap();
    let tx = B256::repeat_byte(0xd4);
    let mut buf = Vec::new();
    write_rejoin_plan(&mut buf, &plan, false, Some(tx), false).unwrap();
    let s = String::from_utf8(buf).unwrap();
    for line in [
        format!("operator={:#x}", addr(1)),
        format!("registry={:#x}", addr(2)),
        format!("deposit_base={}", 250 * TOKEN),
        format!("rate_base={TOKEN}"),
        "effective_mbps=100".to_owned(),
        format!("burn_per_epoch_base={}", 100 * TOKEN),
        "epochs_left=2".to_owned(),
        "effective=next_epoch".to_owned(),
        format!("rejoin_tx={tx:#x}"),
        "submitted=true dry_run=false".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "missing `{line}` in:\n{s}");
    }

    let mut buf = Vec::new();
    write_rejoin_plan(&mut buf, &plan, true, None, true).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&buf).unwrap();
    assert_eq!(v["deposit_base"], (250 * TOKEN).to_string());
    assert_eq!(v["burn_per_epoch_base"], (100 * TOKEN).to_string());
    assert_eq!(v["epochs_left"], 2);
    assert_eq!(v["effective"], "next_epoch");
    assert!(v["rejoin_tx"].is_null());
    assert_eq!(v["dry_run"], true);
    assert_eq!(v["submitted"], false);
}

#[test]
fn rejoin_resume_hint_names_the_landed_tx() {
    let tx = B256::repeat_byte(0xd4);
    let hint = rejoin_resume_hint(Some(tx));
    assert!(hint.contains(&format!("{tx:#x}")), "{hint}");
    assert!(hint.contains("decdn node status"), "{hint}");
    assert!(rejoin_resume_hint(None).contains("no rejoin is recorded"));
}

/// `rejoin` is one call with no arguments.
#[tokio::test]
async fn rejoin_sends_one_rejoin_call() {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let registry_addr = addr(2);
    let rpc = ScriptedRpc::mined(mined_receipt(registry_addr, Vec::new()));
    let registry = OperatorRegistry::new(registry_addr, rpc.clone().provider());
    let mut tx = None;
    chain_ctx::send(registry.rejoin(), "rejoin", None, &mut tx)
        .await
        .unwrap();
    assert_eq!(
        rpc.sent_inputs()
            .iter()
            .map(|b| b.to_vec())
            .collect::<Vec<_>>(),
        vec![OperatorRegistry::rejoinCall {}.abi_encode()]
    );
    assert!(tx.is_some());
}
