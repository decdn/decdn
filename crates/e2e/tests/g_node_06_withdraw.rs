//! G-NODE-06: `decdn node deposit fund` / `withdraw` and the exit, end to end
//! against a real `OperatorRegistry` (#1033).
//!
//! Drives the production CLI binary through the deposit paths: a previewed and
//! a real `fund --epochs`, a partial `withdraw --amount` that keeps the node
//! participating, and the full exit, `decdn node deregister` followed by
//! `decdn node deposit withdraw` to another address. It asserts the on-chain
//! consequences each command promises the operator: the TOKEN moves in the
//! same run, by exactly the amount the receipt reports.
//!
//! The CLI wiring mirrors `cli_publish.rs`: a `NodeFixture` supplies the
//! rendered `node.toml` (`[blockchain]` coordinates + keystore path) and the
//! isolated `HOME`, so no invocation reaches a developer's real `~/.decdn`.

#![cfg(feature = "anvil-e2e")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::duration_suboptimal_units
)]

use std::process::Output;
use std::time::Duration;

use alloy::primitives::{Address, U256};
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::decdn_command;
use decdn_e2e::node::{KEYSTORE_PASSWORD, NodeFixture};
use tokio::process::Command;

/// Standard journey tier (see [`decdn_e2e::timeout`] for the tier rule);
/// anvil launch + forge deploy dominate.
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// Epochs of burn the `fund` legs add.
const FUND_EPOCHS: u64 = 4;

/// The partial withdrawal, in whole TOKEN as the CLI takes it, and in base
/// units (18 decimals).
const PARTIAL_WITHDRAW: &str = "1.5";
const PARTIAL_WITHDRAW_BASE: u128 = 1_500_000_000_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn deposit_funds_withdraws_and_exits() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("G-NODE-06 exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state, \
              so decomposing it would thread a state bundle through helpers without reducing the \
              journey's length or making it easier to follow"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let (node, _hash) = NodeFixture::launch(&chain, "US", b"g-node-06 fixture blob").await?;
    let operator = node.operator_addr();
    assert!(
        chain.is_active(operator).await?,
        "onboarding leaves the operator participating"
    );

    // ---- 1. `fund --epochs` prices the deposit on chain: N epochs at the
    // effective capacity and the live rate. The operator holds exactly that
    // much TOKEN, so the balance pre-check has a real figure to clear.
    let fund_amount = chain.deposit_for_epochs(operator, FUND_EPOCHS).await?;
    assert!(fund_amount > U256::ZERO, "a live rate prices a deposit");
    chain.transfer_token(operator, fund_amount).await?;
    let epochs = FUND_EPOCHS.to_string();

    // 1a. `--dry-run` previews the same deposit without submitting.
    let deposit_before = chain.projected_deposit(operator).await?;
    let preview = run_node_cli(
        &node,
        &[
            "deposit",
            "fund",
            "--epochs",
            &epochs,
            "--dry-run",
            "--json",
        ],
    )
    .await?;
    let receipt = last_json_line(&preview)?;
    assert_eq!(json_bool(&receipt, "dry_run"), Some(true), "{receipt}");
    assert_eq!(json_bool(&receipt, "submitted"), Some(false), "{receipt}");
    assert_eq!(
        json_str(&receipt, "amount_base"),
        Some(fund_amount.to_string().as_str()),
        "the preview prices the same deposit: {receipt}"
    );
    assert_eq!(
        chain.projected_deposit(operator).await?,
        deposit_before,
        "a preview must fund nothing"
    );

    // 1b. The real deposit lands in the same run, from the operator's wallet.
    let balance_before = chain.token_balance(operator).await?;
    let out = run_node_cli(&node, &["deposit", "fund", "--epochs", &epochs, "--json"]).await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert!(json_str(&receipt, "fund_tx").is_some(), "{receipt}");
    assert_eq!(
        json_str(&receipt, "amount_base"),
        Some(fund_amount.to_string().as_str()),
        "{receipt}"
    );
    assert_eq!(
        chain.projected_deposit(operator).await?,
        deposit_before + fund_amount,
        "the deposit grows by exactly the funded amount"
    );
    assert_eq!(
        balance_before - chain.token_balance(operator).await?,
        fund_amount,
        "and the TOKEN came from the operator's wallet"
    );

    // ---- 2. A partial withdrawal returns TOKEN at once and leaves a deposit
    // that still covers the epoch, so the node keeps participating.
    let deposit_before = chain.projected_deposit(operator).await?;
    let balance_before = chain.token_balance(operator).await?;
    let out = run_node_cli(
        &node,
        &[
            "deposit",
            "withdraw",
            "--amount",
            PARTIAL_WITHDRAW,
            "--json",
        ],
    )
    .await?;
    let receipt = last_json_line(&out)?;
    let partial = U256::from(PARTIAL_WITHDRAW_BASE);
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert!(json_str(&receipt, "withdraw_tx").is_some(), "{receipt}");
    assert_eq!(
        json_str(&receipt, "amount_base"),
        Some(partial.to_string().as_str()),
        "`--amount` takes whole TOKEN with decimals: {receipt}"
    );
    assert_eq!(
        chain.projected_deposit(operator).await?,
        deposit_before - partial
    );
    assert_eq!(
        chain.token_balance(operator).await? - balance_before,
        partial,
        "the withdrawn TOKEN returns to the operator in the same run"
    );
    assert!(
        chain.is_active(operator).await?,
        "a withdrawal that leaves the epoch covered keeps the node participating"
    );

    // ---- 3. The exit, first leg: `decdn node deregister`.
    //
    // 3a. `--dry-run` previews without leaving the registry.
    let preview = run_node_cli(&node, &["deregister", "--dry-run", "--json"]).await?;
    let receipt = last_json_line(&preview)?;
    assert_eq!(json_bool(&receipt, "dry_run"), Some(true), "{receipt}");
    assert_eq!(json_bool(&receipt, "submitted"), Some(false), "{receipt}");
    assert!(
        chain.is_registered(operator).await?,
        "a preview must not deregister"
    );

    // 3b. Headless without `--yes` refuses rather than assume consent.
    let unconfirmed = run_node_cli_raw(&node, &["deregister"]).await?;
    assert!(
        !unconfirmed.status.success(),
        "an unconfirmed deregistration must exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&unconfirmed.stderr);
    assert!(
        stderr.contains("--yes"),
        "stderr must carry the remedy: {stderr}"
    );
    assert!(
        chain.is_registered(operator).await?,
        "a refused deregistration must submit nothing"
    );

    // 3c. The real deregistration ends the run. The deposit stays in the
    // registry, and the command points at the withdrawal that returns it.
    let deposit_before = chain.projected_deposit(operator).await?;
    let out = run_node_cli(&node, &["deregister", "--yes"]).await?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        text.contains("decdn node deposit withdraw"),
        "deregister must name the command that returns the deposit: {text}"
    );
    assert!(
        !chain.is_registered(operator).await?,
        "deregisterNode must drop the node from the registered set"
    );
    assert!(
        !chain.is_active(operator).await?,
        "and end its participation"
    );
    assert_eq!(
        chain.projected_deposit(operator).await?,
        deposit_before,
        "while the deposit itself does not move"
    );

    // ---- 4. The exit, second leg: withdraw everything, to another address.
    let recipient = Address::repeat_byte(0x6E);
    let recipient_before = chain.token_balance(recipient).await?;
    let out = run_node_cli(
        &node,
        &[
            "deposit",
            "withdraw",
            "--to",
            &format!("{recipient:#x}"),
            "--json",
        ],
    )
    .await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert!(json_str(&receipt, "withdraw_tx").is_some(), "{receipt}");
    assert_eq!(
        json_str(&receipt, "amount_base"),
        Some(deposit_before.to_string().as_str()),
        "a withdrawal with no amount reports the whole deposit: {receipt}"
    );
    assert!(
        json_str(&receipt, "to")
            .is_some_and(|to| to.eq_ignore_ascii_case(&format!("{recipient:#x}"))),
        "the receipt names the recipient: {receipt}"
    );
    assert_eq!(
        chain.projected_deposit(operator).await?,
        U256::ZERO,
        "the full exit: not one base unit of deposit is left behind"
    );
    assert_eq!(
        chain.token_balance(recipient).await? - recipient_before,
        deposit_before,
        "and all of it reached the recipient"
    );

    Ok(())
}

/// Run `decdn node <args…>` against the fixture's config + keystore, asserting
/// a clean exit. Mirrors `cli_publish.rs::run_publish`.
async fn run_node_cli(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    let out = run_node_cli_raw(node, args).await?;
    anyhow::ensure!(
        out.status.success(),
        "`decdn node {}` exited non-zero: {}\nstdout: {}\nstderr: {}",
        args.join(" "),
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    Ok(out)
}

/// [`run_node_cli`] without the success assertion, for the cases whose whole
/// point is a non-zero exit.
async fn run_node_cli_raw(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    Command::from(decdn_command(node.data_dir(), KEYSTORE_PASSWORD)?)
        .arg("node")
        .args(args)
        .arg("--config")
        .arg(node.config_path())
        // Keep the outer timeout authoritative if the CLI wedges on a receipt.
        .kill_on_drop(true)
        .output()
        .await
        .context("spawn decdn node")
}

/// Parse the last non-empty stdout line as JSON — the `--json` receipt shape
/// the other CLI journeys assert on.
fn last_json_line(out: &Output) -> anyhow::Result<serde_json::Value> {
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .context("command produced no stdout")?;
    serde_json::from_str(line).with_context(|| format!("parse JSON receipt: {line}"))
}

fn json_str<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(serde_json::Value::as_str)
}

/// The `--json` receipt's flags are real booleans, not strings, so they need
/// their own accessor — `json_str` returns `None` for them and an
/// `assert_eq!(…, Some("true"))` against it would be vacuously wrong.
fn json_bool(v: &serde_json::Value, key: &str) -> Option<bool> {
    v.get(key).and_then(serde_json::Value::as_bool)
}
