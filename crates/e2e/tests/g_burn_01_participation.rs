//! G-BURN-01: participation follows the deposit, on chain and in a running
//! peer's DHT set (ADR 042 § Participation, § Lapse; #3061).
//!
//! Two journeys and a quote, each with a participating peer daemon and a second daemon
//! whose operator the journey drives:
//!
//! - **Join.** A registration with a deposit joins from the next epoch. In
//!   the registration epoch the operator does not participate, and a peer
//!   that reads the registry after the registration leaves it out of its
//!   participating set. One epoch on, the operator participates, and the
//!   peer's epoch watch admits it without a restart.
//! - **Lapse and return.** A deposit that pays exactly one epoch at the
//!   declared capacity lapses at the second. The operator drops out of the
//!   peer's set and `participatingSince` reads 0. `decdn node deposit
//!   rejoin` brings it back when the deposit left over still covers an epoch
//!   (here, after the operator lowers its declaration), and `decdn node
//!   deposit fund` brings it back when it does not. Each return starts a run
//!   in the next epoch, so `participatingSince` names that epoch. A top-up
//!   from another wallet (`--for`, sized by `--amount`) pays at least one
//!   epoch: the CLI refuses a smaller one, with and without a run, and one
//!   that lands keeps the run as it is.
//! - **Quote.** `--for --dry-run` prices the funded operator, not the payer,
//!   and sends nothing.
//!
//! The peer's set is read from its `decdn_participating_set_count` gauge;
//! the driven node's own view from `admin_v1_health.registry_active` and
//! its `decdn_operator_participating` gauge. Both daemons read the same
//! registry snapshot the DHT admits records from.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`
//! and both binaries built:
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(g_burn_01_participation)'
//! ```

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

use alloy::primitives::{Address, U256, utils::format_ether};
use anyhow::Context;
use decdn_common::admin::AdminRpcClient;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::node::{KEYSTORE_PASSWORD, NodeFixture};
use decdn_e2e::poll;
use tokio::process::Command;

/// The join journey's single set switch fits the standard tier (see
/// [`decdn_e2e::timeout`]).
const JOIN_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// The lapse journey waits for five set switches in sequence, a poll ladder
/// well past half the standard tier.
const LAPSE_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

/// How long a daemon gets to switch its participating set after the chain
/// crosses an epoch boundary. The epoch watch re-reads the head at least once
/// a minute, so a chain warped across a boundary switches within that minute
/// plus one snapshot read.
const SET_SWITCH_TIMEOUT: Duration = Duration::from_secs(90);

/// The peer's participating-set size.
const ACTIVE_SET: &str = "decdn_participating_set_count";

/// The driven node's own participation, 1 or 0.
const OWN_PARTICIPATING: &str = "decdn_operator_participating";

/// The capacity the lapse journey declares first: above the 100 Mbps floor,
/// so a later declaration at the floor halves the burn per epoch.
const HIGH_MBPS: u64 = 200;

/// The floor `minDeclaredMbps` the deploy sets.
const FLOOR_MBPS: u64 = 100;

#[tokio::test(flavor = "multi_thread")]
async fn deposit_joins_next_epoch_and_enters_peer_set() -> anyhow::Result<()> {
    tokio::time::timeout(JOIN_TIMEOUT, Box::pin(join()))
        .await
        .context("G-BURN-01 join exceeded the overall timeout")??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lapse_leaves_peer_set_and_fund_or_rejoin_returns() -> anyhow::Result<()> {
    tokio::time::timeout(LAPSE_TIMEOUT, Box::pin(lapse_and_return()))
        .await
        .context("G-BURN-01 lapse and return exceeded the overall timeout")??;
    Ok(())
}

/// A dry run of `deposit fund --for` quotes the funded operator's capacity and
/// the rate the registry prices the minimum at, for a payer whose own capacity
/// differs. It sends nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_top_up_quote_prices_the_funded_operator() -> anyhow::Result<()> {
    tokio::time::timeout(JOIN_TIMEOUT, Box::pin(quote()))
        .await
        .context("G-BURN-01 quote exceeded the overall timeout")??;
    Ok(())
}

async fn quote() -> anyhow::Result<()> {
    let chain = ChainFixture::launch().await?;
    let (payer, _) = NodeFixture::launch(&chain, "US", b"g-burn-01 quote payer").await?;
    let (node, _) = NodeFixture::launch(&chain, "DE", b"g-burn-01 quote node").await?;
    let operator = node.operator_addr();
    chain.declare_mbps(payer.operator(), 2 * HIGH_MBPS).await?;
    let mbps = chain.effective_mbps(operator).await?;
    assert_ne!(chain.effective_mbps(payer.operator_addr()).await?, mbps);
    let one_epoch = chain.deposit_for_epochs(operator, 1).await?;
    chain
        .transfer_token(payer.operator_addr(), one_epoch)
        .await?;
    let before = chain.projected_deposit(operator).await?;

    let target = format!("{operator:#x}");
    let amount = format_ether(one_epoch);
    let out = run_node_cli(
        &payer,
        &[
            "deposit",
            "fund",
            "--for",
            &target,
            "--amount",
            &amount,
            "--dry-run",
            "--json",
        ],
    )
    .await?;
    let quote = last_json_line(&out)?;
    assert_eq!(json_bool(&quote, "submitted"), Some(false), "{quote}");
    assert_eq!(json_bool(&quote, "dry_run"), Some(true), "{quote}");
    // The registry projects the next epoch at the live rate.
    let epoch = chain.current_epoch().await?;
    let live_rate = chain.cumulative_rate(epoch + 1).await? - chain.cumulative_rate(epoch).await?;
    for (key, want) in [("effective_mbps", mbps), ("rate_base", live_rate)] {
        assert_eq!(
            json_str(&quote, key),
            Some(want.to_string().as_str()),
            "{key}: {quote}"
        );
    }
    assert_eq!(chain.projected_deposit(operator).await?, before);
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state"
)]
async fn join() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let (peer, _) = NodeFixture::launch(&chain, "US", b"g-burn-01 join peer").await?;
    let (node, _) = NodeFixture::launch_bare(&chain, "DE", b"g-burn-01 join node").await?;
    let operator = node.operator_addr();
    let baseline = peer.scrape_metric(ACTIVE_SET).await?;
    assert!(
        baseline >= 1,
        "the peer counts itself among the participating operators"
    );

    // ---- 1. Register with a deposit. The run starts in the next epoch.
    let epoch = chain.current_epoch().await?;
    let secret = decdn_common::identity::load(node.data_dir()).context("node key")?;
    chain
        .enrol_operator(node.operator(), &secret, "DE", &multiaddr(&node))
        .await?;
    assert!(
        !chain.is_participating(operator, epoch).await?,
        "the registration epoch is not paid, so the operator does not participate in it"
    );
    assert!(!chain.is_active(operator).await?);
    assert_eq!(
        chain.participating_since(operator).await?,
        epoch + 1,
        "the run starts in the epoch after the join"
    );
    assert!(chain.is_participating(operator, epoch + 1).await?);

    // A peer that reads the registry after the registration still leaves the
    // operator out: its boot snapshot pins a block past the registration.
    peer.restart().await?;
    assert_eq!(
        peer.scrape_metric(ACTIVE_SET).await?,
        baseline,
        "a registered operator outside its first paid epoch is not in the peer's set"
    );

    // ---- 2. One epoch on, the operator participates, and both running
    // daemons switch their sets within the epoch watch's period.
    chain.warp_to_next_epoch().await?;
    assert_eq!(chain.current_epoch().await?, epoch + 1);
    assert!(chain.is_active(operator).await?);
    assert_eq!(chain.participating_since(operator).await?, epoch + 1);
    wait_for_set(&peer, &node, baseline + 1, true, "the join epoch").await
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state"
)]
async fn lapse_and_return() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();
    ensure_decdn_cli_built()?;

    let chain = ChainFixture::launch().await?;
    let (peer, _) = NodeFixture::launch(&chain, "US", b"g-burn-01 lapse peer").await?;
    let (node, _) = NodeFixture::launch_bare(&chain, "DE", b"g-burn-01 lapse node").await?;
    let signer = node.operator().clone();
    let operator = node.operator_addr();
    let baseline = peer.scrape_metric(ACTIVE_SET).await?;

    // ---- 1. Declare 200 Mbps and fund one and a half epochs at it: one
    // epoch paid, and a remainder that pays one epoch at the 100 Mbps floor
    // but not one at 200.
    chain.declare_mbps(&signer, HIGH_MBPS).await?;
    let rate = chain.current_rate().await?;
    let deposit = rate * U256::from(HIGH_MBPS + FLOOR_MBPS);
    chain.fund_deposit(&signer, deposit).await?;
    let secret = decdn_common::identity::load(node.data_dir()).context("node key")?;
    chain
        .register_node_raw(&signer, &secret, "DE", &multiaddr(&node))
        .await?;
    let joined = chain.current_epoch().await? + 1;
    assert_eq!(chain.participating_since(operator).await?, joined);

    chain.warp_to_next_epoch().await?;
    assert!(chain.is_active(operator).await?, "the funded epoch is paid");
    wait_for_set(&peer, &node, baseline + 1, true, "the first paid epoch").await?;

    // ---- 2. Lapse. The remainder cannot pay the next epoch at 200 Mbps, so
    // the run ends before it, and the operator leaves the peer's set.
    chain.warp_to_next_epoch().await?;
    let lapsed = chain.current_epoch().await?;
    assert!(!chain.is_participating(operator, lapsed).await?);
    assert!(!chain.is_active(operator).await?);
    assert_eq!(
        chain.participating_since(operator).await?,
        0,
        "a lapsed run reads no start epoch"
    );
    let remainder = chain.projected_deposit(operator).await?;
    let rate = chain.current_rate().await?;
    assert!(
        remainder < rate * U256::from(HIGH_MBPS) && remainder >= rate * U256::from(FLOOR_MBPS),
        "the remainder {remainder} pays one epoch at {FLOOR_MBPS} Mbps but not at {HIGH_MBPS} \
         (rate {rate})"
    );
    wait_for_set(&peer, &node, baseline, false, "the lapse epoch").await?;

    // ---- 3. `decdn node deposit rejoin`: at the floor, the remainder covers
    // an epoch, so a rejoin with no new TOKEN starts a run in the next epoch.
    chain.declare_mbps(&signer, FLOOR_MBPS).await?;
    let out = run_node_cli(&node, &["deposit", "rejoin", "--json"]).await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert!(json_str(&receipt, "rejoin_tx").is_some(), "{receipt}");
    assert_eq!(
        json_str(&receipt, "effective"),
        Some("next_epoch"),
        "{receipt}"
    );
    assert!(
        !chain.is_active(operator).await?,
        "a rejoin never reaches into the current epoch"
    );
    assert_eq!(
        chain.participating_since(operator).await?,
        lapsed + 1,
        "the new run starts in the epoch after the rejoin"
    );

    chain.warp_to_next_epoch().await?;
    assert!(chain.is_active(operator).await?);
    assert_eq!(chain.participating_since(operator).await?, lapsed + 1);
    wait_for_set(
        &peer,
        &node,
        baseline + 1,
        true,
        "the epoch after the rejoin",
    )
    .await?;

    // ---- 4. The remainder paid that one epoch; the next one lapses again.
    chain.warp_to_next_epoch().await?;
    let lapsed = chain.current_epoch().await?;
    assert!(!chain.is_active(operator).await?);
    assert_eq!(chain.participating_since(operator).await?, 0);
    wait_for_set(&peer, &node, baseline, false, "the second lapse epoch").await?;
    refuses_short_top_up(&peer, operator).await?;

    // ---- 5. `decdn node deposit fund`: a deposit that covers an epoch joins
    // the registered operator from the next epoch, with no separate rejoin.
    let amount = chain.deposit_for_epochs(operator, 2).await?;
    chain.transfer_token(operator, amount).await?;
    let out = run_node_cli(&node, &["deposit", "fund", "--epochs", "2", "--json"]).await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert_eq!(
        json_str(&receipt, "amount_base"),
        Some(amount.to_string().as_str()),
        "{receipt}"
    );
    assert!(!chain.is_active(operator).await?);
    assert_eq!(
        chain.participating_since(operator).await?,
        lapsed + 1,
        "the funded run starts in the epoch after the fund"
    );

    chain.warp_to_next_epoch().await?;
    assert!(chain.is_active(operator).await?);
    assert_eq!(chain.participating_since(operator).await?, lapsed + 1);
    wait_for_set(&peer, &node, baseline + 1, true, "the epoch after the fund").await?;

    // ---- 6. A top-up from another wallet, here the peer's operator, during
    // the run: one of 1 TOKEN is refused, and one of a whole epoch adds to the
    // deposit and leaves the run as it is.
    refuses_short_top_up(&peer, operator).await?;
    let since = chain.participating_since(operator).await?;
    let before = chain.projected_deposit(operator).await?;
    let one_epoch = chain.deposit_for_epochs(operator, 1).await?;
    chain
        .transfer_token(peer.operator_addr(), one_epoch)
        .await?;
    let target = format!("{operator:#x}");
    let amount = format_ether(one_epoch);
    let out = run_node_cli(
        &peer,
        &[
            "deposit", "fund", "--for", &target, "--amount", &amount, "--json",
        ],
    )
    .await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    let paid: U256 = json_str(&receipt, "amount_base")
        .context("the receipt names the amount")?
        .parse()?;
    assert_eq!(paid, one_epoch, "`--amount` is exact");
    assert_eq!(chain.projected_deposit(operator).await?, before + paid);
    assert_eq!(chain.participating_since(operator).await?, since);
    Ok(())
}

/// A dry run of `decdn node deposit fund --for <operator>` from `payer`'s
/// wallet refuses 1 TOKEN, which is short of one epoch, and still prints the
/// operator's effective capacity and the live rate.
async fn refuses_short_top_up(payer: &NodeFixture, operator: Address) -> anyhow::Result<()> {
    let target = format!("{operator:#x}");
    let args = [
        "deposit",
        "fund",
        "--for",
        &target,
        "--amount",
        "1",
        "--dry-run",
    ];
    let out = node_cli(payer, &args).await?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "a short top-up passed: {stderr}");
    assert!(
        stderr.contains("1 TOKEN is too small a top-up"),
        "the refusal names the amount: {stderr}"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    for quoted in ["effective_mbps=", "rate_base="] {
        assert!(
            stdout.contains(quoted),
            "the dry run quotes `{quoted}`: {stdout}"
        );
    }
    Ok(())
}

/// The multiaddr the fixture registers for `node`: its loopback QUIC port.
fn multiaddr(node: &NodeFixture) -> String {
    format!("/ip4/127.0.0.1/udp/{}/quic-v1", node.bind_port())
}

/// Wait until `peer` counts `size` participating operators and `node` sees
/// its own participation as `member`, in its health report and its gauge.
async fn wait_for_set(
    peer: &NodeFixture,
    node: &NodeFixture,
    size: u64,
    member: bool,
    what: &str,
) -> anyhow::Result<()> {
    let admin = node.admin_client()?;
    let last = std::cell::Cell::new((0, false, 0));
    let switched = poll(SET_SWITCH_TIMEOUT, || async {
        let seen = peer.scrape_metric(ACTIVE_SET).await?;
        let own = admin
            .health()
            .await
            .context("admin_v1_health")?
            .registry_active;
        let gauge = node.scrape_metric(OWN_PARTICIPATING).await?;
        last.set((seen, own, gauge));
        Ok((seen == size && own == member && gauge == u64::from(member)).then_some(()))
    })
    .await?;
    let (seen, own, gauge) = last.get();
    switched.with_context(|| {
        format!(
            "{what}: the daemons never switched their participating sets within \
             {SET_SWITCH_TIMEOUT:?} (want peer set {size} and own participation {member}; \
             last saw peer set {seen}, registry_active {own}, {OWN_PARTICIPATING} {gauge})"
        )
    })
}

/// Run `decdn node <args…>` against `node`'s config and keystore.
async fn node_cli(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    Command::from(decdn_command(node.data_dir(), KEYSTORE_PASSWORD)?)
        .arg("node")
        .args(args)
        .arg("--config")
        .arg(node.config_path())
        .kill_on_drop(true)
        .output()
        .await
        .context("spawn decdn node")
}

/// [`node_cli`], asserting a clean exit.
async fn run_node_cli(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    let out = node_cli(node, args).await?;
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

/// The last non-empty stdout line, parsed as the `--json` receipt.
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

fn json_bool(v: &serde_json::Value, key: &str) -> Option<bool> {
    v.get(key).and_then(serde_json::Value::as_bool)
}
