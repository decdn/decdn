//! Live anvil-backed e2e for `decdn pool assign --gateway`: a keystore that is
//! only an issuer of the pool, with no ETH and no USDC, funds a real `decdn
//! gateway`. Once, it registers one capability with its hosts and size limits
//! and exits. With `--watch`, it funds the gateway again after a restart,
//! reports each registration on `/metrics`, and exits cleanly on SIGTERM.
//!
//! ```bash
//! cargo build -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(cli_pool_assign_gateway)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use alloy::primitives::{Address, U256};
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::pool_owner::{chain_flags, pool_flags, private_tempdir};
use decdn_e2e::ports::PortReservation;
use decdn_incentive::eth_identity;
use serde_json::Value;
use tokio::process::{Child, Command};

const KEYSTORE_PASSWORD: &str = "cli-pool-assign-gateway-e2e-password";
const DEPOSIT: u64 = 10_000_000;
/// The deposit of a pool too small for the gateway to hold a capability from.
const SHORT_DEPOSIT: u64 = 1_050_000;
const CAP: u64 = 5_000_000;
const HOST: &str = "www.example.com";
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test]
async fn pool_assign_gateway_funds_a_gateway_across_a_restart() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, run())
        .await
        .context("decdn pool assign --gateway e2e exceeded the overall timeout")?
}

/// A fresh keystore under its own home, and its address.
struct Wallet {
    home: tempfile::TempDir,
    keystore: PathBuf,
    address: Address,
}

impl Wallet {
    fn new(label: &str) -> anyhow::Result<Self> {
        let home = private_tempdir(label)?;
        eth_identity::generate_and_persist(home.path(), KEYSTORE_PASSWORD, false)?;
        let keystore = eth_identity::keystore_path(home.path());
        let address = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)?.address();
        Ok(Self {
            home,
            keystore,
            address,
        })
    }

    /// `decdn pool <args>` with this keystore on `chain`.
    fn pool(&self, chain: &ChainFixture, args: &[&str]) -> anyhow::Result<Command> {
        let mut command = Command::from(decdn_command(self.home.path(), KEYSTORE_PASSWORD)?);
        command
            .arg("pool")
            .args(args)
            .args(pool_flags(chain))
            .arg("--data-dir")
            .arg(self.home.path())
            .arg("--keystore")
            .arg(&self.keystore)
            .kill_on_drop(true);
        Ok(command)
    }
}

/// Run `command` to its end: its stdout.
async fn stdout_of(mut command: Command) -> anyhow::Result<String> {
    let output = command.output().await?;
    anyhow::ensure!(
        output.status.success(),
        "{:?} failed: {}",
        command.as_std().get_args(),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

/// Start a loopback gateway on `listen`.
fn start_gateway(chain: &ChainFixture, home: &Path, listen: &str) -> anyhow::Result<Child> {
    Command::from(decdn_command(home, "")?)
        .args(["gateway", "--listen", listen, "--data-dir"])
        .arg(home)
        .args(chain_flags(chain))
        .args([
            "--operator-registry-address",
            &chain.addrs().operator_registry.to_string(),
        ])
        .kill_on_drop(true)
        .spawn()
        .context("spawn decdn gateway")
}

/// Poll `GET <url>` until `done` accepts its body.
async fn wait_for(url: &str, what: &str, done: impl Fn(&str) -> bool) -> anyhow::Result<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last = String::new();
    loop {
        if let Ok(response) = reqwest::get(url).await {
            last = response.text().await.unwrap_or_default();
            if done(&last) {
                return Ok(last);
            }
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "{what}: {url} last answered {last}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The capabilities in a `GET /_capability` body.
fn listed(body: &str) -> Vec<Value> {
    serde_json::from_str(body).unwrap_or_default()
}

#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end journey, read top to bottom"
)]
async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    let owner = Wallet::new("owner")?;
    chain.fund_eth(owner.address, 100).await?;
    chain
        .mint_usdc(owner.address, U256::from(DEPOSIT + SHORT_DEPOSIT))
        .await?;
    let opened = stdout_of(owner.pool(
        &chain,
        &["open", "--deposit-micro-usdc", &DEPOSIT.to_string()],
    )?)
    .await?;
    let pool_id = serde_json::from_str::<Value>(&opened)?
        .get("poolId")
        .and_then(Value::as_str)
        .context("the poolId in `pool open` output")?
        .to_owned();
    // The issuer signs and sends nothing on-chain, so it holds nothing.
    let issuer = Wallet::new("issuer")?;
    stdout_of(owner.pool(
        &chain,
        &[
            "set-issuer",
            "--pool-id",
            &pool_id,
            "--issuer",
            &issuer.address.to_string(),
        ],
    )?)
    .await?;

    // Both held until the test ends, so no other process takes them first.
    let gateway_port = PortReservation::tcp()?;
    let metrics_port = PortReservation::tcp()?;
    let listen = gateway_port.addr().to_string();
    let metrics_listen = metrics_port.addr().to_string();
    let origin = format!("http://{listen}");
    let capabilities = format!("{origin}/_capability");
    let metrics = format!("http://{metrics_listen}/metrics");
    let gateway_home = private_tempdir("gateway")?;
    let mut gateway = start_gateway(&chain, gateway_home.path(), &listen)?;
    wait_for(&capabilities, "the gateway comes up", |body| body == "[]").await?;

    let cap = CAP.to_string();
    let assign = [
        "assign",
        "--pool-id",
        &pool_id,
        "--gateway",
        &origin,
        "--host",
        HOST,
        "--cap-micro-usdc",
        &cap,
        "--expiry-secs",
        "3600",
        "--max-blob-mb",
        "10",
        "--challenge-above-mb",
        "2",
    ];

    // Once: one capability, under the terms the flags name.
    let said = stdout_of(issuer.pool(&chain, &assign)?).await?;
    anyhow::ensure!(said.contains("registered:"), "{said}");
    let body = reqwest::get(&capabilities).await?.text().await?;
    let held = listed(&body);
    anyhow::ensure!(held.len() == 1, "{body}");
    let first = held.first().context("the capability")?;
    for (field, want) in [
        ("pool", Value::from(pool_id.as_str())),
        ("cap", Value::from(CAP)),
        ("hosts", serde_json::json!([HOST])),
        ("max_blob_mb", Value::from(10)),
        ("challenge_above_mb", Value::from(2)),
    ] {
        anyhow::ensure!(first.get(field) == Some(&want), "{field}: {body}");
    }

    // A pool below the gateway's floor registers nothing, and the command
    // passes on what the pool needs.
    let opened = stdout_of(owner.pool(
        &chain,
        &["open", "--deposit-micro-usdc", &SHORT_DEPOSIT.to_string()],
    )?)
    .await?;
    let opened: Value = serde_json::from_str(&opened)?;
    let short_pool = opened
        .get("poolId")
        .and_then(Value::as_str)
        .context("the second poolId in `pool open` output")?;
    let short = assign.map(|arg| if arg == pool_id { short_pool } else { arg });
    let refused = owner.pool(&chain, &short)?.output().await?;
    let said = String::from_utf8_lossy(&refused.stderr);
    anyhow::ensure!(
        !refused.status.success() && said.contains("add 0.050000 USDC"),
        "{said}"
    );
    let body = reqwest::get(&capabilities).await?.text().await?;
    anyhow::ensure!(listed(&body).len() == 1, "{body}");

    // Watching: the process registers one of its own at its first check.
    let watch = [
        "--watch",
        "--low-water-micro-usdc",
        "1000000",
        "--interval-secs",
        "1",
        "--metrics-listen",
        &metrics_listen,
    ];
    let mut keeper = issuer
        .pool(&chain, &[&assign[..], &watch[..]].concat())?
        .spawn()
        .context("spawn the keeper")?;
    let missing = |n: u64| {
        let line = format!("decdn_gateway_keeper_registrations_total{{reason=\"missing\"}} {n}");
        move |body: &str| body.lines().any(|l| l == line)
    };
    wait_for(&metrics, "the first registration", missing(1)).await?;
    wait_for(&capabilities, "the gateway holds both", |body| {
        listed(body).len() == 2
    })
    .await?;

    // A restart drops every key and capability; the keeper funds it again.
    gateway.kill().await?;
    let mut gateway = start_gateway(&chain, gateway_home.path(), &listen)?;
    wait_for(&capabilities, "the restarted gateway is funded", |body| {
        listed(body).len() == 1
    })
    .await?;
    let text = wait_for(&metrics, "the second registration", missing(2)).await?;
    for idle in ["low_water", "expiry"] {
        let line = format!("decdn_gateway_keeper_registrations_total{{reason=\"{idle}\"}} 0");
        anyhow::ensure!(text.contains(&line), "{text}");
    }

    let pid = keeper.id().context("the keeper's pid")?.to_string();
    let killed = Command::new("kill").args(["-TERM", &pid]).status().await?;
    anyhow::ensure!(killed.success());
    let exit = keeper.wait().await?;
    anyhow::ensure!(exit.success(), "{exit}");
    gateway.kill().await?;
    Ok(())
}
