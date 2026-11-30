//! Live anvil-backed e2e for `decdn sponsor`: it unlocks the pool owner's
//! keystore, passes the owner check, tops a pool below low water up, signs a
//! capability as the owner, reports both on `/metrics`, and exits cleanly on
//! SIGTERM.
//!
//! ```bash
//! cargo build -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e cli_sponsor
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::process::Stdio;
use std::time::Duration;

use alloy::primitives::U256;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::ports::PortReservation;
use decdn_incentive::{CapabilityGrant, eth_identity, voucher_domain};

const KEYSTORE_PASSWORD: &str = "cli-sponsor-e2e-password";
const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
/// Opened below the keeper's low-water mark, so its first check tops it up.
const OPEN_DEPOSIT: u64 = 1_000_000;
const LOW_WATER: u64 = 2_000_000;
const REFILL: u64 = 3_000_000;
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// The `decdn sponsor` process, killed and reaped if the test ends before it
/// exits on its own, so a failed assertion never leaves it running.
struct Sponsor(Option<std::process::Child>);

impl Drop for Sponsor {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[tokio::test]
async fn sponsor_signs_tops_up_and_shuts_down() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, run())
        .await
        .context("decdn sponsor e2e exceeded the overall timeout")?
}

async fn metrics(base: &str) -> anyhow::Result<String> {
    Ok(reqwest::get(format!("{base}/metrics"))
        .await?
        .text()
        .await?)
}

#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end journey, read top to bottom"
)]
async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // The pool owner, as an encrypted keystore under a `0o700` data dir.
    let home = tempfile::tempdir().context("home tempdir")?;
    std::fs::set_permissions(
        home.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )?;
    eth_identity::generate_and_persist(home.path(), KEYSTORE_PASSWORD, false)?;
    let keystore = eth_identity::keystore_path(home.path());
    let owner = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)?.address();
    chain.fund_eth(owner, 100).await?;
    chain
        .mint_usdc(owner, U256::from(OPEN_DEPOSIT + 10 * REFILL))
        .await?;

    let pool_addr = chain.addrs().payment_pool;
    let pool = format!("eip155:{}:{pool_addr:#x}", chain.chain_id());
    let chain_argv = [
        "--pool".to_owned(),
        pool,
        "--pool-rpc-url".to_owned(),
        chain.rpc_url(),
        "--data-dir".to_owned(),
        home.path().display().to_string(),
        "--keystore".to_owned(),
        keystore.display().to_string(),
    ];

    let opened = decdn_command(home.path(), KEYSTORE_PASSWORD)?
        .args([
            "pool",
            "open",
            "--deposit-micro-usdc",
            &OPEN_DEPOSIT.to_string(),
        ])
        .args(&chain_argv)
        .output()?;
    let stdout = String::from_utf8_lossy(&opened.stdout);
    anyhow::ensure!(
        opened.status.success(),
        "pool open failed: {}",
        String::from_utf8_lossy(&opened.stderr)
    );
    let pool_id = serde_json::from_str::<serde_json::Value>(&stdout)
        .ok()
        .and_then(|v| v["poolId"].as_str().map(str::to_owned))
        .with_context(|| format!("no poolId in `pool open` output: {stdout}"))?;

    let token_file = home.path().join("token");
    std::fs::write(&token_file, TOKEN)?;

    // Held until the test ends, so no other process takes the port first.
    let reservation = PortReservation::tcp()?;
    let base = format!("http://{}", reservation.addr());
    let mut sponsor = Sponsor(Some(
        decdn_command(home.path(), KEYSTORE_PASSWORD)?
            .args(["sponsor", "--pool-id", &pool_id])
            .args(["--listen", &reservation.addr().to_string()])
            .args(["--token-file", &token_file.display().to_string()])
            .args(["--low-water-micro-usdc", &LOW_WATER.to_string()])
            .args(["--refill-micro-usdc", &REFILL.to_string()])
            .args(&chain_argv)
            .stdout(Stdio::null())
            .spawn()?,
    ));
    let pid = sponsor.0.as_ref().map(std::process::Child::id).unwrap();

    // Up, and the keeper's first check has topped the pool up.
    let mut text = String::new();
    for _ in 0..300 {
        if let Ok(t) = metrics(&base).await {
            text = t;
            if text.contains("decdn_sponsor_pool_topups_total 1") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    anyhow::ensure!(
        text.contains("decdn_sponsor_pool_topups_total 1"),
        "the keeper never topped the pool up: {text}"
    );
    anyhow::ensure!(
        text.contains(&format!(
            "decdn_sponsor_pool_remaining_micro_usdc {}",
            OPEN_DEPOSIT + REFILL
        )),
        "{text}"
    );

    // A capability, signed by the owner for the pool.
    let delegate = "0x00000000000000000000000000000000000000aa";
    let client = reqwest::Client::new();
    let issued: serde_json::Value = client
        .post(format!("{base}/v1/capabilities"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "signer": delegate,
            "spending_cap": 500_000,
            "ttl_secs": 3600,
        }))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let grant = CapabilityGrant::from_token(issued["token"].as_str().unwrap())?;
    anyhow::ensure!(
        grant.owner(&voucher_domain(chain.chain_id(), pool_addr))? == owner,
        "the capability must recover to the pool owner"
    );
    anyhow::ensure!(grant.spending_cap == 500_000, "{issued}");
    anyhow::ensure!(
        metrics(&base)
            .await?
            .contains("decdn_sponsor_capabilities_issued_total 1")
    );

    // A wrong token is refused.
    let refused = client
        .get(format!("{base}/v1/info"))
        .bearer_auth("nope")
        .send()
        .await?;
    anyhow::ensure!(refused.status() == reqwest::StatusCode::UNAUTHORIZED);

    // SIGTERM: a clean exit.
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()?;
    anyhow::ensure!(killed.success());
    let mut child = sponsor.0.take().unwrap();
    let exit = tokio::task::spawn_blocking(move || child.wait()).await??;
    anyhow::ensure!(exit.success(), "{exit}");
    Ok(())
}
