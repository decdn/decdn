//! Live anvil-backed e2e for `decdn pool top-up --watch`: a keystore that
//! neither owns the pool nor is one of its issuers is refused, the owner's
//! keystore passes that check, and a metrics address already taken is
//! refused, each before any transaction; once the owner
//! makes it an issuer, it tops a pool below low water up from its own wallet,
//! reports the top-up on `/metrics`, and exits cleanly on SIGTERM. Without
//! `--metrics-listen` it keeps running, logs its top-up at `info` with no
//! level asked for, and exits cleanly on SIGTERM.
//!
//! ```bash
//! cargo build -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(cli_pool_watch)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use alloy::primitives::U256;
use alloy::providers::Provider as _;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::ports::PortReservation;
use decdn_incentive::eth_identity;

const KEYSTORE_PASSWORD: &str = "cli-pool-watch-e2e-password";
/// Opened below the low-water mark, so the keeper's first check tops it up.
const OPEN_DEPOSIT: u64 = 1_000_000;
const LOW_WATER: u64 = 2_000_000;
const REFILL: u64 = 3_000_000;
/// What the issuer's wallet holds before the keeper runs.
const ISSUER_USDC: u64 = 10 * REFILL;
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// The keeper process, killed and reaped if the test ends before it exits on
/// its own, so a failed assertion never leaves it running.
struct Keeper(Option<std::process::Child>);

impl Drop for Keeper {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[tokio::test]
async fn pool_top_up_watch_refills_as_an_issuer_and_shuts_down() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, run())
        .await
        .context("decdn pool top-up --watch e2e exceeded the overall timeout")?
}

async fn metrics(base: &str) -> anyhow::Result<String> {
    Ok(reqwest::get(format!("{base}/metrics"))
        .await?
        .text()
        .await?)
}

/// A fresh encrypted keystore under its own `0o700` home, and its signer.
fn keystore_home() -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf, PrivateKeySigner)> {
    let home = tempfile::tempdir().context("home tempdir")?;
    std::fs::set_permissions(
        home.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )?;
    eth_identity::generate_and_persist(home.path(), KEYSTORE_PASSWORD, false)?;
    let keystore = eth_identity::keystore_path(home.path());
    let signer = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)?;
    Ok((home, keystore, signer))
}

/// The `--pool`, RPC, data-dir and keystore flags for the keystore in `home`.
fn chain_argv(chain: &ChainFixture, home: &Path, keystore: &Path) -> Vec<String> {
    vec![
        "--pool".to_owned(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".to_owned(),
        chain.rpc_url(),
        "--data-dir".to_owned(),
        home.display().to_string(),
        "--keystore".to_owned(),
        keystore.display().to_string(),
    ]
}

/// The keeper's flags on `pool_id`.
fn watch_argv(pool_id: &str) -> Vec<String> {
    [
        "pool",
        "top-up",
        "--pool-id",
        pool_id,
        "--amount-micro-usdc",
        &REFILL.to_string(),
        "--watch",
        "--low-water-micro-usdc",
        &LOW_WATER.to_string(),
    ]
    .map(str::to_owned)
    .to_vec()
}

#[expect(
    clippy::too_many_lines,
    reason = "one end-to-end journey, read top to bottom"
)]
async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    let (owner_home, owner_keystore, owner_signer) = keystore_home()?;
    let owner = owner_signer.address();
    let owner_rpc = chain.provider_for(&owner_signer);
    chain.fund_eth(owner, 100).await?;
    chain.mint_usdc(owner, U256::from(OPEN_DEPOSIT)).await?;
    let owner_argv = chain_argv(&chain, owner_home.path(), &owner_keystore);

    let (issuer_home, issuer_keystore, issuer_signer) = keystore_home()?;
    let issuer = issuer_signer.address();
    let issuer_rpc = chain.provider_for(&issuer_signer);
    chain.fund_eth(issuer, 100).await?;
    chain.mint_usdc(issuer, U256::from(ISSUER_USDC)).await?;
    let issuer_argv = chain_argv(&chain, issuer_home.path(), &issuer_keystore);

    let opened = decdn_command(owner_home.path(), KEYSTORE_PASSWORD)?
        .args([
            "pool",
            "open",
            "--deposit-micro-usdc",
            &OPEN_DEPOSIT.to_string(),
        ])
        .args(&owner_argv)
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

    // Neither the owner nor an issuer: refused before any top-up.
    let refused = decdn_command(issuer_home.path(), KEYSTORE_PASSWORD)?
        .args(watch_argv(&pool_id))
        .args(&issuer_argv)
        .stdout(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&refused.stderr);
    anyhow::ensure!(!refused.status.success(), "a stranger's keeper must fail");
    anyhow::ensure!(stderr.contains("not an issuer"), "{stderr}");
    anyhow::ensure!(
        chain.usdc_balance(issuer).await? == U256::from(ISSUER_USDC),
        "a refused keeper must spend nothing"
    );
    anyhow::ensure!(
        issuer_rpc.get_transaction_count(issuer).await? == 0,
        "a refused keeper must send nothing"
    );

    // The owner passes the owner-or-issuer check. A metrics address already
    // taken stops its keeper at the next step, before any transaction.
    let owner_nonce = owner_rpc.get_transaction_count(owner).await?;
    let taken = std::net::TcpListener::bind("127.0.0.1:0")?;
    let refused = decdn_command(owner_home.path(), KEYSTORE_PASSWORD)?
        .args(watch_argv(&pool_id))
        .args(["--metrics-listen", &taken.local_addr()?.to_string()])
        .args(&owner_argv)
        .stdout(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&refused.stderr);
    anyhow::ensure!(!refused.status.success(), "a taken port must fail");
    anyhow::ensure!(stderr.contains("bind"), "{stderr}");
    anyhow::ensure!(
        !stderr.contains("not an issuer"),
        "the owner must pass the owner-or-issuer check: {stderr}"
    );
    anyhow::ensure!(
        owner_rpc.get_transaction_count(owner).await? == owner_nonce,
        "a keeper that cannot bind must send nothing"
    );
    drop(taken);

    let set = decdn_command(owner_home.path(), KEYSTORE_PASSWORD)?
        .args(["pool", "set-issuer", "--pool-id", &pool_id])
        .args(["--issuer", &format!("{issuer:#x}")])
        .args(&owner_argv)
        .output()?;
    anyhow::ensure!(
        set.status.success(),
        "pool set-issuer failed: {}",
        String::from_utf8_lossy(&set.stderr)
    );

    // A metrics address already taken: refused before the keeper starts.
    let taken = std::net::TcpListener::bind("127.0.0.1:0")?;
    let refused = decdn_command(issuer_home.path(), KEYSTORE_PASSWORD)?
        .args(watch_argv(&pool_id))
        .args(["--metrics-listen", &taken.local_addr()?.to_string()])
        .args(&issuer_argv)
        .stdout(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&refused.stderr);
    anyhow::ensure!(!refused.status.success(), "a taken port must fail");
    anyhow::ensure!(stderr.contains("bind"), "{stderr}");
    anyhow::ensure!(
        issuer_rpc.get_transaction_count(issuer).await? == 0,
        "a keeper that cannot bind must send nothing"
    );
    drop(taken);

    // Held until the test ends, so no other process takes the port first.
    let reservation = PortReservation::tcp()?;
    let base = format!("http://{}", reservation.addr());
    let mut keeper = Keeper(Some(
        decdn_command(issuer_home.path(), KEYSTORE_PASSWORD)?
            .args(watch_argv(&pool_id))
            .args(["--metrics-listen", &reservation.addr().to_string()])
            .args(&issuer_argv)
            .stdout(Stdio::null())
            .spawn()?,
    ));
    let pid = keeper.0.as_ref().map(std::process::Child::id).unwrap();

    // Up, and the first check has topped the pool up.
    let mut text = String::new();
    for _ in 0..300 {
        if let Ok(t) = metrics(&base).await {
            text = t;
            if text.contains("decdn_pool_keeper_topups_total 1") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    anyhow::ensure!(
        text.contains("decdn_pool_keeper_topups_total 1"),
        "the keeper never topped the pool up: {text}"
    );
    anyhow::ensure!(
        text.contains(&format!(
            "decdn_pool_keeper_remaining_micro_usdc {}",
            OPEN_DEPOSIT + REFILL
        )),
        "{text}"
    );
    anyhow::ensure!(
        text.contains("decdn_pool_keeper_topup_unconfirmed_since_unix 0"),
        "{text}"
    );
    // The refill came from the issuer's wallet.
    anyhow::ensure!(
        chain.usdc_balance(issuer).await? == U256::from(ISSUER_USDC - REFILL),
        "the issuer's wallet must have paid exactly one refill"
    );
    let not_found = reqwest::get(format!("{base}/healthz")).await?;
    anyhow::ensure!(not_found.status() == reqwest::StatusCode::NOT_FOUND);

    // SIGTERM: a clean exit.
    let exit = terminate(&mut keeper, pid).await?;
    anyhow::ensure!(exit.success(), "{exit}");

    // No metrics address: it keeps running, and its log is its report. A
    // low-water mark above the balance makes it top up once more.
    let mut keeper = Keeper(Some(
        decdn_command(issuer_home.path(), KEYSTORE_PASSWORD)?
            .args(["pool", "top-up", "--pool-id", &pool_id])
            .args(["--amount-micro-usdc", &REFILL.to_string(), "--watch"])
            .args([
                "--low-water-micro-usdc",
                &(OPEN_DEPOSIT + REFILL + 1).to_string(),
            ])
            .args(&issuer_argv)
            // The harness sets `RUST_LOG`; the default is what is under test.
            .env_remove("RUST_LOG")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?,
    ));
    let pid = keeper.0.as_ref().map(std::process::Child::id).unwrap();
    let twice = U256::from(ISSUER_USDC - 2 * REFILL);
    for _ in 0..300 {
        if chain.usdc_balance(issuer).await? == twice {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    anyhow::ensure!(
        chain.usdc_balance(issuer).await? == twice,
        "the keeper without metrics never topped the pool up"
    );
    let child = keeper.0.as_mut().unwrap();
    anyhow::ensure!(child.try_wait()?.is_none(), "it must keep running");
    let mut stderr = child.stderr.take().unwrap();
    let exit = terminate(&mut keeper, pid).await?;
    let mut log = String::new();
    std::io::Read::read_to_string(&mut stderr, &mut log)?;
    anyhow::ensure!(exit.success(), "{exit}: {log}");
    anyhow::ensure!(log.contains("pool topped up"), "{log}");
    Ok(())
}

/// Send SIGTERM to `pid` and wait for `keeper` to exit.
async fn terminate(keeper: &mut Keeper, pid: u32) -> anyhow::Result<std::process::ExitStatus> {
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()?;
    anyhow::ensure!(killed.success());
    let mut child = keeper.0.take().unwrap();
    Ok(tokio::task::spawn_blocking(move || child.wait()).await??)
}
