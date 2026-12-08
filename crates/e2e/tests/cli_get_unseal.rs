//! Live anvil-backed e2e for sealed content: `decdn seal`, then
//! `decdn get --unseal` to stdout and to a file, driving the shipped `decdn`
//! binary against a real node over a real paid `cdn/client/v1` stream.
//!
//! The unit tests drive the pieces: the sealed stream over a scripted source,
//! and the open of a sealed file on disk. Only the whole binary shows that
//! they join up: the keys reach the fetch, the download lands beside the
//! output, and a blob that did not open is not paid for twice.
//!
//! What this test asserts:
//!   1. `-o -` with the epoch keys `seal derive` prints writes the plaintext.
//!   2. `-o <file>` with a wrong key fails, writes no plaintext, and keeps the
//!      sealed blob, which it names.
//!   3. The same command with the right key writes the plaintext, pays
//!      nothing, leaves only the output file, and keeps the receipt of the run
//!      that paid.
//!   4. `--unseal` over a file that a plain `get` fetched opens it in place and
//!      pays nothing.
//!   5. A blob that is not sealed is refused by its size.
//!
//! Gated behind the `anvil-e2e` feature (off by default). Requires `anvil` +
//! `forge` on `PATH` and a prior build of both `decdn` and `decdn-node`:
//!
//! ```bash
//! cargo build -p decdn-cli -p decdn-node
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(cli_get_unseal)'
//! ```

#![cfg(feature = "anvil-e2e")]
// Test scaffolding legitimately uses unwrap/expect/panic; the workspace
// anti-panic policy targets runtime code.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::duration_suboptimal_units
)]

use std::path::Path;
use std::process::Output;
use std::time::Duration;

use alloy::primitives::U256;
use anyhow::Context;
use decdn_cache::Hash;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::node::NodeFixture;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
use decdn_incentive::eth_identity;

const DEPOSIT_MICRO_USDC: u64 = 10_000_000; // 10 USDC (ADR 003 recommended minimum)
const KEYSTORE_PASSWORD: &str = "unseal-e2e-password";
/// Standard journey tier (see [`decdn_e2e::timeout`]): one daemon plus a chain.
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// The plaintext bytes of one sealed chunk, and here of one epoch.
const CHUNK: usize = 64 * 1024;

/// The environment variable the `env:` key flags read.
const KEY_VAR: &str = "SEAL_TEST_KEY";

#[tokio::test(flavor = "multi_thread")]
async fn cli_get_unseal_writes_the_plaintext_to_stdout_and_to_a_file() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("cli get --unseal e2e exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey over one node and one buyer"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // A buyer with an on-disk keystore under a `0o700` client data dir (the
    // `RedbBuyerPoolStore` the CLI opens enforces the mode; `tempdir` is `0o755`).
    let client_dir = tempfile::tempdir().context("client tempdir")?;
    let home = client_dir.path();
    #[cfg(unix)]
    std::fs::set_permissions(home, std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .context("chmod client dir 0o700")?;
    eth_identity::generate_and_persist(home, KEYSTORE_PASSWORD, false)
        .context("generate buyer keystore")?;
    let keystore = eth_identity::keystore_path(home);
    let buyer = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD).context("load buyer")?;
    chain.fund_eth(buyer.address(), 100).await?;
    chain
        .mint_usdc(
            buyer.address(),
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(8u64),
        )
        .await
        .context("mint buyer USDC")?;

    // Seal a file of three epochs, as a publisher does.
    let plain: Vec<u8> = (0..2 * CHUNK + 321)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect();
    let (input, sealed) = (home.join("in.bin"), home.join("in.sealed"));
    std::fs::write(&input, &plain).context("write the plaintext")?;
    let master = stdout_line(&decdn(home, "", &["seal", "key-gen"]).await?)?;
    let env_key = format!("env:{KEY_VAR}");
    let (i, o) = (path(&input)?, path(&sealed)?);
    let args = [
        "seal",
        "--key",
        &env_key,
        "-i",
        i,
        "-o",
        o,
        "--epoch-size",
        "65536",
    ];
    stdout_line(&decdn(home, &master, &args).await?)?;
    let blob = std::fs::read(&sealed).context("read the sealed blob")?;
    let mut epoch_keys = Vec::new();
    for epoch in ["0", "1", "2"] {
        let args = [
            "seal", "derive", "--key", &env_key, "--blob", o, "--epoch", epoch,
        ];
        epoch_keys.push(stdout_line(&decdn(home, &master, &args).await?)?);
    }

    // A size no sealed blob has: shorter than one header and tag.
    let unsealed = b"not sealed".as_slice();
    let (holder, _) =
        NodeFixture::launch_with_blobs(&chain, "US", &[blob.as_slice(), unsealed]).await?;
    let uri = format!("decdn:{}", Hash::new(&blob).to_hex());
    let coords = coordinates(&chain, home, &keystore);
    let coords: Vec<&str> = coords.iter().map(String::as_str).collect();

    // ---- Stdout, with the key of each epoch. ----
    //
    // The node observes the freshly opened pool asynchronously, so a refusal
    // before it catches up is retried.
    let mut get: Vec<&str> = vec!["get", &uri, "-o", "-"];
    for key in &epoch_keys {
        get.extend(["--unseal", key]);
    }
    get.extend(&coords);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let streamed = loop {
        let output = decdn(home, "", &get).await?;
        if output.status.success() {
            break output.stdout;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "no `decdn get --unseal -o -` succeeded; last stderr:\n{}",
            stderr(&output)
        );
        tokio::time::sleep(Duration::from_millis(750)).await;
    };
    anyhow::ensure!(
        streamed == plain,
        "stdout holds {} bytes, expected the {} plaintext bytes",
        streamed.len(),
        plain.len()
    );

    // ---- A file, with a key that does not open the blob. ----
    let out_dir = home.join("new").join("dir");
    let out = out_dir.join("out.bin");
    let kept = out_dir.join("out.bin.decdn-sealed");
    let receipt = home.join("receipt.json");
    let mut get: Vec<&str> = vec!["get", &uri, "-o", path(&out)?, "--unseal", &env_key];
    get.extend(["--receipt", path(&receipt)?]);
    get.extend(&coords);
    let wrong = stdout_line(&decdn(home, "", &["seal", "key-gen"]).await?)?;
    let before = billed_bytes(home, holder.operator_addr())?;
    let output = decdn(home, &wrong, &get).await?;
    let message = stderr(&output);
    anyhow::ensure!(!output.status.success(), "a wrong key must fail the run");
    anyhow::ensure!(
        message.contains(path(&kept)?),
        "the error names the sealed blob it kept; stderr:\n{message}"
    );
    anyhow::ensure!(
        std::fs::read(&kept).context("read the kept sealed blob")? == blob,
        "the kept file is the sealed blob"
    );
    anyhow::ensure!(!out.exists(), "no plaintext is at the output");
    let after = billed_bytes(home, holder.operator_addr())?;
    anyhow::ensure!(after > before, "the download is paid for");
    let paid_receipt = std::fs::read(&receipt).context("read the receipt")?;

    // ---- The same file, with the key that opens it. ----
    let output = decdn(home, &master, &get).await?;
    anyhow::ensure!(
        output.status.success(),
        "the right key opens the kept blob; stderr:\n{}",
        stderr(&output)
    );
    anyhow::ensure!(
        std::fs::read(&out).context("read the output")? == plain,
        "the output holds the plaintext"
    );
    let left: Vec<_> = std::fs::read_dir(&out_dir)
        .context("list the output directory")?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    anyhow::ensure!(left == ["out.bin"], "only the output is left: {left:?}");
    let paid = billed_bytes(home, holder.operator_addr())?;
    anyhow::ensure!(
        paid == after,
        "opening the kept blob pays nothing: billed {after} bytes before it, {paid} after"
    );
    anyhow::ensure!(
        std::fs::read(&receipt).context("read the kept receipt")? == paid_receipt,
        "the receipt of the run that paid stays"
    );

    // ---- A plain fetch, then `--unseal` over its file. ----
    let fetched = home.join("fetched.bin");
    let mut plain_get: Vec<&str> = vec!["get", &uri, "-o", path(&fetched)?];
    plain_get.extend(&coords);
    stdout_line(&decdn(home, "", &plain_get).await?)?;
    anyhow::ensure!(
        std::fs::read(&fetched).context("read the fetched blob")? == blob,
        "a plain get writes the sealed blob"
    );
    let before = billed_bytes(home, holder.operator_addr())?;
    plain_get.extend(["--unseal", &env_key]);
    stdout_line(&decdn(home, &master, &plain_get).await?)?;
    anyhow::ensure!(
        std::fs::read(&fetched).context("read the opened file")? == plain,
        "the sealed blob opens in place"
    );
    let after = billed_bytes(home, holder.operator_addr())?;
    anyhow::ensure!(
        before == after,
        "opening a fetched blob pays nothing: billed {before} bytes before it, {after} after"
    );

    // ---- A blob that is not sealed. ----
    let uri = format!("decdn:{}", Hash::new(unsealed).to_hex());
    let other = home.join("other.bin");
    let mut get: Vec<&str> = vec!["get", &uri, "-o", path(&other)?, "--unseal", &env_key];
    get.extend(&coords);
    let output = decdn(home, &master, &get).await?;
    let message = stderr(&output);
    anyhow::ensure!(
        !output.status.success(),
        "an unsealed blob must fail the run"
    );
    anyhow::ensure!(
        message.contains("drop --unseal"),
        "the error says the blob is not sealed; stderr:\n{message}"
    );
    anyhow::ensure!(
        !home.join("other.bin.decdn-sealed").exists(),
        "the blob is refused before its bytes are fetched"
    );

    drop(holder);
    Ok(())
}

/// Run `decdn` with `args`, and `key` in the environment variable [`KEY_VAR`].
async fn decdn(home: &Path, key: &str, args: &[&str]) -> anyhow::Result<Output> {
    tokio::process::Command::from(decdn_command(home, KEYSTORE_PASSWORD)?)
        .env(KEY_VAR, key)
        .args(args)
        .output()
        .await
        .context("spawn decdn")
}

/// The trimmed stdout of a run that succeeded.
fn stdout_line(output: &Output) -> anyhow::Result<String> {
    anyhow::ensure!(
        output.status.success(),
        "decdn failed; stderr:\n{}",
        stderr(output)
    );
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// The stderr of a run.
fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// `path` as text.
fn path(path: &Path) -> anyhow::Result<&str> {
    path.to_str().context("the path is not UTF-8")
}

/// Cumulative bytes the buyer has paid `provider` for, from the persisted pool's
/// `(signer, provider)` lane watermark. Reopened per call because the CLI
/// subprocess owns the store between calls.
fn billed_bytes(data_dir: &Path, provider: alloy::primitives::Address) -> anyhow::Result<U256> {
    let store = RedbBuyerPoolStore::open(data_dir).context("open the buyer pool store")?;
    let mut billed = U256::ZERO;
    for pool in store.load_all().context("load buyer pools")?.pools {
        for (lane, progress) in pool.lanes() {
            if lane.provider == provider {
                billed = billed.max(progress.last_bytes);
            }
        }
    }
    Ok(billed)
}

/// The flags of a `decdn get` that discovers its holder on `chain` and pays
/// from the buyer's keystore.
fn coordinates(chain: &ChainFixture, data_dir: &Path, keystore: &Path) -> Vec<String> {
    [
        (
            "--operator-registry-address",
            chain.addrs().operator_registry.to_string(),
        ),
        ("--governance-rpc-url", chain.rpc_url()),
        ("--governance-chain-id", chain.chain_id().to_string()),
        (
            "--pool",
            format!(
                "eip155:{}:{:#x}",
                chain.chain_id(),
                chain.addrs().payment_pool
            ),
        ),
        ("--pool-rpc-url", chain.rpc_url()),
        ("--data-dir", data_dir.display().to_string()),
        ("--keystore", keystore.display().to_string()),
        (
            "--working-deposit-micro-usdc",
            DEPOSIT_MICRO_USDC.to_string(),
        ),
    ]
    .into_iter()
    .flat_map(|(flag, value)| [flag.to_owned(), value])
    .collect()
}
