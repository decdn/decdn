//! A Python application that downloads through the generated `decdn-ffi`
//! bindings, with tokens from a real `decdn sponsor`: the whole of what an
//! application embeds, from the foreign language down to the chain. The
//! application is `ffi_python/smoke.py`, which says what each part proves.
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! cargo build -p decdn-ffi --features bindgen
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(ffi_python)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use alloy::sol_types::SolCall as _;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::ensure_decdn_cli_built;
use decdn_e2e::node::NodeFixture;
use decdn_e2e::pool_owner::PoolOwner;
use decdn_e2e::sponsor::TOKEN;
use decdn_incentive::payment_pool::PaymentPool;

const MIB: usize = 1024 * 1024;
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test(flavor = "multi_thread")]
async fn a_python_application_downloads_at_its_publishers_expense() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the Python bindings e2e exceeded the overall timeout")?
}

async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let dir = tempfile::tempdir()?;
    python_bindings(dir.path())?;

    let chain = ChainFixture::launch().await?;
    let (warm, small, large) = (blob(1, MIB), blob(2, MIB), blob(3, 32 * MIB));
    let unread = blob(4, MIB);
    let bundle = serde_json::json!({
        "version": 1,
        "entries": [
            {"path": "a/small.bin", "hash": blake3::hash(&small).to_hex().as_str()},
            {"path": "large.bin", "hash": blake3::hash(&large).to_hex().as_str()},
        ],
    })
    .to_string();
    let served = [&warm, &small, &large, &unread, bundle.as_bytes()];
    let (node, hashes) = NodeFixture::launch_with_blobs(&chain, "US", &served).await?;
    let [warm_hash, small_hash, large_hash, unread_hash, bundle_hash] = hashes.as_slice() else {
        anyhow::bail!("one hash per blob, not {hashes:?}")
    };
    let owner = PoolOwner::open(&chain, &node, warm_hash).await?;
    let sponsor = owner.sponsor(&chain).await?;

    let mut blobs = serde_json::Map::new();
    for (name, hash, bytes) in [
        ("small", small_hash, &small),
        ("large", large_hash, &large),
        ("unread", unread_hash, &unread),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes)?;
        let uri = format!("decdn:{}", hash.to_hex());
        blobs.insert(
            name.to_owned(),
            serde_json::json!({"uri": uri, "path": path}),
        );
    }
    let network = serde_json::json!({
        "governance_rpc_url": chain.rpc_url(),
        "governance_chain_id": chain.chain_id(),
        "operator_registry": chain.addrs().operator_registry.to_string(),
        "payment_rpc_url": chain.rpc_url(),
        "payment_chain_id": chain.chain_id(),
        "payment_pool": chain.addrs().payment_pool.to_string(),
    });
    let close_pool = PaymentPool::closePoolCall {
        poolId: owner.pool_id,
    };
    let settings = serde_json::json!({
        "scratch": dir.path(),
        "sponsor": {"url": sponsor.base(), "token": TOKEN},
        "network": network,
        "blobs": blobs,
        "bundle": {"uri": format!("decdn:{}/", bundle_hash.to_hex())},
        "close_pool": {
            "from": owner.address.to_string(),
            "to": chain.addrs().payment_pool.to_string(),
            "data": alloy::hex::encode_prefixed(close_pool.abi_encode()),
        },
    });

    // Its output is this test's, so a hang shows how far it got.
    let status = tokio::process::Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/ffi_python/smoke.py"))
        .arg(settings.to_string())
        .env("PYTHONPATH", dir.path())
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("HOME", dir.path())
        .kill_on_drop(true)
        .status()
        .await
        .context("run python3")?;
    anyhow::ensure!(status.success(), "smoke.py failed: {status}");
    Ok(())
}

/// `len` bytes that differ by `seed` and repeat nowhere a chunk could.
fn blob(seed: u64, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    blake3::Hasher::new()
        .update(&seed.to_le_bytes())
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

/// Generate the Python bindings of the built `decdn-ffi` into `dir`, with the
/// library beside them, where they load it from.
fn python_bindings(dir: &Path) -> anyhow::Result<()> {
    let library = format!("libdecdn_ffi{}", std::env::consts::DLL_SUFFIX);
    let (bindgen, built) = (built("uniffi-bindgen")?, built(&library)?);
    let output = std::process::Command::new(bindgen)
        .args(["generate", "--language", "python", "--no-format"])
        .arg("--out-dir")
        .arg(dir)
        .arg(&built)
        .output()
        .context("run uniffi-bindgen")?;
    anyhow::ensure!(
        output.status.success(),
        "uniffi-bindgen failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::os::unix::fs::symlink(&built, dir.join(library)).context("link the library")
}

/// `file` in the directory this test was built into.
fn built(file: &str) -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    // target/<profile>/deps/<test>
    let profile = exe.parent().and_then(Path::parent);
    let path = profile.context("the target profile dir")?.join(file);
    anyhow::ensure!(
        path.exists(),
        "{} not found; run `cargo build -p decdn-ffi --features bindgen` first",
        path.display()
    );
    Ok(path)
}
