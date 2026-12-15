//! A Python application that downloads through the `decdn` wheel: the whole of
//! what an application embeds, from the package down to the chain. The
//! application is `ffi_python/smoke.py`, which says what each part proves.
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! uvx maturin@1.16.0 build -m crates/ffi/Cargo.toml --profile dev
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(ffi_python)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::SolCall as _;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{ensure_decdn_cli_built, profile_dir};
use decdn_e2e::node::NodeFixture;
use decdn_e2e::pool_owner::{CAP_MICRO_USDC, PoolOwner};
use decdn_incentive::payment_pool::PaymentPool;

const MIB: usize = 1024 * 1024;
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

/// The node charges 10 micro-USDC a MiB, so a capability with this cap runs out
/// about 3 MiB into the large blob.
const SHORT_CAP_MICRO_USDC: u64 = 30;
/// What the self-funded key holds, and what it deposits of it.
const OWN_MICRO_USDC: u64 = 5_000_000;
const OWN_DEPOSIT_MICRO_USDC: u64 = 2_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn a_python_application_downloads_and_pays() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the Python bindings e2e exceeded the overall timeout")?
}

async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let dir = tempfile::tempdir()?;
    install_wheel(dir.path())?;

    let chain = ChainFixture::launch().await?;
    let (warm, small, large) = (blob(1, MIB), blob(2, MIB), blob(3, 32 * MIB));
    let unread = blob(4, MIB);
    let bundle_of = |small: &[u8]| {
        serde_json::json!({
            "version": 1,
            "entries": [
                {"path": "a/small.bin", "hash": blake3::hash(small).to_hex().as_str()},
                {"path": "large.bin", "hash": blake3::hash(&large).to_hex().as_str()},
            ],
        })
        .to_string()
    };
    let (bundle, next_bundle) = (bundle_of(&small), bundle_of(&warm));
    let served = [
        &warm,
        &small,
        &large,
        &unread,
        bundle.as_bytes(),
        next_bundle.as_bytes(),
    ];
    let (node, hashes) = NodeFixture::launch_with_blobs(&chain, "US", &served).await?;
    let [
        warm_hash,
        small_hash,
        large_hash,
        unread_hash,
        bundle_hash,
        next_bundle_hash,
    ] = hashes.as_slice()
    else {
        anyhow::bail!("one hash per blob, not {hashes:?}")
    };
    let owner = PoolOwner::open(&chain, &node, warm_hash).await?;

    let mut blobs = serde_json::Map::new();
    for (name, hash, bytes) in [
        ("warm", warm_hash, &warm),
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

    let own = PrivateKeySigner::random();
    let gasless = PrivateKeySigner::random();
    let keys = keys(&chain, &owner, &own, &gasless).await?;

    let close_pool = PaymentPool::closePoolCall {
        poolId: owner.pool_id,
    };
    let settings = serde_json::json!({
        "scratch": dir.path(),
        "network": {
            "governance_rpc_url": chain.rpc_url(),
            "governance_chain_id": chain.chain_id(),
            "operator_registry": chain.addrs().operator_registry.to_string(),
            "payment_rpc_url": chain.rpc_url(),
            "payment_chain_id": chain.chain_id(),
            "payment_pool": chain.addrs().payment_pool.to_string(),
            "deposit": OWN_DEPOSIT_MICRO_USDC,
        },
        "keys": keys,
        "blobs": blobs,
        "bundle": {"uri": format!("decdn:{}/", bundle_hash.to_hex())},
        "next_bundle": {"uri": format!("decdn:{}/", next_bundle_hash.to_hex())},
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
    for key in [own, gasless] {
        deposited_once(&chain, &key).await?;
    }
    Ok(())
}

/// `key` paid one deposit out of its USDC, and no second one.
async fn deposited_once(chain: &ChainFixture, key: &PrivateKeySigner) -> anyhow::Result<()> {
    let left = chain.usdc_balance(key.address()).await?;
    let expected = U256::from(OWN_MICRO_USDC - OWN_DEPOSIT_MICRO_USDC);
    anyhow::ensure!(left == expected, "{} holds {left}", key.address());
    Ok(())
}

/// The application's keys, by name.
async fn keys(
    chain: &ChainFixture,
    owner: &PoolOwner,
    own: &PrivateKeySigner,
    gasless: &PrivateKeySigner,
) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
    // Each key with the capabilities its publisher issues it: one that runs out
    // early, and one that does not.
    let mut keys = serde_json::Map::new();
    for name in [
        "main", "raised", "replaced", "waiting", "reader", "streamed", "seeker", "late",
    ] {
        let key = PrivateKeySigner::random();
        let signer = key.address().to_string();
        let short = owner.assign(chain, &signer, SHORT_CAP_MICRO_USDC).await?;
        let ample = owner.assign(chain, &signer, CAP_MICRO_USDC).await?;
        keys.insert(
            name.to_owned(),
            serde_json::json!({
                "key": key.to_bytes(),
                "address": signer,
                "short": short,
                "ample": ample,
            }),
        );
    }
    // Three that pay for themselves. Only `own` can at first: `gasless` has no
    // ETH for it until the application gets it some, and `broke` has nothing.
    chain.fund_eth(own.address(), 1).await?;
    for key in [own, gasless] {
        chain
            .mint_usdc(key.address(), U256::from(OWN_MICRO_USDC))
            .await?;
    }
    for (name, key) in [
        ("own", own),
        ("gasless", gasless),
        ("broke", &PrivateKeySigner::random()),
    ] {
        keys.insert(
            name.to_owned(),
            serde_json::json!({"key": key.to_bytes(), "address": key.address().to_string()}),
        );
    }
    Ok(keys)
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

/// Unpack the built `decdn` wheel into `dir`, where Python imports it from.
fn install_wheel(dir: &Path) -> anyhow::Result<()> {
    let wheel = built_wheel()?;
    let output = std::process::Command::new("python3")
        .args(["-m", "zipfile", "-e"])
        .arg(&wheel)
        .arg(dir)
        .output()
        .context("run python3")?;
    anyhow::ensure!(
        output.status.success(),
        "{} does not unpack: {}",
        wheel.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// The `decdn` wheel that was built last.
fn built_wheel() -> anyhow::Result<PathBuf> {
    let profile = profile_dir()?;
    let wheels = profile
        .parent()
        .context("no target directory")?
        .join("wheels");
    let mut newest = None;
    for entry in std::fs::read_dir(&wheels).into_iter().flatten() {
        let entry = entry?;
        let path = entry.path();
        let ours = entry.file_name().to_string_lossy().starts_with("decdn-");
        if ours && path.extension().is_some_and(|of| of == "whl") {
            newest = newest.max(Some((entry.metadata()?.modified()?, path)));
        }
    }
    let (_, wheel) = newest.with_context(|| {
        format!(
            "no decdn wheel in {}; run `uvx maturin@1.16.0 build -m crates/ffi/Cargo.toml --profile dev` first",
            wheels.display()
        )
    })?;
    Ok(wheel)
}
