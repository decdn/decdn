//! An application that downloads through a language's package of the app
//! bindings: the chain, the node, the content and the keys it gets, and what it
//! must have paid in the end. [`run`] drives one.
//!
//! The application is a program in its own language, beside the test that runs
//! it. It gets its settings as one JSON argument.

use std::path::Path;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::SolCall as _;
use anyhow::Context;
use decdn_client::funding::predicted_pool_id;
use decdn_incentive::payment_pool::PaymentPool;
use tokio::process::Command;

use crate::chain::ChainFixture;
use crate::node::NodeFixture;
use crate::pool_owner::{CAP_MICRO_USDC, PoolOwner};

const MIB: usize = 1024 * 1024;

/// The node charges 10 micro-USDC a MiB, so a capability with this cap runs out
/// about 3 MiB into the large blob.
const SHORT_CAP_MICRO_USDC: u64 = 30;
/// What the self-funded key holds, and what it deposits of it.
const OWN_MICRO_USDC: u64 = 5_000_000;
const OWN_DEPOSIT_MICRO_USDC: u64 = 2_000_000;

/// Run `application`, with its settings as the last argument, and `dir` as its
/// home and its place for files. Its keys `own` and `gasless` must each have
/// paid one deposit, and `closer` two: one into the pool `closer.first`, which
/// the application closes, and one into `closer.second`, which replaces it.
///
/// # Errors
///
/// The setup or the application fails, or a key paid another sum.
pub async fn run(mut application: Command, dir: &Path) -> anyhow::Result<()> {
    let chain = ChainFixture::launch().await?;
    let (warm, small, large) = (blob(1, MIB), blob(2, MIB), blob(3, 32 * MIB));
    let unread = blob(4, MIB);
    // `closer` pays for one before its pool is closed, and one after.
    let (before_close, after_close) = (blob(5, MIB), blob(6, MIB));
    let bundle_of = |small: &[u8]| {
        serde_json::json!({
            "version": 1,
            "entries": [
                {"path": "a/small.bin", "hash": format!("b3:{}", blake3::hash(small).to_hex())},
                {"path": "large.bin", "hash": format!("b3:{}", blake3::hash(&large).to_hex())},
            ],
        })
        .to_string()
    };
    let (bundle, next_bundle) = (bundle_of(&small), bundle_of(&warm));
    let sized_bundle = sized_bundle(&small);
    let served = [
        &warm,
        &small,
        &large,
        &unread,
        bundle.as_bytes(),
        next_bundle.as_bytes(),
        sized_bundle.as_bytes(),
        &before_close,
        &after_close,
    ];
    let (node, hashes) = NodeFixture::launch_with_blobs(&chain, "US", &served).await?;
    let [
        warm_hash,
        small_hash,
        large_hash,
        unread_hash,
        bundle_hash,
        next_bundle_hash,
        sized_bundle_hash,
        before_close_hash,
        after_close_hash,
    ] = hashes.as_slice()
    else {
        anyhow::bail!("one hash per blob, not {hashes:?}")
    };
    let owner = PoolOwner::open(&chain, &node, warm_hash).await?;

    let blobs = blob_settings(
        dir,
        [
            ("warm", warm_hash, &warm),
            ("small", small_hash, &small),
            ("large", large_hash, &large),
            ("unread", unread_hash, &unread),
            ("before_close", before_close_hash, &before_close),
            ("after_close", after_close_hash, &after_close),
        ],
    )?;

    let own = PrivateKeySigner::random();
    let gasless = PrivateKeySigner::random();
    let closer = PrivateKeySigner::random();
    let keys = keys(&chain, &owner, &own, &gasless, &closer).await?;

    let close_pool = PaymentPool::closePoolCall {
        poolId: owner.pool_id,
    };
    let settings = serde_json::json!({
        "scratch": dir,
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
        "sized_bundle": {"uri": format!("decdn:{}/", sized_bundle_hash.to_hex())},
        "closer": closer_settings(&chain, &closer),
        "close_pool": {
            "from": owner.address.to_string(),
            "to": chain.addrs().payment_pool.to_string(),
            "data": alloy::hex::encode_prefixed(close_pool.abi_encode()),
        },
    });

    // Its output is the test's, so a hang shows how far it got.
    let status = application
        .arg(settings.to_string())
        .env("HOME", dir)
        .kill_on_drop(true)
        .status()
        .await
        .with_context(|| format!("run {application:?}"))?;
    anyhow::ensure!(status.success(), "the application failed: {status}");
    for key in [own, gasless] {
        deposited(&chain, &key, 1).await?;
    }
    deposited(&chain, &closer, 2).await?;
    Ok(())
}

/// Each named blob as the application finds it: its URI, and a file of its
/// bytes in `dir` to check a download against.
fn blob_settings<const N: usize>(
    dir: &Path,
    named: [(&str, &decdn_cache::Hash, &Vec<u8>); N],
) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
    let mut blobs = serde_json::Map::new();
    for (name, hash, bytes) in named {
        let path = dir.join(name);
        std::fs::write(&path, bytes)?;
        let uri = format!("decdn:{}", hash.to_hex());
        blobs.insert(
            name.to_owned(),
            serde_json::json!({"uri": uri, "path": path}),
        );
    }
    Ok(blobs)
}

/// A bundle of `small` that declares a size it does not have: the download
/// succeeds, with a warning.
fn sized_bundle(small: &[u8]) -> String {
    serde_json::json!({
        "version": 1,
        "entries": [
            {"path": "small.bin", "hash": format!("b3:{}", blake3::hash(small).to_hex()), "size": 7},
        ],
    })
    .to_string()
}

/// The pools of `closer`, a new owner: `first` and `second` are the ids its
/// first two `openPool`s give, and `close` is the transaction that closes the
/// first.
fn closer_settings(chain: &ChainFixture, closer: &PrivateKeySigner) -> serde_json::Value {
    let [first, second] =
        [0u64, 1].map(|nonce| predicted_pool_id(closer.address(), U256::from(nonce)));
    let close_first = PaymentPool::closePoolCall { poolId: first };
    serde_json::json!({
        "first": first.to_string(),
        "second": second.to_string(),
        "close": {
            "from": closer.address().to_string(),
            "to": chain.addrs().payment_pool.to_string(),
            "data": alloy::hex::encode_prefixed(close_first.abi_encode()),
        },
    })
}

/// `key` paid `deposits` deposits out of its USDC, and no more.
async fn deposited(
    chain: &ChainFixture,
    key: &PrivateKeySigner,
    deposits: u64,
) -> anyhow::Result<()> {
    let left = chain.usdc_balance(key.address()).await?;
    let expected = U256::from(OWN_MICRO_USDC - deposits * OWN_DEPOSIT_MICRO_USDC);
    anyhow::ensure!(left == expected, "{} holds {left}", key.address());
    Ok(())
}

/// The application's keys, by name.
async fn keys(
    chain: &ChainFixture,
    owner: &PoolOwner,
    own: &PrivateKeySigner,
    gasless: &PrivateKeySigner,
    closer: &PrivateKeySigner,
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
    // Four that pay for themselves. Only `own` and `closer` can at first:
    // `gasless` has no ETH for it until the application gets it some, and
    // `broke` has nothing.
    for key in [own, closer] {
        chain.fund_eth(key.address(), 1).await?;
    }
    for key in [own, gasless, closer] {
        chain
            .mint_usdc(key.address(), U256::from(OWN_MICRO_USDC))
            .await?;
    }
    for (name, key) in [
        ("own", own),
        ("gasless", gasless),
        ("closer", closer),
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
