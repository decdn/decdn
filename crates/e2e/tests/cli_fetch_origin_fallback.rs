//! Live anvil-backed e2e: `decdn get` asks a namespace's origins once no
//! participating node serves the blob (ADR 012 § Origin fallback).
//!
//! One operator participates, and holds other content only. The blob's origin
//! is registered and seated, with no deposit, so no node or client list names
//! it. The journey drives the real `decdn` binary, each leg from its own data
//! dir:
//!
//! 1. **The node declines.** It serves its own backend and relays nothing, so
//!    it declines the blob. The client gets it from the origin, and pays the
//!    origin alone.
//! 2. **The origin declines too.** For a hash nobody holds, the command fails,
//!    and its error says the origins were asked.
//! 3. **The node is down.** Nobody answers, and the client gets the blob from
//!    the origin.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`
//! and the `decdn-node` and `decdn` binaries built:
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(cli_fetch_origin_fallback)'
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

use std::path::PathBuf;
use std::time::Duration;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_cache::Hash;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{
    check_pull_record, decdn_command, ensure_decdn_cli_built, whole_blob_wire_bytes,
};
use decdn_e2e::node::NodeFixture;
use decdn_incentive::eth_identity;

const DEPOSIT_MICRO_USDC: u64 = 10_000_000; // 10 USDC (ADR 003 recommended minimum)
const KEYSTORE_PASSWORD: &str = "origin-fallback-e2e-password";
/// How long a `decdn get` that succeeds may go without a byte: two discovery
/// rounds of 5 s opens and the origin round, with room for a loaded machine.
const GIVE_UP_AFTER_SECS: u64 = 90;
/// How long the `decdn get` nobody can serve runs. A node that declines a
/// discovery open is no holder, so the command looks until it gives up.
const NOBODY_GIVE_UP_AFTER_SECS: u64 = 25;
/// The node's count of opens it declined because the content is not its own.
const DECLINES: &str = "decdn_serve_stream_rejected_foreign_declined_total";
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test(flavor = "multi_thread")]
async fn a_client_gets_a_blob_from_an_origin_when_no_node_serves_it() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the origin fallback journey exceeded the overall timeout")??;
    Ok(())
}

async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // The origin's backend serves namespace 1, so its publisher takes the
    // first namespace.
    let publisher = PrivateKeySigner::random();
    chain.vet_publisher(publisher.address()).await?;
    let namespace = chain.create_namespace(&publisher).await?;
    anyhow::ensure!(namespace == U256::from(1), "first namespace: {namespace}");

    let blob = vec![0x6Bu8; 300 * 1024];
    let (origin, hash) = NodeFixture::launch_bare(&chain, "DE", &blob).await?;
    let origin_secret =
        decdn_common::identity::load(origin.data_dir()).context("origin node key")?;
    let origin_addr = format!("/ip4/127.0.0.1/udp/{}/quic-v1", origin.bind_port());
    chain
        .register_node_raw(origin.operator(), &origin_secret, "DE", &origin_addr)
        .await?;
    chain
        .add_origin(&publisher, namespace, origin.operator_addr())
        .await?;

    let (node, _) = NodeFixture::launch(&chain, "US", b"what the node holds").await?;
    assert_eq!(
        chain.listed_operators().await?,
        vec![node.operator_addr()],
        "the registry lists the node, not the origin"
    );
    assert!(!chain.is_active(origin.operator_addr()).await?);

    // The origin reads its seat at boot.
    decdn_e2e::time::mine_past_snapshot_margin(chain.admin()).await?;
    origin.restart().await.context("restart the origin")?;

    // ---- 1. The node is up, and declines.
    let refusals = node.scrape_metric(DECLINES).await?;
    let buyer = Buyer::new(&chain).await?;
    buyer.fetch(&chain, hash, &blob, &origin).await?;
    anyhow::ensure!(
        node.scrape_metric(DECLINES).await? > refusals,
        "the node was asked first, and declined"
    );

    // ---- 2. Nobody holds this hash.
    let absent = Hash::new(b"nobody holds this");
    let output = Buyer::new(&chain)
        .await?
        .get(&chain, absent, NOBODY_GIVE_UP_AFTER_SECS)
        .await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    anyhow::ensure!(!output.status.success(), "nobody holds {absent}: {stderr}");
    anyhow::ensure!(
        stderr.contains("1 origin(s) of namespace 1 were asked too"),
        "the error names the origins:\n{stderr}"
    );

    // ---- 3. The node is down.
    node.stop().context("stop the only participating node")?;
    let buyer = Buyer::new(&chain).await?;
    buyer.fetch(&chain, hash, &blob, &origin).await
}

/// A funded buyer with its own data dir, whose config file names the
/// `OriginAssignment`.
struct Buyer {
    dir: tempfile::TempDir,
    keystore: PathBuf,
    config: PathBuf,
}

impl Buyer {
    async fn new(chain: &ChainFixture) -> anyhow::Result<Self> {
        let dir = tempfile::tempdir().context("client tempdir")?;
        // The buyer store the CLI opens enforces the mode.
        #[cfg(unix)]
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .context("chmod client dir 0o700")?;
        eth_identity::generate_and_persist(dir.path(), KEYSTORE_PASSWORD, false)
            .context("generate buyer keystore")?;
        let keystore = eth_identity::keystore_path(dir.path());
        let owner = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)
            .context("load buyer")?
            .address();
        chain.fund_eth(owner, 100).await?;
        chain
            .mint_usdc(owner, U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64))
            .await
            .context("mint buyer USDC")?;
        let config = dir.path().join("client.toml");
        std::fs::write(
            &config,
            format!(
                "[blockchain]\norigin_assignment_address = \"{}\"\n",
                chain.addrs().origin_assignment
            ),
        )
        .context("write the client config")?;
        Ok(Self {
            dir,
            keystore,
            config,
        })
    }

    fn output_path(&self) -> PathBuf {
        self.dir.path().join("blob.bin")
    }

    /// Run `decdn get` for `hash` in namespace 1, with no node named.
    async fn get(
        &self,
        chain: &ChainFixture,
        hash: Hash,
        give_up_after_secs: u64,
    ) -> anyhow::Result<std::process::Output> {
        let addrs = chain.addrs();
        let mut cmd =
            tokio::process::Command::from(decdn_command(self.dir.path(), KEYSTORE_PASSWORD)?);
        cmd.arg("get")
            .arg(format!("decdn:{}?ns=1", hash.to_hex()))
            .arg("-o")
            .arg(self.output_path())
            .arg("--config")
            .arg(&self.config)
            .arg("--operator-registry-address")
            .arg(addrs.operator_registry.to_string())
            .arg("--governance-rpc-url")
            .arg(chain.rpc_url())
            .arg("--governance-chain-id")
            .arg(chain.chain_id().to_string())
            .arg("--pool")
            .arg(format!(
                "eip155:{}:{:#x}",
                chain.chain_id(),
                addrs.payment_pool
            ))
            .arg("--pool-rpc-url")
            .arg(chain.rpc_url())
            .arg("--data-dir")
            .arg(self.dir.path())
            .arg("--keystore")
            .arg(&self.keystore)
            .arg("--working-deposit-micro-usdc")
            .arg(DEPOSIT_MICRO_USDC.to_string())
            .arg("--give-up-after-secs")
            .arg(give_up_after_secs.to_string())
            .kill_on_drop(true);
        cmd.output().await.context("spawn decdn get")
    }

    /// Fetch `hash`, and check that `origin` alone served and was paid for the
    /// whole `blob`.
    async fn fetch(
        &self,
        chain: &ChainFixture,
        hash: Hash,
        blob: &[u8],
        origin: &NodeFixture,
    ) -> anyhow::Result<()> {
        let output = self.get(chain, hash, GIVE_UP_AFTER_SECS).await?;
        anyhow::ensure!(
            output.status.success(),
            "decdn get did not reach the origin; stderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let got = std::fs::read(self.output_path()).context("read fetch output")?;
        anyhow::ensure!(got == blob, "{} bytes, not the blob", got.len());
        let len = u64::try_from(blob.len())?;
        check_pull_record(
            self.dir.path(),
            "blob",
            &self.output_path(),
            len,
            U256::from(whole_blob_wire_bytes(len)?),
            origin.operator_addr(),
        )
    }
}
