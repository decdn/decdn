//! Cross-layer proof of the capability-DELEGATION settlement path
//! (publisher-pays, ADR 003 §Capability delegation), driven entirely through the
//! shipped `decdn` binary:
//!
//!   1. an OWNER opens and funds a `PaymentPool` (`decdn pool open`),
//!   2. the OWNER delegates a bounded, time-boxed spend on it to a SEPARATE
//!      signer key via an owner-signed EIP-712 capability (`decdn pool assign`,
//!      whose `dcap1:` token is captured), and
//!   3. the DELEGATE — a distinct keystore that owns no pool and never opens or
//!      tops one up — fetches a blob with that capability (`decdn get
//!      --capability`), paying voucher-only from the owner's deposit.
//!
//! It is the delegated twin of `anvil_pool_redeem` (the self-owned journey where
//! `signer == owner` and the self-capability's cap is `U256::MAX`). The point of
//! the test is the delegation-SPECIFIC on-chain surface that self-owned redeem
//! cannot reach: on its first redemption the node registers the DELEGATE signer
//! from the owner's capability, so `getAuthorization(pool, delegate).cap` fixes at
//! the assigned FINITE cap (never `U256::MAX`) and `.expiry` at the assigned
//! expiry; the delegate's `(pool, delegate, operator)` lane watermark advances and
//! a `PoolRedeemed` event names the delegate; and the OWNER address is never a
//! signer on that pool — owner ≠ signer delegation, on-chain. Off-chain, the
//! delegate's own `buyer-pools.redb` records that lane at or above what the
//! node redeemed, so a later fetch resumes it.
//!
//! The issuer journey has the owner name an ISSUER (`decdn pool set-issuer`), and
//! the issuer sign the capability in the owner's place: the node takes it on its
//! own `getIssuers` read, and its redemption registers the delegate.
//!
//! CLI-driven rather than a programmatic `ClientFixture` journey because the
//! fixture's client is hardwired to `signer == owner` (it self-issues the
//! `U256::MAX` capability), so it cannot express a distinct delegate; and because
//! the `pool assign` / `get --capability` surface is exactly what
//! the delegation flow ships as, so driving the real subprocesses validates the
//! token round-trip end to end (owner signs → `dcap1:` token → delegate adopts).
//!
//! Gated behind the `anvil-e2e` feature (off by default). Requires `anvil` +
//! `forge` on `PATH` and a built `decdn` binary:
//!
//! ```bash
//! cargo build -p decdn-cli
//! cargo nextest run -p decdn-e2e --features anvil-e2e cli_fetch_delegated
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

use std::str::FromStr;
use std::time::Duration;

use alloy::primitives::{Address, B256, Signature, U256};
use alloy::providers::Provider;
use alloy::rpc::types::eth::Filter;
use alloy::sol_types::SolEvent;
use anyhow::Context;
use decdn_cache::Hash;
use decdn_common::admin::AdminRpcClient;
use decdn_e2e::assert as e2e_assert;
use decdn_e2e::bindings::PaymentPool;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::node::{NodeFixture, REDEEM_THRESHOLD_MICRO_USDC};
use decdn_e2e::poll;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
use decdn_incentive::eth_identity;
use decdn_incentive::payment_pool::{pack_terms, unpack_settled_lane};
use decdn_incentive::{CapabilityGrant, Deployment, Voucher, voucher_domain};

const MIB: usize = 1024 * 1024;
/// Owner pool deposit: 10 USDC (ADR 003 recommended minimum).
const DEPOSIT_MICRO_USDC: u64 = 10_000_000;
/// The delegate's FINITE cumulative spend ceiling — 5 USDC. Deliberately not the
/// deposit and emphatically not `U256::MAX`: the on-chain registered cap must
/// read back as exactly this, proving the delegated capability (not a self-cap)
/// drove the registration. It dwarfs the ~20 `µUSDC` one 2 MiB delivery costs, so
/// it never binds during the fetch.
const DELEGATE_CAP_MICRO_USDC: u64 = 5_000_000;
/// Capability lifetime handed to `pool assign` (`--expiry-secs`). The exact
/// absolute expiry is read back off the decoded token, not recomputed here.
const EXPIRY_SECS: u64 = 3_600;
/// Shared password for every throwaway keystore (owner, issuer, delegate). The
/// password is per-invocation env, so one constant serves every role.
const KEYSTORE_PASSWORD: &str = "delegated-e2e-password";
/// Standard journey tier (see [`decdn_e2e::timeout`] for the tier rule).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test(flavor = "multi_thread")]
async fn delegated_capability_fetch_registers_the_delegate_signer_and_redeems() -> anyhow::Result<()>
{
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("delegated-capability fetch e2e exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey: each step depends on the previous step's pool / \
              capability / redemption state, so decomposing it would thread state through helpers \
              without reducing the journey's length or making it easier to follow"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    // Fail fast (before anvil starts) if `cargo build -p decdn-cli` hasn't run.
    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // A 2 MiB blob: at the node's 10 µUSDC/MiB rate one delivery accrues ~20 µUSDC,
    // clearing the daemon's 10 µUSDC redeem threshold so a single fetch triggers an
    // on-chain redemption — the registration event this test asserts on.
    let blob = vec![0xD3u8; 2 * MIB];
    let blob_hash = Hash::new(&blob);
    let (node, hash) = NodeFixture::launch(&chain, "US", &blob).await?;
    anyhow::ensure!(
        hash == blob_hash,
        "seeded blob hash mismatch: {hash} vs {blob_hash}"
    );
    let operator = node.operator_addr();
    let payment_pool = chain.addrs().payment_pool;

    // ---- OWNER: a funded keystore that opens and funds the pool ----
    let owner_dir = tempfile::tempdir().context("owner tempdir")?;
    #[cfg(unix)]
    std::fs::set_permissions(
        owner_dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod owner dir 0o700")?;
    eth_identity::generate_and_persist(owner_dir.path(), KEYSTORE_PASSWORD, false)
        .context("generate owner keystore")?;
    let owner_keystore = eth_identity::keystore_path(owner_dir.path());
    let owner = eth_identity::load_signer(&owner_keystore, KEYSTORE_PASSWORD)
        .context("load owner signer")?;
    let owner_addr = owner.address();
    chain.fund_eth(owner_addr, 100).await?;
    chain
        .mint_usdc(
            owner_addr,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .await
        .context("mint owner USDC")?;

    // ---- DELEGATE: a DISTINCT keystore that owns no pool ----
    //
    // Deliberately UNFUNDED (no ETH, no USDC): the delegated fetch signs vouchers
    // and its client binding off-chain and issues no transaction of its own, so a
    // delegate that cannot pay gas is exactly the publisher-pays posture. If any
    // step tried to `openPool`/`topUp` as the delegate, it would fail here for lack
    // of gas — a second, structural guard that the delegate never funds anything.
    let delegate_dir = tempfile::tempdir().context("delegate tempdir")?;
    #[cfg(unix)]
    std::fs::set_permissions(
        delegate_dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod delegate dir 0o700")?;
    eth_identity::generate_and_persist(delegate_dir.path(), KEYSTORE_PASSWORD, false)
        .context("generate delegate keystore")?;
    let delegate_keystore = eth_identity::keystore_path(delegate_dir.path());
    let delegate = eth_identity::load_signer(&delegate_keystore, KEYSTORE_PASSWORD)
        .context("load delegate signer")?;
    let delegate_addr = delegate.address();
    anyhow::ensure!(
        delegate_addr != owner_addr,
        "the delegate must be a distinct key from the owner"
    );

    // ---- OWNER opens the pool (`decdn pool open`) → capture the poolId ----
    let open_out = run_cli_capture(
        owner_dir.path(),
        &pool_open_argv(
            &chain,
            DEPOSIT_MICRO_USDC,
            &owner_keystore,
            owner_dir.path(),
        ),
        "decdn pool open",
    )
    .await?;
    let pool_id = parse_pool_id(&open_out).context("parse poolId from `pool open` output")?;

    // ---- OWNER delegates a bounded spend (`decdn pool assign`) → capture token ----
    let assign_out = run_cli_capture(
        owner_dir.path(),
        &pool_assign_argv(
            &chain,
            pool_id,
            delegate_addr,
            DELEGATE_CAP_MICRO_USDC,
            EXPIRY_SECS,
            &owner_keystore,
            owner_dir.path(),
        ),
        "decdn pool assign",
    )
    .await?;
    let token = extract_dcap1_token(&assign_out)
        .context("extract the dcap1: token from `pool assign` output")?;

    // Decode the token in-test: it is the source of truth for what the owner
    // signed, so the on-chain registration is asserted against the token's own
    // fields rather than against constants the CLI might have transformed. This
    // also re-checks the `dcap1:` codec round-trip the delegate relies on.
    let grant = CapabilityGrant::from_token(&token).context("decode captured dcap1 token")?;
    anyhow::ensure!(
        grant.pool_id == pool_id,
        "token pool {} does not match the opened pool {pool_id}",
        grant.pool_id
    );
    anyhow::ensure!(
        grant.signer == delegate_addr,
        "token authorizes {} but the delegate key is {delegate_addr}",
        grant.signer
    );
    anyhow::ensure!(
        grant.spending_cap == DELEGATE_CAP_MICRO_USDC,
        "token cap {} does not match the assigned finite cap {DELEGATE_CAP_MICRO_USDC}",
        grant.spending_cap
    );
    // This token is owner-signed, so its signature must recover to the pool owner.
    // The node checks the recovered key against the pool's on-chain owner and
    // issuers when the capability is presented.
    let voucher_dom = voucher_domain(chain.chain_id(), payment_pool);
    anyhow::ensure!(
        grant.owner(&voucher_dom).context("recover token owner")? == owner_addr,
        "token owner does not recover to the pool owner {owner_addr}"
    );

    // ---- DELEGATE fetches with the capability (`decdn get --capability`) ----
    //
    // Pin the log scan's lower bound BEFORE the fetch. The redemption this journey
    // asserts on lands in some block after this one, and an `eth_getLogs` filter
    // that names no `fromBlock` is not a full-history scan: alloy omits the field
    // when it is `None` and anvil then reads the range as `latest..latest` — the
    // head block alone. Anchoring here keeps the scan bounded to this fetch while
    // still covering every block the redemption can land in.
    let fetch_from_block = chain
        .admin()
        .get_block_number()
        .await
        .context("read the pre-fetch block number")?;
    let out = delegate_dir.path().join("blob.bin");
    let fetch_args = delegate_fetch_argv(
        &chain,
        &node,
        &blob_hash,
        &token,
        delegate_dir.path(),
        &delegate_keystore,
        &out,
    );
    run_fetch_until_ready(delegate_dir.path(), &fetch_args).await?;

    let got = std::fs::read(&out).context("read delegated fetch output")?;
    anyhow::ensure!(
        got == blob,
        "delegated fetch produced {} bytes, expected {}",
        got.len(),
        blob.len()
    );

    // ---- Delegation-specific on-chain assertions ----
    //
    // First redemption registers the DELEGATE signer: `getAuthorization.cap` flips
    // from the unregistered zero sentinel to the granted FINITE cap.
    let auth = poll(Duration::from_secs(90), || async {
        let auth =
            e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, delegate_addr)
                .await?;
        Ok((auth.cap > 0).then_some(auth))
    })
    .await?
    .context("delegate signer was never registered on-chain (getAuthorization.cap stayed zero)")?;
    anyhow::ensure!(
        auth.cap == grant.spending_cap,
        "registered cap {} must equal the delegated capability's FINITE cap {}",
        auth.cap,
        grant.spending_cap
    );
    anyhow::ensure!(
        auth.cap != u64::MAX,
        "the registered cap must be the finite delegated cap, not the self-owned u64::MAX sentinel"
    );
    anyhow::ensure!(
        auth.expiry == grant.expiry,
        "registered expiry {} must equal the capability's expiry {}",
        auth.expiry,
        grant.expiry
    );
    anyhow::ensure!(
        auth.spent > 0 && auth.spent <= auth.cap,
        "the delegate's spent-so-far ({}) must be positive and within the cap ({})",
        auth.spent,
        auth.cap
    );

    // The delegate's own lane watermark advanced — the on-chain paid cumulative a
    // `PoolRedeemed` wrote for `(pool, delegate, operator)`.
    let lane = e2e_assert::read_watermark(
        chain.admin(),
        payment_pool,
        pool_id,
        delegate_addr,
        operator,
    )
    .await?;
    anyhow::ensure!(
        lane > 0,
        "the delegate's lane must have advanced (paid={lane})"
    );

    // The delegate recorded the lane in its own store, so a later fetch resumes
    // it: the delegate lane for `(pool, delegate, operator)` on this deployment
    // covers at least what the node redeemed.
    let recorded = {
        let store = RedbBuyerPoolStore::open(delegate_dir.path())
            .context("open the delegate's buyer store")?;
        store
            .delegate_lanes(
                Deployment {
                    chain_id: chain.chain_id(),
                    payment_pool,
                },
                pool_id,
                delegate_addr,
            )
            .context("read the delegate's lanes")?
    };
    let [(provider, progress)] = recorded.as_slice() else {
        anyhow::bail!("the delegate must record exactly one lane, got {recorded:?}");
    };
    anyhow::ensure!(
        *provider == operator,
        "the delegate lane names provider {provider}, expected the operator {operator}"
    );
    anyhow::ensure!(
        progress.last_amount >= U256::from(lane) && !progress.last_bytes.is_zero(),
        "the delegate recorded {progress:?}, below the redeemed lane (paid={lane})"
    );

    // A `PoolRedeemed` event names the DELEGATE as the signer (not the owner).
    // Polled rather than read once: the reads above prove the redemption's STATE
    // landed, which does not by itself make its log queryable, so a one-shot miss
    // here is ambiguous between "no such event" and "not indexed yet".
    let names_delegate = poll(Duration::from_secs(30), || async {
        let filter = Filter::new()
            .address(payment_pool)
            .event_signature(PaymentPool::PoolRedeemed::SIGNATURE_HASH)
            .from_block(fetch_from_block);
        let logs = chain
            .admin()
            .get_logs(&filter)
            .await
            .context("get PoolRedeemed logs")?;
        Ok(logs
            .iter()
            .any(|log| {
                PaymentPool::PoolRedeemed::decode_log_data(&log.inner.data).is_ok_and(|e| {
                    e.poolId == pool_id
                        && e.provider == operator
                        && e.lanes
                            .iter()
                            .any(|&lane| unpack_settled_lane(lane).0 == delegate_addr)
                })
            })
            .then_some(()))
    })
    .await?;
    anyhow::ensure!(
        names_delegate.is_some(),
        "no PoolRedeemed event named the delegate signer {delegate_addr} on pool {pool_id} \
         from block {fetch_from_block}"
    );

    // Owner ≠ signer, on-chain: the OWNER is never a signer on this pool. It funded
    // the deposit but signed no voucher, so it registered no authorization and holds
    // no lane — the whole point of delegation.
    let owner_auth =
        e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, owner_addr).await?;
    anyhow::ensure!(
        owner_auth.cap == 0 && owner_auth.spent == 0,
        "the owner must never be registered as a signer (cap={}, spent={})",
        owner_auth.cap,
        owner_auth.spent
    );
    let owner_lane =
        e2e_assert::read_watermark(chain.admin(), payment_pool, pool_id, owner_addr, operator)
            .await?;
    anyhow::ensure!(
        owner_lane == 0,
        "the owner must hold no voucher lane on its own pool (paid={owner_lane})"
    );

    // The delegate could not (and did not) top up: the deposit is exactly what the
    // owner escrowed at open. A delegate top-up is owner-only on-chain and the
    // delegated fetch path disables it, so the deposit never moved.
    let pool = e2e_assert::read_pool(chain.admin(), payment_pool, pool_id).await?;
    anyhow::ensure!(
        pool.owner == owner_addr,
        "on-chain pool owner {} must be the owner keystore {owner_addr}",
        pool.owner
    );
    anyhow::ensure!(
        pool.deposit == DEPOSIT_MICRO_USDC,
        "the deposit must be unchanged at {DEPOSIT_MICRO_USDC} µUSDC (a delegate cannot top up), \
         got {}",
        pool.deposit
    );

    // `NodeFixture` tears the daemon down on drop; there is nothing to await.
    drop(node);
    Ok(())
}

/// Parse the `{"poolId": "0x…"}` document `decdn pool open` prints to stdout.
fn parse_pool_id(stdout: &str) -> anyhow::Result<B256> {
    let parsed: serde_json::Value = serde_json::from_str(stdout.trim())
        .with_context(|| format!("pool open output was not the expected JSON: {stdout:?}"))?;
    let raw = parsed
        .get("poolId")
        .and_then(serde_json::Value::as_str)
        .with_context(|| format!("pool open output had no string `poolId`: {stdout:?}"))?;
    B256::from_str(raw).with_context(|| format!("poolId {raw:?} is not a 32-byte hash"))
}

/// Pull the single `dcap1:` token line out of `decdn pool assign`'s human-readable
/// output (it is printed on its own line after a `Token …:` header).
fn extract_dcap1_token(stdout: &str) -> anyhow::Result<String> {
    stdout
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("dcap1:"))
        .map(str::to_string)
        .ok_or_else(|| {
            anyhow::anyhow!("no `dcap1:` token line in `pool assign` output: {stdout:?}")
        })
}

/// Run a `decdn` subcommand to completion, requiring success, and return its
/// captured stdout. For the deterministic (non-node-racing) `pool` subcommands.
async fn run_cli_capture(
    home: &std::path::Path,
    args: &[String],
    what: &str,
) -> anyhow::Result<String> {
    let output = tokio::process::Command::from(decdn_command(home, KEYSTORE_PASSWORD)?)
        .args(args)
        .output()
        .await
        .with_context(|| format!("spawn {what}"))?;
    anyhow::ensure!(
        output.status.success(),
        "{what} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).with_context(|| format!("{what} stdout was not UTF-8"))
}

/// Run `decdn get`, retrying until the node's chain watcher has observed the
/// owner's freshly-opened pool (`decdn get` has no internal retry for that
/// race). The only expected transient here is the readiness `NotFound`; the
/// delegated cap is far larger than one delivery costs, so a `SpendingCapExhausted` cannot
/// arise to be masked by the retry.
async fn run_fetch_until_ready(home: &std::path::Path, args: &[String]) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let output = tokio::process::Command::from(decdn_command(home, KEYSTORE_PASSWORD)?)
            .arg("get")
            .args(args)
            .output()
            .await
            .context("spawn decdn get")?;
        if output.status.success() {
            return Ok(());
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "delegated decdn get never succeeded; last stderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        tracing::debug!(
            "delegated fetch not ready; retrying after watcher catch-up:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        tokio::time::sleep(Duration::from_millis(750)).await;
    }
}

/// `decdn pool open --deposit-micro-usdc …` argv (chain coordinates as flags so no
/// config file is needed).
fn pool_open_argv(
    chain: &ChainFixture,
    deposit_micro_usdc: u64,
    keystore: &std::path::Path,
    data_dir: &std::path::Path,
) -> Vec<String> {
    vec![
        "pool".into(),
        "open".into(),
        "--deposit-micro-usdc".into(),
        deposit_micro_usdc.to_string(),
        "--pool".into(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".into(),
        chain.rpc_url(),
        "--keystore".into(),
        keystore.display().to_string(),
        "--data-dir".into(),
        data_dir.display().to_string(),
    ]
}

/// `decdn pool set-issuer …` argv: name `issuer` as a key that may sign
/// capabilities on the pool, sent by the owner keystore.
fn pool_set_issuer_argv(
    chain: &ChainFixture,
    pool_id: B256,
    issuer: Address,
    keystore: &std::path::Path,
    data_dir: &std::path::Path,
) -> Vec<String> {
    vec![
        "pool".into(),
        "set-issuer".into(),
        "--pool-id".into(),
        format!("{pool_id:#x}"),
        "--issuer".into(),
        format!("{issuer}"),
        "--pool".into(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".into(),
        chain.rpc_url(),
        "--keystore".into(),
        keystore.display().to_string(),
        "--data-dir".into(),
        data_dir.display().to_string(),
    ]
}

/// `decdn pool assign …` argv: delegate a FINITE `--cap-micro-usdc` spend to
/// `signer`, expiring `--expiry-secs` from now, signed with `keystore` (the
/// owner's or an issuer's).
fn pool_assign_argv(
    chain: &ChainFixture,
    pool_id: B256,
    signer: Address,
    cap_micro_usdc: u64,
    expiry_secs: u64,
    keystore: &std::path::Path,
    data_dir: &std::path::Path,
) -> Vec<String> {
    vec![
        "pool".into(),
        "assign".into(),
        "--pool-id".into(),
        format!("{pool_id:#x}"),
        "--signer".into(),
        format!("{signer}"),
        "--cap-micro-usdc".into(),
        cap_micro_usdc.to_string(),
        "--expiry-secs".into(),
        expiry_secs.to_string(),
        "--pool".into(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".into(),
        chain.rpc_url(),
        "--keystore".into(),
        keystore.display().to_string(),
        "--data-dir".into(),
        data_dir.display().to_string(),
    ]
}

/// The `decdn get --capability` argv (after the `get` subcommand) for the
/// DELEGATE: it adopts the owner's pool via the `dcap1:` token, opens nothing, and
/// never tops up. `--operator-registry-address` is still required — it is the EIP-712
/// `verifyingContract` the delegate signs its ADR 005 client identity binding
/// against, and the node refuses a paid request that carries no verified binding
/// even for a blob it already holds.
fn delegate_fetch_argv(
    chain: &ChainFixture,
    node: &NodeFixture,
    hash: &Hash,
    token: &str,
    data_dir: &std::path::Path,
    keystore: &std::path::Path,
    out: &std::path::Path,
) -> Vec<String> {
    vec![
        format!("decdn:{}", hash.to_hex()),
        "-o".into(),
        out.display().to_string(),
        "--capability".into(),
        token.to_string(),
        "--node-id".into(),
        node.node_id().to_string(),
        "--addr".into(),
        format!("127.0.0.1:{}", node.bind_port()),
        "--governance-rpc-url".into(),
        chain.rpc_url(),
        "--governance-chain-id".into(),
        chain.chain_id().to_string(),
        "--pool".into(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".into(),
        chain.rpc_url(),
        "--operator-registry-address".into(),
        format!("{}", chain.addrs().operator_registry),
        "--data-dir".into(),
        data_dir.display().to_string(),
        "--keystore".into(),
        keystore.display().to_string(),
    ]
}

/// The fixture node's rate, in micro-USDC per MiB.
const PRICE_PER_MIB_MICRO_USDC: u64 = 10;
/// The narrow capability A's cap in micro-USDC: four one-MiB voucher intervals
/// at the fixture node's rate of 10 per MiB. Enough to admit a stream, far below
/// what the 16 MiB blob costs.
const NARROW_CAP_MICRO_USDC: u64 = 40;
/// The presented capability B's cap: 5 USDC, far above the blob's cost.
const PRESENTED_CAP_MICRO_USDC: u64 = 5_000_000;

/// How the delegate comes to be registered with the narrow capability A.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NarrowCapability {
    /// The owner lands it, and the node never sees it.
    LandedByOwner,
    /// The delegate spends it at the node, whose redemptions land it and leave
    /// less of its cap than one chunk costs.
    SpentAtTheNode,
}

#[tokio::test(flavor = "multi_thread")]
async fn presented_capability_raises_a_narrower_registration() -> anyhow::Result<()> {
    tokio::time::timeout(
        OVERALL_TIMEOUT,
        Box::pin(run_raise(NarrowCapability::LandedByOwner)),
    )
    .await
    .context("capability-raise e2e exceeded the overall timeout")??;
    Ok(())
}

/// A larger capability for the same key renews a delegate whose first one is
/// spent, at the node that holds the first one (#3148).
#[tokio::test(flavor = "multi_thread")]
async fn larger_capability_renews_a_delegate_that_spent_its_first() -> anyhow::Result<()> {
    tokio::time::timeout(
        OVERALL_TIMEOUT,
        Box::pin(run_raise(NarrowCapability::SpentAtTheNode)),
    )
    .await
    .context("capability-renewal e2e exceeded the overall timeout")??;
    Ok(())
}

/// Run `decdn get` until it ends "funding needed", retrying the ends a node
/// still catching up with the chain gives.
async fn run_fetch_until_funding_needed(
    home: &std::path::Path,
    args: &[String],
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let output = tokio::process::Command::from(decdn_command(home, KEYSTORE_PASSWORD)?)
            .arg("get")
            .args(args)
            .output()
            .await
            .context("spawn decdn get")?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::ensure!(
            !output.status.success(),
            "the fetch finished under a capability that covers a quarter of it"
        );
        if stderr.contains("funding needed") {
            return Ok(());
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "decdn get never ended \"funding needed\"; last stderr:\n{stderr}"
        );
        tokio::time::sleep(Duration::from_millis(750)).await;
    }
}

/// The largest amount the node is owed on any lane of `pool_id`, in
/// micro-USDC, from its admin `lanes()` surface: the signed anchor plus the
/// verified chain frontier, which is what the node accepted and redeems. `0`
/// before any voucher.
async fn accepted_on_pool(node: &NodeFixture, pool_id: B256) -> anyhow::Result<u64> {
    let wanted = format!("{pool_id}");
    let resp = node.admin_client()?.lanes().await.context("admin lanes")?;
    Ok(resp
        .lanes
        .iter()
        .filter(|l| l.pool_id.eq_ignore_ascii_case(&wanted))
        .map(|l| l.outstanding_micro_usdc)
        .max()
        .unwrap_or(0))
}

/// A fresh 0o700 keystore directory for one role, returning the directory, the
/// keystore path, and the key's address.
fn new_keystore(role: &str) -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf, Address)> {
    let dir = tempfile::tempdir().with_context(|| format!("{role} tempdir"))?;
    #[cfg(unix)]
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .with_context(|| format!("chmod {role} dir 0o700"))?;
    eth_identity::generate_and_persist(dir.path(), KEYSTORE_PASSWORD, false)
        .with_context(|| format!("generate {role} keystore"))?;
    let keystore = eth_identity::keystore_path(dir.path());
    let addr = eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)
        .with_context(|| format!("load {role} signer"))?
        .address();
    Ok((dir, keystore, addr))
}

/// On-chain registration keeps the larger value of each field per
/// `(pool, signer)` (ADR 003 §Capability delegation). The delegate is registered
/// with a narrow capability A, as `narrow` says, and the owner signs a capability
/// B for it with a far larger cap and a later expiry. The delegate presents B to
/// a node. The node serves the whole blob under B, its redemption lands B and
/// raises the registration, and every payment the node accepted redeems
/// on-chain but for a tail below the redeem threshold (#2839).
#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey; each step depends on the previous step's \
              pool / registration / delivery state"
)]
async fn run_raise(narrow: NarrowCapability) -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // 16 MiB at 10 µUSDC/MiB costs ~160 µUSDC: four times the narrow cap.
    let blob = vec![0xC1u8; 16 * MIB];
    let blob_hash = Hash::new(&blob);
    let (node, hash) = NodeFixture::launch(&chain, "US", &blob).await?;
    anyhow::ensure!(hash == blob_hash, "seeded blob hash mismatch");
    let operator = node.operator_addr();
    let payment_pool = chain.addrs().payment_pool;

    let (owner_dir, owner_keystore, owner_addr) = new_keystore("owner")?;
    chain.fund_eth(owner_addr, 100).await?;
    chain
        .mint_usdc(
            owner_addr,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .await
        .context("mint owner USDC")?;
    let (delegate_dir, delegate_keystore, delegate_addr) = new_keystore("delegate")?;

    let open_out = run_cli_capture(
        owner_dir.path(),
        &pool_open_argv(
            &chain,
            DEPOSIT_MICRO_USDC,
            &owner_keystore,
            owner_dir.path(),
        ),
        "decdn pool open",
    )
    .await?;
    let pool_id = parse_pool_id(&open_out).context("parse poolId from `pool open` output")?;

    let assign = |cap: u64, expiry_secs: u64| {
        pool_assign_argv(
            &chain,
            pool_id,
            delegate_addr,
            cap,
            expiry_secs,
            &owner_keystore,
            owner_dir.path(),
        )
    };
    let token_a = extract_dcap1_token(
        &run_cli_capture(
            owner_dir.path(),
            &assign(NARROW_CAP_MICRO_USDC, EXPIRY_SECS),
            "decdn pool assign (A)",
        )
        .await?,
    )?;
    let token_b = extract_dcap1_token(
        &run_cli_capture(
            owner_dir.path(),
            &assign(PRESENTED_CAP_MICRO_USDC, 2 * EXPIRY_SECS),
            "decdn pool assign (B)",
        )
        .await?,
    )?;
    let grant_a = CapabilityGrant::from_token(&token_a).context("decode token A")?;
    let grant_b = CapabilityGrant::from_token(&token_b).context("decode token B")?;
    anyhow::ensure!(
        grant_b.spending_cap > grant_a.spending_cap && grant_b.expiry > grant_a.expiry,
        "capability B must carry a higher cap and a later expiry than A"
    );

    let out = delegate_dir.path().join("blob.bin");
    let fetch_args = |token: &str| {
        delegate_fetch_argv(
            &chain,
            &node,
            &blob_hash,
            token,
            delegate_dir.path(),
            &delegate_keystore,
            &out,
        )
    };

    if narrow == NarrowCapability::SpentAtTheNode {
        // The delegate runs capability A dry, and the node redeems it: what is
        // left of the cap on-chain cannot pay for one more chunk.
        run_fetch_until_funding_needed(delegate_dir.path(), &fetch_args(&token_a)).await?;
        anyhow::ensure!(!out.exists(), "capability A covers a quarter of the blob");
        poll(Duration::from_secs(90), || async {
            let auth =
                e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, delegate_addr)
                    .await?;
            let left = auth.cap.saturating_sub(auth.spent);
            Ok((auth.cap == grant_a.spending_cap && left < PRICE_PER_MIB_MICRO_USDC).then_some(()))
        })
        .await?
        .context("the node's redemptions must spend capability A's cap on-chain")?;
    } else {
        // Register the delegate with capability A. `redeemMany` is permissionless and
        // a zero voucher pays nothing while its capability still registers, so the
        // admin key stands in for another payee landing the narrow capability ahead
        // of the node.
        let delegate = eth_identity::load_signer(&delegate_keystore, KEYSTORE_PASSWORD)
            .context("load the delegate signer")?;
        let zero = Voucher {
            pool_id,
            signer: delegate_addr,
            provider: chain.admin_addr(),
            amount: U256::ZERO,
            bytes_delivered: U256::ZERO,
            chain_root: B256::ZERO,
            chunk_price: U256::ZERO,
        }
        .sign(&delegate, &voucher_domain(chain.chain_id(), payment_pool))
        .context("sign the zero voucher")?;
        let compact = |signature: &Signature| {
            let pair = signature.as_erc2098();
            let (r, vs) = pair.split_at(32);
            (B256::from_slice(r), B256::from_slice(vs))
        };
        let (cap_r, cap_vs) = compact(&grant_a.owner_signature);
        let (r, vs) = compact(&zero.signature);
        let pool_contract = PaymentPool::new(payment_pool, chain.admin());
        let receipt = pool_contract
            .redeemMany(vec![PaymentPool::PoolBatch {
                poolId: pool_id,
                capabilities: vec![PaymentPool::CapabilityReg {
                    terms: pack_terms(grant_a.spending_cap, grant_a.expiry),
                    r: cap_r,
                    vs: cap_vs,
                }],
                vouchers: vec![PaymentPool::LaneVoucher {
                    claim: U256::ZERO,
                    r,
                    vs,
                    preimage: B256::ZERO,
                }],
            }])
            .send()
            .await
            .context("send redeemMany registering capability A")?
            .get_receipt()
            .await
            .context("redeemMany receipt")?;
        decdn_e2e::ensure_mined(&receipt, "redeemMany registering capability A")?;
    }
    let registered =
        e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, delegate_addr).await?;
    anyhow::ensure!(
        registered.cap == grant_a.spending_cap && registered.expiry == grant_a.expiry,
        "the delegate must be registered with capability A's terms"
    );

    // The delegate fetches the whole blob presenting capability B.
    run_fetch_until_ready(delegate_dir.path(), &fetch_args(&token_b)).await?;
    let got = std::fs::read(&out).context("read the fetch output under capability B")?;
    anyhow::ensure!(
        got == blob,
        "the fetch under capability B produced {} bytes, expected {}",
        got.len(),
        blob.len()
    );

    // The node accepted payment past capability A's cap, under B's terms.
    let accepted = accepted_on_pool(&node, pool_id).await?;
    anyhow::ensure!(
        accepted > registered.cap,
        "the node accepted {accepted} µUSDC under capability B, no more than capability A's cap \
         of {} µUSDC, so the raise below would pass vacuously",
        registered.cap
    );
    // The fetch under B went on from the bytes A paid for.
    anyhow::ensure!(
        accepted < 16 * PRICE_PER_MIB_MICRO_USDC + grant_a.spending_cap,
        "the node accepted {accepted} µUSDC for a 16 MiB blob, so bytes were paid for twice"
    );
    // The chain must pay what the node accepted, up to the unredeemed tail the
    // redeemer holds back: it submits a chunk only once its unredeemed value
    // reaches the redeem threshold, so a payment folded after the last
    // redemption can stay below it. The paid figure must also pass A's cap,
    // which a registration still holding A's terms would never pay. Each round
    // re-reads the node's figure, so a payment the node folds after the first
    // read is in the figure the chain must cover.
    let settled = poll(Duration::from_secs(90), || async {
        let owed = accepted_on_pool(&node, pool_id).await?;
        let lane = e2e_assert::read_watermark(
            chain.admin(),
            payment_pool,
            pool_id,
            delegate_addr,
            operator,
        )
        .await?;
        let tail = owed.saturating_sub(lane);
        Ok((lane > registered.cap && tail < REDEEM_THRESHOLD_MICRO_USDC).then_some(()))
    })
    .await?;
    if settled.is_none() {
        let owed = accepted_on_pool(&node, pool_id).await?;
        let lane = e2e_assert::read_watermark(
            chain.admin(),
            payment_pool,
            pool_id,
            delegate_addr,
            operator,
        )
        .await?;
        anyhow::bail!(
            "the chain pays {lane} µUSDC on the delegate's lane but the node is owed {owed} µUSDC; \
             every payment the node accepted must redeem on-chain, but for a tail below the \
             {REDEEM_THRESHOLD_MICRO_USDC} µUSDC redeem threshold, and past capability A's cap \
             of {} µUSDC",
            registered.cap
        );
    }

    // The node's redemption landed B: each field holds the larger value.
    let after =
        e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, delegate_addr).await?;
    anyhow::ensure!(
        after.cap == grant_b.spending_cap && after.expiry == grant_b.expiry,
        "the registration must rise to capability B's terms, but holds cap {} expiry {}",
        after.cap,
        after.expiry
    );

    drop(node);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn issuer_signed_capability_registers_the_delegate_and_redeems() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_issuer()))
        .await
        .context("issuer-signed capability e2e exceeded the overall timeout")??;
    Ok(())
}

/// A capability signed by an issuer the owner named pays a node (ADR 003
/// §Capability delegation). The owner runs `pool set-issuer`, the issuer signs
/// with `pool assign`, and the delegate fetches with the token. The node serves
/// it only if its `getIssuers` read of the live contract decodes the issuer as
/// active, and its redemption registers the delegate only if the contract
/// accepts the issuer's signature.
#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey; each step depends on the previous step's \
              pool / issuer / redemption state"
)]
async fn run_issuer() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // 2 MiB at 10 µUSDC/MiB accrues ~20 µUSDC, past the redeem threshold, so one
    // fetch triggers the redemption that registers the delegate.
    let blob = vec![0xE5u8; 2 * MIB];
    let blob_hash = Hash::new(&blob);
    let (node, hash) = NodeFixture::launch(&chain, "US", &blob).await?;
    anyhow::ensure!(hash == blob_hash, "seeded blob hash mismatch");
    let payment_pool = chain.addrs().payment_pool;

    // Only the owner holds funds. The issuer has no gas, so it can only sign
    // off-chain; neither can the delegate send a transaction.
    let (owner_dir, owner_keystore, owner_addr) = new_keystore("owner")?;
    chain.fund_eth(owner_addr, 100).await?;
    chain
        .mint_usdc(
            owner_addr,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .await
        .context("mint owner USDC")?;
    let (issuer_dir, issuer_keystore, issuer_addr) = new_keystore("issuer")?;
    let (delegate_dir, delegate_keystore, delegate_addr) = new_keystore("delegate")?;

    // ---- OWNER opens the pool and names the issuer ----
    let open_out = run_cli_capture(
        owner_dir.path(),
        &pool_open_argv(
            &chain,
            DEPOSIT_MICRO_USDC,
            &owner_keystore,
            owner_dir.path(),
        ),
        "decdn pool open",
    )
    .await?;
    let pool_id = parse_pool_id(&open_out).context("parse poolId from `pool open` output")?;
    run_cli_capture(
        owner_dir.path(),
        &pool_set_issuer_argv(
            &chain,
            pool_id,
            issuer_addr,
            &owner_keystore,
            owner_dir.path(),
        ),
        "decdn pool set-issuer",
    )
    .await?;
    let valid_until = PaymentPool::new(payment_pool, chain.admin())
        .issuerValidUntil(pool_id, issuer_addr)
        .call()
        .await
        .context("issuerValidUntil")?;
    anyhow::ensure!(
        valid_until == u64::MAX,
        "an active issuer must read as u64::MAX on-chain, got {valid_until}"
    );

    // ---- ISSUER signs the capability ----
    let assign_out = run_cli_capture(
        issuer_dir.path(),
        &pool_assign_argv(
            &chain,
            pool_id,
            delegate_addr,
            DELEGATE_CAP_MICRO_USDC,
            EXPIRY_SECS,
            &issuer_keystore,
            issuer_dir.path(),
        ),
        "decdn pool assign (issuer)",
    )
    .await?;
    let signed_by = assign_out
        .lines()
        .find(|line| line.starts_with("signed by:"))
        .with_context(|| format!("no `signed by:` line in `pool assign` output: {assign_out:?}"))?;
    anyhow::ensure!(
        signed_by.contains(&issuer_addr.to_string()),
        "`pool assign` must name the issuer {issuer_addr} as the signer: {signed_by:?}"
    );

    let token = extract_dcap1_token(&assign_out)
        .context("extract the dcap1: token from `pool assign` output")?;
    let grant = CapabilityGrant::from_token(&token).context("decode captured dcap1 token")?;
    let recovered = grant
        .owner(&voucher_domain(chain.chain_id(), payment_pool))
        .context("recover the token's signing key")?;
    anyhow::ensure!(
        recovered == issuer_addr && recovered != owner_addr,
        "the token recovers to {recovered}, expected the issuer {issuer_addr} and not the owner \
         {owner_addr}"
    );
    anyhow::ensure!(
        grant.pool_id == pool_id
            && grant.signer == delegate_addr
            && grant.spending_cap == DELEGATE_CAP_MICRO_USDC,
        "the token must carry the assigned terms, got pool {} signer {} cap {}",
        grant.pool_id,
        grant.signer,
        grant.spending_cap
    );

    // ---- DELEGATE fetches with the issuer's capability ----
    let out = delegate_dir.path().join("blob.bin");
    let fetch_args = delegate_fetch_argv(
        &chain,
        &node,
        &blob_hash,
        &token,
        delegate_dir.path(),
        &delegate_keystore,
        &out,
    );
    run_fetch_until_ready(delegate_dir.path(), &fetch_args).await?;
    let got = std::fs::read(&out).context("read the fetch output")?;
    anyhow::ensure!(
        got == blob,
        "the fetch produced {} bytes, expected {}",
        got.len(),
        blob.len()
    );

    // ---- The node's redemption lands the issuer's capability ----
    let auth = poll(Duration::from_secs(90), || async {
        let auth =
            e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, delegate_addr)
                .await?;
        Ok((auth.cap > 0).then_some(auth))
    })
    .await?
    .context("the delegate was never registered on-chain (getAuthorization.cap stayed zero)")?;
    anyhow::ensure!(
        auth.cap == grant.spending_cap && auth.expiry == grant.expiry,
        "the registration must hold the issuer-signed terms, but holds cap {} expiry {}",
        auth.cap,
        auth.expiry
    );
    anyhow::ensure!(
        auth.spent > 0,
        "the redemption that registers the delegate must also pay the node"
    );

    // One read is enough: the contract raises `totalRedeemed` in the transaction
    // that raises `spent`.
    let pool = e2e_assert::read_pool(chain.admin(), payment_pool, pool_id).await?;
    anyhow::ensure!(
        pool.totalRedeemed > 0,
        "the pool must have paid the node, but totalRedeemed is zero"
    );
    anyhow::ensure!(
        pool.owner == owner_addr,
        "on-chain pool owner {} must be the owner keystore {owner_addr}",
        pool.owner
    );

    // Signing a capability registers the delegate alone, never the key that
    // signed it or the key that funds the pool.
    for (role, addr) in [("issuer", issuer_addr), ("owner", owner_addr)] {
        let auth =
            e2e_assert::read_authorization(chain.admin(), payment_pool, pool_id, addr).await?;
        anyhow::ensure!(
            auth.cap == 0,
            "the {role} must not be registered as a signer, but holds cap {}",
            auth.cap
        );
    }

    drop(node);
    Ok(())
}
