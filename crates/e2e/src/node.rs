//! Node fixture: a `decdn-node` daemon (spawned as a subprocess) wired to a
//! [`crate::chain::ChainFixture`] deployment.
//!
//! The daemon is run as a real subprocess rather than via `runtime::run`
//! in-process because the runtime installs **process-global** SIGHUP/SIGTERM
//! signal streams and `commands::run` sets a **process-global** tracing
//! subscriber — both make N-in-one-process daemons unsafe. A subprocess per
//! node sidesteps that, gives true signal-based graceful shutdown, and is the
//! most faithful end-to-end shape (it also matches how `anvil`/`forge` are
//! already shelled out). The cost is that the `decdn-node` binary must be built
//! first (`cargo build -p decdn-node`); `decdn_node_bin` locates it relative
//! to the test executable and errors clearly if absent.

use std::fmt::Write as _;
use std::io::BufRead as _;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_cache::Hash;
use decdn_common::admin::{AdminRpcClient, BindingStatus, HealthResponse};
use decdn_common::admin_token::{AdminToken, TOKEN_HEADER};
use decdn_common::identity;
use jsonrpsee_http_client::{HeaderMap, HttpClient, HttpClientBuilder};

use crate::chain::{ChainFixture, ContractAddrs};
use crate::ports::{PortReservation, UdpPortClaim};

/// Fixed keystore password for the daemon's eth signer (test-only). Public so a
/// journey that drives the `decdn` CLI against this node's keystore can pass it
/// via `DECDN_KEYSTORE_PASSWORD` (#1032).
pub const KEYSTORE_PASSWORD: &str = "decdn-e2e-test-password";

/// The fixture node's `blockchain.redeem_threshold_micro_usdc`: the redeemer
/// submits a `redeemMany` chunk only once its unredeemed value reaches this
/// floor, so a lane can hold an unredeemed tail below it indefinitely. Public
/// so a journey that compares the node's claim against the chain allows for
/// that tail.
pub const REDEEM_THRESHOLD_MICRO_USDC: u64 = 10;

/// Kills the spawned `decdn-node` on drop so a panicking assertion never leaks
/// the daemon process. The `Child` is behind a `Mutex` so [`NodeFixture::wait_healthy`]
/// can `try_wait` it through a shared `&self` reference.
#[derive(Debug)]
struct NodeGuard(std::sync::Mutex<Child>);

impl Drop for NodeGuard {
    fn drop(&mut self) {
        // Poison-tolerant: run cleanup even if a panic poisoned the lock.
        let mut child = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// A live `decdn-node` daemon onboarded against a chain deployment, serving one
/// pre-seeded blob via a filesystem pull-through origin.
///
/// The descriptive handles (operator keys/address, node id, ports, admin URL,
/// config path) are facts about the already-running daemon, fixed at
/// [`Self::launch`]. They are exposed as accessors rather than `pub` fields so a
/// caller can't reassign one and silently desync the fixture from the live
/// process it describes.
#[derive(Debug)]
pub struct NodeFixture {
    child: NodeGuard,
    /// The fixture chain's admin provider: a restart mines past the daemon's
    /// snapshot lag margin through it first.
    chain: alloy::providers::DynProvider,
    // TempDirs kept alive for the daemon's lifetime. The data dir is also read
    // back by `data_dir()` as an isolated `HOME` for CLI subprocesses.
    data_dir: tempfile::TempDir,
    // The node's OPAQUE backend (`[cache.origin] kind = "fs"`). Kept alive for
    // the daemon's lifetime and writable after launch via
    // [`NodeFixture::seed_origin_blob`], so a journey can model content the
    // operator holds in its backend but has never cached.
    origin_dir: tempfile::TempDir,
    operator: PrivateKeySigner,
    operator_addr: Address,
    node_id: iroh::PublicKey,
    // The QUIC, admin and metrics ports, held for the fixture's lifetime so
    // every spawn of the daemon, a restart included, binds the same ports and
    // no other process gets them in between. Declared after `child`, so the
    // daemon is killed before its ports are released.
    ports: NodePorts,
    admin_url: String,
    // Rendered `node.toml`: respawns the daemon on `restart` against the same
    // state; `config_path()` lets a journey point the `decdn` CLI at the same
    // `[blockchain]` coordinates + keystore the daemon uses (#1032).
    config_path: PathBuf,
    // Everything every spawn of this daemon has logged, for `log_line`.
    log: DaemonLog,
}

impl NodeFixture {
    /// Provision + launch a node serving a single blob. Returns the fixture and
    /// the served blob's BLAKE3 [`struct@Hash`].
    pub async fn launch(
        chain: &ChainFixture,
        region: &str,
        serve_blob: &[u8],
    ) -> anyhow::Result<(Self, Hash)> {
        let (node, mut hashes) = Self::launch_with_blobs(chain, region, &[serve_blob]).await?;
        let hash = hashes
            .pop()
            .ok_or_else(|| anyhow::anyhow!("launch_with_blobs returned no hash"))?;
        Ok((node, hash))
    }

    /// The operator's Ethereum signer (also the on-chain deposit/settlement key).
    #[must_use]
    pub const fn operator(&self) -> &PrivateKeySigner {
        &self.operator
    }

    /// The operator's Ethereum address.
    #[must_use]
    pub const fn operator_addr(&self) -> Address {
        self.operator_addr
    }

    /// The node's iroh identity (its `NodeId`), for clients to dial.
    ///
    /// **Frozen at launch.** A journey that rotates the node key (#1034) must
    /// use [`Self::current_node_id`] afterwards — this returns the identity the
    /// fixture onboarded, which is exactly the *retired* id post-rotation. That
    /// is useful on its own (it is what a stale-id assertion dials), but it is
    /// not what the daemon is serving under.
    #[must_use]
    pub const fn node_id(&self) -> iroh::PublicKey {
        self.node_id
    }

    /// The identity the daemon is serving under **right now**, read from
    /// `admin_v1_health`.
    ///
    /// Asking the daemon rather than re-reading `node.secret` is the point: a
    /// rotation is only real once the running process is using the new key, and
    /// a file read would report the new key while the old process still holds
    /// the old one in memory.
    pub async fn current_node_id(&self) -> anyhow::Result<iroh::PublicKey> {
        let health = self
            .admin_client()?
            .health()
            .await
            .context("admin_v1_health")?;
        health_node_id(&health)
    }

    /// The daemon's bring-up verdict on whether its local key is the one bound
    /// on-chain (#1034) — the signal that distinguishes a rotated node from an
    /// unroutable one.
    pub async fn binding_status(&self) -> anyhow::Result<BindingStatus> {
        Ok(self
            .admin_client()?
            .health()
            .await
            .context("admin_v1_health")?
            .binding)
    }

    /// QUIC bind port (loopback) the client dials.
    #[must_use]
    pub const fn bind_port(&self) -> u16 {
        self.ports.quic.port()
    }

    /// Loopback admin RPC base URL.
    #[must_use]
    pub fn admin_url(&self) -> &str {
        &self.admin_url
    }

    /// Loopback Prometheus `/metrics` URL.
    #[must_use]
    pub fn metrics_url(&self) -> String {
        format!("http://{}/metrics", self.ports.metrics.addr())
    }

    /// Path to the rendered `node.toml`: lets a journey point the `decdn` CLI at
    /// the same `[blockchain]` coordinates + keystore the daemon uses (#1032).
    #[must_use]
    pub fn config_path(&self) -> &std::path::Path {
        &self.config_path
    }

    /// Rewrite `payment.rate_per_mb` in the daemon's config and restart the daemon
    /// so the new rate takes effect.
    ///
    /// `payment.rate_per_mb` is restart-required — the client handler reads it
    /// as a value fixed at startup — so repricing a running node means
    /// rewriting the config and bouncing the process ([`Self::restart`]).
    ///
    /// The node signs `payment.rate_per_mb` verbatim into each `StreamResponse`
    /// (a peer in `payment.free_peers` is quoted zero), so a caller that needs to
    /// confirm a reprice asserts on the `rate_per_mb` inside the captured
    /// `StreamResponse` — the signed bytes that become evidence.
    pub async fn set_rate_per_mb(&self, rate: u64) -> anyhow::Result<()> {
        let config = std::fs::read_to_string(&self.config_path).context("read node config")?;
        let rewritten = rewrite_int(&config, "payment", "rate_per_mb", rate)?;
        std::fs::write(&self.config_path, rewritten).context("write node config")?;

        self.restart().await.context("restart after reprice")?;
        Ok(())
    }

    /// Rewrite `blockchain.buyer_working_deposit_micro_usdc` in the daemon's
    /// config and restart the daemon so the new deposit takes effect.
    ///
    /// This is the amount the node's node-to-node cache-miss buyer leg escrows
    /// when it opens its upstream pool, and the target every funding recovery
    /// step (#1530) tops that pool back up toward. Shrinking it below a blob's
    /// wire cost is what forces the buyer leg to exhaust its deposit mid-pull and
    /// run the recovery step; the loopback suite drives this with a
    /// `FundingOpener` double; this drives the real daemon against a real
    /// on-chain `topUp`.
    ///
    /// Restart-required for the same reason as [`Self::set_rate_per_mb`]: the
    /// buyer-leg config is read once at runtime bring-up, so a running node only
    /// picks up a new deposit by rewriting the config and bouncing the process
    /// ([`Self::restart`]). Must be `> 0` — the resolver rejects `0` at load,
    /// because `openPool` reverts `ZeroAmount` on a zero deposit, so a caller
    /// passing `0` would fail the restart's health wait rather than silently
    /// disabling the leg.
    pub async fn set_buyer_working_deposit(&self, micro_usdc: u64) -> anyhow::Result<()> {
        let config = std::fs::read_to_string(&self.config_path).context("read node config")?;
        let rewritten = rewrite_int(
            &config,
            "blockchain",
            "buyer_working_deposit_micro_usdc",
            micro_usdc,
        )?;
        std::fs::write(&self.config_path, rewritten).context("write node config")?;

        self.restart()
            .await
            .context("restart after buyer-deposit rewrite")?;
        Ok(())
    }

    /// Rewrite the `[blockchain]` refundable-floor knob
    /// (`pool_min_remaining_deposit_micro_usdc`) in the daemon's config and restart
    /// the daemon so the new value takes effect.
    ///
    /// This is the node's refundable floor `M` (ADR 003 § Pool solvency and the
    /// refundable floor `M`): the pre-serve
    /// gate refuses to open a stream unless the pool's remaining minus `M` covers
    /// the reserved credit window. Journeys that size a pool's deposit against `M`
    /// scale `M` alongside the rate so the open-gate headroom and the
    /// exhaust-mid-blob structure hold under a lowered `MAX_RATE_PER_MB`.
    ///
    /// Restart-required for the same reason as [`Self::set_rate_per_mb`]: the
    /// handler reads it once at runtime bring-up, so a running node only picks it up
    /// by rewriting the config and bouncing the process ([`Self::restart`]).
    pub async fn set_pool_min_remaining_deposit(&self, micro_usdc: u64) -> anyhow::Result<()> {
        let config = std::fs::read_to_string(&self.config_path).context("read node config")?;
        let rewritten = rewrite_int(
            &config,
            "blockchain",
            "pool_min_remaining_deposit_micro_usdc",
            micro_usdc,
        )?;
        std::fs::write(&self.config_path, rewritten).context("write node config")?;

        self.restart()
            .await
            .context("restart after pool-min-remaining-deposit rewrite")
    }

    /// The daemon's data dir (`0o700` on Unix). Doubles as the `HOME` a journey hands
    /// [`crate::cli::decdn_command`] when it drives the `decdn` CLI against
    /// this node's config + keystore (#1332).
    #[must_use]
    pub fn data_dir(&self) -> &std::path::Path {
        self.data_dir.path()
    }

    /// Provision a data dir + keystore + iroh key, onboard the operator
    /// on-chain, write the daemon config (with a filesystem origin holding
    /// `serve_blobs`), spawn `decdn-node run`, and wait until its admin RPC is
    /// healthy. Returns the fixture and the BLAKE3 [`struct@Hash`] of each blob,
    /// in input order. Multiple blobs let a journey hold a sentinel alongside the
    /// blob under test (e.g. an ordering barrier for event processing).
    pub async fn launch_with_blobs(
        chain: &ChainFixture,
        region: &str,
        serve_blobs: &[&[u8]],
    ) -> anyhow::Result<(Self, Vec<Hash>)> {
        Self::launch_with_blobs_serving(chain, region, serve_blobs, &[]).await
    }

    /// Like [`Self::launch_with_blobs`], but the origin root also lists
    /// `extra_namespaces`. A miss in a non-zero namespace reads only the roots
    /// that list it (#3038), so a journey that creates a namespace and requests
    /// the node's content in it creates the namespace first and passes it here.
    pub async fn launch_with_blobs_serving(
        chain: &ChainFixture,
        region: &str,
        serve_blobs: &[&[u8]],
        extra_namespaces: &[alloy::primitives::U256],
    ) -> anyhow::Result<(Self, Vec<Hash>)> {
        Self::launch_configured(
            chain,
            region,
            serve_blobs,
            false,
            &[],
            true,
            Serving {
                payment_pool: chain.addrs().payment_pool,
                extra_namespaces,
            },
        )
        .await
    }

    /// Like [`Self::launch_with_blobs`], but bound to the `PaymentPool` at
    /// `payment_pool` instead of the snapshot's — a node that joins after a
    /// `PaymentPool` redeploy (see [`ChainFixture::redeploy_payment_pool`]). It
    /// serves, meters, and redeems against that deployment only. Its origin
    /// root also lists `extra_namespaces`, as in
    /// [`Self::launch_with_blobs_serving`].
    pub async fn launch_with_blobs_on_payment_pool(
        chain: &ChainFixture,
        payment_pool: Address,
        region: &str,
        serve_blobs: &[&[u8]],
        extra_namespaces: &[alloy::primitives::U256],
    ) -> anyhow::Result<(Self, Vec<Hash>)> {
        Self::launch_configured(
            chain,
            region,
            serve_blobs,
            false,
            &[],
            true,
            Serving {
                payment_pool,
                extra_namespaces,
            },
        )
        .await
    }

    /// Provision and launch a node that is **not** onboarded on-chain: no
    /// deposit, no `registerNode`, no binding. Everything else matches
    /// [`Self::launch_with_blobs`] — data dir, keystore, iroh key, seeded fs
    /// origin, rendered config, a live daemon whose admin RPC is healthy.
    ///
    /// This is the "bare" end of G-NODE-01 (#1030), and the only fixture that
    /// can reach it: every other entry point onboards before the daemon spawns,
    /// so no journey could observe a node in the state an operator's first
    /// `decdn-node run` actually produces.
    ///
    /// The daemon comes up healthy on purpose. Registration is not a startup
    /// gate — a daemon that refused to boot unregistered could not be used to
    /// run the very `decdn setup` that fixes it — so what a caller should expect
    /// here is a *serving* gate: `admin_v1_health` reports
    /// `registry_active: false` and every paid fetch is refused (ADR 019
    /// §Phase 4, criterion 1).
    ///
    /// The operator is funded with gas but **not** TOKEN, so a subsequent
    /// `decdn setup` exercises its real funding pre-flight.
    pub async fn launch_bare(
        chain: &ChainFixture,
        region: &str,
        serve_blob: &[u8],
    ) -> anyhow::Result<(Self, Hash)> {
        let (node, mut hashes) = Self::launch_configured(
            chain,
            region,
            &[serve_blob],
            false,
            &[],
            false,
            Serving {
                payment_pool: chain.addrs().payment_pool,
                extra_namespaces: &[],
            },
        )
        .await?;
        let hash = hashes
            .pop()
            .ok_or_else(|| anyhow::anyhow!("launch_bare returned no hash"))?;
        Ok((node, hash))
    }

    /// Launch an empty participating cache node whose misses use paid node-to-node
    /// pull-through.
    pub async fn launch_pull_through_cache(
        chain: &ChainFixture,
        region: &str,
        discovery_peers: &[&NodeFixture],
    ) -> anyhow::Result<Self> {
        let (node, hashes) = Self::launch_configured(
            chain,
            region,
            &[],
            true,
            discovery_peers,
            true,
            Serving {
                payment_pool: chain.addrs().payment_pool,
                extra_namespaces: &[],
            },
        )
        .await?;
        anyhow::ensure!(
            hashes.is_empty(),
            "empty cache launch returned seeded hashes"
        );
        Ok(node)
    }

    /// Write `blob` at `blobs/{hex}` in the node's opaque origin backend with a
    /// `.meta` whose outboard is cut short, **without** touching its cache
    /// store, and return its BLAKE3 [`struct@Hash`]. The `fs` origin adapter
    /// reads per request, so a post-launch write is visible to the running
    /// daemon.
    ///
    /// Models a broken publish: the header proves the size, so the node admits
    /// the open, then the outboard read faults before any `ChunkData`. A blob
    /// of one chunk group has an empty outboard, so `blob` must be larger.
    /// Seed with [`Self::seed_origin_blob_with_outboard`] for a servable blob.
    pub fn seed_origin_blob(&self, blob: &[u8]) -> anyhow::Result<Hash> {
        write_fs_origin_blob(self.origin_dir.path(), blob, OutboardCut::Short)
    }

    /// Write `blob` at `blobs/{hex}` in the node's origin with the `.meta`
    /// `decdn origin index` writes: one source, an mtime fingerprint, the size
    /// proof and the whole outboard. The node serves it through the
    /// **own-origin streaming spine**.
    pub fn seed_origin_blob_with_outboard(&self, blob: &[u8]) -> anyhow::Result<Hash> {
        write_fs_origin_blob(self.origin_dir.path(), blob, OutboardCut::Whole)
    }

    /// Path of the `.meta` object of `hash` in the node's origin backend.
    #[must_use]
    pub fn origin_meta_path(&self, hash: &Hash) -> PathBuf {
        origin_key_path(
            self.origin_dir.path(),
            &decdn_bao_range::meta_key(hash.to_hex().as_str()),
        )
    }

    /// Path of the one source the seed functions write for `hash`.
    #[must_use]
    pub fn origin_source_path(&self, hash: &Hash) -> PathBuf {
        origin_key_path(self.origin_dir.path(), &origin_source_key(hash))
    }

    /// Flip one byte in the middle of the outboard behind the `.meta` header
    /// of `hash`, so the object's length is unchanged and only bao
    /// verification catches the tamper.
    ///
    /// # Errors
    ///
    /// The `.meta` cannot be read, parsed or written, or its outboard is
    /// empty.
    pub fn corrupt_origin_outboard(&self, hash: &Hash) -> anyhow::Result<()> {
        let path = self.origin_meta_path(hash);
        let mut bytes = std::fs::read(&path).context("read the seeded `.meta`")?;
        let (_, header_len) =
            decdn_bao_range::MetaHeader::parse(&bytes).context("parse the seeded `.meta`")?;
        let outboard_len = bytes.len().saturating_sub(header_len);
        anyhow::ensure!(
            outboard_len > 0,
            "the seeded outboard must be non-empty to corrupt its middle byte"
        );
        let mid = header_len + outboard_len / 2;
        let byte = bytes.get_mut(mid).context("outboard middle byte")?;
        *byte ^= 0xFF;
        std::fs::write(&path, &bytes).context("write the corrupted `.meta`")
    }

    /// Filesystem path of the node's opaque origin backend. Journeys assert this
    /// string never reaches the wire — origin backends are per-node config and
    /// MUST stay invisible to clients.
    ///
    /// This is the *configured* path. `FilesystemOrigin::new` canonicalizes at
    /// construction, so the daemon actually holds the resolved form (on macOS,
    /// `/private/var/…` for a `/var/…` tempdir). A leak would carry the canonical
    /// bytes, so an opacity scan should search both forms.
    #[must_use]
    pub fn origin_root(&self) -> &std::path::Path {
        self.origin_dir.path()
    }

    /// Fill the node's cache store with `hashes` the way a serving node fills
    /// it: one paid whole-blob fetch each, from a fresh funded client, served
    /// from the node's own origin. Returns once the store holds every blob.
    ///
    /// A journey that models content the operator already holds in its store
    /// (an eviction, a cache hit) warms first. The warm opens one pool per
    /// hash, so it moves the node's serve, lane and byte counters: take any
    /// baseline after it.
    pub async fn warm(&self, chain: &ChainFixture, hashes: &[Hash]) -> anyhow::Result<()> {
        let client = crate::client::ClientFixture::new(chain).await?;
        let admin = self.admin_client()?;
        for hash in hashes {
            client
                .fetch(chain, self, *hash, alloy::primitives::U256::ZERO)
                .await
                .with_context(|| format!("warm fetch of {hash}"))?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                let held = admin
                    .evict(decdn_common::admin::EvictRequest {
                        hash: alloy::hex::encode(hash.as_bytes()),
                        dry_run: true,
                    })
                    .await
                    .context("admin evict dry-run")?
                    .was_present;
                if held {
                    break;
                }
                anyhow::ensure!(
                    tokio::time::Instant::now() < deadline,
                    "the node's store never held {hash} after its warm fetch"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Ok(())
    }

    /// Poll `admin_v1_lanes` until the daemon reports a lane on `pool_id` (or
    /// `timeout` elapses). The admin surface keys each snapshot by the lane's
    /// `pool_id`, so a matching entry means the node has accepted at least one
    /// voucher against this pool.
    ///
    /// A lane exists in the node's store **only after** the first voucher lands:
    /// the node registers no lane at pool-open time — it reads the pool live via
    /// `getPool` on the serve path and creates the lane when it intakes the
    /// capability + first voucher. So this returns only once a paid fetch has
    /// already run on the pool; it cannot be used to wait *before* the first
    /// delivery.
    ///
    /// Prefer [`crate::client::ClientFixture::open_session`], which drives a
    /// retried warm-up fetch and so both creates the lane and proves the serve
    /// path accepts the pool. Call this directly only to assert on the node's
    /// per-lane bookkeeping itself.
    pub async fn wait_for_pool(
        &self,
        pool_id: alloy::primitives::B256,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let admin = self.admin_client()?;
        let wanted = pool_id.to_string();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let known = admin
                .lanes()
                .await
                .context("admin lanes")?
                .lanes
                .into_iter()
                .any(|c| c.pool_id.eq_ignore_ascii_case(&wanted));
            if known {
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "node never reported a lane on pool {wanted} within {timeout:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn launch_configured(
        chain: &ChainFixture,
        region: &str,
        serve_blobs: &[&[u8]],
        node_to_node_pull_through: bool,
        discovery_peers: &[&NodeFixture],
        onboard: bool,
        serving: Serving<'_>,
    ) -> anyhow::Result<(Self, Vec<Hash>)> {
        let data_dir = tempfile::tempdir().context("create node data dir")?;
        // `identity::ensure_data_dir` (and the keystore/identity writers) require
        // an `0o700` data dir; a umask of 022 leaves the tempdir at 0o755, so
        // tighten it explicitly first (mirrors the anvil settlement e2e).
        #[cfg(unix)]
        std::fs::set_permissions(
            data_dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .context("chmod data dir 0o700")?;
        identity::ensure_data_dir(data_dir.path()).context("tighten data dir perms")?;

        // Operator eth keystore + signer.
        decdn_incentive::eth_identity::generate_and_persist(
            data_dir.path(),
            KEYSTORE_PASSWORD,
            false,
        )
        .context("generate operator keystore")?;
        let keystore = decdn_incentive::eth_identity::keystore_path(data_dir.path());
        let operator = decdn_incentive::eth_identity::load_signer(&keystore, KEYSTORE_PASSWORD)
            .context("load operator signer")?;
        let operator_addr = operator.address();

        // iroh node key (persisted so the daemon serves under it).
        let node_secret = identity::load_or_generate(data_dir.path()).context("node iroh key")?;
        let node_id = node_secret.public();

        // Seed each blob into a filesystem origin with the `.meta`
        // `decdn origin index` writes. The daemon serves them from its own
        // origin and fills its cache store as it serves.
        let origin_dir = tempfile::tempdir().context("create origin dir")?;
        let hashes: Vec<Hash> = serve_blobs
            .iter()
            .map(|blob| write_fs_origin_blob(origin_dir.path(), blob, OutboardCut::Whole))
            .collect::<anyhow::Result<Vec<_>>>()?;

        let ports = NodePorts::new()?;
        let multiaddr = format!("/ip4/127.0.0.1/udp/{}/quic-v1", ports.quic.port());

        let namespace =
            provision_on_chain(chain, &operator, &node_secret, region, &multiaddr, onboard).await?;

        let cache_dir = data_dir.path().join("cache");
        // Bind to a local so the `&str` field borrows a value that clearly
        // outlives the `render_config` call (not a same-statement temporary).
        let rpc_url = chain.rpc_url();
        let discovery_peers: Vec<_> = discovery_peers
            .iter()
            .map(|peer| (peer.node_id(), peer.bind_port()))
            .collect();
        let config = render_config(&RenderConfig {
            data_dir: data_dir.path().to_path_buf(),
            region,
            bind_port: ports.quic.port(),
            admin_port: ports.admin.port(),
            metrics_port: ports.metrics.port(),
            rpc_url: &rpc_url,
            keystore: &keystore,
            cache_dir: &cache_dir,
            origin_dir: origin_dir.path(),
            namespace,
            extra_namespaces: serving.extra_namespaces,
            chain_id: chain.chain_id(),
            addrs: ContractAddrs {
                payment_pool: serving.payment_pool,
                ..chain.addrs()
            },
            node_to_node_pull_through,
            discovery_peers: &discovery_peers,
        });
        let config_path = data_dir.path().join("node.toml");
        std::fs::write(&config_path, config).context("write node config")?;

        // The daemon's boot snapshots pin their reads below the head, so mine
        // past that margin: it sees this operator's onboarding and every seat,
        // and registration the journey made before it.
        crate::time::mine_past_snapshot_margin(chain.admin()).await?;
        let log = DaemonLog::default();
        let child = spawn_daemon(&config_path, data_dir.path(), &log)?;

        let fixture = Self {
            chain: chain.admin().clone(),
            child: NodeGuard(std::sync::Mutex::new(child)),
            data_dir,
            origin_dir,
            operator,
            operator_addr,
            node_id,
            admin_url: format!("http://{}", ports.admin.addr()),
            ports,
            config_path,
            log,
        };
        fixture
            .wait_healthy(Duration::from_secs(30))
            .await
            .context("node never became healthy")?;
        Ok((fixture, hashes))
    }

    /// Restart the daemon in place: kill the current `decdn-node` subprocess and
    /// respawn it against the same config + data dir (no re-onboarding — the
    /// operator is already on-chain), then wait until healthy. Proves persisted
    /// state (e.g. durable blacklist eviction via `evicted.log`) survives a
    /// restart. Uses `&self`: the child handle lives behind a
    /// `Mutex`, so the swap needs no exclusive borrow. A daemon halted by
    /// [`Self::stop`] is respawned.
    pub async fn restart(&self) -> anyhow::Result<()> {
        crate::time::mine_past_snapshot_margin(&self.chain).await?;
        self.respawn_child()?;
        self.wait_healthy(Duration::from_secs(30))
            .await
            .context("node never became healthy after restart")
    }

    /// Kill the daemon and reap it, leaving the config and data dir in place for
    /// a later [`Self::restart`].
    ///
    /// While stopped, the admin RPC is down and the operator key sends nothing,
    /// so a journey can send transactions from [`Self::operator`] without racing
    /// the daemon's own nonce.
    pub fn stop(&self) -> anyhow::Result<()> {
        let mut child = self.child.0.lock().unwrap_or_else(PoisonError::into_inner);
        // `kill` answers `Ok` for a child that already exited, so an error here is
        // a live process `wait` would block on.
        child.kill().context("kill decdn-node")?;
        child.wait().context("reap stopped decdn-node")?;
        Ok(())
    }

    /// Send the daemon SIGTERM — the signal `systemctl stop` sends — and wait up
    /// to `timeout` for it to exit, returning its exit status and how long it
    /// took.
    ///
    /// Unlike [`Self::stop`], this runs the daemon's graceful shutdown: the
    /// router close, the final redeem sweep, the lane-store and receipt flushes,
    /// and the cache close. A daemon still running at `timeout` is killed and
    /// reaped, and the call fails with the daemon's last log lines, so a hung
    /// shutdown fails the journey instead of leaking the process. A daemon
    /// stopped here is respawned by [`Self::restart`].
    ///
    /// It returns only once the log capture has read both pipes to EOF, so a
    /// [`Self::log_line`] after it sees every line the shutdown wrote.
    pub async fn terminate(
        &self,
        timeout: Duration,
    ) -> anyhow::Result<(std::process::ExitStatus, Duration)> {
        let pid = {
            let child = self.child.0.lock().unwrap_or_else(PoisonError::into_inner);
            i32::try_from(child.id()).context("decdn-node pid does not fit a pid_t")?
        };
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGTERM,
        )
        .context("send SIGTERM to decdn-node")?;
        self.wait_for_exit(timeout, "SIGTERM").await
    }

    /// Point the daemon at the `PaymentPool` at `payment_pool` and at
    /// `discovery_peers` alone, then restart it: the operator's side of a
    /// `PaymentPool` redeploy. The config changes; the data dir — the buyer pool
    /// store, the seller lane store, and the cache — stays.
    pub async fn repoint_payment_pool(
        &self,
        payment_pool: Address,
        discovery_peers: &[&NodeFixture],
    ) -> anyhow::Result<()> {
        let peers: Vec<_> = discovery_peers
            .iter()
            .map(|peer| (peer.node_id(), peer.bind_port()))
            .collect();
        let config = std::fs::read_to_string(&self.config_path).context("read node config")?;
        let rewritten = rewrite_payment_pool(&config, payment_pool, &peers)?;
        std::fs::write(&self.config_path, rewritten).context("write node config")?;

        self.restart()
            .await
            .context("restart after PaymentPool repoint")
    }

    /// Point the config at the `PaymentPool` at `payment_pool`, leaving every
    /// other key — the discovery peers included — as it is. Only the config file
    /// changes: the running daemon keeps its old deployment until a
    /// [`Self::restart`] or [`Self::respawn_expecting_exit`] reads the new one.
    pub fn set_payment_pool_address(&self, payment_pool: Address) -> anyhow::Result<()> {
        let config = std::fs::read_to_string(&self.config_path).context("read node config")?;
        let rewritten = rewrite_payment_pool_address(&config, payment_pool)?;
        std::fs::write(&self.config_path, rewritten).context("write node config")
    }

    /// Kill the daemon, respawn it against the same config and data dir, and
    /// wait up to `timeout` for the new process to exit, returning its exit
    /// status.
    ///
    /// The daemon is expected to fail bring-up; a later [`Self::restart`]
    /// respawns it. Unlike [`Self::restart`], this never waits for health. A
    /// daemon still running at `timeout` is killed and reaped, and the call
    /// fails with the daemon's last log lines.
    ///
    /// It returns `Ok` only once the log capture has read both pipes to EOF, so
    /// a [`Self::log_line`] after it sees every line the failed bring-up wrote.
    pub async fn respawn_expecting_exit(
        &self,
        timeout: Duration,
    ) -> anyhow::Result<std::process::ExitStatus> {
        crate::time::mine_past_snapshot_margin(&self.chain).await?;
        self.respawn_child()?;
        let (status, _) = self.wait_for_exit(timeout, "its respawn").await?;
        Ok(status)
    }

    /// Kill and reap the current daemon, then spawn a new one against the same
    /// config and data dir. The guard lock is held only for this swap, never
    /// across an await. Reaping first means the old process has released its
    /// ports before the replacement binds them; a stopped daemon is already
    /// reaped, and `kill` and `wait` both answer `Ok` for it.
    fn respawn_child(&self) -> anyhow::Result<()> {
        let mut child = self.child.0.lock().unwrap_or_else(PoisonError::into_inner);
        child.kill().context("kill decdn-node before its respawn")?;
        child.wait().context("reap decdn-node before its respawn")?;
        *child = spawn_daemon(&self.config_path, self.data_dir.path(), &self.log)?;
        Ok(())
    }

    /// Poll the daemon until it exits, up to `timeout` after `event` (named in
    /// the timeout error), and return its exit status and how long it took.
    ///
    /// On exit it requires the log capture to read both pipes to EOF. A daemon
    /// still running at `timeout` is killed and reaped, its log drained, and
    /// the call fails with its last log lines; a failed kill is added to that
    /// error, not reported instead of it.
    async fn wait_for_exit(
        &self,
        timeout: Duration,
        event: &str,
    ) -> anyhow::Result<(std::process::ExitStatus, Duration)> {
        let started = tokio::time::Instant::now();
        loop {
            // The guard lock is held only for the non-blocking `try_wait`, never
            // across the sleep.
            let exited = {
                let mut child = self.child.0.lock().unwrap_or_else(PoisonError::into_inner);
                child.try_wait().context("poll decdn-node for exit")?
            };
            if let Some(status) = exited {
                let took = started.elapsed();
                anyhow::ensure!(
                    self.log.drained(LOG_DRAIN_TIMEOUT).await,
                    "decdn-node exited ({status}) but its log capture did not reach EOF \
                     within {LOG_DRAIN_TIMEOUT:?}, so its last lines may be missing"
                );
                return Ok((status, took));
            }
            if started.elapsed() >= timeout {
                let stopped = self.stop();
                let drained = self.log.drained(LOG_DRAIN_TIMEOUT).await;
                let mut message = format!(
                    "decdn-node did not exit within {timeout:?} of {event}; its last \
                     {LOG_TAIL_LINES} lines{}:\n{}",
                    if drained {
                        ""
                    } else {
                        " (log capture not drained)"
                    },
                    self.log.tail(LOG_TAIL_LINES)
                );
                if let Err(err) = stopped {
                    let _ = write!(message, "\nkilling it afterwards also failed: {err:#}");
                }
                anyhow::bail!(message);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The first line this daemon logged — across every spawn — that contains
    /// every one of `needles`, with ANSI styling removed. Requiring all needles
    /// on one line ties each field to the same event.
    ///
    /// Only events at or above the daemon's `RUST_LOG` filter are logged; the
    /// fixture sets it from `$DECDN_NODE_LOG`, else `warn`.
    #[must_use]
    pub fn log_line(&self, needles: &[&str]) -> Option<String> {
        let log = self.log.text.lock().unwrap_or_else(PoisonError::into_inner);
        line_with_all(&log, needles).map(str::to_owned)
    }

    /// Scrape the daemon's Prometheus endpoint and return the current value of a
    /// single unlabelled counter/gauge by name, or `0` if it is absent (a
    /// registered-but-never-incremented counter is reported as `0`).
    ///
    /// Because a **missing** metric reads as `0`, assert on this only as a
    /// *delta* (`after == before + 1`), never as an absolute (`== 0`): a typo'd
    /// or unregistered name returns `0` for both reads, so a delta assertion
    /// still fails loudly (`0 == 0 + 1`) whereas `assert_eq!(…, 0)` would pass
    /// vacuously. All reject counters are eagerly registered, so a correct name
    /// never actually hits the absent-reads-as-zero path.
    ///
    /// This reads a **per-reason** signal directly, which the wire protocol
    /// deliberately hides: `ServeRejectReason::wire_error` collapses seven
    /// distinct reject reasons onto one `StreamError::NotFound`, so an
    /// end-to-end refusal is otherwise indistinguishable from a plain cache miss
    /// (#1371). The counters bump *before* the network write, so a 0→1 step
    /// across a single fetch pins the refusal to its exact cause.
    ///
    /// Assert on a **delta** (`after == before + 1`), never an absolute value.
    /// Because a missing metric reads as `0`, a `0→1` delta catches a misspelled
    /// name (`0 == 0 + 1` fails), but an absence check `assert_eq!(scrape(X), 0)`
    /// would pass *vacuously* for a typo'd `X`. An absolute-value assertion is
    /// also unnecessary here: the reject counters are exposed-at-zero on a fresh
    /// registry, so a delta of 0 already proves non-increment.
    ///
    /// Values are summed across every matching sample; the integer part of each
    /// value is parsed (the Prometheus text format renders a `_total` counter
    /// without a fraction), so a metric that later gains labels still totals up.
    pub async fn scrape_metric(&self, name: &str) -> anyhow::Result<u64> {
        let url = self.metrics_url();
        let body = reqwest::get(&url)
            .await
            .with_context(|| format!("scrape {url}"))?
            .error_for_status()
            .context("metrics endpoint status")?
            .text()
            .await
            .context("read metrics body")?;
        let mut total: u64 = 0;
        for line in body.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // `metric_name value` or `metric_name{labels...} value`. Match the
            // series name up to the first `{` or whitespace.
            let series = line.split_whitespace().next().unwrap_or_default();
            let series_name = series.split('{').next().unwrap_or_default();
            if series_name != name {
                continue;
            }
            let value = line
                .rsplit_once(char::is_whitespace)
                .map_or_default(|(_, v)| v);
            // Counters render as bare integers; tolerate a `.0`-style fraction
            // by taking the integer part rather than pulling in float parsing.
            let integer_part = value.split('.').next().unwrap_or_default();
            total = total.saturating_add(
                integer_part
                    .parse::<u64>()
                    .with_context(|| format!("parse metric value {value:?} for {name}"))?,
            );
        }
        // A missing counter reads as 0 (registered-but-never-incremented), which
        // is exactly what a 0→1 assertion across the first refusal wants.
        Ok(total)
    }

    /// Build a loopback admin JSON-RPC client for this node, with the token
    /// its daemon wrote at its last start. A client does not outlive a
    /// [`Self::restart`]: the daemon then asks for a new token.
    pub fn admin_client(&self) -> anyhow::Result<HttpClient> {
        let token_file = AdminToken::path_in(self.data_dir.path());
        let token = AdminToken::read_from(&token_file)
            .with_context(|| format!("read the admin token at {}", token_file.display()))?;
        let mut headers = HeaderMap::new();
        headers.insert(
            TOKEN_HEADER,
            token.expose().parse().context("admin token header")?,
        );
        HttpClientBuilder::default()
            .request_timeout(Duration::from_secs(5))
            .set_headers(headers)
            .build(&self.admin_url)
            .with_context(|| format!("build admin client for {}", self.admin_url))
    }

    /// Poll `admin_v1_health` until this fixture's own daemon answers it, or
    /// `timeout` elapses. Fails fast if the daemon process exits before becoming
    /// healthy (e.g. bad config / port clash) rather than waiting out the full
    /// timeout.
    ///
    /// An answer counts only when its `node_id` is the key in this node's data
    /// dir, which is the key the daemon loads at startup. The admin port is
    /// picked free and then released before the daemon binds it, so another
    /// process's daemon can hold it first. That daemon answers health too, and
    /// a journey that trusted it would assert against the wrong node (a dry-run
    /// `evict` that reports `was_present: false` for a blob this node holds).
    /// Once this daemon answers, it owns the listener, so every later admin
    /// call reaches it.
    pub async fn wait_healthy(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        // Remember the last probe error so a persistent-but-alive failure mode
        // surfaces its cause instead of a bare "not healthy" timeout. Always
        // written before the deadline read below, so it starts uninitialized.
        let mut last_err: Option<String>;
        loop {
            match self.own_daemon_health().await {
                Ok(()) => return Ok(()),
                Err(e) => last_err = Some(format!("{e:#}")),
            }
            // Detect a daemon that died at startup. Scope the lock so the guard
            // is dropped before the `sleep().await` (never hold a std `Mutex`
            // across an await point).
            {
                let mut child = self
                    .child
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Ok(Some(status)) = child.try_wait() {
                    let cause = last_err.map_or_default(|e| format!(" (last probe error: {e})"));
                    anyhow::bail!(
                        "decdn-node exited prematurely before becoming healthy: {status}{cause}"
                    );
                }
            }
            if tokio::time::Instant::now() >= deadline {
                let cause = last_err.map_or_default(|e| format!(" (last probe error: {e})"));
                anyhow::bail!(
                    "admin RPC at {} not healthy within {timeout:?}{cause}",
                    self.admin_url
                );
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// One `admin_v1_health` probe that succeeds only when this fixture's daemon
    /// answers it. The expected key is read on each probe: a respawn after a key
    /// rotation loads whatever `node.secret` holds at that moment.
    async fn own_daemon_health(&self) -> anyhow::Result<()> {
        let expected = identity::load(self.data_dir.path())
            .context("read the node key the daemon loads")?
            .public();
        let health = self
            .admin_client()?
            .health()
            .await
            .context("admin_v1_health")?;
        ensure_health_from(&health, expected, &self.admin_url)
    }
}

/// Decode an `admin_v1_health` `node_id` (lowercase hex of the iroh key).
fn health_node_id(health: &HealthResponse) -> anyhow::Result<iroh::PublicKey> {
    let bytes: [u8; 32] = alloy::primitives::hex::decode(&health.node_id)
        .context("decode health node_id hex")?
        .try_into()
        .map_err(|_| anyhow::anyhow!("health node_id is not 32 bytes: {}", health.node_id))?;
    iroh::PublicKey::from_bytes(&bytes).with_context(|| {
        format!(
            "health node_id is not a valid ed25519 key: {}",
            health.node_id
        )
    })
}

/// Accept a health answer from `admin_url` only when it names `expected`. Any
/// other node on the port is a different daemon that holds the port.
fn ensure_health_from(
    health: &HealthResponse,
    expected: iroh::PublicKey,
    admin_url: &str,
) -> anyhow::Result<()> {
    let answered = health_node_id(health)?;
    anyhow::ensure!(
        answered == expected,
        "admin RPC at {admin_url} answered as node {answered}, not as this fixture's node \
         {expected}: another daemon holds the port"
    );
    Ok(())
}

/// The ports one daemon binds, held for its fixture's lifetime.
#[derive(Debug)]
struct NodePorts {
    /// The QUIC endpoint's UDP port, which the operator registers on-chain.
    quic: UdpPortClaim,
    /// The admin RPC listener.
    admin: PortReservation,
    /// The Prometheus `/metrics` listener. A journey scrapes it to read a
    /// per-reason reject counter directly (`scrape_metric`) rather than infer it
    /// from the collapsed wire `NotFound` (#1371).
    metrics: PortReservation,
}

impl NodePorts {
    fn new() -> anyhow::Result<Self> {
        Ok(Self {
            quic: UdpPortClaim::new().context("claim the QUIC port")?,
            admin: PortReservation::tcp().context("reserve the admin port")?,
            metrics: PortReservation::tcp().context("reserve the metrics port")?,
        })
    }
}

/// What a launched node serves against: the `PaymentPool` it binds to, and the
/// namespaces its origin root lists beside the one its operator is seated in.
struct Serving<'a> {
    /// The `PaymentPool` deployment the node serves, meters and redeems on.
    payment_pool: Address,
    /// Further namespaces the origin root lists.
    extra_namespaces: &'a [alloy::primitives::U256],
}

/// Inputs for [`render_config`]. Holds only the chain coordinates the template
/// needs (`chain_id` + contract `addrs`) rather than the whole
/// [`ChainFixture`], so the renderer is unit-testable without a live chain.
struct RenderConfig<'a> {
    data_dir: PathBuf,
    region: &'a str,
    bind_port: u16,
    admin_port: u16,
    metrics_port: u16,
    rpc_url: &'a str,
    keystore: &'a std::path::Path,
    cache_dir: &'a std::path::Path,
    origin_dir: &'a std::path::Path,
    /// The namespace the origin root serves: the one the operator is seated
    /// in.
    namespace: alloy::primitives::U256,
    /// Further namespaces the origin root serves, for a journey that requests
    /// its content in a namespace it creates itself.
    extra_namespaces: &'a [alloy::primitives::U256],
    chain_id: u64,
    addrs: ContractAddrs,
    node_to_node_pull_through: bool,
    discovery_peers: &'a [(iroh::PublicKey, u16)],
}

/// Render the daemon TOML config. Emits only the keys the fixture sets; the
/// daemon fills the rest from defaults. `receipt_poll_interval_ms` is dropped
/// to 500ms so redemptions land quickly against the local anvil.
fn render_config(c: &RenderConfig<'_>) -> String {
    let a = &c.addrs;
    // Path fields use single-quoted TOML *literal* strings so backslashes in a
    // Windows path (or any stray escape) round-trip verbatim. The other string
    // values are controlled (alpha-2 region, `http://127.0.0.1:port` RPC, hex
    // addresses) and stay double-quoted.
    let mut rendered = format!(
        r#"[identity]
data_dir = '{data_dir}'
region = "{region}"

[network]
bind_port = {bind_port}

[blockchain]
rpc_url = "{rpc_url}"
eth_keystore = '{keystore}'
chain_id = {chain_id}
payment_chains = [{{ rpc_url = "{rpc_url}", chain_id = {chain_id}, payment_pools = ["{payment_pool}"] }}]
operator_registry_address = "{operator_registry}"
content_blacklist_address = "{content_blacklist}"
# Small so a ledger mutation, or a scope transition with no ledger record
# (region ripening), is enforced within the test budget.
content_blacklist_poll_interval_sec = 2
publisher_registry_address = "{publisher_registry}"
origin_assignment_address = "{origin_assignment}"
receipt_poll_interval_ms = 500
redeem_threshold_micro_usdc = {REDEEM_THRESHOLD_MICRO_USDC}

[cache]
cache_dir = '{cache_dir}'
cache_size_mb = 4096
node_to_node_pull_through_enabled = {node_to_node_pull_through}
# The fixture always configures a `[cache.origin]` backend below (even a pull-
# through node's is an empty fs origin it never seeds), so the resolver's
# role-derived default (#1759) would otherwise make every fixture node
# origin-only. Pin it explicitly to the fixture's actual intent: a
# pull-through node exists to relay content it does not itself hold, so it
# opts back into relay; an own-origin node keeps the origin-only behavior its
# journeys were already written against.
relay_foreign_namespaces = {relay_foreign_namespaces}

[cache.origin]
kind = "fs"
path = '{origin_dir}'
namespaces = [{namespaces}]

[payment]
rate_per_mb = 10

[observability]
log_level = "warn"
log_format = "pretty"
admin_port = {admin_port}
metrics_port = {metrics_port}
metrics_bind = "127.0.0.1"
"#,
        data_dir = c.data_dir.display(),
        region = c.region,
        bind_port = c.bind_port,
        rpc_url = c.rpc_url,
        keystore = c.keystore.display(),
        chain_id = c.chain_id,
        payment_pool = a.payment_pool,
        operator_registry = a.operator_registry,
        content_blacklist = a.content_blacklist,
        publisher_registry = a.publisher_registry,
        origin_assignment = a.origin_assignment,
        cache_dir = c.cache_dir.display(),
        node_to_node_pull_through = c.node_to_node_pull_through,
        // A pull-through node's only purpose is relaying content it does not
        // itself hold, so it opts into relay explicitly; see the `[cache]`
        // comment above for why every fixture node must pin this rather than
        // rely on the resolver's role-derived default (#1759).
        relay_foreign_namespaces = c.node_to_node_pull_through,
        origin_dir = c.origin_dir.display(),
        namespaces = std::iter::once(c.namespace)
            .chain(c.extra_namespaces.iter().copied())
            .map(|ns| ns.to_string())
            .collect::<Vec<_>>()
            .join(", "),
        admin_port = c.admin_port,
        metrics_port = c.metrics_port,
    );
    for (node_id, port) in c.discovery_peers {
        let _ = write!(
            &mut rendered,
            "\n[network.discovery.peers.{node_id}]\naddrs = [\"127.0.0.1:{port}\"]\n"
        );
    }
    rendered
}

/// Rewrite the integer `[table] key` in a node TOML config, preserving every
/// other key. Backs [`NodeFixture::set_rate_per_mb`],
/// [`NodeFixture::set_buyer_working_deposit`] and
/// [`NodeFixture::set_pool_min_remaining_deposit`], and is separate from them so
/// its parse → mutate → `toml::to_string` round-trip is testable without a live
/// daemon (#1378): the serializer's `ValueAfterTable` hazard (a scalar written
/// after a sub-table in `[cache]`) is handled because each table gets its own
/// buffer, but a `toml` bump could silently break it — this is the
/// plain-`cargo nextest` guard, mirroring `render_config_emits_parseable_toml`.
fn rewrite_int(config: &str, table: &str, key: &str, value: u64) -> anyhow::Result<String> {
    let mut doc: toml::Table = config.parse().context("parse node config")?;
    let section = doc
        .get_mut(table)
        .and_then(toml::Value::as_table_mut)
        .ok_or_else(|| anyhow::anyhow!("node config has no [{table}] table"))?;
    section.insert(
        key.to_string(),
        toml::Value::Integer(
            i64::try_from(value).with_context(|| format!("{table}.{key} overflows i64"))?,
        ),
    );
    toml::to_string(&doc).context("render node config")
}

/// Rewrite the first payment chain's pool list in a node TOML config to
/// `[payment_pool]`, preserving every other key. Separate from
/// [`NodeFixture::set_payment_pool_address`] so its parse → mutate →
/// `toml::to_string` round-trip is testable without a live daemon, mirroring
/// [`rewrite_int`].
fn rewrite_payment_pool_address(config: &str, payment_pool: Address) -> anyhow::Result<String> {
    let mut doc: toml::Table = config.parse().context("parse node config")?;
    let chain = doc
        .get_mut("blockchain")
        .and_then(toml::Value::as_table_mut)
        .and_then(|blockchain| blockchain.get_mut("payment_chains"))
        .and_then(toml::Value::as_array_mut)
        .and_then(|chains| chains.first_mut())
        .and_then(toml::Value::as_table_mut)
        .ok_or_else(|| anyhow::anyhow!("node config names no payment chain"))?;
    chain.insert(
        "payment_pools".to_string(),
        toml::Value::Array(vec![toml::Value::String(payment_pool.to_string())]),
    );
    toml::to_string(&doc).context("render node config")
}

/// Rewrite the first payment chain's pool list (through
/// [`rewrite_payment_pool_address`]) and replace `[network.discovery.peers]`
/// with `discovery_peers` in a node TOML config, preserving every other key.
/// Separate from [`NodeFixture::repoint_payment_pool`] so its parse → mutate →
/// `toml::to_string` round-trip is testable without a live daemon, mirroring
/// [`rewrite_int`]. Peers take the `addrs = ["127.0.0.1:{port}"]` shape
/// [`render_config`] writes.
fn rewrite_payment_pool(
    config: &str,
    payment_pool: Address,
    discovery_peers: &[(iroh::PublicKey, u16)],
) -> anyhow::Result<String> {
    let repointed = rewrite_payment_pool_address(config, payment_pool)?;
    let mut doc: toml::Table = repointed.parse().context("parse node config")?;
    let network = doc
        .get_mut("network")
        .and_then(toml::Value::as_table_mut)
        .ok_or_else(|| anyhow::anyhow!("node config has no [network] table"))?;
    let peers: toml::Table = discovery_peers
        .iter()
        .map(|(node_id, port)| {
            let mut peer = toml::Table::new();
            peer.insert(
                "addrs".to_string(),
                toml::Value::Array(vec![toml::Value::String(format!("127.0.0.1:{port}"))]),
            );
            (node_id.to_string(), toml::Value::Table(peer))
        })
        .collect();
    let discovery = network
        .entry("discovery")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("node config [network.discovery] is not a table"))?;
    discovery.insert("peers".to_string(), toml::Value::Table(peers));
    toml::to_string(&doc).context("render node config")
}

/// How many trailing log lines a daemon-exit timeout reports.
const LOG_TAIL_LINES: usize = 20;

/// How long [`NodeFixture::terminate`] and [`NodeFixture::respawn_expecting_exit`]
/// wait, after the daemon exits, for its log capture to read both pipes to EOF.
/// A pipe closes the moment the process that holds it exits, so this only bounds
/// the reader threads' last few reads.
const LOG_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Everything every spawn of one daemon has written to stdout and stderr, line
/// by line, with ANSI styling removed. The daemon's log format styles field
/// names whenever colour is on (unless `NO_COLOR` is set), even when its output
/// is a pipe, so a raw line does not contain `name=value` verbatim.
#[derive(Debug, Clone, Default)]
struct DaemonLog {
    /// The captured lines.
    text: Arc<Mutex<String>>,
    /// The reader threads of the current spawn's pipes, kept so
    /// [`Self::drained`] can wait for them to reach EOF.
    readers: Arc<Mutex<Vec<std::thread::JoinHandle<()>>>>,
}

impl DaemonLog {
    /// Copy `pipe` to `echo` byte for byte, and append each line to the log,
    /// on a background thread that ends when the daemon closes the pipe. The
    /// echo keeps the daemon's output in the test process's own stdout or
    /// stderr, which nextest captures per test.
    ///
    /// A line cut short by a killed daemon gains a newline in the log, so it
    /// never runs into the next spawn's first line. A read failure ends the
    /// thread and leaves a line saying so, so a dead capture shows up in
    /// [`Self::tail`] rather than as silence.
    fn tee(
        &self,
        pipe: impl std::io::Read + Send + 'static,
        mut echo: impl std::io::Write + Send + 'static,
        name: &str,
    ) -> anyhow::Result<std::thread::JoinHandle<()>> {
        let log = self.clone();
        let stream = name.to_owned();
        std::thread::Builder::new()
            .name(format!("decdn-node-{name}-tee"))
            .spawn(move || {
                let mut reader = std::io::BufReader::new(pipe);
                let mut line = Vec::new();
                loop {
                    line.clear();
                    match reader.read_until(b'\n', &mut line) {
                        Ok(0) => break,
                        Ok(_) => {
                            let _ = echo.write_all(&line);
                            let _ = echo.flush();
                            let mut plain = strip_ansi(&line);
                            if !plain.ends_with('\n') {
                                plain.push('\n');
                            }
                            log.append(&plain);
                        }
                        Err(err) => {
                            log.append(&format!(
                                "[e2e] decdn-node {stream} log capture failed: {err}\n"
                            ));
                            break;
                        }
                    }
                }
            })
            .with_context(|| format!("spawn decdn-node {name} tee thread"))
    }

    /// Keep a reader thread from [`Self::tee`], so [`Self::drained`] waits for
    /// its pipe to close.
    fn track(&self, reader: std::thread::JoinHandle<()>) {
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(reader);
    }

    /// Wait until every tracked reader has read its pipe to EOF, so the log holds
    /// every line the daemon wrote before it exited, or until `timeout` elapses.
    /// Returns whether every reader finished.
    ///
    /// A daemon's exit does not order its last lines into the log: the readers
    /// run on their own threads and may still hold them. Only a closed pipe does.
    async fn drained(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let all_done = {
                let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
                readers.retain(|reader| !reader.is_finished());
                readers.is_empty()
            };
            if all_done {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn append(&self, text: &str) {
        self.text
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_str(text);
    }

    /// The last `lines` lines of the log.
    fn tail(&self, lines: usize) -> String {
        let log = self.text.lock().unwrap_or_else(PoisonError::into_inner);
        let all: Vec<&str> = log.lines().collect();
        all.get(all.len().saturating_sub(lines)..)
            .unwrap_or_default()
            .join("\n")
    }
}

/// `bytes` as text with every ANSI CSI sequence (`ESC [` … final byte in
/// `0x40..=0x7E`) removed. Any other ESC is removed on its own, and a CSI left
/// unterminated at a newline ends there, keeping the newline.
pub(crate) fn strip_ansi(bytes: &[u8]) -> String {
    let mut plain = Vec::with_capacity(bytes.len());
    let mut rest = bytes.iter().copied().peekable();
    while let Some(byte) = rest.next() {
        if byte != 0x1b {
            plain.push(byte);
            continue;
        }
        if rest.next_if_eq(&b'[').is_none() {
            continue;
        }
        while let Some(escaped) = rest.next_if(|&b| b != b'\n') {
            if (0x40..=0x7e).contains(&escaped) {
                break;
            }
        }
    }
    String::from_utf8_lossy(&plain).into_owned()
}

/// The first line of `log` that contains every one of `needles`.
fn line_with_all<'a>(log: &'a str, needles: &[&str]) -> Option<&'a str> {
    log.lines()
        .find(|line| needles.iter().all(|needle| line.contains(needle)))
}

/// How much of the outboard a seeded `.meta` carries.
#[derive(Debug, Clone, Copy)]
enum OutboardCut {
    /// The whole outboard: a servable publish.
    Whole,
    /// All but its last byte: a broken publish whose outboard read faults.
    Short,
}

/// The key of the one source the seed functions write for `hash`.
fn origin_source_key(hash: &Hash) -> String {
    format!("blobs/{}", hash.to_hex())
}

/// The path of the `/`-separated `key` under `root`.
fn origin_key_path(root: &std::path::Path, key: &str) -> PathBuf {
    key.split('/')
        .fold(root.to_path_buf(), |p, seg| p.join(seg))
}

/// Write `blob` at `blobs/{hex}` under the filesystem origin `root` with its
/// `.decdn/{hh}/{hex}.meta`, as `decdn origin index` writes it: one source,
/// fingerprinted by its size and mtime, the size proof and the outboard as
/// `cut` says. Returns the blob's hash.
fn write_fs_origin_blob(
    root: &std::path::Path,
    blob: &[u8],
    cut: OutboardCut,
) -> anyhow::Result<Hash> {
    let hash = Hash::new(blob);
    let source_key = origin_source_key(&hash);
    let source = origin_key_path(root, &source_key);
    std::fs::create_dir_all(source.parent().context("source has a parent")?)
        .context("create origin source dir")?;
    std::fs::write(&source, blob).context("write origin blob")?;
    let mtime_ns = std::fs::metadata(&source)
        .and_then(|m| m.modified())
        .context("stat origin blob")?
        .duration_since(std::time::UNIX_EPOCH)
        .context("origin blob mtime before the epoch")?
        .as_nanos();
    let size = u64::try_from(blob.len()).context("blob length")?;
    let encoded = decdn_bao_range::encode_outboard(blob, size).context("encode origin blob")?;
    let header = decdn_bao_range::MetaHeader {
        size,
        size_proof: encoded.size_proof.clone(),
        sources: vec![decdn_bao_range::Source {
            path: decdn_bao_range::SourcePath::new(&source_key)?,
            fingerprint: decdn_bao_range::Fingerprint {
                size,
                version: decdn_bao_range::Version::MtimeNs(
                    u64::try_from(mtime_ns).context("mtime overflows u64")?,
                ),
            },
        }],
    };
    let outboard = match cut {
        OutboardCut::Whole => encoded.outboard.as_slice(),
        OutboardCut::Short => {
            let short = encoded.outboard.len().checked_sub(1).context(
                "a blob of one chunk group has an empty outboard, which cannot be cut short",
            )?;
            encoded.outboard.get(..short).context("outboard prefix")?
        }
    };
    let meta = decdn_bao_range::encode_meta(&header, outboard).context("encode origin `.meta`")?;
    let meta_path = origin_key_path(root, &decdn_bao_range::meta_key(&encoded.hash_hex));
    std::fs::create_dir_all(meta_path.parent().context("`.meta` has a parent")?)
        .context("create origin `.meta` dir")?;
    std::fs::write(&meta_path, meta).context("write origin `.meta`")?;
    Ok(hash)
}

/// Locate the built `decdn-node` binary relative to the current test executable
/// (`target/<profile>/decdn-node`), falling back to `DECDN_NODE_BIN`.
fn decdn_node_bin() -> anyhow::Result<PathBuf> {
    let overridden = std::env::var_os("DECDN_NODE_BIN");
    let bin = if let Some(p) = &overridden {
        // Tilde-expanded like `cli::decdn_cli_bin`, matching how the production
        // CLI treats every user-supplied path.
        decdn_common::cli::common::expand_tilde(std::path::Path::new(p))
    } else {
        crate::cli::profile_dir()?.join(if cfg!(windows) {
            "decdn-node.exe"
        } else {
            "decdn-node"
        })
    };
    // Check both branches, so a stale `DECDN_NODE_BIN` fails here rather than as
    // a bare "No such file or directory" at spawn time, and report the path
    // absolute since a relative override resolves against the crate root
    // (mirrors `cli::decdn_cli_bin`).
    anyhow::ensure!(
        bin.exists(),
        "decdn-node binary not found at {}{}",
        std::path::absolute(&bin)
            .unwrap_or_else(|_| bin.clone())
            .display(),
        if overridden.is_some() {
            " (from DECDN_NODE_BIN — stale or misspelled?)"
        } else {
            "; run `cargo build -p decdn-node` first (or set DECDN_NODE_BIN)"
        }
    );
    Ok(bin)
}

/// Spawn `decdn-node run --config <config_path>` with the fixture's test
/// keystore password and log level, hermetically, teeing its stdout and stderr
/// into `log`. Shared by [`NodeFixture::launch`] and [`NodeFixture::restart`].
///
/// `home` is taken explicitly rather than derived from `config_path`'s parent:
/// the two coincide today only because the config is written *inside* the data
/// dir, and `Path::parent` answers `Some("")` for a bare filename — an empty
/// `HOME` that `dirs` resolves back to the developer's real home. The daemon's
/// explicit `--config` already keeps it off `~/.decdn/node.toml`; the isolation
/// here covers the `DECDN_*` env namespace (which outranks the config) and any
/// path the config leaves to a `$HOME`-derived default (#1332).
fn spawn_daemon(
    config_path: &std::path::Path,
    home: &std::path::Path,
    log: &DaemonLog,
) -> anyhow::Result<Child> {
    let decoy = write_password_decoy(home)?;
    let mut child = crate::cli::hermetic_command(decdn_node_bin()?, home, KEYSTORE_PASSWORD)?
        // Set after `hermetic_command`, which strips the whole `DECDN_*`
        // namespace before seeding its own entries.
        .env("DECDN_KEYSTORE_PASSWORD_FILE", &decoy)
        .arg("--config")
        .arg(config_path)
        .arg("run")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawn decdn-node")?;
    // The tee threads are detached: each ends when this child's pipe closes.
    let teed = match (child.stdout.take(), child.stderr.take()) {
        (Some(stdout), Some(stderr)) => log
            .tee(stdout, std::io::stdout(), "stdout")
            .and_then(|out| {
                log.track(out);
                log.tee(stderr, std::io::stderr(), "stderr")
            })
            .map(|err| log.track(err)),
        _ => Err(anyhow::anyhow!("decdn-node spawned without piped stdio")),
    };
    if let Err(err) = teed {
        // No caller holds the child yet, so nothing else would reap it.
        let _ = child.kill();
        let _ = child.wait();
        return Err(err);
    }
    Ok(child)
}

/// Write a password file holding the WRONG password, for the daemon to reach
/// through `DECDN_KEYSTORE_PASSWORD_FILE`.
///
/// Both password sources are then present with different values, so the
/// keystore decrypts only if the env var outranks the file. That makes every
/// launch in this fixture a precedence assertion at the real
/// `runtime::load_eth_signer` call site: swap the two entries and bring-up
/// fails on a decrypt error instead of booting on the wrong source. Unit tests
/// pin the order inside `eth_identity::standard_sources`; nothing else pins
/// that the daemon consumes that list rather than one of its own.
fn write_password_decoy(home: &std::path::Path) -> anyhow::Result<PathBuf> {
    let path = home.join("wrong-keystore.pass");
    std::fs::write(&path, "not-the-keystore-password")
        .with_context(|| format!("write decoy password file {}", path.display()))?;
    Ok(path)
}

/// Seat `operator` as an origin of a fresh namespace owned by a new vetted
/// publisher, and return the namespace. A node serves a hash only while it
/// holds a live origin attestation for it (ADR 022 § Origin Attestation), so a
/// fixture node needs a seat to attest the content its own fs backend holds.
async fn seat_in_fresh_namespace(
    chain: &ChainFixture,
    operator: Address,
) -> anyhow::Result<alloy::primitives::U256> {
    let publisher = PrivateKeySigner::random();
    chain.vet_publisher(publisher.address()).await?;
    let namespace = chain.create_namespace(&publisher).await?;
    chain.add_origin(&publisher, namespace, operator).await?;
    Ok(namespace)
}

/// The namespace a fixture origin root lists when its operator holds no seat:
/// config needs a positive id, and no request names it.
const UNSEATED_NAMESPACE: u64 = 1;

/// Put the operator in the on-chain state a launch asks for: fully onboarded
/// and seated as an origin of a fresh namespace, or bare with gas only.
/// Returns the namespace the operator is seated in, or
/// [`UNSEATED_NAMESPACE`] for a bare operator.
///
/// A free function rather than inline in `launch_configured` so that method
/// stays inside the workspace's 100-line clippy ceiling.
///
/// The bare arm funds gas and NOTHING else, deliberately. The operator must be
/// able to SEND the onboarding transactions, but must not already hold the TOKEN
/// for them — a journey that drives `decdn setup` funds that itself, so the
/// command's funding pre-flight has a real step to clear rather than a
/// pre-satisfied one (#1030).
async fn provision_on_chain(
    chain: &ChainFixture,
    operator: &PrivateKeySigner,
    node_secret: &iroh::SecretKey,
    region: &str,
    multiaddr: &str,
    onboard: bool,
) -> anyhow::Result<alloy::primitives::U256> {
    if onboard {
        chain
            .onboard_operator(operator, node_secret, region, multiaddr)
            .await
            .context("onboard operator on-chain")?;
        seat_in_fresh_namespace(chain, operator.address())
            .await
            .context("seat the operator as an origin")
    } else {
        chain
            .fund_eth(operator.address(), 100)
            .await
            .context("fund a bare operator's gas")?;
        Ok(alloy::primitives::U256::from(UNSEATED_NAMESPACE))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
