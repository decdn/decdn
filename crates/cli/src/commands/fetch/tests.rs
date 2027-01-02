use super::*;
use alloy::primitives::{Address, B256};
use alloy::signers::local::PrivateKeySigner;
use decdn_client::NoSourceHasBlob;
use decdn_client::ProvenSize;
use decdn_client::bundle::parse_hash;
use decdn_common::config::DEFAULT_CHAIN_ID;
use decdn_incentive::eth_identity;
use decdn_incentive::operator_registry_domain;
use std::assert_matches;
use std::future::pending;

fn common() -> cli::ClientFetchArgs {
    cli::ClientFetchArgs {
        node_id: Some("n".into()),
        rediscover: false,
        addr: None,
        relay_url: None,
        governance: cli::GovernanceChainArgs::default(),
        payment: cli::PoolSelectArgs::default(),
        operator_registry_address: None,
        region: None,
        proxy_warming: false,
        proxy_warming_rtt_threshold_ms: 150,
        proxy_warming_margin_ms: 30,
        max_sources: 4,
        min_throughput_bps: None,
        give_up_after_secs: None,
        keystore: None,
        keystore_password_file: None,
        data_dir: Some(PathBuf::from("/tmp/d")),
        working_deposit_micro_usdc: None,
        max_blob_mb: Some(1024),
        max_rate_per_mb: decdn_common::config::DEFAULT_MAX_RATE_PER_MB,
        pay_ahead_cap: 640,
        pay_ahead_divisor: 2,
        loss_weight: 20,
        timeout_ms: 3_600_000,
        capability: None,
        capability_file: None,
    }
}

fn config(body: &str) -> FileConfig {
    toml::from_str(body).expect("parse test config")
}

/// The password file is CLI/env-only — absent unless the operator passes
/// the flag, and carried through verbatim when they do. An absolute path
/// keeps the assertion off the ambient `$HOME` that `expand_tilde` reads.
#[test]
fn keystore_password_file_flows_through_and_defaults_to_none() {
    let file = config(
        "[blockchain]\nrpc_url = \"http://config:8545\"\n\
         payment_chains = [{ rpc_url = \"http://config:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\n\
         operator_registry_address = \"0x4444444444444444444444444444444444444444\"\n",
    );
    assert!(
        resolve_chain(&common(), &file)
            .unwrap()
            .keystore_password_file
            .is_none()
    );

    let mut a = common();
    a.keystore_password_file = Some(PathBuf::from("/abs/pw.txt"));
    assert_eq!(
        resolve_chain(&a, &file).unwrap().keystore_password_file,
        Some(PathBuf::from("/abs/pw.txt"))
    );
}

/// The origin fallback reads the config's `OriginAssignment`. It is optional:
/// absent or empty leaves the fallback out, and a zero address is refused.
#[test]
fn the_origin_assignment_address_is_optional() {
    let resolved = |line: &str| {
        let file = config(&format!(
            "[blockchain]\nrpc_url = \"http://config:8545\"\n\
             payment_chains = [{{ rpc_url = \"http://config:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }}]\n\
             operator_registry_address = \"0x4444444444444444444444444444444444444444\"\n{line}\n"
        ));
        resolve_chain(&common(), &file).map(|r| r.config.governance.origin_assignment)
    };
    assert_eq!(resolved("").unwrap(), None);
    assert_eq!(resolved("origin_assignment_address = \"\"").unwrap(), None);
    assert_eq!(
        resolved("origin_assignment_address = \"0x5555555555555555555555555555555555555555\"")
            .unwrap(),
        Some(Address::repeat_byte(0x55))
    );
    let zero =
        resolved("origin_assignment_address = \"0x0000000000000000000000000000000000000000\"");
    assert!(
        zero.unwrap_err()
            .to_string()
            .contains("origin_assignment_address")
    );
}

/// `-o -` streams to stdout; every other path — including a file literally
/// named `-` addressed as `./-` — writes to disk. Only the exact single-dash
/// output selects the stdout stream (#1848 4b).
#[test]
fn dash_output_selects_the_stdout_stream() {
    assert!(wants_stdout(Path::new("-")));
    assert!(!wants_stdout(Path::new("./-")));
    assert!(!wants_stdout(Path::new("-.bin")));
    assert!(!wants_stdout(Path::new("out.bin")));
}

/// A stdout stream that failed because the fetch gave up ends with the
/// fetch's typed `GaveUp`, not the reader's message, so it exits 75; with
/// no fetch error, the read or write error stands.
#[test]
fn a_stdout_give_up_keeps_its_type() {
    let gave_up = decdn_client::GaveUp {
        idle: Duration::from_mins(10),
    };
    let read_err = anyhow::anyhow!("read verified stream: stream fetch failed: {gave_up}");
    let err = stream_error(read_err, Some(anyhow::Error::new(gave_up)));
    assert_eq!(err.downcast_ref::<decdn_client::GaveUp>(), Some(&gave_up));

    let write_err = stream_error(anyhow::anyhow!("write to stdout: broken pipe"), None);
    assert!(write_err.downcast_ref::<decdn_client::GaveUp>().is_none());
    assert!(write_err.to_string().contains("broken pipe"));
}

/// `copy_verified` drains every byte to the sink in order, reports `0`
/// before the first read (a stream resumes nothing), and reports the final
/// cumulative position as the blob's total — the stdout stream's bar signal
/// (#1848 4b).
#[tokio::test]
async fn copy_verified_streams_all_bytes_and_reports_final_total() -> anyhow::Result<()> {
    let data = vec![7u8; 5000];
    let total = u64::try_from(data.len())?;
    let mut reader: &[u8] = &data;
    let mut sink: Vec<u8> = Vec::new();

    let positions = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&positions);
    let cb = move |pos: u64, _total: u64| {
        observed.lock().unwrap().push(pos);
    };
    let cb_ref: &dyn Fn(u64, u64) = &cb;

    let drained = copy_verified(&mut reader, &mut sink, total, Some(cb_ref)).await?;

    assert_eq!(drained, total, "every byte is drained");
    assert_eq!(sink, data, "the sink receives the bytes in order");
    let positions = positions.lock().unwrap();
    assert_eq!(positions.first(), Some(&0), "the first report is no byte");
    assert_eq!(
        positions.last(),
        Some(&total),
        "the final progress report reaches the blob's total"
    );
    Ok(())
}

fn ctx() -> PoolContext {
    PoolContext {
        pool_id: B256::ZERO,
        provider: Address::ZERO,
        deposit: U256::ZERO,
        client_signer: Arc::new(PrivateKeySigner::random()),
        voucher_domain: operator_registry_domain(1, Address::ZERO),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: None,
        capability: None,
        paid_reader: None,
    }
}

/// The refusal these tests annotate, built the way the fetch path builds it: the typed
/// `UpstreamRefused` sentinel (#1144). Never hand-roll one with
/// `anyhow!("delivery refused: …")` — the annotation downcasts, so a look-alike string
/// would exercise nothing and pass against a hint that never fires in production.
fn refusal(error: StreamError) -> anyhow::Error {
    anyhow::Error::new(UpstreamRefused::mid_stream(error))
}

/// A delegated `SpendingCapExhausted` is reconnected to the owner-side remedy; the
/// delegate holds no wallet on the pool, so "top up / issue a capability for a new
/// signer key" is the fix.
#[test]
fn delegated_spending_cap_exhausted_gets_the_owner_remedy_hint() {
    let err = anyhow::Error::new(UpstreamVoucherRejected {
        reason: decdn_protocol::client::VoucherRejectReason::SpendingCapExhausted,
        bundle: None,
    });
    let annotated = super::annotate_delegated_exhaustion(err);
    assert!(
        annotated.to_string().contains("funding needed"),
        "expected the funding remedy, got: {annotated}"
    );
}

/// A drained signer names the remedy: a fresh capability, for a new signer key
/// or with larger terms for the same one (#2338), whether the fetch ended
/// "funding needed" or on a mid-stream `SignerCapExhausted`.
#[test]
fn delegated_drained_signer_gets_the_fresh_capability_remedy() {
    for err in [
        anyhow::Error::new(NoAffordableSource {
            deposit: U256::from(5u32),
        }),
        anyhow::Error::new(UpstreamVoucherRejected {
            reason: decdn_protocol::client::VoucherRejectReason::SignerCapExhausted,
            bundle: None,
        }),
    ] {
        let annotated = format!("{:#}", super::annotate_delegated_exhaustion(err));
        assert!(
            annotated.contains("funding needed")
                && annotated.contains("new signer key")
                && annotated.contains("same key that raises its cap or its expiry"),
            "expected the fresh-capability remedy, got: {annotated}"
        );
    }
}

/// The SDK's typed delegated stops render as the CLI's remedies: a capability
/// that no longer pays names a fresh one, and a pool that cannot pay
/// under a healthy capability names the owner's top-up.
#[test]
fn delegated_typed_funding_stops_render_their_remedies() {
    let pool = alloy::primitives::B256::repeat_byte(0x11);
    let exhausted = || {
        anyhow::Error::new(NoAffordableSource {
            deposit: U256::from(5u32),
        })
    };
    let new_capability = format!(
        "{:#}",
        super::annotate_delegated_exhaustion(exhausted().context(
            decdn_client::FundingNeeded::NewCapability {
                pool,
                cause: decdn_client::CapabilityCause::CapSpent,
            }
        ))
    );
    assert!(
        new_capability.contains("new signer key") && new_capability.contains("spent its cap"),
        "{new_capability}"
    );
    let publisher = format!(
        "{:#}",
        super::annotate_delegated_exhaustion(
            exhausted().context(decdn_client::FundingNeeded::PublisherPool { pool })
        )
    );
    assert!(
        publisher.contains(&format!("ask the owner of pool {pool} to top it up"))
            && publisher.contains("spent its cap elsewhere")
            && publisher.contains("a higher cap and no earlier expiry"),
        "{publisher}"
    );
}

/// Any error the delegated-exhaustion annotator does not name passes
/// through untouched.
#[test]
fn delegated_non_cap_error_is_untouched() {
    let annotated = super::annotate_delegated_exhaustion(anyhow::anyhow!("stalled"));
    assert_eq!(annotated.to_string(), "stalled");
}

/// A delegated `CapabilityExpired` rejection also gets the owner-remedy
/// hint: the delegate cannot mint itself a fresh capability either.
#[test]
fn delegated_capability_expired_gets_the_owner_remedy_hint() {
    let err = anyhow::Error::new(UpstreamVoucherRejected {
        reason: decdn_protocol::client::VoucherRejectReason::CapabilityExpired,
        bundle: None,
    });
    let annotated = super::annotate_delegated_exhaustion(err);
    assert!(
        annotated.to_string().contains("funding needed"),
        "expected the funding remedy, got: {annotated}"
    );
}

/// A delegated `PoolExhausted` rejection also gets the owner-remedy
/// hint: it is a pool-wide deposit shortfall, not this signer's cap.
#[test]
fn delegated_pool_exhausted_gets_the_owner_remedy_hint() {
    let err = anyhow::Error::new(UpstreamVoucherRejected {
        reason: decdn_protocol::client::VoucherRejectReason::PoolExhausted,
        bundle: None,
    });
    let annotated = super::annotate_delegated_exhaustion(err);
    assert!(
        annotated.to_string().contains("funding needed"),
        "expected the funding remedy, got: {annotated}"
    );
}

/// Every source saying `NotFound` ends the fetch as `NoSourceHasBlob`, with no
/// signed refusal left in the chain to read a quoted rate from, so it passes
/// through untouched.
#[test]
fn no_source_has_blob_is_untouched() {
    let annotated = annotate_cache_miss(anyhow::Error::new(NoSourceHasBlob), &ctx());
    assert_eq!(annotated.to_string(), NoSourceHasBlob.to_string());
    assert!(annotated.downcast_ref::<NoSourceHasBlob>().is_some());
}

/// A delegated fetch no provider's voucher fits names the owner-side remedy.
#[test]
fn delegated_no_affordable_source_gets_the_owner_remedy_hint() {
    let err = anyhow::Error::new(NoAffordableSource {
        deposit: U256::from(5u32),
    });
    let annotated = annotate_delegated_exhaustion(err);
    assert!(
        annotated
            .to_string()
            .contains("Ask the pool owner to top up"),
        "{annotated}"
    );
}

/// A mid-stream `NotFound` carries no signed refusal, so there is no quoted
/// rate to compare the deposit against: it passes through untouched.
#[test]
fn unsigned_notfound_refusal_is_untouched() {
    let err = refusal(StreamError::NotFound);
    let want = err.to_string();
    let annotated = annotate_cache_miss(err, &ctx());
    assert_eq!(annotated.to_string(), want);
}

/// An open-stage `error` refusal the node signed at `rate_per_mb`, built the
/// way the fetch path holds one: an `UpstreamRefused` whose `evidence()` is
/// the signed response.
fn signed_open(rate_per_mb: u64, error: StreamError) -> anyhow::Error {
    use decdn_incentive::stream_sig::StreamSigData;
    use decdn_protocol::client::{StreamResponse, StreamResponseBody};

    let body = StreamResponseBody {
        hash: [7; 32],
        ok: false,
        rate_per_mb,
        timestamp_us: 1_700_000_000_000_000,
    };
    let operator = PrivateKeySigner::random();
    let sig = StreamSigData::from_response_body(&body)
        .sign(&operator, &operator_registry_domain(1, Address::ZERO))
        .unwrap();
    let response = StreamResponse {
        body,
        operator_sig: sig.as_bytes().to_vec(),
    };
    anyhow::Error::new(UpstreamRefused::open_for_test(response, error))
}

/// [`signed_open`] for a `NotFound` refusal.
fn signed_notfound(rate_per_mb: u64) -> anyhow::Error {
    signed_open(rate_per_mb, StreamError::NotFound)
}

/// A pool context with `deposit − prior_amount` of headroom.
fn ctx_with_headroom(deposit: u64, prior_amount: u64) -> PoolContext {
    PoolContext {
        deposit: U256::from(deposit),
        prior_amount: U256::from(prior_amount),
        ..ctx()
    }
}

/// The branch the annotation exists for: a signed `NotFound` whose quoted
/// rate prices one chunk above what the pool has left. The node collapses
/// that refusal onto `NotFound`, so the context is the only place the
/// operator learns the deposit is the cause.
#[test]
fn signed_notfound_above_the_headroom_names_the_deposit() {
    let rate = 1_000;
    let estimate = min_payment(decdn_protocol::client::CHUNK_BYTES, rate);
    let headroom = estimate - U256::from(1u8);
    let deposit = 10_000u64;
    let prior = deposit - u64::try_from(headroom).unwrap();

    let err = signed_notfound(rate);
    let want_root = err.to_string();
    let annotated = annotate_cache_miss(err, &ctx_with_headroom(deposit, prior));
    let msg = annotated.to_string();
    assert!(
        msg.contains(&format!("remaining deposit ({headroom})")),
        "names the remaining deposit: {msg}"
    );
    assert!(msg.contains("--working-deposit-micro-usdc"), "{msg}");
    assert!(
        annotated.downcast_ref::<UpstreamRefused>().is_some(),
        "the typed refusal stays in the chain"
    );
    assert_eq!(annotated.root_cause().to_string(), want_root);
}

/// Enough headroom for the node's one-chunk reservation: the deposit is not
/// the cause, so the refusal passes through untouched.
#[test]
fn signed_notfound_within_the_headroom_is_untouched() {
    let rate = 1_000;
    let estimate = u64::try_from(min_payment(decdn_protocol::client::CHUNK_BYTES, rate)).unwrap();
    let err = signed_notfound(rate);
    let want = err.to_string();
    let annotated = annotate_cache_miss(err, &ctx_with_headroom(estimate, 0));
    assert_eq!(annotated.to_string(), want);
}

/// A zero quoted rate prices one chunk at 0, which even an empty pool covers,
/// so a free quote is never blamed on the deposit.
#[test]
fn signed_notfound_at_rate_zero_is_untouched() {
    assert_eq!(
        min_payment(decdn_protocol::client::CHUNK_BYTES, 0),
        U256::ZERO
    );
    let err = signed_notfound(0);
    let want = err.to_string();
    let annotated = annotate_cache_miss(err, &ctx_with_headroom(0, 0));
    assert_eq!(annotated.to_string(), want);
}

/// A signed open-stage refusal that is NOT `NotFound` is never annotated,
/// even when its quoted rate prices a chunk above an empty pool: the filter
/// on the refusal kind, not the headroom, is what passes it through.
#[test]
fn signed_non_notfound_refusal_is_untouched() {
    for error in [StreamError::Declined, StreamError::Unfunded] {
        let err = signed_open(1_000, error);
        let want = format!("{err:#}");
        let annotated = annotate_cache_miss(err, &ctx_with_headroom(0, 0));
        assert_eq!(format!("{annotated:#}"), want, "no context added");
    }
}

/// A refusal that is NOT `NotFound`, or a non-refusal failure, is never
/// annotated: a larger deposit cannot fix it.
#[test]
fn non_notfound_errors_are_untouched() {
    for err in [
        refusal(StreamError::Declined),
        refusal(StreamError::Unfunded),
        anyhow::anyhow!("connect failed: timed out"),
    ] {
        let want = err.to_string();
        let annotated = annotate_cache_miss(err, &ctx());
        assert_eq!(annotated.to_string(), want);
    }
}

#[test]
fn flags_override_config() {
    let mut c = common();
    c.governance.governance_rpc_url = Some("http://gov-flag:8545".into());
    c.governance.governance_chain_id = Some(99);
    let pp = "0x1111111111111111111111111111111111111111";
    c.payment.pool = Some(format!("eip155:421614:{pp}"));
    c.payment.pool_rpc_url = Some("http://flag:8545".into());
    c.operator_registry_address = Some("0x2222222222222222222222222222222222222222".into());
    let file = config(
        "[blockchain]\nrpc_url = \"http://config:8545\"\nchain_id = 1\npayment_chains = [{ rpc_url = \"http://config:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\noperator_registry_address = \"0x4444444444444444444444444444444444444444\"\n",
    );
    let r = resolve_chain(&c, &file).unwrap();
    assert_eq!(
        r.config.payment_pools.len(),
        1,
        "--pool pays through one pool"
    );
    let pool = r.config.first_pool().unwrap();
    assert_eq!(pool.rpc_url, "http://flag:8545");
    assert_eq!(pool.deployment.chain_id, 421_614);
    assert_eq!(pool.deployment.payment_pool, Address::from_str(pp).unwrap());
    assert_eq!(r.config.governance.chain_id, 99);
    assert_eq!(r.config.governance.rpc_url, "http://gov-flag:8545");
}

/// The registry and the signature domains live on the governance chain, so a
/// fetch needs its RPC: a payment chain's endpoint never stands in for it.
#[test]
fn the_governance_rpc_is_required() {
    let file = config(
        "[blockchain]\npayment_chains = [{ rpc_url = \"http://pay:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\noperator_registry_address = \"0x4444444444444444444444444444444444444444\"\n",
    );
    let err = resolve_chain(&common(), &file).expect_err("no governance rpc");
    assert!(err.to_string().contains("--governance-rpc-url"), "{err}");
    let mut c = common();
    c.governance.governance_rpc_url = Some("http://gov:8545".into());
    assert_eq!(
        resolve_chain(&c, &file).unwrap().config.governance.rpc_url,
        "http://gov:8545"
    );
}

/// The governance chain and each payment chain keep their own RPC endpoint
/// and chain id: registry reads and the `OperatorRegistry` domain use the
/// governance chain, vouchers each pool's payment chain.
#[test]
fn governance_and_payment_chains_stay_apart() {
    let file = config(
        "[blockchain]\nrpc_url = \"http://gov:8545\"\nchain_id = 11155111\n\
         operator_registry_address = \"0x5555555555555555555555555555555555555555\"\n\
         [[blockchain.payment_chains]]\nrpc_url = \"http://arb:8545\"\nchain_id = 421614\n\
         payment_pools = [\"0x3333333333333333333333333333333333333333\", \
         \"0x6666666666666666666666666666666666666666\"]\n\
         [[blockchain.payment_chains]]\nrpc_url = \"http://base:8545\"\nchain_id = 84532\n\
         payment_pools = [\"0x7777777777777777777777777777777777777777\"]\n",
    );
    let r = resolve_chain(&common(), &file).unwrap();
    assert_eq!(r.config.governance.rpc_url, "http://gov:8545");
    assert_eq!(r.config.governance.chain_id, 11_155_111);
    let pools: Vec<_> = r
        .config
        .payment_pools
        .iter()
        .map(|p| {
            (
                p.rpc_url.as_str(),
                p.deployment.chain_id,
                p.deployment.payment_pool,
            )
        })
        .collect();
    assert_eq!(
        pools,
        vec![
            ("http://arb:8545", 421_614, Address::repeat_byte(0x33)),
            ("http://arb:8545", 421_614, Address::repeat_byte(0x66)),
            ("http://base:8545", 84_532, Address::repeat_byte(0x77)),
        ]
    );
}

#[test]
fn config_fills_unset_flags_and_defaults() {
    let file = config(
        "[blockchain]\nrpc_url = \"http://config:8545\"\npayment_chains = [{ rpc_url = \"http://config:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\noperator_registry_address = \"0x4444444444444444444444444444444444444444\"\nbuyer_working_deposit_micro_usdc = 5000000\n",
    );
    let r = resolve_chain(&common(), &file).unwrap();
    assert_eq!(r.config.first_pool().unwrap().rpc_url, "http://config:8545");
    // chain_id absent everywhere → default.
    assert_eq!(r.config.governance.chain_id, DEFAULT_CHAIN_ID);
    assert_eq!(r.working_deposit, U256::from(5_000_000u64));
    // keystore defaults under the data dir.
    assert_eq!(
        r.keystore,
        eth_identity::keystore_path(&PathBuf::from("/tmp/d"))
    );
}

/// `resolve_chain` must enforce the same deposit invariant the daemon
/// resolver does. It reads the raw `[blockchain]` table plus the
/// CLI flags rather than going through `resolve_blockchain_into`, so without
/// its own check `decdn get` would accept a config file that
/// `decdn config validate` rejects — a validator that does not validate what
/// actually runs — and `--working-deposit-micro-usdc 0` would reach the chain
/// and surface as an opaque `openPool` `ZeroAmount` revert.
#[test]
fn resolve_chain_rejects_deposits_the_daemon_resolver_would_reject() {
    let base = "[blockchain]\nrpc_url = \"http://config:8545\"\npayment_chains = [{ rpc_url = \"http://config:8545\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\noperator_registry_address = \"0x4444444444444444444444444444444444444444\"\n";

    // A zero working deposit can never open a pool.
    let err = resolve_chain(
        &common(),
        &config(&format!("{base}buyer_working_deposit_micro_usdc = 0\n")),
    )
    .expect_err("a zero working deposit must be refused at resolve time");
    assert!(
        err.to_string().contains("buyer_working_deposit_micro_usdc"),
        "the error must name the offending field; got: {err}"
    );
}

/// A usable rate renders as a human `X/s`; a sub-1-byte/s rate (no data yet,
/// or a stall) and any non-finite value both render as `--`.
#[test]
fn fmt_rate_shows_human_units_and_placeholder_below_one() {
    assert!(fmt_rate(2.0 * 1024.0 * 1024.0).ends_with("/s"));
    assert!(fmt_rate(2.0 * 1024.0 * 1024.0).contains("MiB"));
    assert_eq!(fmt_rate(0.0), "--");
    assert_eq!(fmt_rate(0.4), "--");
    assert_eq!(fmt_rate(f64::NAN), "--");
    assert_eq!(fmt_rate(f64::INFINITY), "--");
}

/// ETA divides remaining bytes by the smoothed rate; below a usable rate it
/// reports `ETA --` rather than a divide-by-tiny blow-up, and a huge
/// projection is clamped so `Duration::from_secs_f64` cannot overflow.
#[test]
fn fmt_eta_projects_and_guards_low_rate() {
    assert_eq!(fmt_eta(10 << 20, 0.0), "ETA --");
    assert_eq!(fmt_eta(10 << 20, 0.9), "ETA --");
    assert!(fmt_eta(10 << 20, 10.0 * 1024.0 * 1024.0).starts_with("ETA "));
    // A near-zero rate with bytes left must not panic on the clamp path.
    let _ = fmt_eta(u64::MAX, 1.0);
}

/// The summary measures elapsed and bytes-moved from the FIRST observed
/// sample, not the final position — so a resumed fetch that began at a
/// non-zero `base_present` reports only what this run actually transferred.
#[test]
fn summary_reports_delta_from_first_sample_not_absolute_position() {
    let t0 = Instant::now();
    let state = SpeedState {
        // Resumed at 40 MiB already present, ran for 2s to 60 MiB.
        started: Some((t0, 40 << 20)),
        last: Some((t0 + Duration::from_secs(2), 60 << 20)),
        ewma_bps: None,
    };
    let meter = DeliveryMeter {
        state: Arc::new(Mutex::new(state)),
    };
    let (elapsed, moved) = meter
        .summary()
        .expect("a delivered sample yields a summary");
    assert_eq!(elapsed, Duration::from_secs(2));
    assert_eq!(
        moved,
        20 << 20,
        "only this run's 20 MiB, not the 60 MiB total"
    );
}

/// No delivery ever observed (a failure before the first byte) yields no
/// summary, so the caller falls back to the bare byte/output line.
#[test]
fn summary_is_none_before_any_delivery() {
    let meter = DeliveryMeter {
        state: Arc::new(Mutex::new(SpeedState::default())),
    };
    assert!(meter.summary().is_none());
}

fn replacement(closed: u8, opened: u8) -> PoolReplaced {
    PoolReplaced {
        closed: B256::repeat_byte(closed),
        opened: B256::repeat_byte(opened),
    }
}

/// A pass that a funding recovery step ended by opening a new pool runs the
/// remaining work again, once. A second replacement in the same command ends
/// it "funding needed"; a pass that ends any other way ends the command.
#[test]
fn a_replaced_pool_runs_the_work_again_at_most_once() {
    let mut replaced = None;
    let first = replacement(1, 2);
    assert!(
        next_pass(Err(anyhow::Error::new(first)), &mut replaced, false).is_none(),
        "the first replacement runs the work again"
    );
    assert_eq!(replaced, Some(first));

    let err = next_pass(
        Err(anyhow::Error::new(replacement(2, 3))),
        &mut replaced,
        false,
    )
    .expect("a second replacement ends the command")
    .expect_err("it ends funding needed");
    assert!(
        format!("{err:#}").contains("accepts no more funds either"),
        "{err:#}"
    );

    let mut replaced = Some(first);
    assert_matches!(
        next_pass(Ok(()), &mut replaced, false),
        Some(Ok(())),
        "the second pass completes"
    );
    let mut replaced = None;
    let err = next_pass(Err(anyhow::anyhow!("not found")), &mut replaced, false)
        .expect("any other end ends the command")
        .expect_err("with its own error");
    assert_eq!(format!("{err}"), "not found");
    assert_eq!(replaced, None);
}

/// #2519: a late lane build's escrow folded over the `PoolReplaced` that
/// ended the pass leaves the replacement only as text (`fold_late_escrow`,
/// whose shape the bundle engine's tests pin). The escrow error ends the
/// command with no second pass; the gate still lists the replacement for the
/// command to name.
#[test]
fn a_replacement_under_a_late_escrow_runs_nothing_again() {
    let new = replacement(1, 2);
    let mut replaced = None;
    let err = next_pass(
        Err(
            anyhow::anyhow!("a lane build may have escrowed USDC no record credits")
                .context(format!("the fetch failed ({new})")),
        ),
        &mut replaced,
        false,
    )
    .expect("an escrow error runs nothing again")
    .expect_err("it ends the command");
    assert!(
        !format!("{err:#}").contains("now the current pool"),
        "{err:#}"
    );
    assert_eq!(replaced, None);
}

/// A stream to stdout never runs again: the bytes it wrote cannot be taken
/// back. Its replacement ends the command and names the new pool.
#[test]
fn a_stdout_stream_names_the_new_pool_and_does_not_run_again() {
    let mut replaced = None;
    let err = next_pass(
        Err(anyhow::Error::new(replacement(1, 2))),
        &mut replaced,
        true,
    )
    .expect("a stdout stream ends the command")
    .expect_err("with the replacement");
    assert!(
        format!("{err:#}").contains(&B256::repeat_byte(2).to_string()),
        "{err:#}"
    );
    assert_eq!(replaced, None);
}

/// A self-owned pool no provider's voucher fits names the top-up command
/// with the pool id; any other error passes through.
#[test]
fn a_self_owned_pool_no_voucher_fits_names_the_top_up_command() {
    let pool = B256::repeat_byte(7);
    let err = anyhow::Error::new(NoAffordableSource {
        deposit: U256::from(5u32),
    });
    let hinted = format!("{:#}", with_top_up_hint(err, Some(pool)));
    assert!(
        hinted.contains(&format!(
            "decdn pool top-up --pool-id {pool} --amount-micro-usdc"
        )),
        "{hinted}"
    );
    for part in [
        "raise `--working-deposit-micro-usdc`",
        "`blockchain.buyer_working_deposit_micro_usdc`",
        "for example to 2000000 (2 USDC)",
        "at least 1.25 times the sum of a node's reserve",
        "and the price of one MiB",
    ] {
        assert!(
            hinted.contains(part),
            "a working deposit that is too small needs more than one top-up: {hinted}"
        );
    }
    let other = with_top_up_hint(anyhow::anyhow!("reset"), Some(pool));
    assert_eq!(other.to_string(), "reset");
}

/// A step that failed on a wallet short of USDC names the top-up command only:
/// a larger working deposit needs more USDC.
#[test]
fn a_wallet_short_of_usdc_is_not_told_to_raise_the_working_deposit() {
    let pool = B256::repeat_byte(7);
    let err = anyhow::Error::new(NoAffordableSource {
        deposit: U256::from(5u32),
    })
    .context(WalletShortfall);
    let hinted = format!("{:#}", with_top_up_hint(err, Some(pool)));
    assert!(hinted.contains("decdn pool top-up --pool-id"), "{hinted}");
    assert!(!hinted.contains("working-deposit"), "{hinted}");
}

/// A fetch that only the price limit stops names the flag and the value that
/// lets it go on, whoever pays.
#[test]
fn a_price_above_the_limit_names_the_flag_that_accepts_it() {
    for delegated in [false, true] {
        let at = FaultContext {
            first_lane: None,
            pool_id: None,
            delegated,
        };
        let price = PriceAboveLimit {
            lowest_quote: 21,
            limit: 20,
        };
        let err = annotate(anyhow::anyhow!("nobody").context(price), &at);
        assert!(err.downcast_ref::<PriceAboveLimit>().is_some());
        let hinted = format!("{err:#}");
        assert!(hinted.contains("--max-rate-per-mb 21"), "{hinted}");
        assert!(hinted.contains("the lowest price seen is 21"), "{hinted}");
        assert!(hinted.contains("max_rate_per_mb is 20"), "{hinted}");
    }
}

/// A delegated command that no node serves is sent to the pool owner. It can
/// neither top the pool up nor set its working deposit.
#[test]
fn a_delegated_command_is_sent_to_the_pool_owner() {
    let err = anyhow::Error::new(NoAffordableSource {
        deposit: U256::from(5u32),
    });
    let at = FaultContext {
        first_lane: None,
        pool_id: Some(B256::repeat_byte(7)),
        delegated: true,
    };
    let hinted = format!("{:#}", annotate(err, &at));
    assert!(hinted.contains("Ask the pool owner"), "{hinted}");
    assert!(!hinted.contains("decdn pool top-up"), "{hinted}");
    assert!(!hinted.contains("working-deposit"), "{hinted}");
}

/// A delegated command's slot refuses a loaded key the capability does not
/// authorize, naming both addresses and the remedy: every voucher it signed
/// would be refused as `WrongSigner`.
#[test]
fn a_delegated_slot_rejects_a_key_the_capability_does_not_name() {
    let delegate = PrivateKeySigner::random();
    let capability = decdn_incentive::Capability {
        signer: delegate.address(),
        spending_cap: 1_000,
        pool_id: B256::repeat_byte(0x11),
        expiry: u64::MAX,
    }
    .sign(&delegate, &operator_registry_domain(1, Address::ZERO))
    .unwrap();
    let grant = CapabilityGrant::from_signed_capability(&capability);
    assert!(delegated_slot(&grant, Arc::new(delegate.clone())).is_ok());

    let other = PrivateKeySigner::random();
    let err = delegated_slot(&grant, Arc::new(other.clone())).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains(&delegate.address().to_string()), "{msg}");
    assert!(msg.contains(&other.address().to_string()), "{msg}");
    assert!(msg.contains("load the delegate keystore"), "{msg}");
}

const ENTRY_A: &str = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";
const ENTRY_B: &str = "1111111111111111111111111111111111111111111111111111111111111111";

fn manifest_json(entries: &[(&str, &str)]) -> Vec<u8> {
    let entries: Vec<String> = entries
        .iter()
        .map(|(path, hash)| format!(r#"{{"path":"{path}","hash":"{hash}"}}"#))
        .collect();
    format!(r#"{{"version":1,"entries":[{}]}}"#, entries.join(",")).into_bytes()
}

#[test]
fn entry_hash_picks_the_named_entry() {
    let bytes = manifest_json(&[("a/first.bin", ENTRY_A), ("b/second.bin", ENTRY_B)]);
    assert_eq!(
        entry_hash(&bytes, "b/second.bin").unwrap(),
        parse_hash(ENTRY_B).unwrap()
    );
    assert_eq!(
        entry_hash(&bytes, "a/first.bin").unwrap(),
        parse_hash(ENTRY_A).unwrap()
    );
}

#[test]
fn entry_hash_names_a_missing_entry() {
    let bytes = manifest_json(&[("a/first.bin", ENTRY_A)]);
    let err = format!("{:#}", entry_hash(&bytes, "first.bin").unwrap_err());
    assert!(err.contains("no entry \"first.bin\""), "{err}");
}

#[test]
fn entry_hash_rejects_a_blob_that_is_not_a_manifest() {
    for bytes in [
        &b"\x00\x01raw video bytes"[..],
        br#"{"version":2,"entries":[]}"#,
    ] {
        let err = format!("{:#}", entry_hash(bytes, "a").unwrap_err());
        assert!(err.contains("not a bundle manifest"), "{err}");
    }
}

/// One malformed entry hash makes the whole manifest malformed, so a URI
/// that names a valid sibling entry fails too. The error names the bad entry
/// and gives no raw-blob hint.
#[test]
fn entry_hash_names_the_entry_of_a_malformed_hash() {
    let bytes = manifest_json(&[("a.bin", "not-hex"), ("b.bin", ENTRY_B)]);
    for path in ["a.bin", "b.bin"] {
        let err = format!("{:#}", entry_hash(&bytes, path).unwrap_err());
        assert!(err.contains(MALFORMED_MANIFEST), "{err}");
        assert!(!err.contains("raw blob"), "{err}");
        assert!(
            err.contains("bundle entry \"a.bin\" has a malformed hash"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn manifest_buf_holds_the_cap_and_fails_past_it() {
    use tokio::io::AsyncWriteExt as _;
    let mut buf = ManifestBuf::default();
    let chunk = vec![0u8; 1 << 20];
    for _ in 0..(MAX_MANIFEST_BYTES / chunk.len()) {
        buf.write_all(&chunk).await.unwrap();
    }
    assert_eq!(buf.0.lock().unwrap().len(), MAX_MANIFEST_BYTES);
    let err = buf.write_all(&[0]).await.unwrap_err();
    assert!(err.to_string().contains("larger than"), "{err}");
    assert_eq!(buf.0.lock().unwrap().len(), MAX_MANIFEST_BYTES);
}

#[test]
fn max_manifest_mb_is_the_byte_cap_in_mib() {
    assert_eq!(
        u64::try_from(MAX_MANIFEST_BYTES >> 20).unwrap(),
        MAX_MANIFEST_MB
    );
}

#[test]
fn a_manifest_fetch_caps_at_the_manifest_size() {
    assert_eq!(
        manifest_cap_mb(0),
        MAX_MANIFEST_MB,
        "no cap takes the manifest cap"
    );
    assert_eq!(manifest_cap_mb(10), 10, "a lower cap stays");
    assert_eq!(manifest_cap_mb(1 << 20), MAX_MANIFEST_MB);
}

/// The cap on bytes a fetch holds: `--max-blob-mb` (0 for none), and under
/// it the size the caller knows the blob to have. A declared size never turns
/// into "no cap": zero caps at one byte, so a blob a manifest calls empty
/// still ends at its first chunk group.
#[test]
fn a_declared_size_caps_the_fetch_and_never_lifts_the_cap() {
    const MIB: u64 = 1024 * 1024;
    assert_eq!(held_cap(0, None), 0, "no cap at all");
    assert_eq!(held_cap(2, None), 2 * MIB);
    assert_eq!(held_cap(0, Some(5)), 5);
    assert_eq!(
        held_cap(2, Some(5 * MIB)),
        2 * MIB,
        "the smaller bound wins"
    );
    assert_eq!(held_cap(2, Some(5)), 5);
    assert_eq!(held_cap(0, Some(0)), 1, "zero is a cap, not its absence");
    assert_eq!(held_cap(2, Some(0)), 1);
}

#[test]
fn size_hints_forget_the_oldest_past_the_bound() {
    let key = |n: usize| {
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&n.to_le_bytes());
        h
    };
    let size = ProvenSize::assume_for_tests;
    let mut sizes = SizeHints::default();
    for n in 0..MAX_SIZE_HINTS {
        sizes.insert(key(n), size(7));
    }
    // A repeat insert keeps the first size and the entry's place.
    sizes.insert(key(0), size(8));
    assert_eq!(sizes.get(&key(0)), Some(size(7)));
    assert_eq!(sizes.order.len(), MAX_SIZE_HINTS);
    sizes.insert(key(MAX_SIZE_HINTS), size(9));
    assert_eq!(sizes.get(&key(0)), None, "the oldest is forgotten");
    assert_eq!(sizes.get(&key(1)), Some(size(7)));
    assert_eq!(sizes.get(&key(MAX_SIZE_HINTS)), Some(size(9)));
    assert_eq!(
        (sizes.sizes.len(), sizes.order.len()),
        (MAX_SIZE_HINTS, MAX_SIZE_HINTS)
    );
}

/// A blob an earlier fetch verified starts the next fetch at its size, so a
/// pinned node is not opened for it before its lane opens.
#[test]
fn a_verified_size_is_the_next_fetchs_known_size() {
    let sizes = Mutex::new(SizeHints::default());
    assert_eq!(known_size(&[5; 32], &sizes), None);
    sizes
        .lock()
        .unwrap()
        .insert([5; 32], ProvenSize::assume_for_tests(4096));
    assert_eq!(
        known_size(&[5; 32], &sizes),
        Some(ProvenSize::assume_for_tests(4096))
    );
    assert_eq!(known_size(&[6; 32], &sizes), None);
}

/// A writer that takes its first `ok_bytes` bytes, then fails every later
/// write with a broken pipe, as a closed HTTP response does.
struct FailAfter {
    ok_bytes: usize,
}

impl FailAfter {
    fn new(ok_bytes: usize) -> Self {
        Self { ok_bytes }
    }
}

impl tokio::io::AsyncWrite for FailAfter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.ok_bytes == 0 {
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        let n = buf.len().min(self.ok_bytes);
        self.ok_bytes -= n;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A [`Streamer`] over one scripted source that serves a blob from memory.
type ScriptedStreamer<'a> = Streamer<
    'a,
    decdn_client::StaticSources<decdn_client::ScriptedSource>,
    decdn_client::FakeFunder,
    ScratchStores<'a>,
>;

/// The stream fixture: a [`Streamer`] that serves `data` from one scripted
/// source paying into the returned ledger, filling a scratch store under
/// `scratch`, with the blob's root hash and length.
fn scripted_streamer(
    scratch: &Path,
    data: Vec<u8>,
) -> anyhow::Result<(
    ScriptedStreamer<'_>,
    [u8; 32],
    u64,
    Arc<decdn_client::PoolLedger>,
)> {
    use bao_tree::io::outboard::PreOrderMemOutboard;
    use decdn_bao_range::IROH_BLOCK_SIZE;
    use decdn_client::{
        Cumulative, FakeFunder, PoolLedger, Recovery, ScriptedSource, StaticSources,
        StreamCandidate,
    };

    let root = *PreOrderMemOutboard::create(&data, IROH_BLOCK_SIZE)
        .root
        .as_bytes();
    let total = u64::try_from(data.len())?;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(data)?.paying(Arc::clone(&ledger));
    let lane_ctx = PoolContext {
        provider: Address::repeat_byte(0xAB),
        deposit: U256::from(u128::MAX),
        ..ctx()
    };
    let candidate =
        StreamCandidate::new(source, Arc::new(Mutex::new(lane_ctx)), Arc::clone(&ledger));
    let sources = StaticSources::new(vec![candidate])?;
    let holders = sources.holders();
    let funder = FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)));
    let streamer =
        Streamer::with_stores(sources, funder, ScratchStores::new(scratch)).holders(holders);
    Ok((streamer, root, total, ledger))
}

/// Streams the blob `data` through [`copy_stream`] into `sink`, opening it
/// with `unseal` when set, and reporting progress to `also`.
async fn stream_fixture(
    data: Vec<u8>,
    unseal: Option<&KeySet>,
    also: Option<&ProgressCallback>,
    sink: &mut Sink,
) -> anyhow::Result<u64> {
    let scratch = tempfile::tempdir()?;
    let (streamer, root, total, _) = scripted_streamer(scratch.path(), data)?;
    let stop = StopPolicy::new(false, None, Arc::new(ProgressClock::new()));
    let timings = FetchTimings::start();
    tokio::time::timeout(
        Duration::from_secs(30),
        copy_stream(
            streamer,
            (root, ProvenSize::assume_for_tests(total), None, stop),
            &PullConfig::new(),
            (&timings, also),
            sink,
            unseal,
        ),
    )
    .await?
}

/// A writer that keeps every byte in a shared buffer.
#[derive(Clone, Default)]
struct Collected(Arc<Mutex<Vec<u8>>>);

impl Collected {
    fn bytes(&self) -> Vec<u8> {
        self.0.lock().unwrap().clone()
    }
}

impl tokio::io::AsyncWrite for Collected {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Plaintext of `len` bytes, and its sealed blob under a fresh master key
/// with `epoch_chunks` chunks per epoch.
fn sealed_blob(len: usize, epoch_chunks: u32) -> (Vec<u8>, Vec<u8>, decdn_seal::MasterKey) {
    let plain: Vec<u8> = (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect();
    let master = decdn_seal::MasterKey::generate().unwrap();
    let blob = decdn_seal::seal(&master, epoch_chunks, &plain).unwrap();
    (plain, blob, master)
}

/// The key of `epoch` of the sealed `blob`.
fn epoch_key(master: &decdn_seal::MasterKey, blob: &[u8], epoch: u64) -> decdn_seal::EpochKey {
    let header = decdn_seal::Header::decode(blob).unwrap();
    master.epoch_key(&header.content_id, epoch)
}

const CHUNK: usize = decdn_seal::CHUNK_PLAINTEXT;

/// `-o -` with `--unseal` writes the plaintext, not the ciphertext, and its
/// progress counts plaintext bytes up to the plaintext length. The stream
/// still lands the whole ciphertext blob.
#[tokio::test]
async fn stdout_stream_with_unseal_writes_the_plaintext() -> anyhow::Result<()> {
    let (plain, blob, master) = sealed_blob(200_000, 0);
    let keys = KeySet::new().with_epoch_key(epoch_key(&master, &blob, 0));
    let blob_len = u64::try_from(blob.len())?;
    let out = Collected::default();
    let mut sink = Sink::Writer(Box::new(out.clone()));
    let last = Arc::new(Mutex::new((0, 0)));
    let seen = Arc::clone(&last);
    let also = move |received: u64, expected: u64| *seen.lock().unwrap() = (received, expected);

    let landed = stream_fixture(blob, Some(&keys), Some(&also), &mut sink).await?;

    assert_eq!(out.bytes(), plain, "the sink holds the plaintext");
    assert_eq!(landed, blob_len, "the whole ciphertext blob landed");
    assert_eq!(*last.lock().unwrap(), (200_000, 200_000));
    Ok(())
}

/// A downloaded sealed blob opens into its destination and is removed. With
/// the wrong keys it stays, the error names it, and the destination keeps what
/// it held; a later run with the right keys finds it and opens it.
#[tokio::test]
async fn a_sealed_download_opens_into_its_file_and_stays_when_it_does_not() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    assert_eq!(sealed, dir.path().join("out.bin.decdn-sealed"));
    let (plain, blob, master) = sealed_blob(200_000, 0);
    let hash = *blake3::hash(&blob).as_bytes();
    std::fs::write(&dest, b"earlier")?;
    assert_eq!(held_blob(&sealed, &dest, hash).await?, None, "no file");
    std::fs::write(&sealed, &blob)?;
    assert_eq!(held_blob(&sealed, &dest, hash).await?, Some(&*sealed));
    assert_eq!(held_blob(&sealed, &dest, [0; 32]).await?, None, "another");

    let other = KeySet::new().with_master(decdn_seal::MasterKey::generate()?);
    let err = open_download(&sealed, other, &dest, pending())
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains(&sealed.display().to_string()), "{msg}");
    assert!(
        msg.contains("pass --unseal with the key for epoch 0"),
        "{msg}"
    );
    assert_eq!(std::fs::read(&dest)?, b"earlier");
    assert_eq!(std::fs::read(&sealed)?, blob);

    let keys = KeySet::new().with_master(master);
    open_download(&sealed, keys, &dest, pending()).await?;
    assert_eq!(std::fs::read(&dest)?, plain);
    let left: Vec<_> = std::fs::read_dir(dir.path())?
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(left, ["out.bin"]);
    Ok(())
}

/// The poll that puts the plaintext at its destination is the poll that ends
/// the open: a Ctrl-C between the two would report a finished run as one to
/// run again, and that run pays for the blob again.
#[tokio::test]
async fn an_open_that_lands_its_file_ends_in_the_same_poll() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    let (plain, blob, master) = sealed_blob(200_000, 0);
    std::fs::write(&sealed, &blob)?;
    let keys = KeySet::new().with_master(master);
    let mut open = Box::pin(open_download(&sealed, keys, &dest, pending()));

    std::future::poll_fn(|cx| {
        let polled = open.as_mut().poll(cx);
        assert!(
            polled.is_ready() || !dest.exists(),
            "the open still runs with its file in place"
        );
        polled
    })
    .await?;

    assert_eq!(std::fs::read(&dest)?, plain);
    Ok(())
}

/// A sealed blob that a run without `--unseal` left at the destination opens
/// in place, so adding `--unseal` pays for nothing.
#[tokio::test]
async fn a_sealed_blob_at_the_destination_opens_in_place() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    let (plain, blob, master) = sealed_blob(200_000, 0);
    let hash = *blake3::hash(&blob).as_bytes();
    std::fs::write(&dest, &blob)?;

    let held = held_blob(&sealed, &dest, hash).await?;
    assert_eq!(held, Some(&*dest));
    let keys = KeySet::new().with_master(master);
    open_download(&dest, keys, &dest, pending()).await?;

    assert_eq!(std::fs::read(&dest)?, plain);
    Ok(())
}

/// A file that cannot be read may hold the blob, so the run stops rather than
/// pay for it again.
#[cfg(unix)]
#[tokio::test]
async fn an_unreadable_sealed_blob_is_an_error() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    // A symlink loop fails every lookup, for root too.
    std::os::unix::fs::symlink(&sealed, &sealed)?;

    let err = held_blob(&sealed, &dest, [0; 32]).await.unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains(&sealed.display().to_string()), "{msg}");
    Ok(())
}

/// A signal during the open removes the plaintext's temp file and keeps the
/// sealed blob.
#[tokio::test]
async fn a_stopped_open_of_a_download_leaves_no_plaintext() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    let (_, blob, master) = sealed_blob(600_000, 0);
    std::fs::write(&sealed, &blob)?;
    let files = || -> Vec<_> {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    // The signal arrives once the temp file exists.
    let stop = std::future::poll_fn(|cx| {
        if files().len() > 1 {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    });

    let keys = KeySet::new().with_master(master);
    let err = open_download(&sealed, keys, &dest, stop).await.unwrap_err();

    assert!(err.downcast_ref::<Interrupted>().is_some(), "{err:#}");
    assert_eq!(files(), ["out.bin.decdn-sealed"]);
    Ok(())
}

/// A blob that is no sealed blob opens with no key, so its error says where
/// its bytes are instead of asking for another key.
#[tokio::test]
async fn a_download_that_is_not_sealed_is_not_blamed_on_the_keys() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let sealed = sealed_path(&dest)?;
    std::fs::write(&sealed, vec![7u8; 1000])?;
    let keys = KeySet::new().with_master(decdn_seal::MasterKey::generate()?);

    let err = open_download(&sealed, keys, &dest, pending())
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains("not a sealed blob"), "{msg}");
    assert!(msg.contains(&sealed.display().to_string()), "{msg}");
    assert!(!msg.contains("with keys that open it"), "{msg}");
    assert!(sealed.exists(), "the paid bytes stay");
    Ok(())
}

/// An open that fails on the disk keeps the sealed blob and asks for no key.
#[tokio::test]
async fn a_failed_write_of_the_plaintext_is_not_blamed_on_the_keys() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (_, blob, master) = sealed_blob(1000, 0);
    let sealed = dir.path().join("in.sealed");
    std::fs::write(&sealed, &blob)?;
    let dest = dir.path().join("missing").join("out.bin");

    let keys = KeySet::new().with_master(master);
    let err = open_download(&sealed, keys, &dest, pending())
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(msg.contains(&sealed.display().to_string()), "{msg}");
    assert!(msg.contains("nothing is fetched again"), "{msg}");
    assert!(!msg.contains("with keys that open it"), "{msg}");
    Ok(())
}

/// `--unseal` refuses a blob whose size no sealed blob has, before its bytes
/// are fetched.
#[test]
fn a_size_no_sealed_blob_has_is_refused() {
    let (_, blob, _) = sealed_blob(200_000, 0);
    ensure_sealed_size(u64::try_from(blob.len()).unwrap()).unwrap();
    let header = u64::try_from(decdn_seal::HEADER_LEN).unwrap();
    for size in [0, header, header + 1] {
        let err = ensure_sealed_size(size).unwrap_err().to_string();
        assert!(err.contains("drop --unseal"), "{err}");
    }
}

/// A chunk that fails authentication after earlier chunks went out ends the
/// stream with an error that names it, and the sink holds exactly the whole
/// chunks before it.
#[tokio::test]
async fn unseal_stops_on_a_tampered_chunk_with_only_whole_chunks_written() -> anyhow::Result<()> {
    let (plain, mut blob, master) = sealed_blob(200_000, 0);
    // A byte inside chunk 2. The blob's hash covers the tampered bytes, so
    // the stream verifies them and only the seal catches the change.
    let at = decdn_seal::HEADER_LEN + 2 * (CHUNK + decdn_seal::TAG_LEN) + 9;
    let byte = blob
        .get_mut(at)
        .ok_or_else(|| anyhow::anyhow!("short blob"))?;
    *byte ^= 0x01;
    let keys = KeySet::new().with_master(master);
    let out = Collected::default();
    let mut sink = Sink::Writer(Box::new(out.clone()));

    let err = stream_fixture(blob, Some(&keys), None, &mut sink)
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(
        msg.starts_with("unseal: chunk 2 (epoch 0) failed authentication"),
        "{msg}"
    );
    assert!(
        msg.contains("pass --unseal with the key for epoch 0, or the master key"),
        "{msg}"
    );
    assert!(!msg.contains("verified stream"), "{msg}");
    assert_eq!(out.bytes(), plain.get(..2 * CHUNK).unwrap_or_default());
    Ok(())
}

/// A run without the key of a later epoch delivers the epochs it holds keys
/// for, then fails naming the missing epoch, with no byte of it written.
#[tokio::test]
async fn unseal_names_the_epoch_when_its_key_is_missing() -> anyhow::Result<()> {
    // One chunk per epoch: epochs 0, 1, 2 and 3.
    let (plain, blob, master) = sealed_blob(200_000, 1);
    let keys = KeySet::new()
        .with_epoch_key(epoch_key(&master, &blob, 0))
        .with_epoch_key(epoch_key(&master, &blob, 1));
    let out = Collected::default();
    let mut sink = Sink::Writer(Box::new(out.clone()));

    let err = stream_fixture(blob, Some(&keys), None, &mut sink)
        .await
        .unwrap_err();

    let msg = format!("{err:#}");
    assert!(
        msg.contains("unseal: no key for epoch 2 of object "),
        "{msg}"
    );
    assert!(
        msg.contains("(pass --unseal with the key for epoch 2, or the master key)"),
        "{msg}"
    );
    assert!(!msg.contains("verified stream"), "{msg}");
    assert_eq!(out.bytes(), plain.get(..2 * CHUNK).unwrap_or_default());
    Ok(())
}

/// A file sealed by `decdn seal`, served through the stream fixture, opens
/// under the epoch keys `decdn seal derive` prints, and the plaintext equals
/// the input.
#[tokio::test]
async fn seal_then_get_unseal_round_trips() -> anyhow::Result<()> {
    use clap::Parser as _;
    use decdn_common::cli::{Cli, Command, SealCommand};

    let dir = tempfile::tempdir()?;
    let plain: Vec<u8> = (0..3 * CHUNK + 99)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect();
    let (input, sealed_path) = (dir.path().join("in.bin"), dir.path().join("in.sealed"));
    std::fs::write(&input, &plain)?;
    let master = decdn_seal::MasterKey::generate()?.to_string();
    let argv = |rest: &[&str]| -> Vec<String> {
        ["decdn", "seal"]
            .iter()
            .chain(rest)
            .map(ToString::to_string)
            .collect()
    };
    let parsed = |rest: &[&str]| match Cli::try_parse_from(argv(rest)).unwrap().command {
        Command::Seal(seal) => seal,
        other => panic!("parsed {other:?}"),
    };
    let (i, o) = (input.to_str().unwrap(), sealed_path.to_str().unwrap());
    crate::commands::seal::sealed(&parsed(&[
        "--key",
        &master,
        "-i",
        i,
        "-o",
        o,
        "--epoch-size",
        "65536",
    ]))
    .await?;
    let mut keys = KeySet::new();
    for epoch in ["0", "1", "2", "3"] {
        let Some(SealCommand::Derive(derive)) =
            parsed(&["derive", "--key", &master, "--blob", o, "--epoch", epoch]).command
        else {
            panic!("no derive");
        };
        let text = crate::commands::seal::derived_key(&derive)?;
        keys = keys.with_epoch_key(text.parse().unwrap());
    }

    let out = Collected::default();
    let mut sink = Sink::Writer(Box::new(out.clone()));
    stream_fixture(std::fs::read(&sealed_path)?, Some(&keys), None, &mut sink).await?;

    assert_eq!(out.bytes(), plain);
    Ok(())
}

/// A persisted staged file reports its length, which `decdn get --unseal`
/// prints.
#[test]
fn persisting_a_staged_output_returns_its_length() -> anyhow::Result<()> {
    use std::io::Write as _;

    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    let staged = StagedOutput::beside(&dest)?;
    staged.writer()?.write_all(&[7u8; 1234])?;

    assert_eq!(staged.persist()?, 1234);
    assert_eq!(std::fs::metadata(&dest)?.len(), 1234);
    Ok(())
}

/// A persisted staged file has the mode `File::create` gives under the same
/// umask. Until then only its owner can read it.
#[cfg(unix)]
#[test]
fn a_persisted_staged_output_has_the_mode_file_create_gives() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir()?;
    let reference = dir.path().join("reference.bin");
    std::fs::File::create(&reference)?;
    let dest = dir.path().join("out.bin");
    let staged = StagedOutput::beside(&dest)?;

    let mode = |path: &std::path::Path| -> anyhow::Result<u32> {
        Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
    };
    assert_eq!(mode(staged.temp.path())?, 0o600);
    staged.persist()?;
    assert_eq!(mode(&dest)?, mode(&reference)?);
    Ok(())
}

/// A staged file that replaces a file takes that file's mode, so a private
/// output stays private.
#[cfg(unix)]
#[test]
fn a_persisted_staged_output_keeps_the_mode_of_the_file_it_replaces() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    std::fs::write(&dest, b"private")?;
    std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600))?;

    StagedOutput::beside(&dest)?.persist()?;

    assert_eq!(
        std::fs::metadata(&dest)?.permissions().mode() & 0o777,
        0o600
    );
    Ok(())
}

/// A symlink to a file stays a symlink: the file it names is replaced.
#[cfg(unix)]
#[test]
fn a_staged_output_writes_through_a_symlink() -> anyhow::Result<()> {
    use std::io::Write as _;

    let dir = tempfile::tempdir()?;
    let target = dir.path().join("target.bin");
    let link = dir.path().join("link.bin");
    std::fs::write(&target, b"earlier")?;
    std::os::unix::fs::symlink(&target, &link)?;

    let staged = StagedOutput::beside(&link)?;
    staged.writer()?.write_all(b"new")?;
    staged.persist()?;

    assert!(std::fs::symlink_metadata(&link)?.is_symlink());
    assert_eq!(std::fs::read(&target)?, b"new");
    Ok(())
}

/// A destination that a rename would destroy rather than write to is refused
/// before any work: a directory, or a device such as `/dev/null`.
#[cfg(unix)]
#[test]
fn a_staged_output_refuses_what_is_not_a_file() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    for dest in [dir.path(), Path::new("/dev/null")] {
        let Err(err) = StagedOutput::beside(dest) else {
            panic!("{} is not refused", dest.display());
        };
        let msg = format!("{err:#}");
        assert!(msg.contains("is not a regular file"), "{msg}");
    }
    Ok(())
}

/// A streamed fetch whose writer fails mid-stream returns the writer's error
/// at once. `copy_verified` fails on the write, `StreamDrive::alongside`
/// returns that result without waiting for the drive, and `copy_stream`
/// returns before it awaits the drive, so the unfinished drive drops. The
/// read-ahead window is smaller than the blob, so the drive cannot finish on
/// its own: awaiting it would wait on a live reader that no longer reads. Any
/// write error takes this path, a gateway `StallLimit` timeout as much as a
/// broken pipe. This is what frees a gateway pull slot when its response
/// stops taking bytes (#2838).
#[tokio::test]
async fn a_streamed_fetch_whose_writer_fails_returns_without_waiting_on_the_drive()
-> anyhow::Result<()> {
    use decdn_bao_range::CHUNK_GROUP_BYTES;
    use decdn_client::PULL_WINDOW_FLOOR;

    let scratch = tempfile::tempdir()?;
    // Four read-ahead windows of whole chunk groups: the drive cannot reach
    // the end of the blob while the reader stands still.
    let len =
        usize::try_from((4 * PULL_WINDOW_FLOOR).div_ceil(CHUNK_GROUP_BYTES) * CHUNK_GROUP_BYTES)?;
    let data: Vec<u8> = (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect();
    let (streamer, root, total, ledger) = scripted_streamer(scratch.path(), data)?;

    let pull_config = PullConfig::new().with_read_ahead_bytes(PULL_WINDOW_FLOOR);
    let stop = StopPolicy::new(false, None, Arc::new(ProgressClock::new()));
    let timings = FetchTimings::start();
    let mut sink = Sink::Writer(Box::new(FailAfter::new(usize::try_from(
        CHUNK_GROUP_BYTES,
    )?)));

    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        copy_stream(
            streamer,
            (root, ProvenSize::assume_for_tests(total), None, stop),
            &pull_config,
            (&timings, None),
            &mut sink,
            None,
        ),
    )
    .await;

    let Ok(Err(e)) = outcome else {
        anyhow::bail!("the stream must fail with the writer's error in time, got {outcome:?}");
    };
    let msg = format!("{e:#}");
    assert!(msg.contains("write verified bytes"), "{msg}");
    assert!(msg.contains("broken pipe"), "{msg}");
    let paid = ledger.paid_bytes();
    assert!(
        paid < U256::from(total),
        "the drive stops short of the blob: paid {paid} of {total} bytes"
    );
    Ok(())
}

/// A `--capability` that does not decode fails the command. Ignored, it would
/// leave the fetch paying from the user's own pool.
#[tokio::test]
async fn a_malformed_capability_fails_the_command() {
    let file = config(
        "[blockchain]\nrpc_url = \"http://127.0.0.1:1\"\n\
         payment_chains = [{ rpc_url = \"http://127.0.0.1:1\", payment_pools = [\"0x3333333333333333333333333333333333333333\"] }]\n\
         operator_registry_address = \"0x4444444444444444444444444444444444444444\"\n",
    );
    let mut args = common();
    let mut chain = resolve_chain(&args, &file).unwrap();
    args.capability = Some("dcap1:AAAA".to_owned());
    let err = resolve_delegation(&args, &mut chain)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("invalid --capability token") && err.contains("3 bytes, not 133"),
        "{err}"
    );
}

/// A delegated command's slot pays under the capability its grant holds.
#[test]
fn a_delegated_slot_pays_under_the_grants_capability() {
    let delegate = PrivateKeySigner::random();
    let signed = decdn_incentive::Capability {
        signer: delegate.address(),
        spending_cap: 1_000,
        pool_id: B256::repeat_byte(0x11),
        expiry: u64::MAX,
    }
    .sign(
        &PrivateKeySigner::random(),
        &operator_registry_domain(1, Address::ZERO),
    )
    .unwrap();
    let grant = CapabilityGrant::from_signed_capability(&signed);
    let slot = delegated_slot(&grant, Arc::new(delegate)).unwrap();
    assert_eq!(slot.current().capability, signed);
}
