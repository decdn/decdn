use alloy::primitives::Address;
use decdn_client::ProvenSize;
use decdn_client::bundle::ManifestEntry;
use decdn_client::discovery::NodeCandidate;
use decdn_client::quote::{HashCensus, NodeAnswer};

use clap::Parser as _;

use super::*;

const GB: u64 = 1_000_000_000;

fn node(seed: u8) -> NodeCandidate {
    NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(seed),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    }
}

fn answer(seed: u8, rtt_ms: f64, rate_per_mb: u64, has_blob: bool, size: u64) -> NodeAnswer {
    NodeAnswer {
        candidate: node(seed),
        rtt_ms,
        rate_per_mb,
        has_blob,
        total_bytes: has_blob.then_some(ProvenSize::assume_for_tests(size)),
        coverage: decdn_protocol::Coverage::empty(),
        payment_pools: None,
    }
}

fn hash_census(hash: [u8; 32], answers: Vec<NodeAnswer>) -> HashCensus {
    HashCensus {
        hash,
        answers,
        unreachable: 0,
        rate_limited: 0,
        clock_skewed: 0,
        unverifiable: 0,
        unusable: 0,
    }
}

const fn no_warming() -> ProxyWarmingParams {
    ProxyWarmingParams {
        enabled: false,
        rtt_threshold_ms: 150.0,
        margin_ms: 30.0,
    }
}

fn text(view: &QuoteView) -> String {
    let mut out = Vec::new();
    write_quote(&mut out, view).unwrap();
    String::from_utf8(out).unwrap()
}

fn entry(path: &str, hash: u8, size: Option<u64>) -> ManifestEntry {
    ManifestEntry::new(path, [hash; 32], size)
}

/// A blob quote takes its size from the nearest holder and prices the
/// holders it would draw from.
#[test]
fn a_blob_quote_prices_its_holders() {
    let hash = [9; 32];
    let census = Census {
        opened: 8,
        hashes: vec![hash_census(
            hash,
            vec![
                answer(1, 10.0, 10, true, 15 * GB),
                answer(2, 20.0, 11, true, 15 * GB),
                answer(3, 5.0, 3, false, 0),
            ],
        )],
        outage_fallback: false,
    };
    let view = view(&Plan::Blob(hash), &census, 20, no_warming(), 4).unwrap();
    assert_eq!(view.content_bytes, Some(15 * GB));
    assert_eq!(view.holders, Some((2, 2)));
    assert_eq!(view.rates, Some((10, 11)));
    assert_eq!(view.above_ceiling, 0);
    let wire = decdn_client::quote::wire_bytes(15 * GB).unwrap();
    let price = view.price.unwrap();
    assert_eq!(
        price.low,
        decdn_incentive::rate::min_payment(wire, 10),
        "{price:?}"
    );
    assert_eq!(price.high, decdn_incentive::rate::min_payment(wire, 11));
    assert_eq!(
        text(&view),
        "blob     15.00 GB\n\
         nodes    2 of 8 hold it   rates 0.0095–0.0105 USDC/GB   (ceiling: 0.0191 USDC/GB)\n\
         estimate 0.14–0.16 USDC   likely 0.15 USDC\n"
    );
}

/// A node above the ceiling is left out of the price, and a note names the flag
/// that accepts the lowest such rate.
#[test]
fn a_node_above_the_ceiling_is_left_out() {
    let hash = [9; 32];
    let census = Census {
        opened: 2,
        hashes: vec![hash_census(
            hash,
            vec![
                answer(1, 10.0, 50, true, GB),
                answer(2, 20.0, 20, true, GB),
                answer(3, 30.0, 21, true, GB),
            ],
        )],
        outage_fallback: false,
    };
    let view = view(&Plan::Blob(hash), &census, 20, no_warming(), 4).unwrap();
    assert_eq!(view.rates, Some((20, 20)), "a rate at the ceiling counts");
    assert_eq!(view.above_ceiling, 2);
    let out = text(&view);
    assert!(
        out.contains(
            "2 node(s) above the ceiling are left out; the pull refuses them. \
             --max-rate-per-mb 21 accepts the lowest price, 21 micro-USDC per MB\n"
        ),
        "{out}"
    );

    let all_above = view_all_above(hash);
    let out = text(&all_above);
    assert!(
        out.contains("estimate none: every answering node is above the ceiling"),
        "{out}"
    );
    assert!(out.contains("--max-rate-per-mb 50 accepts"), "{out}");
}

fn view_all_above(hash: [u8; 32]) -> QuoteView {
    let census = Census {
        opened: 1,
        hashes: vec![hash_census(hash, vec![answer(1, 10.0, 50, true, GB)])],
        outage_fallback: false,
    };
    view(&Plan::Blob(hash), &census, 20, no_warming(), 4).unwrap()
}

/// A blob no node holds has no size yet, so the quote gives its rates and
/// no price.
#[test]
fn a_cold_blob_has_rates_but_no_size() {
    let hash = [9; 32];
    let census = Census {
        opened: 3,
        hashes: vec![hash_census(hash, vec![answer(1, 10.0, 10, false, 0)])],
        outage_fallback: false,
    };
    let view = view(&Plan::Blob(hash), &census, 1000, no_warming(), 4).unwrap();
    assert_eq!(view.content_bytes, None);
    assert_eq!(view.price, None);
    assert_eq!(
        text(&view),
        "blob     size unknown\n\
         nodes    none of 3 hold it; they pull it through from origin   rates 0.0095 USDC/GB   \
         (ceiling: 0.9537 USDC/GB)\n\
         estimate unknown: no holder reported the size\n"
    );
}

/// A bundle quote opens its largest blobs, prices the rest at their mean
/// rate, counts a blob two paths name once, and reports the sample.
#[test]
fn a_bundle_quote_samples_its_largest_blobs() {
    let entries: Vec<ManifestEntry> = (1..=6u8)
        .map(|i| entry(&format!("f{i}"), i, Some(u64::from(i) * GB)))
        .chain([entry("again", 6, Some(6 * GB)), entry("unsized", 7, None)])
        .collect();
    let manifest = BundleManifest::new([0xbb; 32], entries);
    let plan = Plan::bundle(&manifest, None).unwrap();
    let sample = plan.sample();
    assert_eq!(sample, vec![[6; 32], [5; 32], [4; 32], [3; 32]]);
    let census = Census {
        opened: 3,
        hashes: sample
            .iter()
            .map(|&h| {
                hash_census(
                    h,
                    vec![answer(1, 10.0, 10, true, 0), answer(2, 20.0, 10, true, 0)],
                )
            })
            .collect(),
        outage_fallback: false,
    };
    let view = view(&plan, &census, 1000, no_warming(), 4).unwrap();
    assert_eq!(view.content_bytes, Some(21 * GB));
    assert_eq!(
        view.sample,
        Some(Sample {
            blobs: 4,
            sized: 6,
            bytes: 18 * GB
        })
    );
    assert_eq!(view.unsized_blobs, 1);
    let out = text(&view);
    assert!(out.starts_with("bundle   21.00 GB in 8 entries\n"), "{out}");
    assert!(out.contains("2 of 3 hold it"), "{out}");
    assert!(
        out.contains("the 4 largest of 6 blobs (85% of the bytes)"),
        "{out}"
    );
    assert!(out.contains("1 blob(s) declare no size"), "{out}");
    // Every rate is 10, so every figure prices the whole 21 GB, the 3 GB of
    // the two unsampled blobs included, and the unsized blob not at all.
    let price = view.price.unwrap();
    let wire = |gb: u64| wire_bytes(gb * GB).unwrap();
    let sampled: u64 = [6, 5, 4, 3].map(wire).iter().sum();
    let all = sampled + wire(2) + wire(1);
    assert_eq!(price.low, decdn_incentive::rate::min_payment(all, 10));
    assert_eq!(price.high, price.low);
    assert!(price.likely <= price.high && price.likely >= price.low);
    // The wire total sums each blob's own wire bytes, not the content total
    // encoded as one blob.
    assert_eq!(view.wire_bytes, Some(all));
    assert_ne!(view.wire_bytes, Some(wire(21)));
    let json = json_quote("decdn:b/", &view);
    assert_eq!(json["target"], "bundle");
    assert_eq!(json["entries"], 8);
    assert_eq!(json["nodes_opened"], 3);
    assert!(json.get("nodes_probed").is_none());
    assert_eq!(json["sampled_blobs"], 4);
    assert_eq!(json["sampled_content_bytes"], 18 * GB);
    assert_eq!(json["unsized_blobs"], 1);
}

/// A sampled blob no usable node answered for still costs its bytes, at the
/// other blobs' rates, and the quote says so. Nodes that did not answer are
/// named apart from non-holders.
#[test]
fn a_blob_with_no_usable_rate_is_priced_and_named() {
    let manifest = BundleManifest::new(
        [0xbb; 32],
        vec![entry("big", 1, Some(3 * GB)), entry("small", 2, Some(GB))],
    );
    let plan = Plan::bundle(&manifest, None).unwrap();
    let census = Census {
        opened: 4,
        hashes: vec![
            HashCensus {
                unreachable: 3,
                rate_limited: 1,
                ..hash_census([1; 32], Vec::new())
            },
            hash_census([2; 32], vec![answer(1, 10.0, 10, true, 0)]),
        ],
        outage_fallback: true,
    };
    let view = view(&plan, &census, 1000, no_warming(), 4).unwrap();
    assert_eq!(view.unrated_blobs, 1);
    assert_eq!(view.holders, Some((0, 1)));
    let price = view.price.unwrap();
    let all = wire_bytes(3 * GB).unwrap() + wire_bytes(GB).unwrap();
    assert_eq!(price.low, decdn_incentive::rate::min_payment(all, 10));
    let out = text(&view);
    assert!(
        out.contains("0–1 of 4 hold each blob (3 did not answer, 1 rate-limited the open)"),
        "{out}"
    );
    assert!(
        out.contains("1 sampled blob(s) got no usable rate"),
        "{out}"
    );
    assert!(out.contains("the registry read failed"), "{out}");
    let json = json_quote("decdn:b/", &view);
    assert_eq!(json["unanswered"], 3);
    assert_eq!(json["rate_limited"], 1);
    assert_eq!(json["outage_fallback"], true);
    assert_eq!(json["unrated_blobs"], 1);
}

/// A bundle with nothing to sample makes no claim about its nodes: one whose
/// blobs declare no size has an unknown price, and an empty one costs
/// nothing.
#[test]
fn a_bundle_with_nothing_to_sample_makes_no_node_claim() {
    let empty = Census {
        opened: 5,
        hashes: Vec::new(),
        outage_fallback: false,
    };
    let no_sizes = BundleManifest::new([0xbb; 32], vec![entry("a", 1, None)]);
    let plan = Plan::bundle(&no_sizes, None).unwrap();
    assert!(plan.sample().is_empty());
    let view = view(&plan, &empty, 1000, no_warming(), 4).unwrap();
    assert_eq!(view.holders, None);
    assert_eq!(
        text(&view),
        "bundle   0 B in 1 entries\n\
         estimate unknown: no blob declares a size\n\
         note     1 blob(s) declare no size in the manifest and are not priced\n"
    );
    let nothing = BundleManifest::new([0xbb; 32], Vec::new());
    let view = view_of(&Plan::bundle(&nothing, None).unwrap(), &empty);
    assert_eq!(
        text(&view),
        "bundle   0 B in 0 entries\nestimate 0.00 USDC: nothing to download\n"
    );
    assert_eq!(
        json_quote("decdn:b/", &view)["holders_min"],
        serde_json::Value::Null
    );
}

fn view_of(plan: &Plan, census: &Census) -> QuoteView {
    view(plan, census, 1000, no_warming(), 4).unwrap()
}

/// An entry URI plans its one entry, and a missing entry is an error.
#[test]
fn an_entry_plan_keeps_its_entry() {
    let manifest = BundleManifest::new(
        [0xbb; 32],
        vec![entry("a", 1, Some(10)), entry("b", 2, Some(20))],
    );
    let plan = Plan::bundle(&manifest, Some("b")).unwrap();
    assert_eq!(
        plan.target(),
        Target::Entry {
            path: "b".to_owned()
        }
    );
    assert_eq!(plan.sample(), vec![[2; 32]]);
    let census = Census {
        opened: 1,
        hashes: vec![hash_census([2; 32], vec![answer(1, 10.0, 10, true, 0)])],
        outage_fallback: false,
    };
    let view = view_of(&plan, &census);
    assert!(
        text(&view).starts_with(
            "entry    b  20 B
"
        ),
        "{}",
        text(&view)
    );
    let json = json_quote("decdn:b/b", &view);
    assert_eq!(json["target"], "entry");
    assert_eq!(json["path"], "b");
    // An entry `get` lands at its name still plans by its manifest path.
    let landed = BundleManifest::new([0xbb; 32], vec![entry("dir/b", 2, Some(20)).land_at("b")]);
    let plan = Plan::bundle(&landed, Some("dir/b")).unwrap();
    assert_eq!(plan.sample(), vec![[2; 32]]);
    let err = Plan::bundle(&manifest, Some("c")).unwrap_err();
    assert!(format!("{err}").contains("no entry \"c\""), "{err}");
}

/// The JSON quote carries exact micro-USDC strings and the raw rates.
#[test]
fn the_json_quote_is_exact() {
    let hash = [9; 32];
    let census = Census {
        opened: 1,
        hashes: vec![hash_census(hash, vec![answer(1, 10.0, 8, true, 1 << 20)])],
        outage_fallback: false,
    };
    let view = view(&Plan::Blob(hash), &census, 1000, no_warming(), 4).unwrap();
    let json = json_quote("decdn:x", &view);
    assert_eq!(json["target"], "blob");
    assert_eq!(json["content_bytes"], 1 << 20);
    assert_eq!(json["rate_min_per_mib"], 8);
    assert_eq!(json["ceiling_per_mib"], 1000);
    let wire = view.wire_bytes.unwrap();
    let low = decdn_incentive::rate::min_payment(wire, 8).to_string();
    assert_eq!(json["holders_min"], 1);
    assert_eq!(json["unanswered"], 0);
    assert_eq!(json["price_micro_usdc"]["low"], low.as_str());
    assert_eq!(json["price_micro_usdc"]["likely"], low.as_str());
}

/// The one-line estimate gives one figure when every rate agrees, and a
/// range otherwise; with no rate it is absent.
#[test]
fn the_estimate_line_reads_one_figure_or_a_range() {
    assert_eq!(
        estimate_line((29 * GB, wire_bytes(29 * GB).unwrap()), &[10, 10], 4).unwrap(),
        "Estimate: 0.28 USDC (29.00 GB at 0.0095 USDC/GB)"
    );
    assert_eq!(
        estimate_line((29 * GB, wire_bytes(29 * GB).unwrap()), &[10, 12], 4).unwrap(),
        "Estimate: 0.28–0.33 USDC, likely 0.31 USDC (29.00 GB at 0.0095–0.0114 USDC/GB)"
    );
    assert_eq!(estimate_line((GB, GB), &[], 4), None);
}

/// Rates convert from micro-USDC per MiB to USDC per SI GB, rounded.
#[test]
fn rates_read_in_usdc_per_gb() {
    assert_eq!(usdc_per_gb(1), "0.0010");
    assert_eq!(usdc_per_gb(10), "0.0095");
    assert_eq!(usdc_per_gb(1000), "0.9537");
}

/// Amounts keep two decimals, or more until two significant figures show.
#[test]
fn amounts_show_two_significant_figures_at_least() {
    let usdc = |micro: u64| usdc_short(U256::from(micro));
    assert_eq!(usdc(0), "0.000000");
    assert_eq!(usdc(290_000), "0.29");
    assert_eq!(usdc(15_300_000), "15.30");
    assert_eq!(usdc(123), "0.00012");
    assert_eq!(usdc(7), "0.000007");
    assert_eq!(usdc(2_994_999), "2.99");
}

/// A dry run rejects flags the real run rejects before any quote set-up,
/// with or without a chain configured: a malformed `--node-id`.
#[tokio::test]
async fn a_dry_run_quote_rejects_bad_pin_flags_first() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let parse = |extra: &[&str]| {
        let argv = ["decdn:00", "--dry-run"]
            .into_iter()
            .chain(extra.iter().copied())
            .collect::<Vec<_>>();
        get_args(&argv).common
    };
    for (extra, want) in [(vec!["--node-id", "garbage"], "invalid --node-id")] {
        let common = parse(&extra);
        let err = dry_run_quote(
            &common,
            Some(&config),
            &Plan::Blob([1; 32]),
            None,
            (None, false),
        )
        .await
        .expect_err("a bad pin flag fails the dry run");
        assert!(format!("{err:#}").contains(want), "{err:#}");
    }
}

/// A quote that cannot set up is a reason on a plain dry run, which lists a
/// cached plan with no chain configured, and fails a `--fetch-manifest` dry
/// run, which asked for the price and may have paid for its manifest.
#[tokio::test]
async fn a_required_quote_fails_where_a_plain_one_warns() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let common = get_args(&["decdn:00", "--dry-run"]).common;
    let plan = Plan::Blob([1; 32]);
    let reason = dry_run_quote(&common, Some(&config), &plan, None, (None, false))
        .await
        .expect("a plain dry run warns")
        .expect_err("no chain is configured");
    assert!(reason.starts_with("quote unavailable: "), "{reason}");
    let err = dry_run_quote(&common, Some(&config), &plan, None, (None, true))
        .await
        .expect_err("a required quote fails the dry run");
    assert!(
        reason.ends_with(&format!("{err:#}")),
        "the same failure: {reason} / {err:#}"
    );
}

/// An RPC that names its chain and drops the connection of every other
/// request, so a later read fails with a transport error that holds its URL.
async fn rpc_that_drops_reads() -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut conn, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut request = String::new();
                let mut buf = [0; 4096];
                while !request.ends_with('}') {
                    match conn.read(&mut buf).await {
                        Ok(n) if n > 0 => {
                            request.push_str(&String::from_utf8_lossy(&buf[..n]));
                        }
                        _ => return,
                    }
                }
                if !request.contains("eth_chainId") {
                    return;
                }
                let body = request.split("\r\n\r\n").nth(1).unwrap();
                let id = serde_json::from_str::<serde_json::Value>(body).unwrap()["id"].clone();
                let answer = serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": "0x66eee" })
                    .to_string();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n",
                    answer.len()
                );
                let _ = conn.write_all((head + &answer).as_bytes()).await;
            });
        }
    });
    addr
}

/// The reason prints on stdout and stderr, so it names a failed chain read
/// without the RPC URL, which can hold an API key.
#[tokio::test]
async fn a_dry_run_quote_failure_hides_the_rpc_url() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.toml");
    let rpc = format!("http://{}/v2/SECRETKEY", rpc_that_drops_reads().await);
    std::fs::write(
        &config,
        format!(
            "[blockchain]\nrpc_url = \"{rpc}\"\nchain_id = 421614\n\
             payment_chains = [{{ rpc_url = \"{rpc}\", chain_id = 421614, \
             payment_pools = [\"0x3333333333333333333333333333333333333333\"] }}]\n\
             operator_registry_address = \"0x4444444444444444444444444444444444444444\"\n"
        ),
    )
    .unwrap();
    let capability = decdn_incentive::Capability {
        signer: Address::repeat_byte(1),
        spending_cap: 1,
        pool_id: alloy::primitives::B256::repeat_byte(2),
        expiry: u64::MAX,
    }
    .sign(
        &alloy::signers::local::PrivateKeySigner::random(),
        &decdn_incentive::voucher_domain(421_614, Address::repeat_byte(0x33)),
    )
    .unwrap();
    let token = decdn_incentive::CapabilityGrant::from_signed_capability(&capability).to_token();
    let common = get_args(&["decdn:00", "--dry-run", "--capability", &token]).common;
    let plan = Plan::Blob([1; 32]);
    let reason = dry_run_quote(&common, Some(&config), &plan, None, (None, false))
        .await
        .expect("a plain dry run warns")
        .expect_err("the pool read fails");
    assert!(reason.contains("could not read"), "{reason}");
    assert!(!reason.contains("SECRETKEY"), "{reason}");
}

/// The `GetArgs` of `decdn get <argv>`.
fn get_args(argv: &[&str]) -> GetArgs {
    let argv = ["decdn", "get"].into_iter().chain(argv.iter().copied());
    match decdn_common::cli::Cli::try_parse_from(argv)
        .unwrap()
        .command
    {
        decdn_common::cli::Command::Get(get) => *get,
        other => panic!("parsed {other:?}"),
    }
}

/// #2675: a dry run that would open a pool without `--open-pool` names what
/// opening one costs, says the refused `openPool` and its approve were not
/// sent (a `topUp` of the run may have sent an approve before it), and names both
/// ways on: the same command with `--open-pool` added, and `decdn pool open`.
/// It prints no command line to paste, which would drop the flags that pick
/// the wallet, the chain and the deposit.
#[test]
fn a_refused_open_names_the_cost_and_both_ways_on() {
    let refused = PoolOpenRefused {
        deposit: U256::from(1_000_000u64),
    };
    let msg = open_refused(&refused);
    for part in [
        "no open pool pays for the manifest fetch",
        "escrows the working deposit (1.00 USDC)",
        "pays gas for the openPool (and an approve when the allowance is short)",
        "this openPool and its approve were not sent",
        "Rerun the same `decdn get --dry-run` command with `--open-pool` added",
        "`decdn pool open --deposit-micro-usdc <amount>`",
    ] {
        assert!(msg.contains(part), "{part:?} missing from: {msg}");
    }
    assert!(!msg.contains("decdn get '"), "{msg}");
    assert!(get_args(&["decdn:ab/", "--dry-run", "--fetch-manifest", "--open-pool"]).open_pool);
    assert!(!get_args(&["decdn:ab/", "--dry-run"]).open_pool);
}

/// `--fetch-manifest` takes effect only on a dry run, and `--open-pool` only
/// on its manifest fetch, so clap refuses each without the flag it needs. A
/// capability opens no pool, so clap refuses `--open-pool` beside one.
#[test]
fn the_manifest_fetch_flags_need_a_dry_run() {
    let parse = |extra: &[&str]| {
        decdn_common::cli::Cli::try_parse_from(
            ["decdn", "get", "decdn:ab/"].iter().chain(extra).copied(),
        )
    };
    for extra in [
        &["--open-pool"][..],
        &["--fetch-manifest"],
        &["--dry-run", "--open-pool"],
    ] {
        let err = parse(extra).unwrap_err();
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::MissingRequiredArgument,
            "{extra:?}: {err}"
        );
    }
    for capability in [&["--capability", "x"][..], &["--capability-file", "x"]] {
        let argv = [
            &["--dry-run", "--fetch-manifest", "--open-pool"][..],
            capability,
        ]
        .concat();
        let err = parse(&argv).unwrap_err();
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::ArgumentConflict,
            "{argv:?}: {err}"
        );
    }
    assert!(parse(&["--dry-run", "--fetch-manifest", "--open-pool"]).is_ok());
}

const HEX: &str = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";

fn uri(s: &str) -> DecdnUri {
    s.parse().unwrap()
}

/// The note before a paid manifest fetch names the directory with no cached
/// manifest and who pays.
#[test]
fn the_fetch_note_names_the_directory_and_the_payer() {
    let note = fetch_note(Path::new("/out"), "from your open pool");
    assert_eq!(
        note,
        "note: no cached manifest in /out; fetching it, a small paid pull from your open pool"
    );
}

/// A cached manifest serves the dry run with no host and no payment; a cache
/// that does not verify fails it, before any host opens.
#[tokio::test]
async fn a_dry_run_reads_its_manifest_from_the_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path();
    let out_arg = out.to_str().unwrap();

    let bytes = br#"{"version":1,"entries":[]}"#;
    let hash = *blake3::hash(bytes).as_bytes();
    let path = BundleManifest::cache_path(out, hash);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, bytes).unwrap();
    let good = format!("decdn:{}/", blake3::Hash::from_bytes(hash).to_hex());
    let args = get_args(&[&good, "-o", out_arg, "--dry-run"]);
    let (manifest, host) = dry_run_manifest(&args, out, &uri(&good), None)
        .await
        .unwrap()
        .expect("the cache serves the manifest");
    assert!(manifest.entries.is_empty());
    assert!(host.is_none(), "a cached manifest opens no host");

    let corrupt = uri(&format!("decdn:{HEX}/"));
    let path = BundleManifest::cache_path(out, corrupt.hash);
    std::fs::write(&path, b"not this manifest").unwrap();
    let args = get_args(&[&format!("decdn:{HEX}/"), "-o", out_arg, "--dry-run"]);
    let Err(err) = dry_run_manifest(&args, out, &corrupt, None).await else {
        panic!("a cache that does not verify fails the dry run");
    };
    assert!(
        format!("{err:#}").contains("does not hash to the bundle"),
        "{err:#}"
    );
}

/// With no cached manifest and no `--fetch-manifest`, the dry run fetches
/// nothing: no host opens, so no keystore, payment or transaction.
#[tokio::test]
async fn an_uncached_dry_run_fetches_only_under_the_flag() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path();
    let target = format!("decdn:{HEX}/");
    let args = get_args(&[&target, "-o", out.to_str().unwrap(), "--dry-run"]);
    let fetched = dry_run_manifest(&args, out, &uri(&target), None)
        .await
        .unwrap();
    assert!(fetched.is_none(), "no manifest without --fetch-manifest");
    assert!(!BundleManifest::cache_path(out, uri(&target).hash).exists());
}
