use super::*;
use crate::ProvenSize;
use anyhow::Context as _;
use iroh::Endpoint;
use std::sync::Arc;

/// [`no_serve_target_error`] over the five counts a discovery round tallies.
fn nst(
    asked: usize,
    unreachable: usize,
    rate_limited: usize,
    unverifiable: usize,
    clock_skewed: usize,
) -> anyhow::Error {
    no_serve_target_error(Dropouts {
        asked,
        unreachable,
        rate_limited,
        unverifiable,
        clock_skewed,
        ..Dropouts::default()
    })
}

/// A node that sheds this client's requests is named as rate-limited, apart
/// from the silent ones; with none, the message keeps its two counts.
#[test]
fn no_serve_target_error_names_rate_limited_nodes_apart_from_silent_ones() {
    let msg = nst(3, 1, 2, 0, 0).to_string();
    assert!(msg.contains("1 did not answer"), "{msg}");
    assert!(
        msg.contains("2 rate-limited this client's requests"),
        "{msg}"
    );
    assert!(msg.contains("0 answered but were unusable"), "{msg}");

    let msg = nst(3, 3, 0, 0, 0).to_string();
    assert!(!msg.contains("rate-limited"), "{msg}");
    assert!(!msg.contains("timestamp"), "{msg}");
    assert!(msg.contains("3 did not answer, 0 answered"), "{msg}");
}

/// When at least three opened nodes, and most of them, refuse this machine's
/// timestamp, the failure is a [`ResolveConfigFault`] that names the clock and
/// ends the command. Below that threshold any node can send the unsigned code
/// at will, so one or two refusals stay the ordinary error, which counts them
/// apart and still carries the clock hint.
#[test]
fn no_serve_target_error_names_the_clock_when_enough_nodes_refuse_the_timestamp() {
    assert_eq!(CLOCK_SKEW_FATAL_MIN, 3);
    for (opened, unreachable, skewed) in [(3, 0, 3), (4, 1, 3), (5, 0, 4)] {
        let err = nst(opened, unreachable, 0, 0, skewed);
        assert!(
            err.downcast_ref::<ResolveConfigFault>().is_some(),
            "{skewed} of {opened} clock refusals is this machine's fault: {err:#}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("{skewed} of {opened} asked node(s) refused")),
            "{msg}"
        );
        assert!(msg.contains("Check this machine's clock"), "{msg}");
        assert!(!msg.contains("did not answer"), "{msg}");
    }
    // The clock check runs before the unverifiable one: a wrong clock leaves
    // nothing to verify.
    let err = nst(3, 0, 0, 1, 3);
    assert!(
        err.to_string().contains("Check this machine's clock"),
        "{err:#}"
    );

    // One or two refusers never end the command, even as a majority; three
    // that are not a majority do not either.
    for (opened, unreachable, skewed) in [(1, 0, 1), (2, 0, 2), (3, 1, 2), (4, 3, 1), (7, 4, 3)] {
        let err = nst(opened, unreachable, 0, 0, skewed);
        assert!(
            err.downcast_ref::<ResolveConfigFault>().is_none(),
            "{skewed} of {opened} refusals must not end the command: {err:#}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("{unreachable} did not answer")),
            "{msg}"
        );
        assert!(
            msg.contains(&format!(
                "{skewed} refused this machine's request timestamp"
            )),
            "{msg}"
        );
        assert!(
            msg.contains("set it from a time server"),
            "the clock hint stays: {msg}"
        );
    }
    assert!(
        !nst(3, 3, 0, 0, 0).to_string().contains("time server"),
        "no refusal, no clock hint"
    );
}

/// A round tallies a clock-skew refusal apart from an unreachable node, so
/// the terminal error can name the clock.
#[test]
fn a_round_tallies_a_timestamp_refusal_apart_from_silence() {
    let tally = OpenTally::of(
        2,
        vec![
            (OpenOutcome::ClockSkewed, None),
            (OpenOutcome::Unreachable, None),
        ],
    );
    assert_eq!(
        (tally.dropouts.clock_skewed, tally.dropouts.unreachable),
        (1, 1)
    );
}

/// A round holds none only when a node answered and every verified answer
/// was a signed `NotFound`, at any price: silence says nothing of the blob, and
/// a holder, an `Unfunded` or a `Declined` answer is not a miss.
#[test]
fn a_round_holds_none_only_when_every_answer_is_not_found() {
    let sample = (harvest_key(7), 5.0, 1, Address::repeat_byte(7));
    let miss = || discovery::WarmingCandidate {
        node_id: harvest_key(7),
        operator: Address::repeat_byte(7),
        rtt_ms: 5.0,
        multiaddrs: Bytes::new(),
        payment_pools: None,
    };
    let holds_none = |outcomes: Vec<OpenOutcome>| {
        let n = outcomes.len();
        OpenTally::of(n, outcomes.into_iter().map(|o| (o, None)).collect()).only_not_found()
    };
    assert!(holds_none(vec![
        OpenOutcome::NonHolder(miss(), sample),
        OpenOutcome::NonHolder(miss(), sample),
        OpenOutcome::Unreachable,
        OpenOutcome::Unverifiable,
    ]));
    let dear_miss = || {
        OpenOutcome::OverCeiling(OverLimit {
            lacks: true,
            ..dear(8, 21)
        })
    };
    assert!(holds_none(vec![dear_miss(), OpenOutcome::Unreachable]));
    assert!(holds_none(vec![
        OpenOutcome::NonHolder(miss(), sample),
        dear_miss()
    ]));
    assert!(!holds_none(vec![OpenOutcome::Unreachable]));
    for other in [
        OpenOutcome::Unfunded(miss(), sample),
        OpenOutcome::Holder(holder(8, 5.0), sample),
        OpenOutcome::Declined,
        OpenOutcome::OverCeiling(dear(8, 21)),
        OpenOutcome::Unusable,
    ] {
        assert!(!holds_none(vec![
            OpenOutcome::NonHolder(miss(), sample),
            other
        ]));
    }
}

/// The node of operator `b` above a limit of 20, at `quoted`.
fn dear(b: u8, quoted: u64) -> OverLimit {
    OverLimit {
        node_id: harvest_key(b),
        operator: Address::repeat_byte(b),
        rtt_ms: 5.0,
        price: crate::PriceAboveLimit {
            lowest_quote: quoted,
            limit: 20,
        },
        lacks: false,
    }
}

/// [`dear`], from an answer that says the node lacks the blob.
fn dear_miss(b: u8, quoted: u64) -> OverLimit {
    OverLimit {
        lacks: true,
        ..dear(b, quoted)
    }
}

/// The error of a round names the price of a node that may have the blob, and
/// none when each node above the limit lacks it. A caller that keeps none of
/// the nodes leaves none in the error, and no price.
#[test]
fn a_rounds_price_is_of_a_node_that_may_have_the_blob() {
    let round = |found| {
        let said = Dropouts {
            asked: 2,
            over_ceiling: 2,
            ..Dropouts::default()
        };
        NoServeTarget::with_over_limit(no_serve_target_error(said), found)
    };
    let price = |err: &anyhow::Error| {
        err.downcast_ref::<crate::PriceAboveLimit>()
            .map(|p| p.lowest_quote)
    };
    let mixed = round(vec![dear_miss(1, 21), dear(2, 30)]);
    assert_eq!(price(&mixed), Some(30));
    let misses = round(vec![dear_miss(1, 21)]);
    assert_eq!(price(&misses), None);
    assert_eq!(NoServeTarget::over_limit_of(&misses).len(), 1);
    let none_kept = NoServeTarget::with_over_limit(mixed, Vec::new());
    assert_eq!(price(&none_kept), None);
    assert!(NoServeTarget::over_limit_of(&none_kept).is_empty());
}

/// The error of a round that met `dear` nodes names the lowest of their
/// prices, and says whether a node gave no answer. A verified answer above the
/// limit shows that the configuration is right, so an unverifiable answer
/// beside it is no configuration fault.
#[test]
fn a_round_above_the_limit_names_the_lowest_price() {
    let of = |d: Dropouts| {
        let found = vec![dear(1, 30), dear(2, 21)];
        NoServeTarget::with_over_limit(no_serve_target_error(d), found)
    };
    let counts = Dropouts {
        asked: 3,
        over_ceiling: 2,
        ..Dropouts::default()
    };
    for (round, unheard) in [
        (
            Dropouts {
                unreachable: 1,
                ..counts
            },
            true,
        ),
        (
            Dropouts {
                rate_limited: 1,
                ..counts
            },
            true,
        ),
        (
            Dropouts {
                declined: 1,
                ..counts
            },
            false,
        ),
        (
            Dropouts {
                unverifiable: 1,
                ..counts
            },
            false,
        ),
    ] {
        let err = of(round);
        let price = err.downcast_ref::<crate::PriceAboveLimit>();
        assert_eq!(price.map(|p| (p.lowest_quote, p.limit)), Some((21, 20)));
        let round = err.downcast_ref::<NoServeTarget>();
        assert_eq!(
            round.map(|r| r.dropouts.unheard()),
            Some(unheard),
            "{err:#}"
        );
        assert!(err.downcast_ref::<ResolveConfigFault>().is_none());
    }
}

/// What a price error says of a round's other nodes: each way one gave neither a
/// price nor a miss, and nothing when every node gave one.
#[test]
fn a_rounds_note_counts_the_nodes_with_no_price_and_no_miss() {
    let round = |outcomes: Vec<OpenOutcome>| {
        let n = outcomes.len();
        let tally = OpenTally::of(n, outcomes.into_iter().map(|o| (o, None)).collect());
        tally.dropouts.note()
    };
    let sample = (harvest_key(7), 5.0, 1, Address::repeat_byte(7));
    let miss = discovery::WarmingCandidate {
        node_id: harvest_key(7),
        operator: Address::repeat_byte(7),
        rtt_ms: 5.0,
        multiaddrs: Bytes::new(),
        payment_pools: None,
    };
    let priced = vec![
        OpenOutcome::OverCeiling(dear(8, 21)),
        OpenOutcome::NonHolder(miss, sample),
    ];
    assert_eq!(round(priced), None);
    let each = vec![
        OpenOutcome::OverCeiling(dear(8, 21)),
        OpenOutcome::Unreachable,
        OpenOutcome::Unreachable,
        OpenOutcome::RateLimited,
        OpenOutcome::ClockSkewed,
        OpenOutcome::Declined,
        OpenOutcome::Unverifiable,
        OpenOutcome::Refuted(Address::repeat_byte(9)),
    ];
    assert_eq!(
        round(each).as_deref(),
        Some(
            "of 8 asked node(s), 2 did not answer, 1 rate-limited this client's requests, \
             1 refused this machine's request timestamp, 1 declined the blob, 1 gave an answer \
             that did not verify, 1 answered for another operator than their registry row claims"
        )
    );
}

/// An open outcome after `ms` on the paused clock: `(id, lane)`.
async fn answer_after(ms: u64, id: u32, lane: bool) -> (u32, bool) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
    (id, lane)
}

/// The round returns at the first answer that is a lane, with no wait after
/// it; the opens still pending are its tail and complete when polled.
#[tokio::test(start_paused = true)]
async fn a_round_returns_at_its_first_lane() {
    use futures_util::StreamExt as _;
    let started = tokio::time::Instant::now();
    let opens = vec![
        answer_after(25, 1, true),
        answer_after(170, 2, false),
        answer_after(1850, 3, true),
    ];
    let (got, mut tail) = until_first_lane(opens, |&(_, lane)| lane).await;
    assert_eq!(got, vec![(1, true)]);
    assert_eq!(started.elapsed(), Duration::from_millis(25));
    let mut late = Vec::new();
    while let Some(outcome) = tail.next().await {
        late.push(outcome);
    }
    assert_eq!(late, vec![(2, false), (3, true)]);
}

/// Answers that are not lanes do not end the round: they come with the first
/// lane, in answer order.
#[tokio::test(start_paused = true)]
async fn answers_before_the_first_lane_come_with_it() {
    let started = tokio::time::Instant::now();
    let opens = vec![
        answer_after(10, 1, false),
        answer_after(120, 2, true),
        answer_after(1850, 3, false),
    ];
    let (got, tail) = until_first_lane(opens, |&(_, lane)| lane).await;
    assert_eq!(got, vec![(1, false), (2, true)]);
    assert_eq!(started.elapsed(), Duration::from_millis(120));
    assert_eq!(tail.len(), 1);
}

/// An answer already in when the first lane answers is collected, not left
/// in the tail.
#[tokio::test(start_paused = true)]
async fn a_round_collects_answers_ready_with_its_first_lane() {
    let opens = vec![
        answer_after(25, 1, true),
        answer_after(25, 2, false),
        answer_after(900, 3, true),
    ];
    let (mut got, tail) = until_first_lane(opens, |&(_, lane)| lane).await;
    got.sort_unstable();
    assert_eq!(got, vec![(1, true), (2, false)]);
    assert_eq!(tail.len(), 1);
}

/// With no lane, every open runs to its end and the tail is empty.
#[tokio::test(start_paused = true)]
async fn a_round_with_no_lane_runs_every_open() {
    let started = tokio::time::Instant::now();
    let opens = vec![answer_after(25, 1, false), answer_after(1850, 2, false)];
    let (got, tail) = until_first_lane(opens, |&(_, lane)| lane).await;
    assert_eq!(got.len(), 2);
    assert!(tail.is_empty());
    assert_eq!(started.elapsed(), Duration::from_millis(1850));
}

/// A late open that records when it answers, then reports `Unreachable`.
fn recording_open(
    after: Duration,
    answered: &Arc<std::sync::Mutex<Option<Duration>>>,
) -> impl std::future::Future<Output = (OpenOutcome, Option<iroh::endpoint::Connection>)> + Send + 'static
{
    let answered = Arc::clone(answered);
    let started = tokio::time::Instant::now();
    async move {
        tokio::time::sleep(after).await;
        if let Ok(mut slot) = answered.lock() {
            *slot = Some(started.elapsed());
        }
        (OpenOutcome::Unreachable, None)
    }
}

fn no_warming() -> ProxyWarmingParams {
    ProxyWarmingParams {
        enabled: false,
        rtt_threshold_ms: 150.0,
        margin_ms: 30.0,
    }
}

/// A round's pending opens keep running while nothing polls the tail, so a
/// slow lane build between the round and the fetch neither times them out nor
/// inflates their RTT. The answer waits in the tail.
#[tokio::test(start_paused = true)]
async fn late_opens_run_while_the_tail_is_not_polled() {
    use futures_util::StreamExt as _;
    let answered = Arc::new(std::sync::Mutex::new(None));
    let tail: futures_util::stream::FuturesUnordered<_> =
        std::iter::once(recording_open(Duration::from_millis(100), &answered)).collect();
    let slot = late_stream_slot(false, tail, &[], no_warming());

    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(*answered.lock().unwrap(), Some(Duration::from_millis(100)));
    let mut late = slot.take().expect("a round keeps its tail");
    assert!(matches!(
        late.tail.next().await,
        Some((OpenOutcome::Unreachable, None))
    ));
    assert!(late.tail.next().await.is_none());
}

/// Dropping the late opens stops the ones still running.
#[tokio::test(start_paused = true)]
async fn late_opens_stop_when_dropped() {
    let answered = Arc::new(std::sync::Mutex::new(None));
    let tail: futures_util::stream::FuturesUnordered<_> =
        std::iter::once(recording_open(Duration::from_secs(1), &answered)).collect();
    let slot = late_stream_slot(false, tail, &[], no_warming());
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(slot);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(*answered.lock().unwrap(), None);
}

/// A loopback `cdn/client/v1` server that closes every connection with
/// `code`, and counts the connections it saw.
async fn closing_server(
    code: u32,
) -> (Endpoint, EndpointAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use iroh::endpoint::{RelayMode, presets};
    let ep = Endpoint::builder(presets::Minimal)
        .alpns(vec![decdn_protocol::ALPN_CLIENT.to_vec()])
        .relay_mode(RelayMode::Disabled)
        .bind_addr(std::net::SocketAddrV4::new(
            std::net::Ipv4Addr::LOCALHOST,
            0,
        ))
        .unwrap()
        .bind()
        .await
        .unwrap();
    let port = ep
        .bound_sockets()
        .into_iter()
        .find(std::net::SocketAddr::is_ipv4)
        .unwrap()
        .port();
    let addr = EndpointAddr::new(ep.id()).with_ip_addr(std::net::SocketAddr::from((
        std::net::Ipv4Addr::LOCALHOST,
        port,
    )));
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (server, count) = (ep.clone(), Arc::clone(&seen));
    tokio::spawn(async move {
        while let Some(incoming) = server.accept().await {
            let Ok(conn) = incoming.await else { continue };
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            conn.close(code.into(), b"per_peer");
            // Wait for the close to reach the client before the next accept.
            conn.closed().await;
        }
    });
    (ep, addr, seen)
}

async fn client_endpoint() -> Endpoint {
    use iroh::endpoint::{RelayMode, presets};
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind_addr(std::net::SocketAddrV4::new(
            std::net::Ipv4Addr::LOCALHOST,
            0,
        ))
        .unwrap()
        .bind()
        .await
        .unwrap()
}

/// A pinned node that sheds its open stays the fetch's only candidate, with
/// no size hint, no stream and no operator, so it makes no holder until a
/// rediscovery's answer names one (#2619). It is opened once, at its
/// `--addr`, and the shed open is not retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_node_that_sheds_its_open_names_no_operator() {
    let (server, target, seen) = closing_server(decdn_protocol::APP_ERR_RATE_LIMITED).await;
    let client = client_endpoint().await;
    let pinned = PinnedNode {
        node_id: server.id(),
        addr: target.ip_addrs().next().copied(),
    };
    let conns = crate::Connections::new(client.clone());
    let ctx = open_ctx();
    let open = OpenOpts {
        marks: None,
        known_size: None,
        spec: spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
    };
    let targets = open_pinned(&offline_chain(), None, pinned, Address::ZERO, [7; 32], open).await;

    assert!(targets.pinned);
    assert!(targets.size_hint.is_none());
    assert_eq!(targets.opened.len(), 0);
    assert_eq!(
        targets
            .candidates
            .iter()
            .map(|c| (c.node_id, c.operator))
            .collect::<Vec<_>>(),
        vec![(server.id(), Address::ZERO)]
    );
    // One connection: a shed open is not retried.
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 1);
    client.close().await;
    server.close().await;
}

/// A pinned re-open that does not verify keeps the operator an earlier
/// verified answer named, so the pinned node stays the holder.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_reopen_that_sheds_keeps_the_known_operator() {
    let (server, target, _seen) = closing_server(decdn_protocol::APP_ERR_RATE_LIMITED).await;
    let client = client_endpoint().await;
    let pinned = PinnedNode {
        node_id: server.id(),
        addr: target.ip_addrs().next().copied(),
    };
    let conns = crate::Connections::new(client.clone());
    let ctx = open_ctx();
    let open = OpenOpts {
        marks: None,
        known_size: None,
        spec: spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
    };
    let known = Address::repeat_byte(0x42);
    let targets = open_pinned(&offline_chain(), None, pinned, known, [7; 32], open).await;
    assert_eq!(
        targets
            .candidates
            .iter()
            .map(|c| (c.node_id, c.operator))
            .collect::<Vec<_>>(),
        vec![(server.id(), known)]
    );
    client.close().await;
    server.close().await;
}

/// A pinned fetch that knows the blob's size (a gateway's manifest entry)
/// still opens the node, whose answer names the operator its lane pays, and
/// keeps the known size as the first size claim when the open proves none
/// (#2619).
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_fetch_with_a_known_size_opens_the_node_and_keeps_the_size() {
    let (server, target, seen) = closing_server(0).await;
    let client = client_endpoint().await;
    let site_dir = tempfile::tempdir().unwrap();
    let opts = DiscoveryOptions {
        pinned: Some(PinnedNode {
            node_id: server.id(),
            addr: target.ip_addrs().next().copied(),
        }),
        ..DiscoveryOptions::default()
    };
    let site = PullSite {
        data_dir: site_dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let conns = crate::Connections::new(client.clone());
    let ctx = open_ctx();
    let open = OpenOpts {
        marks: None,
        known_size: Some(ProvenSize::assume_for_tests(4096)),
        spec: spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
    };

    let targets = resolve_target_node(&opts, (&offline_chain(), &site), &[], [7; 32], open)
        .await
        .unwrap();

    assert!(targets.pinned);
    assert_eq!(targets.size_hint, Some(ProvenSize::assume_for_tests(4096)));
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 1);
    client.close().await;
    server.close().await;
}

/// A chain no test reaches: the pinned open verifies answers against its
/// `OperatorRegistry` domain and reads nothing else from it.
fn offline_chain() -> ChainConfig {
    crate::session::test_support::one_chain(
        "http://127.0.0.1:1".to_owned(),
        31_337,
        Address::repeat_byte(0x01),
        Address::repeat_byte(0x02),
    )
}

/// A node key for the harvest tests. `spawn_harvest` is `pub(crate)`, so
/// they live in-crate rather than in an integration test. They await the
/// returned `JoinHandle`, which the fetch path never does, for determinism.
fn harvest_key(b: u8) -> PublicKey {
    iroh::SecretKey::from_bytes(&[b; 32]).public()
}

/// The operator node `b`'s answers recover to.
fn harvest_operator(b: u8) -> Address {
    Address::from([b; 20])
}

/// Node `b` as its operator's registry row lists it.
fn harvest_candidate(b: u8) -> NodeCandidate {
    NodeCandidate {
        node_id: harvest_key(b),
        operator: harvest_operator(b),
        region_hint: None,
        multiaddrs: Bytes::new(),
    }
}

#[tokio::test]
async fn harvest_persists_identity_and_stats() {
    let dir = tempfile::tempdir().expect("tempdir");
    let regs = vec![harvest_candidate(1), harvest_candidate(2)];
    let discovered = vec![(harvest_key(1), 42.0_f64, 9_u64, harvest_operator(1))];
    // Node 2's answer refuted its row: the row's record gets a failure.
    let handle = spawn_harvest(dir.path(), regs, discovered, vec![harvest_operator(2)]);
    handle.await.expect("harvest task join");

    let store = crate::PeerStore::open(dir.path());
    let refuted = store
        .get(&harvest_operator(2))
        .expect("registry row persisted");
    assert_eq!(refuted.latency_ms, None);
    assert!(refuted.last_failure_at_secs.is_some());
    let r = store
        .get(&harvest_operator(1))
        .expect("discovered peer persisted");
    assert_eq!(r.latency_ms, Some(42.0));
    assert_eq!(r.rate_per_mb, Some(9));
    assert_eq!(r.operator, harvest_operator(1), "the answer's operator");
}

#[test]
fn harvest_counts_every_write_the_store_refuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A file where the store's directory belongs makes every write fail.
    std::fs::write(dir.path().join("peers"), b"").expect("block the store dir");
    let store = crate::PeerStore::open(dir.path());
    let regs = vec![harvest_candidate(1), harvest_candidate(2)];
    let discovered = vec![(harvest_key(1), 42.0_f64, 9_u64, harvest_operator(1))];
    let cfg = crate::StoreConfig::default();
    let tally = harvest(&store, &regs, discovered, now_secs(), &cfg);
    assert_eq!(
        tally,
        HarvestTally {
            writes: 3,
            failed: 3
        }
    );
}

/// `select_up_to` re-runs unfiltered when a region allowlist filters the pool
/// below the freshness floor, so a too-thin allowlist never starves the fetch;
/// an empty allowlist filters nothing.
#[test]
fn select_up_to_widens_when_allowlist_starves() {
    let k = crate::discovery::SELECT_K;
    let cfg = crate::StoreConfig::default();
    let de = decdn_protocol::Region::parse("DE");
    let cands: Vec<NodeCandidate> = (1u8..=4)
        .map(|b| NodeCandidate {
            node_id: harvest_key(b),
            operator: Address::from([b; 20]),
            region_hint: de,
            multiaddrs: alloy::primitives::Bytes::new(),
        })
        .collect();
    let us = decdn_protocol::Region::parse("US").expect("US is a valid region");

    // Allowlist excludes every candidate's region -> filtered to zero ->
    // below the floor -> widening re-runs unfiltered and keeps all four.
    let widened = select_up_to(cands.clone(), None, &[us], &cfg, k);
    assert_eq!(widened.len(), 4);

    // No allowlist -> nothing filtered, nothing to widen.
    let all = select_up_to(cands, None, &[], &cfg, k);
    assert_eq!(all.len(), 4);
}

/// `identity_fresh_candidates` gathers cached peers whose identity is fresh
/// (within the refresh horizon) and not suppressed/prunable, regardless of
/// latency freshness — the set the registry-read-skip path re-opens.
#[test]
fn identity_fresh_candidates_gathers_latency_stale_peers() -> anyhow::Result<()> {
    let cfg = crate::StoreConfig::default();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let now = 1_000_000;

    // Three identity-fresh peers whose latency is STALE (sampled long ago):
    // store_fast_path would reject them, but the registry-skip path keeps them.
    for b in [1u8, 2, 3] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        let stale = now - cfg.latency_ttl_secs - 1;
        store.record_sample(harvest_operator(b), &harvest_key(b), 30.0, 1, stale, &cfg)?;
    }
    // Identity-stale peer (>24h since confirmed) -> excluded.
    store.upsert_identity(&harvest_candidate(4), now - cfg.identity_refresh_secs - 1)?;
    // Freshly-failed peer -> suppressed -> excluded.
    store.upsert_identity(&harvest_candidate(5), now)?;
    store.record_failure(&harvest_operator(5), now)?;

    let cands = identity_fresh_candidates(&store, &cfg, now);
    let ids: std::collections::HashSet<_> = cands.iter().map(|c| c.node_id).collect();
    assert_eq!(ids.len(), 3);
    assert!(ids.contains(&harvest_key(1)));
    assert!(ids.contains(&harvest_key(2)));
    assert!(ids.contains(&harvest_key(3)));
    assert!(!ids.contains(&harvest_key(4)));
    assert!(!ids.contains(&harvest_key(5)));
    Ok(())
}

/// A pinned `--node-id` is one candidate that counts as a holder, at the
/// operator its answer recovered to. It carries no size hint of its own
/// (#2218): a blob fetch takes its open's ([`open_pinned`]).
#[test]
fn a_pinned_node_resolves_with_no_size_hint() {
    let operator = Address::repeat_byte(0x42);
    let targets = super::pinned_targets(harvest_key(7), operator);
    assert!(targets.pinned);
    assert!(targets.size_hint.is_none());
    assert_eq!(targets.candidates.len(), 1);
    assert_eq!(
        targets.candidates.first().map(|c| c.operator),
        Some(operator)
    );
}

/// A pinned node's open gives the first size claim only when it verifies as
/// a holder that proves a size (#2619). Any other outcome leaves the claim to
/// the lane's own open.
#[test]
fn a_pinned_open_hints_only_a_verified_holder_size() {
    let sample = (harvest_key(7), 5.0, 1, Address::repeat_byte(7));
    let sized = holder(7, 5.0);
    let size = sized.total_bytes;
    assert!(size.is_some());
    assert_eq!(
        answered_size_hint(&OpenOutcome::Holder(sized, sample)),
        size
    );
    let mut unsized_holder = holder(7, 5.0);
    unsized_holder.total_bytes = None;
    assert_eq!(
        answered_size_hint(&OpenOutcome::Holder(unsized_holder, sample)),
        None
    );
    let non_holder = discovery::WarmingCandidate {
        node_id: harvest_key(7),
        operator: Address::repeat_byte(7),
        rtt_ms: 5.0,
        multiaddrs: Bytes::new(),
        payment_pools: None,
    };
    for outcome in [
        OpenOutcome::NonHolder(non_holder, sample),
        OpenOutcome::Unreachable,
        OpenOutcome::RateLimited,
        OpenOutcome::ClockSkewed,
        OpenOutcome::Unverifiable,
        OpenOutcome::Refuted(Address::repeat_byte(8)),
        OpenOutcome::Unusable,
        OpenOutcome::Declined,
        OpenOutcome::OverCeiling(dear(8, 21)),
    ] {
        assert_eq!(answered_size_hint(&outcome), None);
    }
}

/// The price limit of the peer-store fast path tests: each stored rate is
/// within it.
const LIMIT: u64 = 20;

/// `store_fast_path` ranks selectable records by latency and excludes a
/// suppressed one, and refuses to engage below `min_fresh_candidates`. It
/// opens nothing, so it carries no size hint (#2218).
/// It takes no [`Endpoint`], so it structurally cannot issue a network
/// open — this is the open-less fast path itself, not merely tested
/// without one.
#[test]
fn fast_path_needs_min_fresh_and_ranks_by_latency() -> anyhow::Result<()> {
    let cfg = crate::StoreConfig::default();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let now = 10_000;
    for (b, lat) in [(1u8, 80.0), (2, 20.0), (3, 50.0)] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        store.record_sample(harvest_operator(b), &harvest_key(b), lat, 1, now, &cfg)?;
    }
    // A fourth, freshly-failed record: selectable would otherwise admit it,
    // but the failure suppression must exclude it.
    store.upsert_identity(&harvest_candidate(9), now)?;
    store.record_sample(harvest_operator(9), &harvest_key(9), 5.0, 1, now, &cfg)?;
    store.record_failure(&harvest_operator(9), now)?;

    let targets = store_fast_path(&store, &cfg, 4, LIMIT, now)
        .ok_or_else(|| anyhow::anyhow!("expected Some"))?;
    assert_eq!(targets.candidates.len(), 3);
    assert_eq!(targets.candidates[0].node_id, harvest_key(2)); // lowest latency first
    assert_eq!(targets.candidates[1].node_id, harvest_key(3));
    assert_eq!(targets.candidates[2].node_id, harvest_key(1));
    assert!(targets.coverage_by_node.is_empty());
    assert!(targets.samples.is_empty());
    assert_eq!(targets.opened.len(), 0, "the fast path opens nothing");
    assert!(
        targets.size_hint.is_none(),
        "nothing was opened, so the first claim comes from a header open"
    );

    // Only two selectable records -> below min_fresh_candidates -> None.
    let dir2 = tempfile::tempdir()?;
    let s2 = crate::PeerStore::open(dir2.path());
    for b in [1u8, 2] {
        s2.upsert_identity(&harvest_candidate(b), now)?;
        s2.record_sample(harvest_operator(b), &harvest_key(b), 30.0, 1, now, &cfg)?;
    }
    assert!(store_fast_path(&s2, &cfg, 4, LIMIT, now).is_none());
    Ok(())
}

/// The fast path asks no node, so it leaves out one whose stored price is above
/// the limit: a discovery asks that node again. With too few others, there is no
/// fast path.
#[test]
fn fast_path_leaves_out_a_stored_price_above_the_limit() -> anyhow::Result<()> {
    let cfg = crate::StoreConfig::default();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let now = 10_000;
    for (b, rate) in [(1u8, 20), (2, 21), (3, 1), (4, 1)] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        store.record_sample(harvest_operator(b), &harvest_key(b), 5.0, rate, now, &cfg)?;
    }
    let nodes = |limit| {
        store_fast_path(&store, &cfg, 4, limit, now).map(|targets| {
            let mut ids: Vec<_> = targets.candidates.iter().map(|c| c.node_id).collect();
            ids.sort();
            ids
        })
    };
    let of = |seeds: &[u8]| {
        let mut ids: Vec<_> = seeds.iter().map(|b| harvest_key(*b)).collect();
        ids.sort();
        ids
    };
    assert_eq!(nodes(21), Some(of(&[1, 2, 3, 4])));
    assert_eq!(nodes(20), Some(of(&[1, 3, 4])));
    assert_eq!(nodes(19), None);
    Ok(())
}

/// A resolve that starts on the fast path applies the fetch's own price limit.
#[tokio::test]
async fn a_resolve_on_the_fast_path_applies_the_price_limit() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let (now, cfg) = (now_secs(), crate::StoreConfig::default());
    for (b, rate) in [(1u8, 20), (2, 21), (3, 1), (4, 1)] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        store.record_sample(harvest_operator(b), &harvest_key(b), 5.0, rate, now, &cfg)?;
    }
    let site = PullSite {
        data_dir: dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let client = client_endpoint().await;
    let (conns, ctx, chain) = (
        Connections::new(client.clone()),
        open_ctx(),
        offline_chain(),
    );
    for (limit, sources) in [(21, 4), (20, 3)] {
        let open = OpenOpts {
            marks: None,
            known_size: None,
            spec: spec(&conns, &ctx, limit),
        };
        let opts = DiscoveryOptions::default();
        let targets = resolve_target_node(&opts, (&chain, &site), &[], [7; 32], open).await?;
        anyhow::ensure!(targets.candidates.len() == sources, "under {limit}");
        anyhow::ensure!(targets.samples.is_empty(), "no node was asked");
    }
    client.close().await;
    Ok(())
}

/// #2196: nearby nodes serving cold misses from a distant origin open slowly,
/// but a stream open is not a distance sample. After repeated opens on the
/// near nodes, the fast path still ranks them by path RTT, ahead of the
/// origin.
#[test]
fn stream_opens_do_not_rank_near_nodes_behind_the_origin() -> anyhow::Result<()> {
    let cfg = crate::StoreConfig::default();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let now = now_secs();
    // Path RTTs: two nearby caches and the transatlantic origin.
    for (b, rtt) in [(1u8, 57.0), (2, 78.0), (3, 394.0)] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        store.record_sample(harvest_operator(b), &harvest_key(b), rtt, 1, now, &cfg)?;
    }
    // A lane's first open files its quoted rate and no latency
    // (`LaneSources::record_open`).
    for _ in 0..5 {
        for b in [1u8, 2] {
            store.record_open(&harvest_operator(b), 4)?;
        }
    }

    let near = store
        .get(&harvest_operator(1))
        .ok_or_else(|| anyhow::anyhow!("missing"))?;
    assert_eq!(near.latency_ms, Some(57.0));
    assert_eq!(near.rate_per_mb, Some(4));
    let targets = store_fast_path(&store, &cfg, 4, LIMIT, now)
        .ok_or_else(|| anyhow::anyhow!("expected Some"))?;
    let order: Vec<_> = targets.candidates.iter().map(|c| c.node_id).collect();
    assert_eq!(order, [harvest_key(1), harvest_key(2), harvest_key(3)]);
    Ok(())
}

/// A failed first open stamps the peer, so the fast path skips it, and
/// leaves its path RTT alone.
#[test]
fn failed_first_open_suppresses_the_peer() -> anyhow::Result<()> {
    let cfg = crate::StoreConfig::default();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let now = now_secs();
    for (b, rtt) in [(1u8, 57.0), (2, 78.0), (3, 90.0), (4, 394.0)] {
        store.upsert_identity(&harvest_candidate(b), now)?;
        store.record_sample(harvest_operator(b), &harvest_key(b), rtt, 1, now, &cfg)?;
    }
    // A lane's delivery fault stamps its peer (`LaneSources::on_outcome`).
    store.record_failure(&harvest_operator(1), now)?;

    let failed = store
        .get(&harvest_operator(1))
        .ok_or_else(|| anyhow::anyhow!("missing"))?;
    assert!(failed.last_failure_at_secs.is_some());
    assert_eq!(failed.latency_ms, Some(57.0));
    let targets = store_fast_path(&store, &cfg, 4, LIMIT, now)
        .ok_or_else(|| anyhow::anyhow!("expected Some"))?;
    let order: Vec<_> = targets.candidates.iter().map(|c| c.node_id).collect();
    assert_eq!(order, [harvest_key(2), harvest_key(3), harvest_key(4)]);
    Ok(())
}

fn node_key(seed: u8) -> PublicKey {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn holder(seed: u8, rtt_ms: f64) -> discovery::DiscoveredHolder {
    super::tests_support::holder(seed, rtt_ms)
}

fn warming_params(enabled: bool) -> ProxyWarmingParams {
    ProxyWarmingParams {
        enabled,
        rtt_threshold_ms: 150.0,
        margin_ms: 30.0,
    }
}

/// With warming off, the failover order is exactly the holders in the order
/// they answered, and no proxy leads: nothing ranks them upfront.
#[test]
fn failover_order_keeps_holders_in_answer_order_when_warming_off() {
    let holders = vec![holder(3, 300.0), holder(1, 100.0), holder(2, 200.0)];
    let out = super::failover_order(&holders, &[], warming_params(false));
    assert!(out.warming_lead.is_none());
    let ids: Vec<_> = out.order.iter().map(|c| c.node_id).collect();
    assert_eq!(ids, vec![node_key(3), node_key(1), node_key(2)]);
}

/// When warming engages, a nearer non-holder leads the list, the rest of the
/// proxies follow nearest first, and the holders form the tail — so a walker
/// gets proxy → … → direct holder (ADR 037 § Client selection policy:
/// latency-driven proxy preference).
#[test]
fn failover_order_prepends_proxies_then_holders() {
    // Holders are all distant (>150ms threshold); two proxies beat the best
    // holder (200ms) by ≥30ms, one (190ms) does not.
    let holders = vec![holder(10, 200.0), holder(11, 250.0)];
    let warming_pool = vec![
        discovery::WarmingCandidate {
            node_id: node_key(21),
            operator: Address::repeat_byte(21),
            rtt_ms: 90.0,
            multiaddrs: Bytes::new(),
            payment_pools: None,
        },
        discovery::WarmingCandidate {
            node_id: node_key(22),
            operator: Address::repeat_byte(22),
            rtt_ms: 150.0,
            multiaddrs: Bytes::new(),
            payment_pools: None,
        },
        discovery::WarmingCandidate {
            node_id: node_key(23),
            operator: Address::repeat_byte(23),
            rtt_ms: 190.0,
            multiaddrs: Bytes::new(),
            payment_pools: None,
        },
    ];
    let out = super::failover_order(&holders, &warming_pool, warming_params(true));

    // The nearest qualifying proxy (90ms) leads and is reported for the log.
    let lead = out.warming_lead.expect("a proxy should lead");
    assert_eq!(lead.0, node_key(21));
    assert!((lead.2 - 200.0).abs() < f64::EPSILON, "best holder rtt");

    let ids: Vec<_> = out.order.iter().map(|c| c.node_id).collect();
    assert_eq!(
        ids,
        vec![
            node_key(21), // proxy 90ms
            node_key(22), // proxy 150ms (beats 200 by 50 ≥ 30)
            node_key(10), // holder 200ms
            node_key(11), // holder 250ms
        ],
        "proxy 23 (190ms) misses the 30ms margin and is dropped; holders tail the list",
    );
    // The prepended proxy carries no region hint (spoof-proofing, ADR 037).
    assert!(out.order[0].region_hint.is_none());
}

/// Warming that does not engage — no proxy clears the margin — leaves the
/// list as just the holders, with no lead.
#[test]
fn failover_order_no_qualifying_proxy_is_holders_only() {
    let holders = vec![holder(10, 200.0)];
    // A proxy only 10ms nearer misses the 30ms margin.
    let warming_pool = vec![discovery::WarmingCandidate {
        node_id: node_key(21),
        operator: Address::repeat_byte(21),
        rtt_ms: 190.0,
        multiaddrs: Bytes::new(),
        payment_pools: None,
    }];
    let out = super::failover_order(&holders, &warming_pool, warming_params(true));
    assert!(out.warming_lead.is_none());
    let ids: Vec<_> = out.order.iter().map(|c| c.node_id).collect();
    assert_eq!(ids, vec![node_key(10)]);
}

/// With no holder, the failover order is the reachable participating non-holders,
/// nearest RTT first, as pull-through serve targets (#1911): a cold blob is
/// origin-only with zero cache holders, so an empty holder set is the normal
/// first-fetch state, not a terminal error. The fallback is independent of
/// proxy warming — here warming is off — and reports no lead, size, or
/// holder coverage, since nothing answered `ok`.
#[test]
fn failover_order_empty_holders_falls_back_to_non_holders_by_rtt() {
    let non_holders = vec![
        discovery::WarmingCandidate {
            node_id: node_key(31),
            operator: Address::repeat_byte(31),
            rtt_ms: 300.0,
            multiaddrs: Bytes::new(),
            payment_pools: None,
        },
        discovery::WarmingCandidate {
            node_id: node_key(32),
            operator: Address::repeat_byte(32),
            rtt_ms: 100.0,
            multiaddrs: Bytes::new(),
            payment_pools: None,
        },
    ];
    let out = super::failover_order(&[], &non_holders, warming_params(false));

    assert!(out.warming_lead.is_none(), "no holder to warm toward");
    assert!(
        out.coverage_by_node.is_empty(),
        "non-holders carry no measured coverage"
    );
    let ids: Vec<_> = out.order.iter().map(|c| c.node_id).collect();
    assert_eq!(
        ids,
        vec![node_key(32), node_key(31)],
        "nearest non-holder (100ms) leads the pull-through fallback"
    );
    assert!(
        out.order.iter().all(|c| c.region_hint.is_none()),
        "pull-through candidates carry no region hint (spoof-proofing, ADR 037)"
    );
}

/// Registry multiaddrs survive into both rebuilt-candidate branches of
/// `failover_order` — the warming proxies and the cold-order non-holders —
/// so those lanes dial the node directly rather than through a relay.
#[test]
fn failover_order_carries_registry_multiaddrs() -> anyhow::Result<()> {
    let packed = Bytes::from(decdn_incentive::node_register::pack_multiaddrs(&[
        "/ip4/203.0.113.10/udp/4433/quic-v1".to_string(),
    ])?);
    let pool = vec![discovery::WarmingCandidate {
        node_id: node_key(21),
        operator: Address::repeat_byte(21),
        rtt_ms: 90.0,
        multiaddrs: packed.clone(),
        payment_pools: None,
    }];

    let warm = super::failover_order(&[holder(10, 200.0)], &pool, warming_params(true));
    let proxy = warm.order.first().context("proxy leads the order")?;
    assert_eq!(proxy.node_id, node_key(21));
    assert_eq!(
        proxy.multiaddrs, packed,
        "warming proxy keeps its addresses"
    );

    let cold = super::failover_order(&[], &pool, warming_params(false));
    let target = cold
        .order
        .first()
        .context("non-holder is the cold target")?;
    assert_eq!(target.multiaddrs, packed, "cold target keeps its addresses");
    Ok(())
}

/// With neither a holder nor a reachable non-holder, the order is empty —
/// the genuinely terminal case `open_and_order` turns into an error before
/// it ever calls this.
#[test]
fn failover_order_empty_when_no_holder_and_no_non_holder() {
    let out = super::failover_order(&[], &[], warming_params(true));
    assert!(out.order.is_empty());
    assert!(out.warming_lead.is_none());
}

/// `failover_order`'s `coverage_by_node` carries each holder's REAL measured
/// coverage (#1506) — not `Coverage::full` for every lane: disjoint
/// per-holder coverage {block0}/{block1} survives into the map keyed by
/// `node_id`, and a node that was never opened (e.g. a proxy) has no entry
/// at all.
#[test]
fn failover_order_coverage_by_node_carries_each_holders_real_coverage() {
    let mut h1 = holder(1, 100.0);
    h1.coverage = decdn_protocol::Coverage::from_ranges(Some(0..1));
    let mut h2 = holder(2, 200.0);
    h2.coverage = decdn_protocol::Coverage::from_ranges(Some(1..2));

    let out = super::failover_order(&[h1.clone(), h2.clone()], &[], warming_params(false));

    assert_eq!(out.coverage_by_node.get(&node_key(1)), Some(&h1.coverage));
    assert_eq!(out.coverage_by_node.get(&node_key(2)), Some(&h2.coverage));
    // Sanity: the two holders' coverage is genuinely different, not both
    // collapsed to the same (e.g. full) value.
    assert_ne!(h1.coverage, h2.coverage);
    // A node that was never opened has no entry.
    assert!(!out.coverage_by_node.contains_key(&node_key(99)));
}

/// A candidate's rate hint is its answer's sample from this resolve, else the
/// peer store's last rate; a candidate with neither is left out, and the
/// order stays the failover order.
#[test]
fn rate_hints_prefer_the_answer_then_the_store() -> anyhow::Result<()> {
    let (mut targets, node_a, node_b) = tests_support::two_holder_targets();
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let cfg = crate::StoreConfig::default();
    // The store knows b at 40; a's discovery sample (1) wins over its store rate.
    let now = now_secs();
    store.record_sample(node_a.operator, &node_a.node_id, 10.0, 99, now, &cfg)?;
    store.record_sample(node_b.operator, &node_b.node_id, 20.0, 40, now, &cfg)?;
    targets.samples = vec![(node_a.node_id, 10.0, 1, node_a.operator)];
    let hints = targets.rate_hints(&store);
    let got: Vec<_> = hints.iter().map(|h| (h.provider, h.rate_per_mb)).collect();
    assert_eq!(got, vec![(node_a.operator, 1), (node_b.operator, 40)]);

    // A node neither opened nor recorded gives no hint.
    let empty = tempfile::tempdir()?;
    let hints = targets.rate_hints(&crate::PeerStore::open(empty.path()));
    let got: Vec<_> = hints.iter().map(|h| (h.provider, h.rate_per_mb)).collect();
    assert_eq!(got, vec![(node_a.operator, 1)]);
    Ok(())
}

/// A payer context for discovery opens in these tests.
fn open_ctx() -> PoolContext {
    PoolContext::new(
        alloy::primitives::B256::repeat_byte(0x11),
        alloy::primitives::U256::ZERO,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        decdn_incentive::voucher_domain(1, Address::repeat_byte(0x33)),
    )
}

/// The whole-blob open spec over `conns` and `ctx`, at `max_rate_per_mb`.
fn spec<'a>(conns: &'a Connections, ctx: &'a PoolContext, max_rate_per_mb: u64) -> OpenSpec<'a> {
    OpenSpec {
        conns,
        ctx,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        span: (0, 0),
        max_rate_per_mb,
    }
}

fn open_domain() -> alloy::sol_types::Eip712Domain {
    decdn_incentive::operator_registry_domain(31_337, Address::repeat_byte(0x02))
}

fn served_blob() -> Vec<u8> {
    (0..70_000u32).map(|i| (i % 251) as u8).collect()
}

/// Wait until `cond` holds, for at most two seconds.
async fn eventually(what: &str, cond: impl Fn() -> bool) -> anyhow::Result<()> {
    for _ in 0..200 {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::bail!("timed out waiting for {what}")
}

/// A discovery open's failure classifies by what the node did: a shed is
/// rate-limited, a timestamp refusal clock-skewed, an answer that does not
/// verify unverifiable, and anything else unreachable.
#[test]
fn classify_open_types_each_failure() {
    type Case = (anyhow::Error, fn(&OpenOutcome) -> bool);
    let cand = harvest_candidate(1);
    let cases: Vec<Case> = vec![
        (
            anyhow::Error::new(crate::UpstreamRateLimited { label: None }).context("open_bi"),
            |o| matches!(o, OpenOutcome::RateLimited),
        ),
        (
            anyhow::Error::new(crate::UpstreamTimestampRejected { label: None })
                .context("read response"),
            |o| matches!(o, OpenOutcome::ClockSkewed),
        ),
        (
            anyhow::anyhow!("operator_sig verification failed").context(UnverifiedAnswer),
            |o| matches!(o, OpenOutcome::Unverifiable),
        ),
        (anyhow::anyhow!("connect failed: timed out"), |o| {
            matches!(o, OpenOutcome::Unreachable)
        }),
    ];
    for (err, is) in cases {
        let what = format!("{err:#}");
        let (outcome, stream) = classify_open(&cand, Err(err), decdn_protocol::MAX_RATE_PER_MB);
        assert!(is(&outcome), "{what}");
        assert!(stream.is_none());
    }
}

/// A node that misses the blob answers a signed `NotFound`: it is a
/// non-holder, kept as a pull-through target with its sample, and its stream
/// is not kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_not_found_answer_is_a_warming_candidate() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let node = FakeNode::spawn(
        Answer::Refuse {
            error: decdn_protocol::client::StreamError::NotFound,
            rate: 6,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let cand = node.candidate()?;
    let targets = open_and_order(
        std::slice::from_ref(&cand),
        None,
        [7; 32],
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert_eq!(
        targets
            .candidates
            .iter()
            .map(|c| c.node_id)
            .collect::<Vec<_>>(),
        vec![cand.node_id],
        "the non-holder is the cold pull-through target"
    );
    assert!(
        targets.coverage_by_node.is_empty(),
        "a non-holder has no coverage"
    );
    assert!(targets.size_hint.is_none());
    assert_eq!(targets.opened.len(), 0, "a refusal leaves no stream");
    assert!(
        targets
            .samples
            .iter()
            .any(|&(id, _, rate, operator)| id == cand.node_id
                && rate == 6
                && operator == node.operator_address()),
        "a non-holder's verified answer is sampled"
    );
    client.close().await;
    Ok(())
}

/// A holder that quotes above the price limit is left out and its stream
/// reset; a holder within it stays. The round names the one left out. With
/// every holder above it, the terminal error names the lowest price.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_over_max_quote_is_excluded() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let serve = |rate| Answer::Serve {
        blob: blob.clone(),
        rate,
    };
    let dear = FakeNode::spawn(serve(50), open_domain()).await?;
    let cheap = FakeNode::spawn(serve(5), open_domain()).await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let candidates = vec![dear.candidate()?, cheap.candidate()?];
    let targets = open_and_order(
        &candidates,
        None,
        hash,
        spec(&conns, &ctx, 10),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert_eq!(
        targets
            .candidates
            .iter()
            .map(|c| c.node_id)
            .collect::<Vec<_>>(),
        vec![cheap.endpoint.id()],
        "only the holder under the ceiling is ordered"
    );
    eventually("the over-ceiling stream reset", || {
        Seen::count(&dear.seen.resets) == 1
    })
    .await?;
    drop(targets);

    let err = open_and_order(
        &candidates[..1],
        None,
        hash,
        spec(&conns, &ctx, 10),
        no_warming(),
        &open_domain(),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("no holder under the ceiling"))?;
    assert!(
        err.to_string()
            .contains("the lowest price seen is 50 micro-USDC per MB"),
        "{err:#}"
    );
    assert_eq!(
        err.downcast_ref::<crate::PriceAboveLimit>().copied(),
        Some(crate::PriceAboveLimit {
            lowest_quote: 50,
            limit: 10
        })
    );
    let round = err
        .downcast_ref::<NoServeTarget>()
        .ok_or_else(|| anyhow::anyhow!("no round: {err:#}"))?;
    assert_eq!(round.over_limit[0].operator, dear.operator_address());
    assert!(!round.dropouts.unheard(), "every asked node answered");
    client.close().await;
    Ok(())
}

/// An answer whose coverage disagrees with its signed `ok` is unverifiable,
/// which the terminal error reports as a configuration fault to check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coverage_inconsistent_answer_is_unverifiable() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(Answer::Inconsistent { blob }, open_domain()).await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let cand = node.candidate()?;
    let res = open_candidate(
        &cand,
        None,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        &open_domain(),
        hash,
    )
    .await;
    let (outcome, stream) = classify_open(&cand, res, decdn_protocol::MAX_RATE_PER_MB);
    assert!(matches!(outcome, OpenOutcome::Unverifiable));
    assert!(stream.is_none());
    let err = open_and_order(
        std::slice::from_ref(&cand),
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an unverifiable answer serves nothing"))?;
    assert!(
        err.downcast_ref::<ResolveConfigFault>().is_some(),
        "{err:#}"
    );
    client.close().await;
    Ok(())
}

/// A node whose refusal quotes above the limit is a source the fetch never
/// pays, whether it lacks the blob or asks for funds. At the limit it stays a
/// serve target, and a `Declined` is a decline at any price.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_above_the_limit_is_no_serve_target() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    use decdn_protocol::client::StreamError;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    for (error, limit, over) in [
        (StreamError::NotFound, 29, true),
        (StreamError::Unfunded, 29, true),
        (StreamError::Declined, 29, false),
        (StreamError::NotFound, 30, false),
        (StreamError::Unfunded, 30, false),
    ] {
        let answer = Answer::Refuse {
            error: error.clone(),
            rate: 30,
        };
        let node = FakeNode::spawn(answer, open_domain()).await?;
        let cand = node.candidate()?;
        let spec = spec(&conns, &ctx, limit);
        let res = open_candidate(&cand, None, spec, &open_domain(), [7; 32]).await;
        let (outcome, stream) = classify_open(&cand, res, limit);
        assert!(stream.is_none());
        let price = match &outcome {
            OpenOutcome::OverCeiling(node) => Some((node.operator, node.price.lowest_quote)),
            _ => None,
        };
        let named = over.then_some((node.operator_address(), 30));
        assert_eq!(price, named, "{error:?} under {limit}");
        assert_eq!(
            matches!(outcome, OpenOutcome::Declined),
            error == StreamError::Declined
        );
    }
    client.close().await;
    Ok(())
}

/// A round in which a node answers `NotFound` and another gives no answer says
/// that one went unheard, and so does a pinned node's. A round that every node
/// answered does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_says_whether_a_node_went_unheard() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let miss = Answer::Refuse {
        error: decdn_protocol::client::StreamError::NotFound,
        rate: 6,
    };
    let node = FakeNode::spawn(miss, open_domain()).await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    // A socket that is bound and never answers.
    let silent = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let port = silent.local_addr()?.port();
    let silent_row = NodeCandidate {
        node_id: harvest_key(9),
        multiaddrs: decdn_incentive::node_register::pack_multiaddrs(&[format!(
            "/ip4/127.0.0.1/udp/{port}/quic-v1"
        )])?
        .into(),
        ..node.candidate()?
    };
    for (rows, unheard) in [
        (vec![node.candidate()?], false),
        (vec![node.candidate()?, silent_row], true),
    ] {
        let spec = spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB);
        let round =
            open_and_order(&rows, None, [7; 32], spec, no_warming(), &open_domain()).await?;
        assert_eq!(round.dropouts.unheard(), unheard);
    }
    for (pinned, unheard) in [
        ((node.addr.id, node.addr.ip_addrs().next().copied()), false),
        ((harvest_key(9), Some(silent.local_addr()?)), true),
    ] {
        let open = OpenOpts {
            marks: None,
            known_size: None,
            spec: spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        };
        let pin = PinnedNode {
            node_id: pinned.0,
            addr: pinned.1,
        };
        let chain = offline_chain();
        let round = open_pinned(&chain, None, pin, Address::ZERO, [7; 32], open).await;
        assert_eq!(round.dropouts.unheard(), unheard);
    }
    client.close().await;
    Ok(())
}

/// A node that declines the blob is counted apart in the terminal error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declined_answer_is_named_in_the_terminal_error() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let node = FakeNode::spawn(
        Answer::Refuse {
            error: decdn_protocol::client::StreamError::Declined,
            rate: 6,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let err = open_and_order(
        &[node.candidate()?],
        None,
        [7; 32],
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a declining node serves nothing"))?;
    assert!(err.to_string().contains("1 declined the blob"), "{err:#}");
    client.close().await;
    Ok(())
}

/// A node answers whatever pool the open names, and lists the pools it
/// accepts: the round keeps that list as the node's `payment_pools` hint, so
/// the pass on one of them pays it (ADR 005 § Payment pool routing).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_routes_its_node_by_its_hint() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let accepted = vec![decdn_protocol::PoolAccount::eip155(8_453, [0xB1; 20])];
    let node = FakeNode::spawn(
        Answer::MissListing {
            accepted: accepted.clone(),
            rate: 6,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let cand = node.candidate()?;
    let res = open_candidate(
        &cand,
        None,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        &open_domain(),
        [7; 32],
    )
    .await;
    let (outcome, stream) = classify_open(&cand, res, decdn_protocol::MAX_RATE_PER_MB);
    match outcome {
        OpenOutcome::NonHolder(candidate, _) => {
            assert_eq!(candidate.payment_pools.as_ref(), Some(&accepted));
        }
        _ => anyhow::bail!("a node that misses is a serve target"),
    }
    assert!(stream.is_none());
    let targets = open_and_order(
        std::slice::from_ref(&cand),
        None,
        [7; 32],
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert_eq!(targets.pool_hints.get(&cand.node_id), Some(&accepted));
    // Its one answer was a signed `NotFound`: a caller that ends without a
    // holder ends here, and every other caller starts on the node.
    assert!(targets.holds_none);
    let ended = holders_or_end(Ok(targets))
        .err()
        .context("no holder ends")?;
    assert!(
        ended.downcast_ref::<crate::NoSourceHasBlob>().is_some(),
        "{ended:#}"
    );
    client.close().await;
    Ok(())
}

/// A caller that ends without a holder, such as the gateway, asks the
/// namespace's origins first. With no namespace it ends at once, and with an
/// origin that refuses it ends naming the origins.
#[expect(
    clippy::too_many_lines,
    reason = "one fixture: each way the origins end a resolution"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_that_ends_without_a_holder_asks_the_origins_first() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    use alloy::primitives::U256;
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let refuse = || Answer::Refuse {
        error: decdn_protocol::client::StreamError::NotFound,
        rate: 1,
    };
    let refuse_at_30 = |error| Answer::Refuse { error, rate: 30 };
    let node = FakeNode::spawn(refuse(), open_domain()).await?;
    let serving = FakeNode::spawn(Answer::Serve { blob, rate: 1 }, open_domain()).await?;
    let refusing = FakeNode::spawn(refuse(), open_domain()).await?;

    // The one node is in the peer store, with enough rows that discovery
    // reads no registry.
    let dir = tempfile::tempdir()?;
    let store = crate::PeerStore::open(dir.path());
    let min = crate::StoreConfig::default().min_fresh_candidates;
    for (seed, cand) in std::iter::repeat_n(node.candidate()?, min).enumerate() {
        // The other rows claim the same node and are refuted.
        let operator = if seed == 0 {
            node.operator_address()
        } else {
            Address::repeat_byte(u8::try_from(seed)?)
        };
        store.upsert_identity(&NodeCandidate { operator, ..cand }, now_secs())?;
    }
    let mut chain = offline_chain();
    chain.governance.origin_assignment = Some(Address::repeat_byte(0x55));
    let (served, refused) = (U256::from(7), U256::from(8));
    let mut dear_origins = Vec::new();
    let (unusable, unread) = (U256::from(9), U256::from(10));
    let bad_blob = served_blob();
    let inconsistent =
        FakeNode::spawn(Answer::Inconsistent { blob: bad_blob }, open_domain()).await?;
    chain
        .origins
        .keep(unusable, vec![inconsistent.candidate()?])
        .await?;
    chain.origins.keep_failure(unread, false).await;
    chain
        .origins
        .keep(served, vec![serving.candidate()?])
        .await?;
    chain
        .origins
        .keep(refused, vec![refusing.candidate()?])
        .await?;
    // Above the limit of 20: one origin lacks the blob, one asks for funds.
    let (dear_miss, dear_funds) = (U256::from(11), U256::from(12));
    for (namespace, error) in [
        (dear_miss, decdn_protocol::client::StreamError::NotFound),
        (dear_funds, decdn_protocol::client::StreamError::Unfunded),
    ] {
        let origin = FakeNode::spawn(refuse_at_30(error), open_domain()).await?;
        chain
            .origins
            .keep(namespace, vec![origin.candidate()?])
            .await?;
        dear_origins.push(origin);
    }
    // One origin above the limit lacks the blob, and the other declines it.
    let miss_and_declined = U256::from(13);
    let declining = Answer::Refuse {
        error: decdn_protocol::client::StreamError::Declined,
        rate: 1,
    };
    let declining = FakeNode::spawn(declining, open_domain()).await?;
    let dear_miss_origin = dear_origins.first().context("one origin")?;
    chain
        .origins
        .keep(
            miss_and_declined,
            vec![dear_miss_origin.candidate()?, declining.candidate()?],
        )
        .await?;
    // The other refuses for a reason no open may give, so its answer does not
    // verify and counts as none.
    let miss_and_unverified = U256::from(14);
    let reason = decdn_protocol::client::VoucherRejectReason::BadSignature;
    let baffling = Answer::Refuse {
        error: decdn_protocol::client::StreamError::VoucherRejected {
            reason,
            bundle: None,
        },
        rate: 1,
    };
    let baffling = FakeNode::spawn(baffling, open_domain()).await?;
    chain
        .origins
        .keep(
            miss_and_unverified,
            vec![dear_miss_origin.candidate()?, baffling.candidate()?],
        )
        .await?;
    let site = PullSite {
        data_dir: dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let resolve = async |namespace: U256| {
        let open = OpenOpts {
            marks: None,
            known_size: None,
            spec: OpenSpec {
                namespace_id: namespace.to_be_bytes(),
                ..spec(&conns, &ctx, 20)
            },
        };
        let opts = DiscoveryOptions::default();
        resolve_or_end(&opts, (&chain, &site), &[], hash, open).await
    };

    let targets = resolve(served).await?;
    assert!(targets.last_resort);
    assert_eq!(
        targets.candidates.first().map(|c| c.operator),
        Some(serving.operator_address())
    );
    for (namespace, names_origins) in [
        (refused, true),
        (dear_miss, true),
        (miss_and_declined, true),
        (miss_and_unverified, true),
        (U256::ZERO, false),
    ] {
        let err = resolve(namespace).await.err().context("nobody serves")?;
        assert!(err.downcast_ref::<crate::PriceAboveLimit>().is_none());
        assert!(
            err.downcast_ref::<crate::NoSourceHasBlob>().is_some(),
            "{err:#}"
        );
        assert_eq!(
            format!("{err:#}").contains("origin(s) of namespace"),
            names_origins,
            "{err:#}"
        );
    }
    // An origin that asks for funds may hold the blob, so its price is the error.
    let err = resolve(dear_funds).await.err().context("nobody serves")?;
    let price = err.downcast_ref::<crate::PriceAboveLimit>();
    assert_eq!(price.map(|p| p.lowest_quote), Some(30), "{err:#}");
    // An origin that may hold the blob and cannot serve it now, and origins
    // that could not be read, leave open whether the blob exists.
    for (namespace, said) in [
        (unusable, "1 origin(s)"),
        (unread, "could not be read: rpc down"),
    ] {
        let err = resolve(namespace).await.err().context("nobody serves")?;
        assert!(
            err.downcast_ref::<crate::NoSourceHasBlob>().is_none(),
            "{err:#}"
        );
        assert!(err.downcast_ref::<crate::PriceAboveLimit>().is_none());
        assert!(format!("{err:#}").contains(said), "{err:#}");
    }
    drop(targets);

    // No node holds the blob and the origin's price is above the limit: the
    // blob exists, so the error is the price.
    let open = OpenOpts {
        marks: None,
        known_size: None,
        spec: OpenSpec {
            namespace_id: served.to_be_bytes(),
            ..spec(&conns, &ctx, 0)
        },
    };
    let opts = DiscoveryOptions::default();
    let err = resolve_or_end(&opts, (&chain, &site), &[], hash, open)
        .await
        .err()
        .context("the origin is above the limit")?;
    assert_eq!(
        err.downcast_ref::<crate::PriceAboveLimit>().copied(),
        Some(crate::PriceAboveLimit {
            lowest_quote: 1,
            limit: 0
        }),
        "{err:#}"
    );
    assert!(err.downcast_ref::<crate::NoSourceHasBlob>().is_none());
    assert!(err.downcast_ref::<crate::OriginsNote>().is_some());

    chain.governance.origin_assignment = None;
    let open = OpenOpts {
        marks: None,
        known_size: None,
        spec: OpenSpec {
            namespace_id: served.to_be_bytes(),
            ..spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB)
        },
    };
    let opts = DiscoveryOptions::default();
    let err = resolve_or_end(&opts, (&chain, &site), &[], hash, open)
        .await
        .err()
        .context("no origin to ask")?;
    assert_eq!(
        err.downcast_ref::<crate::OriginsNote>(),
        Some(&crate::OriginsNote::NotConfigured)
    );
    assert!(err.downcast_ref::<crate::NoSourceHasBlob>().is_some());
    client.close().await;
    Ok(())
}

/// An origin above the limit does not hide why the nodes did not serve. The
/// error names one price, the lowest of the nodes' and the origins'.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_origins_price_keeps_why_the_nodes_did_not_serve() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let declined = Answer::Refuse {
        error: decdn_protocol::client::StreamError::Declined,
        rate: 1,
    };
    let sells_at = |rate| Answer::Serve {
        blob: served_blob(),
        rate,
    };
    let hash = *blake3::hash(&served_blob()).as_bytes();
    let origin = FakeNode::spawn(sells_at(30), open_domain()).await?;
    let client = client_endpoint().await;
    let (conns, ctx) = (Connections::new(client.clone()), open_ctx());
    for (answer, said) in [
        (declined, "1 declined the blob"),
        (sells_at(40), "1 quoted above max_rate_per_mb"),
    ] {
        let node = FakeNode::spawn(answer, open_domain()).await?;
        let dir = tempfile::tempdir()?;
        let store = crate::PeerStore::open(dir.path());
        // The other rows claim the same node and are refuted.
        let min = crate::StoreConfig::default().min_fresh_candidates;
        for seed in 0..min {
            let operator = match seed {
                0 => node.operator_address(),
                _ => Address::repeat_byte(u8::try_from(seed)?),
            };
            let row = NodeCandidate {
                operator,
                ..node.candidate()?
            };
            store.upsert_identity(&row, now_secs())?;
        }
        let mut chain = offline_chain();
        chain.governance.origin_assignment = Some(Address::repeat_byte(0x55));
        let namespace = alloy::primitives::U256::from(7);
        chain
            .origins
            .keep(namespace, vec![origin.candidate()?])
            .await?;
        let site = PullSite {
            data_dir: dir.path().to_path_buf(),
            region: None,
            region_allowlist: Vec::new(),
        };
        let open = OpenOpts {
            marks: None,
            known_size: None,
            spec: OpenSpec {
                namespace_id: namespace.to_be_bytes(),
                ..spec(&conns, &ctx, 20)
            },
        };
        let opts = DiscoveryOptions::default();
        let err = resolve_or_end(&opts, (&chain, &site), &[], hash, open)
            .await
            .err()
            .context("nobody serves within the limit")?;
        let price = err.downcast_ref::<crate::PriceAboveLimit>();
        assert_eq!(price.map(|p| p.lowest_quote), Some(30), "{err:#}");
        // The note holds the origins' price too, so the causes are read below it.
        let causes: Vec<String> = err.chain().skip(1).map(ToString::to_string).collect();
        let causes = causes.join("; ");
        assert!(causes.contains(said), "{err:#}");
        assert!(!causes.contains("the lowest price seen is 40"), "{err:#}");
    }
    client.close().await;
    Ok(())
}

/// The counts of a round name every answer, and only the kinds that occur.
#[test]
fn a_rounds_answers_are_counted() {
    let none = RoundAnswers {
        asked: 2,
        holders: 0,
        lack: 0,
        unfunded: 0,
        declined: 2,
        pending: 0,
    };
    assert_eq!(none.to_string(), "2 declined it");
    assert!(none.all_declined());
    let mixed = RoundAnswers {
        asked: 6,
        holders: 1,
        lack: 1,
        unfunded: 1,
        declined: 1,
        pending: 1,
    };
    assert_eq!(
        mixed.to_string(),
        "1 hold the blob, 1 do not hold it, 1 refused the payment pool's funds, 1 declined it, \
         1 had not answered yet, 1 gave no usable answer"
    );
    assert!(!mixed.all_declined());
}

/// Two registry rows claim one node. Each is its own candidate: the row whose
/// operator the node's answer recovers to is confirmed and makes the holder,
/// and the other is refuted, with no sample, no holder and no stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_the_answer_refutes_makes_no_holder() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(Answer::Serve { blob, rate: 4 }, open_domain()).await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let real = NodeCandidate {
        operator: node.operator_address(),
        ..node.candidate()?
    };
    let squatter = NodeCandidate {
        operator: Address::repeat_byte(0x5A),
        ..node.candidate()?
    };
    let res = open_candidate(
        &squatter,
        None,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        &open_domain(),
        hash,
    )
    .await;
    let (outcome, stream) = classify_open(&squatter, res, decdn_protocol::MAX_RATE_PER_MB);
    assert!(matches!(outcome, OpenOutcome::Refuted(op) if op == squatter.operator));
    assert!(outcome.sample().is_none());
    assert!(stream.is_none(), "a refuted row's stream is cancelled");

    let targets = open_and_order(
        &[squatter.clone(), real.clone()],
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    // The round may return at the confirmed holder before the refuted row
    // answers; whichever rows answered, only the real operator holds.
    assert!(
        targets
            .candidates
            .iter()
            .all(|c| c.operator == real.operator),
        "only the confirmed row is a candidate"
    );
    assert!(targets.samples.iter().all(|s| s.3 == real.operator));
    assert!(targets.refuted.iter().all(|&op| op == squatter.operator));
    assert_eq!(targets.opened.len(), 1);
    drop(targets);
    client.close().await;
    Ok(())
}

/// A round keeps each holder's stream open for the fetch to adopt, and a
/// stream nobody takes is reset when the targets drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_keeps_each_holders_stream_until_the_targets_drop() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let targets = open_and_order(
        &[node.candidate()?],
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert_eq!(targets.opened.len(), 1);
    assert_eq!(
        targets.size_hint.map(ProvenSize::get),
        Some(u64::try_from(blob.len())?)
    );
    assert!(targets.samples.iter().any(|&(_, rtt, _, _)| rtt < f64::MAX));
    assert_eq!(Seen::count(&node.seen.resets), 0);
    drop(targets);
    eventually("the unadopted stream reset", || {
        Seen::count(&node.seen.resets) == 1
    })
    .await?;
    client.close().await;
    Ok(())
}

/// A late answer keeps its verified facts and its stream is cancelled as it
/// arrives: the fetch adopts only a first-round stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_keeps_its_facts_and_cancels_its_stream() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};
    use futures_util::StreamExt as _;
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let cand = node.candidate()?;
    let res = open_candidate(
        &cand,
        None,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        &open_domain(),
        hash,
    )
    .await;
    let conn = res.as_ref().ok().map(OpenedStream::connection);
    let (outcome, stream) = classify_open(&cand, res, decdn_protocol::MAX_RATE_PER_MB);
    let tail: futures_util::stream::FuturesUnordered<_> =
        std::iter::once(std::future::ready((cand.node_id, outcome, stream, conn))).collect();
    let slot = late_slot(tail, &[], no_warming());
    let mut late = slot.take().ok_or_else(|| anyhow::anyhow!("a tail"))?;
    match late.tail.next().await {
        Some((OpenOutcome::Holder(discovered, _), Some(_))) => {
            assert_eq!(
                discovered.total_bytes.map(ProvenSize::get),
                Some(u64::try_from(blob.len())?)
            );
            assert_eq!(discovered.rate_per_mb, 4);
            assert!(!discovered.coverage.is_empty());
        }
        _ => anyhow::bail!("the late holder keeps its facts and its connection"),
    }
    eventually("the late stream reset", || {
        Seen::count(&node.seen.resets) == 1
    })
    .await?;
    client.close().await;
    Ok(())
}

/// A pinned `--node-id` opens once for the fetch's first leg: its proven size
/// is the fetch's first size, and its stream is kept for the fetch to adopt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_open_keeps_its_stream() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let chain = offline_chain();
    let domain = operator_registry_domain(
        chain.governance.chain_id,
        chain.governance.operator_registry,
    );
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 4,
        },
        domain,
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let pinned = PinnedNode {
        node_id: node.endpoint.id(),
        addr: node.addr.ip_addrs().next().copied(),
    };
    let open = OpenOpts {
        marks: None,
        known_size: None,
        spec: spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
    };
    let targets = open_pinned(&chain, None, pinned, Address::ZERO, hash, open).await;
    assert!(targets.pinned);
    assert_eq!(
        targets.size_hint.map(ProvenSize::get),
        Some(u64::try_from(blob.len())?)
    );
    assert_eq!(targets.opened.len(), 1);
    assert_eq!(
        targets.candidates.first().map(|c| c.operator),
        Some(node.operator_address()),
        "the pinned node's lane pays the operator its answer recovered to"
    );
    assert_eq!(Seen::count(&node.seen.opens), 1);
    drop(targets);
    client.close().await;
    Ok(())
}

/// A node that holds part of the blob and does not cover the span refuses it
/// `NotFound` with the blocks it holds: discovery reads it as a holder of
/// those blocks, with no stream, so the multi-source plan stripes across it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_not_found_with_held_blocks_is_a_partial_holder() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let held = decdn_protocol::Coverage::from_ranges(Some(0..2));
    let full = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let partial = FakeNode::spawn(
        Answer::Partial {
            coverage: held.clone(),
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let (full_cand, partial_cand) = (full.candidate()?, partial.candidate()?);
    let res = open_candidate(
        &partial_cand,
        None,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        &open_domain(),
        hash,
    )
    .await;
    match classify_open(&partial_cand, res, decdn_protocol::MAX_RATE_PER_MB) {
        (OpenOutcome::Holder(discovered, _), None) => {
            assert_eq!(discovered.coverage, held);
            assert!(discovered.total_bytes.is_none(), "a refusal proves no size");
        }
        _ => anyhow::bail!("a NotFound with held blocks is a partial holder with no stream"),
    }
    // A partial holder is no lane: the round returns at the holder that
    // serves the span, and keeps only that holder's stream.
    let targets = open_and_order(
        &[full_cand.clone(), partial_cand.clone()],
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert!(
        targets
            .candidates
            .iter()
            .any(|c| c.node_id == full_cand.node_id)
    );
    assert_eq!(
        targets.opened.len(),
        1,
        "only the serving holder's stream is kept"
    );
    drop(targets);
    // With no holder that serves the span, the round runs every open, and
    // the partial holder is a holder of its blocks.
    let targets = open_and_order(
        std::slice::from_ref(&partial_cand),
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    assert_eq!(
        targets.coverage_by_node.get(&partial_cand.node_id),
        Some(&held)
    );
    assert_eq!(targets.opened.len(), 0);
    let holders = crate::lane_sources::holders_from(
        &targets,
        &std::collections::HashSet::new(),
        &mut crate::lane_sources::Nodes::default(),
    );
    let partial_holder = holders
        .iter()
        .find(|h| h.provider == partial.operator_address())
        .ok_or_else(|| anyhow::anyhow!("the partial holder is a holder"))?;
    assert!(partial_holder.discovered_holder);
    assert_eq!(partial_holder.coverage.as_ref(), Some(&held));
    client.close().await;
    Ok(())
}

/// A registry row names no operator: the node's answer does. An answer that
/// recovers to X makes a holder on lane provider X, and the stream it keeps
/// is adopted on that lane alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_names_the_provider_its_lane_pays() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let cand = node.candidate()?;
    anyhow::ensure!(
        cand.operator.is_zero(),
        "the registry row names no operator"
    );
    let targets = open_and_order(
        std::slice::from_ref(&cand),
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    let holders = crate::lane_sources::holders_from(
        &targets,
        &std::collections::HashSet::new(),
        &mut crate::lane_sources::Nodes::default(),
    );
    let providers: Vec<_> = holders.iter().map(|h| h.provider).collect();
    assert_eq!(providers, vec![node.operator_address()]);

    // The kept stream is paid only on the lane of the operator that signed
    // it.
    let stream = targets
        .opened
        .remove(&cand.node_id)
        .ok_or_else(|| anyhow::anyhow!("the holder's stream is kept"))?;
    assert_eq!(stream.operator(), node.operator_address());
    let zero = alloy::primitives::U256::ZERO;
    let other = ctx
        .clone()
        .with_provider(Address::repeat_byte(0x99), zero, zero);
    assert!(
        !stream.paid_by(&other),
        "another provider's lane cannot pay it"
    );
    let own = ctx.with_provider(node.operator_address(), zero, zero);
    assert!(stream.paid_by(&own));
    stream.cancel();
    client.close().await;
    Ok(())
}

/// Two nodes whose answers recover to one operator leave one lane, at the
/// nearer node by rank: one-per-provider holds after the answers, whatever
/// the registry rows say.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_nodes_of_one_operator_leave_one_lane() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let operator = alloy::signers::local::PrivateKeySigner::random();
    let serve = || Answer::Serve {
        blob: blob.clone(),
        rate: 4,
    };
    let first = FakeNode::spawn_as(serve(), open_domain(), operator.clone()).await?;
    let second = FakeNode::spawn_as(serve(), open_domain(), operator.clone()).await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let candidates = vec![first.candidate()?, second.candidate()?];
    let mut targets = open_and_order(
        &candidates,
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    // Wait for both answers, so the set holds both nodes.
    if let Some(mut late) = targets.late.take() {
        use futures_util::StreamExt as _;
        while let Some((outcome, _conn)) = late.tail.next().await {
            if let OpenOutcome::Holder(holder, _) = outcome {
                targets.candidates.push(holder.candidate);
            }
        }
    }
    let answered: Vec<_> = targets
        .candidates
        .iter()
        .map(|c| (c.node_id, c.operator))
        .collect();
    assert_eq!(answered.len(), 2, "both nodes answered: {answered:?}");
    assert!(answered.iter().all(|&(_, op)| op == operator.address()));
    let mut nodes = crate::lane_sources::Nodes::default();
    let holders =
        crate::lane_sources::holders_from(&targets, &std::collections::HashSet::new(), &mut nodes);
    let providers: Vec<_> = holders.iter().map(|h| h.provider).collect();
    assert_eq!(providers, vec![operator.address()], "one lane per operator");
    assert_eq!(
        nodes.get(&operator.address()).map(|n| n.node_id),
        targets.candidates.first().map(|c| c.node_id),
        "the first-ranked node is the operator's"
    );
    drop(targets);
    client.close().await;
    Ok(())
}

/// Beside a holder, each non-holder that warming does not pick stands by,
/// nearest first, with no region hint and with its registry addresses. The
/// order itself has the holder and the picked proxy alone.
#[test]
fn failover_order_keeps_the_other_non_holders_as_standbys() {
    let packed = Bytes::from_static(b"addresses");
    let node = |byte: u8, rtt_ms: f64| discovery::WarmingCandidate {
        node_id: node_key(byte),
        operator: Address::repeat_byte(byte),
        rtt_ms,
        multiaddrs: packed.clone(),
        payment_pools: None,
    };
    let pool = [node(21, 300.0), node(22, 90.0), node(23, 190.0)];
    let ids = |nodes: &[NodeCandidate]| nodes.iter().map(|c| c.node_id).collect::<Vec<_>>();

    let warm = super::failover_order(&[holder(10, 200.0)], &pool, warming_params(true));
    assert_eq!(ids(&warm.order), vec![node_key(22), node_key(10)]);
    assert_eq!(ids(&warm.standbys), vec![node_key(23), node_key(21)]);
    assert!(
        warm.standbys
            .iter()
            .all(|c| c.region_hint.is_none() && c.multiaddrs == packed)
    );

    let off = super::failover_order(&[holder(10, 200.0)], &pool, warming_params(false));
    assert_eq!(ids(&off.order), vec![node_key(10)]);
    assert_eq!(
        ids(&off.standbys),
        vec![node_key(22), node_key(23), node_key(21)]
    );

    let cold = super::failover_order(&[], &pool, warming_params(true));
    assert_eq!(
        cold.order.len(),
        3,
        "every non-holder is an ordinary source"
    );
    assert!(cold.standbys.is_empty());
}

/// A round keeps a node that answered `NotFound` before the round ended as a
/// standby beside the holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_keeps_a_non_holder_as_a_standby() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode};
    let hash = *blake3::hash(&served_blob()).as_bytes();
    // No answer serves the span, so the round waits for both.
    let coverage = decdn_protocol::Coverage::from_ranges(Some(1..2));
    let partial = FakeNode::spawn(Answer::Partial { coverage, rate: 4 }, open_domain()).await?;
    let miss = FakeNode::spawn(
        Answer::Refuse {
            error: decdn_protocol::client::StreamError::NotFound,
            rate: 4,
        },
        open_domain(),
    )
    .await?;
    let client = client_endpoint().await;
    let conns = Connections::new(client.clone());
    let ctx = open_ctx();
    let targets = open_and_order(
        &[partial.candidate()?, miss.candidate()?],
        None,
        hash,
        spec(&conns, &ctx, decdn_protocol::MAX_RATE_PER_MB),
        no_warming(),
        &open_domain(),
    )
    .await?;
    let holders = crate::lane_sources::holders_from(
        &targets,
        &std::collections::HashSet::new(),
        &mut crate::lane_sources::Nodes::default(),
    );
    let seen: Vec<_> = holders
        .iter()
        .map(|h| (h.provider, (h.role == crate::SourceRole::Standby)))
        .collect();
    assert_eq!(
        seen,
        vec![
            (partial.operator_address(), false),
            (miss.operator_address(), true)
        ]
    );
    // The estimate reads the holder's rate alone.
    let empty = tempfile::tempdir()?;
    let hints = targets.rate_hints(&crate::PeerStore::open(empty.path()));
    let priced: Vec<_> = hints.iter().map(|h| h.provider).collect();
    assert_eq!(priced, vec![partial.operator_address()]);
    client.close().await;
    Ok(())
}

/// A standby routed to the more preferred pool does not take the first pass
/// from the only holder's pool.
#[test]
fn a_standby_does_not_choose_the_first_pass() -> anyhow::Result<()> {
    let pool = |byte: u8| decdn_incentive::Deployment {
        chain_id: 1,
        payment_pool: Address::repeat_byte(byte),
    };
    let route = crate::pool_route::PoolRoute::new(&[pool(0xAA), pool(0xBB)], |_| false)
        .context("a route")?;
    let node = |seed: u8| iroh::SecretKey::from_bytes(&[seed; 32]).public();
    let mut targets = pinned_targets(node(1), Address::repeat_byte(1));
    targets.standbys = pinned_targets(node(2), Address::repeat_byte(2)).candidates;
    targets.pool_hints = HashMap::from([
        (node(1), vec![pool(0xBB).pool_account()]),
        (node(2), vec![pool(0xAA).pool_account()]),
    ]);
    let passes = crate::pool_route::PoolPasses::new(route);
    anyhow::ensure!(targets.first_pass(&passes) == pool(0xBB));
    Ok(())
}
