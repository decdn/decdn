use alloy::signers::local::PrivateKeySigner;

use super::*;

#[tokio::test]
async fn a_malformed_rpc_url_stays_out_of_the_error() {
    let err = ChainPool::connect(
        "htt p://rpc.example/v2/SECRET-API-KEY",
        deployment(),
        PrivateKeySigner::random(),
    )
    .await
    .err()
    .unwrap()
    .to_string();
    assert!(!err.contains("SECRET-API-KEY"), "{err}");
    assert!(err.contains("not a valid URL"), "{err}");
}

/// reqwest names the URL in a transport error; the key in its path must
/// not survive into `ChainPool`'s error (decdn/sponsord#38).
#[tokio::test]
async fn an_unreachable_rpc_url_stays_out_of_the_error() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let err = ChainPool::connect(
        &format!("http://127.0.0.1:{port}/v3/SECRET-API-KEY"),
        deployment(),
        PrivateKeySigner::random(),
    )
    .await
    .err()
    .unwrap();
    let err = format!("{err:#}");
    assert!(err.contains("eth_chainId"), "{err}");
    assert!(
        err.contains("tcp connect error"),
        "the cause is kept: {err}"
    );
    assert!(!err.contains("SECRET-API-KEY"), "{err}");
    assert!(!err.contains(&format!(":{port}")), "{err}");
}

/// An RPC that serves another chain fails the connect before any pool read,
/// naming the configured and the served chain id.
#[tokio::test]
async fn an_rpc_on_another_chain_fails_the_connect() {
    let stub = decdn_incentive::test_rpc::GasStub::spawn(21_000)
        .await
        .unwrap();
    let err = ChainPool::connect(stub.url(), deployment(), PrivateKeySigner::random())
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("chain_id is 421614"), "{err}");
    assert!(err.contains("serves chain 1"), "{err}");
}

/// A `ChainPool` on chain 1 over `url`, sending as `signer` and bounding each
/// request at `request_timeout`, with every contract at the zero address.
fn pool_over(url: &str, signer: PrivateKeySigner, request_timeout: Duration) -> ChainPool {
    let owner = signer.address();
    let provider = treasury_provider(url.parse().unwrap(), 1, signer, request_timeout).unwrap();
    ChainPool {
        contract: PaymentPool::new(Address::ZERO, provider.clone()),
        provider,
        owner,
        token: Address::ZERO,
        payment_pool: Address::ZERO,
    }
}

/// The request bound the hang tests use, short so they run in real time.
const SHORT_BOUND: Duration = Duration::from_millis(200);

/// How long a hang test lets a call run before it calls the call unbounded:
/// well past [`SHORT_BOUND`] times the requests one call makes.
const GUARD: Duration = Duration::from_secs(10);

/// A loopback RPC that accepts every connection and reads, but never
/// answers. It serves until the returned task is aborted.
async fn silent_rpc() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    (url, server)
}

/// An RPC that never answers ends every `ChainPool` call at the request
/// bound with an error, so a sweep ends, counts a failure and retries at the
/// next tick rather than holding a stop request for ever (#3180). A read
/// that times out before a send carries no unconfirmed marker: nothing was
/// signed.
#[tokio::test]
async fn every_chain_pool_call_ends_when_the_rpc_never_answers() {
    let (url, server) = silent_rpc().await;
    let pool = pool_over(&url, PrivateKeySigner::random(), SHORT_BOUND);
    let id = B256::ZERO;
    let bounded = async {
        [
            pool.remaining(id).await.err().unwrap(),
            pool.top_up(id, MicroUsdc(1)).await.err().unwrap(),
            pool.pool_owner(id).await.err().unwrap(),
            pool.is_issuer(id, Address::ZERO).await.err().unwrap(),
            pool.transaction(TxHash::ZERO).await.err().unwrap(),
            pool.confirmed_nonce().await.err().unwrap(),
            pool.pending_nonce().await.err().unwrap(),
            pool.send_top_up_at(id, MicroUsdc(1), 0)
                .await
                .err()
                .unwrap(),
        ]
    };
    let errors = tokio::time::timeout(GUARD, bounded)
        .await
        // Each call ends at the request bound.
        .unwrap();
    server.abort();
    for err in errors {
        let shown = format!("{err:#}");
        assert!(shown.contains("timed out"), "{shown}");
        assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{shown}");
    }
}

/// A stub whose allowance read answers "enough" (no approve is sent) and
/// whose `eth_sendRawTransaction` never answers.
async fn stalled_send_rpc() -> decdn_incentive::test_rpc::GasStub {
    use alloy::sol_types::SolValue as _;
    decdn_incentive::test_rpc::GasStub::spawn_scripted(
        21_000,
        decdn_incentive::test_rpc::StubScript {
            hang: Some("eth_sendRawTransaction"),
            call: Some(U256::MAX.abi_encode().into()),
        },
    )
    .await
    .unwrap()
}

/// A `topUp` whose send request times out may still have been broadcast, so
/// it fails with [`TopUpUnconfirmed`] at its nonce and no hash: the keeper
/// holds further top-ups on it rather than sending a second (#3180).
#[tokio::test]
async fn a_top_up_whose_send_never_answers_is_held_unconfirmed() {
    let stub = stalled_send_rpc().await;
    let pool = pool_over(stub.url(), PrivateKeySigner::random(), SHORT_BOUND);
    // The send ends at the request bound.
    let err = tokio::time::timeout(GUARD, pool.top_up(B256::ZERO, MicroUsdc(1)))
        .await
        .unwrap()
        .unwrap_err();
    // The stub answers the pending nonce with 0.
    assert_eq!(
        err.downcast_ref::<TopUpUnconfirmed>(),
        Some(&TopUpUnconfirmed { tx: None, nonce: 0 }),
        "{err:#}"
    );
}

/// A re-sent `topUp` whose send request times out stays unconfirmed at the
/// nonce it was sent at, as a first send does.
#[tokio::test]
async fn a_re_sent_top_up_whose_send_never_answers_stays_unconfirmed() {
    let stub = stalled_send_rpc().await;
    let pool = pool_over(stub.url(), PrivateKeySigner::random(), SHORT_BOUND);
    // The send ends at the request bound.
    let err = tokio::time::timeout(GUARD, pool.send_top_up_at(B256::ZERO, MicroUsdc(1), 7))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TopUpUnconfirmed>(),
        Some(&TopUpUnconfirmed { tx: None, nonce: 7 }),
        "{err:#}"
    );
}

/// A deployment on chain 421614, which no stub serves.
const fn deployment() -> Deployment {
    Deployment {
        chain_id: 421_614,
        payment_pool: Address::ZERO,
    }
}

/// One link of a hand-built error chain.
#[derive(Debug)]
struct Link(&'static str, Option<Box<Link>>);

impl std::fmt::Display for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Link {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.1.as_deref().map(|l| l as _)
    }
}

fn chain(links: &[&'static str]) -> Link {
    let mut iter = links.iter().rev();
    let mut out = Link(iter.next().unwrap(), None);
    for l in iter {
        out = Link(l, Some(Box::new(out)));
    }
    out
}

#[test]
fn redacted_strips_each_link_and_skips_a_repeat() {
    const REQWEST: &str = "error sending request for url (http://rpc.example/v3/KEY)";
    let err = chain(&[REQWEST, REQWEST, "client error (Connect)", "refused"]);
    assert_eq!(
        redacted(&err),
        "error sending request: client error (Connect): refused"
    );
    // Only a repeat of the link before is dropped.
    assert_eq!(redacted(&chain(&["a", "b", "a"])), "a: b: a");
    assert_eq!(redacted(&chain(&["a"])), "a");
}

#[test]
fn a_top_up_error_keeps_its_markers_but_not_the_url() {
    const REQWEST: &str = "error sending request for url (http://rpc.example/v3/KEY)";
    let marker = TopUpUnconfirmed {
        tx: Some(alloy::primitives::TxHash::repeat_byte(0xAB)),
        nonce: 7,
    };
    let unconfirmed = anyhow::Error::new(chain(&[REQWEST, "timed out"]))
        .context("await topUp receipt")
        .context(marker);
    let err = redacted_top_up("top up 0x11".to_owned(), &unconfirmed);
    let kept = err.downcast_ref::<TopUpUnconfirmed>().unwrap();
    assert_eq!((kept.tx, kept.nonce), (marker.tx, marker.nonce));
    let shown = format!("{err:#}");
    assert!(!shown.contains("rpc.example"), "{shown}");
    assert!(!shown.contains("KEY"), "{shown}");
    assert_eq!(
        shown,
        format!("top up 0x11: {marker}: await topUp receipt: error sending request: timed out")
    );

    let short = anyhow::Error::new(chain(&[REQWEST]))
        .context("submit topUp")
        .context(AllowanceShortfall);
    let err = redacted_top_up("top up 0x11".to_owned(), &short);
    assert!(err.downcast_ref::<AllowanceShortfall>().is_some());
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none());
    assert!(!format!("{err:#}").contains("rpc.example"));

    let closed = anyhow::Error::new(chain(&[REQWEST]))
        .context("re-send topUp at nonce 7")
        .context("topUp reverted PoolNotOpen")
        .context(PoolNotOpen);
    let err = redacted_top_up("top up 0x11".to_owned(), &closed);
    assert!(err.downcast_ref::<PoolNotOpen>().is_some());
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none());
    let shown = format!("{err:#}");
    assert!(!shown.contains("rpc.example"), "{shown}");
    assert_eq!(
        shown,
        "top up 0x11: the pool accepts no funds: topUp reverted PoolNotOpen: re-send topUp at \
         nonce 7: error sending request"
    );

    let plain = redacted_top_up("top up 0x11".to_owned(), &anyhow::anyhow!("{REQWEST}"));
    assert!(plain.downcast_ref::<AllowanceShortfall>().is_none());
    assert!(plain.downcast_ref::<PoolNotOpen>().is_none());
    assert_eq!(format!("{plain:#}"), "top up 0x11: error sending request");
}

/// Every chain call names the RPC URL when it fails; none of
/// `ChainPool`'s errors may carry it (decdn/sponsord#38).
#[tokio::test]
async fn no_chain_pool_error_names_the_rpc_url() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let url = format!("http://127.0.0.1:{port}/v3/SECRET-API-KEY");
    let pool = pool_over(&url, PrivateKeySigner::random(), RPC_REQUEST_TIMEOUT);
    let id = B256::ZERO;
    let errors = [
        pool.remaining(id).await.err().unwrap(),
        pool.top_up(id, MicroUsdc(1)).await.err().unwrap(),
        pool.pool_owner(id).await.err().unwrap(),
        pool.transaction(TxHash::ZERO).await.err().unwrap(),
        pool.confirmed_nonce().await.err().unwrap(),
        pool.pending_nonce().await.err().unwrap(),
        pool.send_top_up_at(id, MicroUsdc(1), 0)
            .await
            .err()
            .unwrap(),
    ];
    for err in errors {
        let err = format!("{err:#}");
        assert!(
            err.contains("tcp connect error"),
            "the cause is kept: {err}"
        );
        assert!(!err.contains("SECRET-API-KEY"), "{err}");
        assert!(!err.contains(&format!(":{port}")), "{err}");
    }
}

/// The treasury provider carries the send-leg marker: a `topUp` whose send
/// request fails in transport is told apart from one whose chain reads
/// failed, which is what keeps the former held as unconfirmed (#2431).
#[tokio::test]
async fn treasury_provider_marks_a_failed_send_request() {
    let signer = PrivateKeySigner::random();
    let request = alloy::rpc::types::TransactionRequest {
        from: Some(signer.address()),
        to: Some(alloy::primitives::TxKind::Call(Address::repeat_byte(0x01))),
        nonce: Some(0),
        gas: Some(21_000),
        chain_id: Some(1),
        max_fee_per_gas: Some(1),
        max_priority_fee_per_gas: Some(1),
        ..Default::default()
    };
    let provider = treasury_provider(
        "http://127.0.0.1:1".parse().unwrap(),
        1,
        signer,
        RPC_REQUEST_TIMEOUT,
    )
    .unwrap();
    let err = provider.send_transaction(request).await.unwrap_err();
    assert!(
        decdn_incentive::tx::SendLegFailure::from_transport_error(&err).is_some(),
        "{err}"
    );
}

/// The treasury provider sends an estimated gas limit with
/// [`decdn_incentive::tx::GAS_HEADROOM`] on top, so a call whose path costs
/// more in the block it mines in than at the estimate still fits (#2730).
#[tokio::test]
async fn treasury_provider_sends_an_estimate_with_headroom() {
    let estimate = 57_076;
    let stub = decdn_incentive::test_rpc::GasStub::spawn(estimate)
        .await
        .unwrap();
    let signer = PrivateKeySigner::random();
    let request = alloy::rpc::types::TransactionRequest {
        from: Some(signer.address()),
        to: Some(alloy::primitives::TxKind::Call(Address::repeat_byte(0x01))),
        nonce: Some(0),
        chain_id: Some(1),
        max_fee_per_gas: Some(1),
        max_priority_fee_per_gas: Some(1),
        ..Default::default()
    };
    let provider =
        treasury_provider(stub.url().parse().unwrap(), 1, signer, RPC_REQUEST_TIMEOUT).unwrap();
    let _pending = provider.send_transaction(request).await.unwrap();
    assert_eq!(
        stub.sent_gas_limits(),
        vec![decdn_incentive::tx::with_headroom(estimate)]
    );
}

/// A `topUp` whose receipt never arrives returns at
/// [`RECEIPT_TIMEOUT`] as [`TopUpUnconfirmed`] naming the tx, which the
/// keeper holds on, rather than waiting forever and holding a stop request
/// with it.
#[tokio::test(start_paused = true)]
async fn a_top_up_whose_receipt_never_arrives_lapses_unconfirmed() {
    use alloy::sol_types::SolValue as _;
    use decdn_incentive::test_rpc::{SCRIPTED_NONCE, SCRIPTED_TX, ScriptedRpc};

    // The one `eth_call` is the allowance read: already enough, so no approve.
    let provider = ScriptedRpc::parked_receipt()
        .answering_calls([alloy::primitives::Bytes::from(U256::MAX.abi_encode())])
        .provider()
        .erased();
    let pool = ChainPool {
        contract: PaymentPool::new(Address::repeat_byte(0x01), provider.clone()),
        provider,
        owner: Address::repeat_byte(0x22),
        token: Address::repeat_byte(0x02),
        payment_pool: Address::repeat_byte(0x01),
    };
    let err = tokio::time::timeout(
        RECEIPT_TIMEOUT * 2,
        pool.top_up(B256::repeat_byte(0x33), MicroUsdc(1_000)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TopUpUnconfirmed>(),
        Some(&TopUpUnconfirmed {
            tx: Some(SCRIPTED_TX),
            nonce: SCRIPTED_NONCE,
        }),
        "{err:#}"
    );
}
