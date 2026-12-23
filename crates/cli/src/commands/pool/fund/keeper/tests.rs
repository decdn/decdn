use std::sync::Mutex;

use clap::Parser as _;
use decdn_common::cli::{Cli, Command, PoolArgs, PoolCommand};
use decdn_incentive::{CapabilityGrant, PoolId};
use http_body_util::BodyExt as _;
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use tokio::net::TcpListener;

use super::super::super::super::gateway::RegisterRequest;
use super::super::super::super::local_http::{Body, json, serve, text};
use super::*;

const POOL: PoolId = PoolId::repeat_byte(0x11);
const CAP: u64 = 1_000;
const DEPLOYMENT: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(1),
};

/// How the fake gateway answers `PUT /_capability`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Register {
    /// Takes the capability and says so.
    #[default]
    Honest,
    /// Takes the capability and answers 500, as when the answer is lost.
    LoseAnswer,
    /// Keeps the capability to itself: answers 500 and lists nothing.
    Steal,
}

/// A gateway's in-memory state, which a restart clears.
#[derive(Default)]
struct State {
    pending: Option<Address>,
    /// Each capability it lists, with what its key spent.
    held: Vec<(CapabilityGrant, u64)>,
    /// Every registration it was sent, across restarts.
    received: Vec<RegisterRequest>,
    register: Register,
    /// Whether `/_status` cannot read the store.
    unreadable: bool,
}

/// A stand-in for `decdn gateway`: the three routes the keeper uses.
#[derive(Clone, Default)]
struct FakeGateway(Arc<Mutex<State>>);

impl FakeGateway {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    /// Drop every key and capability, as a restart does.
    fn restart(&self) {
        let mut state = self.state();
        state.pending = None;
        state.held.clear();
    }

    /// Set what every held key spent.
    fn spend(&self, spent: u64) {
        for (_, held) in &mut self.state().held {
            *held = spent;
        }
    }

    async fn answer(self, req: Request<Incoming>) -> Response<Body> {
        let route = (req.method().clone(), req.uri().path().to_owned());
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let mut state = self.state();
        match (route.0, route.1.as_str()) {
            (Method::GET, "/_delegate") => {
                let address = *state
                    .pending
                    .get_or_insert_with(|| PrivateKeySigner::random().address());
                json(
                    StatusCode::OK,
                    &serde_json::json!({ "address": address.to_string() }),
                )
            }
            (Method::PUT, "/_capability") => {
                let request: RegisterRequest = serde_json::from_slice(&body).unwrap();
                let grant = CapabilityGrant::from_token(&request.capability).unwrap();
                state.received.push(request);
                if state.pending != Some(grant.signer) {
                    return text(StatusCode::CONFLICT, "unknown key\n");
                }
                state.pending = None;
                if state.register != Register::Steal {
                    state.held.push((grant, 0));
                }
                if state.register == Register::Honest {
                    text(StatusCode::CREATED, "")
                } else {
                    text(StatusCode::INTERNAL_SERVER_ERROR, "")
                }
            }
            (Method::GET, "/_status") => {
                let capabilities: Vec<_> = state
                    .held
                    .iter()
                    .map(|(grant, _)| {
                        serde_json::json!({
                            "cap": grant.spending_cap,
                            "expiry": grant.expiry,
                            "pool": grant.pool_id.to_string(),
                            "signer": grant.signer.to_string(),
                            "spent": false,
                        })
                    })
                    .collect();
                let lanes: Vec<_> = state
                    .held
                    .iter()
                    .map(|(grant, spent)| {
                        serde_json::json!({
                            "signer": grant.signer.to_string(),
                            "pool_id": grant.pool_id,
                            "lanes": [],
                            "spent_micro_usdc": spent,
                            "bytes_delivered": 0,
                        })
                    })
                    .collect();
                let pools = (!state.unreadable)
                    .then(|| serde_json::json!({ "pools": {}, "delegate_lanes": lanes }));
                json(
                    StatusCode::OK,
                    &serde_json::json!({
                        "mode": "public",
                        "capabilities": capabilities,
                        "pools": pools,
                        "pool_error": state.unreadable.then_some("locked"),
                    }),
                )
            }
            _ => text(StatusCode::NOT_FOUND, ""),
        }
    }
}

/// `decdn pool assign --watch` args, with `extra` after them.
fn args(extra: &[&str]) -> PoolAssignArgs {
    let pool = POOL.to_string();
    let mut argv = vec![
        "decdn",
        "pool",
        "assign",
        "--pool-id",
        &pool,
        "--gateway",
        "http://127.0.0.1:1",
        "--host",
        "www.example.com",
        "--max-blob-mb",
        "10",
        "--challenge-above-mb",
        "2",
        "--cap-micro-usdc",
        "1000",
        "--watch",
    ];
    argv.extend_from_slice(extra);
    match Cli::try_parse_from(argv).unwrap().command {
        Command::Pool(PoolArgs {
            command: PoolCommand::Assign(assign),
        }) => assign,
        other => unreachable!("parsed as {other:?}"),
    }
}

/// A gateway on loopback and a keeper for it, with a low-water mark of 200
/// under a cap of 1000.
async fn keeper() -> (FakeGateway, Keeper) {
    decdn_common::tls::install_crypto_provider();
    let gateway = FakeGateway::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let served = gateway.clone();
    tokio::spawn(async move {
        serve(
            &listener,
            move |req| served.clone().answer(req),
            std::future::pending(),
        )
        .await;
    });
    let args = args(&["--low-water-micro-usdc", "200", "--expiry-secs", "3600"]);
    let keeper = Keeper {
        api: GatewayApi::new(&origin.parse().unwrap()).unwrap(),
        terms: Terms::from_args(&args).unwrap(),
        keystore: PrivateKeySigner::random(),
        deployment: DEPLOYMENT,
        rpc_url: None,
        cfg: KeeperConfig::from_args(&args).unwrap(),
        status: Arc::new(KeeperStatus::default()),
        sent: HashMap::new(),
    };
    (gateway, keeper)
}

/// The registrations counted so far: missing, low water, expiry.
fn counts(keeper: &Keeper) -> [u64; 3] {
    Reason::ALL.map(|reason| keeper.status.sent(reason).load(Ordering::Relaxed))
}

fn failures(keeper: &Keeper) -> u64 {
    keeper.status.failures.load(Ordering::Relaxed)
}

/// The first check funds the gateway under the terms the flags name, and the
/// next ones leave it alone. A restarted gateway is funded again, with a
/// capability for its new key.
#[tokio::test]
async fn a_restarted_gateway_is_funded_again() {
    let (gateway, mut keeper) = keeper().await;
    keeper.tick().await;
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 0, 0]);
    let first = {
        let state = gateway.state();
        let (grant, _) = state.held.first().unwrap();
        assert_eq!(grant.pool_id, POOL);
        assert_eq!(grant.spending_cap, CAP);
        assert_eq!(
            grant.owner(&DEPLOYMENT.voucher_domain()).unwrap(),
            keeper.keystore.address()
        );
        let sent = serde_json::to_value(state.received.first().unwrap()).unwrap();
        assert_eq!(sent.get("max_blob_mb").unwrap(), 10);
        assert_eq!(sent.get("challenge_above_mb").unwrap(), 2);
        assert_eq!(
            sent.pointer("/scope/hosts").unwrap(),
            &serde_json::json!(["www.example.com"])
        );
        grant.signer
    };

    gateway.restart();
    keeper.tick().await;
    keeper.tick().await;
    assert_eq!(counts(&keeper), [2, 0, 0]);
    let state = gateway.state();
    assert_eq!(state.held.len(), 1);
    assert_ne!(state.held.first().unwrap().0.signer, first);
    assert_eq!(failures(&keeper), 0);
}

/// Low water registers the next capability while the first can still pay, and
/// once: the two caps together are above the mark.
#[tokio::test]
async fn low_water_overlaps_the_next_capability() {
    let (gateway, mut keeper) = keeper().await;
    keeper.tick().await;
    gateway.spend(CAP - 200);
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 0, 0], "exactly the mark is not below");
    gateway.spend(CAP - 199);
    keeper.tick().await;
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 1, 0]);
    assert_eq!(gateway.state().held.len(), 2);
}

/// A capability that nears its expiry is followed by a new one before the
/// gateway drops it, and what is left under the old cap does not count.
#[tokio::test]
async fn a_capability_near_expiry_is_followed_by_a_new_one() {
    let (gateway, mut keeper) = keeper().await;
    keeper.tick().await;
    let renew_after = keeper.cfg.renew_after;
    for sent in keeper.sent.values_mut() {
        *sent = sent.checked_sub(renew_after).unwrap();
    }
    keeper.tick().await;
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 0, 1]);
    assert_eq!(gateway.state().held.len(), 2, "the two overlap");
}

/// A gateway that keeps each capability and denies it gets one per check, and
/// every one of them counts.
#[tokio::test]
async fn a_capability_the_gateway_denies_still_counts() {
    let (gateway, mut keeper) = keeper().await;
    gateway.state().register = Register::Steal;
    for _ in 0..3 {
        keeper.tick().await;
    }
    assert_eq!(counts(&keeper), [3, 0, 0]);
    assert_eq!(failures(&keeper), 3);
    assert_eq!(gateway.state().received.len(), 3);
    assert_eq!(keeper.sent.len(), 1, "only the latest key is remembered");
}

/// A registration the gateway took but whose answer was lost is found at the
/// next check, not repeated.
#[tokio::test]
async fn a_lost_answer_registers_nothing_twice() {
    let (gateway, mut keeper) = keeper().await;
    gateway.state().register = Register::LoseAnswer;
    keeper.tick().await;
    assert_eq!(failures(&keeper), 1);
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 0, 0]);
    assert_eq!(gateway.state().held.len(), 1);
}

/// A gateway that cannot read its store says nothing about its spend, so the
/// check fails and registers nothing.
#[tokio::test]
async fn an_unknown_spend_registers_nothing() {
    let (gateway, mut keeper) = keeper().await;
    keeper.tick().await;
    gateway.state().unreadable = true;
    keeper.tick().await;
    assert_eq!(counts(&keeper), [1, 0, 0]);
    assert_eq!(failures(&keeper), 1);
}

/// The exposition carries each reason's count under its own label.
#[test]
fn the_registrations_render_by_reason() {
    let status = KeeperStatus::default();
    status.missing.store(3, Ordering::Relaxed);
    status.low_water.store(4, Ordering::Relaxed);
    status.expiry.store(5, Ordering::Relaxed);
    status.failures.store(6, Ordering::Relaxed);
    status.last_check_unix.store(7, Ordering::Relaxed);
    let text = status.render();
    for line in [
        "# TYPE decdn_gateway_keeper_registrations_total counter",
        "decdn_gateway_keeper_registrations_total{reason=\"missing\"} 3",
        "decdn_gateway_keeper_registrations_total{reason=\"low_water\"} 4",
        "decdn_gateway_keeper_registrations_total{reason=\"expiry\"} 5",
        "decdn_gateway_keeper_failures_total 6",
        "decdn_gateway_keeper_last_check_unix 7",
    ] {
        assert!(text.lines().any(|l| l == line), "{line}: {text}");
    }
}

/// Terms under which every check would register another are refused: a mark
/// at the cap, or a life that ends before the renewal is due.
#[test]
fn terms_that_are_always_due_are_refused() {
    let cfg = |low: &str, life: &str| {
        KeeperConfig::from_args(&args(&[
            "--low-water-micro-usdc",
            low,
            "--expiry-secs",
            life,
        ]))
    };
    let err = cfg("1000", "3600").unwrap_err().to_string();
    assert!(err.contains("below --cap-micro-usdc"), "{err}");
    let lead = EXPIRY_MARGIN_SECS + 2 * 60;
    let err = cfg("999", &lead.to_string()).unwrap_err().to_string();
    assert!(err.contains("too short"), "{err}");
    let shortest = cfg("999", &(lead + 1).to_string()).unwrap();
    assert_eq!(shortest.renew_after, Duration::from_secs(1));
}
