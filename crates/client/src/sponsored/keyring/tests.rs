use std::collections::VecDeque;
use std::sync::Mutex;

use alloy::hex;
use alloy::primitives::Address;
use alloy::sol_types::{SolCall as _, SolValue as _};
use decdn_incentive::test_rpc::{METHOD_NOT_FOUND, RpcStub};

use super::*;
use crate::sponsored::BoxError;

const DAY: u64 = 24 * 60 * 60;

fn deployment(byte: u8) -> Deployment {
    Deployment {
        chain_id: 421_614,
        payment_pool: Address::repeat_byte(byte),
    }
}

/// What the application answers one ask with.
#[derive(Clone)]
enum Answer {
    /// A capability for the asked address, with this cap, expiring this many
    /// seconds from now.
    Issue { cap: u64, expires_in: u64 },
    /// A capability for another address.
    ForAnother,
    /// This text, whatever it is.
    Text(&'static str),
    /// A failure.
    Fail,
}

const GOOD: Answer = Answer::Issue {
    cap: 1_000,
    expires_in: DAY,
};

/// An application that answers from a script, and every address it was asked
/// about.
struct App {
    script: Mutex<VecDeque<Answer>>,
    asked: Mutex<Vec<Address>>,
    /// The key file as it was while each ask was open.
    key_file: PathBuf,
    seen: Mutex<Vec<String>>,
}

impl App {
    fn asked(&self) -> Vec<Address> {
        self.asked.lock().unwrap().clone()
    }
}

fn token_for(signer: Address, cap: u64, expiry: u64) -> String {
    let capability = decdn_incentive::Capability {
        signer,
        spending_cap: cap,
        pool_id: B256::repeat_byte(0x11),
        expiry,
    }
    .sign(
        &PrivateKeySigner::random(),
        &deployment(0xA1).voucher_domain(),
    )
    .unwrap();
    CapabilityGrant::from_signed_capability(&capability).to_token()
}

#[async_trait::async_trait]
impl TokenSource for App {
    async fn token(&self, address: Address) -> Result<String, BoxError> {
        self.asked.lock().unwrap().push(address);
        self.seen
            .lock()
            .unwrap()
            .push(std::fs::read_to_string(&self.key_file).unwrap_or_default());
        let answer = self.script.lock().unwrap().pop_front();
        match answer.expect("no ask past the script") {
            Answer::Issue { cap, expires_in } => {
                Ok(token_for(address, cap, unix_now() + expires_in))
            }
            Answer::ForAnother => Ok(token_for(
                Address::repeat_byte(0x77),
                1_000,
                unix_now() + DAY,
            )),
            Answer::Text(text) => Ok(text.to_owned()),
            Answer::Fail => Err("no captcha, no token".into()),
        }
    }
}

/// An on-chain check that accepts every grant, or fails each with one error.
struct Checked(Option<SponsoredError>);

impl GrantCheck for Checked {
    async fn check(&self, _: &CapabilityGrant) -> Result<(), SponsoredError> {
        self.0.clone().map_or(Ok(()), Err)
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    app: Arc<App>,
}

impl Fixture {
    fn new(script: &[Answer]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let app = Arc::new(App {
            script: Mutex::new(script.iter().cloned().collect()),
            asked: Mutex::default(),
            key_file: dir.path().join(KEY_FILE),
            seen: Mutex::default(),
        });
        Self { dir, app }
    }

    fn open_for(&self, pool: u8, check: Option<SponsoredError>) -> Keyring<Checked> {
        let app = Arc::clone(&self.app) as Arc<dyn TokenSource>;
        Keyring::open(self.dir.path(), deployment(pool), app, Checked(check)).unwrap()
    }

    /// The data directory's keyring, as a client that just started opens it.
    fn open(&self) -> Keyring<Checked> {
        self.open_for(0xA1, None)
    }
}

#[tokio::test]
async fn a_new_client_asks_once_and_keeps_the_answer_across_restarts() {
    let fx = Fixture::new(&[GOOD]);
    let first = fx.open().current().await.unwrap();
    assert_eq!(fx.app.asked(), vec![first.signer.address()]);
    let again = fx.open().current().await.unwrap();
    assert_eq!(again.signer.address(), first.signer.address());
    assert_eq!(again.capability.capability, first.capability.capability);
    assert_eq!(fx.app.asked().len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn only_the_owner_can_read_the_key_file() {
    use std::os::unix::fs::PermissionsExt as _;
    let fx = Fixture::new(&[GOOD]);
    fx.open().current().await.unwrap();
    let mode = std::fs::metadata(fx.dir.path().join(KEY_FILE))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
}

/// A capability's cap counts everything its key ever signed, so one with the
/// same cap buys no more for the same key.
#[tokio::test]
async fn a_renewed_capability_names_a_new_key() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    let mut keyring = fx.open();
    let first = keyring.current().await.unwrap().signer.address();
    let second = keyring.renew().await.unwrap().signer.address();
    assert_ne!(first, second);
    assert_eq!(fx.app.asked(), vec![first, second]);
    assert_eq!(fx.open().current().await.unwrap().signer.address(), second);
}

/// The key is on disk before the application is asked, so one killed while it
/// asks does not lose the key its token is issued to.
#[tokio::test]
async fn the_asked_key_is_saved_before_the_ask() {
    let fx = Fixture::new(&[GOOD]);
    let key = fx.open().current().await.unwrap().signer.to_bytes();
    let seen = fx.app.seen.lock().unwrap().clone();
    assert!(
        seen.iter().all(|file| file.contains(&key.to_string())),
        "{seen:?}"
    );
    assert_eq!(seen.len(), 1);
}

/// A failed ask leaves the key pending, so the next one names it again.
#[tokio::test]
async fn a_failed_ask_is_repeated_for_the_same_key() {
    let fx = Fixture::new(&[Answer::Fail, GOOD]);
    let err = fx.open().current().await.unwrap_err();
    assert_eq!(
        err,
        SponsoredError::Token("no captcha, no token".to_owned())
    );
    fx.open().current().await.unwrap();
    let asked = fx.app.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked.first(), asked.last());
}

/// A failed renewal keeps the capability the client has.
#[tokio::test]
async fn a_failed_renewal_keeps_the_stored_capability() {
    let fx = Fixture::new(&[GOOD, Answer::Fail]);
    let mut keyring = fx.open();
    let first = keyring.current().await.unwrap().signer.address();
    keyring.renew().await.unwrap_err();
    assert_eq!(fx.open().current().await.unwrap().signer.address(), first);
}

/// A stored capability inside the node's expiry margin pays for nothing.
#[tokio::test]
async fn a_stored_capability_about_to_expire_is_replaced() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    let mut keyring = fx.open();
    let first = keyring.current().await.unwrap();
    let key = first.signer.to_bytes();
    keyring.file.current = Some(Issued {
        key,
        token: token_for(
            first.signer.address(),
            1_000,
            unix_now() + NODE_EXPIRY_MARGIN_SECS,
        ),
    });
    let second = keyring.current().await.unwrap();
    assert_ne!(first.signer.address(), second.signer.address());
}

/// A capability binds one pool contract, so one for another is no use.
#[tokio::test]
async fn a_client_on_another_pool_contract_starts_over() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    let first = fx.open().current().await.unwrap();
    let second = fx.open_for(0xB2, None).current().await.unwrap();
    assert_ne!(first.signer.address(), second.signer.address());
}

/// The key is a throwaway: a torn file costs one capability, and must not
/// stop every later pull.
#[tokio::test]
async fn an_unreadable_key_file_starts_over() {
    let fx = Fixture::new(&[GOOD]);
    std::fs::write(fx.dir.path().join(KEY_FILE), "{not json").unwrap();
    fx.open().current().await.unwrap();
    assert_eq!(fx.app.asked().len(), 1);
}

#[tokio::test]
async fn a_token_that_cannot_pay_is_refused_and_not_stored() {
    let cases = [
        Answer::Text("not a token"),
        Answer::ForAnother,
        Answer::Issue {
            cap: 0,
            expires_in: DAY,
        },
        Answer::Issue {
            cap: 1_000,
            expires_in: NODE_EXPIRY_MARGIN_SECS,
        },
    ];
    for case in cases {
        let fx = Fixture::new(&[case, GOOD]);
        let err = fx.open().current().await.unwrap_err();
        assert!(matches!(err, SponsoredError::BadToken(_)), "{err:?}");
        fx.open().current().await.unwrap();
    }
}

/// A token whose signer the pool does not know would reach the application
/// as "blob not found".
#[tokio::test]
async fn a_token_the_pool_refuses_is_not_stored() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    let refused = SponsoredError::BadToken("not the owner".to_owned());
    let err = fx
        .open_for(0xA1, Some(refused.clone()))
        .current()
        .await
        .unwrap_err();
    assert_eq!(err, refused);
    fx.open().current().await.unwrap();
    assert_eq!(fx.app.asked().len(), 2);
}

/// A publisher that moves to another pool, or revokes the key that signed,
/// leaves a capability nodes refuse.
#[tokio::test]
async fn a_stored_capability_the_pool_refuses_is_asked_for_again() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    fx.open().current().await.unwrap();
    let refused = SponsoredError::BadToken("closed".to_owned());
    let err = fx
        .open_for(0xA1, Some(refused.clone()))
        .current()
        .await
        .unwrap_err();
    assert_eq!(err, refused);
    assert_eq!(fx.app.asked().len(), 2);
}

#[tokio::test]
async fn a_stored_capability_is_used_while_the_chain_cannot_be_read() {
    let fx = Fixture::new(&[GOOD]);
    let first = fx.open().current().await.unwrap();
    let unread = SponsoredError::Other("no route to host".to_owned());
    let again = fx.open_for(0xA1, Some(unread)).current().await.unwrap();
    assert_eq!(again.signer.address(), first.signer.address());
}

/// A backend that gives each address one token would give a refused one
/// forever.
#[tokio::test]
async fn a_refused_token_is_followed_by_an_ask_for_a_new_key() {
    let fx = Fixture::new(&[Answer::Text("not a token"), GOOD]);
    fx.open().current().await.unwrap_err();
    fx.open().current().await.unwrap();
    let asked = fx.app.asked();
    assert_ne!(asked.first(), asked.last());
}

/// The token may be good, so a backend that gives each address one token
/// must be asked for the same one.
#[tokio::test]
async fn a_token_that_could_not_be_checked_is_asked_for_again() {
    let fx = Fixture::new(&[GOOD, GOOD]);
    let unread = SponsoredError::Other("no route to host".to_owned());
    let err = fx.open_for(0xA1, Some(unread.clone())).current().await;
    assert_eq!(err.unwrap_err(), unread);
    fx.open().current().await.unwrap();
    let asked = fx.app.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked.first(), asked.last());
}

/// What the on-chain check says of a good token while its RPC is at `url`.
async fn checked_at(url: String) -> SponsoredError {
    let pool = OnChain(PaymentPoolChain {
        rpc_url: url,
        deployment: deployment(0xA1),
    });
    let token = token_for(Address::repeat_byte(0x77), 1_000, unix_now() + DAY);
    let grant = CapabilityGrant::from_token(&token).unwrap();
    let check = tokio::time::timeout(std::time::Duration::from_secs(60), pool.check(&grant));
    check.await.expect("the check gives up").unwrap_err()
}

/// An RPC URL can carry an API key, and an application shows its users what
/// went wrong.
#[tokio::test]
async fn an_rpc_that_is_down_refuses_no_token_and_keeps_its_url() {
    let err = checked_at("http://127.0.0.1:1/v2/SECRET".to_owned()).await;
    assert!(matches!(err, SponsoredError::Other(_)), "{err:?}");
    assert!(!err.to_string().contains("SECRET"), "{err}");
}

/// What the on-chain check says of a token of cap 1000 for a pool that reads
/// as `pool`, with `spent` of the token's key spent. `issuer` is whether the
/// key that signed the token is an issuer of the pool. `pool` takes that key.
async fn checked_against(
    pool: impl Fn(Address) -> PaymentPool::Pool,
    issuer: bool,
    spent: u64,
) -> Result<(), SponsoredError> {
    let token = token_for(Address::repeat_byte(0x77), 1_000, unix_now() + DAY);
    let grant = CapabilityGrant::from_token(&token).unwrap();
    let signed_by = grant.owner(&deployment(0xA1).voucher_domain()).unwrap();
    let reads = [
        (
            PaymentPool::getPoolCall::SELECTOR,
            pool(signed_by).abi_encode(),
        ),
        (PaymentPool::isIssuerCall::SELECTOR, issuer.abi_encode()),
        (
            PaymentPool::getAuthorizationCall::SELECTOR,
            PaymentPool::Authorization {
                cap: 1_000,
                expiry: u64::MAX,
                spent,
            }
            .abi_encode(),
        ),
    ];
    let rpc = RpcStub::spawn(move |method, params| {
        let call = params.get(0).filter(|_| method == "eth_call");
        let input = call.and_then(|call| call.get("input")?.as_str());
        let read = reads.iter().find(|(selector, _)| {
            input.is_some_and(|i| i.starts_with(&hex::encode_prefixed(selector)))
        });
        read.map_or(METHOD_NOT_FOUND, |(_, result)| {
            Ok(hex::encode_prefixed(result).into())
        })
    })
    .await
    .unwrap();
    let pool = OnChain(PaymentPoolChain {
        rpc_url: rpc.url().to_owned(),
        deployment: deployment(0xA1),
    });
    pool.check(&grant).await
}

const fn pool_of(owner: Address, status: Status) -> PaymentPool::Pool {
    PaymentPool::Pool {
        owner,
        status,
        disputeDeadline: 0,
        deposit: 1_000_000,
        totalRedeemed: 0,
    }
}

#[tokio::test]
async fn a_token_the_pools_owner_or_issuer_signed_pays() {
    let owned = checked_against(|key| pool_of(key, Status::Open), false, 999).await;
    assert_eq!(owned, Ok(()));
    let other = Address::repeat_byte(0x0C);
    let issued = checked_against(|_| pool_of(other, Status::Open), true, 0).await;
    assert_eq!(issued, Ok(()));
}

/// Each is the token's fault. Read as the chain's, it keeps a client paying
/// with a capability no node takes.
#[tokio::test]
async fn a_token_the_chain_refuses_is_a_bad_one() {
    let other = Address::repeat_byte(0x0C);
    for (why, checked) in [
        (
            "neither the owner",
            checked_against(|_| pool_of(other, Status::Open), false, 0).await,
        ),
        (
            "does not exist",
            checked_against(|_| pool_of(Address::ZERO, Status::Open), false, 0).await,
        ),
        (
            "closed or closing",
            checked_against(|key| pool_of(key, Status::Closing), false, 0).await,
        ),
        (
            "cap is spent",
            checked_against(|key| pool_of(key, Status::Open), false, 1_000).await,
        ),
    ] {
        let Err(SponsoredError::BadToken(reason)) = checked else {
            panic!("{why}: {checked:?}");
        };
        assert!(reason.contains(why), "{reason}");
    }
}

/// An RPC that takes the request and never answers it holds up every pull.
#[tokio::test(start_paused = true)]
async fn an_rpc_that_never_answers_is_given_up_on() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let err = checked_at(format!("http://{}", silent.local_addr().unwrap())).await;
    assert!(err.to_string().contains("did not answer"), "{err:?}");
    assert!(matches!(err, SponsoredError::Other(_)), "{err:?}");
}

#[test]
fn only_an_open_pool_pays_and_up_to_the_cap() {
    let token = token_for(Address::repeat_byte(0x77), 1_000, unix_now() + DAY);
    let grant = CapabilityGrant::from_token(&token).unwrap();
    assert_eq!(cannot_pay(&grant, Status::Open, 999), None);
    assert!(cannot_pay(&grant, Status::Open, 1_000).is_some());
    assert!(cannot_pay(&grant, Status::Closing, 0).is_some());
    assert!(cannot_pay(&grant, Status::Closed, 0).is_some());
}

/// Backends answer with a trailing newline often enough.
#[tokio::test]
async fn a_token_may_have_space_around_it() {
    struct Spaced;
    #[async_trait::async_trait]
    impl TokenSource for Spaced {
        async fn token(&self, address: Address) -> Result<String, BoxError> {
            Ok(format!(
                " {}\n",
                token_for(address, 1_000, unix_now() + DAY)
            ))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    Keyring::open(
        dir.path(),
        deployment(0xA1),
        Arc::new(Spaced),
        Checked(None),
    )
    .unwrap()
    .current()
    .await
    .unwrap();
}
