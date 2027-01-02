use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy::primitives::{Address, TxHash};
use decdn_client::FundingEvent;
use decdn_client::bundle::{BundleEnd, BundleManifest, BundleObserver as _, ManifestEntry};
use decdn_client::buyer_pool::{UnconfirmedEscrows, escrowed_but_untracked};
use decdn_incentive::{Capability, operator_registry_domain};
use futures_util::FutureExt as _;
use tokio::sync::watch;

use super::payment::{Payer, Payment};
use super::state::Observer;
use super::worker::{
    END_WAIT, Job, Work, end_warnings, ended, refuse_foreign, tell_end, tell_running_low,
};
use super::*;

const URI: &str = "decdn:1111111111111111111111111111111111111111111111111111111111111111";
const KEY: [u8; 32] = [7; 32];

/// How long a step may take that waits for nothing.
const SOON: Duration = Duration::from_secs(20);

fn config(dir: &tempfile::TempDir) -> ClientConfig {
    ClientConfig {
        data_dir: dir.path().join("client").display().to_string(),
        governance_rpc_url: "http://127.0.0.1:1".to_owned(),
        governance_chain_id: 1,
        operator_registry: "0x1111111111111111111111111111111111111111".to_owned(),
        payment_rpc_url: "http://127.0.0.1:2".to_owned(),
        payment_chain_id: 2,
        payment_pool: "0x2222222222222222222222222222222222222222".to_owned(),
        relay_urls: vec!["https://relay.example".to_owned()],
        max_rate_per_mb: Some(25),
        min_throughput_bps: None,
        deposit: None,
        origin_assignment: None,
    }
}

/// [`config`] with both chains at an RPC that answers nothing: a download
/// waits on it. Keep the listener.
fn config_stuck(dir: &tempfile::TempDir) -> (ClientConfig, TcpListener) {
    let rpc = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", rpc.local_addr().unwrap());
    let config = ClientConfig {
        governance_rpc_url: url.clone(),
        payment_rpc_url: url,
        ..config(dir)
    };
    (config, rpc)
}

/// The terms of a [`token`].
const CAP: u64 = 1_000;
const EXPIRY: u64 = 10_000_000_000;

/// A `dcap1:` token for `key`.
fn token(key: &[u8; 32]) -> String {
    token_for(key, CAP, EXPIRY)
}

/// [`token`] on other terms.
fn token_for(key: &[u8; 32], spending_cap: u64, expiry: u64) -> String {
    let owner = PrivateKeySigner::random();
    let signed = Capability {
        signer: PrivateKeySigner::from_slice(key).unwrap().address(),
        spending_cap,
        pool_id: B256::repeat_byte(0x11),
        expiry,
    }
    .sign(&owner, &operator_registry_domain(1, Address::ZERO))
    .unwrap();
    CapabilityGrant::from_signed_capability(&signed).to_token()
}

/// What `token` pays with.
fn capability(token: String) -> Funds {
    Funds::Capability { token }
}

async fn soon<T>(step: impl Future<Output = T>) -> T {
    tokio::time::timeout(SOON, step).await.expect("in time")
}

/// The price limit is 20 unless the application sets one, and no value turns
/// it off by accident: 0 is an error that names the one that accepts any price.
#[test]
fn the_price_limit_defaults_to_20_and_refuses_0() {
    let dir = tempfile::tempdir().unwrap();
    let limit = |max_rate_per_mb| {
        Settings::try_from(ClientConfig {
            max_rate_per_mb,
            ..config(&dir)
        })
        .map(|settings| settings.max_rate_per_mb)
    };
    assert_eq!(limit(None).unwrap(), 20);
    assert_eq!(limit(Some(1000)).unwrap(), 1000);
    for refused in [0, 1001] {
        let Err(GetError::InvalidArgument { reason }) = limit(Some(refused)) else {
            panic!("{refused} is no limit");
        };
        assert!(
            reason.starts_with(&format!("max_rate_per_mb: {refused} is not a price limit")),
            "{reason}"
        );
        assert!(reason.contains("1000 accepts any price"), "{reason}");
    }
}

/// No speed target is set unless the application names one, and 0 is an error.
#[test]
fn a_speed_target_is_optional_and_at_least_1() {
    let dir = tempfile::tempdir().unwrap();
    let target = |min_throughput_bps| {
        Settings::try_from(ClientConfig {
            min_throughput_bps,
            ..config(&dir)
        })
        .map(|settings| settings.min_throughput_bps.map(std::num::NonZeroU64::get))
    };
    assert_eq!(target(None).unwrap(), None);
    assert_eq!(target(Some(1)).unwrap(), Some(1));
    let Err(GetError::InvalidArgument { reason }) = target(Some(0)) else {
        panic!("0 is no speed");
    };
    assert_eq!(
        reason,
        "min_throughput_bps: 0 is not a speed; leave it out to keep a slow node"
    );
}

/// The two chains are alike, so a swap would show only as a failed payment.
#[test]
fn each_setting_reaches_its_own_chain() {
    let dir = tempfile::tempdir().unwrap();
    let parsed = Settings::try_from(config(&dir)).unwrap();
    assert_eq!(parsed.data_dir, dir.path().join("client"));
    let governance = &parsed.chain.governance;
    assert_eq!(governance.rpc_url, "http://127.0.0.1:1");
    assert_eq!(governance.chain_id, 1);
    assert_eq!(governance.operator_registry, Address::repeat_byte(0x11));
    assert_eq!(parsed.pool.chain_id, 2);
    assert_eq!(parsed.pool.payment_pool, Address::repeat_byte(0x22));
    let pool = parsed.chain.pool(parsed.pool).unwrap();
    assert_eq!(pool.rpc_url, "http://127.0.0.1:2");
    assert_eq!(parsed.relays.len(), 1);
    assert_eq!(parsed.max_rate_per_mb, 25);
    assert_eq!(parsed.deposit, U256::from(10_000_000));

    let deposit = Some(3);
    let parsed = Settings::try_from(ClientConfig {
        deposit,
        ..config(&dir)
    });
    assert_eq!(parsed.unwrap().deposit, U256::from(3));

    assert_eq!(governance.origin_assignment, None, "the fallback is opt-in");
    let parsed = Settings::try_from(ClientConfig {
        origin_assignment: Some("0x3333333333333333333333333333333333333333".to_owned()),
        ..config(&dir)
    })
    .unwrap();
    assert_eq!(
        parsed.chain.governance.origin_assignment,
        Some(Address::repeat_byte(0x33))
    );
}

#[test]
fn a_malformed_setting_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let bad = || "nonsense".to_owned();
    let mut cases = [
        ("operator_registry", config(&dir)),
        ("payment_pool", config(&dir)),
        ("relay_urls", config(&dir)),
        ("deposit", config(&dir)),
        ("origin_assignment", config(&dir)),
    ];
    cases[0].1.operator_registry = bad();
    cases[1].1.payment_pool = bad();
    cases[2].1.relay_urls = vec![bad()];
    cases[3].1.deposit = Some(0);
    cases[4].1.origin_assignment = Some(bad());
    for (setting, config) in cases {
        let err = Settings::try_from(config).unwrap_err();
        assert!(
            matches!(err, GetError::InvalidArgument { .. }),
            "{setting}: {err:?}"
        );
        assert!(err.to_string().contains(setting), "{setting}: {err}");
    }
}

#[tokio::test]
async fn a_malformed_argument_is_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let get = |uri: &str, key: &[u8], funds: Funds| {
        Arc::clone(&client)
            .get(uri, "out".to_owned(), key, funds, None)
            .map(drop)
            .unwrap_err()
            .to_string()
    };
    let err = get("https://example.com", &KEY, Funds::Own);
    assert!(err.contains("uri"), "{err}");
    let err = get(URI, b"short", Funds::Own);
    assert!(err.contains("key"), "{err}");
    let err = get(URI, &KEY, capability("nonsense".to_owned()));
    assert!(err.contains("capability: "), "{err}");
    let err = get(URI, &KEY, capability(token(&[8; 32])));
    assert!(err.contains("capability"), "another key's: {err}");
    client.shutdown().await;
}

/// A host whose process ends has no minute for a `shutdown`, and must not go on
/// with a client's threads up.
#[tokio::test]
async fn a_halt_stops_the_clients_under_it_and_waits_for_their_threads() {
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ((stuck, _rpc), (elsewhere, _rpc2)) = (config_stuck(&dir), config_stuck(&other));
    let halt = Arc::new(Halt::default());
    let client = soon(Client::open_under(stuck.clone(), &halt))
        .await
        .unwrap();
    let outside = soon(Client::open(elsewhere)).await.unwrap();
    let out = dir.path().join("out").display().to_string();
    let get = Arc::clone(&client)
        .get(URI, out.clone(), &KEY, Funds::Own, None)
        .unwrap();

    let halting = Arc::clone(&halt);
    soon(tokio::task::spawn_blocking(move || halting.now()))
        .await
        .unwrap();
    // The data directory goes with the thread that held it.
    assert!(client.done.is_cancelled());
    assert_eq!(soon(get.wait()).await, Err(GetError::Cancelled));
    let after = client.get(URI, out, &KEY, Funds::Own, None).unwrap();
    assert_eq!(soon(after.wait()).await, Err(GetError::Cancelled));

    // Nothing opens under it any more, and a client outside it goes on.
    let late = soon(Client::open_under(stuck, &halt)).await;
    assert!(late.is_err(), "{late:?}");
    assert!(!outside.closed.is_cancelled());
    soon(outside.shutdown()).await;
}

/// The address an application names to its backend. The key is the first
/// account of anvil's, whose address is published.
#[test]
fn a_key_has_its_address() {
    let key =
        alloy::hex::decode("ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80");
    assert_eq!(
        address_of(&key.unwrap()).unwrap(),
        "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"
    );
    // One that lost a byte is not another key.
    for bad in [&b"hunter2"[..], &[0; 32], &[7; 31], &[7; 33]] {
        // The whole message: the key is a secret, in any spelling.
        let reason = "key: not a 32-byte secp256k1 private key".to_owned();
        assert_eq!(address_of(bad), Err(GetError::InvalidArgument { reason }));
    }
}

#[tokio::test]
async fn a_data_directory_serves_one_client_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let second = soon(Client::open(config(&dir))).await;
    assert_eq!(second.map(drop).unwrap_err(), GetError::Busy);
    soon(client.shutdown()).await;
    let third = soon(Client::open(config(&dir))).await.unwrap();
    soon(third.shutdown()).await;
}

/// A client nothing names any more lets go of its data directory.
#[tokio::test]
async fn a_released_client_stops() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let done = client.done.clone();
    drop(client);
    soon(done.cancelled()).await;
    soon(Client::open(config(&dir))).await.unwrap();
}

/// A garbage collector releases a client nothing names any more, also while
/// the application awaits its download.
#[tokio::test]
async fn a_download_outlives_the_applications_reference_to_its_client() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let out = dir.path().join("out").display().to_string();
    let download = client.get(URI, out, &KEY, Funds::Own, None).unwrap();
    // The RPC refuses it: the download ran.
    let err = soon(download.wait()).await.unwrap_err();
    assert!(matches!(err, GetError::Other { .. }), "{err:?}");
}

/// A client whose worker died has cancelled nothing: the application that
/// takes it for a cancel would start the download again, and again.
#[tokio::test]
async fn a_download_of_a_client_that_died_is_not_cancelled() {
    let (jobs, queue) = mpsc::unbounded_channel();
    drop(queue);
    let (closed, done) = (CancellationToken::new(), CancellationToken::new());
    let client = Arc::new(Client {
        jobs,
        keys: Arc::default(),
        _on_drop: closed.clone().drop_guard(),
        closed,
        done,
    });
    let download = client
        .get(URI, "out".to_owned(), &KEY, Funds::Own, None)
        .unwrap();
    let err = soon(download.wait()).await.unwrap_err();
    assert!(matches!(err, GetError::Other { .. }), "{err:?}");
}

/// A garbage collector releases a download nothing names any more.
#[tokio::test]
async fn a_released_download_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = || {
        let out = dir.path().join("out").display().to_string();
        Arc::clone(&client)
            .get(URI, out, &KEY, Funds::Own, None)
            .unwrap()
    };
    let (running, queued) = (get(), get());
    for download in [queued, running] {
        let state = Arc::clone(&download.handle.state);
        drop(download);
        assert_eq!(soon(state.ended()).await, Err(GetError::Cancelled));
    }
    client.shutdown().await;
}

/// Downloads run one after another. A queued one is cancelled at once, and a
/// running one as soon as it stops.
#[tokio::test]
async fn a_cancel_ends_a_queued_and_a_running_download() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = || {
        let out = dir.path().join("out").display().to_string();
        Arc::clone(&client)
            .get(URI, out, &KEY, Funds::Own, None)
            .unwrap()
    };
    let (running, queued) = (get(), get());
    let still = tokio::time::timeout(Duration::from_millis(100), running.wait()).await;
    assert!(still.is_err(), "it runs");
    queued.cancel();
    // One that had started would take its time to stop.
    let now = std::future::ready(());
    tokio::select! {
        biased;
        ended = queued.wait() => assert_eq!(ended, Err(GetError::Cancelled)),
        () = now => panic!("the other one runs beside it"),
    }
    let still = tokio::time::timeout(Duration::from_millis(100), running.wait()).await;
    assert!(still.is_err(), "it runs on");
    running.cancel();
    assert_eq!(soon(running.wait()).await, Err(GetError::Cancelled));
    client.shutdown().await;
}

/// Waits until `download` has left the queue.
async fn begins(download: &Download) {
    let state = &download.handle.state;
    soon(async {
        while !state.has_begun() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// `download` is still in the queue a while later.
async fn stays_queued(download: &Download) {
    tokio::time::sleep(Duration::from_millis(100)).await;
    let state = &download.handle.state;
    assert!(!state.has_begun() && !state.is_over());
}

const OTHER_KEY: [u8; 32] = [9; 32];

/// Two downloads at once on one key would sign competing payments.
#[tokio::test]
async fn downloads_of_one_key_queue_and_those_of_another_run_beside_them() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = |key: &[u8; 32], out: &str, funds| {
        let out = dir.path().join(out).display().to_string();
        Arc::clone(&client).get(URI, out, key, funds, None).unwrap()
    };
    let first = get(&KEY, "1", Funds::Own);
    // The same key, although someone else's pool pays.
    let second = get(&KEY, "2", capability(token(&KEY)));
    let third = get(&KEY, "3", Funds::Own);
    let other = get(&OTHER_KEY, "4", Funds::Own);
    begins(&first).await;
    begins(&other).await;
    stays_queued(&second).await;

    first.cancel();
    assert_eq!(soon(first.wait()).await, Err(GetError::Cancelled));
    begins(&second).await;
    stays_queued(&third).await;
    drop(second);
    begins(&third).await;
    client.shutdown().await;
}

/// An open reader holds its key, also between reads.
#[tokio::test]
async fn a_reader_queues_with_the_downloads_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let stream = || {
        Arc::clone(&client)
            .stream(URI, &KEY, Funds::Own, None, None)
            .unwrap()
    };
    let (reader, next) = (stream(), stream());
    let out = dir.path().join("out").display().to_string();
    let download = Arc::clone(&client)
        .get(URI, out, &KEY, Funds::Own, None)
        .unwrap();
    stays_queued(&download).await;
    // A reader in the queue ends at once, and so do the reads that wait on it.
    let (read, ()) = tokio::join!(soon(next.read(0, 1)), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        next.cancel();
    });
    assert_eq!(read, Err(GetError::Cancelled));
    stays_queued(&download).await;
    let (size, ()) = tokio::join!(soon(reader.size()), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        reader.cancel();
    });
    assert_eq!(size, Err(GetError::Cancelled));
    begins(&download).await;
    client.shutdown().await;
    assert_eq!(soon(stream().size()).await, Err(GetError::Cancelled));
}

/// Every read of a reader that could not start says why.
#[tokio::test]
async fn a_reader_that_cannot_start_fails_every_read() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let reader = Arc::clone(&client)
        .stream(URI, &KEY, Funds::Own, None, None)
        .unwrap();
    let err = soon(reader.size()).await.unwrap_err();
    assert!(matches!(err, GetError::Other { .. }), "{err:?}");
    assert_eq!(soon(reader.read(5, 10)).await, Err(err));
    assert_eq!(soon(reader.read(5, 0)).await, Ok(vec![]));
    client.shutdown().await;
}

#[tokio::test]
async fn a_whole_bundle_is_no_stream() {
    let dir = tempfile::tempdir().unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    let stream = |uri: &str| {
        Arc::clone(&client)
            .stream(uri, &KEY, Funds::Own, None, None)
            .map(drop)
    };
    let err = stream(&format!("{URI}/")).unwrap_err();
    assert!(
        matches!(&err, GetError::InvalidArgument { reason } if reason.contains("uri")),
        "{err:?}"
    );
    stream(&format!("{URI}/a/file")).unwrap();
    client.shutdown().await;
}

/// A client that was killed leaves what its readers fetched.
#[tokio::test]
async fn a_client_deletes_what_the_readers_of_a_killed_one_left() {
    let dir = tempfile::tempdir().unwrap();
    // The client creates its own directory.
    let client = soon(Client::open(config(&dir))).await.unwrap();
    soon(client.shutdown()).await;
    let left = dir.path().join("client").join("streams").join("0");
    std::fs::create_dir_all(&left).unwrap();
    std::fs::write(left.join("blobs.db"), "left").unwrap();
    let client = soon(Client::open(config(&dir))).await.unwrap();
    assert!(!left.parent().unwrap().exists());
    // Another client that cannot open the directory leaves it alone.
    std::fs::create_dir_all(&left).unwrap();
    soon(Client::open(config(&dir))).await.unwrap_err();
    assert!(left.exists());
    client.shutdown().await;
}

/// Two downloads into one place would share its files.
#[tokio::test]
async fn downloads_into_one_place_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = |key: &[u8; 32], out: &str| {
        let out = dir.path().join(out).display().to_string();
        Arc::clone(&client)
            .get(URI, out, key, Funds::Own, None)
            .unwrap()
    };
    let first = get(&KEY, "out");
    begins(&first).await;
    let second = get(&OTHER_KEY, "./out/");
    stays_queued(&second).await;
    drop(first);
    begins(&second).await;
    client.shutdown().await;
}

/// A swap cannot put two downloads on one key either.
#[tokio::test]
async fn a_swap_takes_only_a_key_nothing_else_pays_with() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = |key: &[u8; 32], out: &str| {
        let out = dir.path().join(out).display().to_string();
        Arc::clone(&client)
            .get(URI, out, key, capability(token(key)), None)
            .unwrap()
    };
    let (download, other) = (get(&KEY, "1"), get(&OTHER_KEY, "2"));
    begins(&download).await;
    begins(&other).await;
    let err = download.swap(&OTHER_KEY, &token(&OTHER_KEY)).unwrap_err();
    assert_eq!(err, GetError::KeyInUse);
    other.cancel();
    soon(other.wait()).await.unwrap_err();
    // It is free as soon as the other one has ended.
    download.swap(&OTHER_KEY, &token(&OTHER_KEY)).unwrap();
    let queued = get(&OTHER_KEY, "3");
    stays_queued(&queued).await;
    // Payments under the key before go on for a moment, so it is held too.
    let before = get(&KEY, "4");
    stays_queued(&before).await;
    download.swap(&KEY, &token(&KEY)).unwrap();
    drop(download);
    begins(&queued).await;
    begins(&before).await;
    client.shutdown().await;
}

#[tokio::test]
async fn a_shutdown_cancels_every_download() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = || {
        let out = dir.path().join("out").display().to_string();
        Arc::clone(&client)
            .get(URI, out, &KEY, Funds::Own, None)
            .unwrap()
    };
    let downloads = [get(), get()];
    soon(client.shutdown()).await;
    for download in downloads.into_iter().chain([get()]) {
        assert_eq!(soon(download.wait()).await, Err(GetError::Cancelled));
    }
}

#[tokio::test]
async fn only_a_download_with_a_capability_takes_another() {
    let dir = tempfile::tempdir().unwrap();
    let (config, _rpc) = config_stuck(&dir);
    let client = soon(Client::open(config)).await.unwrap();
    let get = |funds| {
        Arc::clone(&client)
            .get(URI, "out".to_owned(), &KEY, funds, None)
            .unwrap()
    };
    let new_key = [9; 32];
    let own = get(Funds::Own);
    assert!(own.swap(&KEY, &token(&KEY)).is_err());
    let delegated = get(capability(token(&KEY)));
    delegated.swap(&new_key, &token(&new_key)).unwrap();
    assert!(
        delegated.swap(&KEY, &token(&new_key)).is_err(),
        "another key's"
    );
    let Payer::Capability(slot) = &delegated.handle.state.payment.payer else {
        panic!("a capability pays")
    };
    let expected = PrivateKeySigner::from_slice(&new_key).unwrap().address();
    assert_eq!(slot.current().signer.address(), expected);

    // The node keeps the terms it has, and the download would ask again.
    let terms = |cap, expiry| token_for(&new_key, cap, expiry);
    for (cap, expiry) in [(CAP, EXPIRY), (CAP - 1, EXPIRY + 1), (CAP + 1, EXPIRY - 1)] {
        let err = delegated.swap(&new_key, &terms(cap, expiry)).unwrap_err();
        assert!(
            matches!(err, GetError::InvalidArgument { .. }),
            "{cap}, {expiry}: {err:?}"
        );
    }
    delegated.swap(&new_key, &terms(CAP + 1, EXPIRY)).unwrap();
    delegated
        .swap(&new_key, &terms(CAP + 1, EXPIRY + 1))
        .unwrap();

    client.shutdown().await;
    assert_eq!(soon(delegated.wait()).await, Err(GetError::Cancelled));
    let late = delegated.swap(&new_key, &terms(CAP + 9, EXPIRY + 9));
    assert!(late.is_err(), "nothing pays with it any more");
}

/// The state of a download that pays with [`KEY`].
fn state_of_key() -> State {
    let payment = Payment::new(&KEY, Funds::Own, &Arc::default()).unwrap();
    State::new(CancellationToken::new(), payment)
}

/// Every end of a download names a deposit it left in doubt: a client opened
/// anew could send another.
#[test]
fn a_download_that_ends_names_its_deposit_in_doubt() {
    let nothing_sent = state_of_key();
    nothing_sent
        .deposits
        .set(UnconfirmedEscrows::default())
        .unwrap();
    nothing_sent.end(Ok(()));
    assert_eq!(nothing_sent.ended().now_or_never(), Some(Ok(())));
    let other = GetError::Other {
        reason: "no file".to_owned(),
    };
    for result in [Ok(()), Err(GetError::Cancelled), Err(other)] {
        let sent = UnconfirmedEscrows::default();
        let tx = TxHash::repeat_byte(0xab);
        sent.hold_untracked_for_test(&escrowed_but_untracked(
            "topped up by 5 USDC",
            tx,
            "disk full",
        ));
        let state = state_of_key();
        state.deposits.set(sent).unwrap();
        state.end(result.clone());
        let Some(Err(GetError::DepositUnconfirmed { reason })) = state.ended().now_or_never()
        else {
            panic!("{result:?} hides the deposit");
        };
        assert!(reason.contains("topped up by 5 USDC"), "{reason}");
        let cause = result.err().map_or_default(|err| err.to_string());
        assert!(reason.contains(&cause), "{reason}");
    }
}

/// A download swapped to another key while it waits in the queue starts on
/// that key, and holds it.
#[tokio::test]
async fn a_swap_before_the_start_takes_the_key() {
    let keys = Arc::default();
    let pay = |key: &[u8; 32]| Arc::new(Payment::new(key, capability(token(key)), &keys).unwrap());
    let (payment, other) = (pay(&KEY), pay(&OTHER_KEY));
    payment.swap(&OTHER_KEY, &token(&OTHER_KEY)).unwrap();
    soon(payment.hold()).await;
    let mut waits = Box::pin(other.hold());
    assert!((&mut waits).now_or_never().is_none());
    payment.release();
    soon(waits).await;
}

#[test]
fn a_download_reports_its_bytes() {
    let state = state_of_key();
    let progress = |received, total| Progress { received, total };
    assert_eq!(state.progress(), progress(0, None));
    state.plan(Some(100));
    state.delivered("a", 10);
    state.delivered("b", 5);
    state.delivered("a", 20);
    assert_eq!(state.progress(), progress(25, Some(100)));
    state.delivered("b", 500);
    assert_eq!(state.progress(), progress(100, Some(100)), "never past it");
    // Files that were in place report nothing.
    let state = state_of_key();
    state.plan(Some(100));
    state.end(Ok(()));
    assert_eq!(state.progress(), progress(100, Some(100)));
}

#[test]
fn an_application_can_tell_the_errors_apart() {
    use decdn_client::buyer_pool::{OpenUnconfirmed, TopUpUnconfirmed, WalletShortfall};
    use decdn_client::fault::LaneBuildFault;
    use decdn_client::{CapabilityCause, FundingNeeded, GaveUp, NoAffordableSource};
    let pool = B256::ZERO;
    let of = |needed: FundingNeeded| GetError::of(&anyhow::anyhow!("refused").context(needed));
    let err = of(FundingNeeded::NewCapability {
        pool,
        cause: CapabilityCause::CapSpent,
    });
    assert!(matches!(err, GetError::NewCapability { .. }), "{err:?}");
    let err = of(FundingNeeded::PublisherPool { pool });
    assert!(matches!(err, GetError::PublisherPool { .. }), "{err:?}");
    // What fails as a download builds a payment lane is inside another error.
    let of = |err: fn() -> anyhow::Error| {
        let in_lane = anyhow::Error::new(LaneBuildFault(err()));
        [err(), err().context("the pull stopped"), in_lane].map(|err| GetError::of(&err))
    };
    for err in of(|| {
        NoAffordableSource {
            deposit: U256::ZERO,
        }
        .into()
    })
    .into_iter()
    .chain(of(|| WalletShortfall.into()))
    {
        assert!(matches!(err, GetError::OwnFunds { .. }), "{err:?}");
    }
    for err in of(|| OpenUnconfirmed { tx: None, nonce: 1 }.into())
        .into_iter()
        .chain(of(|| TopUpUnconfirmed { tx: None, nonce: 1 }.into()))
    {
        assert!(
            matches!(err, GetError::DepositUnconfirmed { .. }),
            "{err:?}"
        );
    }
    let idle = Duration::from_mins(10);
    let err = GetError::of(&anyhow::Error::new(GaveUp { idle }).context("the pull stopped"));
    assert!(matches!(err, GetError::NoProgress { .. }), "{err:?}");
    let price = decdn_client::PriceAboveLimit {
        lowest_quote: 21,
        limit: 20,
    };
    let err = GetError::of(
        &anyhow::anyhow!("no source")
            .context(price)
            .context("origins"),
    );
    let GetError::PriceLimit {
        reason,
        lowest_quote: 21,
        limit: 20,
    } = &err
    else {
        panic!("{err:?}");
    };
    assert!(reason.contains("21 micro-USDC per MB"), "{reason}");
    let err = GetError::of(&anyhow::anyhow!("http://user:secret@rpc.example failed"));
    assert!(matches!(err, GetError::Other { .. }), "{err:?}");
    assert!(!err.to_string().contains("secret"), "{err}");
}

/// A pull that ended, but left files out, did not succeed.
#[test]
fn a_download_succeeds_with_every_file() {
    assert_eq!(ended(BundleEnd::Complete, vec![]), Ok(()));
    let files = vec![FileFailure {
        path: "a".to_owned(),
        reason: "no".to_owned(),
    }];
    let failed = Err(GetError::Files {
        files: files.clone(),
    });
    assert_eq!(ended(BundleEnd::Complete, files), failed);
    let cancelled = ended(BundleEnd::Interrupted, vec![]);
    assert_eq!(cancelled, Err(GetError::Cancelled));
}

/// A bundle of one file `a` with the content `content`.
fn bundle_of(content: &[u8]) -> BundleManifest {
    let hash = *blake3::hash(content).as_bytes();
    BundleManifest::new([1; 32], vec![ManifestEntry::new("a", hash, None)])
}

/// A file from elsewhere is not replaced. One that a killed download landed
/// and did not record is the download's own.
#[test]
fn a_file_from_elsewhere_is_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let out: &Path = dir.path();
    refuse_foreign(&bundle_of(b"new"), out).unwrap();
    std::fs::write(out.join("a"), "mine").unwrap();
    let err = refuse_foreign(&bundle_of(b"new"), out).unwrap_err();
    assert!(
        err.to_string().contains(out.join("a").to_str().unwrap()),
        "{err}"
    );
    refuse_foreign(&bundle_of(b"mine"), out).unwrap();
}

/// Counts its calls, notes what it heard, and runs `on_call` in each.
struct Counter<F> {
    calls: AtomicU64,
    heard: std::sync::Mutex<Vec<String>>,
    on_call: F,
}

impl<F> Counter<F> {
    fn new(on_call: F) -> Self {
        Self {
            calls: AtomicU64::new(0),
            heard: std::sync::Mutex::default(),
            on_call,
        }
    }

    fn hear(&self, what: String) {
        self.heard.lock().unwrap().push(what);
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    /// What it heard, once it has heard `calls` things.
    async fn heard(&self, calls: u64) -> Vec<String> {
        let wait = async {
            while self.calls.load(Ordering::SeqCst) < calls {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(SOON, wait).await.unwrap();
        self.heard.lock().unwrap().clone()
    }
}

impl<F: Fn() -> Result<(), ListenerError> + Send + Sync> FundingListener for Counter<F> {
    fn running_low(&self, _event: RunningLow) -> Result<(), ListenerError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        (self.on_call)()
    }

    fn pool_replaced(&self, event: PoolReplaced) -> Result<(), ListenerError> {
        self.hear(format!("replaced {} by {}", event.closed, event.opened));
        (self.on_call)()
    }

    fn warning(&self, message: String) -> Result<(), ListenerError> {
        self.hear(format!("warning {message}"));
        (self.on_call)()
    }
}

/// A job that reads `URI`, paid with the key's own funds, and tells `listener`.
fn job(listener: Option<Arc<dyn FundingListener>>) -> Job {
    Job {
        uri: URI.parse().unwrap(),
        work: Work::Stream {
            reads: None,
            read_ahead: None,
        },
        listener,
        state: Arc::new(state_of_key()),
    }
}

/// The observer of [`job`].
fn observer(listener: Option<Arc<dyn FundingListener>>) -> Observer {
    Observer::of(&job(listener))
}

fn replacement(closed: u8, opened: u8) -> decdn_client::PoolReplaced {
    decdn_client::PoolReplaced {
        closed: B256::repeat_byte(closed),
        opened: B256::repeat_byte(opened),
    }
}

/// What [`Counter`] notes of `replacement(closed, opened)`.
fn heard_replaced(closed: u8, opened: u8) -> String {
    let id = |byte: u8| format!("0x{}", format!("{byte:02x}").repeat(32));
    format!("replaced {} by {}", id(closed), id(opened))
}

/// The observer a download builds tells the download's own listener.
#[test]
fn a_job_observer_tells_the_jobs_listener() {
    let listener: Arc<dyn FundingListener> = Arc::new(Counter::new(|| Ok(())));
    let job = job(Some(Arc::clone(&listener)));
    let observer = Observer::of(&job);
    assert!(Arc::ptr_eq(&observer.state, &job.state));
    assert!(Arc::ptr_eq(observer.listener.as_ref().unwrap(), &listener));
}

/// The application hears of each replaced pool as the download ends, in order
/// and with both ids, then of each warning, before the download ends.
#[tokio::test]
async fn the_end_of_a_download_tells_each_replacement_then_each_warning() {
    let listener = Arc::new(Counter::new(|| Ok(())));
    tell_end(
        Some(listener.clone()),
        vec![replacement(0xc1, 0x0e), replacement(0x0e, 0x0f)],
        vec!["the key holds too little USDC".to_owned()],
        END_WAIT,
    )
    .await;
    assert_eq!(
        *listener.heard.lock().unwrap(),
        [
            heard_replaced(0xc1, 0x0e),
            heard_replaced(0x0e, 0x0f),
            "warning the key holds too little USDC".to_owned(),
        ]
    );
    let unheard = vec!["unheard".to_owned()];
    tell_end(None, vec![replacement(1, 2)], unheard, END_WAIT).await;
}

/// A listener that fails or panics hears of every replacement all the same.
#[tokio::test]
async fn a_listener_that_fails_or_panics_hears_every_replacement() {
    for panics in [false, true] {
        let listener = Arc::new(Counter::new(move || {
            assert!(!panics, "the application's bug");
            Err(ListenerError::Failed {
                reason: "no backend".to_owned(),
            })
        }));
        tell_end(
            Some(listener.clone()),
            vec![replacement(1, 2), replacement(2, 3)],
            vec!["one".to_owned()],
            END_WAIT,
        )
        .await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 3);
    }
}

/// A fault that does not end the download reaches the listener at once. A
/// replacement waits for the download's end, which tells it from the puller's
/// full list.
#[tokio::test]
async fn the_observer_tells_a_fault_and_leaves_a_replacement_to_the_end() {
    let listener = Arc::new(Counter::new(|| Ok(())));
    let observer = observer(Some(listener.clone()));
    observer.pool_replaced(&replacement(0xc1, 0x0e));
    observer.warning("the manifest cache cannot be written");
    assert_eq!(
        listener.heard(1).await,
        ["warning the manifest cache cannot be written"]
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(listener.calls.load(Ordering::SeqCst), 1, "only the fault");
}

/// A listener that blocks holds the download up nowhere: the observer returns
/// while the listener still waits.
#[tokio::test]
async fn a_listener_that_blocks_holds_nothing_up() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    let listener = Arc::new(Counter::new(move || {
        let _ = released.lock().unwrap().recv();
        Ok(())
    }));
    let observer = observer(Some(listener.clone()));
    observer.warning("one");
    observer.warning("two");
    // Both calls started, and neither returned.
    assert_eq!(listener.heard(2).await.len(), 2);
    observer.run_started(Some(5));
    assert_eq!(observer.state.progress().total, Some(5));
    drop(release);
}

/// A listener that fails or panics on a fault holds the download up nowhere,
/// and hears the next.
#[tokio::test]
async fn a_listener_that_fails_or_panics_on_a_fault_hears_the_next() {
    for panics in [false, true] {
        let listener = Arc::new(Counter::new(move || {
            assert!(!panics, "the application's bug");
            Err(ListenerError::Failed {
                reason: "no backend".to_owned(),
            })
        }));
        let observer = observer(Some(listener.clone()));
        observer.warning("one");
        observer.warning("two");
        assert_eq!(listener.heard(2).await.len(), 2);
    }
}

/// A listener that blocks at the end of a download holds it up for `wait` at
/// most. The calls go on after it, in order.
#[tokio::test]
async fn a_listener_that_blocks_at_the_end_holds_it_up_for_a_while() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    let listener = Arc::new(Counter::new(move || {
        let _ = released.lock().unwrap().recv();
        Ok(())
    }));
    let wait = Duration::from_millis(200);
    let told = tell_end(
        Some(listener.clone()),
        vec![replacement(1, 2), replacement(2, 3)],
        vec!["one".to_owned()],
        wait,
    );
    // Well short of `END_WAIT`, so a wait of that long fails here.
    tokio::time::timeout(END_WAIT / 2, told).await.unwrap();
    listener.heard(1).await;
    assert_eq!(listener.calls.load(Ordering::SeqCst), 1, "the first blocks");
    drop(release);
    assert_eq!(
        listener.heard(3).await,
        [
            heard_replaced(1, 2),
            heard_replaced(2, 3),
            "warning one".to_owned()
        ]
    );
}

/// The end of a download tells the warnings of its bundle's report, which
/// hold the funding shortfall, or else the shortfall, once for each pool.
#[test]
fn the_end_of_a_download_tells_each_warning_once() {
    let short = "pool A: the key holds too little USDC\npool B: so does this";
    assert_eq!(
        end_warnings(None, Some(short)),
        [
            "pool A: the key holds too little USDC",
            "pool B: so does this"
        ]
    );
    assert!(end_warnings(None, None).is_empty());
    let report = vec!["a size differs".to_owned(), "pool A: short".to_owned()];
    assert_eq!(
        end_warnings(Some(report.clone()), Some("pool A: short")),
        report
    );
    assert!(end_warnings(Some(Vec::new()), None).is_empty());
}

/// Without a listener the observer only logs.
#[tokio::test]
async fn an_observer_without_a_listener_only_logs() {
    let observer = observer(None);
    observer.pool_replaced(&replacement(1, 2));
    observer.warning("three");
    observer.run_started(Some(5));
    assert_eq!(observer.state.progress().total, Some(5));
}

/// Outside a runtime the observer logs that it could not call the listener.
#[test]
fn an_observer_outside_a_runtime_does_not_panic() {
    let listener = Arc::new(Counter::new(|| Ok(())));
    let observer = observer(Some(listener.clone()));
    observer.warning("four");
    assert_eq!(listener.calls.load(Ordering::SeqCst), 0);
}

fn low(headroom: u64) -> FundingEvent {
    FundingEvent::RunningLow {
        headroom: U256::from(headroom),
        projected_need: U256::from(1_000),
        expires_at: 5,
    }
}

/// A download reports its headroom again and again as it shrinks. The
/// application hears of each capability once, also when its call takes a while
/// and fails.
#[tokio::test(start_paused = true)]
async fn a_capability_that_runs_low_is_reported_once() {
    let (events, signal) = watch::channel(None);
    let generation = Arc::new(AtomicU64::new(0));
    let listener = Arc::new(Counter::new(|| {
        Err(ListenerError::Failed {
            reason: "no backend".to_owned(),
        })
    }));
    let told = {
        let generation = Arc::clone(&generation);
        tell_running_low(
            signal,
            move || generation.load(Ordering::SeqCst),
            listener.clone(),
        )
    };
    let download = async {
        let shrink = async || {
            for headroom in (0..20).rev() {
                events.send_replace(Some(low(headroom)));
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        };
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 0, "nothing is low");
        shrink().await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 1);
        // A new capability, which the download judges a moment later.
        generation.store(1, Ordering::SeqCst);
        events.send_replace(Some(low(77)));
        tokio::time::sleep(Duration::from_millis(300)).await;
        events.send_replace(None);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 1, "it covers");
        shrink().await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 2, "it ran low too");
    };
    tokio::select! {
        () = download => {}
        never = told => match never {},
    }
}

/// The signal a swap leaves behind is of the capability before it.
#[tokio::test(start_paused = true)]
async fn a_swap_inside_the_call_is_not_reported_as_low() {
    let (events, signal) = watch::channel(Some(low(5)));
    let events = Arc::new(events);
    let generation = Arc::new(AtomicU64::new(0));
    let listener = {
        let (events, generation) = (Arc::clone(&events), Arc::clone(&generation));
        Arc::new(Counter::new(move || {
            if generation.load(Ordering::SeqCst) == 0 {
                // The download goes on under the old one during the call.
                events.send_replace(Some(low(4)));
                generation.store(1, Ordering::SeqCst);
            }
            Ok(())
        }))
    };
    let told = tell_running_low(
        signal,
        move || generation.load(Ordering::SeqCst),
        listener.clone(),
    );
    let download = async {
        // The download sees the swap half a second after the call.
        while listener.calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        events.send_replace(None);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(listener.calls.load(Ordering::SeqCst), 1);
        // The new one runs low in its turn.
        events.send_replace(Some(low(3)));
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    tokio::select! {
        () = download => {}
        never = told => match never {},
    }
    assert_eq!(listener.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn a_token_parses_to_the_capability_it_holds() {
    let signed = Capability {
        signer: Address::repeat_byte(1),
        spending_cap: CAP,
        pool_id: B256::repeat_byte(0x11),
        expiry: EXPIRY,
    }
    .sign(
        &PrivateKeySigner::random(),
        &operator_registry_domain(1, Address::ZERO),
    )
    .unwrap();
    let token = CapabilityGrant::from_signed_capability(&signed).to_token();
    assert_eq!(parse_capability(&token).unwrap(), signed);
}
