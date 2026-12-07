use std::sync::atomic::{AtomicUsize, Ordering};

use alloy::primitives::Address;
use decdn_incentive::Deployment;
use decdn_incentive::test_rpc::GasStub;

use super::pull::{blob_manifest, check, conclude, select, staging_target};
use super::*;
use crate::bundle::{BundleEnd, BundleManifest, BundleOutcome, BundleReport, ManifestEntry};
use crate::uri::UriTarget;

const HASH: [u8; 32] = [0x11; 32];
const FILE: [u8; 32] = [0x22; 32];

/// An application that never answers, or fails at once.
#[derive(Default)]
struct App {
    asked: AtomicUsize,
    fails: bool,
}

#[async_trait::async_trait]
impl TokenSource for App {
    async fn token(&self, _: Address) -> Result<String, BoxError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if self.fails {
            return Err("no captcha, no token".into());
        }
        std::future::pending().await
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    app: Arc<App>,
    /// Serves chain 1, and no contract read.
    rpc: GasStub,
}

impl Fixture {
    async fn new(app: App) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            app: Arc::new(app),
            rpc: GasStub::spawn(21_000).await.unwrap(),
        }
    }

    async fn open(&self) -> Result<SponsoredClient, SponsoredError> {
        self.open_on(1).await
    }

    /// A client configured for payment chain `chain_id`.
    async fn open_on(&self, chain_id: u64) -> Result<SponsoredClient, SponsoredError> {
        let rpc_url = self.rpc.url().to_owned();
        let config = SponsoredConfig::new(
            GovernanceChain {
                rpc_url: rpc_url.clone(),
                chain_id: 1,
                operator_registry: Address::repeat_byte(1),
            },
            PaymentPoolChain {
                rpc_url,
                deployment: Deployment {
                    chain_id,
                    payment_pool: Address::repeat_byte(2),
                },
            },
            self.dir.path().join("client"),
        );
        SponsoredClient::open(config, Arc::clone(&self.app) as Arc<dyn TokenSource>).await
    }

    fn request(&self) -> PullRequest {
        PullRequest::new(
            DecdnUri::new(HASH, UriTarget::Blob, None),
            self.dir.path().join("out"),
        )
    }

    fn asked(&self) -> usize {
        self.app.asked.load(Ordering::SeqCst)
    }
}

async fn soon<T>(fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), fut)
        .await
        .expect("it resolves soon")
}

async fn until(pull: &SponsoredPull, phase: Phase) {
    soon(async {
        while pull.progress().phase != phase {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[test]
fn a_client_and_its_pulls_can_be_shared_between_threads() {
    fn shared<T: Send + Sync>() {}
    shared::<SponsoredClient>();
    shared::<SponsoredPull>();
}

/// The payment records take one writer.
#[tokio::test]
async fn a_data_dir_takes_one_client_at_a_time() {
    let fx = Fixture::new(App::default()).await;
    let first = fx.open().await.unwrap();
    assert_eq!(fx.open().await.unwrap_err(), SponsoredError::Busy);
    soon(first.close()).await;
    fx.open().await.unwrap();
}

#[tokio::test]
async fn a_pull_waits_for_the_token_and_a_cancel_ends_the_wait() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open().await.unwrap();
    let pull = client.pull(fx.request());
    until(&pull, Phase::AwaitingToken).await;
    pull.cancel();
    assert_eq!(soon(pull.wait()).await, Err(SponsoredError::Cancelled));
    let _next = client.pull(fx.request());
    // The phase starts a little before the ask.
    soon(async {
        while fx.asked() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_dropped_handle_cancels_its_pull() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open().await.unwrap();
    let pull = client.pull(fx.request());
    let next = client.pull(fx.request());
    until(&pull, Phase::AwaitingToken).await;
    assert_eq!(next.progress().phase, Phase::Queued);
    drop(pull);
    until(&next, Phase::AwaitingToken).await;
}

#[tokio::test]
async fn closing_a_client_ends_its_pulls() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open().await.unwrap();
    let running = client.pull(fx.request());
    let queued = client.pull(fx.request());
    until(&running, Phase::AwaitingToken).await;
    soon(client.close()).await;
    let late = client.pull(fx.request());
    for pull in [running, queued, late] {
        assert_eq!(soon(pull.wait()).await, Err(SponsoredError::Cancelled));
    }
}

#[tokio::test]
async fn a_dropped_client_ends_its_pulls() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open().await.unwrap();
    let pull = client.pull(fx.request());
    until(&pull, Phase::AwaitingToken).await;
    drop(client);
    assert_eq!(soon(pull.wait()).await, Err(SponsoredError::Cancelled));
}

#[tokio::test]
async fn a_failed_token_source_ends_the_pull_and_not_the_client() {
    let fx = Fixture::new(App {
        fails: true,
        ..App::default()
    })
    .await;
    let client = fx.open().await.unwrap();
    for _ in 0..2 {
        let result = soon(client.pull(fx.request()).wait()).await;
        let refused = SponsoredError::Token("no captcha, no token".to_owned());
        assert_eq!(result, Err(refused));
    }
}

#[tokio::test]
async fn a_pull_that_cannot_run_asks_for_no_token() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open().await.unwrap();
    let request = PullRequest {
        file_name: Some("../up".to_owned()),
        ..fx.request()
    };
    let result = soon(client.pull(request).wait()).await;
    assert!(
        matches!(result, Err(SponsoredError::Other(_))),
        "{result:?}"
    );
    assert_eq!(fx.asked(), 0);
}

/// Against the wrong chain every capability reads as refused, so a pull that
/// asked would waste one at each try.
#[tokio::test]
async fn a_pull_on_the_wrong_chain_asks_for_no_token() {
    let fx = Fixture::new(App::default()).await;
    let client = fx.open_on(2).await.unwrap();
    let err = soon(client.pull(fx.request()).wait()).await.unwrap_err();
    assert!(err.to_string().contains("serves chain 1"), "{err}");
    assert_eq!(fx.asked(), 0);
}

fn request(target: UriTarget, file_name: Option<&str>) -> PullRequest {
    PullRequest {
        file_name: file_name.map(str::to_owned),
        ..PullRequest::new(DecdnUri::new(HASH, target, None), "out")
    }
}

#[test]
fn a_file_name_is_one_name_and_a_whole_bundle_takes_none() {
    let blob = |name| check(&request(UriTarget::Blob, name));
    assert_eq!(blob(None), Ok(()));
    assert_eq!(blob(Some("model.bin")), Ok(()));
    for bad in ["", "..", "a/b", "a\\b", "/etc", "nul"] {
        blob(Some(bad)).expect_err(bad);
    }
    check(&request(UriTarget::Bundle, Some("a"))).expect_err("a whole bundle takes no name");
    assert_eq!(check(&request(UriTarget::Bundle, None)), Ok(()));
}

#[test]
fn a_blob_lands_at_its_hash_or_its_file_name() {
    let path = |name| {
        let manifest = blob_manifest(&request(UriTarget::Blob, name));
        let [entry] = manifest.entries.as_slice() else {
            panic!("one entry, not {:?}", manifest.entries)
        };
        assert_eq!((entry.hash, entry.size), (HASH, None));
        entry.path.clone()
    };
    assert_eq!(path(None), "11".repeat(32));
    assert_eq!(path(Some("model.bin")), "model.bin");
}

fn bundle() -> BundleManifest {
    BundleManifest::new(
        HASH,
        vec![
            ManifestEntry::new("a/one.bin", FILE, Some(1)),
            ManifestEntry::new("two.bin", FILE, Some(1)),
        ],
    )
}

/// Where each selected file lands, and its path in the bundle.
fn landing(target: UriTarget, file_name: Option<&str>) -> Vec<(String, String)> {
    let selected = select(bundle(), &request(target, file_name)).unwrap();
    assert_eq!(selected.hash(), HASH);
    let entries = selected.entries.iter();
    entries
        .map(|entry| (entry.path.clone(), entry.manifest_path().to_owned()))
        .collect()
}

#[test]
fn a_whole_bundle_lands_every_file() {
    let own = |path: &str| (path.to_owned(), path.to_owned());
    assert_eq!(
        landing(UriTarget::Bundle, None),
        [own("a/one.bin"), own("two.bin")]
    );
}

#[test]
fn one_file_of_a_bundle_lands_alone() {
    let one = || UriTarget::BundleEntry("a/one.bin".to_owned());
    let lands = |at: &str| [(at.to_owned(), "a/one.bin".to_owned())];
    assert_eq!(landing(one(), None), lands("a/one.bin"));
    assert_eq!(landing(one(), Some("1.bin")), lands("1.bin"));
}

#[test]
fn a_file_the_bundle_lacks_is_an_error() {
    let missing = UriTarget::BundleEntry("three.bin".to_owned());
    let err = select(bundle(), &request(missing, None)).unwrap_err();
    assert!(err.to_string().contains("three.bin"), "{err}");
}

/// A pull that lands deletes its staging directory, so one shared with
/// another URI would take that URI's bytes with it.
#[test]
fn each_uri_stages_apart_and_a_repeat_stages_where_it_did() {
    let target = |text: &str| staging_target(&format!("decdn:{text}").parse().unwrap());
    let hash = "11".repeat(32);
    let uris = ["", "/", "/a", "/b", "/a/b"].map(|path| target(&format!("{hash}{path}")));
    let distinct: std::collections::HashSet<_> = uris.iter().collect();
    assert_eq!(distinct.len(), uris.len(), "{uris:?}");
    // The namespace says who serves the bytes, and not which they are.
    assert_eq!(Some(&target(&format!("{hash}/a?ns=7"))), uris.get(2));
}

fn outcome(end: BundleEnd, report: BundleReport) -> BundleOutcome {
    BundleOutcome {
        report,
        end,
        replaced: Vec::new(),
    }
}

fn funding() -> FundingNeeded {
    FundingNeeded::NewCapability {
        pool: alloy::primitives::B256::ZERO,
        cause: crate::CapabilityCause::CapSpent,
    }
}

/// A bundle whose files did not all land still ends `Complete`.
#[test]
fn a_pull_with_a_failed_file_fails() {
    let failure = EntryFailure {
        path: "a.bin".to_owned(),
        error: "gone".to_owned(),
    };
    let report = BundleReport {
        fetched: 1,
        failed: 1,
        failures: vec![failure.clone()],
        ..BundleReport::default()
    };
    let end = conclude(
        outcome(BundleEnd::Complete, report),
        &mut Summary::default(),
    );
    assert_eq!(end, Err(SponsoredError::Entries(vec![failure])));
}

/// A lone blob fails as one file, so a count alone would say nothing.
#[test]
fn failed_files_say_why() {
    let failed = |n: usize| {
        let failure = |i| EntryFailure {
            path: format!("{i}.bin"),
            error: "gone".to_owned(),
        };
        SponsoredError::Entries((0..n).map(failure).collect()).to_string()
    };
    assert_eq!(failed(1), "0.bin: gone");
    assert_eq!(failed(3), "0.bin: gone (and 2 more files failed)");
}

#[test]
fn a_summary_counts_every_file_and_every_attempts_bytes() {
    let mut summary = Summary::default();
    let first = BundleReport {
        fetched: 1,
        downloaded: 10,
        resumed_bytes: 1,
        ..BundleReport::default()
    };
    let needed = funding();
    let spent = BundleEnd::FundingNeeded {
        needed,
        error: needed.into(),
    };
    assert_eq!(
        conclude(outcome(spent, first), &mut summary),
        Err(SponsoredError::Funding(needed))
    );
    let last = BundleReport {
        fetched: 1,
        linked: 2,
        skipped: 3,
        reused: 4,
        downloaded: 20,
        resumed_bytes: 2,
        ..BundleReport::default()
    };
    assert_eq!(
        conclude(outcome(BundleEnd::Complete, last), &mut summary),
        Ok(Summary {
            files: 10,
            downloaded_bytes: 30,
            resumed_bytes: 3,
        })
    );
}

#[test]
fn a_pull_that_stops_says_why() {
    let end = |end| {
        conclude(
            outcome(end, BundleReport::default()),
            &mut Summary::default(),
        )
    };
    assert_eq!(end(BundleEnd::Interrupted), Err(SponsoredError::Cancelled));
    let disk = BundleEnd::Stopped(anyhow::anyhow!("no space left"));
    let err = end(disk).unwrap_err();
    assert_eq!(err, SponsoredError::Other("no space left".to_owned()));
}

/// An RPC URL can carry an API key.
#[test]
fn an_error_never_tells_an_rpcs_url() {
    let err = anyhow::anyhow!("connect to https://rpc.example/v2/SECRET").context("read a pool");
    let told = failed(err).to_string();
    assert!(told.contains("read a pool"), "{told}");
    assert!(!told.contains("SECRET"), "{told}");
}

/// The manifest fetch reports it under context, and the pull asks for a new
/// capability only if it is still seen.
#[test]
fn funding_is_seen_through_the_context_around_it() {
    let err = anyhow::Error::new(funding()).context("fetch the manifest");
    assert_eq!(failed(err), SponsoredError::Funding(funding()));
}
