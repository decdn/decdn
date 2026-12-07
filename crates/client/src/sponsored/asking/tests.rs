use std::cell::Cell;

use alloy::primitives::B256;

use super::*;
use crate::CapabilityCause;

/// Credentials numbered in the order they were handed out, and how many the
/// application was asked for.
#[derive(Default)]
struct Scripted {
    asks: u32,
    /// Fail the ask with this number.
    fail_ask: Option<u32>,
}

impl Credentials for Scripted {
    type Credential = u32;

    async fn stored(&self) -> Option<u32> {
        Some(0)
    }

    async fn renew(&mut self) -> Result<u32, SponsoredError> {
        self.asks += 1;
        if self.fail_ask == Some(self.asks) {
            return Err(SponsoredError::Token("no".to_owned()));
        }
        Ok(self.asks)
    }
}

const fn spent() -> SponsoredError {
    SponsoredError::Funding(FundingNeeded::NewCapability {
        pool: B256::ZERO,
        cause: CapabilityCause::CapSpent,
    })
}

const fn unfunded() -> SponsoredError {
    SponsoredError::Funding(FundingNeeded::PublisherPool { pool: B256::ZERO })
}

/// Run a script of attempts, one `(verified, end)` per attempt: the result,
/// the credentials the attempts ran under, and the asks.
async fn run(
    script: Vec<(u64, Result<&'static str, SponsoredError>)>,
    mut credentials: Scripted,
) -> (Result<&'static str, SponsoredError>, Vec<u32>, u32) {
    let mut script = script.into_iter();
    let mut ran = Vec::new();
    let result = run_attempts(&mut credentials, async |credential| {
        ran.push(credential);
        let (verified, end) = script.next().expect("no attempt past the script");
        Attempted { verified, end }
    })
    .await;
    assert_eq!(script.next(), None, "every scripted attempt runs");
    (result, ran, credentials.asks)
}

#[tokio::test]
async fn a_pull_the_stored_credential_pays_for_asks_for_none() {
    let (result, ran, asks) = run(vec![(8, Ok("done"))], Scripted::default()).await;
    assert_eq!((result, ran, asks), (Ok("done"), vec![0], 0));
}

/// The first spent capability asks, even before any byte arrived: a stored
/// capability may be spent as the pull starts.
#[tokio::test]
async fn the_first_spent_capability_asks_with_no_byte_verified() {
    let (result, ran, asks) = run(
        vec![(0, Err(spent())), (8, Ok("done"))],
        Scripted::default(),
    )
    .await;
    assert_eq!((result, ran, asks), (Ok("done"), vec![0, 1], 1));
}

/// Nodes that refuse every capability cost one ask, not an endless run of
/// them. The bytes the first attempt verified came before that ask, so they
/// earn no second one.
#[tokio::test]
async fn a_second_spent_capability_with_no_new_byte_ends_the_pull() {
    let (result, ran, asks) = run(
        vec![(8, Err(spent())), (0, Err(spent()))],
        Scripted::default(),
    )
    .await;
    assert_eq!((result, ran, asks), (Err(spent()), vec![0, 1], 1));
}

#[tokio::test]
async fn each_capability_that_verified_bytes_earns_the_next() {
    let (result, ran, asks) = run(
        vec![
            (8, Err(spent())),
            (8, Err(spent())),
            (8, Err(spent())),
            (8, Ok("done")),
        ],
        Scripted::default(),
    )
    .await;
    assert_eq!((result, ran, asks), (Ok("done"), vec![0, 1, 2, 3], 3));
}

/// Only the pool's owner can fund its pool, so no capability helps.
#[tokio::test]
async fn an_unfunded_publisher_pool_never_asks() {
    let (result, ran, asks) = run(vec![(8, Err(unfunded()))], Scripted::default()).await;
    assert_eq!((result, ran, asks), (Err(unfunded()), vec![0], 0));
}

#[tokio::test]
async fn any_other_end_never_asks() {
    let (result, _, asks) = run(
        vec![(8, Err(SponsoredError::Cancelled))],
        Scripted::default(),
    )
    .await;
    assert_eq!((result, asks), (Err(SponsoredError::Cancelled), 0));
}

#[tokio::test]
async fn a_refused_ask_ends_the_pull() {
    let attempts = Cell::new(0);
    let mut credentials = Scripted {
        fail_ask: Some(1),
        ..Scripted::default()
    };
    let result: Result<(), _> = run_attempts(&mut credentials, async |_| {
        attempts.set(attempts.get() + 1);
        Attempted {
            verified: 8,
            end: Err(spent()),
        }
    })
    .await;
    assert_eq!(result, Err(SponsoredError::Token("no".to_owned())));
    assert_eq!(attempts.get(), 1);
}
