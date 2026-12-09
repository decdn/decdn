use decdn_client::buyer_pool::{OpenUnconfirmed, TopUpUnconfirmed};
use tokio::time::Instant;

use super::*;

const A: Address = Address::repeat_byte(0xa);
const B: Address = Address::repeat_byte(0xb);

fn open(nonce: u64) -> EscrowUnconfirmed {
    OpenUnconfirmed { tx: None, nonce }.into()
}

/// [`A`]'s deposit with nonce 5, unconfirmed.
fn held() -> Deposits {
    let deposits = Deposits::default();
    deposits.hold(A, vec![open(5)]);
    deposits
}

/// Settle `deposits` for [`A`] on a chain whose counts are `at` the seconds
/// since the start. Returns the result and how long it took.
async fn settle(
    deposits: &Deposits,
    at: impl Fn(u64) -> anyhow::Result<Counts>,
) -> (Result<(), GetError>, Duration) {
    let started = Instant::now();
    let counts = async || at(started.elapsed().as_secs());
    let result = deposits.settle(A, counts).await;
    (result, started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_key_waits_until_its_deposit_mines() {
    let deposits = held();
    let mines_after_10s = |secs| {
        Ok(Counts {
            mined: if secs < 10 { 5 } else { 6 },
            sent: 6,
        })
    };
    let (result, took) = settle(&deposits, mines_after_10s).await;
    assert_eq!(result, Ok(()));
    assert!((10..15).contains(&took.as_secs()), "{took:?}");

    let (result, _) = settle(&deposits, |_| panic!("it is settled")).await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(start_paused = true)]
async fn another_keys_deposit_is_nothing_to_wait_for() {
    let deposits = Deposits::default();
    deposits.hold(B, vec![open(5)]);
    let (result, _) = settle(&deposits, |_| panic!("the key has sent nothing")).await;
    assert_eq!(result, Ok(()));
}

/// A second deposit beside one that may still mine is one too many.
#[tokio::test(start_paused = true)]
async fn a_deposit_that_may_still_mine_stays_held() {
    let deposits = held();
    for _ in 0..2 {
        let (result, took) = settle(&deposits, |_| Ok(Counts { mined: 5, sent: 6 })).await;
        assert!(
            matches!(result, Err(GetError::DepositUnconfirmed { .. })),
            "{result:?}"
        );
        assert!(took >= SETTLE, "{took:?}");
    }
}

/// A send that failed on its way to the chain leaves nothing to mine. The next
/// deposit takes its nonce, so at most one of the two ever mines.
#[tokio::test(start_paused = true)]
async fn a_deposit_that_never_reached_the_chain_is_let_go() {
    let (result, took) = settle(&held(), |_| Ok(Counts { mined: 5, sent: 5 })).await;
    assert_eq!(result, Ok(()));
    assert!(took >= SETTLE, "it had its time to show up: {took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_chain_that_cannot_be_read_settles_nothing() {
    let (result, _) = settle(&held(), |_| anyhow::bail!("http://user:secret@rpc failed")).await;
    let err = result.unwrap_err();
    assert!(
        matches!(err, GetError::DepositUnconfirmed { .. }),
        "{err:?}"
    );
    assert!(!err.to_string().contains("secret"), "{err}");

    let started = Instant::now();
    let silent = async || std::future::pending().await;
    let result = held().settle(A, silent).await;
    assert!(result.is_err(), "it does not answer");
    assert!(started.elapsed() < SETTLE * 2);
}

#[tokio::test(start_paused = true)]
async fn the_last_of_several_deposits_is_the_one_to_wait_for() {
    let deposits = Deposits::default();
    let top_up = TopUpUnconfirmed { tx: None, nonce: 7 };
    deposits.hold(A, vec![top_up.into(), open(5)]);
    deposits.hold(A, vec![]);
    let (result, _) = settle(&deposits, |_| Ok(Counts { mined: 7, sent: 8 })).await;
    assert!(result.is_err(), "the second is not mined");
    let (result, _) = settle(&deposits, |_| Ok(Counts { mined: 8, sent: 8 })).await;
    assert_eq!(result, Ok(()));
}
