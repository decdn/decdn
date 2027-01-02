use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::{Capability, SignedCapability};

use super::{
    CapabilityCause, Credential, CredentialSlot, CredentialView, FundingEvent,
    NODE_EXPIRY_MARGIN_SECS, QuoteMax,
};

const MB: u64 = decdn_protocol::MB_BYTES;

fn domain() -> alloy::sol_types::Eip712Domain {
    decdn_incentive::operator_registry_domain(1, Address::ZERO)
}

fn capability(signer: &PrivateKeySigner, spending_cap: u64, expiry: u64) -> SignedCapability {
    Capability {
        signer: signer.address(),
        spending_cap,
        pool_id: B256::repeat_byte(0x11),
        expiry,
    }
    .sign(signer, &domain())
    .expect("sign")
}

fn credential(spending_cap: u64, expiry: u64) -> Credential {
    let signer = PrivateKeySigner::random();
    let capability = capability(&signer, spending_cap, expiry);
    Credential {
        signer: Arc::new(signer),
        capability,
    }
}

/// A quote of `rate` micro-USDC per MB with a one-MB voucher interval.
fn quoted(rate: u64) -> QuoteMax {
    let quotes = QuoteMax::default();
    quotes.observe(rate, MB);
    quotes
}

const NOW: u64 = 1_000_000;
const FAR: u64 = NOW + 10 * NODE_EXPIRY_MARGIN_SECS;

/// A swap leaves a lane on the same key and pool in place, to present the new
/// capability from its next open. A lane on another key or pool is stale, and
/// keeps the capability it has.
#[test]
fn a_swap_renews_the_lanes_on_its_key_and_pool() {
    let held = credential(1_000, FAR);
    let slot = CredentialSlot::new(Arc::clone(&held.signer), held.capability.clone()).unwrap();
    let lane = |signer: &Arc<PrivateKeySigner>, pool_id| {
        let mut ctx = crate::source::ctx_with(0xA1, U256::ZERO);
        ctx.client_signer = Arc::clone(signer);
        ctx.pool_id = pool_id;
        ctx.capability = Some(held.capability.clone());
        std::sync::Mutex::new(ctx)
    };
    let pool = slot.pool_id();
    let same = lane(&held.signer, pool);
    let other_key = lane(&Arc::new(PrivateKeySigner::random()), pool);
    let other_pool = lane(&held.signer, B256::repeat_byte(0x22));
    let raised = capability(&held.signer, 2_000, FAR + 1);
    slot.swap(Arc::clone(&held.signer), raised).unwrap();

    for (ctx, stale, cap) in [
        (&same, false, 2_000),
        (&other_key, true, 1_000),
        (&other_pool, true, 1_000),
    ] {
        assert_eq!(slot.is_stale(ctx), stale);
        let lane = ctx.lock().unwrap().lane();
        slot.renew(ctx);
        let ctx = ctx.lock().unwrap();
        assert_eq!(ctx.lane(), lane, "the lane its ledger pays on stays");
        let presented = ctx.capability.as_ref().unwrap();
        assert_eq!(presented.capability.spending_cap, cap);
    }
}

/// The signal fires when the headroom falls below the remaining work plus
/// ONE credit window, and not before.
#[test]
fn running_low_fires_below_the_work_plus_one_credit_window() {
    let quotes = quoted(10);
    // 4 MB left at 10 per MB needs 40, and the payer holds up to 640 as credit
    // ahead of delivery at one node.
    let at = |signed: u64| {
        CredentialView::of(
            &credential(1000, FAR),
            U256::from(signed),
            4 * MB,
            &quotes,
            NOW,
        )
    };

    let covered = at(320);
    assert_eq!(covered.headroom, U256::from(680));
    assert_eq!(covered.projected_need, U256::from(40));
    assert_eq!(covered.window, U256::from(640));
    assert_eq!(
        covered.event(),
        None,
        "680 covers 40 plus one window of 640"
    );
    assert_eq!(covered.cause(), None);

    let low = at(321);
    assert_eq!(
        low.event(),
        Some(FundingEvent::RunningLow {
            headroom: U256::from(679),
            projected_need: U256::from(40),
            expires_at: FAR,
        })
    );
    assert_eq!(low.cause(), Some(CapabilityCause::CapSpent));
}

/// The signal fires inside the node's expiry margin, however much headroom
/// is left, and the cause is the expiry.
#[test]
fn running_low_fires_inside_the_node_expiry_margin() {
    let quotes = quoted(10);
    let expiring = CredentialView::of(
        &credential(u64::MAX, NOW + NODE_EXPIRY_MARGIN_SECS),
        U256::ZERO,
        MB,
        &quotes,
        NOW,
    );
    assert!(expiring.event().is_some());
    assert_eq!(expiring.cause(), Some(CapabilityCause::Expired));

    let outside = CredentialView::of(
        &credential(u64::MAX, NOW + NODE_EXPIRY_MARGIN_SECS + 1),
        U256::ZERO,
        MB,
        &quotes,
        NOW,
    );
    assert_eq!(outside.event(), None);
}

/// A capability with an `expiry` of `0` reads as expiring at every `now`: the
/// payment contract reads `0` as already expired.
#[test]
fn running_low_fires_for_a_zero_expiry() {
    let quotes = quoted(10);
    let zero = CredentialView::of(&credential(u64::MAX, 0), U256::ZERO, MB, &quotes, NOW);
    assert!(zero.event().is_some());
    assert_eq!(zero.cause(), Some(CapabilityCause::Expired));
}

/// The projection prices the work at the HIGHEST rate any lane was quoted.
#[test]
fn the_projection_uses_the_highest_quote() {
    let quotes = quoted(10);
    quotes.observe(30, MB);
    quotes.observe(20, MB / 2);
    let view = CredentialView::of(&credential(1_000, FAR), U256::ZERO, 2 * MB, &quotes, NOW);
    assert_eq!(view.projected_need, U256::from(60));
    // The window is the payer's per-node credit cap, which exceeds one voucher
    // interval at the highest quote.
    assert_eq!(view.window, U256::from(640));
}

/// A swap bumps the generation, wakes a waiter, and makes a context on the
/// old key stale.
#[tokio::test]
async fn a_swap_wakes_waiters_and_makes_the_old_key_stale() {
    let old = credential(100, FAR);
    let slot = CredentialSlot::new(Arc::clone(&old.signer), old.capability.clone()).unwrap();
    let ctx = std::sync::Mutex::new(crate::PoolContext::new(
        B256::repeat_byte(0x11),
        U256::from(1u64),
        Arc::clone(&old.signer),
        domain(),
    ));
    assert!(!slot.is_stale(&ctx));
    assert_eq!(slot.generation(), 0);

    let waiter = {
        let slot = slot.clone();
        tokio::spawn(async move { slot.swapped_since(0).await })
    };
    let new = credential(200, FAR);
    slot.swap(Arc::clone(&new.signer), new.capability.clone())
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the swap wakes the waiter")
        .expect("join");
    assert_eq!(slot.generation(), 1);
    assert!(slot.is_stale(&ctx), "a lane on the old key is stale");
    assert_eq!(slot.current().signer.address(), new.signer.address());
}

/// The funding signal publishes only on a change.
#[test]
fn the_funding_signal_publishes_on_change() {
    let cred = credential(100, FAR);
    let slot = CredentialSlot::new(cred.signer, cred.capability).unwrap();
    let mut events = slot.funding_events();
    let low = Some(FundingEvent::RunningLow {
        headroom: U256::from(1),
        projected_need: U256::from(2),
        expires_at: FAR,
    });
    slot.report(None);
    assert!(!events.has_changed().expect("open"));
    slot.report(low);
    assert!(events.has_changed().expect("open"));
    assert_eq!(*events.borrow_and_update(), low);
    slot.report(low);
    assert!(!events.has_changed().expect("open"));
}

/// The signal is of the credential it was judged on, so a swap clears it. A
/// refused swap does not.
#[test]
fn a_swap_clears_the_funding_signal() {
    let cred = credential(100, FAR);
    let slot = CredentialSlot::new(cred.signer, cred.capability).unwrap();
    let low = Some(FundingEvent::RunningLow {
        headroom: U256::from(1),
        projected_need: U256::from(2),
        expires_at: FAR,
    });
    slot.report(low);
    let (new, other) = (credential(200, FAR), credential(200, FAR));
    assert!(slot.swap(new.signer.clone(), other.capability).is_err());
    assert_eq!(*slot.funding_events().borrow(), low);
    slot.swap(new.signer, new.capability).unwrap();
    assert_eq!(*slot.funding_events().borrow(), None);
}

/// One rule names why a delegated fetch needs a new capability, for the first
/// open and the acquire loop alike: expiry, then a spent cap (a cap with
/// nothing left is spent even before any work is priced), then a refusal of a
/// capability that still covers the work. A covering capability nobody
/// refused names no cause: only the pool owner can help.
#[test]
fn one_rule_names_the_capability_cause() {
    let unpriced = QuoteMax::default();
    let view = |cap, signed, expiry| {
        CredentialView::of(
            &credential(cap, expiry),
            U256::from(signed),
            0,
            &unpriced,
            NOW,
        )
    };
    assert_eq!(
        view(1_000, 0, NOW).funding_cause(true),
        Some(CapabilityCause::Expired)
    );
    assert_eq!(
        view(1_000, 1_000, FAR).funding_cause(true),
        Some(CapabilityCause::CapSpent),
        "an unpriced fetch still sees a spent cap"
    );
    assert_eq!(
        view(1_000, 0, FAR).funding_cause(true),
        Some(CapabilityCause::Refused)
    );
    assert_eq!(view(1_000, 0, FAR).funding_cause(false), None);
}

/// A slot never holds a key its capability does not name: every voucher that
/// key signed would be refused. A rejected swap keeps the slot's credential.
#[test]
fn a_key_its_capability_does_not_name_is_refused() {
    let held = credential(1_000, FAR);
    let other = Arc::new(PrivateKeySigner::random());
    let mismatch = CredentialSlot::new(Arc::clone(&other), held.capability.clone())
        .expect_err("the capability names another key");
    assert_eq!(mismatch.key, other.address());
    assert_eq!(mismatch.capability_signer, held.signer.address());

    let slot = CredentialSlot::new(Arc::clone(&held.signer), held.capability.clone()).unwrap();
    let next = credential(2_000, FAR);
    slot.swap(other, next.capability)
        .expect_err("the capability names another key");
    assert_eq!(slot.generation(), 0, "the slot keeps its credential");
    assert_eq!(slot.current().signer.address(), held.signer.address());
}

/// The swap wait belongs to the slot: a clone taken before the wait was set
/// waits as long.
#[test]
fn every_clone_shares_the_swap_wait() {
    let held = credential(1_000, FAR);
    let slot = CredentialSlot::new(held.signer, held.capability).unwrap();
    let clone = slot.clone();
    let slot = slot.with_swap_wait(Duration::from_secs(3));
    assert_eq!(clone.swap_wait(), Duration::from_secs(3));
    assert_eq!(slot.generation(), clone.generation());
}
