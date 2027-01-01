use alloy::signers::local::PrivateKeySigner;

use super::test_chain::{Chain, open_pool};
use super::*;

/// The pools [`short_pools`] reports, in the order it does.
async fn short_of(pool: &PaymentPoolChain, ids: Vec<PoolId>) -> Vec<PoolId> {
    let short = std::cell::RefCell::new(Vec::new());
    short_pools(pool, ids, |id| short.borrow_mut().push(id)).await;
    short.into_inner()
}

/// The chain state of a pool owned by `owner`, for a key that is no issuer.
const fn owned_by(owner: Address) -> PoolSigner {
    PoolSigner {
        owner,
        issuer: false,
        remaining: 2_000_000,
    }
}

#[test]
fn a_pool_that_cannot_pay_accepts_no_capability() {
    let owner = PrivateKeySigner::random().address();
    let closed = PoolSigner {
        remaining: 0,
        ..owned_by(owner)
    };
    assert!(signer_matches(closed, owner, alloy::primitives::B256::ZERO).is_err());
}

#[test]
fn a_capability_must_be_signed_by_its_pools_owner_or_an_issuer() {
    let owner = PrivateKeySigner::random().address();
    let other = PrivateKeySigner::random().address();
    let pool = alloy::primitives::B256::ZERO;
    assert!(signer_matches(owned_by(owner), owner, pool).is_ok());
    assert!(signer_matches(owned_by(owner), other, pool).is_err());
    assert!(
        signer_matches(
            PoolSigner {
                issuer: true,
                ..owned_by(owner)
            },
            other,
            pool
        )
        .is_ok()
    );
    assert!(signer_matches(owned_by(Address::ZERO), owner, pool).is_err());
}

/// Two configured pools on two payment chains, the capability's pool id, and
/// an owner key.
fn two_pools() -> (Vec<PaymentPoolChain>, PoolId, PrivateKeySigner) {
    let pool = |chain_id, byte| PaymentPoolChain {
        rpc_url: "http://127.0.0.1:1".to_owned(),
        deployment: Deployment {
            chain_id,
            payment_pool: Address::repeat_byte(byte),
        },
    };
    (
        vec![pool(421_614, 0xA1), pool(84_532, 0xB2)],
        PoolId::repeat_byte(0x42),
        PrivateKeySigner::random(),
    )
}

/// A capability for `pool_id` signed by `owner` under `deployment`'s domain.
fn grant_on(owner: &PrivateKeySigner, pool_id: PoolId, deployment: Deployment) -> CapabilityGrant {
    let signed = decdn_incentive::Capability {
        signer: Address::repeat_byte(0x55),
        spending_cap: 1_000,
        pool_id,
        expiry: u64::MAX,
    }
    .sign(owner, &deployment.voucher_domain())
    .unwrap();
    CapabilityGrant::from_signed_capability(&signed)
}

/// A capability signed for the second configured pool resolves to that pool:
/// its signature recovers to the owner only under that pool's domain, even
/// where the same pool id exists on the first pool under another owner.
#[tokio::test]
async fn a_capability_resolves_to_the_pool_whose_domain_it_was_signed_under() {
    let (pools, pool_id, owner) = two_pools();
    let second = pools[1].deployment;
    let grant = grant_on(&owner, pool_id, second);
    let first_owner = PrivateKeySigner::random().address();
    let owner_address = owner.address();
    let resolved = capability_pool(&grant, &pools, |pool, id, _| {
        assert_eq!(id, pool_id);
        let on_chain = if pool.deployment == second {
            owner_address
        } else {
            first_owner
        };
        async move { Ok(owned_by(on_chain)) }
    })
    .await;
    assert_eq!(resolved.map(|matched| matched.deployment), Ok(second));
}

/// A capability an issuer signed resolves to the pool where that key is an
/// issuer, and the reader is asked about the key the grant recovers to.
#[tokio::test]
async fn an_issuer_signed_capability_resolves_to_its_pool() {
    let (pools, pool_id, issuer) = two_pools();
    let first = pools[0].deployment;
    let grant = grant_on(&issuer, pool_id, first);
    let issuer_address = issuer.address();
    let owner = PrivateKeySigner::random().address();
    let resolved = capability_pool(&grant, &pools, |_, _, key| {
        assert_eq!(key, issuer_address);
        async move {
            Ok(PoolSigner {
                issuer: true,
                ..owned_by(owner)
            })
        }
    })
    .await;
    assert_eq!(resolved.map(|matched| matched.deployment), Ok(first));
}

/// A capability no configured pool's owner or issuer signed resolves to no
/// pool, naming a pool that exists as not signed by its keys; one whose pool
/// exists on no configured contract is named as missing.
#[tokio::test]
async fn a_capability_no_configured_pool_key_signed_is_refused() {
    let (pools, pool_id, owner) = two_pools();
    let elsewhere = Deployment {
        chain_id: 1,
        payment_pool: Address::repeat_byte(0xC3),
    };
    let grant = grant_on(&owner, pool_id, elsewhere);
    let owner_address = owner.address();
    let err = capability_pool(&grant, &pools, |_, _, _| async move {
        Ok(owned_by(owner_address))
    })
    .await
    .unwrap_err();
    assert!(
        matches!(&err, CapabilityPoolError::NoMatch(text) if text.contains("signed by neither")),
        "{err}"
    );
    let err = capability_pool(&grant, &pools, |_, _, _| async {
        Ok(owned_by(Address::ZERO))
    })
    .await
    .unwrap_err();
    assert!(
        matches!(&err, CapabilityPoolError::NoMatch(text) if text.contains("does not exist")),
        "{err}"
    );
}

/// A read that fails while no other pool matches is an unread pool; a pool
/// that matches resolves even when another pool's read fails.
#[tokio::test]
async fn an_unreadable_pool_fails_the_resolution_only_when_no_pool_matches() {
    let (pools, pool_id, owner) = two_pools();
    let second = pools[1].deployment;
    let grant = grant_on(&owner, pool_id, second);
    let owner_address = owner.address();
    let resolved = capability_pool(&grant, &pools, |pool, _, _| {
        let read = if pool.deployment == second {
            Ok(owned_by(owner_address))
        } else {
            Err("connection refused".to_owned())
        };
        async move { read }
    })
    .await;
    assert_eq!(resolved.map(|matched| matched.deployment), Ok(second));
    let err = capability_pool(&grant, &pools, |_, _, _| async {
        Err("connection refused".to_owned())
    })
    .await
    .unwrap_err();
    assert!(matches!(err, CapabilityPoolError::Unread(_)), "{err}");
}

/// How many capabilities a balance covers: one per 0.10 USDC above the 1 USDC
/// reserve.
#[test]
fn a_balance_covers_one_capability_per_share_above_the_reserve() {
    for (remaining, slots) in [
        (0, 0),
        (1_000_000, 0),
        (1_099_999, 0),
        (1_100_000, 1),
        (1_199_999, 1),
        (1_200_000, 2),
        (11_000_000, 100),
    ] {
        assert_eq!(capability_slots(remaining), slots, "{remaining}");
    }
}

/// A pool whose balance covers no gateway capability still resolves: `decdn
/// get --capability` pays from it, and the answer carries the balance.
#[tokio::test]
async fn a_pool_below_the_gateways_floor_still_resolves() {
    let (mut pools, pool_id, owner) = two_pools();
    let remaining = 1_050_000;
    let chain = Chain::holding(owner.address(), &[(pool_id, remaining)]);
    let server = chain.serve().await;
    pools[0].rpc_url = server.uri();
    let deployment = pools[0].deployment;
    let grant = grant_on(&owner, pool_id, deployment);
    let resolved = capability_pool(&grant, &pools[..1], |pool, id, key| {
        let pool = pool.clone();
        async move {
            read_pool_signer(&pool, id, key)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .await;
    let matched = MatchedPool {
        deployment,
        remaining,
    };
    assert_eq!(resolved, Ok(matched));
}

/// What the chain shows at Unix time 100 about the owner-signed capability,
/// on a pool in `status` with `remaining` micro-USDC of its deposit not paid
/// out and the signer's registration `(cap, expiry, spent)`.
async fn standing_on(
    status: PaymentPool::Status,
    remaining: u64,
    (cap, expiry, spent): (u64, u64, u64),
) -> Standing {
    let (pools, pool_id, owner) = two_pools();
    let pool = PaymentPool::Pool {
        status,
        ..open_pool(owner.address(), remaining)
    };
    let mut chain = Chain::holding(owner.address(), &[]);
    chain.pools.insert(pool_id, pool);
    chain.auth = PaymentPool::Authorization { cap, expiry, spent };
    let server = chain.serve().await;
    let pool = PaymentPoolChain {
        rpc_url: server.uri(),
        deployment: pools[0].deployment,
    };
    let grant = grant_on(&owner, pool_id, pool.deployment);
    standing(&pool, &grant, 100).await.unwrap()
}

/// The chain shows a capability spent when its signer's registration is spent
/// or expired, its whole pool short when the pool covers no capability, and
/// neither at any other time.
#[tokio::test]
async fn the_chain_shows_whether_a_capability_can_pay() {
    use PaymentPool::Status;
    let (unregistered, rich) = ((0, 0, 0), 2_000_000);
    for (status, remaining, registration, want) in [
        (Status::Open, rich, unregistered, Standing::Pays),
        (Status::Open, 1_100_000, unregistered, Standing::Pays),
        (Status::Open, rich, (500, 101, 499), Standing::Pays),
        (Status::Open, rich, (500, u64::MAX, 500), Standing::Spent),
        (Status::Open, rich, (500, 100, 0), Standing::Spent),
        (Status::Open, 1_099_999, unregistered, Standing::PoolShort),
        (Status::Open, 0, unregistered, Standing::PoolShort),
        (Status::Closing, rich, unregistered, Standing::PoolShort),
        (Status::Closed, rich, unregistered, Standing::PoolShort),
    ] {
        let case = format!("{} {remaining} {registration:?}", status as u8);
        assert_eq!(
            standing_on(status, remaining, registration).await,
            want,
            "{case}"
        );
    }
}

/// A capability signed by a key its pool no longer accepts is spent, and the
/// pool's others stay.
#[tokio::test]
async fn a_capability_of_a_revoked_signer_is_spent() {
    let (pools, pool_id, issuer) = two_pools();
    let owner = PrivateKeySigner::random().address();
    let server = Chain::holding(owner, &[(pool_id, 2_000_000)]).serve().await;
    let pool = PaymentPoolChain {
        rpc_url: server.uri(),
        deployment: pools[0].deployment,
    };
    let grant = grant_on(&issuer, pool_id, pool.deployment);
    assert_eq!(standing(&pool, &grant, 100).await.unwrap(), Standing::Spent);
}

/// An answer that does not know the pool proves nothing either: the gateway
/// read the pool before, so the backend lags.
#[tokio::test]
async fn an_unknown_pool_shows_nothing_about_a_capability() {
    let (mut pools, pool_id, owner) = two_pools();
    let server = Chain::holding(owner.address(), &[]).serve().await;
    pools[0].rpc_url = server.uri();
    let grant = grant_on(&owner, pool_id, pools[0].deployment);
    assert!(standing(&pools[0], &grant, 100).await.is_err());
}

/// The short pools are those that cover no capability or are not open. A pool
/// that covers one is not, nor is one the answer does not know, and each is
/// read once.
#[tokio::test]
async fn the_short_pools_are_those_that_cover_no_capability() {
    use PaymentPool::Status;
    let (mut pools, _, owner) = two_pools();
    let id = PoolId::repeat_byte;
    let mut chain = Chain::holding(owner.address(), &[]);
    for (n, status, remaining) in [
        (1, Status::Open, 1_099_999),
        (2, Status::Open, 1_100_000),
        (3, Status::Closing, 9_000_000),
        (4, Status::Closed, 9_000_000),
        (5, Status::Open, 9_000_000),
    ] {
        let pool = PaymentPool::Pool {
            status,
            ..open_pool(owner.address(), remaining)
        };
        chain.pools.insert(id(n), pool);
    }
    let server = chain.serve().await;
    pools[0].rpc_url = server.uri();
    let mut short = short_of(&pools[0], (1..=6).map(id).collect()).await;
    short.sort();
    assert_eq!(short, [id(1), id(3), id(4)]);
    assert_eq!(server.received_requests().await.unwrap().len(), 6);
}

/// No pool is short on a chain that does not answer, and the log has one line
/// for all the reads that failed.
#[tokio::test]
async fn an_unreadable_chain_shows_no_short_pool() {
    let (pools, _, _) = two_pools();
    let log = crate::logging::test_support::CapturedLog::default();
    let _guard = log.install();
    let ids = (1..=6).map(PoolId::repeat_byte).collect();
    assert!(short_of(&pools[0], ids).await.is_empty());
    let text = log.text();
    let warned: Vec<&str> = text.lines().filter(|l| l.contains("WARN")).collect();
    assert_eq!(warned.len(), 1, "{text}");
    assert!(warned[0].contains("unread=6"), "{text}");
}

/// At most four pools of one contract are read at a time.
#[tokio::test]
async fn four_pools_of_a_contract_are_read_at_a_time() {
    let (mut pools, _, owner) = two_pools();
    let chain = Chain::holding(owner.address(), &[]).serve_held().await;
    pools[0].rpc_url = chain.url.clone();
    let ids = (1..=10).map(PoolId::repeat_byte).collect();
    let (short, ()) = tokio::join!(short_of(&pools[0], ids), async {
        chain.arrived(4).await;
        // A fifth read that was sent too arrives within this time.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(chain.reads(), 4);
        chain.answer();
    });
    assert!(short.is_empty());
    assert_eq!(chain.reads(), 10);
}

/// A chain that does not answer proves nothing: the read is an error, which
/// drops no capability.
#[tokio::test]
async fn an_unreadable_chain_shows_nothing_about_a_capability() {
    let (pools, pool_id, owner) = two_pools();
    let grant = grant_on(&owner, pool_id, pools[0].deployment);
    assert!(standing(&pools[0], &grant, 100).await.is_err());
}
