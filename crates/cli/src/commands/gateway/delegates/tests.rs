use super::*;

use alloy::primitives::B256;

/// The expiry margin the tests pay under.
const MARGIN: u64 = 420;

/// The `PaymentPool` contract the tests' pools are on.
const HERE: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(0x9c),
};

/// A second `PaymentPool` contract, on another payment chain.
const THERE: Deployment = Deployment {
    chain_id: 84_532,
    payment_pool: Address::repeat_byte(0x9d),
};

/// A pool on `deployment` whose balance covers every capability.
const fn rich(deployment: Deployment) -> MatchedPool {
    holding(deployment, u64::MAX)
}

/// A pool on `deployment` with `remaining` micro-USDC left to pay.
const fn holding(deployment: Deployment, remaining: u64) -> MatchedPool {
    MatchedPool {
        deployment,
        remaining,
    }
}

/// A capability from pool `pool` (every byte `pool`) to `signer`, expiring
/// at `expiry`.
fn grant(signer: Address, pool: u8, expiry: u64) -> CapabilityGrant {
    CapabilityGrant {
        pool_id: B256::repeat_byte(pool),
        signer,
        spending_cap: 1,
        expiry,
        owner_signature: alloy::primitives::Signature::new(
            alloy::primitives::U256::ZERO,
            alloy::primitives::U256::ZERO,
            false,
        ),
    }
}

/// Register an unscoped capability from `pool` to the pending key, and
/// return the key.
fn claim(delegates: &mut Delegates, pool: u8, expiry: u64) -> Address {
    claim_scoped(delegates, pool, expiry, None)
}

/// Register a capability from `pool` to the pending key, scoped to `hosts`,
/// and return the key.
fn claim_scoped(
    delegates: &mut Delegates,
    pool: u8,
    expiry: u64,
    hosts: Option<&[&str]>,
) -> Address {
    let signer = delegates.pending();
    let hosts = hosts.map(|hosts| hosts.iter().map(|&h| h.to_owned()).collect());
    delegates
        .register(
            grant(signer, pool, expiry),
            rich(HERE),
            hosts,
            Limits::default(),
        )
        .unwrap();
    signer
}

/// The key the next pull pays with at `now`, among those `select` lets pay.
fn payer(delegates: &mut Delegates, now: u64, select: Select<'_>) -> Option<Address> {
    delegates.prune(now, MARGIN);
    delegates
        .paying(select, &[])
        .map(|(c, _)| c.signer.address())
}

#[test]
fn the_pending_key_is_one_until_a_capability_claims_it() {
    let mut delegates = Delegates::default();
    let pending = delegates.pending();
    assert_eq!(delegates.pending(), pending);
    delegates
        .register(
            grant(pending, 1, u64::MAX),
            rich(HERE),
            None,
            Limits::default(),
        )
        .unwrap();
    let next = delegates.pending();
    assert_ne!(next, pending);
    assert_eq!(delegates.pending(), next);
}

#[test]
fn a_key_holds_one_capability_per_pool() {
    let mut delegates = Delegates::default();
    let held = claim(&mut delegates, 1, u64::MAX);
    assert_eq!(
        delegates.register(
            grant(held, 1, u64::MAX),
            rich(HERE),
            None,
            Limits::default()
        ),
        Err(Refusal::PoolTaken)
    );
    delegates
        .register(
            grant(held, 2, u64::MAX),
            rich(HERE),
            None,
            Limits::default(),
        )
        .unwrap();
    assert_eq!(delegates.list().len(), 2);
    // Registering a held key leaves the pending key pending.
    let pending = delegates.pending();
    delegates
        .register(
            grant(held, 3, u64::MAX),
            rich(HERE),
            None,
            Limits::default(),
        )
        .unwrap();
    assert_eq!(delegates.pending(), pending);
}

#[test]
fn one_pool_id_on_two_contracts_is_two_pools() {
    let mut delegates = Delegates::default();
    let held = claim(&mut delegates, 1, u64::MAX);
    // Before the chain read, a pool id taken on one contract alone still
    // admits: the read may name the other.
    assert_eq!(
        delegates.admits(&grant(held, 1, u64::MAX), &[HERE, THERE]),
        Ok(())
    );
    delegates
        .register(
            grant(held, 1, u64::MAX),
            rich(THERE),
            None,
            Limits::default(),
        )
        .unwrap();
    assert_eq!(
        delegates.admits(&grant(held, 1, u64::MAX), &[HERE, THERE]),
        Err(Refusal::PoolTaken)
    );
    assert_eq!(
        delegates.register(
            grant(held, 1, u64::MAX),
            rich(THERE),
            None,
            Limits::default()
        ),
        Err(Refusal::PoolTaken)
    );
    let lanes = delegates.lanes();
    assert_eq!(lanes.len(), 2);
    assert!(lanes.contains(&(HERE, B256::repeat_byte(1), held)));
    assert!(lanes.contains(&(THERE, B256::repeat_byte(1), held)));
    // Retiring the capability on one contract drops that one alone, and
    // each pays through its own contract.
    delegates.retire(&(HERE, B256::repeat_byte(1), held));
    let (paying, _) = delegates.paying(Select::Unscoped, &[]).unwrap();
    assert_eq!(paying.pool, THERE);
    assert_eq!(delegates.lanes(), [(THERE, B256::repeat_byte(1), held)]);
}

#[test]
fn a_key_the_gateway_does_not_hold_is_refused() {
    let mut delegates = Delegates::default();
    let stranger = Address::repeat_byte(9);
    assert_eq!(
        delegates.admits(&grant(stranger, 1, u64::MAX), &[HERE]),
        Err(Refusal::UnknownKey)
    );
    assert_eq!(
        delegates.register(
            grant(stranger, 1, u64::MAX),
            rich(HERE),
            None,
            Limits::default()
        ),
        Err(Refusal::UnknownKey)
    );
    assert!(delegates.list().is_empty());
}

#[test]
fn the_earliest_registered_capability_pays_first() {
    let mut delegates = Delegates::default();
    let first = claim(&mut delegates, 1, u64::MAX);
    let second = claim(&mut delegates, 2, u64::MAX);
    assert_eq!(payer(&mut delegates, 0, Select::Unscoped), Some(first));
    // A request that tried it pays with the next, and it stays held.
    let tried = [(HERE, B256::repeat_byte(1), first)];
    let (paying, _) = delegates.paying(Select::Unscoped, &tried).unwrap();
    assert_eq!(paying.signer.address(), second);
    assert_eq!(delegates.list().len(), 2);
    // One that cannot pay is dropped, and the next one pays.
    delegates.retire(&tried[0]);
    let (paying, _) = delegates.paying(Select::Unscoped, &[]).unwrap();
    assert_eq!(paying.signer.address(), second);
    assert_eq!(paying.grant.pool_id, B256::repeat_byte(2));
    delegates.retire(&(HERE, B256::repeat_byte(2), second));
    assert!(delegates.paying(Select::Unscoped, &[]).is_none());
    assert!(delegates.list().is_empty(), "neither stays held");
    assert_eq!(
        delegates.admits(&grant(first, 3, u64::MAX), &[HERE]),
        Err(Refusal::UnknownKey),
        "a key with no capability left is dropped"
    );
}

#[test]
fn a_capability_is_checked_on_chain_once_per_interval() {
    let mut delegates = Delegates::default();
    let held = claim(&mut delegates, 1, u64::MAX);
    let key = (HERE, B256::repeat_byte(1), held);
    let (start, every) = (Instant::now(), Duration::from_secs(30));
    assert!(delegates.check_due(&key, start, every));
    assert!(!delegates.check_due(&key, start + every / 2, every));
    assert!(delegates.check_due(&key, start + every, every));
    let stranger = (HERE, B256::repeat_byte(2), held);
    assert!(!delegates.check_due(&stranger, start, every));
}

#[test]
fn a_capability_inside_the_expiry_margin_pays_no_more() {
    let mut delegates = Delegates::default();
    let soon = claim(&mut delegates, 1, 1_000);
    let later = claim(&mut delegates, 2, 10_000);
    let any = Select::Unscoped;
    assert_eq!(payer(&mut delegates, 1_000 - MARGIN - 1, any), Some(soon));
    assert_eq!(payer(&mut delegates, 1_000 - MARGIN, any), Some(later));
    assert_eq!(payer(&mut delegates, 10_000 - MARGIN, any), None);
    assert!(delegates.list().is_empty());
}

#[test]
fn a_scoped_capability_pays_only_for_its_hosts() {
    let mut delegates = Delegates::default();
    let scoped = claim_scoped(
        &mut delegates,
        1,
        u64::MAX,
        Some(&["a.example", "7.decdn.link"]),
    );
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("a.example")),
        Some(scoped)
    );
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("7.decdn.link")),
        Some(scoped)
    );
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("b.example")),
        None,
        "another host"
    );
    assert_eq!(
        payer(&mut delegates, 0, Select::Unscoped),
        None,
        "no chosen content"
    );
}

#[test]
fn a_matching_scoped_capability_pays_before_an_unscoped_one() {
    let mut delegates = Delegates::default();
    let unscoped = claim(&mut delegates, 1, u64::MAX);
    let scoped = claim_scoped(&mut delegates, 2, u64::MAX, Some(&["a.example"]));
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("a.example")),
        Some(scoped)
    );
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("b.example")),
        Some(unscoped)
    );
    assert_eq!(payer(&mut delegates, 0, Select::Unscoped), Some(unscoped));
    // Once the scoped one is dropped, the unscoped one pays for its host.
    delegates.retire(&(HERE, B256::repeat_byte(2), scoped));
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("a.example")),
        Some(unscoped)
    );
}

#[test]
fn a_loopback_request_pays_with_every_capability_in_order() {
    let mut delegates = Delegates::default();
    let scoped = claim_scoped(&mut delegates, 1, u64::MAX, Some(&["a.example"]));
    let unscoped = claim(&mut delegates, 2, u64::MAX);
    assert_eq!(payer(&mut delegates, 0, Select::Every), Some(scoped));
    let tried = [(HERE, B256::repeat_byte(1), scoped)];
    let (paying, _) = delegates.paying(Select::Every, &tried).unwrap();
    assert_eq!(paying.signer.address(), unscoped);
}

#[test]
fn the_list_names_a_scoped_capabilitys_hosts() {
    let mut delegates = Delegates::default();
    claim(&mut delegates, 1, u64::MAX);
    claim_scoped(&mut delegates, 2, u64::MAX, Some(&["a.example"]));
    let listed: Vec<_> = delegates.list().into_iter().map(|c| c.hosts).collect();
    assert_eq!(listed, [None, Some(vec!["a.example".to_owned()])]);
}

#[test]
fn prune_drops_expired_capabilities_and_keys_left_with_none() {
    let mut delegates = Delegates::default();
    let key = claim(&mut delegates, 1, 100);
    delegates
        .register(grant(key, 2, 200), rich(HERE), None, Limits::default())
        .unwrap();
    let pending = delegates.pending();
    delegates.prune(150, 0);
    assert_eq!(delegates.list().len(), 1);
    delegates.prune(200, 0);
    assert!(delegates.list().is_empty());
    assert_eq!(
        delegates.admits(&grant(key, 3, u64::MAX), &[HERE]),
        Err(Refusal::UnknownKey),
        "a key with no capability left is dropped"
    );
    assert_eq!(delegates.pending(), pending, "the pending key stays");
}

#[test]
fn the_list_and_the_lanes_follow_registration_order() {
    let mut delegates = Delegates::default();
    let a = claim(&mut delegates, 1, u64::MAX);
    let b = claim(&mut delegates, 2, u64::MAX);
    delegates
        .register(grant(a, 3, u64::MAX), rich(HERE), None, Limits::default())
        .unwrap();
    let listed: Vec<_> = delegates
        .list()
        .into_iter()
        .map(|c| (c.signer, c.pool))
        .collect();
    assert_eq!(
        listed,
        [
            (a.to_string(), B256::repeat_byte(1).to_string()),
            (b.to_string(), B256::repeat_byte(2).to_string()),
            (a.to_string(), B256::repeat_byte(3).to_string()),
        ]
    );
    let mut lanes = delegates.lanes();
    lanes.sort();
    let mut expected = vec![
        (HERE, B256::repeat_byte(1), a),
        (HERE, B256::repeat_byte(2), b),
        (HERE, B256::repeat_byte(3), a),
    ];
    expected.sort();
    assert_eq!(lanes, expected);
}

/// A pool's balance covers one capability per share above the reserve, and
/// the refusal names the balance, what it needs and what is missing.
#[test]
fn a_pool_holds_as_many_capabilities_as_its_balance_covers() {
    let mut delegates = Delegates::default();
    let mut register = |pool: u8, matched: MatchedPool, expiry: u64| {
        let signer = delegates.pending();
        delegates.register(
            grant(signer, pool, expiry),
            matched,
            None,
            Limits::default(),
        )
    };
    let short = |remaining, held| Err(Refusal::PoolShort { remaining, held });
    assert_eq!(
        register(1, holding(HERE, 1_099_999), 900),
        short(1_099_999, 0)
    );
    assert_eq!(register(1, holding(HERE, 1_100_000), 900), Ok(()));
    // A renewal takes a second place while the first capability is held.
    assert_eq!(
        register(1, holding(HERE, 1_199_999), 9_000),
        short(1_199_999, 1)
    );
    assert_eq!(register(1, holding(HERE, 1_200_000), 9_000), Ok(()));
    // Another pool, and the same pool id on another contract, count apart.
    assert_eq!(register(2, holding(HERE, 1_100_000), 9_000), Ok(()));
    assert_eq!(register(1, holding(THERE, 1_100_000), 9_000), Ok(()));
    let text = short(1_050_000, 1).unwrap_err().text().into_owned();
    for part in [
        "has 1.050000 USDC",
        "needs 1.200000 USDC",
        "add 0.150000 USDC",
    ] {
        assert!(text.contains(part), "{text}");
    }
}

/// A place is free again once the capability that took it is dropped.
#[test]
fn a_dropped_capability_frees_its_place() {
    let mut delegates = Delegates::default();
    let one = holding(HERE, 1_100_000);
    let limits = Limits::default();
    let first = delegates.pending();
    delegates
        .register(grant(first, 1, 900), one, None, limits)
        .unwrap();
    let second = delegates.pending();
    let next = grant(second, 1, 9_000);
    let refused = delegates.register(next.clone(), one, None, limits);
    assert!(matches!(refused, Err(Refusal::PoolShort { held: 1, .. })));
    assert_eq!(delegates.pending(), second, "a refusal claims no key");
    delegates.prune(900, 0);
    delegates.register(next, one, None, limits).unwrap();
}

impl Delegates {
    /// How many turns the capabilities that pay last hold.
    pub(in crate::commands::gateway) fn turns_held(&self) -> usize {
        let on_hosts: usize = self.demoted.values().map(BTreeMap::len).sum();
        on_hosts + self.last.len()
    }
}

/// Drop every capability registered from `pool` so far.
fn retire_pool(delegates: &mut Delegates, pool: u8) -> usize {
    let before = delegates.next_place();
    delegates.retire_pool(HERE, B256::repeat_byte(pool), before)
}

/// A read of a pool's balance says nothing about a capability that registers
/// after the read started.
#[test]
fn a_short_pool_keeps_a_capability_registered_since_the_read() {
    let mut delegates = Delegates::default();
    claim(&mut delegates, 1, u64::MAX);
    claim(&mut delegates, 1, u64::MAX);
    let before = delegates.next_place();
    let later = claim(&mut delegates, 1, u64::MAX);
    assert_eq!(delegates.pools(), [(HERE, B256::repeat_byte(1))]);
    let dropped = delegates.retire_pool(HERE, B256::repeat_byte(1), before);
    assert_eq!(dropped, 2);
    assert_eq!(delegates.lanes(), [key_of(1, later)]);
    assert_eq!(retire_pool(&mut delegates, 1), 1);
    assert_eq!(delegates.pools(), []);
}

#[test]
fn a_short_pool_loses_every_capability_and_no_other_pool_does() {
    let mut delegates = Delegates::default();
    claim(&mut delegates, 1, u64::MAX);
    claim_scoped(&mut delegates, 1, u64::MAX, Some(&["a.example"]));
    let other = claim(&mut delegates, 2, u64::MAX);
    let there = delegates.pending();
    delegates
        .register(
            grant(there, 1, u64::MAX),
            rich(THERE),
            None,
            Limits::default(),
        )
        .unwrap();
    assert_eq!(retire_pool(&mut delegates, 1), 2);
    let mut left = delegates.lanes();
    left.sort();
    let mut want = vec![
        (HERE, B256::repeat_byte(2), other),
        (THERE, B256::repeat_byte(1), there),
    ];
    want.sort();
    assert_eq!(left, want);
    assert_eq!(
        payer(&mut delegates, 0, Select::Host("a.example")),
        Some(other)
    );
    assert_eq!(retire_pool(&mut delegates, 1), 0);
}

/// The keys that pay for a request `select` describes, in the order they are
/// tried.
fn order_of(delegates: &Delegates, select: Select<'_>) -> Vec<Address> {
    let mut tried = Vec::new();
    while let Some((paying, _)) = delegates.paying(select, &tried) {
        tried.push((paying.pool, paying.grant.pool_id, paying.signer.address()));
    }
    tried.into_iter().map(|(_, _, signer)| signer).collect()
}

/// The name of the capability [`claim`] registered from `pool` to `signer`.
fn key_of(pool: u8, signer: Address) -> DelegateKey {
    (HERE, B256::repeat_byte(pool), signer)
}

/// End whole a pull on `host` that starts now and is paid with `key`.
fn restore(delegates: &mut Delegates, key: &DelegateKey, host: Option<&str>) {
    let started = delegates.turn();
    delegates.restore(key, host, started);
}

/// A capability that stopped for funding pays after every one that did not,
/// scoped or not, and after those that stopped before it, until a payment
/// gives it its place back.
#[test]
fn a_demoted_capability_pays_after_every_other() {
    let mut delegates = Delegates::default();
    let host = Some("a.example");
    let on_host = Select::Host("a.example");
    let scoped = claim_scoped(&mut delegates, 1, u64::MAX, Some(&["a.example"]));
    let next = claim_scoped(&mut delegates, 2, u64::MAX, Some(&["a.example"]));
    let any = claim(&mut delegates, 3, u64::MAX);
    assert_eq!(order_of(&delegates, on_host), [scoped, next, any]);
    delegates.demote(&key_of(1, scoped), host);
    assert_eq!(order_of(&delegates, on_host), [next, any, scoped]);
    delegates.demote(&key_of(3, any), host);
    assert_eq!(order_of(&delegates, on_host), [next, scoped, any]);
    // Each further stop goes to the back, so all of them take turns.
    delegates.demote(&key_of(2, next), host);
    delegates.demote(&key_of(1, scoped), host);
    assert_eq!(order_of(&delegates, on_host), [any, next, scoped]);
    restore(&mut delegates, &key_of(1, scoped), host);
    assert_eq!(order_of(&delegates, on_host), [scoped, any, next]);
    delegates.retire(&key_of(3, any));
    assert_eq!(order_of(&delegates, on_host), [scoped, next]);
}

/// Each host has its own order, and every request that is on no such host
/// shares one more.
#[test]
fn a_demotion_counts_on_its_host_alone() {
    let mut delegates = Delegates::default();
    let hosts: &[&str] = &["a.example", "b.example"];
    let scoped = claim_scoped(&mut delegates, 1, u64::MAX, Some(hosts));
    let any = claim(&mut delegates, 2, u64::MAX);
    let other = claim(&mut delegates, 3, u64::MAX);
    let (a, b) = (Select::Host("a.example"), Select::Host("b.example"));
    delegates.demote(&key_of(1, scoped), a.host());
    delegates.demote(&key_of(1, scoped), b.host());
    delegates.demote(&key_of(2, any), Select::Unscoped.host());
    assert_eq!(order_of(&delegates, a), [any, other, scoped]);
    assert_eq!(order_of(&delegates, Select::Unscoped), [other, any]);
    restore(&mut delegates, &key_of(1, scoped), b.host());
    assert_eq!(order_of(&delegates, b), [scoped, any, other]);
    assert_eq!(order_of(&delegates, a), [any, other, scoped]);
    assert!(delegates.demoted(&key_of(1, scoped), a.host()));
    assert!(!delegates.demoted(&key_of(1, scoped), b.host()));
}

/// A loopback gateway has one order for all its capabilities.
#[test]
fn a_loopback_gateway_has_one_order() {
    let mut delegates = Delegates::default();
    let scoped = claim_scoped(&mut delegates, 1, u64::MAX, Some(&["a.example"]));
    let any = claim(&mut delegates, 2, u64::MAX);
    delegates.demote(&key_of(1, scoped), Select::Every.host());
    assert_eq!(order_of(&delegates, Select::Every), [any, scoped]);
}

/// A pull restores only what stopped before it started: one that was already
/// running when the capability stopped leaves it last, and so does one that
/// ran across a second stop.
#[test]
fn a_pull_older_than_the_stop_restores_nothing() {
    let mut delegates = Delegates::default();
    let any = key_of(1, claim(&mut delegates, 1, u64::MAX));
    let host = Some("a.example");
    let before = delegates.turn();
    delegates.demote(&any, host);
    delegates.restore(&any, host, before);
    assert!(delegates.demoted(&any, host));
    let between = delegates.turn();
    delegates.demote(&any, host);
    delegates.restore(&any, host, between);
    assert!(delegates.demoted(&any, host));
    restore(&mut delegates, &any, host);
    assert!(!delegates.demoted(&any, host));
}

/// A capability that stopped on more than sixteen hosts pays last on every
/// host, in its turn, until a later paid pull on any one of them.
#[test]
fn a_capability_that_stops_on_more_than_sixteen_hosts_pays_last_on_every_host() {
    let mut delegates = Delegates::default();
    let failing = claim(&mut delegates, 1, u64::MAX);
    let key = key_of(1, failing);
    let second = claim(&mut delegates, 2, u64::MAX);
    let third = claim(&mut delegates, 3, u64::MAX);
    let names: Vec<String> = (0..17).map(|i| format!("h{i}.example")).collect();
    for name in &names[..16] {
        delegates.demote(&key, Some(name));
    }
    // A second stop on a host it stopped on takes no further place.
    delegates.demote(&key, Some(&names[0]));
    let elsewhere = Select::Host("elsewhere.example");
    assert_eq!(order_of(&delegates, elsewhere), [failing, second, third]);
    let running = delegates.turn();
    delegates.demote(&key_of(2, second), elsewhere.host());
    delegates.demote(&key, Some(&names[16]));
    for host in names.iter().map(|n| Select::Host(n)) {
        assert_eq!(order_of(&delegates, host), [second, third, failing]);
    }
    assert_eq!(
        order_of(&delegates, Select::Unscoped),
        [second, third, failing]
    );
    assert_eq!(order_of(&delegates, elsewhere), [third, second, failing]);
    delegates.demote(&key_of(3, third), elsewhere.host());
    assert_eq!(order_of(&delegates, elsewhere), [second, failing, third]);
    // One more stop anywhere takes the next turn.
    delegates.demote(&key, Some(&names[3]));
    assert_eq!(order_of(&delegates, elsewhere), [second, third, failing]);
    delegates.restore(&key, elsewhere.host(), running);
    assert!(delegates.demoted(&key, elsewhere.host()), "an older pull");
    restore(&mut delegates, &key, elsewhere.host());
    for name in &names {
        assert!(!delegates.demoted(&key, Some(name)), "{name}");
    }
    assert_eq!(order_of(&delegates, elsewhere), [failing, second, third]);
}

/// A dropped capability leaves no turn behind, whether it paid last on some
/// hosts or on all.
#[test]
fn a_dropped_capability_leaves_no_turn() {
    for hosts in [3, 20] {
        let mut delegates = Delegates::default();
        let key = key_of(1, claim(&mut delegates, 1, u64::MAX));
        for i in 0..hosts {
            delegates.demote(&key, Some(&format!("h{i}.example")));
        }
        delegates.retire(&key);
        assert!(delegates.demoted.is_empty(), "{:?}", delegates.demoted);
        assert!(delegates.last.is_empty(), "{:?}", delegates.last);
    }
}

/// A stop can come late, from a pull that an earlier capability of the same
/// key and pool paid for. The one that replaced it still pays only for what
/// its own terms allow.
#[test]
fn a_late_stop_gives_a_replacement_no_host_of_its_predecessor() {
    let mut delegates = Delegates::default();
    let signer = claim_scoped(&mut delegates, 1, 1_000, Some(&["a.example"]));
    let hold = |delegates: &mut Delegates, pool, hosts: &[&str]| {
        let hosts = hosts.iter().map(|&h| h.to_owned()).collect();
        let held = grant(signer, pool, u64::MAX);
        delegates
            .register(held, rich(HERE), Some(hosts), Limits::default())
            .unwrap();
    };
    // The key stays held through another pool.
    hold(&mut delegates, 2, &["c.example"]);
    delegates.prune(1_000, MARGIN);
    hold(&mut delegates, 1, &["b.example"]);
    for host in [Some("a.example"), Some("b.example"), None] {
        delegates.demote(&key_of(1, signer), host);
    }
    let pays = |select| delegates.paying(select, &[]).is_some();
    assert!(!pays(Select::Host("a.example")));
    assert!(!pays(Select::Unscoped));
    assert!(pays(Select::Host("b.example")));
    assert!(pays(Select::Every));
}

/// A host is named for as long as one capability that names it stays held
/// for the time asked.
#[test]
fn a_capability_near_its_expiry_names_no_host() {
    let mut delegates = Delegates::default();
    claim_scoped(&mut delegates, 1, 1_000, Some(&["a.example"]));
    let held_for = MARGIN + 60;
    assert!(delegates.names_host("a.example", 519, held_for));
    assert!(!delegates.names_host("a.example", 520, held_for));
    assert!(!delegates.names_host("b.example", 0, held_for));
    claim_scoped(&mut delegates, 1, 2_000, Some(&["a.example", "b.example"]));
    assert!(delegates.names_host("a.example", 520, held_for));
}
