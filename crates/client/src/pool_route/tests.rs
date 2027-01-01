use super::*;

fn dep(chain_id: u64, last: u8) -> Deployment {
    Deployment {
        chain_id,
        payment_pool: Address::with_last_byte(last),
    }
}

fn provider(last: u8) -> Address {
    Address::repeat_byte(last)
}

fn hint(deployments: &[Deployment]) -> Vec<PoolAccount> {
    deployments.iter().map(|d| d.pool_account()).collect()
}

const A: (u64, u8) = (42_161, 0xa);
const B: (u64, u8) = (8_453, 0xb);
const C: (u64, u8) = (10, 0xc);

fn a() -> Deployment {
    dep(A.0, A.1)
}
fn b() -> Deployment {
    dep(B.0, B.1)
}
fn c() -> Deployment {
    dep(C.0, C.1)
}

#[test]
fn held_pools_lead_the_route_in_configured_order() {
    let route = PoolRoute::new(&[a(), b(), c()], |d| d == c() || d == b())
        .unwrap_or_else(|| PoolRoute::single(a()));
    assert_eq!(route.order(), &[b(), c(), a()]);
}

#[test]
fn an_empty_configuration_has_no_route() {
    assert!(PoolRoute::new(&[], |_| true).is_none());
}

#[test]
fn a_node_with_no_hint_gets_the_first_configured_pool() {
    let route = PoolRoute::new(&[a(), b()], |d| d == b()).unwrap_or_else(|| PoolRoute::single(a()));
    assert_eq!(route.order().first(), Some(&b()));
    assert_eq!(route.choose(None), Some(a()));
}

#[test]
fn a_hint_picks_the_first_route_pool_it_lists() {
    let route =
        PoolRoute::new(&[a(), b(), c()], |d| d == c()).unwrap_or_else(|| PoolRoute::single(a()));
    // The route is [c, a, b]: a held pool wins over configured order.
    assert_eq!(route.choose(Some(&hint(&[b(), c()]))), Some(c()));
    assert_eq!(route.choose(Some(&hint(&[b(), a()]))), Some(a()));
    assert_eq!(route.choose(Some(&hint(&[b()]))), Some(b()));
}

#[test]
fn a_hint_compares_addresses_without_regard_to_case() -> anyhow::Result<()> {
    let route = PoolRoute::single(dep(1, 0xab));
    let upper = PoolAccount::new("eip155:1:0x00000000000000000000000000000000000000AB")?;
    assert_eq!(route.choose(Some(&[upper])), Some(dep(1, 0xab)));
    Ok(())
}

#[test]
fn a_hint_with_no_common_pool_routes_nowhere() {
    let route = PoolRoute::new(&[a(), b()], |_| false).unwrap_or_else(|| PoolRoute::single(a()));
    assert_eq!(route.choose(Some(&hint(&[c()]))), None);
    assert_eq!(route.choose(Some(&[])), None);
    // Same contract address on another chain is another pool.
    assert_eq!(route.choose(Some(&hint(&[dep(1, A.1)]))), None);
}

/// A discovery open names the route's most preferred contract: a held one
/// ahead of the configured order.
#[test]
fn the_route_names_its_most_preferred_contract_first() {
    let plain = PoolRoute::new(&[a(), b()], |_| false).unwrap_or_else(|| PoolRoute::single(c()));
    assert_eq!(plain.first(), a());
    let held_b =
        PoolRoute::new(&[a(), b()], |d| d == b()).unwrap_or_else(|| PoolRoute::single(c()));
    assert_eq!(held_b.first(), b());
    assert_eq!(PoolRoute::single(c()).first(), c());
}

fn passes(configured: &[Deployment]) -> PoolPasses {
    PoolPasses::new(PoolRoute::new(configured, |_| false).unwrap_or_else(|| PoolRoute::single(a())))
}

#[test]
fn the_first_pass_is_the_first_route_pool_a_holder_is_routed_to() {
    let passes = passes(&[a(), b()]);
    let only_b = hint(&[b()]);
    assert_eq!(passes.first([Some(only_b.as_slice())]), b());
    assert_eq!(passes.first([Some(only_b.as_slice()), None]), a());
    assert_eq!(passes.first(std::iter::empty()), a());
}

#[test]
fn each_pass_admits_only_the_nodes_routed_to_it() {
    let passes = passes(&[a(), b()]);
    let on_a = hint(&[a()]);
    let on_b = hint(&[b()]);
    passes.start(a());
    assert!(passes.admits(a(), provider(1), Some(&on_a)));
    assert!(passes.admits(a(), provider(2), None));
    assert!(!passes.admits(a(), provider(3), Some(&on_b)));
    assert!(!passes.admits(a(), provider(4), Some(&hint(&[c()]))));
    assert_eq!(passes.next(), Some(b()));
    passes.start(b());
    assert!(passes.admits(b(), provider(3), Some(&on_b)));
    assert!(!passes.admits(b(), provider(1), Some(&on_a)));
    assert_eq!(passes.next(), None);
}

/// A pass that cannot move on is the last, though a node waits elsewhere.
#[test]
fn a_pass_ended_here_has_no_next() {
    let passes = passes(&[a(), b()]);
    passes.start(a());
    assert!(!passes.admits(a(), provider(2), Some(&hint(&[b()]))));
    assert_eq!(passes.next(), Some(b()));
    passes.end_here();
    assert_eq!(passes.next(), None);
}

#[test]
fn a_rediscovered_node_stays_admitted_in_its_pass() {
    let passes = passes(&[a()]);
    passes.start(a());
    assert!(passes.admits(a(), provider(1), None));
    assert!(passes.admits(a(), provider(1), None));
}

#[test]
fn the_passes_end_after_every_routed_pool_ran_once() {
    let passes = passes(&[a(), b(), c()]);
    let mut ran = Vec::new();
    let mut pass = Some(passes.first([Some(hint(&[a()]).as_slice())]));
    while let Some(deployment) = pass {
        assert!(!ran.contains(&deployment), "a pool ran twice");
        ran.push(deployment);
        passes.start(deployment);
        // Node 1 takes `a`, node 2 `b`; no node takes `c`.
        passes.admits(deployment, provider(1), Some(&hint(&[a()])));
        passes.admits(deployment, provider(2), Some(&hint(&[b()])));
        pass = passes.next();
    }
    assert_eq!(ran, vec![a(), b()]);
}

/// The passes ran on A, then on B, which is the last one.
fn in_the_last_of_two() -> PoolPasses {
    let passes = passes(&[a(), b()]);
    passes.start(a());
    passes.start(b());
    passes
}

/// The route prefers A for an origin that takes both pools, and A's pass is
/// over. The current pass pays it.
#[test]
fn an_origin_takes_the_current_pass_when_it_can() {
    let passes = in_the_last_of_two();
    assert!(passes.admits_origin(b(), provider(1), Some(&hint(&[a(), b()]))));
    assert_eq!(passes.next(), None);
    // No hint means the first configured contract.
    passes.start(a());
    assert!(passes.admits_origin(a(), provider(2), None));
}

/// An origin that takes only a pool whose pass is over gets that pass again.
#[test]
fn an_origin_reopens_the_one_pool_it_takes() {
    for only_a in [Some(hint(&[a()])), None] {
        let passes = in_the_last_of_two();
        assert!(!passes.admits_origin(b(), provider(1), only_a.as_deref()));
        assert_eq!(passes.next(), Some(a()));
        passes.start(a());
        assert!(passes.admits_origin(a(), provider(1), only_a.as_deref()));
        assert_eq!(passes.next(), None);
    }
}

/// An origin that takes a pool with no pass yet waits for that pass, and uses
/// up no second one.
#[test]
fn an_origin_waits_for_a_pass_not_started() {
    let passes = passes(&[a(), b()]);
    passes.start(a());
    assert!(!passes.admits_origin(a(), provider(1), Some(&hint(&[b()]))));
    assert_eq!(passes.next(), Some(b()));
    passes.start(b());
    // B's pass is over, so it may still run once more.
    passes.start(a());
    assert!(!passes.admits_origin(a(), provider(1), Some(&hint(&[b()]))));
    assert_eq!(passes.next(), Some(b()));
}

/// Two origins that take different pools cannot pass the fetch back and forth:
/// each pool runs again once.
#[test]
fn origins_on_different_pools_end_the_passes() {
    let passes = in_the_last_of_two();
    let origins = [
        (provider(1), hint(&[a()])),
        (provider(2), hint(&[b()])),
        (provider(3), hint(&[c()])),
    ];
    let mut pass = b();
    let mut ran = Vec::new();
    loop {
        for (origin, takes) in &origins {
            passes.admits_origin(pass, *origin, Some(takes));
        }
        let Some(next) = passes.next() else { break };
        passes.start(next);
        ran.push(next);
        pass = next;
        assert!(ran.len() <= 2, "{ran:?}");
    }
    assert_eq!(ran, vec![a(), b()]);
}
