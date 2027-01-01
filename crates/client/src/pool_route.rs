//! Which `PaymentPool` contract a fetch pays each node through (ADR 005 §
//! Payment pool routing).
//!
//! A client can pay through several contracts, on one or more payment chains.
//! A node accepts its own list of contracts and names them in the
//! `payment_pools` hint of every answer to a `cdn/client/v1` open. A discovery
//! open names the route's first contract ([`PoolRoute::first`]). [`PoolRoute`]
//! picks one contract for each node: the first contract in the client's
//! preference order that the node's hint lists. A node with no hint gets the first configured contract,
//! the one the node knows from the client's pinned configuration.
//!
//! A fetch pays through one contract at a time, because its acquire loop gates
//! every lane on one pool deposit. [`PoolPasses`] runs one pass for each
//! contract that at least one node is routed to, in the client's preference
//! order. A node answers its blob status whatever contract the open names, so
//! its hint decides its pass, and a node that refuses at admission leaves the
//! fetch as for any `Declined`.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use alloy::primitives::Address;
use decdn_incentive::{BuyerPoolStore, Deployment};
use decdn_protocol::PoolAccount;

use crate::session::ChainConfig;

/// The client's `PaymentPool` contracts in preference order, and the rule
/// that picks one for each node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolRoute {
    /// The first configured contract: a node with no hint gets it.
    configured_first: Deployment,
    /// Every contract the client can pay through, preferred first.
    order: Vec<Deployment>,
}

impl PoolRoute {
    /// The route over `configured`, first configured first, with every
    /// contract `held` says the client already holds an open pool in moved
    /// ahead of the rest. Each group keeps its configured order, so the route
    /// is the same for the same configuration and store. `None` when
    /// `configured` is empty.
    #[must_use]
    pub fn new(configured: &[Deployment], held: impl Fn(Deployment) -> bool) -> Option<Self> {
        let configured_first = *configured.first()?;
        let (mut order, rest): (Vec<_>, Vec<_>) =
            configured.iter().copied().partition(|&d| held(d));
        order.extend(rest);
        Some(Self {
            configured_first,
            order,
        })
    }

    /// The route of a buyer over `chain`'s payment pools. An `owner` that pays
    /// from its own pools prefers each contract where `store` records a pool
    /// it owns. A delegated buyer (`owner` is `None`) pays only the first
    /// configured contract, where its capability's pool lives. A store that
    /// cannot be read prefers nothing.
    ///
    /// # Errors
    ///
    /// `chain` configures no payment pool.
    pub fn for_buyer(
        chain: &ChainConfig,
        store: &dyn BuyerPoolStore,
        owner: Option<Address>,
    ) -> anyhow::Result<Self> {
        let first = chain.first_pool()?.deployment;
        let Some(owner) = owner else {
            return Ok(Self::single(first));
        };
        Ok(Self::new(&chain.deployments(), |deployment| {
            matches!(store.get_by_owner(deployment, owner), Ok(Some(_)))
        })
        .unwrap_or_else(|| Self::single(first)))
    }

    /// The route over one contract.
    #[must_use]
    pub fn single(deployment: Deployment) -> Self {
        Self {
            configured_first: deployment,
            order: vec![deployment],
        }
    }

    /// Every contract of the route, preferred first.
    #[must_use]
    pub fn order(&self) -> &[Deployment] {
        &self.order
    }

    /// The contract the route prefers most: the first of [`Self::order`]. A
    /// discovery open names it, before any node's `payment_pools` hint is
    /// known.
    #[must_use]
    pub fn first(&self) -> Deployment {
        self.order.first().copied().unwrap_or(self.configured_first)
    }

    /// The contract a node with the `payment_pools` `hint` is paid through:
    /// the first contract of the route that `hint` lists, or the first
    /// configured contract when the node gave no hint. `None` when the hint
    /// lists no contract of the route.
    #[must_use]
    pub fn choose(&self, hint: Option<&[PoolAccount]>) -> Option<Deployment> {
        let Some(hint) = hint else {
            return Some(self.configured_first);
        };
        let listed = listed(hint);
        self.order.iter().copied().find(|d| listed.contains(d))
    }
}

/// The EVM deployments `accounts` names. An account in another namespace, or
/// one that is not an EVM contract address, names none.
fn listed(accounts: &[PoolAccount]) -> HashSet<Deployment> {
    accounts
        .iter()
        .filter_map(Deployment::from_pool_account)
        .collect()
}

/// The contract passes of one fetch: which contract each node is paid
/// through, and which contracts still have a node to pay.
#[derive(Debug)]
pub struct PoolPasses {
    route: PoolRoute,
    state: Mutex<PassState>,
}

/// The mutable part of [`PoolPasses`].
#[derive(Debug, Default)]
struct PassState {
    /// The contracts whose pass has started.
    started: HashSet<Deployment>,
    /// Each node seen in a pass of another contract, by provider, with the
    /// contract it is routed to.
    routed: HashMap<Address, Deployment>,
    /// The contracts that an origin gave a second pass
    /// ([`PoolPasses::admits_origin`]).
    repeated: HashSet<Deployment>,
    /// The current pass is the last ([`PoolPasses::end_here`]).
    last: bool,
}

impl PoolPasses {
    /// The passes of a fetch over `route`.
    #[must_use]
    pub fn new(route: PoolRoute) -> Self {
        Self {
            route,
            state: Mutex::new(PassState::default()),
        }
    }

    /// The route the passes follow.
    #[must_use]
    pub const fn route(&self) -> &PoolRoute {
        &self.route
    }

    /// The contract of the fetch's first pass, given the `hints` of the
    /// holders known before it: the first contract of the route that one of
    /// them is routed to. With no holder routed anywhere, the first configured
    /// contract.
    pub fn first<'h>(
        &self,
        hints: impl IntoIterator<Item = Option<&'h [PoolAccount]>>,
    ) -> Deployment {
        let chosen: HashSet<Deployment> = hints
            .into_iter()
            .filter_map(|hint| self.route.choose(hint))
            .collect();
        self.route
            .order
            .iter()
            .copied()
            .find(|d| chosen.contains(d))
            .unwrap_or(self.route.configured_first)
    }

    /// Mark the pass on `deployment` as started. Each contract has one pass
    /// in a fetch, and a second one when an origin needs it
    /// ([`Self::admits_origin`]).
    pub fn start(&self, deployment: Deployment) {
        self.lock().started.insert(deployment);
    }

    /// Whether the pass on `pass` pays the node at `provider`, whose
    /// discovery answer gave `hint`: whether the node is routed to `pass`. A
    /// node routed to another contract is kept for that contract's pass. A
    /// node routed to no contract of the route is never paid.
    pub fn admits(
        &self,
        pass: Deployment,
        provider: Address,
        hint: Option<&[PoolAccount]>,
    ) -> bool {
        match self.route.choose(hint) {
            Some(chosen) if chosen == pass => true,
            Some(chosen) => {
                self.lock().routed.insert(provider, chosen);
                false
            }
            None => false,
        }
    }

    /// Whether the pass on `pass` pays the origin at `provider`, whose answer
    /// gave `hint`: whether the origin accepts that contract. Origins are
    /// asked in the fetch's last pass, when the contract the route prefers for
    /// one may have had its pass. So an origin takes the current pass when it
    /// can. One that cannot is kept for a pass of the first contract it
    /// accepts: one whose pass has not started, or else one whose pass is over,
    /// which then runs again. Each contract runs again at most once in a fetch.
    pub fn admits_origin(
        &self,
        pass: Deployment,
        provider: Address,
        hint: Option<&[PoolAccount]>,
    ) -> bool {
        let accepted: Vec<Deployment> = match hint.map(listed) {
            None => vec![self.route.configured_first],
            Some(listed) => {
                let order = self.route.order.iter().copied();
                order.filter(|d| listed.contains(d)).collect()
            }
        };
        if accepted.contains(&pass) {
            return true;
        }
        let mut state = self.lock();
        let to_come = accepted.iter().find(|d| !state.started.contains(d));
        let again = || accepted.iter().find(|d| !state.repeated.contains(d));
        if let Some(&next) = to_come.or_else(again) {
            if state.started.remove(&next) {
                state.repeated.insert(next);
            }
            state.routed.insert(provider, next);
        }
        false
    }

    /// Make the current pass the last, whatever nodes are routed elsewhere: a
    /// stream that has begun to write cannot move to another pool.
    pub fn end_here(&self) {
        self.lock().last = true;
    }

    /// The contract of the next pass: the first contract of the route whose
    /// pass has not started and that a node is routed to. `None` when no such
    /// contract is left, or after [`Self::end_here`].
    #[must_use]
    pub fn next(&self) -> Option<Deployment> {
        let state = self.lock();
        if state.last {
            return None;
        }
        self.route
            .order
            .iter()
            .copied()
            .find(|d| !state.started.contains(d) && state.routed.values().any(|r| r == d))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PassState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
