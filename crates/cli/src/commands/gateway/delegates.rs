//! The delegate keys a gateway holds and the capabilities registered to them,
//! in memory only.
//!
//! At most one key is pending: no capability claims it yet, and
//! [`Delegates::pending`] returns it to every caller until one does. A key a
//! capability claimed holds at most one capability per pool. A pool is a pool
//! id on one configured `PaymentPool` contract: an owner's pool ids repeat
//! across contracts, so the contract is part of its name. A pool can hold
//! several capabilities, each on its own key, up to the count its balance
//! covers when one registers ([`capability_slots`]). The gateway reads each
//! pool it holds a capability from again at an interval
//! (`POOL_CHECK_INTERVAL`), and drops every capability of one that covers
//! none or is not open, so a closed pool's capabilities are gone before the
//! contract gives the money back. The balance thus bounds how many
//! capabilities register, not how many the gateway holds: after that, a pool
//! only has to be open and cover one, and one that pays out keeps all it has.
//!
//! A capability is scoped to a list of hosts, or unscoped. The gateway pays
//! with the capabilities in the order they were registered
//! ([`Delegates::paying`]): for a request on a scoped host, the capabilities
//! scoped to that host first, then the unscoped ones; for any other request,
//! the unscoped ones alone; on a loopback gateway, every capability
//! ([`Select`]). The gateway decides which host a request is on.
//!
//! A capability whose pull stops for funding pays last from then on: after
//! every capability with no such stop, whichever of them is scoped, and after
//! those that stopped before it ([`Delegates::demote`]). It pays in its place
//! again once a pull that started after the stop ends whole and is paid with
//! it ([`Delegates::restore`]). Both count per host ([`Select::host`]): each
//! host requests select capabilities by has its own order, so a payment on
//! one host changes nothing on another. Every request that selects by no host
//! shares one order: the bare host's raw content, bundles on their own site
//! hosts, and everything on a loopback gateway. A capability that stops on more
//! than [`MAX_HOSTS`] hosts pays last on every host, until such a pull on any
//! of them.
//!
//! The gateway holds a capability until the
//! capability cannot pay ([`Delegates::retire`]), its pool is short of any
//! capability's share ([`Delegates::retire_pool`]), or it enters the expiry
//! margin nodes apply ([`Delegates::prune`]).
//!
//! Every lookup is by index: a key's capability from a pool, the
//! capabilities that pay for a host, and the next capability to expire. A
//! request walks only past the capabilities that pay last on its host; only
//! the listings walk them all.

use std::borrow::Cow;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use decdn_common::config::inside_capability_expiry_margin;
use decdn_incentive::{CapabilityGrant, Deployment, PoolId};
use hyper::StatusCode;

use super::super::capability_pool::{
    CAPABILITY_SHARE_MICRO_USDC, MatchedPool, POOL_RESERVE_MICRO_USDC, capability_slots,
};
use super::super::fetch::Credential;
use super::super::node::format_usdc;
use super::terms::{Limits, MAX_HOSTS};
use super::worker::DelegateKey;

/// Why a capability does not register.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// It names a key the gateway does not hold.
    UnknownKey,
    /// Its key already holds a capability from its pool.
    PoolTaken,
    /// Its pool holds too little for one more capability.
    PoolShort {
        /// What the pool can still pay, in micro-USDC.
        remaining: u64,
        /// The capabilities the gateway holds from the pool.
        held: u64,
    },
}

impl Refusal {
    /// The answer's status.
    pub(super) const fn status(&self) -> StatusCode {
        match self {
            Self::UnknownKey | Self::PoolTaken => StatusCode::CONFLICT,
            Self::PoolShort { .. } => StatusCode::UNPROCESSABLE_ENTITY,
        }
    }

    /// The answer's text.
    pub(super) fn text(&self) -> Cow<'static, str> {
        match *self {
            Self::UnknownKey => "the capability names no delegate this gateway is holding: get \
                                 one from GET /_delegate\n"
                .into(),
            Self::PoolTaken => "that delegate already holds a capability from this pool: get a \
                                new one from GET /_delegate\n"
                .into(),
            Self::PoolShort { remaining, held } => {
                let wanted = held
                    .saturating_add(1)
                    .saturating_mul(CAPABILITY_SHARE_MICRO_USDC)
                    .saturating_add(POOL_RESERVE_MICRO_USDC);
                format!(
                    "the pool holds too little: it has {} USDC left, and needs {} USDC for this \
                     capability and the {held} this gateway holds from it ({} USDC for each, \
                     above the {} USDC that nodes keep unspent); add {} USDC to the pool\n",
                    format_usdc(remaining),
                    format_usdc(wanted),
                    format_usdc(CAPABILITY_SHARE_MICRO_USDC),
                    format_usdc(POOL_RESERVE_MICRO_USDC),
                    format_usdc(wanted.saturating_sub(remaining)),
                )
                .into()
            }
        }
    }
}

/// One registered capability as `GET /_capability` and `/_status` list it.
/// The fields are declared in sorted key order, which is the body's key
/// order: the SDKs read this body, and its shape is a contract
/// (`the_capability_list_keeps_its_shape`). `hosts` appears on a scoped
/// capability alone, and each size limit on a capability that sets it.
#[derive(Debug, serde::Serialize)]
pub(super) struct Capability {
    /// The spending cap, in micro-USDC.
    pub(super) cap: u64,
    /// The MiB above which it pays only for a client with a clearance;
    /// absent when it takes the gateway's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) challenge_above_mb: Option<u64>,
    /// The capability's expiry, Unix seconds.
    pub(super) expiry: u64,
    /// The hosts it pays for; absent when it pays for any request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) hosts: Option<Vec<String>>,
    /// The MiB of the largest object it pays for; absent when it sets none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) max_blob_mb: Option<u64>,
    /// The pool it spends, `0x` hex.
    pub(super) pool: String,
    /// The delegate key, EIP-55 hex.
    pub(super) signer: String,
    /// `false`: the gateway holds no capability that cannot pay.
    pub(super) spent: bool,
}

/// A capability registered to a held key.
struct Registered {
    /// The key it is registered to.
    signer: Arc<PrivateKeySigner>,
    grant: CapabilityGrant,
    /// The configured `PaymentPool` contract the capability's pool lives in:
    /// every pull it pays for pays through it.
    pool: Deployment,
    /// The hosts it pays for, or `None` for any request.
    hosts: Option<Vec<String>>,
    /// The sizes it pays for.
    limits: Limits,
    /// When the chain was last read for whether it can pay.
    checked: Option<Instant>,
    /// The hosts it pays last on ([`Select::host`]), each with its turn in
    /// [`Delegates::demoted`]. At most [`MAX_HOSTS`].
    demoted: BTreeMap<Option<String>, u64>,
    /// Its turn in [`Delegates::last`] while it pays last on every host;
    /// `demoted` is empty then.
    last: Option<u64>,
}

impl Registered {
    /// The contract, the pool on it, and the key.
    const fn key(&self) -> DelegateKey {
        (self.pool, self.grant.pool_id, self.grant.signer)
    }

    /// What a request selects this capability by: each host it is scoped
    /// to, or `None` for one that pays for any request.
    fn scopes(&self) -> Vec<Option<String>> {
        match &self.hosts {
            None => vec![None],
            Some(hosts) => hosts.iter().cloned().map(Some).collect(),
        }
    }

    /// Whether `select` lets it pay.
    fn pays_for(&self, select: Select<'_>) -> bool {
        match (select, &self.hosts) {
            (Select::Every, _) | (_, None) => true,
            (Select::Host(host), Some(hosts)) => hosts.iter().any(|h| h == host),
            (Select::Unscoped, Some(_)) => false,
        }
    }

    /// Its turn among those that pay last on `host`, or `None` when it has
    /// its place there.
    #[expect(clippy::ref_option, reason = "the key type of `demoted`")]
    fn turn(&self, host: &Option<String>) -> Option<u64> {
        self.last.or_else(|| self.demoted.get(host).copied())
    }
}

/// Which capabilities may pay for a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Select<'a> {
    /// A request on this host, whose content one party chose: the
    /// capabilities scoped to the host, then the unscoped ones.
    Host(&'a str),
    /// Any other request on a public gateway: the unscoped capabilities.
    Unscoped,
    /// A request on a loopback gateway: every capability.
    Every,
}

impl<'a> Select<'a> {
    /// The host whose order of payment the request follows, or `None` for
    /// the order that every request on no such host shares.
    pub(super) const fn host(self) -> Option<&'a str> {
        match self {
            Self::Host(host) => Some(host),
            Self::Unscoped | Self::Every => None,
        }
    }
}

/// The delegate keys a gateway holds.
#[derive(Default)]
pub(super) struct Delegates {
    /// The one key no capability claims yet.
    pending: Option<Arc<PrivateKeySigner>>,
    /// Every capability, by its place in registration order.
    capabilities: BTreeMap<u64, Registered>,
    /// The keys capabilities claimed, each with how many it holds.
    held: HashMap<Address, (Arc<PrivateKeySigner>, usize)>,
    /// A key's capability from a pool: at most one.
    by_pool: HashMap<DelegateKey, u64>,
    /// The capabilities of a pool, whatever their keys.
    by_pool_id: HashMap<(Deployment, PoolId), BTreeSet<u64>>,
    /// The capabilities that pay for a host, and under `None` for any
    /// request, in registration order.
    by_scope: HashMap<Option<String>, BTreeSet<u64>>,
    /// The capabilities that pay last on a host ([`Select::host`]), by
    /// their turn: each funding stop takes the next one.
    demoted: HashMap<Option<String>, BTreeMap<u64, u64>>,
    /// The capabilities that pay last on every host, by their turn.
    last: BTreeMap<u64, u64>,
    /// The turn the next funding stop takes.
    turns: u64,
    /// Every capability by expiry.
    by_expiry: BTreeSet<(u64, u64)>,
    /// The order the next registration takes.
    next: u64,
}

impl Delegates {
    /// The pending key's address, created when there is none.
    pub(super) fn pending(&mut self) -> Address {
        self.pending
            .get_or_insert_with(|| Arc::new(PrivateKeySigner::random()))
            .address()
    }

    /// Whether `grant` could register on one of `contracts`, the configured
    /// `PaymentPool` contracts its pool may be on: its key is one the gateway
    /// holds, and on at least one of them that key holds no capability from
    /// its pool. The check before the owner's signature is read on-chain,
    /// which names the one contract [`Self::register`] then checks.
    pub(super) fn admits(
        &self,
        grant: &CapabilityGrant,
        contracts: &[Deployment],
    ) -> Result<(), Refusal> {
        let pending = self
            .pending
            .as_ref()
            .is_some_and(|key| key.address() == grant.signer);
        if pending {
            return Ok(());
        }
        if !self.held.contains_key(&grant.signer) {
            return Err(Refusal::UnknownKey);
        }
        if !contracts.is_empty()
            && contracts.iter().all(|&pool| {
                self.by_pool
                    .contains_key(&(pool, grant.pool_id, grant.signer))
            })
        {
            return Err(Refusal::PoolTaken);
        }
        Ok(())
    }

    /// Register `grant`, whose pool is `matched`, to its key, scoped
    /// to `hosts` or, with `None`, to any request, and paying for the
    /// sizes `limits` names. A pending key becomes held, and the next
    /// [`Self::pending`] creates a fresh one. The count of the pool's
    /// capabilities is read and raised under the caller's one borrow, so two
    /// registrations never take the same place.
    ///
    /// # Errors
    ///
    /// [`Refusal::UnknownKey`] when the gateway does not hold its key,
    /// [`Refusal::PoolTaken`] when that key holds a capability from the same
    /// pool on the same contract, and [`Refusal::PoolShort`] when the pool's
    /// balance covers no more capabilities than the gateway holds from it.
    pub(super) fn register(
        &mut self,
        grant: CapabilityGrant,
        matched: MatchedPool,
        hosts: Option<Vec<String>>,
        limits: Limits,
    ) -> Result<(), Refusal> {
        let MatchedPool {
            deployment: pool,
            remaining,
        } = matched;
        self.admits(&grant, &[pool])?;
        let held = self
            .by_pool_id
            .get(&(pool, grant.pool_id))
            .map_or(0, BTreeSet::len);
        let held = u64::try_from(held).unwrap_or(u64::MAX);
        if held >= capability_slots(remaining) {
            return Err(Refusal::PoolShort { remaining, held });
        }
        let address = grant.signer;
        let signer = if let Some((signer, count)) = self.held.get_mut(&address) {
            *count = count.saturating_add(1);
            Arc::clone(signer)
        } else {
            let signer = self.pending.take().ok_or(Refusal::UnknownKey)?;
            self.held.insert(address, (Arc::clone(&signer), 1));
            signer
        };
        let order = self.next;
        self.next = self.next.saturating_add(1);
        let registered = Registered {
            signer,
            grant,
            pool,
            hosts,
            limits,
            checked: None,
            demoted: BTreeMap::new(),
            last: None,
        };
        self.by_pool.insert(registered.key(), order);
        self.by_pool_id
            .entry((pool, registered.grant.pool_id))
            .or_default()
            .insert(order);
        self.by_expiry.insert((registered.grant.expiry, order));
        for scope in registered.scopes() {
            self.by_scope.entry(scope).or_default().insert(order);
        }
        self.capabilities.insert(order, registered);
        Ok(())
    }

    /// Drop the capability at `order` from every index, and its key when the
    /// key holds no other.
    fn remove(&mut self, order: u64) {
        let Some(registered) = self.capabilities.remove(&order) else {
            return;
        };
        let address = registered.grant.signer;
        self.by_pool.remove(&registered.key());
        let pool = (registered.pool, registered.grant.pool_id);
        if let Some(orders) = self.by_pool_id.get_mut(&pool) {
            orders.remove(&order);
            if orders.is_empty() {
                self.by_pool_id.remove(&pool);
            }
        }
        self.by_expiry.remove(&(registered.grant.expiry, order));
        for scope in registered.scopes() {
            if let Some(orders) = self.by_scope.get_mut(&scope) {
                orders.remove(&order);
                if orders.is_empty() {
                    self.by_scope.remove(&scope);
                }
            }
        }
        for (host, turn) in registered.demoted {
            drop_turn(&mut self.demoted, host, turn);
        }
        if let Some(turn) = registered.last {
            self.last.remove(&turn);
        }
        if let Some((_, count)) = self.held.get_mut(&address) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.held.remove(&address);
            }
        }
    }

    /// Drop every capability inside `margin_secs` of its expiry at `now`:
    /// nodes stop accepting it there, so it pays no more.
    pub(super) fn prune(&mut self, now: u64, margin_secs: u64) {
        while let Some(&(expiry, order)) = self.by_expiry.first() {
            if !inside_capability_expiry_margin(expiry, margin_secs, now) {
                break;
            }
            self.remove(order);
        }
    }

    /// The capability the next pull pays with, among those `select` lets
    /// pay, with its size limits: the earliest registered scoped to the
    /// request's host, else the earliest registered unscoped one, or on a
    /// loopback gateway the earliest registered of all; and when every one
    /// of them is [demoted](Self::demote) there, the one demoted first.
    /// `skip` names the capabilities a request already tried.
    pub(super) fn paying(
        &self,
        select: Select<'_>,
        skip: &[DelegateKey],
    ) -> Option<(Credential, Limits)> {
        let orders: Box<dyn Iterator<Item = &u64> + '_> = match select {
            Select::Every => Box::new(self.capabilities.keys()),
            Select::Host(host) => Box::new(
                self.by_scope
                    .get(&Some(host.to_owned()))
                    .into_iter()
                    .chain(self.by_scope.get(&None))
                    .flatten(),
            ),
            Select::Unscoped => Box::new(self.by_scope.get(&None).into_iter().flatten()),
        };
        let host = select.host().map(str::to_owned);
        let on_host = self.demoted.get(&host).into_iter().flatten();
        let untried = |r: &&Registered| !skip.contains(&r.key());
        orders
            .filter_map(|order| self.capabilities.get(order))
            .filter(|r| r.turn(&host).is_none())
            .find(untried)
            .or_else(|| {
                on_host
                    .chain(&self.last)
                    .filter_map(|(turn, order)| Some((turn, self.capabilities.get(order)?)))
                    // A stop can come from a pull that an earlier capability
                    // of the same key and pool paid for, under other terms.
                    .filter(|(_, r)| r.pays_for(select) && untried(r))
                    .min_by_key(|&(turn, _)| turn)
                    .map(|(_, r)| r)
            })
            .map(|r| {
                let credential = Credential {
                    signer: Arc::clone(&r.signer),
                    grant: r.grant.clone(),
                    pool: r.pool,
                };
                (credential, r.limits)
            })
    }

    /// Make the capability `key` the last to pay on `host`
    /// ([`Select::host`]): a pull it paid for there stopped for funding.
    /// Past [`MAX_HOSTS`] hosts, which only an unscoped capability reaches,
    /// it is the last to pay on every host: a capability that fails
    /// everywhere would otherwise start the requests of each further host.
    pub(super) fn demote(&mut self, key: &DelegateKey, host: Option<&str>) {
        let Some(&order) = self.by_pool.get(key) else {
            return;
        };
        let Some(registered) = self.capabilities.get_mut(&order) else {
            return;
        };
        let turn = self.turns;
        self.turns = self.turns.saturating_add(1);
        let host = host.map(str::to_owned);
        let known = registered.demoted.remove(&host);
        if let Some(turn) = known {
            drop_turn(&mut self.demoted, host.clone(), turn);
        }
        if registered.last.is_some() || registered.demoted.len() >= MAX_HOSTS {
            for (host, turn) in std::mem::take(&mut registered.demoted) {
                drop_turn(&mut self.demoted, host, turn);
            }
            if let Some(turn) = registered.last.replace(turn) {
                self.last.remove(&turn);
            }
            self.last.insert(turn, order);
        } else {
            registered.demoted.insert(host.clone(), turn);
            self.demoted.entry(host).or_default().insert(turn, order);
        }
    }

    /// The turn the next funding stop takes. A pull that starts now is later
    /// than every stop with a lower turn ([`Self::restore`]).
    pub(super) const fn turn(&self) -> u64 {
        self.turns
    }

    /// Give the capability `key` its place on `host` ([`Select::host`])
    /// back, or on every host when it pays last on all of them: a pull that
    /// started at turn `started` ([`Self::turn`]) ended whole and was paid
    /// with it there. A stop since that start stands: the pull shows nothing
    /// about what the capability can pay after it.
    pub(super) fn restore(&mut self, key: &DelegateKey, host: Option<&str>, started: u64) {
        let registered = self
            .by_pool
            .get(key)
            .and_then(|order| self.capabilities.get_mut(order));
        let Some(registered) = registered else {
            return;
        };
        let host = host.map(str::to_owned);
        let Some(turn) = registered.turn(&host).filter(|&turn| turn < started) else {
            return;
        };
        if registered.last.take().is_some() {
            self.last.remove(&turn);
        } else {
            registered.demoted.remove(&host);
            drop_turn(&mut self.demoted, host, turn);
        }
    }

    /// Whether the capability `key` pays last on `host`
    /// ([`Self::demote`]).
    pub(super) fn demoted(&self, key: &DelegateKey, host: Option<&str>) -> bool {
        self.by_pool
            .get(key)
            .and_then(|order| self.capabilities.get(order))
            .is_some_and(|r| r.turn(&host.map(str::to_owned)).is_some())
    }

    /// Whether the capability `key` is due a chain check at `now`: it is
    /// held, and its last check is at least `every` old. A `true` answer
    /// stamps the check, so a run of failed pulls costs one read per
    /// capability per `every`.
    pub(super) fn check_due(&mut self, key: &DelegateKey, now: Instant, every: Duration) -> bool {
        let registered = self
            .by_pool
            .get(key)
            .and_then(|order| self.capabilities.get_mut(order));
        let Some(registered) = registered else {
            return false;
        };
        let due = registered
            .checked
            .is_none_or(|at| now.saturating_duration_since(at) >= every);
        if due {
            registered.checked = Some(now);
        }
        due
    }

    /// Drop the capability `key`: it cannot pay.
    pub(super) fn retire(&mut self, key: &DelegateKey) {
        if let Some(&order) = self.by_pool.get(key) {
            self.remove(order);
        }
    }

    /// Every pool the gateway holds a capability from, once each.
    pub(super) fn pools(&self) -> Vec<(Deployment, PoolId)> {
        self.by_pool_id.keys().copied().collect()
    }

    /// The place the next registration takes. A chain read that starts now
    /// says nothing about a capability at this place or after it
    /// ([`Self::retire_pool`]).
    pub(super) const fn next_place(&self) -> u64 {
        self.next
    }

    /// Drop the capabilities of pool `id` on contract `pool` that registered
    /// before the place `before` ([`Self::next_place`]): a read that started
    /// then shows that its balance covers none. How many it dropped. A later
    /// registration read the balance itself, as after a top-up.
    pub(super) fn retire_pool(&mut self, pool: Deployment, id: PoolId, before: u64) -> usize {
        let orders: Vec<u64> = self
            .by_pool_id
            .get(&(pool, id))
            .into_iter()
            .flat_map(|orders| orders.range(..before))
            .copied()
            .collect();
        for &order in &orders {
            self.remove(order);
        }
        orders.len()
    }

    /// Whether the terms of a held capability that expires more than
    /// `held_for` seconds after `now` name `host`, a lowercase DNS name.
    pub(super) fn names_host(&self, host: &str, now: u64, held_for: u64) -> bool {
        self.by_scope
            .get(&Some(host.to_owned()))
            .into_iter()
            .flatten()
            .filter_map(|order| self.capabilities.get(order))
            .any(|r| !inside_capability_expiry_margin(r.grant.expiry, held_for, now))
    }

    /// Every capability, in registration order.
    pub(super) fn list(&self) -> Vec<Capability> {
        self.capabilities
            .values()
            .map(|r| Capability {
                cap: r.grant.spending_cap,
                challenge_above_mb: r.limits.challenge_above_mb,
                expiry: r.grant.expiry,
                hosts: r.hosts.clone(),
                max_blob_mb: r.limits.max_blob_mb,
                pool: r.grant.pool_id.to_string(),
                signer: r.grant.signer.to_string(),
                spent: false,
            })
            .collect()
    }

    /// The `(contract, pool, signer)` of every capability, whose lanes
    /// `/_status` reads.
    pub(super) fn lanes(&self) -> Vec<DelegateKey> {
        self.by_pool.keys().copied().collect()
    }
}

/// Drop `turn` from the capabilities that pay last on `host` in `demoted`
/// ([`Delegates::demoted`]).
fn drop_turn(
    demoted: &mut HashMap<Option<String>, BTreeMap<u64, u64>>,
    host: Option<String>,
    turn: u64,
) {
    if let Entry::Occupied(mut turns) = demoted.entry(host) {
        turns.get_mut().remove(&turn);
        if turns.get().is_empty() {
            turns.remove();
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
