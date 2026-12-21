//! The delegate keys a gateway holds and the capabilities registered to them,
//! in memory only.
//!
//! At most one key is pending: no capability claims it yet, and
//! [`Delegates::pending`] returns it to every caller until one does. A key a
//! capability claimed holds at most one capability per pool. A pool is a pool
//! id on one configured `PaymentPool` contract: an owner's pool ids repeat
//! across contracts, so the contract is part of its name. A capability is
//! scoped to a list of hosts, or unscoped. The gateway pays with the
//! capabilities in the order they were registered ([`Delegates::paying`]):
//! for a request on a scoped host, the capabilities scoped to that host
//! first, then the unscoped ones; for any other request, the unscoped ones
//! alone; on a loopback gateway, every capability ([`Select`]). The gateway
//! decides which host a request is on. It holds a capability until the
//! capability cannot pay ([`Delegates::retire`]) or enters the expiry margin
//! nodes apply ([`Delegates::prune`]).
//!
//! Every lookup is by index: a key's capability from a pool, the earliest
//! capability that pays for a host, and the next capability to expire. No
//! request walks the capabilities; only the listings do.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use decdn_common::config::inside_capability_expiry_margin;
use decdn_incentive::{CapabilityGrant, Deployment};

use super::super::fetch::Credential;
use super::worker::DelegateKey;

/// Why a capability does not register.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// It names a key the gateway does not hold.
    UnknownKey,
    /// Its key already holds a capability from its pool.
    PoolTaken,
}

impl Refusal {
    /// The answer's text.
    pub(super) const fn text(&self) -> &'static str {
        match self {
            Self::UnknownKey => {
                "the capability names no delegate this gateway is holding: get one from \
                 GET /_delegate\n"
            }
            Self::PoolTaken => {
                "that delegate already holds a capability from this pool: get a new one from \
                 GET /_delegate\n"
            }
        }
    }
}

/// The size limits a capability's registrant set, in MiB: the largest
/// object it pays for, and the largest it pays for a client with no
/// clearance. `None` takes the gateway's own bound.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Limits {
    /// The largest object the capability pays for.
    pub(super) max_blob_mb: Option<u64>,
    /// The largest object the capability pays for a client with no
    /// clearance; `None` takes `--challenge-above-mb`.
    pub(super) challenge_above_mb: Option<u64>,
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
    /// The capabilities that pay for a host, and under `None` for any
    /// request, in registration order.
    by_scope: HashMap<Option<String>, BTreeSet<u64>>,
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

    /// Register `grant`, whose pool is on contract `pool`, to its key, scoped
    /// to `hosts` or, with `None`, to any request, and paying for the
    /// sizes `limits` names. A pending key becomes held, and the next
    /// [`Self::pending`] creates a fresh one.
    ///
    /// # Errors
    ///
    /// [`Refusal::UnknownKey`] when the gateway does not hold its key, and
    /// [`Refusal::PoolTaken`] when that key holds a capability from the same
    /// pool on the same contract.
    pub(super) fn register(
        &mut self,
        grant: CapabilityGrant,
        pool: Deployment,
        hosts: Option<Vec<String>>,
        limits: Limits,
    ) -> Result<(), Refusal> {
        self.admits(&grant, &[pool])?;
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
        };
        self.by_pool.insert(registered.key(), order);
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
        self.by_expiry.remove(&(registered.grant.expiry, order));
        for scope in registered.scopes() {
            if let Some(orders) = self.by_scope.get_mut(&scope) {
                orders.remove(&order);
                if orders.is_empty() {
                    self.by_scope.remove(&scope);
                }
            }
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
    /// loopback gateway the earliest registered of all. `skip` names the
    /// capabilities a request already tried.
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
        orders
            .filter_map(|order| self.capabilities.get(order))
            .find(|r| !skip.contains(&r.key()))
            .map(|r| {
                let credential = Credential {
                    signer: Arc::clone(&r.signer),
                    grant: r.grant.clone(),
                    pool: r.pool,
                };
                (credential, r.limits)
            })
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
