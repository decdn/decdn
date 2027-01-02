//! What `decdn pool assign` signs: the terms the flags name, issued as a
//! capability to one delegate key, with the gateway registration that states
//! what it pays for.

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context as _;
use decdn_common::cli::PoolAssignArgs;
use decdn_incentive::{Capability, CapabilityGrant, Deployment, PoolId};

use super::super::gateway::RegisterRequest;
use super::super::gateway::terms::{Hosts, Limits, SignedTerms, check_hosts, terms_domain};
use super::parse_pool_id;

/// The terms of every capability one `assign` signs, the delegate key and the
/// expiry aside.
#[derive(Debug, Clone)]
pub(super) struct Terms {
    /// The pool the capability spends.
    pub(super) pool_id: PoolId,
    /// The capability's cap, in micro-USDC.
    pub(super) cap: u64,
    /// The hosts it pays for; empty when the flags name none.
    pub(super) hosts: Vec<String>,
    /// Whether it pays for any content.
    any_host: bool,
    /// Its size limits.
    limits: Limits,
}

/// A capability signed for one delegate key.
#[derive(Debug)]
pub(super) struct Issued {
    /// The `dcap1:` token.
    pub(super) token: String,
    /// The key the token's signature recovers.
    pub(super) signed_by: Address,
    /// The `PUT /_capability` body; `None` when the flags name neither a host
    /// nor any content.
    pub(super) registration: Option<RegisterRequest>,
}

impl Terms {
    /// The terms `args` name.
    ///
    /// # Errors
    ///
    /// The pool id is malformed, or a host is not a lowercase DNS name.
    pub(super) fn from_args(args: &PoolAssignArgs) -> anyhow::Result<Self> {
        if !args.hosts.is_empty() {
            check_hosts(&args.hosts).map_err(anyhow::Error::msg)?;
        }
        Ok(Self {
            pool_id: parse_pool_id(&args.pool_id)?,
            cap: args.cap_micro_usdc,
            hosts: args.hosts.clone(),
            any_host: args.any_host,
            limits: Limits {
                max_blob_mb: args.max_blob_mb,
                challenge_above_mb: args.challenge_above_mb,
            },
        })
    }

    /// Sign a capability under these terms for `delegate`, valid until the
    /// Unix second `expiry`, with `keystore` against the pool contract at
    /// `deployment`.
    ///
    /// # Errors
    ///
    /// A signature fails, or the fresh token does not decode back to its
    /// signer.
    pub(super) fn issue(
        &self,
        keystore: &PrivateKeySigner,
        deployment: Deployment,
        delegate: Address,
        expiry: u64,
    ) -> anyhow::Result<Issued> {
        let domain = deployment.voucher_domain();
        let capability = Capability {
            signer: delegate,
            spending_cap: self.cap,
            pool_id: self.pool_id,
            expiry,
        };
        let capability_hash = capability.signing_hash(&domain);
        let signed = capability.sign(keystore, &domain)?;
        let token = CapabilityGrant::from_signed_capability(&signed).to_token();
        // The key the node will recover from the token is the keystore that
        // just signed it, so decoding the token doubles as a codec round-trip
        // check before it leaves the machine.
        let signed_by = CapabilityGrant::from_token(&token)
            .map_err(|e| anyhow::anyhow!("the fresh token does not decode: {e}"))?
            .owner(&domain)
            .map_err(|e| {
                anyhow::anyhow!("re-recovering the owner from the fresh token failed: {e}")
            })?;
        let hosts = if self.any_host {
            Some(Hosts::Any)
        } else if self.hosts.is_empty() {
            None
        } else {
            Some(Hosts::Named(self.hosts.clone()))
        };
        let domain = terms_domain(deployment.chain_id, deployment.payment_pool);
        let registration = hosts
            .map(|hosts| {
                SignedTerms::sign(keystore, capability_hash, hosts, self.limits, &domain)
                    .context("sign the capability's terms")
                    .map(|terms| RegisterRequest {
                        capability: token.clone(),
                        terms,
                    })
            })
            .transpose()?;
        Ok(Issued {
            token,
            signed_by,
            registration,
        })
    }
}
