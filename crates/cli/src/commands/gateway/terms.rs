//! Capability terms: the record in which a pool owner states what a
//! capability registered on a gateway pays for.
//!
//! The terms are an EIP-712 record over the `PaymentPool` deployment the
//! capability spends on:
//!
//! ```text
//! CapabilityTerms(bytes32 capability,bool anyHost,string[] hosts,uint64[] maxBlobMb,uint64[] challengeAboveMb)
//! ```
//!
//! `capability` is the EIP-712 signing hash of the capability, the digest its
//! own signature is over. `anyHost` is true, with no `hosts`, for a capability that pays for any
//! request. Each size limit is an array of one value, or an empty one when
//! the terms set none: a `challengeAboveMb` of 0 asks for a challenge at every
//! cache miss, and an absent one takes the gateway's threshold.
//!
//! The domain is `decdn-capability-terms` version `1` with the chain id and
//! the `PaymentPool` as `verifyingContract`, so terms signed for one
//! deployment mean nothing on another. The signing hash covers every field of
//! the capability, so the terms bind to that capability alone: another one for
//! the same delegate key and pool, with another cap or expiry, needs terms of
//! its own. The gateway takes terms whose signature recovers the key that signed the
//! capability: the pool's on-chain owner or one of its issuers. Every node
//! paid with a capability can read its token, so the signature is what keeps
//! a token that is registered again under the terms its signer chose.
//!
//! On a public gateway, a capability whose terms name hosts pays only for the
//! requests on those hosts whose content one party chose: a custom host serves
//! what its domain's owner names in DNS, and a namespace host the bundle its
//! namespace's signed pointer names. A loopback gateway ignores the hosts: its
//! user holds the capabilities and can spend them through any client. `decdn
//! pool assign --host` and `--any-host` sign the terms with the keystore that
//! signs the capability.

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, Bytes, Signature};
use alloy::signers::SignerSync;
use alloy::sol_types::{SolStruct as _, eip712_domain};

use super::pointer::MalformedSignature;

// The Rust struct name is the EIP-712 type name, so it is `CapabilityTerms`
// verbatim.
mod sol_types {
    alloy::sol! {
        #[allow(non_snake_case, missing_debug_implementations)]
        struct CapabilityTerms {
            bytes32 capability;
            bool anyHost;
            string[] hosts;
            uint64[] maxBlobMb;
            uint64[] challengeAboveMb;
        }
    }
}

/// The EIP-712 domain terms are signed under, for the `PaymentPool` at
/// `payment_pool` on `chain_id`.
pub(crate) const fn terms_domain(chain_id: u64, payment_pool: Address) -> Eip712Domain {
    eip712_domain! {
        name: "decdn-capability-terms",
        version: "1",
        chain_id: chain_id,
        verifying_contract: payment_pool,
    }
}

/// The requests a capability pays for: `"any"` in JSON, or the list of its
/// hosts.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RawHosts", into = "RawHosts")]
pub(crate) enum Hosts {
    /// Any request.
    Any,
    /// The requests on these hosts, each a lowercase DNS name.
    Named(Vec<String>),
}

/// The JSON shape of [`Hosts`]: the word `"any"`, or a list of names.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum RawHosts {
    Word(String),
    Names(Vec<String>),
}

/// The word [`Hosts::Any`] is written as.
const ANY: &str = "any";

impl TryFrom<RawHosts> for Hosts {
    type Error = String;

    fn try_from(raw: RawHosts) -> Result<Self, String> {
        match raw {
            RawHosts::Word(word) if word == ANY => Ok(Self::Any),
            RawHosts::Word(word) => Err(format!(
                "\"hosts\" is \"{ANY}\" or a list of host names, not \"{word}\""
            )),
            RawHosts::Names(names) => Ok(Self::Named(names)),
        }
    }
}

impl From<Hosts> for RawHosts {
    fn from(hosts: Hosts) -> Self {
        match hosts {
            Hosts::Any => Self::Word(ANY.to_owned()),
            Hosts::Named(names) => Self::Names(names),
        }
    }
}

impl Hosts {
    /// The names, none for [`Hosts::Any`].
    pub(crate) fn names(&self) -> &[String] {
        match self {
            Self::Any => &[],
            Self::Named(names) => names,
        }
    }

    /// The names, or `None` for [`Hosts::Any`].
    pub(crate) fn into_names(self) -> Option<Vec<String>> {
        match self {
            Self::Any => None,
            Self::Named(names) => Some(names),
        }
    }
}

/// The size limits a capability's terms set, in MiB: the largest object it
/// pays for, and the largest it pays for a client with no clearance. `None`
/// takes the gateway's own bound.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Limits {
    /// The largest object the capability pays for; 1 or more.
    pub(crate) max_blob_mb: Option<u64>,
    /// The largest object the capability pays for a client with no
    /// clearance; `None` takes `--challenge-above-mb`.
    pub(crate) challenge_above_mb: Option<u64>,
}

/// The terms as `PUT /_capability` carries them beside the capability:
/// `{"hosts", "max_blob_mb"?, "challenge_above_mb"?, "signature"}`, with the
/// 65-byte `r‖s‖v` signature as `0x` hex. The signed capability hash comes from
/// the capability they are registered with.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SignedTerms {
    /// The requests the capability pays for.
    pub(crate) hosts: Hosts,
    /// The MiB of the largest object the capability pays for; 1 or more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_blob_mb: Option<u64>,
    /// The MiB above which the capability pays only for a client with a
    /// clearance; absent to take `--challenge-above-mb`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) challenge_above_mb: Option<u64>,
    /// The EIP-712 signature over the capability's signing hash and every
    /// other field, by the key that signed the capability.
    pub(crate) signature: Bytes,
}

/// Whether `host` is a host the terms can name: a lowercase DNS name of two
/// labels or more, with no port, no trailing dot and no wildcard.
pub(crate) fn is_host(host: &str) -> bool {
    super::custom_host::dns_name(host).is_some_and(|name| name == host)
}

/// The most hosts the terms of one capability name.
pub(crate) const MAX_HOSTS: usize = 16;

/// Whether `hosts` can be the named hosts of a capability's terms: at least
/// one and at most [`MAX_HOSTS`], each a [host name](is_host).
///
/// # Errors
///
/// The text that names what is wrong.
pub(crate) fn check_hosts(hosts: &[String]) -> Result<(), String> {
    if hosts.is_empty() {
        return Err("the terms name at least one host, or \"any\"".to_owned());
    }
    if hosts.len() > MAX_HOSTS {
        return Err(format!(
            "the terms name at most {MAX_HOSTS} hosts, not {}: sign another capability for the \
             others",
            hosts.len()
        ));
    }
    match hosts.iter().find(|host| !is_host(host)) {
        Some(bad) => Err(format!(
            "a host is a lowercase DNS name with no port, not {bad:?}"
        )),
        None => Ok(()),
    }
}

fn signing_hash(capability: B256, hosts: &Hosts, limits: Limits, domain: &Eip712Domain) -> B256 {
    sol_types::CapabilityTerms {
        capability,
        anyHost: matches!(hosts, Hosts::Any),
        hosts: hosts.names().to_vec(),
        maxBlobMb: limits.max_blob_mb.into_iter().collect(),
        challengeAboveMb: limits.challenge_above_mb.into_iter().collect(),
    }
    .eip712_signing_hash(domain)
}

impl SignedTerms {
    /// Sign the terms of the capability whose signing hash is `capability`,
    /// which pays for `hosts` within `limits`, with the capability's own
    /// signing key `owner` under `domain`.
    ///
    /// # Errors
    ///
    /// The signer's own error.
    pub(crate) fn sign<S: SignerSync>(
        owner: &S,
        capability: B256,
        hosts: Hosts,
        limits: Limits,
        domain: &Eip712Domain,
    ) -> Result<Self, alloy::signers::Error> {
        let hash = signing_hash(capability, &hosts, limits, domain);
        let signature = owner.sign_hash_sync(&hash)?;
        Ok(Self {
            hosts,
            max_blob_mb: limits.max_blob_mb,
            challenge_above_mb: limits.challenge_above_mb,
            signature: Bytes::from(signature.as_bytes().to_vec()),
        })
    }

    /// The size limits.
    pub(crate) const fn limits(&self) -> Limits {
        Limits {
            max_blob_mb: self.max_blob_mb,
            challenge_above_mb: self.challenge_above_mb,
        }
    }

    /// Whether the terms are well formed, signature aside.
    ///
    /// # Errors
    ///
    /// The text that names what is wrong.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.max_blob_mb == Some(0) {
            return Err("max_blob_mb is 1 or more".to_owned());
        }
        match &self.hosts {
            Hosts::Any => Ok(()),
            Hosts::Named(names) => check_hosts(names),
        }
    }

    /// The address that signed these terms under `domain` for the capability
    /// whose signing hash is `capability`.
    ///
    /// # Errors
    ///
    /// [`MalformedSignature`]: the bytes are no signature, or a high-`s` one.
    pub(crate) fn owner(
        &self,
        capability: B256,
        domain: &Eip712Domain,
    ) -> Result<Address, MalformedSignature> {
        let signature =
            Signature::try_from(self.signature.as_ref()).map_err(|_| MalformedSignature)?;
        if decdn_incentive::sig_canon::is_high_s(&signature) {
            return Err(MalformedSignature);
        }
        let hash = signing_hash(capability, &self.hosts, self.limits(), domain);
        signature
            .recover_address_from_prehash(&hash)
            .map_err(|_| MalformedSignature)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
