//! `dcap1:` — the transferable encoding of a
//! [`crate::capability::SignedCapability`], a spending grant from a pool.
//!
//! A pool's owner, or one of its issuers, delegates spend to a signer off-chain
//! (see [`crate::capability`]). To hand that grant to a delegated client, it
//! serializes the grant as a single copy-pasteable token. The client decodes the
//! token, reconstructs the [`SignedCapability`], and presents it to the serving
//! node, which registers the signer on its first on-chain redemption.
//!
//! The token is `dcap1:` followed by the base64url (no padding) of 133 bytes
//! (ADR 003 § Capability token (`dcap1:`)):
//!
//! | Offset | Length | Field |
//! |---|---|---|
//! | 0 | 32 | pool id |
//! | 32 | 20 | signer address |
//! | 52 | 8 | spending cap, big-endian |
//! | 60 | 8 | expiry, big-endian |
//! | 68 | 65 | signature of the owner or issuer, `r‖s‖v` |
//!
//! Every publisher writes this layout, in any language, so the decoder accepts
//! one encoding of a grant and its signature only: `v` is 27 or 28 and `s` is
//! low.
//!
//! The token is self-contained: it carries the four signed capability fields and
//! the raw EIP-712 signature over them. It does not name its chain or its
//! `PaymentPool`: the client's configuration does. It is NOT secret to the pool — anyone holding it can only
//! spend as the named `signer`, and only that signer's key can sign vouchers
//! under it.

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, Signature};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::capability::{Capability, CapabilityError, SignedCapability};

/// The `dcap1:` token prefix — a version tag, so an encoding change is a
/// visible break rather than a silent misdecode.
const TOKEN_PREFIX: &str = "dcap1:";

/// The length of a token's decoded payload.
const PAYLOAD_LEN: usize = 32 + 20 + 8 + 8 + 65;

/// A [`SignedCapability`] in its transferable, self-contained form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityGrant {
    /// The on-chain pool the grant draws from.
    pub pool_id: B256,
    /// The delegate voucher-signing key the grant authorizes.
    pub signer: Address,
    /// Cumulative spend ceiling (token base units) for `signer` under this
    /// grant. A `u64`, matching [`Capability::spending_cap`] and the
    /// `PaymentPool.spendingCap` on-chain width.
    pub spending_cap: u64,
    /// Unix-seconds expiry after which vouchers under this grant stop being
    /// redeemable.
    pub expiry: u64,
    /// The EIP-712 signature over the capability, from the pool's owner or one
    /// of its issuers.
    pub owner_signature: Signature,
}

/// Failure modes for decoding a `dcap1:` token.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum GrantError {
    /// The string does not start with the `dcap1:` prefix — not a delegation
    /// token (or a future/foreign version).
    #[error("not a dcap1 capability token (missing the `dcap1:` prefix)")]
    BadPrefix,
    /// The body is not canonical, unpadded base64url.
    #[error("capability token body is not valid base64url")]
    BadBase64,
    /// The body decodes to this many bytes, not 133: a truncated token, or one
    /// in another layout.
    #[error("capability token payload is {0} bytes, not {PAYLOAD_LEN}")]
    BadLength(usize),
    /// The signature's `v` is this byte, neither 27 nor 28.
    #[error("capability token signature has v = {0}, not 27 or 28")]
    BadRecoveryByte(u8),
    /// The signature's `s` is above half the group order. Its low-`s` twin is
    /// the form a token carries.
    #[error("capability token signature has a high s: write n - s and flip v")]
    HighS,
}

impl CapabilityGrant {
    /// Build a grant from an already-signed capability.
    #[must_use]
    pub const fn from_signed_capability(signed: &SignedCapability) -> Self {
        Self {
            pool_id: signed.capability.pool_id,
            signer: signed.capability.signer,
            spending_cap: signed.capability.spending_cap,
            expiry: signed.capability.expiry,
            owner_signature: signed.signature,
        }
    }

    /// Encode the grant as a `dcap1:` token. A high-`s` signature is written as
    /// its low-`s` twin, which recovers the same key, so [`Self::from_token`]
    /// accepts the token of every signature whose `s` is below the group order.
    #[must_use]
    pub fn to_token(&self) -> String {
        let signature = self
            .owner_signature
            .normalize_s()
            .unwrap_or(self.owner_signature);
        let mut payload = Vec::with_capacity(PAYLOAD_LEN);
        payload.extend_from_slice(self.pool_id.as_slice());
        payload.extend_from_slice(self.signer.as_slice());
        payload.extend_from_slice(&self.spending_cap.to_be_bytes());
        payload.extend_from_slice(&self.expiry.to_be_bytes());
        payload.extend_from_slice(&signature.as_bytes());
        format!("{TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(payload))
    }

    /// Decode a `dcap1:` token. It trims nothing, and it does not recover the
    /// key that signed: see [`Self::owner`].
    ///
    /// # Errors
    ///
    /// - [`GrantError::BadPrefix`] — the `dcap1:` prefix is absent.
    /// - [`GrantError::BadBase64`] — the body is not canonical base64url.
    /// - [`GrantError::BadLength`] — the body does not decode to 133 bytes.
    /// - [`GrantError::BadRecoveryByte`] — `v` is neither 27 nor 28.
    /// - [`GrantError::HighS`] — `s` is high.
    pub fn from_token(s: &str) -> Result<Self, GrantError> {
        let body = s.strip_prefix(TOKEN_PREFIX).ok_or(GrantError::BadPrefix)?;
        let payload = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|_| GrantError::BadBase64)?;
        let fields = || {
            let (pool_id, rest) = payload.split_first_chunk::<32>()?;
            let (signer, rest) = rest.split_first_chunk::<20>()?;
            let (spending_cap, rest) = rest.split_first_chunk::<8>()?;
            let (expiry, rest) = rest.split_first_chunk::<8>()?;
            let (r, rest) = rest.split_first_chunk::<32>()?;
            let (s, rest) = rest.split_first_chunk::<32>()?;
            let [v] = rest else { return None };
            Some((pool_id, signer, spending_cap, expiry, r, s, *v))
        };
        let (pool_id, signer, spending_cap, expiry, r, s, v) =
            fields().ok_or(GrantError::BadLength(payload.len()))?;
        let y_parity = match v {
            27 => false,
            28 => true,
            v => return Err(GrantError::BadRecoveryByte(v)),
        };
        let owner_signature = Signature::from_scalars_and_parity(r.into(), s.into(), y_parity);
        if crate::sig_canon::is_high_s(&owner_signature) {
            return Err(GrantError::HighS);
        }
        Ok(Self {
            pool_id: pool_id.into(),
            signer: signer.into(),
            spending_cap: u64::from_be_bytes(*spending_cap),
            expiry: u64::from_be_bytes(*expiry),
            owner_signature,
        })
    }

    /// The [`SignedCapability`] this grant carries, ready for
    /// `PoolContext::with_capability`.
    #[must_use]
    pub const fn to_signed_capability(&self) -> SignedCapability {
        SignedCapability {
            capability: Capability {
                signer: self.signer,
                spending_cap: self.spending_cap,
                pool_id: self.pool_id,
                expiry: self.expiry,
            },
            signature: self.owner_signature,
        }
    }

    /// Recover the key that signed this grant under `domain`: the pool's owner
    /// or one of its issuers, when the grant is valid. The caller checks which
    /// on-chain.
    ///
    /// # Errors
    ///
    /// [`CapabilityError::InvalidSignature`] — the signature is non-canonical
    /// (high-`s`) or unrecoverable.
    pub fn owner(&self, domain: &Eip712Domain) -> Result<Address, CapabilityError> {
        self.to_signed_capability().recover_owner(domain)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
