//! Epoch grants: an entitlement-driven key server for rotating-epoch content.
//!
//! A participant asks the publisher's [`KeyServer`] for the key of one epoch of
//! one object, naming its [`RecipientKey`]. The server asks its
//! [`Entitlement`], derives the [`EpochKey`] from the master key, wraps it to
//! the participant with HPKE (RFC 9180: base mode, DHKEM(X25519, HKDF-SHA256),
//! HKDF-SHA256, ChaCha20-Poly1305) and signs the result with Ed25519. The
//! participant checks the signature and unwraps the key with
//! [`Grant::open`], then opens the epoch with the ordinary
//! [`Opener`](crate::Opener).
//!
//! The application carries requests and grants and decides entitlement: this
//! module holds no transport and no storage.

use std::fmt;

use ed25519_dalek::Signer as _;
pub use ed25519_dalek::{Signature, SigningKey, VerifyingKey};
use hpke::aead::ChaCha20Poly1305;
use hpke::kdf::HkdfSha256;
use hpke::kem::X25519HkdfSha256;
use hpke::{Deserializable as _, Kem as _, OpModeR, OpModeS, Serializable as _};
use zeroize::{Zeroize as _, Zeroizing};

use crate::error::SealError;
use crate::key::{ContentId, EpochKey, MasterKey};

type Kem = X25519HkdfSha256;
type PublicKey = <Kem as hpke::Kem>::PublicKey;
type PrivateKey = <Kem as hpke::Kem>::PrivateKey;
type EncappedKey = <Kem as hpke::Kem>::EncappedKey;

const X25519_LEN: usize = 32;
/// The HPKE `info` of every grant.
const HPKE_INFO: &[u8] = b"decdn-seal grant";
/// The domain-separation prefix of the server's signature.
const SIGNATURE_DOMAIN: &[u8] = b"decdn-seal grant signature";

/// The AAD of the wrapped key and the body of the signature: the content id
/// (16 bytes) then the epoch (u64 LE).
const fn binding(content_id: &ContentId, epoch: u64) -> [u8; 24] {
    let mut out = [0u8; 24];
    let (id, epoch_bytes) = out.split_at_mut(content_id.0.len());
    id.copy_from_slice(&content_id.0);
    epoch_bytes.copy_from_slice(&epoch.to_le_bytes());
    out
}

/// The bytes the server signs: the domain prefix, the content id, the epoch
/// (u64 LE) and the wrapped key.
fn signed_message(content_id: &ContentId, epoch: u64, wrapped_key: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(SIGNATURE_DOMAIN.len() + 24 + wrapped_key.len());
    message.extend_from_slice(SIGNATURE_DOMAIN);
    message.extend_from_slice(&binding(content_id, epoch));
    message.extend_from_slice(wrapped_key);
    message
}

/// A participant's X25519 public key: the key a [`Grant`] is wrapped to and
/// the identity an [`Entitlement`] decides on.
#[derive(Clone, PartialEq, Eq)]
pub struct RecipientKey(PublicKey);

impl RecipientKey {
    /// The key from its 32 bytes.
    #[must_use]
    pub fn from_bytes(bytes: [u8; X25519_LEN]) -> Self {
        Self(x25519_from_bytes(&bytes))
    }

    /// The key's 32 bytes.
    #[must_use]
    pub fn to_bytes(&self) -> [u8; X25519_LEN] {
        let mut out = [0u8; X25519_LEN];
        self.0.write_exact(&mut out);
        out
    }
}

impl fmt::Debug for RecipientKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecipientKey(")?;
        self.to_bytes()
            .iter()
            .try_for_each(|byte| write!(f, "{byte:02x}"))?;
        write!(f, ")")
    }
}

/// A participant's X25519 secret key, which opens the grants wrapped to its
/// [`RecipientKey`]. The bytes are zeroed on drop and `Debug` omits them.
#[derive(Clone)]
pub struct RecipientSecret(PrivateKey);

impl RecipientSecret {
    /// A fresh random secret.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when the operating system's random source fails.
    pub fn generate() -> Result<Self, SealError> {
        let mut bytes = [0u8; X25519_LEN];
        getrandom::fill(&mut bytes).map_err(std::io::Error::other)?;
        let secret = Self::from_bytes(&bytes);
        bytes.zeroize();
        Ok(secret)
    }

    /// The secret from its 32 bytes. X25519 clamps them, so every value is a
    /// valid secret. The caller keeps ownership of `bytes` and zeroes them.
    #[must_use]
    pub fn from_bytes(bytes: &[u8; X25519_LEN]) -> Self {
        Self(x25519_from_bytes(bytes))
    }

    /// The secret's 32 bytes (clamped), for the participant to store. The
    /// returned bytes are zeroed on drop.
    #[must_use]
    pub fn to_bytes(&self) -> Zeroizing<[u8; X25519_LEN]> {
        let mut out = Zeroizing::new([0u8; X25519_LEN]);
        self.0.write_exact(out.as_mut_slice());
        out
    }

    /// The public key grants to this participant are wrapped to.
    #[must_use]
    pub fn public(&self) -> RecipientKey {
        RecipientKey(Kem::sk_to_pk(&self.0))
    }
}

impl fmt::Debug for RecipientSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecipientSecret(..)")
    }
}

/// An X25519 key from exactly 32 bytes.
fn x25519_from_bytes<K: hpke::Deserializable>(bytes: &[u8; X25519_LEN]) -> K {
    #[expect(
        clippy::expect_used,
        reason = "an X25519 key decodes from any 32 bytes; only the length is checked"
    )]
    K::from_bytes(bytes).expect("an X25519 key is 32 bytes")
}

/// Decides whether a participant may hold the key of one epoch of one object.
/// The application implements it over its own records: subscriptions,
/// payments, an allow list.
pub trait Entitlement {
    /// Whether `participant` may hold the key of `epoch` of `content_id`.
    fn allows(&self, participant: &RecipientKey, content_id: &ContentId, epoch: u64) -> bool;
}

/// A participant's request for the key of one epoch of one object.
#[derive(Clone, Debug)]
pub struct GrantRequest {
    /// The participant, which the key is wrapped to.
    pub participant: RecipientKey,
    /// The object.
    pub content_id: ContentId,
    /// The epoch.
    pub epoch: u64,
}

/// An epoch key wrapped to one participant and signed by the key server.
///
/// It names no participant: two grants of one epoch to one participant differ
/// byte for byte, because each wrap draws a fresh HPKE ephemeral key.
#[derive(Clone, Debug)]
pub struct Grant {
    /// The epoch the wrapped key opens.
    pub epoch: u64,
    /// The HPKE encapsulated key (32 bytes) followed by the sealed epoch key
    /// (32 bytes plus a 16-byte tag). The HPKE AAD is the content id followed
    /// by the epoch (u64 LE).
    pub wrapped_key: Vec<u8>,
    /// The server's Ed25519 signature over `"decdn-seal grant signature"`, the
    /// content id, the epoch (u64 LE) and `wrapped_key`.
    pub signature: Signature,
}

impl Grant {
    /// Verifies the server's signature, then unwraps the epoch key with the
    /// participant's secret.
    ///
    /// # Errors
    ///
    /// - [`GrantError::BadSignature`] when the signature does not verify under
    ///   `server` for `content_id`, this epoch and this wrapped key.
    /// - [`GrantError::Unwrap`] when the wrapped key is malformed or was
    ///   wrapped to another participant.
    pub fn open(
        &self,
        me: &RecipientSecret,
        server: &VerifyingKey,
        content_id: &ContentId,
    ) -> Result<EpochKey, GrantError> {
        server
            .verify_strict(
                &signed_message(content_id, self.epoch, &self.wrapped_key),
                &self.signature,
            )
            .map_err(|_| GrantError::BadSignature)?;
        let (encapped, sealed) = self
            .wrapped_key
            .split_at_checked(X25519_LEN)
            .ok_or(GrantError::Unwrap)?;
        let encapped = EncappedKey::from_bytes(encapped).map_err(|_| GrantError::Unwrap)?;
        let mut opened = hpke::single_shot_open::<ChaCha20Poly1305, HkdfSha256, Kem>(
            &OpModeR::Base,
            &me.0,
            &encapped,
            HPKE_INFO,
            sealed,
            &binding(content_id, self.epoch),
        )
        .map_err(|_| GrantError::Unwrap)?;
        let key = <[u8; 32]>::try_from(opened.as_slice()).map_err(|_| GrantError::Unwrap);
        opened.zeroize();
        Ok(EpochKey::from_raw(self.epoch, key?))
    }
}

/// A failure to issue or open a grant.
#[derive(Debug, thiserror::Error)]
pub enum GrantError {
    /// The entitlement refuses the participant this epoch of this object.
    #[error("participant is not entitled to this epoch")]
    NotEntitled,
    /// The participant's key is a low-order X25519 point, which no grant can
    /// be wrapped to.
    #[error("participant key cannot receive a grant")]
    BadRecipient,
    /// The signature does not verify under the server's key.
    #[error("grant signature does not verify")]
    BadSignature,
    /// The wrapped key is malformed or does not open with the participant's
    /// secret.
    #[error("grant does not unwrap for this participant")]
    Unwrap,
}

/// The publisher's key server for rotating-epoch content.
///
/// It answers a [`GrantRequest`] that its [`Entitlement`] allows with a
/// [`Grant`]: the epoch key, derived from the master key, wrapped to the
/// participant and signed by the server. It keeps no state between requests,
/// so a server restarted with the same master key issues grants for the same
/// epoch keys.
///
/// Revocation works one epoch at a time. A participant who holds an epoch key
/// keeps that epoch: refusing it later withholds the following epochs only. The
/// epoch length (`epoch_chunks` at seal time) is therefore the revocation
/// window.
pub struct KeyServer<E: Entitlement> {
    master: MasterKey,
    signer: SigningKey,
    entitlement: E,
}

impl<E: Entitlement> KeyServer<E> {
    /// A server that derives epoch keys from `master`, signs grants with
    /// `signer` and asks `entitlement` before each grant.
    #[must_use]
    pub const fn new(master: MasterKey, signer: SigningKey, entitlement: E) -> Self {
        Self {
            master,
            signer,
            entitlement,
        }
    }

    /// The grant of `req.epoch` of `req.content_id` to `req.participant`.
    ///
    /// # Errors
    ///
    /// - [`GrantError::NotEntitled`] when the entitlement refuses the request.
    /// - [`GrantError::BadRecipient`] when the participant key is a low-order
    ///   point.
    ///
    /// # Panics
    ///
    /// Panics when the operating system's random source fails while drawing
    /// the HPKE ephemeral key.
    pub fn grant(&self, req: &GrantRequest) -> Result<Grant, GrantError> {
        if !self
            .entitlement
            .allows(&req.participant, &req.content_id, req.epoch)
        {
            return Err(GrantError::NotEntitled);
        }
        let key = self.master.epoch_key(&req.content_id, req.epoch);
        let (encapped, sealed) = hpke::single_shot_seal::<ChaCha20Poly1305, HkdfSha256, Kem>(
            &OpModeS::Base,
            &req.participant.0,
            HPKE_INFO,
            key.as_bytes(),
            &binding(&req.content_id, req.epoch),
        )
        .map_err(|_| GrantError::BadRecipient)?;
        let mut wrapped_key = Vec::with_capacity(X25519_LEN + sealed.len());
        wrapped_key.extend_from_slice(&encapped.to_bytes());
        wrapped_key.extend_from_slice(&sealed);
        let signature = self
            .signer
            .sign(&signed_message(&req.content_id, req.epoch, &wrapped_key));
        Ok(Grant {
            epoch: req.epoch,
            wrapped_key,
            signature,
        })
    }
}

impl<E: Entitlement> fmt::Debug for KeyServer<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyServer")
            .field("verifying_key", &self.signer.verifying_key())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
mod tests;
