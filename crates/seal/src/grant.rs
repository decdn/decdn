//! Epoch grants: an entitlement-driven key server for sealed blobs.
//!
//! A participant asks the publisher's [`KeyServer`] for the key of one epoch of
//! one object, naming its [`RecipientKey`]. The server asks its
//! [`Entitlement`], derives the [`EpochKey`] from the master key, wraps it to
//! the participant with HPKE (RFC 9180 base mode with the X-Wing hybrid KEM,
//! X25519 + ML-KEM-768, then HKDF-SHA256 and ChaCha20-Poly1305) and signs the
//! result with both Ed25519 and ML-DSA-44 (FIPS 204). The participant checks
//! both signatures and unwraps the key with [`Grant::open`], then opens the
//! epoch with the ordinary [`Opener`](crate::Opener).
//!
//! Each public-key step pairs a classical half with a post-quantum half, and a
//! grant needs both: an attacker has to break X25519 and ML-KEM to read a
//! recorded grant, and Ed25519 and ML-DSA to forge one.
//!
//! The application carries requests and grants and decides entitlement: this
//! module holds no transport and no storage.

use std::fmt;
use std::hash::{Hash, Hasher};

use ed25519_dalek::Signer as _;
use hkdf::Hkdf;
use hpke::aead::ChaCha20Poly1305;
use hpke::kdf::HkdfSha256;
use hpke::kem::XWing;
use hpke::{Deserializable as _, Kem as _, OpModeR, OpModeS, Serializable as _};
use ml_dsa::MlDsa44;
use ml_dsa::signature::{Keypair as _, Verifier as _};
use rand::SeedableRng as _;
use rand::rngs::StdRng;
use sha2::Sha256;
use zeroize::{Zeroize as _, Zeroizing};

use crate::error::SealError;
use crate::key::{ContentId, EpochKey, MasterKey};

type Kem = XWing;
type PublicKey = <Kem as hpke::Kem>::PublicKey;
type PrivateKey = <Kem as hpke::Kem>::PrivateKey;
type EncappedKey = <Kem as hpke::Kem>::EncappedKey;

/// The length of a participant's secret: an X-Wing seed.
const SECRET_LEN: usize = 32;
/// The length of a participant's public key: an X-Wing encapsulation key.
pub const RECIPIENT_KEY_LEN: usize = 1216;
/// The length of the HPKE encapsulated key at the front of a wrapped key.
const ENCAPPED_LEN: usize = 1120;
/// The length of a server key's seed.
const SEED_LEN: usize = 32;
const ED25519_PUBLIC_LEN: usize = 32;
const ED25519_SIGNATURE_LEN: usize = 64;
const ML_DSA_PUBLIC_LEN: usize = 1312;
const ML_DSA_SIGNATURE_LEN: usize = 2420;
/// The length of a [`ServerVerifyingKey`]: Ed25519 then ML-DSA-44.
pub const SERVER_KEY_LEN: usize = ED25519_PUBLIC_LEN + ML_DSA_PUBLIC_LEN;
/// The length of a [`GrantSignature`]: Ed25519 then ML-DSA-44.
pub const GRANT_SIGNATURE_LEN: usize = ED25519_SIGNATURE_LEN + ML_DSA_SIGNATURE_LEN;
/// The length of a content id in a request.
const CONTENT_ID_LEN: usize = 16;
/// The length of a [`Grant`]'s wrapped key: the HPKE encapsulated key, then the
/// sealed 32-byte epoch key and its 16-byte tag.
pub const WRAPPED_KEY_LEN: usize = ENCAPPED_LEN + 32 + 16;
/// The length of an encoded [`Grant`]: the epoch, the wrapped key, then the
/// signature.
pub const GRANT_LEN: usize = 8 + WRAPPED_KEY_LEN + GRANT_SIGNATURE_LEN;
/// The length of an encoded [`GrantRequest`]: the participant's key, the
/// content id, then the epoch.
pub const GRANT_REQUEST_LEN: usize = RECIPIENT_KEY_LEN + CONTENT_ID_LEN + 8;

/// The HPKE `info` of every grant.
const HPKE_INFO: &[u8] = b"decdn-seal grant";
/// The domain-separation prefix of the server's signatures.
const SIGNATURE_DOMAIN: &[u8] = b"decdn-seal grant signature";
/// The HKDF `info` that derives the Ed25519 key from a server seed.
const ED25519_SEED_INFO: &[u8] = b"decdn-seal server key ed25519";
/// The HKDF `info` that derives the ML-DSA-44 key from a server seed.
const ML_DSA_SEED_INFO: &[u8] = b"decdn-seal server key ml-dsa-44";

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

/// Writes the first `bytes` bytes of `key` in hex, then `..`.
fn hex_prefix(f: &mut fmt::Formatter<'_>, key: &[u8], bytes: usize) -> fmt::Result {
    key.iter()
        .take(bytes)
        .try_for_each(|byte| write!(f, "{byte:02x}"))?;
    f.write_str("..")
}

/// A participant's X-Wing public key: the key a [`Grant`] is wrapped to and
/// the identity an [`Entitlement`] decides on.
#[derive(Clone, PartialEq, Eq)]
pub struct RecipientKey(PublicKey);

impl RecipientKey {
    /// The key from its [`RECIPIENT_KEY_LEN`] bytes.
    ///
    /// # Errors
    ///
    /// Returns [`GrantError::BadRecipient`] when `bytes` has the wrong length
    /// or does not encode a valid X-Wing public key.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GrantError> {
        PublicKey::from_bytes(bytes)
            .map(Self)
            .map_err(|_| GrantError::BadRecipient)
    }

    /// The key's [`RECIPIENT_KEY_LEN`] bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.to_bytes().to_vec()
    }
}

impl Hash for RecipientKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.to_bytes().hash(state);
    }
}

impl fmt::Debug for RecipientKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecipientKey(")?;
        hex_prefix(f, &self.to_bytes(), 8)?;
        f.write_str(")")
    }
}

/// A participant's X-Wing secret key, which opens the grants wrapped to its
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
        let mut bytes = Zeroizing::new([0u8; SECRET_LEN]);
        getrandom::fill(bytes.as_mut_slice()).map_err(std::io::Error::other)?;
        Ok(Self::from_bytes(&bytes))
    }

    /// The secret from its 32-byte seed. Every 32-byte value is a valid
    /// seed. The caller keeps ownership of `bytes` and zeroes them.
    #[must_use]
    pub fn from_bytes(bytes: &[u8; SECRET_LEN]) -> Self {
        #[expect(
            clippy::expect_used,
            reason = "an X-Wing secret decodes from any 32 bytes; only the length is checked"
        )]
        Self(PrivateKey::from_bytes(bytes).expect("an X-Wing secret is 32 bytes"))
    }

    /// The secret's 32-byte seed, for the participant to store. The returned
    /// bytes are zeroed on drop.
    #[must_use]
    pub fn to_bytes(&self) -> Zeroizing<[u8; SECRET_LEN]> {
        let mut out = Zeroizing::new([0u8; SECRET_LEN]);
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

/// The key server's signing key: an Ed25519 key and an ML-DSA-44 key, both
/// derived from one 32-byte seed with HKDF-SHA256. The seed is zeroed on drop
/// and `Debug` omits it.
pub struct ServerKey {
    seed: Zeroizing<[u8; SEED_LEN]>,
    ed25519: ed25519_dalek::SigningKey,
    ml_dsa: ml_dsa::SigningKey<MlDsa44>,
}

impl ServerKey {
    /// A fresh random key.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when the operating system's random source fails.
    pub fn generate() -> Result<Self, SealError> {
        let mut seed = Zeroizing::new([0u8; SEED_LEN]);
        getrandom::fill(seed.as_mut_slice()).map_err(std::io::Error::other)?;
        Ok(Self::from_seed(&seed))
    }

    /// The key from its 32-byte seed. Every 32-byte value is a valid seed.
    /// The caller keeps ownership of `seed` and zeroes it.
    #[must_use]
    pub fn from_seed(seed: &[u8; SEED_LEN]) -> Self {
        let ed25519_seed = derive_seed(seed, ED25519_SEED_INFO);
        let mut ml_dsa_seed = ml_dsa::B32::from(*derive_seed(seed, ML_DSA_SEED_INFO));
        let ml_dsa = ml_dsa::SigningKey::from_seed(&ml_dsa_seed);
        ml_dsa_seed.zeroize();
        Self {
            seed: Zeroizing::new(*seed),
            ed25519: ed25519_dalek::SigningKey::from_bytes(&ed25519_seed),
            ml_dsa,
        }
    }

    /// The key's 32-byte seed, for the publisher to store. The returned bytes
    /// are zeroed on drop.
    #[must_use]
    pub fn to_seed(&self) -> Zeroizing<[u8; SEED_LEN]> {
        self.seed.clone()
    }

    /// The public half, which participants check grants against.
    #[must_use]
    pub fn verifying_key(&self) -> ServerVerifyingKey {
        ServerVerifyingKey {
            ed25519: self.ed25519.verifying_key(),
            ml_dsa: self.ml_dsa.verifying_key(),
        }
    }

    fn sign(&self, message: &[u8]) -> GrantSignature {
        GrantSignature {
            ed25519: self.ed25519.sign(message),
            ml_dsa: self.ml_dsa.sign(message),
        }
    }
}

impl fmt::Debug for ServerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerKey(..)")
    }
}

/// One 32-byte key seed from a server seed, separated by `info`.
fn derive_seed(seed: &[u8; SEED_LEN], info: &[u8]) -> Zeroizing<[u8; SEED_LEN]> {
    let mut out = Zeroizing::new([0u8; SEED_LEN]);
    #[expect(
        clippy::expect_used,
        reason = "a 32-byte HKDF-SHA256 output never exceeds the expand limit"
    )]
    Hkdf::<Sha256>::new(None, seed)
        .expand(info, out.as_mut_slice())
        .expect("32 bytes is within the HKDF-SHA256 output limit");
    out
}

/// The key server's public key: an Ed25519 key then an ML-DSA-44 key.
#[derive(Clone)]
pub struct ServerVerifyingKey {
    ed25519: ed25519_dalek::VerifyingKey,
    ml_dsa: ml_dsa::VerifyingKey<MlDsa44>,
}

impl ServerVerifyingKey {
    /// The key from its [`SERVER_KEY_LEN`] bytes: the Ed25519 key (32 bytes)
    /// then the ML-DSA-44 key (1312 bytes).
    ///
    /// # Errors
    ///
    /// Returns [`GrantError::BadServerKey`] when `bytes` has the wrong length
    /// or its Ed25519 half is not a valid point.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GrantError> {
        let (ed25519, ml_dsa) = bytes
            .split_first_chunk::<ED25519_PUBLIC_LEN>()
            .ok_or(GrantError::BadServerKey)?;
        let ed25519 = ed25519_dalek::VerifyingKey::from_bytes(ed25519)
            .map_err(|_| GrantError::BadServerKey)?;
        let ml_dsa = ml_dsa::EncodedVerifyingKey::<MlDsa44>::try_from(ml_dsa)
            .map_err(|_| GrantError::BadServerKey)?;
        Ok(Self {
            ed25519,
            ml_dsa: ml_dsa::VerifyingKey::decode(&ml_dsa),
        })
    }

    /// The key's [`SERVER_KEY_LEN`] bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(SERVER_KEY_LEN);
        out.extend_from_slice(self.ed25519.as_bytes());
        out.extend_from_slice(&self.ml_dsa.encode());
        out
    }

    /// Whether both halves of `signature` verify over `message`.
    fn verify(&self, message: &[u8], signature: &GrantSignature) -> bool {
        self.ed25519
            .verify_strict(message, &signature.ed25519)
            .is_ok()
            && self.ml_dsa.verify(message, &signature.ml_dsa).is_ok()
    }
}

impl PartialEq for ServerVerifyingKey {
    fn eq(&self, other: &Self) -> bool {
        self.to_bytes() == other.to_bytes()
    }
}

impl Eq for ServerVerifyingKey {}

impl fmt::Debug for ServerVerifyingKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServerVerifyingKey(")?;
        hex_prefix(f, self.ed25519.as_bytes(), 8)?;
        f.write_str(")")
    }
}

/// The key server's signature over a grant: an Ed25519 signature then an
/// ML-DSA-44 signature, over the same message. A grant opens only when both
/// verify.
#[derive(Clone, Debug, PartialEq)]
pub struct GrantSignature {
    ed25519: ed25519_dalek::Signature,
    ml_dsa: ml_dsa::Signature<MlDsa44>,
}

impl GrantSignature {
    /// The signature from its [`GRANT_SIGNATURE_LEN`] bytes: the Ed25519
    /// signature (64 bytes) then the ML-DSA-44 signature (2420 bytes).
    ///
    /// # Errors
    ///
    /// Returns [`GrantError::BadSignature`] when `bytes` has the wrong length
    /// or its ML-DSA-44 half is malformed.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GrantError> {
        let (ed25519, ml_dsa) = bytes
            .split_first_chunk::<ED25519_SIGNATURE_LEN>()
            .ok_or(GrantError::BadSignature)?;
        let ml_dsa = ml_dsa::EncodedSignature::<MlDsa44>::try_from(ml_dsa)
            .map_err(|_| GrantError::BadSignature)?;
        Ok(Self {
            ed25519: ed25519_dalek::Signature::from_bytes(ed25519),
            ml_dsa: ml_dsa::Signature::decode(&ml_dsa).ok_or(GrantError::BadSignature)?,
        })
    }

    /// The signature's [`GRANT_SIGNATURE_LEN`] bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(GRANT_SIGNATURE_LEN);
        out.extend_from_slice(&self.ed25519.to_bytes());
        out.extend_from_slice(&self.ml_dsa.encode());
        out
    }
}

/// The error an [`Entitlement`] fails with when it cannot decide, such as a
/// database error.
pub type EntitlementError = Box<dyn std::error::Error + Send + Sync>;

/// Decides whether a participant may hold the key of one epoch of one object.
/// The application implements it over its own records: subscriptions,
/// payments, an allow list.
pub trait Entitlement {
    /// Whether `participant` may hold the key of `epoch` of `content_id`.
    ///
    /// A request is not authenticated: anyone can name any participant. Only
    /// that participant's secret opens the grant.
    ///
    /// # Errors
    ///
    /// An [`EntitlementError`] when it cannot decide. The request then fails
    /// with [`GrantError::Entitlement`], apart from a refusal.
    fn allows(
        &self,
        participant: &RecipientKey,
        content_id: &ContentId,
        epoch: u64,
    ) -> Result<bool, EntitlementError>;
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
/// byte for byte, because each wrap draws fresh HPKE encapsulation randomness.
#[derive(Clone, Debug)]
pub struct Grant {
    /// The epoch the wrapped key opens.
    pub epoch: u64,
    /// The HPKE encapsulated key (1120 bytes) followed by the sealed epoch key
    /// (32 bytes plus a 16-byte tag). The HPKE AAD is the content id followed
    /// by the epoch (u64 LE).
    pub wrapped_key: [u8; WRAPPED_KEY_LEN],
    /// The server's Ed25519 and ML-DSA-44 signatures, each over
    /// `"decdn-seal grant signature"`, the content id, the epoch (u64 LE) and
    /// `wrapped_key`.
    pub signature: GrantSignature,
}

impl Grant {
    /// Verifies both of the server's signatures, then unwraps the epoch key
    /// with the participant's secret.
    ///
    /// # Errors
    ///
    /// - [`GrantError::BadSignature`] when either signature does not verify
    ///   under `server` for `content_id`, this epoch and this wrapped key.
    /// - [`GrantError::Unwrap`] when the wrapped key is malformed or was
    ///   wrapped to another participant.
    pub fn open(
        &self,
        me: &RecipientSecret,
        server: &ServerVerifyingKey,
        content_id: &ContentId,
    ) -> Result<EpochKey, GrantError> {
        if !server.verify(
            &signed_message(content_id, self.epoch, &self.wrapped_key),
            &self.signature,
        ) {
            return Err(GrantError::BadSignature);
        }
        let (encapped, sealed) = self
            .wrapped_key
            .split_at_checked(ENCAPPED_LEN)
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
        Ok(EpochKey::from_raw(*content_id, self.epoch, key?))
    }

    /// The grant from its [`GRANT_LEN`] bytes: the epoch (u64 LE), the
    /// wrapped key (1168 bytes), then the signature ([`GRANT_SIGNATURE_LEN`]
    /// bytes).
    ///
    /// # Errors
    ///
    /// Returns [`GrantError::BadGrant`] when `bytes` has the wrong length, and
    /// [`GrantError::BadSignature`] when the signature is malformed. A
    /// well-formed grant can still fail [`open`](Self::open).
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GrantError> {
        if bytes.len() != GRANT_LEN {
            return Err(GrantError::BadGrant);
        }
        let (epoch, rest) = bytes.split_first_chunk::<8>().ok_or(GrantError::BadGrant)?;
        let (wrapped_key, signature) = rest
            .split_at_checked(WRAPPED_KEY_LEN)
            .ok_or(GrantError::BadGrant)?;
        Ok(Self {
            epoch: u64::from_le_bytes(*epoch),
            wrapped_key: wrapped_key.try_into().map_err(|_| GrantError::BadGrant)?,
            signature: GrantSignature::from_bytes(signature)?,
        })
    }

    /// The grant's [`GRANT_LEN`] bytes, as [`from_bytes`](Self::from_bytes)
    /// reads them.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(GRANT_LEN);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.wrapped_key);
        out.extend_from_slice(&self.signature.to_bytes());
        out
    }
}

impl GrantRequest {
    /// The request from its [`GRANT_REQUEST_LEN`] bytes: the participant's
    /// key ([`RECIPIENT_KEY_LEN`] bytes), the content id (16 bytes), then the
    /// epoch (u64 LE).
    ///
    /// # Errors
    ///
    /// Returns [`GrantError::BadRequest`] when `bytes` has the wrong length,
    /// and [`GrantError::BadRecipient`] when the participant's key is
    /// malformed.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GrantError> {
        if bytes.len() != GRANT_REQUEST_LEN {
            return Err(GrantError::BadRequest);
        }
        let (participant, rest) = bytes
            .split_at_checked(RECIPIENT_KEY_LEN)
            .ok_or(GrantError::BadRequest)?;
        let (content_id, epoch) = rest
            .split_first_chunk::<CONTENT_ID_LEN>()
            .ok_or(GrantError::BadRequest)?;
        let epoch = <[u8; 8]>::try_from(epoch).map_err(|_| GrantError::BadRequest)?;
        Ok(Self {
            participant: RecipientKey::from_bytes(participant)?,
            content_id: ContentId(*content_id),
            epoch: u64::from_le_bytes(epoch),
        })
    }

    /// The request's [`GRANT_REQUEST_LEN`] bytes, as
    /// [`from_bytes`](Self::from_bytes) reads them.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(GRANT_REQUEST_LEN);
        out.extend_from_slice(&self.participant.to_bytes());
        out.extend_from_slice(&self.content_id.0);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out
    }
}

/// A failure to issue or open a grant.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GrantError {
    /// The entitlement refuses the participant this epoch of this object.
    #[error("participant is not entitled to this epoch")]
    NotEntitled,
    /// The entitlement cannot decide.
    #[error("entitlement check failed")]
    Entitlement(#[source] EntitlementError),
    /// The operating system's random source failed.
    #[error("random source failed")]
    Random(#[source] std::io::Error),
    /// The participant's key is not a valid X-Wing public key, or HPKE cannot
    /// wrap a key to it.
    #[error("participant key cannot receive a grant")]
    BadRecipient,
    /// The bytes do not encode a key server's public key.
    #[error("malformed key server public key")]
    BadServerKey,
    /// A signature is malformed or does not verify under the server's key.
    #[error("grant signature does not verify")]
    BadSignature,
    /// The wrapped key is malformed or does not open with the participant's
    /// secret.
    #[error("grant does not unwrap for this participant")]
    Unwrap,
    /// The bytes do not encode a grant.
    #[error("malformed grant")]
    BadGrant,
    /// The bytes do not encode a grant request.
    #[error("malformed grant request")]
    BadRequest,
}

/// The publisher's key server.
///
/// It answers a [`GrantRequest`] that its [`Entitlement`] allows with a
/// [`Grant`]: the epoch key, derived from the master key, wrapped to the
/// participant and signed by the server. It keeps no state between requests,
/// so a server restarted with the same master key issues grants for the same
/// epoch keys.
///
/// An epoch is a fixed run of one object's chunks, not a span of time, and a
/// participant can ask for every epoch its entitlement allows at once. A
/// participant who holds an epoch key keeps that epoch: refusing it later
/// withholds only the epochs whose keys it does not hold. The epoch length
/// (`epoch_chunks` at seal time) is the smallest part of an object the server
/// can withhold.
///
/// # Example
///
/// The participant sends a [`GrantRequest`], the server answers with a
/// [`Grant`], and the participant opens it into an epoch key. Both messages
/// cross the wire as their fixed-length bytes.
///
/// ```
/// use decdn_seal::{
///     ContentId, Entitlement, EntitlementError, Grant, GrantRequest, KeyServer, KeySet, MasterKey,
///     RecipientKey, RecipientSecret, ServerKey,
/// };
///
/// /// Every participant may read every epoch: a stand-in for a subscription
/// /// check.
/// struct Everyone;
///
/// impl Entitlement for Everyone {
///     fn allows(
///         &self,
///         _: &RecipientKey,
///         _: &ContentId,
///         _: u64,
///     ) -> Result<bool, EntitlementError> {
///         Ok(true)
///     }
/// }
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let master = MasterKey::generate()?;
/// let blob = decdn_seal::seal(&master, 0, b"licensed bytes")?;
/// let content_id = decdn_seal::Header::decode(&blob)?.content_id;
///
/// // The publisher runs the server and publishes its verifying key.
/// let signer = ServerKey::generate()?;
/// let server_public = signer.verifying_key();
/// let server = KeyServer::new(master, signer, Everyone);
///
/// // The participant asks for epoch 0.
/// let me = RecipientSecret::generate()?;
/// let request = GrantRequest { participant: me.public(), content_id, epoch: 0 };
/// let request_bytes = request.to_bytes();
///
/// // The server answers.
/// let grant_bytes = server.grant(&GrantRequest::from_bytes(&request_bytes)?)?.to_bytes();
///
/// // The participant checks both signatures, unwraps the key and opens the blob.
/// let key = Grant::from_bytes(&grant_bytes)?.open(&me, &server_public, &content_id)?;
/// let plaintext = decdn_seal::open(&KeySet::new().with_epoch_key(key), &blob)?;
/// assert_eq!(plaintext, b"licensed bytes");
/// # Ok(())
/// # }
/// ```
pub struct KeyServer<E: Entitlement> {
    master: MasterKey,
    signer: ServerKey,
    entitlement: E,
}

impl<E: Entitlement> KeyServer<E> {
    /// A server that derives epoch keys from `master`, signs grants with
    /// `signer` and asks `entitlement` before each grant.
    #[must_use]
    pub const fn new(master: MasterKey, signer: ServerKey, entitlement: E) -> Self {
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
    /// - [`GrantError::NotEntitled`] when the entitlement refuses the request,
    ///   and [`GrantError::Entitlement`] when it cannot decide.
    /// - [`GrantError::Random`] when the operating system's random source fails.
    /// - [`GrantError::BadRecipient`] when HPKE cannot wrap a key to the
    ///   participant key.
    pub fn grant(&self, req: &GrantRequest) -> Result<Grant, GrantError> {
        let allowed = self
            .entitlement
            .allows(&req.participant, &req.content_id, req.epoch)
            .map_err(GrantError::Entitlement)?;
        if !allowed {
            return Err(GrantError::NotEntitled);
        }
        let key = self.master.epoch_key(&req.content_id, req.epoch);
        // HPKE draws from an infallible generator, so the one fallible read of
        // the operating system's random source is the generator's seed.
        let mut seed = Zeroizing::new([0u8; SEED_LEN]);
        getrandom::fill(seed.as_mut_slice())
            .map_err(|err| GrantError::Random(std::io::Error::other(err)))?;
        let (encapped, sealed) =
            hpke::single_shot_seal_with_rng::<ChaCha20Poly1305, HkdfSha256, Kem>(
                &OpModeS::Base,
                &req.participant.0,
                HPKE_INFO,
                key.as_bytes(),
                &binding(&req.content_id, req.epoch),
                &mut StdRng::from_seed(*seed),
            )
            .map_err(|_| GrantError::BadRecipient)?;
        let wrapped_key: [u8; WRAPPED_KEY_LEN] = [encapped.to_bytes().as_slice(), &sealed]
            .concat()
            .try_into()
            .map_err(|_| GrantError::BadRecipient)?;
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
