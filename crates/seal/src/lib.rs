//! The deCDN sealed-blob format.
//!
//! A sealed blob is a 26-byte [`Header`] followed by chunks of
//! ChaCha20-Poly1305 ciphertext. Every chunk carries [`CHUNK_PLAINTEXT`] bytes
//! of plaintext except the last, and a 16-byte tag ([`TAG_LEN`]). A run of
//! chunks forms an epoch; each epoch has its own key.
//!
//! | Area | Types |
//! |---|---|
//! | Keys | [`MasterKey`] (publisher-held), [`EpochKey`] (opens one epoch of one object), [`ContentId`] |
//! | Layout | [`Header`], [`Layout`], and the size constants |
//! | Errors | [`SealError`] |
//! | Grants (feature `grant`) | `KeyServer`, `Entitlement`, `GrantRequest`, `Grant`, `RecipientKey`, `RecipientSecret`, `GrantError` |
//!
//! The master key and a random per-object [`ContentId`] derive each epoch key,
//! so every epoch key is unique to its object. That uniqueness makes the
//! chunk-index nonce safe. This crate depends on no other `decdn-*` crate and
//! on no async runtime or network stack.
//!
//! The `grant` feature adds the publisher's key server for rotating-epoch
//! content: it answers an entitled participant with an epoch key wrapped to
//! that participant (HPKE) and signed by the server (Ed25519).

mod error;
mod format;
#[cfg(feature = "grant")]
mod grant;
mod key;
mod open;
mod seal;

pub use error::SealError;
pub use format::{CHUNK_PLAINTEXT, HEADER_LEN, Header, Layout, TAG_LEN};
#[cfg(feature = "grant")]
pub use grant::{
    Entitlement, Grant, GrantError, GrantRequest, KeyServer, RecipientKey, RecipientSecret,
    Signature, SigningKey, VerifyingKey,
};
pub use key::{ContentId, EpochKey, MasterKey};
pub use open::{Opener, open};
pub use seal::{SealWriter, seal};
