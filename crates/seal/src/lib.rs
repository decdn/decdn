//! The deCDN sealed-blob format.
//!
//! A sealed blob is a 26-byte [`Header`] followed by chunks of
//! ChaCha20-Poly1305 ciphertext. Every chunk carries [`CHUNK_PLAINTEXT`] bytes
//! of plaintext except the last, and a 16-byte tag ([`TAG_LEN`]). A run of
//! chunks forms an epoch; each epoch has its own key.
//!
//! | Area | Types |
//! |---|---|
//! | Keys | [`MasterKey`] (publisher-held), [`EpochKey`] (opens one epoch of one object), [`KeySet`] (the keys a reader holds), [`ContentId`] |
//! | Sealing and opening | [`seal()`] and [`SealWriter`]; [`open()`], [`OpenReader`], [`ChunkCursor`] (no I/O) and [`Opener`] (one chunk) |
//! | Layout | [`Header`], [`Layout`], and the size constants |
//! | Errors | [`SealError`] |
//! | Grants (feature `grant`) | `KeyServer`, `ServerKey`, `ServerVerifyingKey`, `Entitlement`, `EntitlementError`, `GrantRequest`, `Grant`, `GrantSignature`, `RecipientKey`, `RecipientSecret`, `GrantError` |
//!
//! The master key and a random per-object [`ContentId`] derive each epoch key,
//! so every epoch key is unique to its object. That uniqueness makes the
//! chunk-index nonce safe. This crate depends on no other `decdn-*` crate and
//! on no async runtime or network stack.
//!
//! An epoch is a fixed run of one blob's chunks, not a span of time. The cipher
//! is symmetric: a holder of an epoch key can encrypt under it, and a holder of
//! the epoch 0 key can write a whole blob under its object's content id. A
//! reader that must know the bytes are the publisher's checks the blob's BLAKE3
//! hash against one it got from the publisher: a key holder can hand out the hash
//! of a blob it forged.
//!
//! The `grant` feature adds the publisher's key server: it answers an entitled
//! participant with an epoch key wrapped to that participant (HPKE with the
//! X-Wing hybrid KEM, X25519 + ML-KEM-768) and signed by the server (Ed25519
//! and ML-DSA-44, both required). `KeyServer` shows a grant end to end.
//!
//! # Sealing and opening
//!
//! [`seal()`] and [`open()`] work on whole buffers. [`SealWriter`] seals a stream
//! into any [`Write`](std::io::Write), and [`OpenReader`] opens one from any
//! [`Read`](std::io::Read), one chunk at a time.
//!
//! ```
//! use std::io::{Read as _, Write as _};
//!
//! use decdn_seal::{Header, KeySet, MasterKey, OpenReader, SealWriter};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let master = MasterKey::generate()?;
//! let plaintext = vec![7u8; 200_000];
//!
//! // Seal with an epoch of 2 chunks (128 KiB), so the blob has two epochs.
//! let mut writer = SealWriter::new(Vec::new(), &master, 2)?;
//! writer.write_all(&plaintext)?;
//! let blob = writer.finish()?;
//!
//! // The publisher opens it with the master key.
//! let mut out = Vec::new();
//! OpenReader::new(blob.as_slice(), blob.len() as u64, KeySet::from(master.clone()))
//!     .read_to_end(&mut out)?;
//! assert_eq!(out, plaintext);
//!
//! // A participant given only the key of epoch 0 reads the first epoch, then
//! // stops at the first chunk of epoch 1.
//! let content_id = Header::decode(&blob)?.content_id;
//! let keys = KeySet::new().with_epoch_key(master.epoch_key(&content_id, 0));
//! let mut out = Vec::new();
//! let err = OpenReader::new(blob.as_slice(), blob.len() as u64, keys)
//!     .read_to_end(&mut out)
//!     .unwrap_err();
//! assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
//! assert_eq!(out, plaintext[..2 * decdn_seal::CHUNK_PLAINTEXT]);
//! # Ok(())
//! # }
//! ```

mod error;
mod format;
#[cfg(feature = "grant")]
mod grant;
mod key;
mod open;
mod seal;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod test_support;

// The cipher and the hash hold key bytes, and each wipes them on drop only
// under its own `zeroize` feature. The build fails without either feature.
const _: () = {
    const fn wipes_on_drop<T: zeroize::ZeroizeOnDrop>() {}
    wipes_on_drop::<chacha20poly1305::ChaCha20Poly1305>();
    wipes_on_drop::<sha2::Sha256>();
};

pub use error::SealError;
pub use format::{CHUNK_PLAINTEXT, HEADER_LEN, Header, Layout, TAG_LEN};
#[cfg(feature = "grant")]
pub use grant::{
    Entitlement, EntitlementError, GRANT_LEN, GRANT_REQUEST_LEN, GRANT_SIGNATURE_LEN, Grant,
    GrantError, GrantRequest, GrantSignature, KeyServer, RECIPIENT_KEY_LEN, RecipientKey,
    RecipientSecret, SERVER_KEY_LEN, ServerKey, ServerVerifyingKey, WRAPPED_KEY_LEN,
};
pub use key::{ContentId, EpochKey, KeySet, MasterKey};
pub use open::{ChunkCursor, OpenReader, Opener, open};
pub use seal::{SealWriter, seal};
