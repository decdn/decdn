//! The error type of the sealed-blob format.

use crate::key::ContentId;

/// A failure to parse, seal or open sealed data.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SealError {
    /// Key text has the wrong prefix, content id, epoch, encoding or length.
    #[error("malformed key")]
    BadKey,
    /// The header is too short or has the wrong magic, or content id text is
    /// not 32 hex digits.
    #[error("malformed header")]
    BadHeader,
    /// No plaintext length yields this ciphertext length.
    #[error("ciphertext length is not a valid sealed size")]
    BadLength,
    /// A chunk failed authentication.
    #[error("chunk {chunk} (epoch {epoch}) failed authentication")]
    Authentication {
        /// The index of the chunk that failed.
        chunk: u64,
        /// The epoch the chunk belongs to.
        epoch: u64,
    },
    /// No key for this epoch of this object.
    #[error("no key for epoch {epoch} of object {content_id}")]
    MissingEpochKey {
        /// The object.
        content_id: ContentId,
        /// The epoch without a key.
        epoch: u64,
    },
    /// Reading or writing failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl From<SealError> for std::io::Error {
    /// An I/O failure keeps its own kind; any other failure is
    /// [`InvalidData`](std::io::ErrorKind::InvalidData) wrapping the [`SealError`].
    fn from(err: SealError) -> Self {
        match err {
            SealError::Io(err) => err,
            err => Self::new(std::io::ErrorKind::InvalidData, err),
        }
    }
}
