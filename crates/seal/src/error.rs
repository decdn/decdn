//! The error type of the sealed-blob format.

/// A failure to parse, seal or open sealed data.
#[derive(Debug, thiserror::Error)]
pub enum SealError {
    /// Key text has the wrong prefix, epoch, encoding or length.
    #[error("malformed key")]
    BadKey,
    /// The header is too short, has the wrong magic, or carries bad fields.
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
    /// The ciphertext ends before its final chunk.
    #[error("sealed data is truncated")]
    Truncated,
    /// The key set holds no key for this epoch.
    #[error("no key for epoch {epoch}")]
    MissingEpochKey {
        /// The epoch without a key.
        epoch: u64,
    },
    /// Reading or writing failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}
