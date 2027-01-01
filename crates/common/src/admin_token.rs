//! The token that the admin RPC asks for.
//!
//! The daemon makes a new token at each start and writes it to
//! [`ADMIN_TOKEN_FILE`] in its data directory. It answers an admin request
//! only when the request carries that token in [`TOKEN_HEADER`]. So the
//! callers it answers are the processes that can read the file: on Unix, where
//! its mode is `0600`, root and the node's own user. On other platforms the
//! access rules of the data directory decide, as for the node's secret key
//! ([`crate::identity`]).
//!
//! The token never appears in `Debug` output or in an error.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use alloy::primitives::hex;

use crate::data_dir::ADMIN_TOKEN_FILE;
use crate::identity::write_atomic;

/// The request header that carries a loopback HTTP server's token: the
/// daemon's admin RPC, `decdn gateway` and `decdn dashboard` all read it.
pub const TOKEN_HEADER: &str = "x-decdn-token";

/// How many random bytes a token holds. It is written as twice as many
/// hexadecimal characters.
const TOKEN_LEN: usize = 32;

/// One admin token: 64 hexadecimal characters.
#[derive(Clone)]
pub struct AdminToken(String);

impl AdminToken {
    /// A new random token.
    pub fn generate() -> Self {
        Self(hex::encode(rand::random::<[u8; TOKEN_LEN]>()))
    }

    /// The token in `raw`, without the white space around it. `None` when
    /// `raw` is not 64 hexadecimal characters.
    pub fn parse(raw: &str) -> Option<Self> {
        let token = raw.trim();
        (token.len() == TOKEN_LEN * 2 && token.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| Self(token.to_owned()))
    }

    /// Where the daemon that runs on `data_dir` keeps its token.
    pub fn path_in(data_dir: &Path) -> PathBuf {
        data_dir.join(ADMIN_TOKEN_FILE)
    }

    /// Write the token to [`Self::path_in`] `data_dir`, in place of the one
    /// there. The file appears whole, on Unix with mode `0600`.
    ///
    /// # Errors
    ///
    /// The file cannot be written.
    pub fn write_to(&self, data_dir: &Path) -> anyhow::Result<()> {
        write_atomic(&Self::path_in(data_dir), self.0.as_bytes())
    }

    /// Read the token in the file at `path`.
    ///
    /// # Errors
    ///
    /// The file cannot be read, or holds no token
    /// ([`io::ErrorKind::InvalidData`]).
    pub fn read_from(path: &Path) -> io::Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        Self::parse(&raw).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "the file does not hold an admin token",
            )
        })
    }

    /// The token itself, to send in [`TOKEN_HEADER`].
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether `given` is this token (see [`token_matches`]).
    pub fn matches(&self, given: &str) -> bool {
        token_matches(&self.0, given)
    }
}

impl fmt::Debug for AdminToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminToken(<redacted>)")
    }
}

impl PartialEq for AdminToken {
    fn eq(&self, other: &Self) -> bool {
        self.matches(&other.0)
    }
}

impl Eq for AdminToken {}

/// Compare `given` with `token` in a time that does not depend on where they
/// differ.
pub fn token_matches(token: &str, given: &str) -> bool {
    token.len() == given.len()
        && token
            .bytes()
            .zip(given.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
