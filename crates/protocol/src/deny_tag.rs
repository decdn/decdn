//! Regional notice-list keys (ADR 011 § Regional notice lists).
//!
//! `ContentBlacklist` lists one-way tags, never content hashes. A node computes
//! [`deny_tag`] of a hash it already has and tests the tag against the lists of
//! the regions it follows. A regional body computes the same tag from the hash
//! in a notice, so it never fetches the content. A reader of the list who does
//! not already know the hash learns nothing from a tag.
//!
//! A list is keyed by [`region_key`]: the region code left-aligned and
//! zero-padded in 32 bytes, the packing of Solidity's `bytes32("DE")`.

use crate::Region;

/// The BLAKE3 `derive_key` context of a deny tag. Changing it changes every
/// tag, so it is part of the contract between regional bodies and nodes.
pub const DENY_TAG_CONTEXT: &str = "decdn deny-tag v1";

/// The deny tag of the 32-byte BLAKE3 content hash `hash`:
/// `blake3::derive_key("decdn deny-tag v1", hash)`.
#[must_use]
pub fn deny_tag(hash: &[u8; 32]) -> [u8; 32] {
    blake3::derive_key(DENY_TAG_CONTEXT, hash)
}

/// The `ContentBlacklist` list key of `region`: its code left-aligned and
/// zero-padded in 32 bytes.
#[must_use]
pub fn region_key(region: Region) -> [u8; 32] {
    let mut key = [0u8; 32];
    for (slot, byte) in key.iter_mut().zip(region.as_str().bytes()) {
        *slot = byte;
    }
    key
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
