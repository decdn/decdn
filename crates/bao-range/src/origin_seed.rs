//! Outboard encoding for the origin `.meta` object.
//!
//! An origin stores each blob's pre-order bao outboard and size proof in the
//! blob's `.meta` object at `.decdn/{hh}/{H}.meta` ([`crate::origin_meta`],
//! [ADR 037 §Origin-tier pull-through](https://github.com/decdn/decdn/blob/main/adr/037-regional-proxy-warming.md)).
//! The reader side lives in `decdn-cache` (`origin::fs` / `origin::s3`); the
//! writer side is `decdn origin index`. Both derive the outboard bytes from this
//! module, so a `.meta` written by the CLI is one the daemon reads back
//! verbatim.
//!
//! The outboard is a `bao-tree` pre-order outboard at [`crate::IROH_BLOCK_SIZE`]
//! (16 KiB chunk groups). A stock `bao encode --outboard` uses a different chunk
//! group size and produces a file the daemon rejects, so the outboard **cannot**
//! be produced by generic shell tooling — it must come from this shared encoder.

use std::io::Read;

use bao_tree::io::outboard::PreOrderOutboard;
use bao_tree::io::sync::CreateOutboard;
use bytes::Bytes;

use crate::IROH_BLOCK_SIZE;
use crate::size_proof::{encode_size_proof, size_proof_tail_start};

/// The two-character shard prefix for a blob's lowercase-hex address:
/// `.decdn/{hex[0..2]}/{hex}.meta`. The first two hex chars shard the directory
/// so a content set with millions of entries doesn't land in a single dirent
/// list.
///
/// Panic-free: a `hex` shorter than two chars (never produced by a real BLAKE3
/// address, but the workspace's anti-indexing lint forbids `&hex[..2]`) yields
/// the empty prefix rather than panicking.
#[must_use]
pub fn shard_prefix(hex: &str) -> &str {
    hex.get(..2).unwrap_or("")
}

/// A blob's content address plus its pre-order bao outboard and size proof,
/// ready to write into the blob's `.meta` object.
#[derive(Debug, Clone)]
pub struct EncodedOutboard {
    /// The BLAKE3 root hash as 64 lowercase hex characters.
    pub hash_hex: String,
    /// The pre-order bao outboard bytes, byte-identical to what the cache
    /// reader expects after the `.meta` header.
    pub outboard: Vec<u8>,
    /// The blob's size in bytes.
    pub size: u64,
    /// The size proof of the blob ([`crate::encode_size_proof`]).
    pub size_proof: Bytes,
}

/// A reader that passes bytes through and keeps the ones at or past `from`:
/// the last chunk group, which the size proof encoder needs.
struct TailCapture<R> {
    inner: R,
    pos: u64,
    from: u64,
    tail: Vec<u8>,
}

impl<R: Read> Read for TailCapture<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        let read = buf.get(..n).unwrap_or_default();
        let end = self.pos.saturating_add(read.len() as u64);
        if end > self.from {
            // `from - pos` is below `n` here, so it fits a `usize`.
            let skip = usize::try_from(self.from.saturating_sub(self.pos)).unwrap_or(usize::MAX);
            self.tail
                .extend_from_slice(read.get(skip..).unwrap_or_default());
        }
        self.pos = end;
        Ok(n)
    }
}

/// Stream `reader` (exactly `size` bytes) once, computing the BLAKE3 root hash,
/// the pre-order bao outboard at [`crate::IROH_BLOCK_SIZE`] and the size proof
/// in a single pass. `size` must equal the number of bytes `reader` yields — it
/// frames the bao tree, and a wrong value produces an outboard the reader
/// rejects.
///
/// The source bytes are **not** buffered in memory; only the outboard (roughly
/// `1/256` of the blob at 16 KiB groups) and the last chunk group are retained,
/// so a multi-gigabyte blob costs a few megabytes of RAM here rather than its
/// whole length.
///
/// # Errors
///
/// An I/O error from `reader`, or [`std::io::ErrorKind::InvalidData`] when
/// `reader` yields a number of bytes other than `size`.
pub fn encode_outboard(reader: impl Read, size: u64) -> std::io::Result<EncodedOutboard> {
    let mut capture = TailCapture {
        inner: reader,
        pos: 0,
        from: size_proof_tail_start(size),
        tail: Vec::new(),
    };
    let ob = PreOrderOutboard::<Vec<u8>>::create_sized(&mut capture, size, IROH_BLOCK_SIZE)?;
    let root: [u8; 32] = ob.root.into();
    let size_proof = encode_size_proof(root, size, &ob.data, &capture.tail)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(EncodedOutboard {
        hash_hex: ob.root.to_hex().to_string(),
        outboard: ob.data,
        size,
        size_proof,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
