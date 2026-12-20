//! Cache-fill tiers for the serve-miss path.

use decdn_protocol::{Coverage, byte_range_blocks, num_blocks};

use super::{ClientHandler, Hash, StreamRequest};

impl ClientHandler {
    /// The partial-serve gate (#1506): whether `[byte_offset, byte_offset +
    /// byte_len)` is already fully present in the LOCAL cache of a blob
    /// `serve_audit` reports unserveable (not `Complete`) — the counterpart
    /// to the will-serve coverage a partial holder advertises in its discovery
    /// answers and DHT records. Returns the blob's total size when so, letting the caller
    /// skip straight to the size gate + delivery instead of running the
    /// miss-path fill legs; `None` otherwise.
    ///
    /// `None` covers three cases the caller treats identically — this is a
    /// best-effort optimization, never a decline path, so all fall through
    /// to the ordinary miss path unchanged: the requested span is genuinely
    /// not fully cached, the hash is absent/evicted/refused, or the node has
    /// no proof of the size.
    ///
    /// The size comes from the `observe()` bitfield
    /// ([`CacheEngine::present_ranges`](super::CacheEngine::present_ranges)),
    /// the SAME source [`CacheEngine::coverage`](super::CacheEngine::coverage)
    /// sizes a partial from when deciding what to advertise. Unlike
    /// `status()`/`inspect`, the bitfield knows a `Partial` blob's size as
    /// soon as any chunk carries it, not only once the FINAL chunk validates
    /// — so a front-prefix partial (holds the front, not the tail) sizes its
    /// range here too, matching what it already advertises as covered.
    /// Sizing serve and advertise from the same source matters: two different
    /// sources here would let the node advertise a block it then refuses to
    /// serve (#1506).
    ///
    /// Reuses [`CacheEngine::missing_ranges`](super::CacheEngine::missing_ranges)'s
    /// own size contract — the same `blob_size` the own-origin spine resolves
    /// via [`CacheEngine::origin_presence`](super::CacheEngine::origin_presence) for the
    /// ORIGIN-backed case; here the size comes from the LOCAL store's own
    /// bitfield, since a purely local partial has no origin to probe.
    pub(super) async fn partial_hit_size(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
    ) -> Option<u64> {
        let size = self.cache.present_ranges(hash).await.ok()?.size();
        if size == 0 {
            return None;
        }
        // The node serves under a size only with its proof (ADR 005 § Bounded
        // byte ranges). A partial with no kept proof and no tail falls
        // through to the miss path, whose upstream pull brings the proof.
        self.cache.size_proof(hash, size).await?;
        let missing = self
            .cache
            .missing_ranges(hash, byte_offset, byte_len, size)
            .await
            .ok()?;
        missing.is_empty().then_some(size)
    }

    /// Whether the store alone can serve `[byte_offset, +byte_len)` of `hash`:
    /// it holds the blob whole, or a partial that covers the span. A store
    /// fault reads as no.
    pub(super) async fn store_holds_span(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
    ) -> bool {
        self.cache
            .serve_audit(hash)
            .await
            .is_ok_and(|audit| audit.is_serveable())
            || self
                .partial_hit_size(hash, byte_offset, byte_len)
                .await
                .is_some()
    }

    /// The coverage a miss of `req` that asks for no pull-through refuses
    /// with: the discovery blocks the store holds whole, so a partial holder
    /// still reads as a holder of those blocks. The span the request asked
    /// for is a miss, so the held blocks do not cover it; a coverage that
    /// would ([`decdn_protocol::client::StreamResponseExt::consistent_with`])
    /// is left out, and so is one a store read fails to give.
    pub(super) async fn miss_coverage(&self, hash: Hash, req: &StreamRequest) -> Coverage {
        let (held, size) = match self.cache.coverage_sized(hash).await {
            Ok(sized) => sized,
            Err(e) => {
                tracing::debug!(
                    %hash,
                    error = %decdn_cache::ErrorChain::new(&e),
                    "miss: the store coverage read failed; refusing with no coverage"
                );
                return Coverage::empty();
            }
        };
        let Some(size) = size else {
            return Coverage::empty();
        };
        let coverage = Coverage::for_wire(num_blocks(size), held.covered_blocks());
        let refusal = decdn_protocol::client::StreamResponseExt::refused(
            decdn_protocol::client::StreamError::NotFound,
            coverage.clone(),
        );
        let body = decdn_protocol::client::StreamResponseBody {
            hash: req.hash,
            ok: false,
            rate_per_mb: 0,
            timestamp_us: req.timestamp_us,
        };
        if refusal.consistent_with(&body, req.byte_offset, req.byte_len) {
            coverage
        } else {
            Coverage::empty()
        }
    }

    /// The coverage a covering partial hit of `req` answers with: the
    /// discovery blocks the store holds whole, plus every block the requested
    /// span touches.
    ///
    /// The node holds every byte of the span ([`Self::partial_hit_size`]), but
    /// the span can hold only part of a block, and the store counts a block
    /// only when it holds all of it. The span's blocks keep the answer
    /// covering what it serves. A store read that fails leaves the span's
    /// blocks alone.
    pub(super) async fn partial_hit_coverage(
        &self,
        hash: Hash,
        req: &StreamRequest,
        total_bytes: u64,
    ) -> Coverage {
        let held = self.cache.coverage(hash).await.unwrap_or_else(|e| {
            tracing::warn!(
                %hash,
                error = %decdn_cache::ErrorChain::new(&e),
                "partial hit: the store coverage read failed; advertising the served span only"
            );
            Coverage::empty()
        });
        let end = if req.byte_len == 0 {
            total_bytes
        } else {
            req.byte_offset
                .saturating_add(req.byte_len)
                .min(total_bytes)
        };
        let span = byte_range_blocks(req.byte_offset, end).filter_map(|i| u32::try_from(i).ok());
        Coverage::for_wire(num_blocks(total_bytes), held.covered_blocks().chain(span))
    }
}

/// The coverage a node answers with when it serves every block of a
/// `total_bytes`-byte blob: a complete hit, an own-origin fill or a
/// pull-through. Cut at the wire bound ([`Coverage::for_wire`]), so a blob
/// past `MAX_DISCOVERABLE_BLOB_BYTES` still gets an answer the payer decodes.
pub(super) fn full_coverage(total_bytes: u64) -> Coverage {
    let blocks = num_blocks(total_bytes);
    Coverage::for_wire(blocks, 0..blocks)
}
