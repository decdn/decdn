//! The per-MiB rate a lane pays its node at most in one fetch
//! ([`RateCeiling`]).

use std::sync::{Arc, OnceLock};

use crate::RateAboveCeiling;

/// The most a lane pays per MiB on each stream of its node in one fetch
/// (ADR 005 § Rate self-enforcement).
///
/// The ceiling is the lower of the node's first verified quote in the fetch and
/// the payer's price limit, `max_rate_per_mb`. The first quote is
/// the node's discovery answer. When no discovery answer quoted the node, it
/// is the first stream a lane opens on the node. A later stream that quotes
/// above the ceiling is refused unpaid with [`RateAboveCeiling`]. So a node
/// that wins ranking at one quote cannot raise its rate for the rest of the
/// fetch.
///
/// Clones share one first quote. Every lane and source of one node in one
/// fetch holds a clone of the same ceiling.
#[derive(Debug, Clone)]
pub struct RateCeiling {
    /// The payer's price limit: `0` takes only a zero quote.
    max_rate_per_mb: u64,
    /// The node's first verified quote in the fetch, once known.
    first_quote: Arc<OnceLock<u64>>,
}

impl RateCeiling {
    /// A ceiling with no first quote yet, under the payer's price limit
    /// `max_rate_per_mb`. A limit of `0` takes only a zero quote, and
    /// [`decdn_protocol::MAX_RATE_PER_MB`] takes any.
    #[must_use]
    pub fn new(max_rate_per_mb: u64) -> Self {
        Self {
            max_rate_per_mb,
            first_quote: Arc::new(OnceLock::new()),
        }
    }

    /// A ceiling whose first quote is `first_quote`, a quote the node
    /// signed in a verified answer: its discovery answer.
    #[must_use]
    pub fn quoted(max_rate_per_mb: u64, first_quote: u64) -> Self {
        let ceiling = Self::new(max_rate_per_mb);
        ceiling.note_quote(first_quote);
        ceiling
    }

    /// Record `rate_per_mb`, a quote the node signed in a verified answer, as
    /// its first quote. A ceiling that has a first quote keeps it.
    pub fn note_quote(&self, rate_per_mb: u64) {
        let _ = self.first_quote.get_or_init(|| rate_per_mb);
    }

    /// The payer's price limit.
    #[must_use]
    pub const fn max_rate_per_mb(&self) -> u64 {
        self.max_rate_per_mb
    }

    /// The node's first verified quote in the fetch, or `None` before one.
    #[must_use]
    pub fn first_quote(&self) -> Option<u64> {
        self.first_quote.get().copied()
    }

    /// The ceiling in force: the lower of the first quote and the price limit.
    #[must_use]
    pub fn bound(&self) -> u64 {
        self.first_quote().map_or(self.max_rate_per_mb, |first| {
            first.min(self.max_rate_per_mb)
        })
    }

    /// Check `rate_per_mb` against the payer's price limit alone.
    ///
    /// # Errors
    ///
    /// [`RateAboveCeiling`], naming the limit, when the quote is above it.
    pub(crate) fn within_limit(&self, rate_per_mb: u64) -> anyhow::Result<()> {
        if rate_per_mb > self.max_rate_per_mb {
            return Err(anyhow::Error::new(RateAboveCeiling::above_limit(
                rate_per_mb,
                self.max_rate_per_mb,
            )));
        }
        Ok(())
    }

    /// Admit a stream that quotes `rate_per_mb`, before the payer pays it.
    /// The first admitted quote becomes the first quote when none is set.
    ///
    /// # Errors
    ///
    /// [`RateAboveCeiling`] when the quote is above the ceiling in force. It
    /// names the price limit when the quote is above that, whatever the first
    /// quote: only a higher limit admits such a quote.
    pub(crate) fn admit(&self, rate_per_mb: u64) -> anyhow::Result<()> {
        self.within_limit(rate_per_mb)?;
        // Two streams can race to set the first quote: the lower one wins only
        // when it sets it first, so the loser checks against the winner.
        let first = *self.first_quote.get_or_init(|| rate_per_mb);
        if rate_per_mb > first {
            return Err(anyhow::Error::new(RateAboveCeiling::above_first_quote(
                rate_per_mb,
                first,
            )));
        }
        Ok(())
    }
}

/// No source within the payer's price limit can serve the blob, and at least
/// one source that may have it asks for more than the limit. The fetch ends with
/// it once a fresh discovery found no other source and the namespace's origins,
/// when it has any to ask, were asked too (ADR 039 § Failure handling). A public
/// gateway's pull ends with it after its first round and the origins
/// ([`crate::targets::resolve_or_end`]). Its causes say why the other nodes did
/// not serve.
///
/// A fetch keeps its verified bytes, so one that runs again under a higher
/// `max_rate_per_mb` resumes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "no source within the price limit can serve this: the lowest price seen is {lowest_quote} \
     micro-USDC per MB, and max_rate_per_mb is {limit}; raise max_rate_per_mb to at least \
     {lowest_quote} to accept it"
)]
#[cfg_attr(not(feature = "test-util"), non_exhaustive)]
pub struct PriceAboveLimit {
    /// The lowest price per MB that a source above the limit signed.
    pub lowest_quote: u64,
    /// The payer's price limit.
    pub limit: u64,
}

impl PriceAboveLimit {
    /// The lower-priced of two sources above the limit.
    #[must_use]
    pub(crate) const fn lower(self, other: Self) -> Self {
        if other.lowest_quote < self.lowest_quote {
            other
        } else {
            self
        }
    }
}

#[cfg(test)]
mod tests;
