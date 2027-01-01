//! What delivered bytes cost at a quoted rate.
//!
//! The payer prices each span it pays for with [`min_payment`], and the node
//! prices the bytes a proof assigns to a stream with the same function. Both
//! round each span up to a whole base unit, so an honest proof never falls
//! short, and any shortfall marks a payer whose ledger trails the node's, or a
//! faulty one.
//!
//! Rate units, all matching ADR 005 / ADR 003:
//! - an amount is in token base units (`µUSDC` = 10⁻⁶ `USDC`)
//! - `rate_per_mb` is in token base units per **megabyte**, where 1 `MB` =
//!   1,048,576 bytes (binary `MB`, ADR 005)

use alloy::primitives::U256;

/// 1 `MB` in bytes: the unit every `rate_per_mb` prices. deCDN's `MB` is a
/// mebibyte (2^20 bytes).
pub const BYTES_PER_MB: u64 = 1_048_576;

/// Minimum payment (in token base units) required to cover `bytes` delivered
/// at `rate_per_mb`, i.e. `ceil(bytes * rate_per_mb / BYTES_PER_MB)`.
///
/// Whole chunks price exactly, so splitting a span at chunk boundaries changes
/// nothing: `min_payment(k × MB + r) = k × rate_per_mb + min_payment(r)`.
///
/// It also serves pre-flight cost estimation — e.g. gating a speculative pull
/// on the requesting lane's remaining deposit covering the worst-case blob cost
/// (#856).
///
/// Saturating on the (practically unreachable) multiply overflow: a saturated
/// `U256::MAX` ceiling makes any finite deposit look insufficient, which is the
/// safe, conservative direction for a guard.
#[must_use]
pub fn min_payment(bytes: u64, rate_per_mb: u64) -> U256 {
    U256::from(bytes)
        .saturating_mul(U256::from(rate_per_mb))
        .div_ceil(U256::from(BYTES_PER_MB))
}

#[cfg(test)]
mod tests;
