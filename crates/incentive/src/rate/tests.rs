use super::*;

#[test]
fn min_payment_exact_megabyte() {
    // 1 MB at 100 µUSDC/MB costs exactly 100.
    assert_eq!(min_payment(BYTES_PER_MB, 100), U256::from(100u64));
    // 10 MB at 1000 costs 10_000.
    assert_eq!(min_payment(10 * BYTES_PER_MB, 1000), U256::from(10_000u64));
}

#[test]
fn min_payment_sub_megabyte_rounds_up() {
    // 0.5 MB at 1000 → 500 exactly (divides evenly).
    assert_eq!(min_payment(BYTES_PER_MB / 2, 1000), U256::from(500u64));
    // 1 byte at rate 1 → ceil(1/1_048_576) = 1, never zero for a priced byte.
    assert_eq!(min_payment(1, 1), U256::ONE);
    // One byte over a whole MB rounds the partial MB up.
    assert_eq!(min_payment(BYTES_PER_MB + 1, 1), U256::from(2u64));
}

#[test]
fn min_payment_zero_rate_is_free() {
    assert_eq!(min_payment(u64::MAX, 0), U256::ZERO);
}

#[test]
fn min_payment_zero_bytes_is_zero() {
    assert_eq!(min_payment(0, 1_000_000), U256::ZERO);
}

#[test]
fn min_payment_large_blob_no_overflow() {
    // A 64 GiB blob at a high rate stays well within U256 and does not panic.
    let bytes = 64u64 * 1024 * 1024 * 1024;
    let got = min_payment(bytes, 1_000_000);
    // ceil(bytes * 1e6 / MB) == bytes/MB * 1e6 for an exact-MB blob.
    assert_eq!(
        got,
        U256::from(bytes / BYTES_PER_MB) * U256::from(1_000_000u64)
    );
}

/// Whole chunks price exactly, so a stream paid as `k` reveals and one residual
/// voucher costs what the same bytes cost in one span. The node returns a
/// refused stream's credit by its byte total, which rests on this.
#[test]
fn whole_chunks_split_off_a_span_change_nothing() {
    for rate in [1u64, 3, 777, 1_000_000] {
        for residual in [0, 1, BYTES_PER_MB / 3, BYTES_PER_MB - 1] {
            for chunks in [0u64, 1, 255] {
                assert_eq!(
                    min_payment(chunks * BYTES_PER_MB + residual, rate),
                    U256::from(chunks * rate) + min_payment(residual, rate),
                    "{chunks} chunks and {residual} bytes at {rate}"
                );
            }
        }
    }
}

/// One chunk prices to exactly the advertised per-MB rate with no rounding
/// at any rate, because `CHUNK_BYTES == BYTES_PER_MB`, the identity ADR 003
/// § Chunk Cadence rests on.
#[test]
fn one_chunk_is_exactly_the_per_mb_rate() {
    let f = min_payment(decdn_protocol::client::CHUNK_BYTES, 100);
    assert_eq!(f, U256::from(100u64));
}
