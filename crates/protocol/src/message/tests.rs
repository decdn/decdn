use super::*;

#[test]
fn empty_root_is_the_blake3_hash_of_zero_bytes() {
    assert_eq!(EMPTY_ROOT, *blake3::hash(&[]).as_bytes());
}

#[test]
fn the_latency_probe_hash_is_the_blake3_hash_of_its_label() {
    assert_eq!(
        LATENCY_PROBE_HASH,
        *blake3::hash(b"decdn-node-lookup-sentinel/v1").as_bytes()
    );
}
