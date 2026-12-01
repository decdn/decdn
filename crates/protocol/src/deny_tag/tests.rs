use super::*;

#[test]
fn deny_tag_is_blake3_derive_key_under_the_context() {
    let hash = [7u8; 32];
    assert_eq!(
        deny_tag(&hash),
        blake3::derive_key("decdn deny-tag v1", &hash)
    );
}

#[test]
fn deny_tag_is_not_the_hash_and_separates_hashes() {
    let a = [1u8; 32];
    let b = [2u8; 32];
    assert_ne!(deny_tag(&a), a);
    assert_ne!(deny_tag(&a), deny_tag(&b));
}

#[test]
fn region_key_packs_like_solidity_bytes32_literal() {
    let key = region_key(Region::parse("de").unwrap());
    let mut want = [0u8; 32];
    want[0] = b'D';
    want[1] = b'E';
    assert_eq!(key, want);
}
