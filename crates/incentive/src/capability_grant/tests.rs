use super::*;
use crate::sig_canon::high_s_twin;
use alloy::primitives::{U256, address, b256};
use alloy::signers::local::PrivateKeySigner;

/// One test vector of ADR 003 § Capability token (`dcap1:`). The SDKs pin the
/// same values, so a codec change on any side fails there or here.
struct Vector {
    expiry: u64,
    digest: B256,
    signature: &'static str,
    token: &'static str,
}

/// The owner signature has `v` = 27.
const V27: Vector = Vector {
    expiry: 1_900_000_000,
    digest: b256!("bf282eeb39df6de4a401d1e0d6d7fce7f3b3c75e26d510b7811c68a2357d8af2"),
    signature: "0x61b59bacc92e68dfe92f56fcbfaf6c4cf6ca5235b2bf6a6e36e1a4ee7029ecaf\
                1554d639772c8c23560656e22d11aa0c37bdef7cf269b61d93ebee1958015b0d1b",
    token: "dcap1:ESIzRFVmd4iZAKq7zN3u_wARIjNEVWZ3iJmqu8zd7v8AAAAAAAAAAAAAAAAAAAAAAAAAoQAAAAAAmJaA\
            AAAAAHE_swBhtZusyS5o3-kvVvy_r2xM9spSNbK_am424aTucCnsrxVU1jl3LIwjVgZW4i0Rqgw3ve988mm2\
            HZPr7hlYAVsNGw",
};

/// The owner signature has `v` = 28.
const V28: Vector = Vector {
    expiry: 1_900_000_001,
    digest: b256!("f57344a39c94884c08b91fda57db455406b9a8d6520c32f019ef9556c4b341be"),
    signature: "0x1198e313cef1b4f8c8772d7dc77c6efe20fb8e38fdbbb30d92bb8b478e6803bf\
                5af0098949e7547d9ccc1c3e44159db34c80ec4de0c53fa5aa77d10795e85f551c",
    token: "dcap1:ESIzRFVmd4iZAKq7zN3u_wARIjNEVWZ3iJmqu8zd7v8AAAAAAAAAAAAAAAAAAAAAAAAAoQAAAAAAmJaA\
            AAAAAHE_swERmOMTzvG0-Mh3LX3HfG7-IPuOOP27sw2Su4tHjmgDv1rwCYlJ51R9nMwcPkQVnbNMgOxN4MU_\
            pap30QeV6F9VHA",
};

/// [`V27`]'s grant with the high-`s` twin of its signature, which no encoder
/// writes.
const HIGH_S_TOKEN: &str = "dcap1:ESIzRFVmd4iZAKq7zN3u_wARIjNEVWZ3iJmqu8zd7v8AAAAAAAAAAAAAAAAAAAAAAAAAoQAAAAAAmJaA\
    AAAAAHE_swBhtZusyS5o3-kvVvy_r2xM9spSNbK_am424aTucCnsr-qrKcaI03PcqfmpHdLuVfKC8O1pvN7q\
    HivmcHN4NOY0HA";

fn sample_domain() -> Eip712Domain {
    crate::capability::voucher_domain(
        421_614,
        address!("0000000000000000000000000000000000001234"),
    )
}

fn owner_key() -> PrivateKeySigner {
    PrivateKeySigner::from_bytes(&B256::repeat_byte(0x22)).unwrap()
}

fn capability(expiry: u64) -> Capability {
    Capability {
        signer: address!("00000000000000000000000000000000000000a1"),
        spending_cap: 10_000_000,
        pool_id: b256!("11223344556677889900aabbccddeeff00112233445566778899aabbccddeeff"),
        expiry,
    }
}

fn signed(expiry: u64) -> SignedCapability {
    capability(expiry)
        .sign(&owner_key(), &sample_domain())
        .unwrap()
}

/// [`V27`]'s token bytes.
fn v27_bytes() -> Vec<u8> {
    URL_SAFE_NO_PAD
        .decode(V27.token.strip_prefix(TOKEN_PREFIX).unwrap())
        .unwrap()
}

fn token_of(bytes: &[u8]) -> String {
    format!("{TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes))
}

#[test]
fn the_adr_vectors_encode_and_decode() {
    for vector in [V27, V28] {
        let signed = signed(vector.expiry);
        assert_eq!(
            signed.capability.signing_hash(&sample_domain()),
            vector.digest
        );
        assert_eq!(
            alloy::hex::encode_prefixed(signed.signature.as_bytes()),
            vector.signature
        );

        let grant = CapabilityGrant::from_signed_capability(&signed);
        assert_eq!(grant.to_token(), vector.token);

        let decoded = CapabilityGrant::from_token(vector.token).unwrap();
        assert_eq!(decoded, grant);
        assert_eq!(decoded.to_signed_capability(), signed);
        assert_eq!(
            decoded.owner(&sample_domain()).unwrap(),
            address!("1563915e194D8CfBA1943570603F7606A3115508")
        );
    }
}

#[test]
fn a_high_s_signature_is_refused_by_the_decoder_and_normalized_by_the_encoder() {
    assert_eq!(
        CapabilityGrant::from_token(HIGH_S_TOKEN),
        Err(GrantError::HighS)
    );
    for vector in [V27, V28] {
        let mut grant = CapabilityGrant::from_signed_capability(&signed(vector.expiry));
        grant.owner_signature = high_s_twin(&grant.owner_signature);
        assert_eq!(grant.to_token(), vector.token);
    }
}

#[test]
fn the_largest_terms_round_trip() {
    let mut grant = CapabilityGrant::from_signed_capability(&signed(u64::MAX));
    grant.spending_cap = u64::MAX;
    assert_eq!(CapabilityGrant::from_token(&grant.to_token()), Ok(grant));
}

#[test]
fn a_wrong_prefix_is_refused() {
    let body = V27.token.strip_prefix(TOKEN_PREFIX).unwrap();
    for token in [
        String::new(),
        body.to_owned(),
        format!("dcap2:{body}"),
        format!("DCAP1:{body}"),
        format!(" {}", V27.token),
    ] {
        assert_eq!(
            CapabilityGrant::from_token(&token),
            Err(GrantError::BadPrefix),
            "{token:?}"
        );
    }
}

#[test]
fn a_body_that_is_not_canonical_base64url_is_refused() {
    let token = V27.token;
    // The last character of a 178-character body carries four bits that the
    // payload does not use. `w` and `x` differ only in those.
    let trailing_bits = token.strip_suffix('w').unwrap().to_owned() + "x";
    for token in [
        format!("{token}=="),
        format!("{token}\n"),
        token.replace("dcap1:", "dcap1: "),
        token.replace('_', "/"),
        trailing_bits,
        "dcap1:not*base64*".to_owned(),
    ] {
        assert_eq!(
            CapabilityGrant::from_token(&token),
            Err(GrantError::BadBase64),
            "{token:?}"
        );
    }
}

#[test]
fn a_payload_of_another_length_is_refused() {
    let bytes = v27_bytes();
    let short = bytes.split_last().unwrap().1.to_vec();
    let long = [bytes.as_slice(), &[0]].concat();
    for (payload, len) in [(Vec::new(), 0), (short, 132), (long, 134)] {
        assert_eq!(
            CapabilityGrant::from_token(&token_of(&payload)),
            Err(GrantError::BadLength(len))
        );
    }
}

#[test]
fn a_recovery_byte_other_than_27_or_28_is_refused() {
    for v in (0..=u8::MAX).filter(|v| !matches!(v, 27 | 28)) {
        let mut bytes = v27_bytes();
        *bytes.last_mut().unwrap() = v;
        assert_eq!(
            CapabilityGrant::from_token(&token_of(&bytes)),
            Err(GrantError::BadRecoveryByte(v))
        );
    }
}

#[test]
fn the_highest_low_s_is_the_last_one_accepted() {
    let half_n: U256 = crate::sig_canon::SECP256K1N >> 1;
    for (s, accepted) in [(half_n, true), (half_n + U256::from(1), false)] {
        let mut bytes = v27_bytes();
        bytes.splice(100..132, s.to_be_bytes::<32>());
        assert_eq!(
            CapabilityGrant::from_token(&token_of(&bytes)).is_ok(),
            accepted,
            "s = {s}"
        );
    }
}
