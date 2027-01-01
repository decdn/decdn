use super::*;

use alloy::signers::local::PrivateKeySigner;

const POOL: B256 = B256::repeat_byte(1);
const SIGNER: Address = Address::repeat_byte(0xab);

fn domain() -> Eip712Domain {
    terms_domain(421_614, Address::repeat_byte(0x35))
}

fn named(names: &[&str]) -> Hosts {
    Hosts::Named(names.iter().map(|&name| name.to_owned()).collect())
}

fn limits(max_blob_mb: Option<u64>, challenge_above_mb: Option<u64>) -> Limits {
    Limits {
        max_blob_mb,
        challenge_above_mb,
    }
}

fn sign(owner: &PrivateKeySigner, hosts: Hosts, limits: Limits) -> SignedTerms {
    SignedTerms::sign(owner, SIGNER, POOL, hosts, limits, &domain()).unwrap()
}

#[test]
fn terms_recover_the_key_that_signed_them() {
    let owner = PrivateKeySigner::random();
    for hosts in [Hosts::Any, named(&["www.example.com", "7.decdn.link"])] {
        for limits in [limits(None, None), limits(Some(64), Some(0))] {
            let terms = sign(&owner, hosts.clone(), limits);
            assert_eq!(
                terms.owner(SIGNER, POOL, &domain()).unwrap(),
                owner.address(),
                "{terms:?}"
            );
        }
    }
}

#[test]
fn terms_bind_their_key_their_pool_and_their_deployment() {
    let owner = PrivateKeySigner::random();
    let terms = sign(&owner, Hosts::Any, Limits::default());
    for recovered in [
        terms.owner(Address::repeat_byte(0xcd), POOL, &domain()),
        terms.owner(SIGNER, B256::repeat_byte(2), &domain()),
        terms.owner(SIGNER, POOL, &terms_domain(1, Address::repeat_byte(0x35))),
    ] {
        assert_ne!(recovered.ok(), Some(owner.address()));
    }
}

/// Changing any one term breaks the signature, so a token registered again
/// pays only for what its signer chose.
#[test]
fn a_changed_term_breaks_the_signature() {
    let owner = PrivateKeySigner::random();
    let signed = sign(
        &owner,
        named(&["www.example.com"]),
        limits(Some(64), Some(4)),
    );
    let changes: [fn(&mut SignedTerms); 8] = [
        |t| t.hosts = Hosts::Any,
        |t| t.hosts = named(&["www.example.com", "other.example"]),
        |t| t.hosts = named(&[]),
        |t| t.max_blob_mb = Some(65),
        |t| t.max_blob_mb = None,
        |t| t.challenge_above_mb = Some(5),
        |t| t.challenge_above_mb = None,
        |t| (t.max_blob_mb, t.challenge_above_mb) = (t.challenge_above_mb, t.max_blob_mb),
    ];
    for (at, change) in changes.into_iter().enumerate() {
        let mut terms = signed.clone();
        change(&mut terms);
        let recovered = terms.owner(SIGNER, POOL, &domain()).ok();
        assert_ne!(recovered, Some(owner.address()), "change {at}: {terms:?}");
    }
}

/// A threshold of 0 asks for a challenge at every miss, and an absent one
/// takes the gateway's: two different terms.
#[test]
fn an_absent_challenge_threshold_is_not_zero() {
    let owner = PrivateKeySigner::random();
    for (signed, sent) in [(None, Some(0)), (Some(0), None)] {
        let mut terms = sign(&owner, Hosts::Any, limits(None, signed));
        terms.challenge_above_mb = sent;
        let recovered = terms.owner(SIGNER, POOL, &domain()).ok();
        assert_ne!(recovered, Some(owner.address()), "{signed:?} as {sent:?}");
    }
}

/// An empty host list and `"any"` hash differently, so neither signature
/// serves for the other.
#[test]
fn any_host_is_a_term_of_its_own() {
    let owner = PrivateKeySigner::random();
    let mut terms = sign(&owner, named(&[]), Limits::default());
    terms.hosts = Hosts::Any;
    assert_ne!(
        terms.owner(SIGNER, POOL, &domain()).ok(),
        Some(owner.address())
    );
}

/// Signatures an independent EIP-712 implementation (`eth_account`) made
/// recover its key: another signer can follow the documented record.
#[test]
fn another_implementations_signatures_recover() {
    let signer: Address = "0x9d8A62f656a8d1615C1294fd71e9CFb3E4855A4F"
        .parse()
        .unwrap();
    for terms in [
        serde_json::json!({
            "hosts": "any",
            "signature": "0xb6467508aaa062e02beefbe54ad3117661caf1c26e51a8e978780d4bdda5f894\
                          497bcbd5e47098026c6a40058bff561b909de0fd1eeb7c7a36f81ffd2018fe511c",
        }),
        serde_json::json!({
            "hosts": ["www.example.com", "7.decdn.link"],
            "max_blob_mb": 64,
            "challenge_above_mb": 0,
            "signature": "0x95fd485af26feece16118ca751beb30f2f639ac65991ed0bc1b6baae5e22b939\
                          45a9450ce0c00753ece87b5d6ac0ff4e4c96521229831bf65fe53a06cda971061b",
        }),
    ] {
        let terms: SignedTerms = serde_json::from_value(terms).unwrap();
        assert_eq!(
            terms.owner(SIGNER, POOL, &domain()),
            Ok(signer),
            "{terms:?}"
        );
    }
}

/// The type string is the one the module documents.
#[test]
fn the_type_string_is_the_documented_one() {
    use alloy::sol_types::SolStruct as _;
    assert_eq!(
        sol_types::CapabilityTerms::eip712_encode_type(),
        "CapabilityTerms(address signer,bytes32 poolId,bool anyHost,string[] hosts,\
         uint64[] maxBlobMb,uint64[] challengeAboveMb)"
    );
}

#[test]
fn a_malformed_signature_is_refused() {
    let mut terms = sign(&PrivateKeySigner::random(), Hosts::Any, Limits::default());
    terms.signature = Bytes::from(vec![0u8; 12]);
    assert_eq!(
        terms.owner(SIGNER, POOL, &domain()),
        Err(MalformedSignature)
    );
}

#[test]
fn terms_read_and_write_their_json_shape() {
    for json in [
        serde_json::json!({"hosts": "any", "signature": "0x01"}),
        serde_json::json!({"hosts": ["a.example", "b.example"], "signature": "0x01"}),
        serde_json::json!({
            "hosts": "any", "max_blob_mb": 64, "challenge_above_mb": 0, "signature": "0x01"
        }),
    ] {
        let terms: SignedTerms = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(&terms).unwrap(), json);
    }
    for refused in [
        r#""any""#,
        r#"{"hosts":"any"}"#,
        r#"{"hosts":"all","signature":"0x01"}"#,
        r#"{"hosts":"*","signature":"0x01"}"#,
        r#"{"hosts":null,"signature":"0x01"}"#,
        r#"{"signature":"0x01"}"#,
        r#"{"hosts":["a.example"],"any_host":true,"signature":"0x01"}"#,
        r#"{"namespaces":[7],"signature":"0x01"}"#,
    ] {
        assert!(
            serde_json::from_str::<SignedTerms>(refused).is_err(),
            "{refused}"
        );
    }
}

#[test]
fn terms_are_checked_before_their_signature() {
    let check = |hosts: Hosts, limits: Limits| {
        sign(&PrivateKeySigner::random(), hosts, limits)
            .check()
            .err()
            .unwrap_or_default()
    };
    assert_eq!(check(Hosts::Any, limits(Some(1), Some(0))), "");
    assert_eq!(check(named(&["www.example.com"]), Limits::default()), "");
    assert!(check(Hosts::Any, limits(Some(0), None)).contains("max_blob_mb is 1 or more"));
    assert!(check(named(&[]), Limits::default()).contains("at least one host"));
    assert!(check(named(&["WWW.example.com"]), Limits::default()).contains("lowercase DNS name"));
}

#[test]
fn terms_name_at_most_sixteen_hosts() {
    let hosts = |n: usize| (0..n).map(|i| format!("h{i}.example")).collect::<Vec<_>>();
    assert_eq!(check_hosts(&hosts(16)), Ok(()));
    let refused = check_hosts(&hosts(17)).unwrap_err();
    assert!(refused.contains("at most 16 hosts, not 17"), "{refused}");
}

#[test]
fn a_host_is_a_lowercase_dns_name() {
    for good in ["www.example.com", "54.decdn.link", "a-b.example"] {
        assert!(is_host(good), "{good}");
    }
    for bad in [
        "WWW.example.com",
        "www.example.com.",
        "www.example.com:443",
        "*.example.com",
        "localhost",
        "127.0.0.1",
        "[::1]",
        "",
    ] {
        assert!(!is_host(bad), "{bad}");
    }
}
