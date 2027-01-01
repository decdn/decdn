use super::*;

use alloy::signers::local::PrivateKeySigner;

/// The signing hash of the capability the terms are for.
const CAPABILITY: B256 = B256::repeat_byte(1);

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
    SignedTerms::sign(owner, CAPABILITY, hosts, limits, &domain()).unwrap()
}

#[test]
fn terms_recover_the_key_that_signed_them() {
    let owner = PrivateKeySigner::random();
    for hosts in [Hosts::Any, named(&["www.example.com", "7.decdn.link"])] {
        for limits in [limits(None, None), limits(Some(64), Some(0))] {
            let terms = sign(&owner, hosts.clone(), limits);
            assert_eq!(
                terms.owner(CAPABILITY, &domain()).unwrap(),
                owner.address(),
                "{terms:?}"
            );
        }
    }
}

/// Terms serve one capability alone: with another cap or expiry for the same
/// key and pool, or on another deployment, they name another signer.
#[test]
fn terms_bind_their_capability_and_their_deployment() {
    let owner = PrivateKeySigner::random();
    let pools = decdn_incentive::Deployment {
        chain_id: 421_614,
        payment_pool: Address::repeat_byte(0x35),
    };
    let capability = |change: fn(&mut decdn_incentive::Capability)| {
        let mut capability = the_capability();
        change(&mut capability);
        capability.signing_hash(&pools.voucher_domain())
    };
    let signed_for = capability(|_| {});
    let terms =
        SignedTerms::sign(&owner, signed_for, Hosts::Any, Limits::default(), &domain()).unwrap();
    assert_eq!(terms.owner(signed_for, &domain()), Ok(owner.address()));
    for other in [
        capability(|c| c.signer = Address::repeat_byte(0xcd)),
        capability(|c| c.pool_id = B256::repeat_byte(2)),
        capability(|c| c.spending_cap += 1),
        capability(|c| c.expiry += 1),
    ] {
        assert_ne!(terms.owner(other, &domain()), Ok(owner.address()));
    }
    let elsewhere = terms_domain(1, Address::repeat_byte(0x35));
    assert_ne!(terms.owner(signed_for, &elsewhere), Ok(owner.address()));
}

/// The capability whose terms another implementation signed.
fn the_capability() -> decdn_incentive::Capability {
    decdn_incentive::Capability {
        signer: Address::repeat_byte(0xab),
        spending_cap: 5_000_000,
        pool_id: B256::repeat_byte(1),
        expiry: 2_000_000_000,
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
        let recovered = terms.owner(CAPABILITY, &domain()).ok();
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
        let recovered = terms.owner(CAPABILITY, &domain()).ok();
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
        terms.owner(CAPABILITY, &domain()).ok(),
        Some(owner.address())
    );
}

/// Signatures an independent EIP-712 implementation (`eth_account`) made
/// recover its key: another signer can follow the documented record.
#[test]
fn another_implementations_signatures_recover() {
    let voucher_domain = decdn_incentive::Deployment {
        chain_id: 421_614,
        payment_pool: Address::repeat_byte(0x35),
    }
    .voucher_domain();
    let capability = the_capability().signing_hash(&voucher_domain);
    let signer: Address = "0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A"
        .parse()
        .unwrap();
    for terms in [
        serde_json::json!({
            "hosts": "any",
            "signature": "0xf014030681fd736e0e0bfd7ad8554855d32337e1af1ea79008cdc1ea2a3a32f3\
                          5ab543ef1ab8cf4be15b643c3039b6d2a1929707782d3ecc50c5e54f9befaa651b",
        }),
        serde_json::json!({
            "hosts": ["www.example.com", "7.decdn.link"],
            "max_blob_mb": 64,
            "challenge_above_mb": 0,
            "signature": "0x33d75f4604bb1110aa1ac63fc7b53534a28e69b98eadd1f2dc6e9445f5cda400\
                          40fd9034feb390b9ffadc225ae7981d33801065b5fc18d422fb2d2cf262e22c01b",
        }),
    ] {
        let terms: SignedTerms = serde_json::from_value(terms).unwrap();
        assert_eq!(terms.owner(capability, &domain()), Ok(signer), "{terms:?}");
    }
}

/// The type string is the one the module documents.
#[test]
fn the_type_string_is_the_documented_one() {
    use alloy::sol_types::SolStruct as _;
    assert_eq!(
        sol_types::CapabilityTerms::eip712_encode_type(),
        "CapabilityTerms(bytes32 capability,bool anyHost,string[] hosts,\
         uint64[] maxBlobMb,uint64[] challengeAboveMb)"
    );
}

#[test]
fn a_malformed_signature_is_refused() {
    let mut terms = sign(&PrivateKeySigner::random(), Hosts::Any, Limits::default());
    terms.signature = Bytes::from(vec![0u8; 12]);
    assert_eq!(terms.owner(CAPABILITY, &domain()), Err(MalformedSignature));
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
