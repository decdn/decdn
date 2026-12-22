use super::*;

use alloy::signers::local::PrivateKeySigner;

fn domain() -> Eip712Domain {
    scope_domain(421_614, Address::repeat_byte(0x35))
}

fn hosts(names: &[&str]) -> Vec<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn a_scope_recovers_the_owner_that_signed_it() {
    let owner = PrivateKeySigner::random();
    let signer = Address::repeat_byte(0xab);
    let pool = B256::repeat_byte(1);
    let scope = SignedScope::sign(
        &owner,
        signer,
        pool,
        hosts(&["www.example.com", "7.decdn.link"]),
        &domain(),
    )
    .unwrap();
    assert_eq!(
        scope.owner(signer, pool, &domain()).unwrap(),
        owner.address()
    );
}

#[test]
fn a_scope_binds_its_key_its_pool_its_hosts_and_its_deployment() {
    let owner = PrivateKeySigner::random();
    let signer = Address::repeat_byte(0xab);
    let pool = B256::repeat_byte(1);
    let scope =
        SignedScope::sign(&owner, signer, pool, hosts(&["www.example.com"]), &domain()).unwrap();
    let other_key = scope.owner(Address::repeat_byte(0xcd), pool, &domain());
    let other_pool = scope.owner(signer, B256::repeat_byte(2), &domain());
    let other_deployment = scope.owner(signer, pool, &scope_domain(1, Address::repeat_byte(0x35)));
    let mut widened = scope.clone();
    widened.hosts.push("evil.example".to_owned());
    for recovered in [
        other_key,
        other_pool,
        other_deployment,
        widened.owner(signer, pool, &domain()),
    ] {
        assert_ne!(recovered.ok(), Some(owner.address()));
    }
}

#[test]
fn a_malformed_signature_is_refused() {
    let scope = SignedScope {
        hosts: hosts(&["www.example.com"]),
        signature: Bytes::from(vec![0u8; 12]),
    };
    assert_eq!(
        scope.owner(Address::ZERO, B256::ZERO, &domain()),
        Err(MalformedSignature)
    );
}

#[test]
fn a_registration_scope_is_any_or_a_signed_scope() {
    assert_eq!(
        serde_json::from_str::<Scope>(r#""any""#).unwrap(),
        Scope::Any
    );
    let signed: Scope =
        serde_json::from_str(r#"{"hosts":["www.example.com"],"signature":"0x01"}"#).unwrap();
    assert!(matches!(signed, Scope::Hosts(ref s) if s.hosts == ["www.example.com"]));
    for refused in [
        r#""all""#,
        r#""*""#,
        "null",
        "[]",
        r#"{"hosts":["www.example.com"]}"#,
        r#"{"namespaces":[7],"signature":"0x01"}"#,
    ] {
        assert!(serde_json::from_str::<Scope>(refused).is_err(), "{refused}");
    }
    assert_eq!(serde_json::to_string(&Scope::Any).unwrap(), r#""any""#);
    assert_eq!(
        serde_json::to_value(&signed).unwrap(),
        serde_json::json!({"hosts": ["www.example.com"], "signature": "0x01"})
    );
}

#[test]
fn a_scope_reads_its_json_shape() {
    let scope: SignedScope =
        serde_json::from_str(r#"{"hosts":["a.example","b.example"],"signature":"0x01"}"#).unwrap();
    assert_eq!(scope.hosts, hosts(&["a.example", "b.example"]));
    assert!(
        serde_json::from_str::<SignedScope>(r#"{"hosts":["a.example"],"signature":"0x01","x":1}"#)
            .is_err()
    );
}

#[test]
fn a_scope_host_is_a_lowercase_dns_name() {
    for good in ["www.example.com", "54.decdn.link", "a-b.example"] {
        assert!(is_scope_host(good), "{good}");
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
        assert!(!is_scope_host(bad), "{bad}");
    }
}
