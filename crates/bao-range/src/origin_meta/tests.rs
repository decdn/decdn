use bytes::Bytes;

use super::*;

fn source(path: &str, size: u64, version: Version) -> Source {
    Source {
        path: SourcePath::new(path).unwrap(),
        fingerprint: Fingerprint { size, version },
    }
}

fn header() -> MetaHeader {
    MetaHeader {
        size: 123_456,
        size_proof: Bytes::from_static(&[1, 2, 3, 4, 5]),
        sources: vec![
            source("a/b.bin", 123_456, Version::ETag("\"abc\"".to_owned())),
            source(
                "z/c.bin",
                123_456,
                Version::MtimeNs(1_700_000_000_000_000_000),
            ),
        ],
    }
}

#[test]
fn round_trip_header_and_outboard() {
    let h = header();
    let bytes = encode_meta(&h, &[7u8; 40]).unwrap();
    let (parsed, len) = MetaHeader::parse(&bytes).unwrap();
    assert_eq!(parsed, h);
    assert_eq!(len, bytes.len() - 40);
    assert_eq!(bytes.get(len..).unwrap(), &[7u8; 40][..]);
}

#[test]
fn encode_is_order_independent() {
    let h = header();
    let mut swapped = h.clone();
    swapped.sources.reverse();
    assert_eq!(h.encode().unwrap(), swapped.encode().unwrap());
}

#[test]
fn parse_reads_from_a_longer_prefix() {
    let bytes = encode_meta(&header(), &vec![9u8; 100_000]).unwrap();
    let cut = bytes.get(..MAX_META_HEADER_BYTES.min(bytes.len())).unwrap();
    let (parsed, len) = MetaHeader::parse(cut).unwrap();
    assert_eq!(parsed, header());
    assert_eq!(len, bytes.len() - 100_000);
}

#[test]
fn rejects_hostile_paths() {
    let long = "a".repeat(1025);
    for bad in [
        "",
        "/a",
        "../a",
        "a/../b",
        "a//b",
        "a/./b",
        "a\\b",
        "a\0b",
        "s3://b/k",
        "c:/x",
        ".decdn/00/x.meta",
        long.as_str(),
    ] {
        assert!(SourcePath::new(bad).is_err(), "{bad:?} must be rejected");
    }
    for good in ["releases/v2/app.iso", ".decdn-bundle", "a/.decdn/b"] {
        let p = SourcePath::new(good).unwrap();
        assert_eq!(p.as_str(), good);
        assert_eq!(p.to_string(), good);
    }
}

#[test]
fn parse_rejects_truncated_and_bad_tag() {
    let mut h = header();
    h.sources.truncate(1);
    h.sources = vec![source("a", 1, Version::MtimeNs(5))];
    let bytes = h.encode().unwrap();
    for cut in 0..bytes.len() {
        assert_eq!(
            MetaHeader::parse(bytes.get(..cut).unwrap()),
            Err(MetaError::Truncated),
            "prefix of {cut} bytes"
        );
    }
    // The tag byte sits before the 8-byte mtime at the end.
    let tag_at = bytes.len() - 9;
    let mut bad = bytes.clone();
    *bad.get_mut(tag_at).unwrap() = 9;
    assert_eq!(MetaHeader::parse(&bad), Err(MetaError::BadVersionTag(9)));

    let count_at = 8 + 2 + h.size_proof.len();
    let mut zero = bytes.clone();
    *zero.get_mut(count_at).unwrap() = 0;
    assert_eq!(MetaHeader::parse(&zero), Err(MetaError::NoSources));
    let mut many = bytes;
    *many.get_mut(count_at).unwrap() = 17;
    assert_eq!(MetaHeader::parse(&many), Err(MetaError::TooManySources));
}

#[test]
fn encode_rejects_limits() {
    let mut h = header();
    h.sources = (0..17)
        .map(|i| source(&format!("f{i}"), 1, Version::MtimeNs(1)))
        .collect();
    assert_eq!(h.encode(), Err(MetaError::TooManySources));

    let mut h = header();
    h.sources = vec![source("a", 1, Version::ETag("e".repeat(129)))];
    assert_eq!(h.encode(), Err(MetaError::ETagTooLong));

    let mut h = header();
    h.size_proof = Bytes::from(vec![0u8; crate::MAX_SIZE_PROOF_BYTES + 1]);
    assert_eq!(h.encode(), Err(MetaError::ProofTooLong));

    let mut h = header();
    h.sources.clear();
    assert_eq!(h.encode(), Err(MetaError::NoSources));
}

#[test]
fn meta_key_and_name() {
    let hex = "ab".repeat(32);
    let key = meta_key(&hex);
    assert_eq!(key, format!(".decdn/ab/{hex}.meta"));
    let name = key.rsplit('/').next().unwrap();
    assert_eq!(hash_from_meta_name(name), Some([0xab; 32]));
    assert_eq!(
        hash_from_meta_name(&format!("{}.meta", "AB".repeat(32))),
        None
    );
    assert_eq!(hash_from_meta_name(&format!("{hex}.obao4")), None);
    assert_eq!(hash_from_meta_name(&format!("{}.meta", &hex[..63])), None);
    assert_eq!(hash_from_meta_name(&format!("{}g.meta", &hex[..63])), None);
}
