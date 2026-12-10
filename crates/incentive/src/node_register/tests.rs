use super::*;

#[test]
fn pack_multiaddrs_length_prefixes_big_endian() {
    let packed = pack_multiaddrs(&["/ip4/203.0.113.10/udp/4433/quic-v1".to_string()]).unwrap();
    let body = "/ip4/203.0.113.10/udp/4433/quic-v1".as_bytes();
    let len = u16::try_from(body.len()).unwrap();
    assert_eq!(&packed[0..2], &len.to_be_bytes(), "BE uint16 length prefix");
    assert_eq!(&packed[2..], body, "body follows the prefix verbatim");
}

#[test]
fn pack_multiaddrs_concatenates_entries() {
    let packed = pack_multiaddrs(&["aa".to_string(), "bbbb".to_string()]).unwrap();
    // (len=2, "aa") then (len=4, "bbbb").
    assert_eq!(
        packed,
        vec![0x00, 0x02, b'a', b'a', 0x00, 0x04, b'b', b'b', b'b', b'b']
    );
}

#[test]
fn pack_multiaddrs_empty_is_empty() {
    assert!(pack_multiaddrs(&[]).unwrap().is_empty());
}

#[test]
fn unpack_multiaddrs_round_trips() {
    let addrs = vec![
        "/ip4/203.0.113.10/udp/4433/quic-v1".to_string(),
        "/ip6/2001:db8::1/udp/4433/quic-v1".to_string(),
    ];
    let packed = pack_multiaddrs(&addrs).unwrap();
    assert_eq!(unpack_multiaddrs(&packed).unwrap(), addrs);
}

#[test]
fn unpack_multiaddrs_empty_is_empty() {
    assert!(unpack_multiaddrs(&[]).unwrap().is_empty());
}

/// A truncated field must error rather than yield a short list: the eth
/// rotation path re-registers whatever this returns, so a silent drop would
/// put a node back on-chain missing an address it had.
#[test]
fn unpack_multiaddrs_rejects_truncation() {
    // Length prefix with no body at all.
    assert!(unpack_multiaddrs(&[0x00]).is_err());
    // Prefix claims 4 bytes, only 2 follow.
    assert!(unpack_multiaddrs(&[0x00, 0x04, b'a', b'b']).is_err());
}

#[test]
fn unpack_multiaddrs_rejects_non_utf8() {
    assert!(unpack_multiaddrs(&[0x00, 0x01, 0xFF]).is_err());
}

#[test]
fn pack_multiaddrs_rejects_oversized_entry() {
    let huge = "x".repeat(usize::from(u16::MAX) + 1);
    let err = pack_multiaddrs(&[huge]).unwrap_err();
    assert!(err.to_string().contains("exceeds the uint16"), "{err}");
}

#[test]
fn decode_dial_addrs_parses_ip4_and_ip6() {
    let packed = pack_multiaddrs(&[
        "/ip4/203.0.113.10/udp/4433/quic-v1".to_string(),
        "/ip6/2001:db8::1/udp/4434/quic-v1".to_string(),
    ])
    .unwrap();
    let addrs = decode_dial_addrs(&packed);
    assert_eq!(
        addrs,
        vec![
            "203.0.113.10:4433".parse().unwrap(),
            "[2001:db8::1]:4434".parse().unwrap(),
        ]
    );
}

#[test]
fn decode_dial_addrs_ignores_trailing_segments() {
    let packed =
        pack_multiaddrs(&["/ip4/203.0.113.10/udp/4433/quic-v1/p2p/abc".to_string()]).unwrap();
    assert_eq!(
        decode_dial_addrs(&packed),
        vec!["203.0.113.10:4433".parse().unwrap()]
    );
}

#[test]
fn decode_dial_addrs_skips_malformed_entries_keeps_valid() {
    // A TCP multiaddr, a family mismatch, and a garbage string are each
    // dropped; the one well-formed QUIC entry survives.
    let packed = pack_multiaddrs(&[
        "/ip4/203.0.113.10/tcp/4433".to_string(),
        "/ip4/::1/udp/4433/quic-v1".to_string(),
        "not-a-multiaddr".to_string(),
        "/ip4/198.51.100.7/udp/5000/quic-v1".to_string(),
    ])
    .unwrap();
    assert_eq!(
        decode_dial_addrs(&packed),
        vec!["198.51.100.7:5000".parse().unwrap()]
    );
}

#[test]
fn decode_dial_addrs_empty_and_malformed_framing_yield_empty() {
    // Empty field → no hints.
    assert!(decode_dial_addrs(&[]).is_empty());
    // A lone byte cannot even hold a 2-byte length prefix → no hints, never
    // a panic: a torn record must not remove a peer from the dial set.
    assert!(decode_dial_addrs(&[0x00]).is_empty());
    // A length prefix (0x0004 = 4) that overruns the 2-byte body stops the
    // walk with nothing decoded before it.
    assert!(decode_dial_addrs(&[0x00, 0x04, b'a', b'b']).is_empty());
}

#[test]
fn decode_dial_addrs_recovers_per_entry_around_a_non_utf8_entry() {
    // A valid QUIC entry, a framing-intact but non-UTF8 entry, then another
    // valid QUIC entry. `unpack_multiaddrs` would error on the non-UTF8
    // entry and drop everything; the per-entry walk keeps both valid ones.
    let mut packed =
        pack_multiaddrs(&["/ip4/203.0.113.10/udp/4433/quic-v1".to_string()]).expect("pack first");
    // A hand-framed non-UTF8 entry: 2-byte big-endian length 1, then 0xFF.
    packed.extend_from_slice(&[0x00, 0x01, 0xFF]);
    packed.extend_from_slice(
        &pack_multiaddrs(&["/ip4/198.51.100.7/udp/5000/quic-v1".to_string()]).expect("pack third"),
    );
    assert_eq!(
        decode_dial_addrs(&packed),
        vec![
            "203.0.113.10:4433".parse().expect("addr 1"),
            "198.51.100.7:5000".parse().expect("addr 2"),
        ]
    );
}
