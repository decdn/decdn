//! A hand-encoded `MaxMind` database for tests that need no fixture file.

/// A one-prefix IPv4 database in the `MaxMind` DB format (24-bit records):
/// `<first_octet>.0.0.0/8` maps to country `iso` and, when `subdivision` is
/// set, to that one subdivision code. Every other address is unlisted.
///
/// # Panics
///
/// `iso` or `subdivision` is longer than 31 bytes.
#[must_use]
pub fn single_prefix_database(first_octet: u8, iso: &str, subdivision: Option<&str>) -> Vec<u8> {
    const NODE_COUNT: u32 = 8;
    // A short string carries its length in the control byte's low five bits.
    assert!(iso.len() < 32, "iso code {iso:?} is longer than 31 bytes");
    if let Some(code) = subdivision {
        assert!(
            code.len() < 32,
            "subdivision {code:?} is longer than 31 bytes"
        );
    }
    let data_ptr = NODE_COUNT + 16;
    let record = |value: u32| value.to_be_bytes()[1..].to_vec();

    // The walk follows the octet's eight bits and ends on the data.
    let mut out = Vec::new();
    for k in 0u8..8 {
        let bit = (first_octet >> (7 - k)) & 1;
        let next = if k == 7 { data_ptr } else { u32::from(k) + 1 };
        let (left, right) = if bit == 0 {
            (next, NODE_COUNT)
        } else {
            (NODE_COUNT, next)
        };
        out.extend(record(left));
        out.extend(record(right));
    }
    out.extend([0u8; 16]);

    // Data: {"country": {"iso_code": iso}} plus, with a subdivision,
    // "subdivisions": [{"iso_code": subdivision}].
    out.push(if subdivision.is_some() { 0xE2 } else { 0xE1 });
    out.push(0x40 | 7);
    out.extend(b"country");
    out.push(0xE1);
    out.push(0x40 | 8);
    out.extend(b"iso_code");
    out.push(0x40 | u8::try_from(iso.len()).unwrap_or(0));
    out.extend(iso.as_bytes());
    if let Some(code) = subdivision {
        out.push(0x40 | 0x0C);
        out.extend(b"subdivisions");
        // Array of one element: extended type 11 with the size in the first byte.
        out.extend([0x01, 0x04]);
        out.push(0xE1);
        out.push(0x40 | 8);
        out.extend(b"iso_code");
        out.push(0x40 | u8::try_from(code.len()).unwrap_or(0));
        out.extend(code.as_bytes());
    }

    out.extend(b"\xAB\xCD\xEFMaxMind.com");
    // Metadata map with 9 entries.
    out.push(0xE9);
    for (key, value) in [
        ("node_count", vec![0xC1, 8]),
        ("record_size", vec![0xA1, 24]),
        ("ip_version", vec![0xA1, 4]),
        ("binary_format_major_version", vec![0xA1, 2]),
        ("binary_format_minor_version", vec![0xA0]),
        ("build_epoch", vec![0x00, 0x02]),
        ("database_type", {
            let mut v = vec![0x40 | 4];
            v.extend(b"Test");
            v
        }),
        ("languages", vec![0x00, 0x04]),
        ("description", vec![0xE0]),
    ] {
        out.push(0x40 | u8::try_from(key.len()).unwrap_or(0));
        out.extend(key.as_bytes());
        out.extend(value);
    }
    out
}
