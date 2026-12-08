use super::*;

fn header(epoch_chunks: u32) -> Header {
    Header {
        epoch_chunks,
        content_id: ContentId([9; 16]),
    }
}

#[test]
fn header_round_trips() {
    for epoch_chunks in [0, 1, 4, u32::MAX] {
        let h = header(epoch_chunks);
        let bytes = h.encode();
        assert_eq!(bytes.len(), HEADER_LEN);
        assert_eq!(&bytes[..6], b"DSEAL1");
        assert_eq!(Header::decode(&bytes).unwrap(), h);
    }
}

#[test]
fn header_rejects_bad_magic_and_short_input() {
    let bytes = header(2).encode();
    let mut bad = bytes;
    bad[0] = b'X';
    assert!(matches!(Header::decode(&bad), Err(SealError::BadHeader)));
    let mut bad = bytes;
    bad[5] = b'2';
    assert!(matches!(Header::decode(&bad), Err(SealError::BadHeader)));
    assert!(matches!(
        Header::decode(&bytes[..HEADER_LEN - 1]),
        Err(SealError::BadHeader)
    ));
    assert!(matches!(Header::decode(&[]), Err(SealError::BadHeader)));
}

#[test]
fn epoch_of_is_zero_when_epoch_chunks_is_zero_else_index_over_epoch_chunks() {
    let whole = header(0);
    assert_eq!(whole.epoch_of(0), 0);
    assert_eq!(whole.epoch_of(u64::MAX), 0);
    let split = header(4);
    assert_eq!(split.epoch_of(0), 0);
    assert_eq!(split.epoch_of(3), 0);
    assert_eq!(split.epoch_of(4), 1);
    assert_eq!(split.epoch_of(11), 2);
}

#[test]
fn layout_round_trips_for_0_1_65535_65536_65537_and_131072_bytes() {
    let chunks = [
        (0, 1),
        (1, 1),
        (65535, 1),
        (65536, 1),
        (65537, 2),
        (131_072, 2),
    ];
    for (plaintext, n) in chunks {
        let layout = Layout::from_plaintext_len(plaintext);
        assert_eq!(layout.chunks, n, "{plaintext}");
        assert_eq!(layout.plaintext_len, plaintext);
        assert_eq!(layout.ciphertext_len(), 26 + plaintext + 16 * n);
        assert_eq!(
            Layout::from_ciphertext_len(layout.ciphertext_len()).unwrap(),
            layout
        );
    }
}

#[test]
fn layout_rejects_sizes_no_plaintext_yields() {
    for size in [
        0,
        25,
        26,
        27,
        26 + 65536 + 16 + 1,
        26 + 15,
        26 + 65552 * 2 + 3,
        // An empty chunk after a full one: a second encoding of one chunk.
        26 + 65552 + 16,
    ] {
        assert!(
            matches!(Layout::from_ciphertext_len(size), Err(SealError::BadLength)),
            "{size}"
        );
    }
    // The smallest valid size is an empty plaintext: the header and one tag.
    assert_eq!(
        Layout::from_ciphertext_len(26 + 16).unwrap().plaintext_len,
        0
    );
}
