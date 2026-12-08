use super::*;
use crate::{CHUNK_PLAINTEXT, Header, KeySet, Layout, MasterKey, open};

fn data(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i * 31 % 251).unwrap())
        .collect()
}

fn keys(master: &MasterKey, sealed: &[u8], epochs: u64) -> KeySet {
    let header = Header::decode(sealed).unwrap();
    (0..epochs)
        .map(|epoch| master.epoch_key(&header.content_id, epoch))
        .collect()
}

#[test]
fn round_trips_for_0_1_65535_65536_65537_and_200000_bytes() {
    let master = MasterKey::generate().unwrap();
    for len in [0, 1, 65535, 65536, 65537, 200_000] {
        let plaintext = data(len);
        let sealed = seal(&master, 0, &plaintext).unwrap();
        let layout = Layout::from_plaintext_len(len as u64);
        assert_eq!(sealed.len() as u64, layout.ciphertext_len(), "len {len}");
        let keys = keys(&master, &sealed, 1);
        assert_eq!(open(&keys, &sealed).unwrap(), plaintext, "len {len}");
    }
}

#[test]
fn an_exact_multiple_of_the_chunk_size_has_no_empty_final_chunk() {
    let master = MasterKey::generate().unwrap();
    let sealed = seal(&master, 0, &data(2 * CHUNK_PLAINTEXT)).unwrap();
    assert_eq!(
        Layout::from_ciphertext_len(sealed.len() as u64)
            .unwrap()
            .chunks,
        2
    );
}

#[test]
fn multi_epoch_round_trip() {
    let master = MasterKey::generate().unwrap();
    let plaintext = data(6 * CHUNK_PLAINTEXT + 1);
    let sealed = seal(&master, 2, &plaintext).unwrap();
    assert_eq!(
        Layout::from_ciphertext_len(sealed.len() as u64)
            .unwrap()
            .chunks,
        7
    );
    let keys = keys(&master, &sealed, 4);
    assert_eq!(open(&keys, &sealed).unwrap(), plaintext);
}

#[test]
fn writer_matches_seal_for_arbitrary_write_sizes() {
    let master = MasterKey::generate().unwrap();
    for len in [0, 200_000, 3 * CHUNK_PLAINTEXT] {
        let plaintext = data(len);
        for step in [1, 7, 65536, 100_000] {
            if step == 1 && len > 10_000 {
                continue;
            }
            let mut writer = SealWriter::new(Vec::new(), &master, 2).unwrap();
            let id = writer.content_id();
            for piece in plaintext.chunks(step) {
                writer.write_all(piece).unwrap();
            }
            let sealed = writer.finish().unwrap();
            assert_eq!(Header::decode(&sealed).unwrap().content_id, id);
            let keys = keys(&master, &sealed, 3);
            assert_eq!(
                open(&keys, &sealed).unwrap(),
                plaintext,
                "len {len} step {step}"
            );
            assert_eq!(
                sealed.len() as u64,
                Layout::from_plaintext_len(len as u64).ciphertext_len()
            );
        }
    }
}

#[test]
fn writer_handles_one_byte_writes() {
    let master = MasterKey::generate().unwrap();
    let plaintext = data(2 * CHUNK_PLAINTEXT + 3);
    let mut writer = SealWriter::new(Vec::new(), &master, 0).unwrap();
    for byte in &plaintext {
        writer.write_all(std::slice::from_ref(byte)).unwrap();
    }
    let sealed = writer.finish().unwrap();
    let keys = keys(&master, &sealed, 1);
    assert_eq!(open(&keys, &sealed).unwrap(), plaintext);
}

#[test]
fn two_seals_of_one_plaintext_under_one_master_differ() {
    let master = MasterKey::generate().unwrap();
    let plaintext = data(1000);
    let a = seal(&master, 0, &plaintext).unwrap();
    let b = seal(&master, 0, &plaintext).unwrap();
    assert_ne!(
        Header::decode(&a).unwrap().content_id,
        Header::decode(&b).unwrap().content_id
    );
    assert_ne!(a, b);
}

/// A sink that fails one write, the second, and takes every other.
#[derive(Default)]
struct FailsOnce {
    writes: usize,
    bytes: Vec<u8>,
}

impl Write for FailsOnce {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writes += 1;
        if self.writes == 2 {
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A failed write latches: no later write, flush or finish succeeds, though
/// the sink takes bytes again.
#[test]
fn a_failed_write_fails_every_later_step() {
    let master = MasterKey::generate().unwrap();
    let mut writer = SealWriter::new(FailsOnce::default(), &master, 0).unwrap();
    let err = writer.write_all(&data(CHUNK_PLAINTEXT + 1)).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::StorageFull);
    let landed = writer.inner.bytes.len();

    assert!(writer.write_all(b"more").is_err());
    assert!(writer.flush().is_err());
    assert_eq!(writer.inner.bytes.len(), landed);
    assert!(writer.finish().is_err());
}

/// Sealed blobs match the ones an independent implementation writes.
#[test]
fn blobs_match_the_known_answers() {
    use crate::test_support::{vector, vector_content_id, vector_master};
    use sha2::{Digest as _, Sha256};

    let sealed = |epoch_chunks, plaintext: &[u8]| {
        let (master, id) = (vector_master(), vector_content_id());
        let mut writer =
            SealWriter::with_content_id(Vec::new(), &master, epoch_chunks, id).unwrap();
        writer.write_all(plaintext).unwrap();
        writer.finish().unwrap()
    };
    let plaintext: Vec<u8> = (0..4 * CHUNK_PLAINTEXT + 5)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();

    let blob = sealed(2, &plaintext);
    assert_eq!(blob[..crate::HEADER_LEN], vector("blob_header"));
    assert_eq!(Sha256::digest(&blob).as_slice(), vector("blob_sha256"));
    assert_eq!(sealed(0, b""), vector("empty_blob"));
    assert_eq!(open(&vector_master().into(), &blob).unwrap(), plaintext);
}
