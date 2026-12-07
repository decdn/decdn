use super::*;
use crate::{CHUNK_PLAINTEXT, EpochKey, Header, Layout, MasterKey, open};

fn data(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i * 31 % 251).unwrap())
        .collect()
}

fn keys(master: &MasterKey, sealed: &[u8], epochs: u64) -> Vec<EpochKey> {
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
