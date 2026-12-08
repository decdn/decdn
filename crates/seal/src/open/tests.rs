use super::*;
use crate::{CHUNK_PLAINTEXT, ContentId, HEADER_LEN, Header, MasterKey, TAG_LEN, seal};

const FULL: usize = CHUNK_PLAINTEXT + TAG_LEN;

fn data(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i * 31 % 251).unwrap())
        .collect()
}

/// A 3-chunk blob (two full chunks and a 100-byte last one) and keys for epochs 0..=3.
fn sealed_three(epoch_chunks: u32) -> (MasterKey, Vec<u8>, Vec<EpochKey>) {
    let master = MasterKey::generate().unwrap();
    let sealed = seal(&master, epoch_chunks, &data(2 * CHUNK_PLAINTEXT + 100)).unwrap();
    let header = Header::decode(&sealed).unwrap();
    let keys = (0..4)
        .map(|e| master.epoch_key(&header.content_id, e))
        .collect();
    (master, sealed, keys)
}

fn set(keys: &[EpochKey]) -> KeySet {
    keys.iter().cloned().collect()
}

fn chunk_range(index: usize) -> std::ops::Range<usize> {
    let start = HEADER_LEN + index * FULL;
    let len = if index == 2 { 100 + TAG_LEN } else { FULL };
    start..start + len
}

#[test]
fn opener_reports_layout_and_chunk_sizes() {
    let (_, sealed, _) = sealed_three(0);
    let header = Header::decode(&sealed).unwrap();
    let opener = Opener::new(&header, sealed.len() as u64).unwrap();
    assert_eq!(opener.layout().chunks, 3);
    assert_eq!(
        opener.layout().plaintext_len,
        (2 * CHUNK_PLAINTEXT + 100) as u64
    );
    assert_eq!(opener.chunk_ciphertext_len(0), FULL);
    assert_eq!(opener.chunk_ciphertext_len(1), FULL);
    assert_eq!(opener.chunk_ciphertext_len(2), 100 + TAG_LEN);
    assert_eq!(opener.chunk_ciphertext_len(3), 0);
    assert!(matches!(Opener::new(&header, 5), Err(SealError::BadLength)));
}

#[test]
fn open_chunk_opens_chunks_one_at_a_time() {
    let (_, sealed, keys) = sealed_three(0);
    let header = Header::decode(&sealed).unwrap();
    let opener = Opener::new(&header, sealed.len() as u64).unwrap();
    let plaintext = data(2 * CHUNK_PLAINTEXT + 100);
    let first = opener
        .open_chunk(0, &keys[0], &sealed[chunk_range(0)])
        .unwrap();
    assert_eq!(first, plaintext[..CHUNK_PLAINTEXT]);
    let last = opener
        .open_chunk(2, &keys[0], &sealed[chunk_range(2)])
        .unwrap();
    assert_eq!(last, plaintext[2 * CHUNK_PLAINTEXT..]);
    // A chunk of the wrong length and an index past the end are length errors.
    assert!(matches!(
        opener.open_chunk(0, &keys[0], &sealed[chunk_range(2)]),
        Err(SealError::BadLength)
    ));
    assert!(matches!(
        opener.open_chunk(3, &keys[0], &sealed[chunk_range(2)]),
        Err(SealError::BadLength)
    ));
}

#[test]
fn flipping_a_byte_fails() {
    let (_, sealed, keys) = sealed_three(0);
    let keys = set(&keys);
    assert!(open(&keys, &sealed).is_ok());
    let mut positions: Vec<usize> = (0..HEADER_LEN).collect();
    for index in 0..3 {
        let range = chunk_range(index);
        let (start, end) = (range.start, range.end);
        positions.extend([
            start,
            start + (end - start - TAG_LEN) / 2,
            end - TAG_LEN - 1,
        ]);
        positions.extend(end - TAG_LEN..end);
    }
    for position in positions {
        let mut tampered = sealed.clone();
        tampered[position] ^= 0x01;
        assert!(
            open(&keys, &tampered).is_err(),
            "flip at {position} was accepted"
        );
    }
}

#[test]
fn truncating_at_a_chunk_boundary_fails() {
    let (_, sealed, keys) = sealed_three(0);
    let keys = set(&keys);
    for cut in [HEADER_LEN, HEADER_LEN + FULL, HEADER_LEN + 2 * FULL] {
        assert!(
            open(&keys, &sealed[..cut]).is_err(),
            "cut at {cut} was accepted"
        );
    }
    assert!(open(&keys, &sealed[..HEADER_LEN - 1]).is_err());
}

#[test]
fn dropping_the_final_chunk_fails() {
    let (_, sealed, keys) = sealed_three(0);
    let keys = set(&keys);
    let without_last = &sealed[..chunk_range(2).start];
    assert!(open(&keys, without_last).is_err());
    // Dropping a middle chunk fails as well.
    let mut without_middle = sealed[..chunk_range(1).start].to_vec();
    without_middle.extend_from_slice(&sealed[chunk_range(2)]);
    assert!(open(&keys, &without_middle).is_err());
}

#[test]
fn appending_bytes_fails() {
    let (_, sealed, keys) = sealed_three(0);
    let keys = set(&keys);
    for extra in [1, TAG_LEN, FULL] {
        let mut longer = sealed.clone();
        longer.extend(std::iter::repeat_n(0u8, extra));
        assert!(
            open(&keys, &longer).is_err(),
            "{extra} appended bytes were accepted"
        );
    }
}

#[test]
fn reordering_two_chunks_fails() {
    let (_, sealed, keys) = sealed_three(0);
    let keys = set(&keys);
    let mut swapped = sealed[..HEADER_LEN].to_vec();
    swapped.extend_from_slice(&sealed[chunk_range(1)]);
    swapped.extend_from_slice(&sealed[chunk_range(0)]);
    swapped.extend_from_slice(&sealed[chunk_range(2)]);
    assert!(matches!(
        open(&keys, &swapped),
        Err(SealError::Authentication { chunk: 0, .. })
    ));
}

#[test]
fn wrong_epoch_key_fails_on_that_epochs_first_chunk() {
    let master = MasterKey::generate().unwrap();
    let sealed = seal(&master, 2, &data(4 * CHUNK_PLAINTEXT + 1)).unwrap();
    let header = Header::decode(&sealed).unwrap();
    // Epochs: chunks 0,1 -> 0; chunks 2,3 -> 1; chunk 4 -> 2.
    let other = MasterKey::generate().unwrap();
    let keys = vec![
        master.epoch_key(&header.content_id, 0),
        other.epoch_key(&header.content_id, 1),
        master.epoch_key(&header.content_id, 2),
    ];
    assert!(matches!(
        open(&set(&keys), &sealed),
        Err(SealError::Authentication { chunk: 2, epoch: 1 })
    ));

    // A key of another epoch does not open the chunk, even with a valid tag.
    let opener = Opener::new(&header, sealed.len() as u64).unwrap();
    let chunk = &sealed[HEADER_LEN + 2 * FULL..HEADER_LEN + 3 * FULL];
    let right = master.epoch_key(&header.content_id, 1);
    assert!(opener.open_chunk(2, &right, chunk).is_ok());
    assert!(matches!(
        opener.open_chunk(2, &keys[0], chunk),
        Err(SealError::Authentication { chunk: 2, epoch: 1 })
    ));
}

#[test]
fn missing_epoch_key_reports_the_epoch() {
    let master = MasterKey::generate().unwrap();
    let sealed = seal(&master, 2, &data(4 * CHUNK_PLAINTEXT + 1)).unwrap();
    let header = Header::decode(&sealed).unwrap();
    let keys = vec![
        master.epoch_key(&header.content_id, 0),
        master.epoch_key(&header.content_id, 2),
    ];
    assert!(matches!(
        open(&set(&keys), &sealed),
        Err(SealError::MissingEpochKey { epoch: 1, .. })
    ));
    assert!(matches!(
        open(&KeySet::new(), &sealed),
        Err(SealError::MissingEpochKey { epoch: 0, .. })
    ));
}

#[test]
fn the_master_key_opens_every_epoch_and_a_held_key_wins() {
    let master = MasterKey::generate().unwrap();
    let plaintext = data(4 * CHUNK_PLAINTEXT + 1);
    let sealed = seal(&master, 2, &plaintext).unwrap();
    assert_eq!(open(&master.clone().into(), &sealed).unwrap(), plaintext);

    // A held key for epoch 1 wins over the master key: a wrong one fails there.
    let header = Header::decode(&sealed).unwrap();
    let wrong = MasterKey::generate()
        .unwrap()
        .epoch_key(&header.content_id, 1);
    let keys = KeySet::new().with_master(master).with_epoch_key(wrong);
    assert!(matches!(
        open(&keys, &sealed),
        Err(SealError::Authentication { chunk: 2, epoch: 1 })
    ));
    let shown = format!("{keys:?}");
    assert!(shown.contains("master: true"), "{shown}");
    assert!(
        !shown.contains("sealm1_") && !shown.contains("seale1_"),
        "{shown}"
    );
}

/// Reads `reader` to the end `step` bytes at a time.
fn read_all(mut reader: impl Read, step: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; step];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

#[test]
fn open_reader_matches_open_at_any_read_size() {
    let master = MasterKey::generate().unwrap();
    for len in [0, 1, CHUNK_PLAINTEXT, 3 * CHUNK_PLAINTEXT + 7] {
        let plaintext = data(len);
        let sealed = seal(&master, 1, &plaintext).unwrap();
        for step in [1, 4096, CHUNK_PLAINTEXT + 1] {
            let mut reader = OpenReader::new(
                sealed.as_slice(),
                sealed.len() as u64,
                master.clone().into(),
            );
            assert_eq!(reader.plaintext_len(), None);
            let mut first = [0u8; 1];
            let n = reader.read(&mut first).unwrap();
            assert_eq!(reader.plaintext_len(), Some(len as u64), "len {len}");
            let mut got = first[..n].to_vec();
            got.extend(read_all(&mut reader, step).unwrap());
            assert_eq!(got, plaintext, "len {len} step {step}");
        }
    }
}

#[test]
fn open_reader_fails_on_tamper_truncation_or_a_missing_key_and_stays_failed() {
    let (master, sealed, keys) = sealed_three(1);
    let len = sealed.len() as u64;

    // A flipped byte in the last chunk: the first two chunks' plaintext comes
    // out, then the read fails, and every later read fails too.
    let mut tampered = sealed.clone();
    *tampered.last_mut().unwrap() ^= 1;
    let mut reader = OpenReader::new(tampered.as_slice(), len, master.clone().into());
    let err = read_all(&mut reader, 4096).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    let again = reader.read(&mut [0u8; 8]).unwrap_err();
    assert!(again.to_string().contains("an earlier read"), "{again}");

    // A source shorter than the stated length ends early.
    let cut = &sealed[..sealed.len() - 10];
    let err = read_all(OpenReader::new(cut, len, master.into()), 4096).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

    // Without the key of epoch 2, the third chunk does not open.
    let err = read_all(
        OpenReader::new(sealed.as_slice(), len, set(&keys[..2])),
        4096,
    )
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    let inner = err.into_inner().unwrap().downcast::<SealError>().unwrap();
    assert!(matches!(
        *inner,
        SealError::MissingEpochKey { epoch: 2, .. }
    ));

    // A length no sealed blob has is refused before the source is read: the
    // empty source would end early.
    let short = HEADER_LEN as u64 - 1;
    let err = read_all(OpenReader::new(io::empty(), short, set(&keys)), 4096).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

/// A key of another object neither shadows the master key nor opens a chunk,
/// so keys of several objects can sit in one set.
#[test]
fn a_key_of_another_object_never_shadows_the_right_one() {
    let master = MasterKey::generate().unwrap();
    let plaintext = data(CHUNK_PLAINTEXT + 1);
    let sealed = seal(&master, 1, &plaintext).unwrap();
    let id = Header::decode(&sealed).unwrap().content_id;
    let foreign = || {
        MasterKey::generate()
            .unwrap()
            .epoch_key(&ContentId([7; 16]), 0)
    };

    let with_master = KeySet::new()
        .with_epoch_key(foreign())
        .with_master(master.clone());
    assert_eq!(open(&with_master, &sealed).unwrap(), plaintext);

    let with_keys: KeySet = [
        foreign(),
        master.epoch_key(&id, 0),
        master.epoch_key(&id, 1),
    ]
    .into_iter()
    .collect();
    assert_eq!(open(&with_keys, &sealed).unwrap(), plaintext);

    let only_foreign: KeySet = [foreign()].into_iter().collect();
    let err = open(&only_foreign, &sealed).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("no key for epoch 0 of object {id}")
    );

    // The right bytes under another object's id do not open a chunk.
    let relabelled: EpochKey = master
        .epoch_key(&id, 0)
        .to_string()
        .replace(&id.to_string(), &ContentId([7; 16]).to_string())
        .parse()
        .unwrap();
    let header = Header::decode(&sealed).unwrap();
    let opener = Opener::new(&header, sealed.len() as u64).unwrap();
    assert!(matches!(
        opener.open_chunk(0, &relabelled, &sealed[chunk_range(0)]),
        Err(SealError::Authentication { chunk: 0, epoch: 0 })
    ));
}

/// The cursor asks for each epoch's key once, at its first chunk, and stays in
/// place when a chunk does not open.
#[test]
fn a_cursor_names_the_key_it_needs_and_stays_put_on_failure() {
    let (_, sealed, keys) = sealed_three(2);
    let mut cursor = ChunkCursor::new(&sealed, sealed.len() as u64).unwrap();
    assert_eq!(cursor.header(), Header::decode(&sealed).unwrap());
    assert_eq!(cursor.layout().chunks, 3);
    let plaintext = data(2 * CHUNK_PLAINTEXT + 100);

    assert_eq!(cursor.wanted_epoch(), Some(0));
    assert!(matches!(
        cursor.open_next(&sealed[chunk_range(0)]),
        Err(SealError::MissingEpochKey { epoch: 0, .. })
    ));
    cursor.set_key(keys[0].clone());
    assert_eq!(cursor.wanted_epoch(), None);
    assert!(cursor.open_next(&sealed[chunk_range(1)]).is_err());

    let mut out = Vec::new();
    for (index, wanted) in [(0, None), (1, None), (2, Some(1))] {
        assert_eq!(cursor.wanted_epoch(), wanted, "chunk {index}");
        if wanted.is_some() {
            cursor.set_key(keys[1].clone());
        }
        assert_eq!(cursor.next_len(), Some(chunk_range(index).len()));
        out.extend(cursor.open_next(&sealed[chunk_range(index)]).unwrap());
    }
    assert_eq!(out, plaintext);
    assert_eq!((cursor.next_len(), cursor.wanted_epoch()), (None, None));
}
