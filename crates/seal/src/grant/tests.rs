use crate::{
    CHUNK_PLAINTEXT, ContentId, Entitlement, EpochKey, GrantError, GrantRequest, HEADER_LEN,
    Header, KeyServer, MasterKey, Opener, RecipientKey, RecipientSecret, SealError, SigningKey,
};

/// Allows the listed participants every epoch of every object.
struct Allow(Vec<RecipientKey>);

impl Entitlement for Allow {
    fn allows(&self, participant: &RecipientKey, _: &ContentId, _: u64) -> bool {
        self.0.contains(participant)
    }
}

fn alice() -> RecipientSecret {
    RecipientSecret::from_bytes(&[1; 32])
}

fn bob() -> RecipientSecret {
    RecipientSecret::from_bytes(&[2; 32])
}

fn signer() -> SigningKey {
    SigningKey::from_bytes(&[9; 32])
}

fn server(master: &MasterKey) -> KeyServer<Allow> {
    KeyServer::new(master.clone(), signer(), Allow(vec![alice().public()]))
}

fn request(participant: &RecipientSecret, content_id: ContentId, epoch: u64) -> GrantRequest {
    GrantRequest {
        participant: participant.public(),
        content_id,
        epoch,
    }
}

/// Three chunks, one per epoch.
struct Sealed {
    master: MasterKey,
    plain: Vec<u8>,
    blob: Vec<u8>,
    header: Header,
}

fn sealed() -> Sealed {
    let master = MasterKey::generate().unwrap();
    let plain: Vec<u8> = (0..3 * CHUNK_PLAINTEXT)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let blob = crate::seal(&master, 1, &plain).unwrap();
    let header = Header::decode(&blob).unwrap();
    Sealed {
        master,
        plain,
        blob,
        header,
    }
}

/// Opens every chunk of `epoch` with `key`.
fn open_epoch(sealed: &Sealed, epoch: u64, key: &EpochKey) -> Result<Vec<u8>, SealError> {
    let opener = Opener::new(&sealed.header, sealed.blob.len() as u64)?;
    let mut offset = HEADER_LEN;
    let mut out = Vec::new();
    for index in 0..opener.layout().chunks {
        let end = offset + opener.chunk_ciphertext_len(index);
        if sealed.header.epoch_of(index) == epoch {
            out.extend(opener.open_chunk(index, key, &sealed.blob[offset..end])?);
        }
        offset = end;
    }
    Ok(out)
}

#[test]
fn entitled_participant_gets_a_key_that_opens_epoch_n_content() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;

    let grant = server.grant(&request(&alice(), content_id, 1)).unwrap();
    assert_eq!(grant.epoch, 1);
    let key = grant
        .open(&alice(), &signer().verifying_key(), &content_id)
        .unwrap();

    assert_eq!(key.epoch(), 1);
    assert_eq!(
        open_epoch(&sealed, 1, &key).unwrap(),
        sealed.plain[CHUNK_PLAINTEXT..2 * CHUNK_PLAINTEXT]
    );
}

#[test]
fn non_entitled_participant_is_refused() {
    let sealed = sealed();
    let server = server(&sealed.master);

    let refused = server.grant(&request(&bob(), sealed.header.content_id, 1));

    assert!(
        matches!(refused, Err(GrantError::NotEntitled)),
        "{refused:?}"
    );
}

#[test]
fn low_order_participant_key_is_refused() {
    let sealed = sealed();
    let zero = RecipientKey::from_bytes([0; 32]);
    let server = KeyServer::new(sealed.master.clone(), signer(), Allow(vec![zero.clone()]));

    let refused = server.grant(&GrantRequest {
        participant: zero,
        content_id: sealed.header.content_id,
        epoch: 0,
    });

    assert!(
        matches!(refused, Err(GrantError::BadRecipient)),
        "{refused:?}"
    );
}

#[test]
fn epoch_n_plus_1_key_cannot_open_epoch_n_content() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let next = server
        .grant(&request(&alice(), content_id, 2))
        .unwrap()
        .open(&alice(), &signer().verifying_key(), &content_id)
        .unwrap();

    // As issued, labelled epoch 2.
    assert!(matches!(
        open_epoch(&sealed, 1, &next),
        Err(SealError::Authentication { chunk: 1, epoch: 1 })
    ));
    // Relabelled as epoch 1: its bytes still do not open epoch 1.
    let relabelled: EpochKey = next
        .to_string()
        .replacen("seale1_2_", "seale1_1_", 1)
        .parse()
        .unwrap();
    assert!(matches!(
        open_epoch(&sealed, 1, &relabelled),
        Err(SealError::Authentication { chunk: 1, epoch: 1 })
    ));
}

#[test]
fn grant_wrapped_to_another_participant_fails() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let grant = server.grant(&request(&alice(), content_id, 0)).unwrap();

    let opened = grant.open(&bob(), &signer().verifying_key(), &content_id);

    assert!(matches!(opened, Err(GrantError::Unwrap)), "{opened:?}");
}

#[test]
fn grant_with_a_bad_signature_is_rejected() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let grant = server.grant(&request(&alice(), content_id, 1)).unwrap();
    let server_key = signer().verifying_key();
    let rejected = |result: Result<EpochKey, GrantError>| {
        assert!(
            matches!(result, Err(GrantError::BadSignature)),
            "{result:?}"
        );
    };

    let mut tampered = grant.clone();
    tampered.wrapped_key[40] ^= 1;
    rejected(tampered.open(&alice(), &server_key, &content_id));

    let mut other_epoch = grant.clone();
    other_epoch.epoch = 2;
    rejected(other_epoch.open(&alice(), &server_key, &content_id));

    rejected(grant.open(&alice(), &server_key, &ContentId([7; 16])));

    let impostor = SigningKey::from_bytes(&[8; 32]).verifying_key();
    rejected(grant.open(&alice(), &impostor, &content_id));
}

#[test]
fn restarted_server_derives_the_same_key() {
    let sealed = sealed();
    let content_id = sealed.header.content_id;
    let first = server(&sealed.master);
    let restarted = server(&sealed.master.to_string().parse().unwrap());

    let before = first
        .grant(&request(&alice(), content_id, 2))
        .unwrap()
        .open(&alice(), &signer().verifying_key(), &content_id)
        .unwrap();
    let after = restarted
        .grant(&request(&alice(), content_id, 2))
        .unwrap()
        .open(&alice(), &signer().verifying_key(), &content_id)
        .unwrap();

    assert_eq!(before.to_string(), after.to_string());
    assert_eq!(
        after.to_string(),
        sealed.master.epoch_key(&content_id, 2).to_string()
    );
}

#[test]
fn grant_reveals_no_participant_identity() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let req = request(&alice(), content_id, 1);

    let one = server.grant(&req).unwrap();
    let two = server.grant(&req).unwrap();

    assert_ne!(one.wrapped_key, two.wrapped_key);
    assert_ne!(one.signature, two.signature);
    let identity = alice().public().to_bytes();
    for grant in [&one, &two] {
        assert!(
            !grant
                .wrapped_key
                .windows(identity.len())
                .any(|window| window == identity)
        );
    }
}

/// A secret's stored bytes load back into the same secret.
#[test]
fn secret_bytes_round_trip() {
    let secret = RecipientSecret::generate().unwrap();
    let bytes = secret.to_bytes();
    let loaded = RecipientSecret::from_bytes(&bytes);
    assert_eq!(*loaded.to_bytes(), *bytes);
    assert_eq!(loaded.public(), secret.public());
}
