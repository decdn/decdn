use crate::{
    CHUNK_PLAINTEXT, ContentId, Entitlement, EntitlementError, EpochKey, GRANT_LEN,
    GRANT_REQUEST_LEN, GRANT_SIGNATURE_LEN, Grant, GrantError, GrantRequest, GrantSignature,
    HEADER_LEN, Header, KeyServer, MasterKey, Opener, RECIPIENT_KEY_LEN, RecipientKey,
    RecipientSecret, SERVER_KEY_LEN, SealError, ServerKey, ServerVerifyingKey,
};

/// Allows the listed participants every epoch of every object.
struct Allow(Vec<RecipientKey>);

impl Entitlement for Allow {
    fn allows(
        &self,
        participant: &RecipientKey,
        _: &ContentId,
        _: u64,
    ) -> Result<bool, EntitlementError> {
        Ok(self.0.contains(participant))
    }
}

fn alice() -> RecipientSecret {
    RecipientSecret::from_bytes(&[1; 32])
}

fn bob() -> RecipientSecret {
    RecipientSecret::from_bytes(&[2; 32])
}

fn signer() -> ServerKey {
    ServerKey::from_seed(&[9; 32])
}

fn server_key() -> ServerVerifyingKey {
    signer().verifying_key()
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
    let key = grant.open(&alice(), &server_key(), &content_id).unwrap();

    assert_eq!((key.content_id(), key.epoch()), (content_id, 1));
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
fn malformed_participant_key_is_refused() {
    // Wrong length.
    assert!(matches!(
        RecipientKey::from_bytes(&[0; 32]),
        Err(GrantError::BadRecipient)
    ));
    // Right length, but every ML-KEM coefficient is above the modulus.
    assert!(matches!(
        RecipientKey::from_bytes(&[0xff; RECIPIENT_KEY_LEN]),
        Err(GrantError::BadRecipient)
    ));
}

#[test]
fn epoch_n_plus_1_key_cannot_open_epoch_n_content() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let next = server
        .grant(&request(&alice(), content_id, 2))
        .unwrap()
        .open(&alice(), &server_key(), &content_id)
        .unwrap();

    // As issued, labelled epoch 2.
    assert!(matches!(
        open_epoch(&sealed, 1, &next),
        Err(SealError::Authentication { chunk: 1, epoch: 1 })
    ));
    // Relabelled as epoch 1: its bytes still do not open epoch 1.
    let relabelled: EpochKey = next
        .to_string()
        .replacen(
            &format!("seale1_{content_id}_2_"),
            &format!("seale1_{content_id}_1_"),
            1,
        )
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

    let opened = grant.open(&bob(), &server_key(), &content_id);

    assert!(matches!(opened, Err(GrantError::Unwrap)), "{opened:?}");
}

#[test]
fn grant_with_a_bad_signature_is_rejected() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let grant = server.grant(&request(&alice(), content_id, 1)).unwrap();
    let rejected = |result: Result<EpochKey, GrantError>| {
        assert!(
            matches!(result, Err(GrantError::BadSignature)),
            "{result:?}"
        );
    };

    let mut tampered = grant.clone();
    tampered.wrapped_key[40] ^= 1;
    rejected(tampered.open(&alice(), &server_key(), &content_id));

    let mut other_epoch = grant.clone();
    other_epoch.epoch = 2;
    rejected(other_epoch.open(&alice(), &server_key(), &content_id));

    rejected(grant.open(&alice(), &server_key(), &ContentId([7; 16])));

    let impostor = ServerKey::from_seed(&[8; 32]).verifying_key();
    rejected(grant.open(&alice(), &impostor, &content_id));
}

/// A grant needs both signatures: a valid Ed25519 half with a foreign ML-DSA
/// half fails, and so does the reverse.
#[test]
fn grant_needs_both_signatures() {
    let sealed = sealed();
    let server = server(&sealed.master);
    let content_id = sealed.header.content_id;
    let grant = server.grant(&request(&alice(), content_id, 1)).unwrap();
    let other = server.grant(&request(&alice(), content_id, 2)).unwrap();
    let ours = grant.signature.to_bytes();
    let theirs = other.signature.to_bytes();

    for (ed25519, ml_dsa) in [(&ours, &theirs), (&theirs, &ours)] {
        let mut spliced = ed25519[..64].to_vec();
        spliced.extend_from_slice(&ml_dsa[64..]);
        let mut mixed = grant.clone();
        mixed.signature = GrantSignature::from_bytes(&spliced).unwrap();
        let opened = mixed.open(&alice(), &server_key(), &content_id);
        assert!(
            matches!(opened, Err(GrantError::BadSignature)),
            "{opened:?}"
        );
    }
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
        .open(&alice(), &server_key(), &content_id)
        .unwrap();
    let after = restarted
        .grant(&request(&alice(), content_id, 2))
        .unwrap()
        .open(&alice(), &server_key(), &content_id)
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
                .windows(32)
                .any(|window| identity.windows(32).any(|part| part == window))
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

/// Public keys, server keys and signatures round-trip through their bytes.
#[test]
fn public_bytes_round_trip() {
    let recipient = alice().public();
    let bytes = recipient.to_bytes();
    assert_eq!(bytes.len(), RECIPIENT_KEY_LEN);
    assert_eq!(RecipientKey::from_bytes(&bytes).unwrap(), recipient);

    let server = ServerKey::generate().unwrap();
    let reloaded = ServerKey::from_seed(&server.to_seed());
    assert_eq!(reloaded.verifying_key(), server.verifying_key());
    let bytes = server.verifying_key().to_bytes();
    assert_eq!(bytes.len(), SERVER_KEY_LEN);
    assert_eq!(
        ServerVerifyingKey::from_bytes(&bytes).unwrap(),
        server.verifying_key()
    );
    assert!(matches!(
        ServerVerifyingKey::from_bytes(&bytes[1..]),
        Err(GrantError::BadServerKey)
    ));

    let sealed = sealed();
    let grant = KeyServer::new(sealed.master.clone(), server, Allow(vec![recipient]))
        .grant(&request(&alice(), sealed.header.content_id, 0))
        .unwrap();
    let bytes = grant.signature.to_bytes();
    assert_eq!(bytes.len(), GRANT_SIGNATURE_LEN);
    assert_eq!(GrantSignature::from_bytes(&bytes).unwrap(), grant.signature);
    assert!(matches!(
        GrantSignature::from_bytes(&bytes[1..]),
        Err(GrantError::BadSignature)
    ));
}

#[test]
fn grants_and_requests_round_trip_through_bytes() {
    let sealed = sealed();
    let req = request(&alice(), sealed.header.content_id, 2);
    let bytes = req.to_bytes();
    assert_eq!(bytes.len(), GRANT_REQUEST_LEN);
    let decoded = GrantRequest::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.participant, alice().public());
    assert_eq!(decoded.content_id, sealed.header.content_id);
    assert_eq!(decoded.epoch, 2);
    assert!(matches!(
        GrantRequest::from_bytes(&bytes[1..]),
        Err(GrantError::BadRequest)
    ));

    let grant = server(&sealed.master).grant(&decoded).unwrap();
    let bytes = grant.to_bytes();
    assert_eq!(bytes.len(), GRANT_LEN);
    let decoded = Grant::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.to_bytes(), bytes);
    let key = decoded
        .open(&alice(), &server_key(), &sealed.header.content_id)
        .unwrap();
    assert_eq!(
        open_epoch(&sealed, 2, &key).unwrap(),
        sealed.plain[2 * CHUNK_PLAINTEXT..]
    );
    for bad in [&bytes[1..], &[bytes.as_slice(), &[0]].concat()] {
        assert!(matches!(Grant::from_bytes(bad), Err(GrantError::BadGrant)));
    }

    // A flipped epoch decodes but no longer verifies.
    let mut flipped = bytes;
    flipped[0] ^= 1;
    let decoded = Grant::from_bytes(&flipped).unwrap();
    assert!(matches!(
        decoded.open(&alice(), &server_key(), &sealed.header.content_id),
        Err(GrantError::BadSignature)
    ));
}

/// An entitlement whose records cannot be read.
struct Unavailable;

impl Entitlement for Unavailable {
    fn allows(&self, _: &RecipientKey, _: &ContentId, _: u64) -> Result<bool, EntitlementError> {
        Err("database is down".into())
    }
}

/// An entitlement that cannot decide is an error apart from a refusal, with
/// its cause.
#[test]
fn an_entitlement_that_fails_is_not_a_refusal() {
    use std::error::Error as _;

    let server = KeyServer::new(MasterKey::generate().unwrap(), signer(), Unavailable);
    let err = server
        .grant(&request(&alice(), ContentId([7; 16]), 0))
        .unwrap_err();
    assert!(matches!(err, GrantError::Entitlement(_)), "{err:?}");
    assert_eq!(err.source().unwrap().to_string(), "database is down");
}

/// A participant key works as a map key, so an entitlement can look it up.
#[test]
fn a_recipient_key_is_a_map_key() {
    let set: std::collections::HashSet<RecipientKey> = [alice().public()].into();
    let decoded = RecipientKey::from_bytes(&alice().public().to_bytes()).unwrap();
    assert!(set.contains(&decoded));
    assert!(!set.contains(&bob().public()));
}

/// The keys of a seed match the ones an independent implementation derives,
/// and a grant it writes opens to the epoch key it wrapped.
#[test]
fn grants_match_the_known_answers() {
    use crate::test_support::{vector, vector_array, vector_content_id, vector_master};
    use sha2::{Digest as _, Sha256};

    let server = ServerKey::from_seed(&vector_array("server_seed")).verifying_key();
    assert_eq!(
        Sha256::digest(server.to_bytes()).as_slice(),
        vector("server_key_sha256")
    );
    let me = RecipientSecret::from_bytes(&vector_array("recipient_secret"));
    assert_eq!(
        Sha256::digest(me.public().to_bytes()).as_slice(),
        vector("recipient_key_sha256")
    );

    let id = vector_content_id();
    let grant = Grant::from_bytes(&vector("grant_7")).unwrap();
    let key = grant.open(&me, &server, &id).unwrap();
    assert_eq!(
        key.to_string(),
        vector_master().epoch_key(&id, 7).to_string()
    );
}
