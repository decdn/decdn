use super::*;

#[test]
fn master_and_epoch_key_text_round_trip() {
    let master = MasterKey::generate().unwrap();
    let text = master.to_string();
    assert!(text.starts_with("sealm1_"));
    let parsed: MasterKey = text.parse().unwrap();
    assert_eq!(parsed.to_string(), text);

    let id = ContentId::generate().unwrap();
    let epoch_key = master.epoch_key(&id, 7);
    let text = epoch_key.to_string();
    assert!(text.starts_with(&format!("seale1_{id}_7_")));
    let parsed: EpochKey = text.parse().unwrap();
    assert_eq!(parsed.content_id(), id);
    assert_eq!(parsed.epoch(), 7);
    assert_eq!(parsed.to_string(), text);
    assert_eq!(parsed.as_bytes(), epoch_key.as_bytes());
}

#[test]
fn key_text_rejects_wrong_prefix_length_and_epoch() {
    let master = MasterKey::generate().unwrap();
    let id = ContentId::generate().unwrap();
    let master_text = master.to_string();
    let epoch_text = master.epoch_key(&id, 3).to_string();
    let body = master_text.strip_prefix("sealm1_").unwrap();

    // Wrong prefix, and each text form fed to the other parser.
    assert!(format!("sealx1_{body}").parse::<MasterKey>().is_err());
    assert!(epoch_text.parse::<MasterKey>().is_err());
    assert!(master_text.parse::<EpochKey>().is_err());
    // Wrong length.
    assert!(
        format!("sealm1_{}", &body[..body.len() - 1])
            .parse::<MasterKey>()
            .is_err()
    );
    assert!(format!("sealm1_{body}A").parse::<MasterKey>().is_err());
    assert!("sealm1_".parse::<MasterKey>().is_err());
    // Bad epoch: missing, empty, signed, non-numeric, out of range.
    for epoch in ["", "_", "+3_", "x_", "18446744073709551616_"] {
        let text = format!("seale1_{id}_{epoch}{body}");
        assert!(text.parse::<EpochKey>().is_err(), "epoch {epoch:?}");
    }
    assert!(format!("seale1_{id}_3_{body}").parse::<EpochKey>().is_ok());
    // Bad content id: missing, short, not hex.
    for id in ["", "ab_", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz_"] {
        let text = format!("seale1_{id}3_{body}");
        assert!(text.parse::<EpochKey>().is_err(), "content id {id:?}");
    }
    // Not base64url.
    assert!(
        format!("sealm1_{}", "!".repeat(43))
            .parse::<MasterKey>()
            .is_err()
    );
    assert!(matches!(
        "nonsense".parse::<MasterKey>(),
        Err(SealError::BadKey)
    ));
}

#[test]
fn key_debug_hides_bytes() {
    let master = MasterKey::generate().unwrap();
    let id = ContentId::generate().unwrap();
    let epoch_key = master.epoch_key(&id, 1);
    let body = master.to_string();
    let body = body.strip_prefix("sealm1_").unwrap();
    let epoch_text = epoch_key.to_string();
    let epoch_body = epoch_text.strip_prefix(&format!("seale1_{id}_1_")).unwrap();
    for shown in [format!("{master:?}"), format!("{epoch_key:?}")] {
        assert!(!shown.contains(body), "{shown}");
        assert!(!shown.contains(epoch_body), "{shown}");
    }
    assert_eq!(format!("{master:?}"), "MasterKey(..)");
    assert_eq!(
        format!("{epoch_key:?}"),
        format!("EpochKey {{ content_id: {id}, epoch: 1, key: .. }}")
    );
}

#[test]
fn epoch_text_rejects_leading_zeros_but_accepts_zero() {
    let master = MasterKey::generate().unwrap();
    let id = ContentId::generate().unwrap();
    let zero = master.epoch_key(&id, 0).to_string();
    assert_eq!(zero.parse::<EpochKey>().unwrap().epoch(), 0);
    let body = zero.strip_prefix(&format!("seale1_{id}_0_")).unwrap();
    for (epoch, ok) in [("00", false), ("01", false), ("10", true)] {
        let parsed = format!("seale1_{id}_{epoch}_{body}").parse::<EpochKey>();
        assert_eq!(parsed.is_ok(), ok, "epoch {epoch}");
    }
}

#[test]
fn epoch_key_is_deterministic_and_differs_per_epoch_and_per_content_id() {
    let master = MasterKey::generate().unwrap();
    let id = ContentId([1; 16]);
    let other_id = ContentId([2; 16]);

    let a = master.epoch_key(&id, 0);
    assert_eq!(a.as_bytes(), master.epoch_key(&id, 0).as_bytes());
    assert_ne!(a.as_bytes(), master.epoch_key(&id, 1).as_bytes());
    assert_ne!(a.as_bytes(), master.epoch_key(&other_id, 0).as_bytes());
    let other_master = MasterKey::generate().unwrap();
    assert_ne!(a.as_bytes(), other_master.epoch_key(&id, 0).as_bytes());
}

#[test]
fn content_id_hex_round_trips_and_rejects_bad_text() {
    let id = ContentId([0xab; 16]);
    let text = id.to_string();
    assert_eq!(text, "ab".repeat(16));
    assert_eq!(text.parse::<ContentId>().unwrap(), id);
    assert!("ab".parse::<ContentId>().is_err());
    assert!("zz".repeat(16).parse::<ContentId>().is_err());
    assert!(format!("{text}00").parse::<ContentId>().is_err());
    assert_ne!(
        ContentId::generate().unwrap(),
        ContentId::generate().unwrap()
    );
}

/// Epoch keys match the ones an independent implementation derives.
#[test]
fn epoch_keys_match_the_known_answers() {
    use crate::test_support::{vector, vector_content_id, vector_master};

    for (epoch, name) in [(0, "epoch_key_0"), (7, "epoch_key_7")] {
        let key = vector_master().epoch_key(&vector_content_id(), epoch);
        assert_eq!(key.as_bytes().as_slice(), vector(name), "{name}");
    }
}
