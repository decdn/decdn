use super::*;

#[test]
fn a_value_is_kept_as_it_is_and_an_unusable_one_is_dropped() {
    let longest = "x".repeat(MAX_BYTES);
    for (raw, kept) in [
        ("public, max-age=60", Some("public, max-age=60")),
        ("  no-store ", Some("no-store")),
        ("max-age=nonsense", Some("max-age=nonsense")),
        (longest.as_str(), Some(longest.as_str())),
        ("", None),
        ("   ", None),
        (&"x".repeat(MAX_BYTES + 1), None),
        ("max-age=60\r\nset-cookie: a=b", None),
        ("max-age=60, caf\u{e9}", None),
    ] {
        let value = accept(raw.as_bytes());
        assert_eq!(value.as_ref().map(|v| v.to_str().unwrap()), kept, "{raw:?}");
    }
}

#[test]
fn the_shared_lifetime_is_0_or_s_maxage_or_max_age() {
    for (raw, seconds) in [
        ("max-age=60", Some(60)),
        ("max-age=86400, s-maxage=60", Some(60)),
        ("s-maxage=0, max-age=86400", Some(0)),
        ("public,MAX-AGE = 90 ,immutable", Some(90)),
        ("max-age=\"45\"", Some(45)),
        ("s-maxage=soon, max-age=60", Some(60)),
        ("max-age=99999999999999999999999", Some(u64::MAX)),
        ("max-age=-1", None),
        ("max-age=", None),
        ("max-age", None),
        ("x-max-age=60", None),
        ("public", None),
        ("no-store", Some(0)),
        ("no-cache", Some(0)),
        ("No-Cache , must-revalidate", Some(0)),
        ("max-age=86400, no-cache", Some(0)),
        ("no-store, s-maxage=60, max-age=86400", Some(0)),
        ("no-cache=\"set-cookie\", max-age=60", Some(0)),
        ("x-no-cache, max-age=60", Some(60)),
    ] {
        let value = HeaderValue::from_str(raw).unwrap();
        assert_eq!(shared_max_age(&value), seconds, "{raw}");
    }
}
