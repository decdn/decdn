use super::*;

/// Each token is new, 64 hexadecimal characters, and reads back from the file
/// it is written to, in place of the token an earlier start left there.
#[test]
fn a_written_token_reads_back_and_replaces_the_last_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = AdminToken::path_in(dir.path());
    assert_eq!(path, dir.path().join("admin.token"));

    let first = AdminToken::generate();
    first.write_to(dir.path()).unwrap();
    assert_eq!(AdminToken::read_from(&path).unwrap(), first);

    let second = AdminToken::generate();
    assert_ne!(first, second);
    second.write_to(dir.path()).unwrap();
    assert_eq!(AdminToken::read_from(&path).unwrap(), second);
    assert_eq!(std::fs::read_to_string(&path).unwrap().len(), 64);
    let files = std::fs::read_dir(dir.path()).unwrap().count();
    assert_eq!(files, 1, "no temporary file stays behind");
}

/// The file is owner-only, also when it replaces one that others could read.
#[cfg(unix)]
#[test]
fn the_token_file_is_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let path = AdminToken::path_in(dir.path());
    std::fs::write(&path, "old").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    AdminToken::generate().write_to(dir.path()).unwrap();
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

/// White space around a token is not part of it; anything else that is not 64
/// hexadecimal characters is no token.
#[test]
fn only_sixty_four_hex_characters_are_a_token() {
    let token = AdminToken::generate();
    let parsed = AdminToken::parse(&format!(" {}\n", token.expose())).unwrap();
    assert_eq!(parsed, token);
    for raw in [
        String::new(),
        "ab".repeat(31),
        "ab".repeat(33),
        "zz".repeat(32),
        format!("{}\n{}", "a".repeat(31), "b".repeat(32)),
    ] {
        assert!(AdminToken::parse(&raw).is_none(), "{raw:?}");
    }
}

/// Neither `Debug` nor the error for a file that holds no token shows what it
/// read.
#[test]
fn a_token_is_never_printed() {
    let token = AdminToken::generate();
    assert!(!format!("{token:?}").contains(token.expose()));

    let dir = tempfile::tempdir().unwrap();
    let path = AdminToken::path_in(dir.path());
    std::fs::write(&path, format!("{}ff", token.expose())).unwrap();
    let err = AdminToken::read_from(&path).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(!format!("{err} {err:?}").contains(token.expose()));
}

/// A comparison holds only for the whole token.
#[test]
fn a_token_matches_only_itself() {
    let token = AdminToken::generate();
    assert!(token.matches(token.expose()));
    let mut close = token.expose().to_owned();
    let last = close.pop().unwrap();
    assert!(!token.matches(&close), "a prefix");
    close.push(if last == '0' { '1' } else { '0' });
    assert!(!token.matches(&close), "one character off");
    assert!(!token.matches(""));
}
