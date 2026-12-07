use std::ffi::OsString;
use std::sync::atomic::AtomicBool;

use super::resolve;

fn no_env(_: &str) -> Option<OsString> {
    None
}

fn no_stdin() -> std::io::Result<String> {
    Err(std::io::Error::other("stdin is not read in this case"))
}

#[test]
fn literal_env_and_stdin_forms_resolve() {
    let taken = AtomicBool::new(false);
    assert_eq!(
        resolve("seale1_0_abc", no_env, no_stdin, &taken).unwrap(),
        "seale1_0_abc"
    );
    assert_eq!(
        resolve("sealm1_xyz", no_env, no_stdin, &taken).unwrap(),
        "sealm1_xyz"
    );

    let env = |name: &str| (name == "DECDN_KEY").then(|| OsString::from("sealm1_fromenv\n"));
    assert_eq!(
        resolve("$DECDN_KEY", env, no_stdin, &taken).unwrap(),
        "sealm1_fromenv"
    );

    let stdin = || Ok("seale1_3_fromstdin\r\n".to_owned());
    assert_eq!(
        resolve("-", no_env, stdin, &taken).unwrap(),
        "seale1_3_fromstdin"
    );
}

#[test]
fn second_stdin_key_is_an_error() {
    let taken = AtomicBool::new(false);
    let stdin = || Ok("seale1_0_first\n".to_owned());
    resolve("-", no_env, stdin, &taken).unwrap();
    let err = resolve("-", no_env, stdin, &taken).unwrap_err().to_string();
    assert!(err.contains("one key"), "{err}");
    assert!(err.contains("stdin"), "{err}");
}

#[test]
fn unset_env_var_is_an_error() {
    let taken = AtomicBool::new(false);
    let err = resolve("$DECDN_NO_SUCH_KEY", no_env, no_stdin, &taken)
        .unwrap_err()
        .to_string();
    assert!(err.contains("DECDN_NO_SUCH_KEY"), "{err}");
    assert!(err.contains("not set"), "{err}");
}

#[test]
fn other_text_is_an_error_that_does_not_echo_it() {
    let taken = AtomicBool::new(false);
    let err = resolve("hunter2", no_env, no_stdin, &taken)
        .unwrap_err()
        .to_string();
    assert!(!err.contains("hunter2"), "{err}");
    assert!(err.contains("$NAME"), "{err}");
}
