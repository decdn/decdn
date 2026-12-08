use std::ffi::OsString;
use std::sync::atomic::AtomicBool;

use super::resolve;

fn no_env(_: &str) -> Option<OsString> {
    None
}

fn no_stdin() -> anyhow::Result<String> {
    anyhow::bail!("stdin is not read in this case")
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
        resolve("env:DECDN_KEY", env, no_stdin, &taken).unwrap(),
        "sealm1_fromenv"
    );

    let stdin = || Ok("seale1_3_fromstdin\r\n".to_owned());
    assert_eq!(
        resolve("-", no_env, stdin, &taken).unwrap(),
        "seale1_3_fromstdin"
    );
}

/// A non-terminal stdin gives its first line; an empty line is no key.
#[test]
fn empty_stdin_line_is_an_error() {
    let taken = AtomicBool::new(false);
    let stdin = || Ok("\n".to_owned());
    let err = resolve("-", no_env, stdin, &taken).unwrap_err().to_string();
    assert!(err.contains("no key"), "{err}");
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
    let err = resolve("env:DECDN_NO_SUCH_KEY", no_env, no_stdin, &taken)
        .unwrap_err()
        .to_string();
    assert!(err.contains("DECDN_NO_SUCH_KEY"), "{err}");
    assert!(err.contains("not set"), "{err}");
}

/// `$NAME` is not a key form: a shell would expand it into argv.
#[test]
fn dollar_form_is_an_error() {
    let taken = AtomicBool::new(false);
    let env = |_: &str| Some(OsString::from("sealm1_fromenv"));
    let err = resolve("$DECDN_KEY", env, no_stdin, &taken)
        .unwrap_err()
        .to_string();
    assert!(err.contains("env:NAME"), "{err}");
}

#[test]
fn other_text_is_an_error_that_does_not_echo_it() {
    let taken = AtomicBool::new(false);
    let err = resolve("hunter2", no_env, no_stdin, &taken)
        .unwrap_err()
        .to_string();
    assert!(!err.contains("hunter2"), "{err}");
    assert!(err.contains("env:NAME"), "{err}");
}

/// A key typed after `env:` is not a variable name, and the error does not
/// repeat it.
#[test]
fn a_key_after_env_is_an_error_that_does_not_echo_it() {
    let taken = AtomicBool::new(false);
    for spec in ["env:sealm1_hunter2", "env:seale1_00_0_hunter2"] {
        let err = resolve(spec, no_env, no_stdin, &taken)
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2"), "{err}");
        assert!(err.contains("not a key"), "{err}");
    }
}
