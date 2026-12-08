//! `decdn seal` and `decdn seal open` as processes: the command wiring, bare
//! relative paths, and the files a signal leaves behind.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;
use std::process::{Command, Output};

/// The environment variable the key flags read.
const KEY_VAR: &str = "SEAL_TEST_KEY";

/// `decdn` in `dir`, with `key` in [`KEY_VAR`].
fn decdn(dir: &Path, key: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_decdn"));
    command
        .current_dir(dir)
        .env("HOME", dir)
        .env(KEY_VAR, key)
        .args(args);
    command
}

fn run(dir: &Path, key: &str, args: &[&str]) -> Output {
    decdn(dir, key, args).output().unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// A fresh master key.
fn key_gen(dir: &Path) -> String {
    let output = run(dir, "", &["seal", "key-gen"]);
    assert!(output.status.success(), "{}", stderr(&output));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

const KEY: &str = "env:SEAL_TEST_KEY";

#[test]
fn seal_open_checks_the_hash_before_it_writes_to_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let key = key_gen(dir);
    std::fs::write(dir.join("in.bin"), b"the plaintext").unwrap();
    // Bare names, which resolve against the current directory.
    let sealed = run(
        dir,
        &key,
        &[
            "seal",
            "--key",
            KEY,
            "-i",
            "in.bin",
            "-o",
            "in.sealed",
            "--json",
        ],
    );
    assert!(sealed.status.success(), "{}", stderr(&sealed));
    let report: serde_json::Value = serde_json::from_slice(&sealed.stdout).unwrap();
    let uri = report.pointer("/uri").unwrap().as_str().unwrap();

    let open = |hash: &str, out: &str| {
        run(
            dir,
            &key,
            &[
                "seal",
                "open",
                "--key",
                KEY,
                "-i",
                "in.sealed",
                "-o",
                out,
                "--hash",
                hash,
            ],
        )
    };
    let output = open(uri, "-");
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(output.stdout, b"the plaintext");

    let other = blake3::hash(b"other").to_hex();
    let output = open(&other, "-");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "nothing is written unchecked");
    assert!(
        stderr(&output).contains("not the --hash"),
        "{}",
        stderr(&output)
    );

    let output = open(uri, "plain.bin");
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        std::fs::read(dir.join("plain.bin")).unwrap(),
        b"the plaintext"
    );
}

/// A SIGTERM or SIGINT while `decdn seal` fills its temp file removes that
/// file, though the input is still open.
#[cfg(unix)]
#[test]
fn a_signal_to_seal_leaves_no_temp_file() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    for signal in ["-TERM", "-INT"] {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let key = key_gen(dir);
        let staged = || {
            std::fs::read_dir(dir).unwrap().any(|entry| {
                let name = entry.unwrap().file_name();
                name.to_string_lossy().starts_with(".decdn-staged-")
            })
        };
        let wait = |what: &str, done: &mut dyn FnMut() -> bool| {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !done() {
                assert!(Instant::now() < deadline, "{signal}: {what}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };

        // The open stdin keeps the run from finishing.
        let mut child = decdn(dir, &key, &["seal", "--key", KEY, "-i", "-", "-o", "out"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // The signal handlers are in place before the temp file.
        wait("no temp file appeared", &mut || staged());
        let pid = child.id().to_string();
        assert!(
            Command::new("kill")
                .args([signal, &pid])
                .status()
                .unwrap()
                .success()
        );
        let mut status = None;
        wait("the run did not stop", &mut || {
            status = child.try_wait().unwrap();
            status.is_some()
        });

        assert_eq!(status.unwrap().code(), Some(130), "{signal}");
        assert!(!staged(), "{signal}: the temp file is removed");
        assert!(!dir.join("out").exists(), "{signal}");
    }
}
