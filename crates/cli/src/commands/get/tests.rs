use clap::Parser as _;
use decdn_client::uri::UriTarget;
use decdn_common::cli::{Cli, Command, GetArgs};

use std::path::PathBuf;

use crate::commands::interrupt::{Interrupted, stop_message};

use super::{Destination, parse_and_check, streams_one_blob, with_resume_hint};

const HEX: &str = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";

fn get_args(argv: &[&str]) -> GetArgs {
    let cli = Cli::try_parse_from(["decdn", "get"].iter().chain(argv)).unwrap();
    match cli.command {
        Command::Get(get) => *get,
        other => panic!("parsed {other:?}"),
    }
}

fn err_of(argv: &[&str]) -> String {
    format!("{:#}", parse_and_check(&get_args(argv)).unwrap_err())
}

#[test]
fn blob_uri_takes_a_file_or_stdout() {
    let uri = format!("decdn:{}?ns=7", HEX.to_uppercase());
    for out in ["out.bin", "-"] {
        let parsed = parse_and_check(&get_args(&[&uri, "-o", out])).unwrap();
        assert_eq!(parsed.target, UriTarget::Blob);
        assert_eq!(parsed.namespace, Some(7));
        assert_eq!(parsed.to_string(), format!("decdn:{HEX}?ns=7"));
    }
}

#[test]
fn bundle_uri_takes_the_bundle_flags() {
    let uri = format!("decdn:{HEX}/");
    let argv = [
        &uri,
        "-o",
        "dir",
        "--include",
        "*.bin",
        "--jobs",
        "2",
        "--json",
    ];
    let parsed = parse_and_check(&get_args(&argv)).unwrap();
    assert_eq!(parsed.target, UriTarget::Bundle);
}

#[test]
fn entry_uri_takes_the_run_flags() {
    let uri = format!("decdn:{HEX}/models/a%20b%5B1%5D.bin");
    let argv = [&uri, "-o", "dir", "--dry-run", "--overwrite", "--jobs", "1"];
    let parsed = parse_and_check(&get_args(&argv)).unwrap();
    assert_eq!(
        parsed.target,
        UriTarget::BundleEntry("models/a b[1].bin".to_owned())
    );
}

#[test]
fn shared_flags_reach_the_args() {
    let uri = format!("decdn:{HEX}");
    assert_eq!(
        get_args(&[&uri, "-o", "x", "--max-sources", "9"])
            .common
            .max_sources,
        9
    );
}

#[test]
fn bundle_flags_rejected_on_blob_uri() {
    let uri = format!("decdn:{HEX}");
    let err = err_of(&[&uri, "-o", "x", "--jobs", "2", "--overwrite"]);
    assert!(err.contains("--jobs, --overwrite"), "{err}");
    assert!(err.contains("bundle URI"), "{err}");
}

/// A blob URI takes `--dry-run`, which prints its quote, and `--json` with it.
#[test]
fn blob_uri_takes_a_dry_run() {
    let uri = format!("decdn:{HEX}");
    for argv in [
        vec![uri.as_str(), "--dry-run"],
        vec![&uri, "--dry-run", "--json"],
    ] {
        let parsed = parse_and_check(&get_args(&argv)).unwrap();
        assert_eq!(parsed.target, UriTarget::Blob);
    }
    let err = err_of(&[&uri, "--json"]);
    assert!(err.contains("only with --dry-run"), "{err}");
    // `--dry-run` exempts only itself and `--json`.
    let err = err_of(&[&uri, "--dry-run", "--jobs", "2"]);
    assert!(err.contains("--jobs only apply to a bundle URI"), "{err}");
}

#[test]
fn entry_filters_rejected_on_entry_uri() {
    let uri = format!("decdn:{HEX}/a.txt");
    let err = err_of(&[&uri, "-o", "dir", "--exclude", "*", "--select"]);
    assert!(err.contains("--exclude, --select"), "{err}");
}

#[test]
fn stdout_rejected_on_bundle_uri() {
    let err = err_of(&[&format!("decdn:{HEX}/"), "-o", "-"]);
    assert!(
        err.contains("a whole bundle writes to a directory"),
        "{err}"
    );
}

/// Whether `flags` run the blob fetch.
fn routes_to_blob_fetch(flags: &[&str]) -> bool {
    let args = get_args(flags);
    streams_one_blob(&args, &parse_and_check(&args).unwrap())
}

#[test]
fn entry_uri_streams_to_stdout_as_one_blob() {
    let entry = format!("decdn:{HEX}/sintel/Sintel.mkv?ns=1");
    assert!(routes_to_blob_fetch(&[&entry, "-o", "-"]));
    assert!(!routes_to_blob_fetch(&[&entry, "-o", "dir"]));
    assert!(!routes_to_blob_fetch(&[&entry]));
    let blob = format!("decdn:{HEX}");
    assert!(routes_to_blob_fetch(&[&blob, "-o", "-"]));
    assert!(routes_to_blob_fetch(&[&blob]));
    assert!(!routes_to_blob_fetch(&[
        &format!("decdn:{HEX}/"),
        "-o",
        "dir"
    ]));
}

#[test]
fn bundle_flags_rejected_on_entry_uri_to_stdout() {
    let uri = format!("decdn:{HEX}/a.txt");
    let err = err_of(&[&uri, "-o", "-", "--jobs", "2", "--overwrite"]);
    assert!(err.contains("--jobs, --overwrite"), "{err}");
    assert!(err.contains("-o -"), "{err}");
}

#[test]
fn bad_uri_is_an_error() {
    let err = err_of(&[&format!("b3:{HEX}"), "-o", "x"]);
    assert!(err.contains("not a decdn URI"), "{err}");
}

#[test]
fn output_defaults_follow_the_uri_target() {
    let cases = [
        (
            format!("decdn:{HEX}"),
            format!("./{HEX}"),
            None,
            format!("./{HEX}"),
        ),
        // A whole bundle lands in its own `./<hash>/` directory, never `.`.
        (
            format!("decdn:{HEX}/"),
            format!("./{HEX}"),
            None,
            format!("./{HEX}"),
        ),
        (
            format!("decdn:{HEX}/models/a.bin"),
            ".".to_owned(),
            Some("a.bin"),
            "./a.bin".to_owned(),
        ),
        (
            format!("decdn:{HEX}/top.bin"),
            ".".to_owned(),
            Some("top.bin"),
            "./top.bin".to_owned(),
        ),
    ];
    for (uri, path, entry_name, shown) in cases {
        let args = get_args(&[&uri]);
        let parsed = parse_and_check(&args).unwrap();
        let dest = Destination::of(&args, &parsed);
        assert_eq!(dest.path, PathBuf::from(&path), "{uri}");
        assert_eq!(dest.entry_name.as_deref(), entry_name, "{uri}");
        assert_eq!(dest.shown(), PathBuf::from(&shown), "{uri}");
        assert!(dest.defaulted, "{uri}");
    }
}

#[test]
fn an_explicit_output_is_kept_as_given() {
    let uri = format!("decdn:{HEX}/models/a.bin");
    let args = get_args(&[&uri, "-o", "dir"]);
    let parsed = parse_and_check(&args).unwrap();
    let dest = Destination::of(&args, &parsed);
    assert_eq!(
        dest,
        Destination {
            path: PathBuf::from("dir"),
            entry_name: None,
            defaulted: false,
        }
    );
}

/// The line `main` prints for an interrupt that `get` returns for `argv`.
fn interrupt_line(argv: &[&str]) -> String {
    let err = with_resume_hint::<()>(&get_args(argv), Err(Interrupted.into())).unwrap_err();
    stop_message(&err).unwrap()
}

/// A default destination and a relative `-o` resolve against the current
/// directory, so an interrupt names it on the blob and the bundle route alike.
#[test]
fn an_interrupt_names_the_current_directory_for_a_relative_destination() {
    let named = format!(
        "interrupted; run the same command again from {} to resume",
        std::env::current_dir().unwrap().display()
    );
    let blob = format!("decdn:{HEX}");
    let bundle = format!("decdn:{HEX}/");
    assert_eq!(interrupt_line(&[&blob]), named);
    assert_eq!(interrupt_line(&[&bundle]), named);
    assert_eq!(interrupt_line(&[&blob, "-o", "out.bin"]), named);
    assert_eq!(interrupt_line(&[&bundle, "-o", "sub/dir"]), named);
}

/// An absolute `-o` holds its resume state wherever a re-run starts, and `-o -`
/// keeps none: neither names a directory.
#[test]
fn an_interrupt_names_no_directory_for_an_absolute_or_stdout_destination() {
    let plain = "interrupted; run the same command again to resume";
    let absolute = std::env::temp_dir().join("out.bin");
    let absolute = absolute.to_str().unwrap();
    let blob = format!("decdn:{HEX}");
    assert_eq!(interrupt_line(&[&blob, "-o", absolute]), plain);
    assert_eq!(interrupt_line(&[&blob, "-o", "-"]), plain);
    assert_eq!(
        interrupt_line(&[&format!("decdn:{HEX}/model.bin"), "-o", "-"]),
        plain
    );
}

/// Without `-o`, a blob and a whole bundle share the default `./<hash>` (the
/// file, and the bundle's own directory), and an entry's default directory
/// is `.`. Its landing name is the last segment of its path.
#[test]
fn the_default_path_follows_the_target() {
    for (uri, path, name) in [
        (format!("decdn:{HEX}"), format!("./{HEX}"), None),
        (format!("decdn:{HEX}/"), format!("./{HEX}"), None),
        (
            format!("decdn:{HEX}/models/a.bin"),
            ".".to_owned(),
            Some("a.bin"),
        ),
        (format!("decdn:{HEX}/.env"), ".".to_owned(), Some(".env")),
    ] {
        let parsed = parse_and_check(&get_args(&[&uri])).unwrap();
        assert_eq!(super::default_path(&parsed), PathBuf::from(path), "{uri}");
        assert_eq!(super::default_entry_name(&parsed).as_deref(), name, "{uri}");
    }
}

/// A file at a whole bundle's default `./<hash>` (a blob pull of the same
/// hash wrote it) is refused, naming the file, the likely cause and both
/// remedies. A directory, an absent path and every other target pass.
#[test]
fn a_file_at_the_bundles_directory_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join(HEX);
    std::fs::write(&file, b"{}").unwrap();
    let bundle = parse_and_check(&get_args(&[&format!("decdn:{HEX}/")])).unwrap();
    let err = super::refuse_file_at_bundle_dir(&bundle, &file).unwrap_err();
    let msg = format!("{err:#}");
    for part in [
        &format!("{} exists and is not a directory", file.display()),
        &format!("`decdn get decdn:{HEX}` (without the trailing `/`)"),
        "remove it",
        "`-o <dir>`",
    ] {
        assert!(msg.contains(part), "{part:?} missing from: {msg}");
    }

    let blob = parse_and_check(&get_args(&[&format!("decdn:{HEX}")])).unwrap();
    super::refuse_file_at_bundle_dir(&blob, &file).unwrap();
    let entry = parse_and_check(&get_args(&[&format!("decdn:{HEX}/a.bin")])).unwrap();
    super::refuse_file_at_bundle_dir(&entry, &file).unwrap();
    super::refuse_file_at_bundle_dir(&bundle, tmp.path()).unwrap();
    super::refuse_file_at_bundle_dir(&bundle, &tmp.path().join("absent")).unwrap();
}

/// `--unseal` repeats, and each value is an epoch key or the master key.
#[test]
fn unseal_flag_is_repeatable_and_parses_both_key_kinds() {
    let master = decdn_seal::MasterKey::generate().unwrap();
    let epoch = master
        .epoch_key(&decdn_seal::ContentId([7; 16]), 2)
        .to_string();
    let uri = format!("decdn:{HEX}");
    let args = get_args(&[
        &uri,
        "-o",
        "-",
        "--unseal",
        &epoch,
        "--unseal",
        &master.to_string(),
    ]);
    assert_eq!(args.unseal.len(), 2);
    let set = super::key_set(&args).unwrap().unwrap();
    let shown = format!("{set:?}");
    assert!(shown.contains("epoch: 2"), "{shown}");
    assert!(shown.contains("master: true"), "{shown}");

    assert!(super::key_set(&get_args(&[&uri])).unwrap().is_none());

    let two_masters = get_args(&[
        &uri,
        "--unseal",
        &master.to_string(),
        "--unseal",
        &master.to_string(),
    ]);
    let err = format!("{:#}", super::key_set(&two_masters).unwrap_err());
    assert!(err.contains("one master key"), "{err}");
}

/// `--unseal` takes a blob URI, and an entry URI only to stdout; a whole
/// bundle or an entry into a directory is refused, naming both targets.
#[test]
fn unseal_rejected_on_bundle_uri() {
    let key = decdn_seal::MasterKey::generate().unwrap().to_string();
    for argv in [
        vec![format!("decdn:{HEX}/"), "-o".into(), "dir".into()],
        vec![format!("decdn:{HEX}/a.bin"), "-o".into(), "dir".into()],
    ] {
        let mut argv = argv;
        argv.extend(["--unseal".to_owned(), key.clone()]);
        let argv: Vec<&str> = argv.iter().map(String::as_str).collect();
        let err = err_of(&argv);
        assert!(err.contains("--unseal"), "{err}");
        assert!(err.contains("`decdn:<hash>`"), "{err}");
        assert!(err.contains("`-o -`"), "{err}");
    }
    let blob = format!("decdn:{HEX}");
    let entry = format!("decdn:{HEX}/a.bin");
    parse_and_check(&get_args(&[&blob, "-o", "x", "--unseal", &key])).unwrap();
    parse_and_check(&get_args(&[&entry, "-o", "-", "--unseal", &key])).unwrap();
}

/// An unsealed run to a file resumes its download, so a stop names the
/// directory to run it again from; to stdout it keeps nothing to resume.
#[test]
fn an_unsealed_run_to_a_file_names_its_resume_dir() {
    let uri = format!("decdn:{HEX}");
    let file = get_args(&[&uri, "-o", "out.bin", "--unseal", "env:K"]);
    assert_eq!(
        super::resume_dir(&file),
        Some(std::env::current_dir().unwrap())
    );
    let stdout = get_args(&[&uri, "-o", "-", "--unseal", "env:K"]);
    assert_eq!(super::resume_dir(&stdout), None);
}

/// `--unseal` and `--dry-run` do not go together: a dry run writes no
/// plaintext, so clap refuses the pair and names both flags.
#[test]
fn unseal_rejected_with_dry_run() {
    let key = decdn_seal::MasterKey::generate().unwrap().to_string();
    let uri = format!("decdn:{HEX}");
    let parsed = Cli::try_parse_from(["decdn", "get", &uri, "--dry-run", "--unseal", &key]);
    let err = parsed.unwrap_err().to_string();
    assert!(err.contains("--unseal"), "{err}");
    assert!(err.contains("--dry-run"), "{err}");
}

/// A malformed key ends the run before any config, key or network step, and
/// writes nothing.
#[tokio::test]
async fn malformed_key_fails_before_any_fetch() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out.bin");
    let uri = format!("decdn:{HEX}");
    let out_arg = out.to_str().unwrap();
    let missing_config = tmp.path().join("no-such-config.toml");
    for key in [
        "sealm1_not-a-key",
        "seale1_x_abc",
        "env:DECDN_TEST_UNSET_UNSEAL_KEY",
        "$DECDN_TEST_UNSET_UNSEAL_KEY",
    ] {
        let args = get_args(&[&uri, "-o", out_arg, "--unseal", key]);
        let err = super::get(&args, Some(&missing_config)).await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("--unseal"), "{key}: {msg}");
        assert!(!msg.contains("no-such-config"), "{key}: {msg}");
        // A mistyped key is still a secret.
        for secret in ["not-a-key", "x_abc"] {
            assert!(!msg.contains(secret), "{key}: {msg}");
        }
    }
    assert!(!out.exists());
}

/// Keys that cannot open epoch 0, where every sealed blob starts, end the
/// run before any fetch, with an error that names epoch 0.
#[tokio::test]
async fn keys_without_epoch_zero_fail_before_any_fetch() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out.bin");
    let missing_config = tmp.path().join("no-such-config.toml");
    let master = decdn_seal::MasterKey::generate().unwrap();
    let id = decdn_seal::ContentId([7; 16]);
    let (one, two) = (
        master.epoch_key(&id, 1).to_string(),
        master.epoch_key(&id, 2).to_string(),
    );
    let uri = format!("decdn:{HEX}");
    let out_arg = out.to_str().unwrap();
    let args = get_args(&[&uri, "-o", out_arg, "--unseal", &one, "--unseal", &two]);
    let err = super::get(&args, Some(&missing_config)).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("epoch 0"), "{msg}");
    assert!(!msg.contains("no-such-config"), "{msg}");
    assert!(!out.exists());

    let zero = master.epoch_key(&id, 0).to_string();
    let with_zero = get_args(&[&uri, "--unseal", &zero, "--unseal", &two]);
    assert!(super::key_set(&with_zero).unwrap().is_some());
    let with_master = get_args(&[&uri, "--unseal", &master.to_string()]);
    assert!(super::key_set(&with_master).unwrap().is_some());
}

/// An `--unseal` run into an existing directory ends before any fetch; the
/// error names the directory and asks for a file path.
#[tokio::test]
async fn unseal_into_a_directory_fails_before_any_fetch() {
    let tmp = tempfile::tempdir().unwrap();
    let missing_config = tmp.path().join("no-such-config.toml");
    let key = decdn_seal::MasterKey::generate().unwrap().to_string();
    let uri = format!("decdn:{HEX}");
    let dir = tmp.path().to_str().unwrap();
    let args = get_args(&[&uri, "-o", dir, "--unseal", &key]);
    let err = super::get(&args, Some(&missing_config)).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("is a directory"), "{msg}");
    assert!(msg.contains(dir), "{msg}");
    assert!(!msg.contains("no-such-config"), "{msg}");
    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);

    // Without `--unseal`, and to stdout, the check passes.
    super::check_unseal_dest(&get_args(&[&uri, "-o", dir]), tmp.path()).unwrap();
    let stdout = get_args(&[&uri, "-o", "-", "--unseal", &key]);
    super::check_unseal_dest(&stdout, std::path::Path::new("-")).unwrap();
}

/// An `--unseal` run to a device ends before any fetch: the plaintext would
/// take the device's place.
#[cfg(unix)]
#[tokio::test]
async fn unseal_to_a_device_fails_before_any_fetch() {
    let tmp = tempfile::tempdir().unwrap();
    let missing_config = tmp.path().join("no-such-config.toml");
    let key = decdn_seal::MasterKey::generate().unwrap().to_string();
    let uri = format!("decdn:{HEX}");
    let args = get_args(&[&uri, "-o", "/dev/null", "--unseal", &key]);
    let err = super::get(&args, Some(&missing_config)).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("is not a regular file"), "{msg}");
    assert!(!msg.contains("no-such-config"), "{msg}");
}

/// A dangling symlink at the bundle's directory blocks it too: the pull could
/// not create the directory there either.
#[cfg(unix)]
#[test]
fn a_dangling_link_at_the_bundles_directory_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let link = tmp.path().join(HEX);
    std::os::unix::fs::symlink(tmp.path().join("gone"), &link).unwrap();
    let bundle = parse_and_check(&get_args(&[&format!("decdn:{HEX}/")])).unwrap();
    super::refuse_file_at_bundle_dir(&bundle, &link).unwrap_err();
}
