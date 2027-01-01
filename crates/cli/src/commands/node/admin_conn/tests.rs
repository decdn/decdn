use super::*;

fn token_file(dir: &Path) -> PathBuf {
    AdminToken::path_in(dir)
}

fn located_file(source: &TokenSource) -> &Path {
    match source {
        TokenSource::File { path, .. } => path,
        other => panic!("not a file: {other:?}"),
    }
}

/// The token env var wins over every file; then the directory the command
/// knows, then `DECDN_DATA_DIR`, then the config's.
#[test]
fn the_token_is_looked_for_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("node.toml");
    std::fs::write(&config, "[identity]\ndata_dir = \"/from-config\"\n").unwrap();
    let token = AdminToken::generate();
    let known = Some(Path::new("/known"));
    let env_dir = || Some(OsString::from("/from-env"));

    let source =
        TokenSource::locate_from(Some(token.expose().into()), known, env_dir(), Some(&config));
    assert_eq!(source.read().unwrap(), token);

    let source = TokenSource::locate_from(None, known, env_dir(), Some(&config));
    assert_eq!(located_file(&source), token_file(Path::new("/known")));
    let source = TokenSource::locate_from(None, None, env_dir(), Some(&config));
    assert_eq!(located_file(&source), token_file(Path::new("/from-env")));
    for unset in [None, Some(OsString::new())] {
        let source = TokenSource::locate_from(None, None, unset, Some(&config));
        assert_eq!(located_file(&source), token_file(Path::new("/from-config")));
    }
}

/// A config that does not load is a reason, kept for a `401`, and is not read
/// at all when something else names the directory.
#[test]
fn a_broken_config_is_a_reason_not_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("node.toml");
    std::fs::write(&config, "not toml at all").unwrap();

    let source = TokenSource::locate_from(None, None, None, Some(&config));
    let why = source.read().unwrap_err();
    assert!(why.contains("node.toml"), "{why}");
    assert!(why.contains(TOKEN_ENV), "{why}");
    assert!(!why.contains('\n'), "{why}");

    let source = TokenSource::locate_from(None, None, Some("/from-env".into()), Some(&config));
    assert_eq!(located_file(&source), token_file(Path::new("/from-env")));
}

/// A connection sends the token the file holds now, once it is refreshed.
#[test]
fn a_refresh_takes_the_token_of_the_last_start() {
    let dir = tempfile::tempdir().unwrap();
    let source = TokenSource::File {
        path: token_file(dir.path()),
        given: false,
    };
    let mut admin = AdminConn::dial(
        "http://127.0.0.1:1".to_owned(),
        Duration::from_secs(1),
        source,
    )
    .unwrap();
    assert!(admin.refusal().contains("no token at"));

    for _ in 0..2 {
        let token = AdminToken::generate();
        token.write_to(dir.path()).unwrap();
        admin.refresh().unwrap();
        assert_eq!(admin.token.as_ref().unwrap(), &token);
        assert!(admin.refusal().contains("started again"));
    }
}

/// The client that holds the token does not show it in its `Debug` output.
#[test]
fn a_client_does_not_print_its_token() {
    let token = AdminToken::generate();
    let client = client("http://127.0.0.1:1", Duration::from_secs(1), Some(&token)).unwrap();
    let debug = format!("{client:?}");
    assert!(!debug.contains(token.expose()), "{debug}");
    let source = TokenSource::Env(Some(token.clone()));
    assert!(!format!("{source:?}").contains(token.expose()));
}

/// A `${VAR}` that only the daemon's environment sets does not hide the data
/// directory. One in the directory itself does, and is the reason given.
#[test]
fn only_the_data_dir_of_the_config_is_expanded() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("node.toml");
    let locate = |data_dir: &str| {
        let rpc_url = "${DECDN_TEST_UNSET_RPC_URL}";
        std::fs::write(
            &config,
            format!("[identity]\ndata_dir = '{data_dir}'\n[blockchain]\nrpc_url = '{rpc_url}'\n"),
        )
        .unwrap();
        TokenSource::locate_from(None, None, None, Some(&config))
    };

    let source = locate("/from-config");
    assert_eq!(located_file(&source), token_file(Path::new("/from-config")));

    let why = locate("${DECDN_TEST_UNSET_DIR}").read().unwrap_err();
    assert!(why.contains("DECDN_TEST_UNSET_DIR"), "{why}");
}

/// A node listens on `127.0.0.1` alone, so the token of its file goes to that
/// address alone, and `localhost` is dialed there. The token of the env var is
/// for the node the operator names, wherever it is.
#[test]
fn only_the_address_of_a_node_gets_the_token_of_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let token = AdminToken::generate();
    token.write_to(dir.path()).unwrap();
    let file = TokenSource::locate_from(None, Some(dir.path()), None, None);
    let env = TokenSource::locate_from(Some(token.expose().into()), None, None, None);
    let dial = |url: &str, source: &TokenSource| {
        let mut admin =
            AdminConn::dial(url.to_owned(), Duration::from_secs(1), source.clone()).unwrap();
        // The dashboard refreshes its connections before each read.
        admin.refresh().unwrap();
        admin
    };

    for (url, dialed) in [
        ("http://127.0.0.1:9191", "http://127.0.0.1:9191"),
        ("http://localhost:9191", "http://127.0.0.1:9191/"),
        ("http://LOCALHOST", "http://127.0.0.1/"),
    ] {
        let admin = dial(url, &file);
        assert_eq!(admin.token.as_ref(), Ok(&token), "{url}");
        assert_eq!(admin.url(), dialed);
        let admin = dial(url, &env);
        assert_eq!(admin.token.as_ref(), Ok(&token), "{url}");
        assert_eq!(admin.url(), url, "the operator names this node");
    }
    for url in [
        "http://127.0.0.2:9191",
        "http://127.8.9.10:9191",
        "http://[::1]:9191",
        "http://[::ffff:127.0.0.1]:9191",
        "http://192.0.2.7:9191",
        "http://0.0.0.0:9191",
        "http://[2001:db8::1]:9191",
        "http://node.example:9191",
        "http://localhost.example:9191",
        "http://127.0.0.1.example:9191",
        "http://127.0.0.1@node.example:9191",
    ] {
        let admin = dial(url, &file);
        assert!(admin.token.is_err(), "{url}");
        let why = admin.refusal();
        assert!(why.contains(TOKEN_ENV), "{why}");
        assert!(why.contains("does not name 127.0.0.1"), "{why}");
        assert_eq!(dial(url, &env).token.as_ref(), Ok(&token), "{url}");
    }
}

/// A missing token names each remedy that finds the node's own data
/// directory. A command that works on a data directory of its own does not
/// look in `DECDN_DATA_DIR`, so it names its flag instead.
#[test]
fn a_missing_token_names_the_remedies_that_work() {
    let dir = tempfile::tempdir().unwrap();
    let no_token = format!("no token at {}", token_file(dir.path()).display());

    let looked = TokenSource::locate_from(None, None, Some(dir.path().into()), None);
    let why = looked.read().unwrap_err();
    for text in [
        no_token.as_str(),
        "as the node's user",
        "set DECDN_DATA_DIR to the node's data directory",
        "the --config that names it",
        "set DECDN_ADMIN_TOKEN",
    ] {
        assert!(why.contains(text), "{text:?} is not in {why}");
    }

    let given = TokenSource::locate_from(None, Some(dir.path()), None, None);
    let why = given.read().unwrap_err();
    for text in [
        no_token.as_str(),
        "as the node's user",
        "--data-dir",
        "the --config that names it",
        "set DECDN_ADMIN_TOKEN",
    ] {
        assert!(why.contains(text), "{text:?} is not in {why}");
    }
    assert!(!why.contains(DATA_DIR_ENV), "{why}");
}
