//! A bad `network.external_addrs` entry stops `decdn node register` before the
//! password prompt or any chain read, and stops `decdn setup` on a node with
//! no key before key generation or any chain read (ADR 019 § Phase 2). Setup
//! on a node with a key checks the entries after it reads the registration
//! state; `crates/e2e/tests/cli_setup_external_addrs.rs` covers that. The
//! error names every bad entry.
//!
//! Drives the real `decdn` binary against a refused RPC port: a command that
//! reached the chain would fail with an RPC error instead of naming the entry.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Output;

use tempfile::TempDir;

/// Bind then drop an ephemeral loopback port, so a connect to it refuses fast.
fn refused_rpc_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);
    format!("http://127.0.0.1:{port}")
}

fn write_config(dir: &Path, external_addrs: &str) -> PathBuf {
    let path = dir.join("node.toml");
    std::fs::write(
        &path,
        format!("[network]\nexternal_addrs = {external_addrs}\n"),
    )
    .expect("write config");
    path
}

fn run(data_dir: &Path, config: &Path, args: &[&str]) -> Output {
    run_with(common::decdn_command(data_dir), data_dir, config, args)
}

fn run_with(
    mut command: std::process::Command,
    data_dir: &Path,
    config: &Path,
    args: &[&str],
) -> Output {
    command
        .args(args)
        .arg("--config")
        .arg(config)
        .arg("--rpc-url")
        .arg(refused_rpc_url())
        .args([
            "--operator-registry-address",
            "0x0000000000000000000000000000000000000002",
        ])
        .arg("--data-dir")
        .arg(data_dir)
        .output()
        .expect("run decdn binary")
}

#[test]
fn setup_refuses_a_private_external_addr_before_generating_keys() {
    let data_dir = TempDir::new().expect("temp data dir");
    let config = write_config(
        data_dir.path(),
        r#"["10.0.0.5:4433", "8.8.8.8:4433", "node.example:4433"]"#,
    );

    let output = run(
        data_dir.path(),
        &config,
        &["setup", "--mbps", "100", "--region", "US"],
    );

    assert!(
        !output.status.success(),
        "setup must fail on a private entry"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("network.external_addrs[0]"), "{stderr}");
    assert!(stderr.contains("network.external_addrs[2]"), "{stderr}");
    assert!(stderr.contains("10.0.0.5"), "{stderr}");
    assert!(
        !stderr.contains("RPC reachable?"),
        "no chain read happened: {stderr}"
    );
    assert!(
        !decdn_common::identity::key_path(data_dir.path()).exists(),
        "no node key is generated before the check"
    );
    assert!(
        !decdn_incentive::eth_identity::keystore_path(data_dir.path()).exists(),
        "no eth keystore is created before the check"
    );
}

#[test]
fn setup_with_explicit_multiaddr_skips_the_external_addrs_check() {
    let data_dir = TempDir::new().expect("temp data dir");
    let config = write_config(data_dir.path(), r#"["10.0.0.5:4433"]"#);

    let output = run(
        data_dir.path(),
        &config,
        &[
            "setup",
            "--mbps",
            "100",
            "--region",
            "US",
            "--dry-run",
            "--multiaddr",
            "/ip4/8.8.8.8/udp/4433/quic-v1",
        ],
    );

    assert!(
        !output.status.success(),
        "the refused RPC still fails setup"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("network.external_addrs"),
        "--multiaddr skips the key: {stderr}"
    );
    assert!(
        stderr.contains("RPC reachable?"),
        "the run got past the check to the chain read: {stderr}"
    );
}

#[test]
fn register_refuses_a_private_external_addr_before_loading_the_signer() {
    let data_dir = TempDir::new().expect("temp data dir");
    let config = write_config(
        data_dir.path(),
        r#"["10.0.0.5:4433", "8.8.8.8:4433", "node.example:4433"]"#,
    );

    let output = run(
        data_dir.path(),
        &config,
        &["node", "register", "--region", "US"],
    );

    assert!(
        !output.status.success(),
        "register must fail on a private entry"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("network.external_addrs[0]"), "{stderr}");
    assert!(stderr.contains("network.external_addrs[2]"), "{stderr}");
    assert!(
        !stderr.to_lowercase().contains("keystore"),
        "the entry fails before the signer loads: {stderr}"
    );
}

#[test]
fn register_note_names_the_config_file_read() {
    let data_dir = TempDir::new().expect("temp data dir");
    let config = write_config(data_dir.path(), r#"["8.8.8.8:4433"]"#);

    let output = run(
        data_dir.path(),
        &config,
        &["node", "register", "--region", "US"],
    );

    assert!(
        !output.status.success(),
        "register still fails without a keystore"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let want = format!(
        "registering network.external_addrs from {}: /ip4/8.8.8.8/udp/4433/quic-v1",
        config.display()
    );
    assert!(stderr.contains(&want), "{stderr}");
}

#[test]
fn register_note_names_the_missing_default_config() {
    // No `--config`, and the isolated HOME holds no `.decdn/node.toml`, so
    // either fallback note names the default path it looked at.
    let home = TempDir::new().expect("temp home");
    let output = common::decdn_command(home.path())
        .args(["node", "register", "--region", "US"])
        .arg("--rpc-url")
        .arg(refused_rpc_url())
        .args([
            "--operator-registry-address",
            "0x0000000000000000000000000000000000000002",
        ])
        .output()
        .expect("run decdn binary");

    assert!(
        !output.status.success(),
        "register still fails without a keystore"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let want = format!(
        "no config file at {}",
        home.path().join(".decdn").join("node.toml").display()
    );
    assert!(stderr.contains(&want), "{stderr}");
}

/// A `${VAR}` entry expands from the environment of the shell that runs the
/// command, and the note names the address it registers before the signer
/// loads. An unset variable fails the command and names the entry.
#[test]
fn register_expands_a_var_entry_from_the_callers_environment() {
    let var = "DECDN_TEST_REGISTER_EXTERNAL_ADDR";
    let data_dir = TempDir::new().expect("temp data dir");
    let config = write_config(data_dir.path(), &format!(r#"["${{{var}}}"]"#));
    let args = ["node", "register", "--region", "US"];

    let mut set = common::decdn_command(data_dir.path());
    set.env(var, "8.8.4.4:30443");
    let output = run_with(set, data_dir.path(), &config, &args);
    assert!(
        !output.status.success(),
        "register still fails without a keystore"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("registering network.external_addrs from")
            && stderr.contains(": /ip4/8.8.4.4/udp/30443/quic-v1"),
        "{stderr}"
    );

    let mut unset = common::decdn_command(data_dir.path());
    unset.env_remove(var);
    let output = run_with(unset, data_dir.path(), &config, &args);
    assert!(!output.status.success(), "an unset variable fails register");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("network.external_addrs[0]"), "{stderr}");
    assert!(stderr.contains(var), "{stderr}");
}
