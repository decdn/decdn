//! `decdn get` with an `rpc_url` that serves another chain than the config
//! names, on both its blob and its bundle route: it fails before any other
//! chain read, naming the configured and the served chain id.
//!
//! The RPC is a stub that serves chain 1 and answers no contract call, so a
//! fetch that got past the check would fail with another error.

#![cfg(unix)] // The buyer store enforces POSIX `0o700` on its data dir.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use decdn_incentive::test_rpc::GasStub;

mod common;

/// A blob URI the fetch never gets far enough to look for.
const SOME_BLOB: &str = "decdn:0000000000000000000000000000000000000000000000000000000000000000";

/// The same hash as a bundle URI.
const SOME_BUNDLE: &str = "decdn:0000000000000000000000000000000000000000000000000000000000000000/";

/// A config whose governance chain and payment pool are both on `rpc_url`,
/// and whose payment pool names chain 31337.
fn config(home: &Path, rpc_url: &str) -> std::path::PathBuf {
    let path = home.join("client.toml");
    std::fs::write(
        &path,
        format!(
            "[blockchain]\nrpc_url = \"{rpc_url}\"\nchain_id = 1\noperator_registry_address = \
             \"0x0000000000000000000000000000000000000002\"\n\n\
             [[blockchain.payment_chains]]\nrpc_url = \"{rpc_url}\"\n\
             chain_id = 31337\npayment_pools = \
             [\"0x0000000000000000000000000000000000000001\"]\n"
        ),
    )
    .unwrap();
    path
}

/// Run `decdn --config <cfg> get <uri> -o <home>/out` against a stub that
/// serves chain 1, and return (success, stderr).
fn get(uri: &str) -> (bool, String) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let stub = runtime.block_on(GasStub::spawn(21_000)).unwrap();
    let home = tempfile::tempdir().unwrap();
    std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let cfg = config(home.path(), stub.url());
    let output = common::decdn_command(home.path())
        .arg("--config")
        .arg(&cfg)
        .args(["get", uri, "-o"])
        .arg(home.path().join("out"))
        .output()
        .expect("run decdn");
    drop(stub);
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn a_blob_get_fails_on_an_rpc_serving_another_chain() {
    let (ok, stderr) = get(SOME_BLOB);
    assert!(!ok, "a fetch on the wrong chain must fail");
    assert!(stderr.contains("chain_id is 31337"), "{stderr}");
    assert!(stderr.contains("serves chain 1"), "{stderr}");
}

#[test]
fn a_bundle_get_fails_on_an_rpc_serving_another_chain() {
    let (ok, stderr) = get(SOME_BUNDLE);
    assert!(!ok, "a pull on the wrong chain must fail");
    assert!(stderr.contains("chain_id is 31337"), "{stderr}");
    assert!(stderr.contains("serves chain 1"), "{stderr}");
}
