//! A Node.js application that downloads through the `@decdn/client` package:
//! the whole of what an application embeds, from the package down to the chain.
//! The application is `ffi_node/smoke.mjs`, which says what each part proves.
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! pnpm -C crates/napi install && pnpm -C crates/napi build
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(ffi_node)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use decdn_e2e::app_journey;
use decdn_e2e::cli::{ensure_decdn_cli_built, profile_dir};

const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

#[tokio::test(flavor = "multi_thread")]
async fn a_node_application_downloads_and_pays() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the Node.js bindings e2e exceeded the overall timeout")?
}

async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let dir = tempfile::tempdir()?;
    install_packages(dir.path())?;
    // Node.js looks for packages beside the program that imports them.
    let program = dir.path().join("smoke.mjs");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/ffi_node/smoke.mjs");
    std::fs::copy(source, &program)?;
    let mut application = tokio::process::Command::new("node");
    application.arg("--expose-gc").arg(program);
    app_journey::run(application, dir.path()).await
}

/// Copy the built npm packages into `dir`, as npm installs them.
fn install_packages(dir: &Path) -> anyhow::Result<()> {
    let profile = profile_dir()?;
    let target = profile.parent().context("no target directory")?;
    let built = target.join("npm/node_modules");
    anyhow::ensure!(
        built.is_dir(),
        "no npm packages in {}; run `pnpm -C crates/napi build` first",
        built.display()
    );
    let copied = std::process::Command::new("cp")
        .arg("-R")
        .arg(&built)
        .arg(dir)
        .status()
        .context("run cp")?;
    anyhow::ensure!(copied.success(), "copy {}: {copied}", built.display());
    Ok(())
}
