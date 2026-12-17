//! A Python application that downloads through the `decdn` wheel: the whole of
//! what an application embeds, from the package down to the chain. The
//! application is `ffi_python/smoke.py`, which says what each part proves.
//!
//! ```bash
//! cargo build -p decdn-node -p decdn-cli
//! uvx maturin@1.16.0 build -m crates/ffi/Cargo.toml --profile dev
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(ffi_python)'
//! ```

#![cfg(all(unix, feature = "anvil-e2e"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use decdn_e2e::app_journey;
use decdn_e2e::cli::{ensure_decdn_cli_built, profile_dir};

const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

#[tokio::test(flavor = "multi_thread")]
async fn a_python_application_downloads_and_pays() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the Python bindings e2e exceeded the overall timeout")?
}

async fn run() -> anyhow::Result<()> {
    ensure_decdn_cli_built()?;
    let dir = tempfile::tempdir()?;
    install_wheel(dir.path())?;
    let mut application = tokio::process::Command::new("python3");
    application
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/ffi_python/smoke.py"))
        .env("PYTHONPATH", dir.path())
        .env("PYTHONDONTWRITEBYTECODE", "1");
    app_journey::run(application, dir.path()).await
}

/// Unpack the built `decdn` wheel into `dir`, where Python imports it from.
fn install_wheel(dir: &Path) -> anyhow::Result<()> {
    let wheel = built_wheel()?;
    let output = std::process::Command::new("python3")
        .args(["-m", "zipfile", "-e"])
        .arg(&wheel)
        .arg(dir)
        .output()
        .context("run python3")?;
    anyhow::ensure!(
        output.status.success(),
        "{} does not unpack: {}",
        wheel.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// The `decdn` wheel that was built last.
fn built_wheel() -> anyhow::Result<PathBuf> {
    let profile = profile_dir()?;
    let wheels = profile
        .parent()
        .context("no target directory")?
        .join("wheels");
    let mut newest = None;
    for entry in std::fs::read_dir(&wheels).into_iter().flatten() {
        let entry = entry?;
        let path = entry.path();
        let ours = entry.file_name().to_string_lossy().starts_with("decdn-");
        if ours && path.extension().is_some_and(|of| of == "whl") {
            newest = newest.max(Some((entry.metadata()?.modified()?, path)));
        }
    }
    let (_, wheel) = newest.with_context(|| {
        format!(
            "no decdn wheel in {}; run `uvx maturin@1.16.0 build -m crates/ffi/Cargo.toml --profile dev` first",
            wheels.display()
        )
    })?;
    Ok(wheel)
}
