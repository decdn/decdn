use std::path::{Path, PathBuf};

use super::{RunStore, STAGING_DIR};
use crate::ranged_store::StaleStoreEntry;

/// Where a puller into `out_root` keeps its store.
fn store_path(out_root: &Path) -> PathBuf {
    out_root.join(STAGING_DIR).join("store")
}

/// Write a finished export of a blob beside the store, as an entry's fetch
/// leaves it before the entry lands at its destination.
fn write_export(out_root: &Path) -> anyhow::Result<PathBuf> {
    let path = out_root
        .join(STAGING_DIR)
        .join(blake3::Hash::from_bytes([7; 32]).to_hex().as_str());
    std::fs::create_dir_all(out_root.join(STAGING_DIR))?;
    std::fs::write(&path, b"blob")?;
    Ok(path)
}

#[tokio::test]
async fn a_puller_that_never_opened_its_store_creates_none() {
    let out = tempfile::tempdir().expect("tmp");
    RunStore::default().close().await;
    assert!(!store_path(out.path()).exists());
}

#[tokio::test]
async fn a_pull_that_settled_every_entry_removes_the_staging_directory() -> anyhow::Result<()> {
    let out = tempfile::tempdir()?;
    let run = RunStore::default();
    run.pull_started(out.path());
    run.open(out.path()).await?;
    write_export(out.path())?;
    run.pull_settled();
    run.close().await;
    assert!(!out.path().join(STAGING_DIR).exists());
    Ok(())
}

#[tokio::test]
async fn a_settled_pull_that_never_opened_its_store_removes_the_staging_directory()
-> anyhow::Result<()> {
    let out = tempfile::tempdir()?;
    let run = RunStore::default();
    run.pull_started(out.path());
    write_export(out.path())?;
    run.pull_settled();
    run.close().await;
    assert!(!out.path().join(STAGING_DIR).exists());
    Ok(())
}

#[tokio::test]
async fn a_pull_that_left_work_keeps_the_store_and_its_exports() -> anyhow::Result<()> {
    let out = tempfile::tempdir()?;
    let run = RunStore::default();
    run.pull_started(out.path());
    run.open(out.path()).await?;
    let export = write_export(out.path())?;
    run.close().await;
    assert!(store_path(out.path()).exists());
    assert!(export.exists());
    Ok(())
}

#[tokio::test]
async fn a_lost_export_removes_the_store_and_keeps_the_exports() -> anyhow::Result<()> {
    let out = tempfile::tempdir()?;
    let run = RunStore::default();
    run.pull_started(out.path());
    run.open(out.path()).await?;
    let export = write_export(out.path())?;
    run.note_entry_result(&Err(anyhow::Error::new(StaleStoreEntry)));
    run.close().await;
    assert!(!store_path(out.path()).exists());
    assert!(export.exists());
    Ok(())
}

/// Whether an unsettled pull's store survives `close` once an entry's fetch
/// ended with `result`.
async fn store_survives(result: anyhow::Result<()>) -> anyhow::Result<bool> {
    let out = tempfile::tempdir()?;
    let run = RunStore::default();
    run.pull_started(out.path());
    run.open(out.path()).await?;
    run.note_entry_result(&result);
    run.close().await;
    Ok(store_path(out.path()).exists())
}

/// Only a lost export, bare or under context, marks the store for removal.
/// A store read error, or a fetch that ends well, leaves an unsettled pull's
/// store for the next run.
#[tokio::test]
async fn only_a_lost_export_marks_the_store_for_removal() -> anyhow::Result<()> {
    assert!(!store_survives(Err(anyhow::Error::new(StaleStoreEntry))).await?);
    assert!(
        !store_survives(Err(
            anyhow::Error::new(StaleStoreEntry).context("fetch entry")
        ))
        .await?
    );
    let read = anyhow::Error::new(std::io::Error::other("too many open files"))
        .context("store read of the entry")
        .context(decdn_bao_range::StoreFault);
    assert!(store_survives(Err(read)).await?);
    assert!(store_survives(Ok(())).await?);
    Ok(())
}

/// A link at the staging directory is refused before the store opens, and
/// nothing is written behind it.
#[cfg(unix)]
#[tokio::test]
async fn a_link_at_the_staging_directory_is_refused() -> anyhow::Result<()> {
    let out = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;
    std::os::unix::fs::symlink(other.path(), out.path().join(STAGING_DIR))?;
    let run = RunStore::default();
    let err = run
        .open(out.path())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a linked staging directory must be refused"))?;
    anyhow::ensure!(format!("{err:#}").contains("is a link"), "{err:#}");
    crate::ranged_store::tests::assert_local_fault(&err);
    anyhow::ensure!(std::fs::read_dir(other.path())?.next().is_none());
    Ok(())
}
