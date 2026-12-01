use super::*;

#[tokio::test]
async fn new_rejects_missing_path() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let missing = tmp.path().join("does-not-exist");
    let err = FilesystemOrigin::new(&missing)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("missing path should have been rejected"))?
        .to_string();
    anyhow::ensure!(
        err.contains("not accessible"),
        "error lacked context: {err}"
    );
    Ok(())
}

#[tokio::test]
async fn new_rejects_non_directory() -> anyhow::Result<()> {
    let tmp = tempfile::NamedTempFile::new()?;
    let err = FilesystemOrigin::new(tmp.path())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("file path should have been rejected"))?
        .to_string();
    anyhow::ensure!(
        err.contains("not a directory"),
        "error lacked context: {err}"
    );
    Ok(())
}

/// The key path is each segment joined under the canonical base.
#[tokio::test]
async fn path_for_key_joins_segments_under_base() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    // Compare against the canonicalized tmp dir: on macOS the tempdir lives
    // under /var, which is itself a symlink to /private/var, so origin.base
    // differs from tmp.path().
    let canonical_tmp = tokio::fs::canonicalize(tmp.path()).await?;
    let path = origin.path_for_key(".decdn/ab/x.meta");
    let expected = canonical_tmp.join(".decdn").join("ab").join("x.meta");
    anyhow::ensure!(path == expected, "got: {}", path.display());
    Ok(())
}

/// The range request covering the first `len` bytes of an object.
const fn first_bytes(len: u64) -> OriginRangeRequest {
    OriginRangeRequest {
        fetch_start: 0,
        fetch_end: len,
    }
}

/// The path of the `/`-separated `key` under `origin`'s base.
fn key_path(origin: &FilesystemOrigin, key: &str) -> PathBuf {
    key.split('/')
        .fold(origin.base().to_path_buf(), |p, seg| p.join(seg))
}

/// Write `bytes` at the `/`-separated `key` under `base`.
async fn seed_key(base: &Path, key: &str, bytes: &[u8]) -> anyhow::Result<()> {
    let path = key
        .split('/')
        .fold(base.to_path_buf(), |p, seg| p.join(seg));
    create_parent(&path).await?;
    tokio::fs::write(&path, bytes).await?;
    Ok(())
}

/// Create the directory that holds `path`.
async fn create_parent(path: &Path) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("{} has no parent", path.display()))?;
    tokio::fs::create_dir_all(parent).await?;
    Ok(())
}

/// Require a `Permanent` error whose message carries `needle`.
fn ensure_permanent(what: &str, err: Option<OriginPullError>, needle: &str) -> anyhow::Result<()> {
    let err = err.ok_or_else(|| anyhow::anyhow!("{what}: expected an error"))?;
    let msg = format!("{err:#}");
    anyhow::ensure!(
        matches!(err, OriginPullError::Permanent(_)),
        "{what}: expected Permanent, got {err:?}"
    );
    anyhow::ensure!(
        msg.contains(needle),
        "{what}: error lacked {needle:?}: {msg}"
    );
    Ok(())
}

/// A symlink pointing outside the base must be rejected: that's the whole
/// point of the per-read containment check (see issue #374).
#[cfg(unix)]
#[tokio::test]
async fn range_read_rejects_symlink_pointing_outside_base() -> anyhow::Result<()> {
    let outside = tempfile::tempdir()?;
    let secret = outside.path().join("secret");
    tokio::fs::write(&secret, b"top secret").await?;

    let inside = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(inside.path()).await?;
    let link = key_path(&origin, "d/blob");
    create_parent(&link).await?;
    tokio::fs::symlink(&secret, &link).await?;

    let err = origin.read_range("d/blob", first_bytes(4)).await.err();
    ensure_permanent("read_range", err, "outside base")
}

/// A symlink that still resolves to a regular file inside the base
/// is fine: we're guarding against escape, not symlinks per se.
#[cfg(unix)]
#[tokio::test]
async fn range_read_follows_symlink_inside_base() -> anyhow::Result<()> {
    let inside = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(inside.path()).await?;

    let real_dir = inside.path().join("real");
    tokio::fs::create_dir_all(&real_dir).await?;
    let real_file = real_dir.join("blob");
    tokio::fs::write(&real_file, b"hello").await?;

    let link = key_path(&origin, "d/blob");
    create_parent(&link).await?;
    tokio::fs::symlink(&real_file, &link).await?;

    match origin.read_range("d/blob", first_bytes(5)).await? {
        OriginRangeFetch::Ranged { data } => {
            anyhow::ensure!(data.as_ref() == b"hello", "got: {data:?}");
        }
        OriginRangeFetch::NotFound => anyhow::bail!("expected Ranged, got NotFound"),
    }
    Ok(())
}

/// A base directory removed after construction is a permanent fault, not an
/// absence of every hash: a presence read of one hash between rescans
/// surfaces it.
#[tokio::test]
async fn a_vanished_base_is_permanent_not_absent() -> anyhow::Result<()> {
    let parent = tempfile::tempdir()?;
    let base = parent.path().join("origin");
    tokio::fs::create_dir_all(&base).await?;
    let origin = FilesystemOrigin::new(&base).await?;
    let key = decdn_bao_range::meta_key(&Hash::new(b"vanished-base").to_hex());
    anyhow::ensure!(
        origin.read_prefix(&key, 64).await?.is_none(),
        "a missing hash under a present base is an absence"
    );

    tokio::fs::remove_dir_all(&base).await?;
    ensure_permanent(
        "read_prefix",
        origin.read_prefix(&key, 64).await.err(),
        "no longer exists",
    )
}

/// A directory in place of an object is not a regular file.
#[tokio::test]
async fn a_directory_named_like_the_object_is_not_a_regular_file() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    tokio::fs::create_dir_all(key_path(&origin, "d/blob")).await?;

    let err = origin.read_prefix("d/blob", 64).await.err();
    ensure_permanent("read_prefix", err, "not a regular file")
}

/// A symlink to `/dev/zero` (a zero length to `stat`, endless when read) is
/// refused by the containment check, since `/dev` is outside the base,
/// before any open.
#[cfg(unix)]
#[tokio::test]
async fn a_symlink_to_dev_zero_is_refused() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let link = key_path(&origin, "d/zero");
    create_parent(&link).await?;
    tokio::fs::symlink("/dev/zero", &link).await?;

    let res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        origin.read_prefix("d/zero", 1 << 20),
    )
    .await
    .map_err(|_| anyhow::anyhow!("read_prefix hung on a /dev/zero symlink"))?;
    ensure_permanent("read_prefix", res.err(), "outside base")
}

/// A special file inside the base is refused by both reads with "not a
/// regular file", before any open. A Unix socket stands in for a FIFO: its
/// open fails rather than blocks, so the error message, not the timeout,
/// shows the check ran first. The key is a symlink to a socket at a short
/// path, because a nested path can exceed the socket address limit on
/// macOS.
#[cfg(unix)]
#[tokio::test]
async fn every_read_rejects_a_special_file_inside_base() -> anyhow::Result<()> {
    use std::time::Duration;
    use tokio::time::timeout;

    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let socket = origin.base().join("s");
    let _listener = std::os::unix::net::UnixListener::bind(&socket)?;
    let link = key_path(&origin, "d/socket");
    create_parent(&link).await?;
    tokio::fs::symlink(&socket, &link).await?;

    let limit = Duration::from_secs(5);
    let needle = "not a regular file";
    let range = timeout(limit, origin.read_range("d/socket", first_bytes(1024))).await?;
    ensure_permanent("read_range", range.err(), needle)?;
    let prefix = timeout(limit, origin.read_prefix("d/socket", 1024)).await?;
    ensure_permanent("read_prefix", prefix.err(), needle)
}

/// A leaf symlink whose target does not exist is a permanent fault, never
/// an absence: as an absence, the presence walk would memoise the hash as
/// absent and drop it from the rescan with no log (#2801).
#[cfg(unix)]
#[tokio::test]
async fn a_dangling_leaf_symlink_is_permanent() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let needle = "symlink whose target does not exist";

    let data = key_path(&origin, "d/blob");
    create_parent(&data).await?;
    tokio::fs::symlink(origin.base().join("missing-target"), &data).await?;
    let range = origin.read_range("d/blob", first_bytes(1024)).await;
    ensure_permanent("read_range", range.err(), needle)?;
    ensure_permanent(
        "read_prefix",
        origin.read_prefix("d/blob", 64).await.err(),
        needle,
    )
}

/// A parent directory that is a dangling symlink is a permanent fault too:
/// every leaf under it fails to resolve for the same operator mistake.
#[cfg(unix)]
#[tokio::test]
async fn a_dangling_parent_directory_symlink_is_permanent() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let dir = key_path(&origin, "d");
    tokio::fs::symlink(origin.base().join("missing-dir"), &dir).await?;

    let err = origin.read_prefix("d/blob", 64).await.err();
    ensure_permanent("read_prefix", err, "symlink whose target does not exist")
}

/// A valid symlinked directory with no leaf under it is still a plain
/// absence: only a link that cannot be followed is a fault.
#[cfg(unix)]
#[tokio::test]
async fn a_missing_leaf_under_a_valid_directory_symlink_is_absent() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let real = origin.base().join("real-dir");
    tokio::fs::create_dir_all(&real).await?;
    tokio::fs::symlink(&real, key_path(&origin, "d")).await?;

    anyhow::ensure!(
        origin.read_prefix("d/blob", 64).await?.is_none(),
        "a missing leaf under a valid directory symlink must stay absent"
    );
    Ok(())
}

/// An object the process cannot read is a permanent fault (#2801).
#[cfg(unix)]
#[tokio::test]
async fn range_read_of_an_unreadable_file_is_permanent() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let data = key_path(&origin, "d/blob");
    create_parent(&data).await?;
    tokio::fs::write(&data, b"unreadable payload").await?;
    tokio::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o000)).await?;
    // Root opens a mode-000 file anyway, so the test proves nothing there.
    if tokio::fs::File::open(&data).await.is_ok() {
        return Ok(());
    }

    let err = origin.read_range("d/blob", first_bytes(4)).await.err();
    ensure_permanent("read_range", err, "open failed")
}

/// `ESTALE` usually clears on the next path lookup, which `canonicalize`
/// does on every read, so it is retry-eligible (#2801).
#[test]
fn a_stale_file_handle_is_transient() {
    let err = std::io::Error::from(std::io::ErrorKind::StaleNetworkFileHandle);
    assert!(classify_io_error(err).is_transient());
    let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    assert!(!classify_io_error(denied).is_transient());
}

/// A prefix read of an object shorter than `max` returns the whole object.
#[tokio::test]
async fn fs_read_prefix_short_object_returns_whole() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    seed_key(tmp.path(), "models/a b.bin", b"hello").await?;

    let got = origin.read_prefix("models/a b.bin", 1024).await?;
    anyhow::ensure!(got.as_deref() == Some(b"hello".as_slice()), "got: {got:?}");
    let capped = origin.read_prefix("models/a b.bin", 3).await?;
    anyhow::ensure!(
        capped.as_deref() == Some(b"hel".as_slice()),
        "got: {capped:?}"
    );
    anyhow::ensure!(
        origin.read_prefix("models/absent.bin", 3).await?.is_none(),
        "a missing key is None"
    );
    Ok(())
}

/// A keyed range read returns exactly `[fetch_start, fetch_end)`.
#[tokio::test]
async fn fs_read_range_exact() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    seed_key(tmp.path(), "d/blob", b"0123456789").await?;

    let req = OriginRangeRequest {
        fetch_start: 2,
        fetch_end: 6,
    };
    match origin.read_range("d/blob", req).await? {
        OriginRangeFetch::Ranged { data } => {
            anyhow::ensure!(data.as_ref() == b"2345", "got: {data:?}");
        }
        OriginRangeFetch::NotFound => anyhow::bail!("expected Ranged, got NotFound"),
    }
    anyhow::ensure!(
        matches!(
            origin.read_range("d/none", req).await?,
            OriginRangeFetch::NotFound
        ),
        "a missing key is NotFound"
    );
    Ok(())
}

/// An object shorter than the requested span is a permanent fault.
#[tokio::test]
async fn fs_read_range_short_is_permanent() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    seed_key(tmp.path(), "d/blob", b"0123").await?;

    let err = origin.read_range("d/blob", first_bytes(64)).await.err();
    ensure_permanent("read_range", err, "shorter than the range")
}

/// A key that walks through a symlink out of the root is refused on both
/// keyed reads.
#[cfg(unix)]
#[tokio::test]
async fn fs_rejects_key_escaping_root() -> anyhow::Result<()> {
    let outside = tempfile::tempdir()?;
    tokio::fs::write(outside.path().join("passwd"), b"secret").await?;
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    tokio::fs::symlink(outside.path(), tmp.path().join("a")).await?;

    let err = origin.read_prefix("a/passwd", 16).await.err();
    ensure_permanent("read_prefix", err, "outside base")?;
    let err = origin.read_range("a/passwd", first_bytes(4)).await.err();
    ensure_permanent("read_range", err, "outside base")?;
    let outside_name = outside
        .path()
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("tempdir has no name"))?;
    let err = origin
        .read_prefix(&format!("../{outside_name}/passwd"), 16)
        .await
        .err();
    ensure_permanent("read_prefix", err, "outside base")
}

/// A key with a leading slash stays under the root.
#[tokio::test]
async fn fs_leading_slash_key_stays_under_root() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    seed_key(tmp.path(), "etc/passwd", b"inside").await?;

    let got = origin.read_prefix("/etc/passwd", 16).await?;
    anyhow::ensure!(got.as_deref() == Some(b"inside".as_slice()), "got: {got:?}");
    Ok(())
}

/// `enumerate` lists the `{root}/.decdn/{hh}/{H}.meta` hashes only: a stray
/// file, a sharded `{hh}/{H}` data name and a malformed `.meta` name are
/// ignored, and no content is read (#1130 discovery, trust model).
#[tokio::test]
async fn fs_enumerate_lists_meta_only() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    let a = Hash::new(b"meta-a");
    let b = Hash::new(b"meta-b");
    for h in [a, b] {
        seed_key(tmp.path(), &decdn_bao_range::meta_key(&h.to_hex()), b"m").await?;
    }
    let sharded = Hash::new(b"sharded-name");
    let sharded_hex = sharded.to_hex();
    seed_key(
        tmp.path(),
        &format!("{}/{}", sharded_hex.get(..2).unwrap_or(""), sharded_hex),
        b"data",
    )
    .await?;
    seed_key(tmp.path(), ".decdn/ab/stray.txt", b"x").await?;
    seed_key(tmp.path(), ".decdn/ab/short.meta", b"x").await?;
    seed_key(tmp.path(), "top-level.meta", b"x").await?;

    let mut got = origin.enumerate().await?;
    got.sort_by_key(|h| *h.as_bytes());
    let mut want = vec![a, b];
    want.sort_by_key(|h| *h.as_bytes());
    anyhow::ensure!(got == want, "got: {got:?}");
    Ok(())
}

/// A root with no `.decdn` directory enumerates empty.
#[tokio::test]
async fn fs_enumerate_without_meta_dir_is_empty() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin = FilesystemOrigin::new(tmp.path()).await?;
    anyhow::ensure!(origin.enumerate().await?.is_empty(), "expected empty");
    Ok(())
}
