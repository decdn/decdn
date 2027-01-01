use super::*;

#[test]
fn read_disk_space_of_tempdir_is_nonzero() {
    let dir = tempfile::tempdir().unwrap();
    let s = read_disk_space(dir.path()).unwrap();
    assert!(s.total > 0);
}

#[test]
fn statvfs_target_walks_to_existing_ancestor() {
    let dir = tempfile::tempdir().unwrap();
    // A not-yet-created child resolves against its existing parent volume.
    let missing = dir.path().join("does/not/exist/yet");
    let s = statvfs_target(&missing).unwrap();
    assert!(s.total > 0);
}

/// A filesystem that reports no size also reports no free space, and that is no
/// full disk.
#[test]
fn a_filesystem_without_a_size_has_no_reading() {
    let space = |total, avail| DiskSpace { total, avail };
    assert!(sized(space(0, 0)).is_none());
    assert!(sized(space(1, 0)).is_some_and(|s| s.avail == 0));
}
