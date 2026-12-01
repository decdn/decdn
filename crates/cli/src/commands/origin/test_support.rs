//! Test helpers shared by the origin tests.

use std::path::{Path, PathBuf};

/// Sets a directory's mode to `0o000` and restores `0o755` on drop, so a
/// panicking test still leaves a temp dir that can be deleted.
#[cfg(unix)]
pub(crate) struct RestoreMode(PathBuf);

#[cfg(unix)]
impl RestoreMode {
    /// Locks `dir` (mode `0o000`).
    pub(crate) fn lock(dir: &Path) -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        Self(dir.to_path_buf())
    }
}

#[cfg(unix)]
impl Drop for RestoreMode {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
    }
}
