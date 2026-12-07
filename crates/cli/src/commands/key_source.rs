//! The text of a key flag, from the flag itself, the environment or stdin.
//!
//! A key flag takes its key in one of three forms:
//!
//! - the key text itself, which starts with `seal` (`seale1_…`, `sealm1_…`);
//! - `$NAME`, the value of the environment variable `NAME`;
//! - `-`, the first line of stdin.
//!
//! A key given as text shows in process listings such as `ps`; the other two
//! forms keep it out of them. Only one key per run comes from stdin.

use std::ffi::OsString;
use std::io::BufRead as _;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Context as _;

/// Whether a key of this run has come from stdin.
static STDIN_TAKEN: AtomicBool = AtomicBool::new(false);

/// The key text `spec` names: `spec` itself when it starts with `seal`, the
/// environment variable `NAME` for `$NAME`, or the first line of stdin for
/// `-`. Surrounding whitespace, the line end included, is trimmed from a key
/// read from the environment or stdin. The text is not checked as a key.
///
/// # Errors
///
/// `spec` is in none of the three forms, the variable is unset, empty or not
/// UTF-8, stdin cannot be read or holds no key, or an earlier key of the run
/// came from stdin. No error repeats `spec`, which may be a mistyped key.
pub(crate) fn read_key_text(spec: &str) -> anyhow::Result<String> {
    resolve(
        spec,
        |name| std::env::var_os(name),
        first_stdin_line,
        &STDIN_TAKEN,
    )
}

/// The first line of stdin, line end included.
fn first_stdin_line() -> std::io::Result<String> {
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(line)
}

/// [`read_key_text`] over the environment `env` and the stdin line `stdin`,
/// with `stdin_taken` recording that a key came from stdin.
fn resolve(
    spec: &str,
    env: impl FnOnce(&str) -> Option<OsString>,
    stdin: impl FnOnce() -> std::io::Result<String>,
    stdin_taken: &AtomicBool,
) -> anyhow::Result<String> {
    if spec.starts_with("seal") {
        return Ok(spec.to_owned());
    }
    if spec == "-" {
        anyhow::ensure!(
            !stdin_taken.swap(true, Ordering::SeqCst),
            "only one key per run can come from stdin (`-`)"
        );
        let line = stdin().context("read the key from stdin")?;
        let key = line.trim();
        anyhow::ensure!(!key.is_empty(), "stdin holds no key on its first line");
        return Ok(key.to_owned());
    }
    if let Some(name) = spec.strip_prefix('$') {
        anyhow::ensure!(!name.is_empty(), "`$` names no environment variable");
        let value = env(name)
            .ok_or_else(|| anyhow::anyhow!("environment variable {name} is not set"))?
            .into_string()
            .map_err(|_| anyhow::anyhow!("environment variable {name} is not UTF-8"))?;
        let key = value.trim();
        anyhow::ensure!(!key.is_empty(), "environment variable {name} is empty");
        return Ok(key.to_owned());
    }
    anyhow::bail!(
        "a key is its `seal…` text, `$NAME` for the environment variable NAME, or `-` for \
         the first line of stdin"
    )
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
