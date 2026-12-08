//! The text of a key flag, from the flag itself, the environment or stdin.
//!
//! A key flag takes its key in one of three forms:
//!
//! - the key text itself, which starts with `seal` (`seale1_…`, `sealm1_…`);
//! - `env:NAME`, the value of the environment variable `NAME`;
//! - `-`, the key from stdin: a hidden prompt when stdin is a terminal, and
//!   the first line of stdin otherwise.
//!
//! A key given as text shows in process listings such as `ps`; the other two
//! forms keep it out of them. The shell does not expand `env:NAME`, so the
//! key itself never reaches the command line. Only one key per run comes
//! from stdin.

use std::ffi::OsString;
use std::io::{BufRead as _, IsTerminal as _};
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Context as _;
use decdn_client::unseal::KeySet;
use decdn_incentive::eth_identity::{self, PasswordSource, PasswordUse};
use decdn_seal::{EpochKey, MasterKey};

/// Whether a key of this run has come from stdin.
static STDIN_TAKEN: AtomicBool = AtomicBool::new(false);

/// The prefix of the environment form of a key flag, `env:NAME`.
const ENV_PREFIX: &str = "env:";

/// The key text `spec` names: `spec` itself when it starts with `seal`, the
/// environment variable `NAME` for `env:NAME`, or the key from stdin for `-`.
/// Surrounding whitespace, the line end included, is trimmed from a key read
/// from the environment or stdin. The text is not checked as a key.
///
/// # Errors
///
/// `spec` is in none of the three forms, the variable is unset, empty or not
/// UTF-8, stdin cannot be read or holds no key, or an earlier key of the run
/// came from stdin. An error repeats only the `NAME` of `env:NAME`, and not
/// when it looks like a key.
pub(crate) fn read_key_text(spec: &str) -> anyhow::Result<String> {
    resolve(spec, |name| std::env::var_os(name), stdin_key, &STDIN_TAKEN)
}

/// The keys that open a sealed blob, from the values of the repeatable key
/// flag `flag`. Each value resolves through [`read_key_text`] and parses as a
/// `seale1_` epoch key or a `sealm1_` master key.
///
/// # Errors
///
/// A value does not resolve or parse, two values are master keys, or the set
/// holds neither the master key nor a key for epoch 0, which every sealed
/// blob's first chunk needs. No error repeats a key.
pub(crate) fn key_set(flag: &str, specs: &[String]) -> anyhow::Result<KeySet> {
    let mut set = KeySet::new();
    let mut master = false;
    let mut epoch_zero = false;
    for (n, spec) in specs.iter().enumerate() {
        let which = || format!("{flag} value {}", n.saturating_add(1));
        let malformed = || {
            anyhow::anyhow!(
                "{}: malformed key; expected `seale1_<content id>_<epoch>_<key>` or \
                 `sealm1_<key>`",
                which()
            )
        };
        let text = read_key_text(spec).with_context(which)?;
        if text.starts_with("sealm1_") {
            anyhow::ensure!(!master, "{flag} takes one master key per run");
            master = true;
            let key = text.parse::<MasterKey>().map_err(|_| malformed())?;
            set = set.with_master(key);
        } else {
            let key = text.parse::<EpochKey>().map_err(|_| malformed())?;
            epoch_zero |= key.epoch() == 0;
            set = set.with_epoch_key(key);
        }
    }
    anyhow::ensure!(
        master || epoch_zero,
        "{flag} needs the master key or a key for epoch 0: a sealed blob opens from its \
         start, which is in epoch 0"
    );
    Ok(set)
}

/// The key from stdin: read without echo after a prompt when stdin is a
/// terminal, and the first line of stdin otherwise.
fn stdin_key() -> anyhow::Result<String> {
    if std::io::stdin().is_terminal() {
        let prompt = [PasswordSource::Prompt {
            usage: PasswordUse::Unlock,
        }];
        let resolved = eth_identity::read_password(&prompt, "seal key")?;
        return Ok(resolved.into_secret().to_string());
    }
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(line)
}

/// [`read_key_text`] over the environment `env` and the stdin key `stdin`,
/// with `stdin_taken` recording that a key came from stdin.
fn resolve(
    spec: &str,
    env: impl FnOnce(&str) -> Option<OsString>,
    stdin: impl FnOnce() -> anyhow::Result<String>,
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
        anyhow::ensure!(!key.is_empty(), "stdin gave no key");
        return Ok(key.to_owned());
    }
    if let Some(name) = spec.strip_prefix(ENV_PREFIX) {
        anyhow::ensure!(!name.is_empty(), "`env:` names no environment variable");
        anyhow::ensure!(
            !name.starts_with("seal"),
            "`env:` takes the name of an environment variable, not a key"
        );
        let value = env(name)
            .ok_or_else(|| anyhow::anyhow!("environment variable {name} is not set"))?
            .into_string()
            .map_err(|_| anyhow::anyhow!("environment variable {name} is not UTF-8"))?;
        let key = value.trim();
        anyhow::ensure!(!key.is_empty(), "environment variable {name} is empty");
        return Ok(key.to_owned());
    }
    anyhow::bail!(
        "a key is its `seal…` text, `env:NAME` for the environment variable NAME, or `-` for \
         stdin"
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
