//! `decdn node rotate-key` — the operator key-rotation runbook
//! (`docs/runbook.md` § Rotating operator keys) as a command (#1034).
//!
//! The runbook's decision tree branches on *which* key is being rotated, and
//! the branches share almost nothing: one is a single transaction that changes
//! no economic state, the other moves the entire on-chain identity to a new
//! address and restarts its tenure. So `--key` selects a submodule rather than
//! a code path inside one function:
//!
//! - `iroh` — rebind the wire `NodeId` through the registry's `bindNodeId`.
//! - `eth` — move the registration to a new Ethereum address with `migrate`.
//!
//! What they do share is the failure this command exists to prevent. A node
//! whose local key is not the on-chain-bound one is **unroutable**: peers and
//! clients resolve a serving node to its operator through the binding
//! (`addressToNodeId`), so a node serving under any other key gets no routed
//! traffic and no client accepts its signed responses. The node looks healthy
//! while it earns nothing. A key change always passes through that state
//! between the chain write and the next daemon restart, which is why the
//! runbook drains and stops the node first. What the order of steps decides is
//! what a FAILED run leaves behind. The iroh path commits `node.secret` only
//! after the `NodeIdBound` receipt, so a lost or reverted transaction never
//! leaves the daemon on a key the chain has never seen. The eth path keeps the
//! node id, and reads chain state on every run, so a re-run after a landed
//! migration reports it complete.
//!
//! Neither path restarts the daemon. The iroh key is not hot-reloadable
//! (`crates/node/src/runtime/reload.rs` covers `observability.log_level`,
//! `cache.pinned_hashes`, and `security.*` — nothing that rebuilds the iroh
//! endpoint), and a command that must keep working with
//! the daemon *down* cannot depend on its admin RPC. Drain, stop, rotate,
//! restart stays the operator's sequence; the command names the steps it did
//! not take.

pub(crate) mod eth;
pub(crate) mod iroh;

use std::io::{self, IsTerminal, Write};
use std::path::Path;

use decdn_common::cli;

/// Dispatch a `decdn node rotate-key` invocation to the path `--key` names.
pub async fn run(args: &cli::RotateKeyArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    match args.key {
        cli::RotateKeyTarget::Iroh => iroh::run(args, global_config).await,
        cli::RotateKeyTarget::Eth => eth::run(args, global_config).await,
    }
}

/// What the confirmation gate decides, before any IO. Split from
/// [`confirm_or_bail`] so the gate is testable without a TTY.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Confirmation {
    /// `--yes` supplied: disclose the consequences, but skip the prompt.
    Bypassed,
    /// Ask on the terminal.
    Prompt,
    /// Headless and unconfirmed: refuse rather than assume consent.
    NeedFlag,
}

/// Decide whether to prompt. Every run that reaches the gate is about to
/// submit, so there is no "not needed" arm.
pub(crate) const fn decide_confirmation(yes: bool, interactive: bool) -> Confirmation {
    if yes {
        Confirmation::Bypassed
    } else if interactive {
        Confirmation::Prompt
    } else {
        Confirmation::NeedFlag
    }
}

/// Disclose the consequences and, on a terminal, wait for `y`.
///
/// `--yes` suppresses the *prompt*, never the disclosure — "don't ask" must not
/// silently become "don't tell". `rotate-key` and `deregister` both
/// confirm through this gate. `disclosure` writes the command-specific wording;
/// `subject` names the operation in the two refusal messages ("rotation
/// cancelled" and so on).
///
/// # Errors
///
/// Fails if the disclosure or prompt cannot be written, if stdin cannot be
/// read, if the run is headless without `--yes`, or if the operator declines.
pub(crate) fn confirm_or_bail<F>(disclosure: F, subject: &str, yes: bool) -> anyhow::Result<()>
where
    F: FnOnce(&mut dyn io::Write) -> io::Result<()>,
{
    // Interactive only when BOTH streams are terminals: the warning goes to
    // stderr and the answer is read from stdin, so if either is redirected the
    // operator cannot see what they would be agreeing to.
    let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
    let decision = decide_confirmation(yes, interactive);

    let mut err = io::stderr().lock();
    disclosure(&mut err)?;

    match decision {
        // Disclosed above; the operator asked not to be asked.
        Confirmation::Bypassed => Ok(()),
        Confirmation::NeedFlag => anyhow::bail!(
            "{subject} not confirmed: no interactive terminal detected — re-run with `--yes` \
             (or `--dry-run` to preview)."
        ),
        Confirmation::Prompt => {
            write!(err, "Proceed? [y/N] ")?;
            err.flush()?;
            let mut line = String::new();
            io::stdin().read_line(&mut line)?;
            // Allowlist, not denylist: an empty line (Ctrl-D / EOF) lands on
            // the deny side rather than being read as assent.
            let answer = line.trim().to_ascii_lowercase();
            anyhow::ensure!(answer == "y" || answer == "yes", "{subject} cancelled.");
            Ok(())
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
