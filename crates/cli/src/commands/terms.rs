//! Operator-terms acceptance at registration (ADR 016 § Operator-terms acceptance).
//!
//! The canonical operator terms ship embedded in the binary ([`TERMS_TEXT`]);
//! their `keccak256` is the exact preimage the on-chain `currentTermsHash`
//! commits to. Before signing `registerNode`, the CLI shows the operator the
//! terms and records an explicit affirmative acknowledgement — interactively on
//! a terminal, or via `--accept-terms` for headless/automated provisioning.
//!
//! Enforcement is deliberately split: [`decide`] is the pure policy (unit
//! tested), and [`ensure_accepted`] is the thin IO wrapper that displays the
//! terms and prompts.

use std::io::{self, IsTerminal, Write};

use alloy::primitives::{B256, keccak256};
use anyhow::Context;

/// The canonical operator terms, embedded from this crate's `TERMS.md` so the
/// displayed text is the exact preimage of the recorded hash — there is no
/// external document to fetch or substitute (ADR 016 § Operator-terms
/// acceptance).
///
/// The file lives in the crate rather than at the repo root because `include_str!`
/// may not escape the package: a path outside it is unreachable from the
/// published `.crate`, so `cargo install decdn-cli` would fail to build. See
/// `TERMS_README.md` alongside it for the editing rules.
pub const TERMS_TEXT: &str = include_str!("../../TERMS.md");

/// Fails the build when the embedded terms carry a carriage return. The
/// on-chain hash commits to the LF bytes of `TERMS.md`; a checkout that converts
/// line endings to CRLF would otherwise build a binary whose terms hash never
/// matches the network. `.gitattributes` keeps the file byte-exact.
const _: () = assert!(
    !contains_cr(TERMS_TEXT.as_bytes()),
    "TERMS.md has CRLF line endings; check it out byte-exact (see .gitattributes)"
);

const fn contains_cr(bytes: &[u8]) -> bool {
    let mut rest = bytes;
    while let [first, tail @ ..] = rest {
        if *first == b'\r' {
            return true;
        }
        rest = tail;
    }
    false
}

/// `keccak256` of the embedded terms — the value the operator's signature
/// commits to and which must equal the network's on-chain `currentTermsHash`.
#[must_use]
pub fn terms_hash() -> B256 {
    keccak256(TERMS_TEXT.as_bytes())
}

/// Human-readable version pulled from the `**Version:**` line of `TERMS.md`
/// (display only — the hash is the authoritative identifier).
#[must_use]
pub fn terms_version() -> &'static str {
    TERMS_TEXT
        .lines()
        .find_map(|line| line.strip_prefix("**Version:**"))
        .map_or("unknown", str::trim)
}

/// Outcome of the acceptance policy given the invocation context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Terms accepted (explicit `--accept-terms`); proceed without a prompt.
    Proceed,
    /// Interactive terminal, no flag — show the terms and prompt `[y/N]`.
    Prompt,
    /// No terminal and no `--accept-terms` — cannot record consent; abort.
    NeedFlag,
    /// The embedded terms do not match the network's current terms; the client
    /// is stale and must be updated before it can register
    /// (ADR 016 § Operator-terms acceptance).
    StaleClient,
}

/// Pure acceptance policy. `local` is [`terms_hash`]; `chain` is the network's
/// `currentTermsHash`. The staleness check takes precedence over everything —
/// we never sign a hash the operator was not shown, even with `--accept-terms`.
#[must_use]
pub fn decide(accept_flag: bool, is_tty: bool, local: B256, chain: B256) -> Decision {
    if local != chain {
        Decision::StaleClient
    } else if accept_flag {
        Decision::Proceed
    } else if is_tty {
        Decision::Prompt
    } else {
        Decision::NeedFlag
    }
}

/// Enforce operator-terms acceptance before registration signs `registerNode`.
///
/// `chain_terms_hash` is the network's on-chain `currentTermsHash`;
/// `accept_flag` is `--accept-terms`. Returns `Ok(())` only when the operator
/// has accepted the current terms; otherwise returns a descriptive error and
/// registration must not proceed.
///
/// # Errors
///
/// - Client stale (embedded terms ≠ on-chain terms).
/// - No terminal and `--accept-terms` not passed.
/// - The operator answered no at the interactive prompt.
pub fn ensure_accepted(chain_terms_hash: B256, accept_flag: bool) -> anyhow::Result<()> {
    let local = terms_hash();
    // Interactive only when BOTH streams are terminals: the terms + prompt go to
    // stderr and the answer is read from stdin, so if either is redirected the
    // operator can't see the prompt — fall back to requiring `--accept-terms`
    // rather than blocking on invisible input.
    let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
    match decide(accept_flag, interactive, local, chain_terms_hash) {
        Decision::StaleClient => anyhow::bail!(
            "operator terms mismatch: this build ships terms {} ({:#x}) but the network's \
             current terms are {:#x}. Update `decdn` to a build whose terms match the network \
             (ADR 016 § Operator-terms acceptance), then retry.",
            terms_version(),
            local,
            chain_terms_hash,
        ),
        Decision::Proceed => {
            // Flag path: the operator asserts prior review; record a one-line
            // confirmation rather than re-dumping the full text.
            let mut err = io::stderr().lock();
            writeln!(
                err,
                "Accepting deCDN operator terms {} ({:#x}) per --accept-terms.",
                terms_version(),
                local,
            )?;
            Ok(())
        }
        Decision::NeedFlag => {
            print_terms()?;
            anyhow::bail!(
                "operator terms not accepted: no interactive terminal detected — re-run with \
                 `--accept-terms` after reviewing the terms above."
            )
        }
        Decision::Prompt => {
            print_terms()?;
            if prompt_yes_no()? {
                Ok(())
            } else {
                anyhow::bail!("registration cancelled: operator terms not accepted.")
            }
        }
    }
}

/// Async wrapper over [`ensure_accepted`]. The interactive branch does blocking
/// `stdin`/`stderr` IO, so run the whole gate on a blocking thread rather than
/// parking a tokio runtime worker while it waits for the operator.
///
/// # Errors
///
/// Propagates [`ensure_accepted`]'s errors; also errors if the blocking task
/// panics.
pub async fn ensure_accepted_async(
    chain_terms_hash: B256,
    accept_flag: bool,
) -> anyhow::Result<()> {
    tokio::task::spawn_blocking(move || ensure_accepted(chain_terms_hash, accept_flag))
        .await
        .context("terms acceptance task panicked")?
}

/// Render the full terms + version + hash to stderr (stdout stays reserved for
/// the machine-readable registration outcome / `--json`).
fn print_terms() -> io::Result<()> {
    let mut err = io::stderr().lock();
    let rule = "─".repeat(64);
    writeln!(
        err,
        "\n{rule}\ndeCDN Operator Terms {} ({:#x})\n{rule}",
        terms_version(),
        terms_hash(),
    )?;
    writeln!(err, "{}", TERMS_TEXT.trim_end())?;
    writeln!(err, "{rule}")?;
    Ok(())
}

/// Prompt for acceptance on the controlling terminal. Defaults to no: only an
/// explicit `y` / `yes` accepts.
fn prompt_yes_no() -> anyhow::Result<bool> {
    let mut err = io::stderr().lock();
    write!(err, "Accept these operator terms? [y/N] ")?;
    err.flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let answer = line.trim().to_ascii_lowercase();
    Ok(answer == "y" || answer == "yes")
}

#[cfg(test)]
mod tests;
