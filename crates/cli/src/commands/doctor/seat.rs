//! Operator group: the operator's seat in the registry (ADR 042). A
//! registered operator participates while its TOKEN deposit covers the
//! current epoch's burn. Participation is optional for an origin: an
//! operator backed or seated in a namespace passes with no run. The group
//! fails an unregistered operator and a lapsed one, and warns when the
//! deposit of a running seat lasts fewer than [`LOW_DEPOSIT_EPOCHS`] epochs.
//! Read-only.
//!
//! The group also owns the origin mismatch findings, since it reads the
//! seats: a namespace the config backs that does not seat the operator, and
//! a namespace that seats the operator with no backend. When only the seats
//! cannot be read, the registry findings stay and `operator.origin_seats` says
//! why. The Origins group checks only that each configured backend is
//! reachable.
//!
//! The operator is `--address`, else the one the running daemon reports.

use std::time::Duration;

use alloy::primitives::Address;
use decdn_common::config::ResolvedConfig;

use super::{Finding, Report, Severity};
use crate::commands::seat::{
    ChainTarget, LOW_DEPOSIT_EPOCHS, Participation, Seat, SeatsUnread, backed_in_resolved,
    format_namespaces, format_token, one_line,
};

/// The finding for `seat`.
pub(crate) fn classify_seat(seat: &Seat) -> Finding {
    let left = seat
        .epochs_left()
        .map_or_else(|| "unbounded".to_owned(), |n| n.to_string());
    let detail = Some(format!(
        "operator={:#x} participation={} deposit_token={} epochs_left={left} \
         burn_per_epoch_token={} effective_mbps={} backed_namespaces={} seated_namespaces={}",
        seat.operator,
        seat.participation().label(),
        format_token(seat.deposit),
        format_token(seat.burn_per_epoch()),
        seat.effective_mbps,
        format_namespaces(&seat.origin.backed),
        seat.origin.format_seated(),
    ));
    let (severity, title, remediation) = match seat.participation() {
        Participation::Unregistered => (
            Severity::Fail,
            "operator is not registered".to_owned(),
            Some(
                "run `decdn node register`, then `decdn node deposit fund` to join from the \
                 next epoch"
                    .to_owned(),
            ),
        ),
        Participation::Lapsed => (
            Severity::Fail,
            "operator is registered but not participating (lapsed)".to_owned(),
            Some(if seat.covers_one_epoch() {
                "the deposit covers an epoch: run `decdn node deposit rejoin`".to_owned()
            } else {
                "run `decdn node deposit fund`, which rejoins once the deposit covers an epoch \
                 (or `decdn node deposit rejoin` after a top-up)"
                    .to_owned()
            }),
        ),
        Participation::NoRun => (
            Severity::Warn,
            "operator is registered but not participating: lapsed, unless it is an origin"
                .to_owned(),
            Some(
                "clear the operator.origin_seats finding to tell the two apart; an operator that \
                 is no origin runs `decdn node deposit fund`"
                    .to_owned(),
            ),
        ),
        Participation::Participating | Participation::Joining if seat.low_deposit() => (
            Severity::Warn,
            format!("deposit lasts fewer than {LOW_DEPOSIT_EPOCHS} epochs"),
            Some(
                "top it up with `decdn node deposit fund` before it runs short and the node \
                 lapses"
                    .to_owned(),
            ),
        ),
        Participation::Participating => (Severity::Pass, "operator participates".to_owned(), None),
        Participation::Joining => (
            Severity::Pass,
            "operator joins at the next epoch".to_owned(),
            None,
        ),
        Participation::Origin => (
            Severity::Pass,
            "operator is an origin and does not participate (participation is optional for an \
             origin)"
                .to_owned(),
            None,
        ),
    };
    Finding {
        group: "Operator",
        id: "operator.seat",
        severity,
        title,
        detail,
        remediation,
    }
}

/// The finding for origin seats that could not be read. A contract from
/// another version gets no advice to retry.
pub(crate) fn classify_unread_seats(unread: &SeatsUnread) -> Finding {
    let remediation = if unread.version_mismatch {
        "use a `decdn` release that matches the deployed contracts, or correct \
         blockchain.origin_assignment_address"
    } else {
        "retry; check the Chain findings and RPC provider limits"
    };
    Finding {
        group: "Operator",
        id: "operator.origin_seats",
        severity: Severity::Warn,
        title: "could not read the namespaces that seat this operator".into(),
        detail: Some(unread.reason.clone()),
        remediation: Some(remediation.into()),
    }
}

/// The findings for namespaces the config backs and the chain does not seat,
/// and the reverse; none when the two name the same namespaces, or when the
/// seats are unread.
/// `assignment_configured` is whether the config names the origin
/// assignment contract: without it the node sees no seat at all.
pub(crate) fn classify_origin_mismatch(seat: &Seat, assignment_configured: bool) -> Vec<Finding> {
    let operator = format!("{:#x}", seat.operator);
    let mut findings = Vec::new();
    let unseated = seat.origin.unseated();
    if !unseated.is_empty() {
        let list = format_namespaces(&unseated);
        let remediation = if assignment_configured {
            format!(
                "have each namespace's publisher seat the operator (`decdn publish assign <ns> \
                 {operator}`), or drop namespaces {list} from the origin's `namespaces` in the \
                 config"
            )
        } else {
            "set blockchain.origin_assignment_address so the node can see its seats".to_owned()
        };
        findings.push(Finding {
            group: "Operator",
            id: "operator.origin_unseated",
            severity: Severity::Warn,
            title: format!(
                "origin backend for namespaces {list}, which do not seat this operator: no peer \
                 accepts its attestations there"
            ),
            detail: Some(format!("operator={operator} unseated_namespaces={list}")),
            remediation: Some(remediation),
        });
    }
    let unbacked = seat.origin.unbacked();
    if !unbacked.is_empty() {
        let list = format_namespaces(&unbacked);
        findings.push(Finding {
            group: "Operator",
            id: "operator.origin_unbacked",
            severity: Severity::Fail,
            title: format!(
                "operator is seated in namespaces {list} with no origin backend: peers route \
                 there to an origin that cannot serve"
            ),
            detail: Some(format!("operator={operator} unbacked_namespaces={list}")),
            remediation: Some(format!(
                "add namespaces {list} to an origin entry's `namespaces` in `[cache.origin]` or \
                 `[[cache.origins]]`, or have each namespace's publisher unseat the operator \
                 (`decdn publish revoke <ns> {operator}`)"
            )),
        });
    }
    findings
}

/// Every finding for a seat whose registry facts were read.
fn seat_findings(seat: &Seat, assignment_configured: bool) -> Vec<Finding> {
    let mut findings = vec![classify_seat(seat)];
    findings.extend(seat.origin.seated.as_ref().err().map(classify_unread_seats));
    findings.extend(classify_origin_mismatch(seat, assignment_configured));
    findings
}

/// Read the seat of `operator` (or say why there is none) and push its
/// findings. An unreadable seat warns: the chain group reports the RPC.
pub(crate) async fn check_seat(
    report: &mut Report,
    cfg: &ResolvedConfig,
    operator: Option<&str>,
    timeout_ms: u64,
) {
    let Some(operator) = operator else {
        report.push(Finding {
            group: "Operator",
            id: "operator.seat",
            severity: Severity::Pass,
            title: "no operator address known: seat check skipped".into(),
            detail: None,
            remediation: Some(
                "pass `--address <operator>`, or run doctor while the daemon runs".into(),
            ),
        });
        return;
    };
    let read = async {
        let operator: Address =
            crate::commands::chain_ctx::parse_nonzero_address(operator, "--address")?;
        let target = ChainTarget {
            rpc_url: cfg.blockchain.rpc_url.clone(),
            registry: crate::commands::chain_ctx::parse_nonzero_address(
                &cfg.blockchain.operator_registry_address,
                "operator_registry_address",
            )?,
            origin_assignment: cfg
                .blockchain
                .origin_assignment_address
                .as_deref()
                .map(|raw| {
                    crate::commands::chain_ctx::parse_nonzero_address(
                        raw,
                        "origin_assignment_address",
                    )
                })
                .transpose()?,
            backed: backed_in_resolved(cfg),
        };
        target
            .read(operator, Duration::from_millis(timeout_ms))
            .await
    };
    match read.await {
        Ok(seat) => {
            let configured = cfg.blockchain.origin_assignment_address.is_some();
            for finding in seat_findings(&seat, configured) {
                report.push(finding);
            }
        }
        Err(e) => report.push(Finding {
            group: "Operator",
            id: "operator.seat",
            severity: Severity::Warn,
            title: "could not read the operator's seat".into(),
            detail: Some(one_line(&e)),
            remediation: Some("retry; check the Chain findings and RPC provider limits".into()),
        }),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
