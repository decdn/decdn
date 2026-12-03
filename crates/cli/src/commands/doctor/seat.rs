//! Operator group: the operator's seat in the registry (ADR 042). A
//! registered operator participates while its TOKEN deposit covers the
//! current epoch's burn. The group fails an unregistered operator and a
//! lapsed one, and warns when the deposit lasts fewer than
//! [`LOW_DEPOSIT_EPOCHS`] epochs. Read-only.
//!
//! The operator is `--address`, else the one the running daemon reports.

use std::time::Duration;

use alloy::primitives::Address;
use decdn_common::config::ResolvedConfig;

use super::{Finding, Report, Severity};
use crate::commands::seat::{
    ChainTarget, LOW_DEPOSIT_EPOCHS, Participation, Seat, format_token, one_line,
};

/// The finding for `seat`.
pub(crate) fn classify_seat(seat: &Seat) -> Finding {
    let left = seat
        .epochs_left()
        .map_or_else(|| "unbounded".to_owned(), |n| n.to_string());
    let detail = Some(format!(
        "operator={:#x} participation={} deposit_token={} epochs_left={left} \
         burn_per_epoch_token={} effective_mbps={}",
        seat.operator,
        seat.participation().label(),
        format_token(seat.deposit),
        format_token(seat.burn_per_epoch()),
        seat.effective_mbps,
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
                "the deposit looks to cover an epoch at the current rate: run `decdn node \
                 deposit rejoin`"
                    .to_owned()
            } else {
                "run `decdn node deposit fund`, which rejoins once the deposit covers an epoch \
                 (or `decdn node deposit rejoin` after a top-up)"
                    .to_owned()
            }),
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

/// Read the seat of `operator` (or say why there is none) and push its
/// finding. An unreadable seat warns: the chain group reports the RPC.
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
        };
        target
            .read(operator, Duration::from_millis(timeout_ms))
            .await
    };
    match read.await {
        Ok(seat) => report.push(classify_seat(&seat)),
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
