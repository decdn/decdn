use super::*;
use crate::commands::doctor::{Report, Severity};

fn args_for() -> decdn_common::cli::DoctorArgs {
    // Build DoctorArgs via clap from an argv so RunArgs defaults are populated.
    use clap::Parser;
    #[derive(clap::Parser)]
    struct W {
        #[command(flatten)]
        a: decdn_common::cli::DoctorArgs,
    }
    W::parse_from(["x", "--offline"]).a
}

#[test]
fn invalid_config_is_a_fail_and_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("node.toml");
    // Missing required blockchain fields => resolve_config errors.
    std::fs::write(&cfg, "[cache]\ncache_size_mb = 1\n").unwrap();
    let mut report = Report::default();
    let resolved = check_config(&mut report, &args_for(), Some(&cfg));
    assert!(resolved.is_none());
    let last = report.findings.last().unwrap();
    assert_eq!(last.id, "config.resolves");
    assert_eq!(last.severity, Severity::Fail);
}

/// A `Warn` notice must reach `has_warn`, which is what `--strict` gates
/// the exit status on: an unbounded rate-limit bookkeeping map is exactly
/// the kind of thing an operator runs `doctor` to find, and it is
/// invisible in the resolved values themselves.
#[test]
fn warn_notice_becomes_a_warn_finding() {
    let mut report = Report::default();
    push_notice_findings(
        &mut report,
        &[ConfigNotice {
            level: ConfigNoticeLevel::Warn,
            field: "dht.rate_limit.max_tracked_per_peer".into(),
            message: "0: per-peer bookkeeping map is unbounded".into(),
        }],
    );
    let finding = report.findings.last().unwrap();
    assert_eq!(finding.id, "config.notice");
    assert_eq!(finding.severity, Severity::Warn);
    assert!(finding.title.contains("unbounded"));
    // The field is the grep-friendly tail, not part of the sentence —
    // a title of "field: message" reads as a stutter when the message
    // already opens with the offending value.
    assert_eq!(
        finding.detail.as_deref(),
        Some("field=dht.rate_limit.max_tracked_per_peer")
    );
    assert!(
        !finding
            .title
            .contains("dht.rate_limit.max_tracked_per_peer")
    );
    assert_eq!(
        finding.remediation.as_deref(),
        Some("review dht.rate_limit.max_tracked_per_peer in the config file")
    );
    assert!(report.has_warn());
}

/// An `Info` notice stays visible but must not move the exit status: a
/// deliberately disabled rate limit is working as configured, and a doctor
/// that warns about it trains the operator to ignore doctor.
#[test]
fn info_notice_is_visible_without_moving_exit_status() {
    let mut report = Report::default();
    push_notice_findings(
        &mut report,
        &[ConfigNotice {
            level: ConfigNoticeLevel::Info,
            field: "security.max_concurrent_handlers".into(),
            message: "0: dispatch concurrency caps disabled".into(),
        }],
    );
    let finding = report.findings.last().unwrap();
    assert_eq!(finding.severity, Severity::Pass);
    assert!(finding.title.contains("dispatch concurrency caps disabled"));
    // Nothing to remediate — the operator configured this on purpose.
    assert!(finding.remediation.is_none());
    assert!(!report.has_warn());
    assert!(!report.has_fail());
}
