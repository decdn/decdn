//! Live-enrichment group. Best-effort: a reachable daemon adds a health
//! finding and a real cache-footprint reading; nothing here fails the run on
//! its own beyond a binding mismatch.

use std::time::Duration;

use decdn_common::admin::{AdminRpcClient, BindingStatus, HealthResponse};
use decdn_common::config::ResolvedConfig;

use super::{Finding, Report, Severity};
use crate::commands::node::admin_conn::{AdminConn, TokenSource, is_unauthorized};

/// Whether this node's daemon is running, as far as the admin RPC tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Daemon {
    /// It answered a request that carried its token.
    Running,
    /// A server on the admin port refused the token. It can be the daemon, or
    /// any other server that answers `401`.
    Unverified,
    /// No daemon answered, or none was asked.
    Offline,
}

/// What the live probe learned, threaded back into other groups.
pub(crate) struct LiveInfo {
    /// Whether this node's daemon is running.
    pub(crate) daemon: Daemon,
    /// The daemon's reported `decdn_cache_bytes` gauge, when scraped.
    pub(crate) cache_bytes: Option<u64>,
    /// The operator address the daemon's `admin_v1_status` reports.
    pub(crate) operator: Option<String>,
}

impl LiveInfo {
    /// No daemon answered, or none was asked.
    pub(crate) const fn offline() -> Self {
        Self {
            daemon: Daemon::Offline,
            cache_bytes: None,
            operator: None,
        }
    }
}

/// Extract the `decdn_cache_bytes` gauge value from Prometheus text. Matches
/// only the exact series name (so a series that shares the prefix, such as
/// `decdn_cache_bytes_total`, is skipped), tolerates a `{...}`
/// label block, and takes the first whitespace-separated token after the
/// name/labels as the value (so a trailing sample timestamp is ignored).
pub(crate) fn parse_cache_bytes(metrics_body: &str) -> Option<u64> {
    metrics_body.lines().find_map(|line| {
        let line = line.trim_start();
        if line.starts_with('#') {
            return None;
        }
        let rest = line.strip_prefix("decdn_cache_bytes")?;
        // The character right after the name must end the series name:
        // whitespace (bare gauge) or `{` (labels). Otherwise this is a
        // different series sharing the prefix (e.g. `_total`).
        let after_name = match rest.chars().next() {
            Some(c) if c.is_ascii_whitespace() => rest,
            Some('{') => {
                let close = rest.find('}')?;
                rest.get(close + 1..)?
            }
            _ => return None,
        };
        let value = after_name.split_whitespace().next()?;
        // A Prometheus gauge value fits comfortably in u64; clamp negatives
        // (never expected for a byte count) and NaN to 0 rather than
        // propagating them via `as` truncation semantics.
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        value
            .parse::<f64>()
            .ok()
            .map(|v| if v.is_nan() || v < 0.0 { 0 } else { v as u64 })
    })
}

/// Probe the admin RPC and metrics endpoints for a live daemon. Best-effort:
/// an unreachable admin server is reported as a `Pass` ("offline diagnosis"),
/// not a failure — the config/disk/state groups still stand on their own.
pub(crate) async fn probe_live(
    report: &mut Report,
    cfg: &ResolvedConfig,
    args: &decdn_common::cli::DoctorArgs,
    global_config: Option<&std::path::Path>,
) -> LiveInfo {
    let dur = Duration::from_millis(args.timeout_ms);
    let Ok(admin_url) =
        crate::commands::node::resolve_admin_url(args.admin_url.as_deref(), global_config)
    else {
        report.push(Finding {
            group: "Live",
            id: "live.health",
            severity: Severity::Pass,
            title: "admin endpoint not resolvable — live checks skipped".into(),
            detail: None,
            remediation: None,
        });
        return LiveInfo::offline();
    };

    // The config this run checks names the node's data directory.
    let token = TokenSource::locate(Some(&cfg.identity.data_dir), None);
    let Ok(admin) = AdminConn::dial(admin_url, dur, token) else {
        report.push(Finding {
            group: "Live",
            id: "live.health",
            severity: Severity::Pass,
            title: "admin client could not be built — live checks skipped".into(),
            detail: None,
            remediation: None,
        });
        return LiveInfo::offline();
    };

    let health = admin.client.health().await;
    if health.as_ref().is_err_and(is_unauthorized) {
        report.push(Finding {
            group: "Live",
            id: "live.health",
            severity: Severity::Warn,
            title: "the server on the admin port refused the admin token — live checks skipped"
                .into(),
            detail: None,
            remediation: Some(admin.refusal()),
        });
        return LiveInfo {
            daemon: Daemon::Unverified,
            cache_bytes: scrape_cache_bytes(cfg, dur).await,
            operator: None,
        };
    }
    let Ok(health) = health else {
        // No daemon (or admin disabled) — not an error; the offline checks stand.
        report.push(Finding {
            group: "Live",
            id: "live.health",
            severity: Severity::Pass,
            title: "no running daemon detected (offline diagnosis)".into(),
            detail: None,
            remediation: None,
        });
        return LiveInfo::offline();
    };

    report_health(report, &health);

    // Scrape decdn_cache_bytes from the metrics endpoint (best-effort).
    let cache_bytes = scrape_cache_bytes(cfg, dur).await;
    // The operator the seat check reads (best-effort: a node without chain
    // wiring reports none).
    let operator = admin
        .client
        .status()
        .await
        .ok()
        .and_then(|status| status.operator_address);

    LiveInfo {
        daemon: Daemon::Running,
        cache_bytes,
        operator,
    }
}

/// Push the findings of a health answer: the daemon is up, its key is the
/// bound one or not, and it is in the registry or not.
fn report_health(report: &mut Report, health: &HealthResponse) {
    let mismatch = matches!(health.binding, BindingStatus::Mismatch);
    report.push(Finding {
        group: "Live",
        id: "live.health",
        severity: if mismatch { Severity::Fail } else { Severity::Pass },
        title: if mismatch {
            "daemon key/binding mismatch".into()
        } else {
            "daemon healthy".into()
        },
        detail: Some(format!(
            "binding={:?} registry_active={}",
            health.binding, health.registry_active
        )),
        remediation: if mismatch {
            Some(
                "the running key does not match the bound identity; check node.secret / registration"
                    .into(),
            )
        } else {
            None
        },
    });
    if !health.registry_active {
        report.push(Finding {
            group: "Live",
            id: "live.registry",
            severity: Severity::Warn,
            title: "node is not active in the on-chain registry".into(),
            detail: None,
            remediation: Some(
                "the Operator finding names the cause: run `decdn node register`, `decdn node \
                 deposit fund` or `decdn node deposit rejoin`"
                    .into(),
            ),
        });
    }
}

/// Fetch and parse `decdn_cache_bytes` from the node's metrics endpoint.
/// Best-effort: any failure (connection, timeout, parse) silently yields
/// `None` rather than a Finding — a healthy daemon with an unreachable
/// metrics port is not itself diagnostic-worthy here, and the failure detail
/// could otherwise leak the metrics URL into the report.
async fn scrape_cache_bytes(cfg: &ResolvedConfig, dur: Duration) -> Option<u64> {
    let url = format!(
        "http://{}:{}/metrics",
        cfg.observability.metrics_bind, cfg.observability.metrics_port
    );
    let client = reqwest::Client::builder().timeout(dur).build().ok()?;
    let body = client.get(&url).send().await.ok()?.text().await.ok()?;
    parse_cache_bytes(&body)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
