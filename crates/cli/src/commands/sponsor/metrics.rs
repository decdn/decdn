//! `GET /metrics`: Prometheus text exposition of what `decdn sponsor` has
//! issued and refused.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::api::ErrorCode;

/// Counters the HTTP layer updates.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    issued: AtomicU64,
    errors: Mutex<BTreeMap<&'static str, u64>>,
}

impl Metrics {
    /// Count a capability handed out.
    pub(crate) fn issued(&self) {
        self.issued.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a request answered with the error `code`.
    pub(crate) fn error(&self, code: ErrorCode) {
        let mut errors = self
            .errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *errors.entry(code.as_str()).or_insert(0) += 1;
    }

    /// The exposition.
    pub(crate) fn render(&self) -> String {
        let mut out = String::new();
        family(
            &mut out,
            "decdn_sponsor_capabilities_issued_total",
            "counter",
            "Capabilities handed out.",
        );
        let _ = writeln!(
            out,
            "decdn_sponsor_capabilities_issued_total {}",
            self.issued.load(Ordering::Relaxed),
        );
        family(
            &mut out,
            "decdn_sponsor_request_errors_total",
            "counter",
            "Requests answered with an error, by error code.",
        );
        {
            let errors = self
                .errors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (code, n) in errors.iter() {
                let _ = writeln!(
                    out,
                    "decdn_sponsor_request_errors_total{{code=\"{code}\"}} {n}"
                );
            }
        }
        out
    }
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}
