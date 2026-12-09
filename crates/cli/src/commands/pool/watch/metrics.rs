//! `GET /metrics`: Prometheus text exposition of the pool keeper's view of
//! the pool.

use std::fmt::Write as _;

use super::keeper::KeeperSnapshot;

/// The exposition of `pool`.
pub(super) fn render(pool: &KeeperSnapshot) -> String {
    let series: [(&str, &str, &str, u64); 6] = [
        (
            "decdn_pool_keeper_remaining_micro_usdc",
            "gauge",
            "The pool's remaining balance at the keeper's last read, in micro-USDC.",
            pool.remaining.0,
        ),
        (
            "decdn_pool_keeper_last_check_unix",
            "gauge",
            "Unix time of the keeper's last successful balance read (0: never).",
            pool.last_check_unix,
        ),
        (
            "decdn_pool_keeper_last_topup_unix",
            "gauge",
            "Unix time of the keeper's last successful top-up (0: never).",
            pool.last_topup_unix,
        ),
        (
            "decdn_pool_keeper_topups_total",
            "counter",
            "Successful pool top-ups.",
            pool.topups,
        ),
        (
            "decdn_pool_keeper_failures_total",
            "counter",
            "Failed chain reads and top-ups.",
            pool.failures,
        ),
        (
            "decdn_pool_keeper_topup_unconfirmed_since_unix",
            "gauge",
            "Unix time a top-up came back unconfirmed, while further top-ups are held \
             for it (0: none held).",
            pool.topup_unconfirmed_since_unix,
        ),
    ];
    let mut out = String::new();
    for (name, kind, help, value) in series {
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        );
    }
    out
}
