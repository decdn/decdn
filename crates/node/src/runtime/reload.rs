//! Hot-reload of mutable configuration fields on SIGHUP.
//!
//! Reloadable fields (applied in place; no restart required):
//!   - `observability.log_level`
//!   - `cache.pinned_hashes`
//!   - `cache.origins` (and the singular `cache.origin`): the new list
//!     applies to misses that start after the reload; a fill in progress
//!     keeps the origin it opened on. An entry equal to a running one keeps
//!     its backend, circuit breaker and memoised headers, so a filesystem
//!     root whose path is a symlink re-pointed elsewhere is read through its
//!     old target until the entry's path changes or the node restarts. A
//!     backend that fails to build aborts the reload.
//!   - all of `security.*` — the live `ConnectionLimiter` swaps its
//!     `Arc<Semaphore>` wholesale on reload (already-held permits drain
//!     into the previous semaphore on drop; new acquires hit the new
//!     one) and rebuilds its keyed [`governor`] rate limiter from the
//!     new quota, swapping it in under an `RwLock`. Token-bucket state
//!     is *not* preserved across the rebuild. `0` in any `security.*`
//!     field disables that layer.
//!   - the `[content]` denylist (`content.denied_hashes`) — hot reload here
//!     is load-bearing, not a
//!     convenience: ADR 011 sizes this mechanism to the one-hour removal
//!     clock, so a takedown must never wait on a daemon restart.
//!   - all of `[load_shed]` — the live `LoadShedController` swaps its
//!     policy in place.
//!   - `payment.free_peers` — the peers the node quotes zero. A request
//!     reads the set when it arrives, so a stream in flight keeps its quote.
//!

//! This list is the authority; `NodeCommand::Reload`'s help text in
//! `decdn-common` repeats it for operators, so extend both together.
//!
//! Any non-reloadable field the file carries gets a "requires restart"
//! message (logged on presence, not on change) — the runtime would
//! otherwise need to tear down the iroh endpoint, the metrics listener,
//! etc., which is far beyond the scope of a quick reload.
//!
//! The reload entry point ([`RuntimeReloadState::reload`]) is also
//! called directly by tests, so its only side effects are mutating
//! values inside [`RuntimeReloadState`] and emitting `tracing` events.
//! It does not touch any global state.
//!
//! On parse error, previous values are retained: the reload is
//! best-effort and a malformed file must never crash a running node.
//!
//! ## Section trait
//!
//! Each reloadable knob is a `ReloadableSection` impl. The trait
//! drives a fixed three-phase iteration in [`RuntimeReloadState::reload`].
//! Before it, the origin section's `prepare` builds the backends of new
//! origin entries, the one step that awaits; its outcome waits for phase 1.
//!
//! 1. **Resolve every section.** A single [`ConfigDiagnostics`] is threaded
//!    through every section's `resolve`, so an operator who broke
//!    multiple fields sees them all in one error rather than fixing them
//!    one SIGHUP at a time, and collapsed once at the end; any problem
//!    → return early with previous values retained for *every* section
//!    (the all-or-nothing contract). Resolved values
//!    are stashed in a per-section buffer cell
//!    (`Mutex<Option<Self::Resolved>>`) so the trait stays `dyn`-safe
//!    despite each section having its own `Resolved` type; every section
//!    populates its buffer on every resolve (a sentinel placeholder if
//!    it pushed to the bag). The early return skips the swap phase, and
//!    the next reload's `clear_buffer` evicts any leftover sentinel.
//! 2. **Run every `fallible_commit`.** The log-level filter swap is the
//!    only currently-fallible commit. This phase is the rollback
//!    boundary: commits already applied stay applied; a later failure
//!    aborts the rest. The trait makes this boundary explicit.
//! 3. **Run every `infallible_swap`.** Atomic stores, `ArcSwap` swaps,
//!    `ConnectionLimiter::reload`, the engine's origin swap, and the
//!    per-section "applied" tracing event live here. None can fail.
//!
//! The buffer cell is emptied at the start of every `reload()`, filled
//! by `resolve`, read by `fallible_commit`, and drained by
//! `infallible_swap`. A panic between `resolve` and `infallible_swap`
//! would leave a buffer populated; the next `reload()`'s clear step
//! evicts it before anything else runs.

use std::path::Path;
use std::sync::{Arc, PoisonError};

use super::BuiltOrigin;
use crate::dispatch::ConnectionLimiter;
use crate::geo_filter::GeoFilter;
use anyhow::Context;
use decdn_common::cli::common::{LogFormat, LogLevel};
use decdn_common::cli::run::{NetworkArgs, ObservabilityArgs};
use decdn_common::config::{
    ConfigDiagnostics, ConfigNotice, ConfigNoticeLevel, FileConfig, ResolvedLoadShed,
    ResolvedNetwork, ResolvedObservability, ResolvedSecurity, load_file_config,
    parse_pinned_hashes, resolve_load_shed_into, resolve_network_into, resolve_observability_into,
    resolve_origins_into, resolve_security_into, validate_port_layout_into,
};

/// Read-only snapshot of the reloadable fields, returned by
/// [`RuntimeReloadState::current`]. Used by `admin_v1_reload` to report
/// what's running after a successful reload — operators get back the
/// values their RPC just applied without having to scrape logs.
///
/// `log_level` is `Option` for the same reason `current_log_level` is on
/// the parent state: no `LogLevel` is running before the first reload
/// commits one, and none ever runs while `RUST_LOG` drives the live filter.
#[derive(Debug, Clone, Copy)]
pub struct ReloadSnapshot {
    /// The live log level. `None` before the first reload commits one, and
    /// for the life of the process while `RUST_LOG` drives the live filter.
    pub log_level: Option<decdn_common::cli::common::LogLevel>,
}

/// What a [`LogLevelSetter`] did with a requested level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevelApply {
    /// The live filter now runs at the requested level.
    Installed,
    /// The live filter came from `RUST_LOG` and stays in place: `RUST_LOG`
    /// wins over the config file for the life of the process.
    KeptRustLog,
}

/// Closure that swaps the live `EnvFilter` to one matching `level`.
///
/// Boxed so the runtime can hold it without naming the (large, layered)
/// concrete subscriber type that `tracing_subscriber::reload::Handle` is
/// generic over. Returning `anyhow::Result` lets the closure surface
/// filter-parse failures from the new directive string; the
/// [`LogLevelApply`] says whether the level was installed at all.
pub type LogLevelSetter =
    Box<dyn Fn(LogLevel) -> anyhow::Result<LogLevelApply> + Send + Sync + 'static>;

// ---------------------------------------------------------------------------
// Reloadable-section trait + section impls
// ---------------------------------------------------------------------------

/// One reloadable config section.
///
/// The three phases (`resolve` → `fallible_commit` → `infallible_swap`)
/// are driven in lockstep by [`RuntimeReloadState::reload`]: phase N runs
/// for *every* section before phase N+1 starts. That ordering is what
/// gives the all-or-nothing contract — a section that fails to resolve
/// aborts the reload before any other section's commit runs.
///
/// Each impl owns a `Mutex<Option<Resolved>>` buffer cell. `resolve`
/// fills it; `fallible_commit` reads it; `infallible_swap` drains it.
/// `clear_buffer` empties the cell at the start of every reload to
/// recover from a panic-mid-reload that left a stale value behind. The
/// associated `Resolved` type stays internal to each impl, so the
/// trait stays `dyn`-safe.
pub(crate) trait ReloadableSection: Send + Sync {
    /// Stable identifier for tracing event keys. Returning `&'static str`
    /// keeps it cheap and non-allocating in the hot path.
    fn name(&self) -> &'static str;

    /// Drop any value lingering in the buffer cell.
    ///
    /// Called once per `reload()` before phase 1 to keep the cell
    /// invariant ("populated only between `resolve` and `infallible_swap`")
    /// robust across previous panic-mid-reload paths. A poisoned mutex
    /// is recovered in place — losing the previous (now stale) value
    /// is the desired outcome.
    fn clear_buffer(&self);

    /// Phase 1: re-resolve from file, store the result in the section's
    /// buffer cell. Problems are pushed to the shared `bag` rather than
    /// returned as a `Result`, so every section's resolve runs before the
    /// aggregated bag is collapsed in `reload()`. Implementations must
    /// always populate the buffer (with a sentinel/default value if
    /// validation failed) — the buffer is only read downstream when the
    /// bag is empty, so a placeholder there is never observed by the
    /// commit/swap phases on the failure path.
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics);

    /// Phase 2: any commit step that can fail (e.g. swapping the live
    /// tracing filter). Default: no-op. The order of `fallible_commit`
    /// across sections is the same registration order as `resolve` and
    /// `infallible_swap`. **Rollback boundary:** once one section's
    /// `fallible_commit` returns `Ok`, that side-effect stays applied
    /// even if a later section's `fallible_commit` fails. The trait makes
    /// this boundary explicit.
    fn fallible_commit(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Phase 3: drain the buffer and apply the change to live state.
    /// Must not fail — atomic stores, `Arc` swaps, and `ConnectionLimiter::reload`
    /// are the only operations allowed here.
    fn infallible_swap(&self);
}

/// Emit each resolve-time notice a config resolve recorded, one event apiece.
///
/// Shared by the two paths that own a subscriber: `commands::run` replays what
/// `resolve_config` handed back once `init_tracing` has installed one, and
/// [`RuntimeReloadState::reload`] emits what the reloading sections recorded.
/// The SIGHUP half is the one only the caller can serve — a reload re-runs the
/// section resolvers against a daemon whose subscriber has been live for hours,
/// and only this layer holds it. Draining the shared bag rather than reaching
/// into one section means a future reloadable section is covered for free.
///
/// Severity comes from the notice: a `Warn` marks a value that weakens a
/// safety property and an operator alerting on `WARN` should see it, while an
/// `Info` marks a deliberate opt-out working as configured. `field` rides as a
/// `tracing` field rather than inside the message, so a JSON stream can be
/// filtered on it.
///
/// Two properties an operator has to know about. Delivery is subject to the
/// active filter: a node on `log_level = "error"`, or on a `RUST_LOG` that
/// names other targets, receives none of these. And every reload re-resolves
/// every section, so an unchanged notice repeats on each SIGHUP — the same
/// best-effort shape [`warn_restart_required_sections`] has.
pub(crate) fn emit_config_notices(notices: &[ConfigNotice]) {
    for notice in notices {
        match notice.level {
            ConfigNoticeLevel::Warn => {
                tracing::warn!(field = %notice.field, "{}", notice.message);
            }
            ConfigNoticeLevel::Info => {
                tracing::info!(field = %notice.field, "{}", notice.message);
            }
        }
    }
}

/// Set a cache-engine slot owned by a `ReloadableSection`, recovering
/// the inner value on a poisoned mutex. Used by [`RuntimeReloadState::attach_cache`]
/// to populate both the pinned-hashes and origin-retry sections from a
/// single attach call.
///
/// The poison flag is intentionally *not* cleared. Reachable poison
/// here implies a panic in some other code path that held the lock —
/// extremely rare since the lock's only callers are `attach_cache`
/// (this function) and the section's `infallible_swap`, both of which
/// are panic-free under workspace lints. The recovery write is
/// belt-and-braces: it ensures the engine reference is at least stored
/// (so e.g. the `pinned.engine` slot still receives the new engine if
/// it had been transiently poisoned), but the next `infallible_swap`
/// will see `lock()` return `Err` again and emit the section's
/// `tracing::error!` and skip its swap. This matches the codebase's
/// established "recover-the-data, log-loudly, do-not-clear-poison"
/// pattern (see also `attach_limiter` and the trait doc on
/// `ReloadableSection::infallible_swap`).
fn attach_engine_to_section(
    slot: &std::sync::Mutex<Option<decdn_cache::CacheEngine>>,
    engine: Option<decdn_cache::CacheEngine>,
    section: &'static str,
) {
    match slot.lock() {
        Ok(mut guard) => *guard = engine,
        Err(poisoned) => {
            tracing::error!(
                section,
                "runtime reload cache mutex poisoned during attach; recovering inner state"
            );
            *poisoned.into_inner() = engine;
        }
    }
}

/// Helper for the buffer-cell pattern. Each section keeps a
/// `Mutex<Option<Resolved>>`; this expression captures the "drain or log
/// and skip" idiom without each `infallible_swap` re-implementing it.
fn drain_or_log<T>(slot: &std::sync::Mutex<Option<T>>, section: &'static str) -> Option<T> {
    match slot.lock() {
        Ok(mut g) => g.take(),
        Err(poisoned) => {
            tracing::error!(
                section,
                "section buffer mutex poisoned during infallible_swap; \
                 swap skipped (previous value retained on the live path)"
            );
            // Drop the (possibly poisoned) value defensively.
            let _ = poisoned.into_inner().take();
            None
        }
    }
}

// ----- log_level ----------------------------------------------------------

/// Reloadable observability log level. The full `[observability]`
/// section isn't reloadable (`metrics_port`, `log_format`, etc. all
/// need a restart), but the level is. The other sub-fields get a
/// "requires restart" warning from [`Self::warn_restart_required_changes`]
/// when their resolved value differs from the one the node started with.
struct LogLevelSection {
    cli: ObservabilityArgs,
    setter: LogLevelSetter,
    /// Restart-required observability values the node started with.
    startup: StartupObservability,
    /// Cached log level last applied. `None` until a reload installs one —
    /// the live `EnvFilter` at startup may be a `RUST_LOG` directive we
    /// cannot reflect back into a `LogLevel`, so a `None` forces the setter
    /// to run and only a cached level suppresses no-op writes. While
    /// `RUST_LOG` drives the filter the setter keeps it
    /// ([`LogLevelApply::KeptRustLog`]) and this stays `None`, so every
    /// reload asks the setter again.
    current: std::sync::Mutex<Option<LogLevel>>,
    buf: std::sync::Mutex<Option<ResolvedObservability>>,
    /// Set by `fallible_commit` so `infallible_swap` knows whether the
    /// setter actually ran (we only update the cached `current` on a
    /// real apply, not on a skip — keeps "first reload always applies"
    /// honest).
    swap_applied: std::sync::Mutex<bool>,
}

impl ReloadableSection for LogLevelSection {
    fn name(&self) -> &'static str {
        "log_level"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
        if let Ok(mut g) = self.swap_applied.lock() {
            *g = false;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        let resolved = resolve_observability_into(&self.cli, file.observability.as_ref(), bag);
        if let Ok(mut g) = self.buf.lock() {
            *g = Some(resolved);
        }
    }
    fn fallible_commit(&self) -> anyhow::Result<()> {
        // Read (don't drain) the buffer — `infallible_swap` still needs
        // the value to update the cached `current` and emit the
        // tracing line.
        let new_level = {
            let g = self
                .buf
                .lock()
                .map_err(|_| anyhow::anyhow!("log-level buffer mutex poisoned"))?;
            match g.as_ref() {
                Some(r) => r.log_level,
                // `resolve` populates the buffer on success; if it's
                // empty here something upstream skipped the section,
                // which is a bug. Fail loud rather than silently no-op.
                None => return Err(anyhow::anyhow!("log-level buffer empty in fallible_commit")),
            }
        };
        // Lock the cached level for the duration of the change so a
        // racing reload can't observe a half-updated state.
        let mut current = self
            .current
            .lock()
            .map_err(|_| anyhow::anyhow!("log-level mutex poisoned"))?;
        // First reload (current is `None`) always applies — see the
        // struct's `current` doc.
        let log_level_changed = match *current {
            None => true,
            Some(prev) => prev != new_level,
        };
        if !log_level_changed {
            return Ok(());
        }
        match (self.setter)(new_level) {
            Err(err) => {
                tracing::warn!(error = %err, ?new_level, "failed to apply new log level; previous level retained");
                return Err(err);
            }
            // `RUST_LOG` still drives the live filter, so no file level is
            // running: leave `current` at `None` and the snapshot reports none.
            Ok(LogLevelApply::KeptRustLog) => return Ok(()),
            Ok(LogLevelApply::Installed) => {}
        }
        {
            *current = Some(new_level);
            if let Ok(mut g) = self.swap_applied.lock() {
                *g = true;
            }
        }
        Ok(())
    }
    fn infallible_swap(&self) {
        let Some(resolved) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let log_level_changed = self.swap_applied.lock().is_ok_and(|g| *g);
        tracing::info!(
            section = self.name(),
            log_level = %resolved.log_level,
            log_level_changed,
            "config reload section applied"
        );
    }
}

impl LogLevelSection {
    /// On each reload, warn for each restart-required observability field whose
    /// resolved value (CLI/env > file > default) differs from the startup value.
    /// A field that stays changed warns again on every reload. Reads
    /// the buffer `resolve` filled, so it runs after the commits and before the
    /// swap drains it.
    /// Names fields only: `otlp_endpoint` can carry credentials.
    fn warn_restart_required_changes(&self) {
        let Ok(guard) = self.buf.lock() else {
            return;
        };
        let Some(resolved) = guard.as_ref() else {
            return;
        };
        for field in observability_restart_required_changes(&self.startup, resolved) {
            tracing::warn!(
                field,
                "config reload: ignoring change to observability.{field} (requires restart)"
            );
        }
    }
}

/// The restart-required `[observability]` values a node started with.
#[derive(Debug)]
struct StartupObservability {
    log_format: LogFormat,
    metrics_port: u16,
    metrics_bind: std::net::IpAddr,
    admin_port: Option<u16>,
    otlp_endpoint: Option<String>,
}

impl StartupObservability {
    fn from_resolved(o: &ResolvedObservability) -> Self {
        Self {
            log_format: o.log_format,
            metrics_port: o.metrics_port,
            metrics_bind: o.metrics_bind,
            admin_port: o.admin_port,
            otlp_endpoint: o.otlp_endpoint.clone(),
        }
    }
}

/// Names of the restart-required observability fields whose reloaded value
/// differs from startup. `log_level` is hot-reloadable and never listed.
/// Exhaustively destructured so a new field must be classified here.
fn observability_restart_required_changes(
    startup: &StartupObservability,
    reloaded: &ResolvedObservability,
) -> Vec<&'static str> {
    let ResolvedObservability {
        log_level: _, // hot-reloadable
        log_format,
        metrics_port,
        metrics_bind,
        admin_port,
        otlp_endpoint,
    } = reloaded;
    [
        ("log_format", startup.log_format != *log_format),
        ("metrics_port", startup.metrics_port != *metrics_port),
        ("metrics_bind", startup.metrics_bind != *metrics_bind),
        ("admin_port", startup.admin_port != *admin_port),
        ("otlp_endpoint", startup.otlp_endpoint != *otlp_endpoint),
    ]
    .into_iter()
    .filter_map(|(field, changed)| changed.then_some(field))
    .collect()
}

// ----- pinned_hashes ------------------------------------------------------

/// Reloadable `cache.pinned_hashes`. The origin list has a section of its
/// own ([`OriginsSection`]); the rest of `cache.*` (`cache_dir`, sizes, the
/// origin retry, breaker and probe knobs) is not hot-reloadable.
struct PinnedHashesSection {
    /// Optional handle to the live cache engine. `None` in unit tests
    /// that exercise reload semantics without a real engine; populated
    /// at runtime via [`RuntimeReloadState::attach_cache`] before the
    /// SIGHUP select loop runs.
    engine: std::sync::Mutex<Option<decdn_cache::CacheEngine>>,
    buf: std::sync::Mutex<Option<decdn_cache::PinnedHashes>>,
    /// `cache.cache_size_mb` at boot, for the reload-time pin-budget re-check.
    /// Restart-required, so the boot value stays authoritative.
    cache_size_mb: u64,
}

impl ReloadableSection for PinnedHashesSection {
    fn name(&self) -> &'static str {
        "pinned_hashes"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        // Same shape as `resolve_cache_into`: bag-push on parse failure,
        // empty placeholder so later sections still run. `reload()`'s
        // early return guarantees the placeholder never reaches swap.
        let resolved = bag
            .try_with(
                "cache.pinned_hashes",
                parse_pinned_hashes(file.cache.as_ref().and_then(|c| c.pinned_hashes.as_deref()))
                    .context("invalid cache.pinned_hashes"),
            )
            .unwrap_or_else(decdn_cache::PinnedHashes::empty);
        if let Ok(mut g) = self.buf.lock() {
            *g = Some(resolved);
        }
    }
    fn infallible_swap(&self) {
        let Some(resolved) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let pinned_count = resolved.len();
        // The engine slot lock can be poisoned (see
        // `attach_cache`'s recovery path). On poison we forfeit the
        // swap rather than panic — operationally indistinguishable
        // from "cache not yet attached" and the same dedicated tracing
        // line covers it.
        let pin_diff = if let Ok(g) = self.engine.lock() {
            g.as_ref().map(|engine| {
                let diff = engine.set_pinned(&resolved);
                // Refresh the origin-held index now, so it holds a newly-added
                // pin (or a file dropped into the fs origin) without waiting for
                // the next periodic rescan (#1130). The next periodic rescan or
                // lag sweep schedules the announces from it. Detached so we
                // honor reload()'s no-await invariant; rescan is idempotent.
                let engine = engine.clone();
                let cache_size_mb = self.cache_size_mb;
                tokio::spawn(async move {
                    engine.rescan_origins().await;
                    // Re-check the pin budget here too, not just at boot: a reload
                    // is the one moment the pin set can grow past the cache ceiling
                    // on a running node.
                    super::warn_if_pins_exceed_cache(&engine, cache_size_mb);
                });
                diff
            })
        } else {
            tracing::error!(
                section = self.name(),
                "cache engine mutex poisoned in infallible_swap; pinning skipped"
            );
            None
        };
        let pinned_skipped_no_cache_attached = pin_diff.is_none();
        tracing::info!(
            section = self.name(),
            pinned_hashes = pinned_count,
            pinned_added = pin_diff.map(|d| d.added),
            pinned_removed = pin_diff.map(|d| d.removed),
            pinned_skipped_no_cache_attached,
            cache_attached = pin_diff.is_some(),
            "config reload section applied"
        );
    }
}

// ----- cache.origins ------------------------------------------------------

/// Reloadable `[[cache.origins]]` (and the singular `[cache.origin]`).
///
/// Building a backend can await (an S3 client, a filesystem root check), so
/// this section has a step the others lack: [`RuntimeReloadState::reload`]
/// runs [`Self::prepare`] before the three phases. `prepare` resolves the
/// list and builds a backend for each entry that no running entry equals;
/// an equal entry reuses the running backend. `resolve` then reports the
/// list's problems, or the build failure `prepare` stashed, into the shared
/// bag, so either aborts the whole reload. `infallible_swap` hands the list
/// to [`decdn_cache::CacheEngine::set_origins`], which keeps the breaker and
/// memoised headers of each reused backend.
struct OriginsSection {
    /// Live cache engine. Same lifecycle as [`PinnedHashesSection::engine`].
    engine: std::sync::Mutex<Option<decdn_cache::CacheEngine>>,
    /// The entries the engine serves, each with its backend. Seeded at
    /// bring-up by [`RuntimeReloadState::attach_origins`], replaced by each
    /// applied reload.
    current: std::sync::Mutex<Vec<BuiltOrigin>>,
    /// `cache.user_agent` at boot. Restart-required, so every backend this
    /// section builds sends the boot value.
    user_agent: String,
    /// What `prepare` produced for this reload: the list with its backends,
    /// or the first build failure. `None` when no engine is attached or the
    /// list does not resolve.
    prepared: std::sync::Mutex<Option<anyhow::Result<Vec<BuiltOrigin>>>>,
    /// The list `infallible_swap` applies. `None` when no engine is
    /// attached.
    buf: std::sync::Mutex<Option<ResolvedOrigins>>,
    /// Whether the node started with any origin. The role-derived defaults
    /// ([`role_derived_unset`]) were derived from it and keep that value
    /// until a restart.
    startup_has_origin: bool,
}

/// An origin list ready to swap in, with the role-derived fields the file
/// leaves unset.
struct ResolvedOrigins {
    /// The entries, each with its backend.
    list: Vec<BuiltOrigin>,
    /// The role-derived fields the file does not set ([`role_derived_unset`]).
    role_derived: Vec<&'static str>,
}

/// The `[cache]` fields whose default the resolver derives from whether the
/// node has any origin, and which `file` does not set. Startup derives them
/// once; a value the file sets is the operator's, not role-derived.
fn role_derived_unset(file: &FileConfig) -> Vec<&'static str> {
    let cache = file.cache.as_ref();
    [
        (
            "cache.node_to_node_pull_through_enabled",
            cache.and_then(|c| c.node_to_node_pull_through_enabled),
        ),
        (
            "cache.relay_foreign_namespaces",
            cache.and_then(|c| c.relay_foreign_namespaces),
        ),
    ]
    .into_iter()
    .filter_map(|(field, set)| set.is_none().then_some(field))
    .collect()
}

impl OriginsSection {
    /// Resolve the file's origin list and build the backend of every entry
    /// that no running entry equals, reusing the running backend of each
    /// equal one. Each running backend is reused by at most one entry. The
    /// outcome waits in `prepared` for `resolve`. Does nothing when no
    /// engine is attached or the list does not resolve: `resolve` reports
    /// the list's problems itself.
    async fn prepare(&self, file: &FileConfig) {
        // A poisoned `prepared` or `current` only means a prior holder
        // panicked; the value inside is still the one to use, as in
        // `attach_origins`.
        *self.prepared.lock().unwrap_or_else(PoisonError::into_inner) = None;
        let attached = self.engine.lock().is_ok_and(|g| g.is_some());
        if !attached {
            return;
        }
        let mut scratch = ConfigDiagnostics::new();
        let entries = resolve_origins_into(file.cache.as_ref(), &mut scratch);
        if scratch.problem_count() > 0 {
            return;
        }
        let running: Vec<BuiltOrigin> = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut unused: Vec<Option<BuiltOrigin>> = running.into_iter().map(Some).collect();
        let mut built = Vec::with_capacity(entries.len());
        let mut outcome = Ok(());
        for (idx, entry) in entries.into_iter().enumerate() {
            let reused = unused
                .iter_mut()
                .find(|slot| {
                    slot.as_ref()
                        .is_some_and(|running| running.entry.backend == entry.backend)
                })
                .and_then(Option::take);
            let backend = if let Some(running) = reused {
                running.backend
            } else {
                match super::build_origin(&entry.backend, &self.user_agent)
                    .await
                    .with_context(|| format!("cache.origins[{idx}]"))
                {
                    Ok(backend) => backend,
                    Err(err) => {
                        outcome = Err(err);
                        break;
                    }
                }
            };
            built.push(BuiltOrigin { entry, backend });
        }
        *self.prepared.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(outcome.map(|()| built));
    }

    /// Warn once when a reload changes whether the node has any origin
    /// (`before` to `after`) away from its startup role, naming the
    /// `role_derived` fields the file leaves unset. Those keep the value
    /// startup derived until a restart. A reload that moves the node back to
    /// its startup role makes them right again, so it says nothing.
    fn warn_on_role_change(&self, before: bool, after: bool, role_derived: &[&'static str]) {
        if before == after || after == self.startup_has_origin || role_derived.is_empty() {
            return;
        }
        tracing::warn!(
            section = self.name(),
            has_origin = after,
            fields = %role_derived.join(", "),
            "config reload: the node now {}, but these defaults, derived \
             from whether it has one, keep their startup value until a restart; \
             set them in the file or restart the node",
            if after { "has an origin" } else { "has no origin" }
        );
    }
}

impl ReloadableSection for OriginsSection {
    fn name(&self) -> &'static str {
        "cache.origins"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        // Startup's validation, into the shared bag: a list that does not
        // resolve aborts the reload.
        let _entries = resolve_origins_into(file.cache.as_ref(), bag);
        let prepared = self
            .prepared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let list = match prepared {
            Some(Ok(list)) => Some(list),
            Some(Err(err)) => {
                let _ = bag.try_with::<()>("cache.origins", Err(err));
                None
            }
            None => None,
        };
        if let Ok(mut g) = self.buf.lock() {
            *g = list.map(|list| ResolvedOrigins {
                list,
                role_derived: role_derived_unset(file),
            });
        }
    }
    fn infallible_swap(&self) {
        let resolved = drain_or_log(&self.buf, self.name());
        let (list, role_derived) = match resolved {
            Some(ResolvedOrigins { list, role_derived }) => (Some(list), role_derived),
            None => (None, Vec::new()),
        };
        let Ok(engine) = self.engine.lock().map(|g| g.clone()) else {
            tracing::error!(
                section = self.name(),
                "cache engine mutex poisoned in infallible_swap; origin swap skipped"
            );
            return;
        };
        let (Some(engine), Some(list)) = (engine, list) else {
            tracing::info!(
                section = self.name(),
                origins_skipped_no_cache_attached = true,
                "config reload section applied"
            );
            return;
        };
        let swap = engine.set_origins(list.iter().map(BuiltOrigin::root).collect());
        let origins = list.len();
        let before = match self.current.lock() {
            Ok(mut g) => std::mem::replace(&mut *g, list),
            Err(poisoned) => std::mem::replace(&mut *poisoned.into_inner(), list),
        };
        self.warn_on_role_change(!before.is_empty(), origins > 0, &role_derived);
        if swap.added > 0 || swap.removed > 0 {
            // Refresh the origin-held index to the new roots now, so it
            // holds an added root's hashes and drops a removed root's
            // without waiting for the next periodic rescan (#1130). The next
            // periodic rescan or lag sweep schedules the announces from it.
            // Detached so `infallible_swap` stays synchronous.
            tokio::spawn(async move { engine.rescan_origins().await });
        }
        tracing::info!(
            section = self.name(),
            origins,
            origins_kept = swap.kept,
            origins_added = swap.added,
            origins_removed = swap.removed,
            "config reload section applied"
        );
    }
}

// ----- content ------------------------------------------------------------

/// Reloadable `[content]` section — the ADR 011 local denylist.
///
/// Hot-reloadable is the whole point, not a convenience: ADR 011 §One-hour
/// removal orders sizes this mechanism to the EU TCO one-hour clock, and a
/// restart-only denylist would put a daemon bounce (dropping every in-flight
/// paid stream) on the critical path of discharging a legal order.
///
/// `content.regions` is restart-only: the blacklist sync reads it at boot.
struct ContentSection {
    /// Live cache engine, which holds the denylist. Same lifecycle as
    /// [`PinnedHashesSection::engine`] — attached via
    /// [`RuntimeReloadState::attach_cache`] before the reload loop runs.
    ///
    /// Hashes go to the engine because "will this node serve/announce/acquire
    /// this hash" has four consumers and ADR 011 needs one answer for all of
    /// them; see `CacheEngine::refuses`.
    engine: std::sync::Mutex<Option<decdn_cache::CacheEngine>>,
    buf: std::sync::Mutex<Option<decdn_common::config::ResolvedContent>>,
}

impl ReloadableSection for ContentSection {
    fn name(&self) -> &'static str {
        "content"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        // Same shape as the other sections: bag-push on parse failure, empty
        // placeholder so later sections still run. `reload()`'s early return
        // guarantees the placeholder never reaches swap — which matters more
        // here than elsewhere, since swapping an empty placeholder would
        // silently UN-deny everything the operator had denied.
        let denied_hashes = bag
            .try_with(
                "content.denied_hashes",
                decdn_common::config::parse_denied_hashes(
                    file.content
                        .as_ref()
                        .and_then(|c| c.denied_hashes.as_deref()),
                )
                .context("invalid content.denied_hashes"),
            )
            .unwrap_or_default();
        if let Ok(mut g) = self.buf.lock() {
            *g = Some(decdn_common::config::ResolvedContent {
                denied_hashes,
                regions: Vec::new(),
            });
        }
    }
    fn infallible_swap(&self) {
        let Some(resolved) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let denied_hashes = resolved.denied_hashes;
        let Ok(engine_guard) = self.engine.lock() else {
            // Same poison handling as `PinnedHashesSection`: forfeit the swap
            // rather than panic. Unlike pinning, a forfeited swap here leaves a
            // takedown undischarged, so it is ERROR and says so.
            tracing::error!(
                section = self.name(),
                "cache engine mutex poisoned; the denied-hash set was NOT updated and any \
                 takedown in this reload is undischarged"
            );
            return;
        };
        let hash_diff = engine_guard
            .as_ref()
            .map(|engine| engine.set_denied(&denied_hashes));
        tracing::info!(
            section = self.name(),
            denied_hashes = denied_hashes.len(),
            denied_hashes_added = hash_diff.map(|d| d.added),
            denied_hashes_removed = hash_diff.map(|d| d.removed),
            denied_hashes_skipped_no_cache_attached = hash_diff.is_none(),
            "config reload section applied"
        );
    }
}

// ----- security -----------------------------------------------------------

/// Reloadable `[security]` section.
struct SecuritySection {
    /// Optional handle to the live `ConnectionLimiter`. Same lifecycle
    /// rules as `PinnedHashesSection::engine` — populated via
    /// [`RuntimeReloadState::attach_limiter`] before the select loop.
    limiter: std::sync::Mutex<Option<Arc<ConnectionLimiter>>>,
    /// The resolved section and the region filter built from it. The
    /// database file is read in `resolve`, so an unreadable file fails the
    /// reload before any section swaps and the live filter stays.
    buf: std::sync::Mutex<Option<(ResolvedSecurity, Option<Arc<GeoFilter>>)>>,
}

impl ReloadableSection for SecuritySection {
    fn name(&self) -> &'static str {
        "security"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        let resolved = resolve_security_into(file.security.as_ref(), bag);
        let geo = bag
            .try_with(
                "security.geoip_database",
                GeoFilter::from_security(&resolved),
            )
            .flatten();
        if let Ok(mut g) = self.buf.lock() {
            *g = Some((resolved, geo));
        }
    }
    fn infallible_swap(&self) {
        let Some((resolved, geo)) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let security_attached = if let Ok(g) = self.limiter.lock() {
            if let Some(lim) = g.as_ref() {
                lim.reload(&resolved);
                lim.set_geo_filter(geo);
                true
            } else {
                false
            }
        } else {
            tracing::error!(
                section = self.name(),
                "limiter mutex poisoned in infallible_swap; security swap skipped"
            );
            false
        };
        tracing::info!(
            section = self.name(),
            security_attached,
            max_concurrent_handlers = resolved.max_concurrent_handlers,
            denied_regions = resolved.deny_regions.len(),
            "config reload section applied"
        );
    }
}

// ----- load shed -----------------------------------------------------------

/// Reloadable `[load_shed]` section: resolves the config block into a
/// buffer, then swaps the live `LoadShedController`'s policy on
/// `infallible_swap`.
struct LoadShedSection {
    /// Optional handle to the live `LoadShedController`. Same lifecycle
    /// rules as `SecuritySection::limiter` — populated via
    /// [`RuntimeReloadState::attach_load_shed`] before the select loop.
    controller: std::sync::Mutex<Option<Arc<crate::load_shed::LoadShedController>>>,
    buf: std::sync::Mutex<Option<ResolvedLoadShed>>,
}

impl ReloadableSection for LoadShedSection {
    fn name(&self) -> &'static str {
        "load_shed"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        let resolved = resolve_load_shed_into(file.load_shed.as_ref(), bag);
        if let Ok(mut g) = self.buf.lock() {
            *g = Some(resolved);
        }
    }
    fn infallible_swap(&self) {
        let Some(resolved) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let load_shed_attached = if let Ok(g) = self.controller.lock() {
            if let Some(ctrl) = g.as_ref() {
                ctrl.reload(&resolved);
                true
            } else {
                false
            }
        } else {
            tracing::error!(
                section = self.name(),
                "controller mutex poisoned in infallible_swap; load-shed swap skipped"
            );
            false
        };
        tracing::info!(
            section = self.name(),
            load_shed_attached,
            policy = ?resolved.policy,
            egress_budget_mbps = resolved.egress_budget_mbps,
            max_concurrent_serves_high = resolved.max_concurrent_serves_high,
            max_concurrent_serves_low = resolved.max_concurrent_serves_low,
            per_client_serve_cap = resolved.per_client_serve_cap,
            "config reload section applied"
        );
    }
}

// ----- payment.free_peers ---------------------------------------------------

/// Reloadable `payment.free_peers`: the peers this node quotes zero (ADR 005
/// § Quote rules). An operator adds a node to its trusted set with a reload
/// on each node, not a restart. A stream reads the set once, when its
/// request arrives, so a stream in flight keeps the quote it got. The rest of
/// `[payment]` is restart-required.
struct FreePeersSection {
    /// The live set the client handler reads.
    live: crate::handlers::client::FreePeers,
    buf: std::sync::Mutex<Option<std::collections::HashSet<iroh::PublicKey>>>,
}

impl ReloadableSection for FreePeersSection {
    fn name(&self) -> &'static str {
        "payment.free_peers"
    }
    fn clear_buffer(&self) {
        if let Ok(mut g) = self.buf.lock() {
            *g = None;
        }
    }
    fn resolve(&self, file: &FileConfig, bag: &mut ConfigDiagnostics) {
        let resolved = decdn_common::config::resolve_free_peers_into(file.payment.as_ref(), bag);
        if let Ok(mut g) = self.buf.lock() {
            *g = Some(resolved);
        }
    }
    fn infallible_swap(&self) {
        let Some(resolved) = drain_or_log(&self.buf, self.name()) else {
            return;
        };
        let previous = self.live.swap(Arc::new(resolved));
        let current = self.live.load();
        let added: Vec<String> = current
            .difference(&previous)
            .map(ToString::to_string)
            .collect();
        let removed: Vec<String> = previous
            .difference(&current)
            .map(ToString::to_string)
            .collect();
        tracing::info!(
            section = self.name(),
            free_peers = current.len(),
            free_peers_added = ?added,
            free_peers_removed = ?removed,
            "config reload section applied"
        );
    }
}

// ---------------------------------------------------------------------------
// RuntimeReloadState
// ---------------------------------------------------------------------------

/// Shared, mutable handles for the fields the runtime can hot-reload.
///
/// Held inside an `Arc` so the SIGHUP handler and the handlers can both
/// observe updates. Each section is registered as both a concrete
/// `Arc<SectionStruct>` (so `attach_*` and accessors can reach into its
/// state) and as `Arc<dyn ReloadableSection>` (so `reload()` drives the
/// three-phase iteration without a central match arm per section).
///
/// Adding a new reloadable knob: implement `ReloadableSection` for a
/// new struct, `Arc` it once at construction, and append to the
/// `sections` vec — no central touch of `RuntimeReloadState::reload`.
pub struct RuntimeReloadState {
    log_level: Arc<LogLevelSection>,
    pinned: Arc<PinnedHashesSection>,
    origins: Arc<OriginsSection>,
    security: Arc<SecuritySection>,
    content: Arc<ContentSection>,
    load_shed: Arc<LoadShedSection>,
    free_peers: Arc<FreePeersSection>,
    /// Iteration order for the three-phase reload: `log_level`,
    /// `pinned_hashes`, `cache.origins`, `security`, `content`,
    /// `load_shed`, then `payment.free_peers`. The order matters for reproducibility (operator-visible
    /// tracing event order) and for the rollback-boundary contract documented
    /// on the trait: moving `log_level` earlier or later would change which
    /// pre-`log_level` commits survive a setter failure.
    sections: Vec<Arc<dyn ReloadableSection>>,
    /// Serialises concurrent reloads. A SIGHUP racing an `admin_v1_reload`
    /// (both call [`Self::reload`]) waits here, so one reload's origin
    /// `prepare`, its three phases and its swaps never interleave with
    /// another's. An async lock, because the origin `prepare` awaits while
    /// it holds it. Guards no data: the per-section buffer cells own the
    /// in-flight state.
    reload_lock: tokio::sync::Mutex<()>,
    /// Counts failed reloads into `decdn_config_reload_failures_total`. Set
    /// once by [`Self::attach_metrics`]; a reload before that is not counted.
    metrics: std::sync::OnceLock<Arc<crate::metrics::Metrics>>,
    /// The `[network]` CLI/env overrides the node started with. Each reload
    /// resolves the reloaded `[network]` table under them, so the CLI > file
    /// precedence of startup holds.
    network_cli: NetworkArgs,
    /// The `[network]` values the node runs with. `[network]` is
    /// restart-required: a reload validates the table and names each field
    /// that differs from these, but applies nothing.
    startup_network: ResolvedNetwork,
}

impl std::fmt::Debug for RuntimeReloadState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeReloadState")
            .field("current_log_level", &self.log_level.current)
            .finish_non_exhaustive()
    }
}

impl RuntimeReloadState {
    /// Build a reload state from the resolved-at-startup values plus the
    /// closure that mutates the live tracing filter.
    ///
    /// `current_log_level` is intentionally seeded to `None` rather than
    /// to `initial.observability.log_level`: at startup the live
    /// `EnvFilter` may have been built from `RUST_LOG` (see
    /// `commands::run`'s `try_from_default_env`), in which case the
    /// resolved config value is *not* what's running. Forcing the first
    /// reload to apply unconditionally is simpler and more correct than
    /// trying to reflect the env-filter directive back into a `LogLevel`.
    ///
    /// `network_cli` is the `[network]` CLI/env overrides the node started
    /// with. A reload resolves the reloaded `[network]` table under them to
    /// validate it and diff it against `initial.network`.
    pub fn new(
        observability_cli: ObservabilityArgs,
        network_cli: NetworkArgs,
        initial: &decdn_common::config::ResolvedConfig,
        log_level_setter: LogLevelSetter,
    ) -> Self {
        let log_level = Arc::new(LogLevelSection {
            cli: observability_cli,
            setter: log_level_setter,
            startup: StartupObservability::from_resolved(&initial.observability),
            current: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
            swap_applied: std::sync::Mutex::new(false),
        });
        let pinned = Arc::new(PinnedHashesSection {
            engine: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
            cache_size_mb: initial.cache.cache_size_mb,
        });
        let origins = Arc::new(OriginsSection {
            engine: std::sync::Mutex::new(None),
            current: std::sync::Mutex::new(Vec::new()),
            user_agent: initial.cache.user_agent.clone(),
            prepared: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
            startup_has_origin: !initial.cache.origins.is_empty(),
        });
        let security = Arc::new(SecuritySection {
            limiter: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
        });
        let content = Arc::new(ContentSection {
            engine: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
        });
        let load_shed = Arc::new(LoadShedSection {
            controller: std::sync::Mutex::new(None),
            buf: std::sync::Mutex::new(None),
        });
        let free_peers = Arc::new(FreePeersSection {
            live: Arc::new(arc_swap::ArcSwap::from_pointee(
                initial.payment.free_peers.clone(),
            )),
            buf: std::sync::Mutex::new(None),
        });
        // Registration order sets the commit order: log_level,
        // pinned_hashes, cache.origins, security, content, load_shed,
        // payment.free_peers. The
        // order matters for reproducibility (operator-visible tracing event
        // order) and for the rollback-boundary contract documented on the
        // trait: moving log_level later or earlier would change which
        // pre-log_level commits survive a setter failure.
        let sections: Vec<Arc<dyn ReloadableSection>> = vec![
            Arc::clone(&log_level) as _,
            Arc::clone(&pinned) as _,
            Arc::clone(&origins) as _,
            Arc::clone(&security) as _,
            Arc::clone(&content) as _,
            Arc::clone(&load_shed) as _,
            Arc::clone(&free_peers) as _,
        ];
        Self {
            log_level,
            pinned,
            origins,
            security,
            content,
            load_shed,
            free_peers,
            sections,
            reload_lock: tokio::sync::Mutex::new(()),
            metrics: std::sync::OnceLock::new(),
            network_cli,
            startup_network: initial.network.clone(),
        }
    }

    /// The live `payment.free_peers` set, seeded from the startup config. The
    /// client handler reads it, and each reload swaps it.
    pub fn free_peers(&self) -> crate::handlers::client::FreePeers {
        Arc::clone(&self.free_peers.live)
    }

    /// Attach the node metrics so failed reloads are counted. Call once, before
    /// the SIGHUP select loop runs; a second call keeps the first handle.
    pub fn attach_metrics(&self, metrics: Arc<crate::metrics::Metrics>) {
        let _already_attached = self.metrics.set(metrics);
    }

    /// Attach the live cache engine after it's been built. Must be called
    /// before the SIGHUP select loop runs — see `runtime::run`.
    /// Detaching is permitted (pass `None`) but the runtime never needs
    /// to: the engine outlives the reload state by construction.
    ///
    /// **Poison handling.** A poisoned mutex is recovered by replacing
    /// the inner value via `PoisonError::into_inner()`, but the poison
    /// flag is *not* cleared — `Mutex::lock()` will return `Err` again
    /// the next time anyone tries to take the guard. The first
    /// subsequent `reload()` will therefore skip the pinned-set swap
    /// for that section (see `PinnedHashesSection::infallible_swap`).
    /// Recovery here ensures the new engine is at least stored for the
    /// (non-reload-driven) live path.
    pub fn attach_cache(&self, engine: Option<decdn_cache::CacheEngine>) {
        attach_engine_to_section(&self.content.engine, engine.clone(), "content");
        attach_engine_to_section(&self.origins.engine, engine.clone(), "cache.origins");
        attach_engine_to_section(&self.pinned.engine, engine, "pinned_hashes");
    }

    /// Seed the origin list the attached engine serves, each entry with the
    /// backend built for it at bring-up. A reload compares its entries with
    /// these and reuses the backend of each equal one. Call it with the list
    /// the engine opened over, right after [`Self::attach_cache`].
    pub(crate) fn attach_origins(&self, origins: Vec<BuiltOrigin>) {
        match self.origins.current.lock() {
            Ok(mut guard) => *guard = origins,
            Err(poisoned) => {
                tracing::error!(
                    "runtime reload origins mutex poisoned during attach; recovering inner state"
                );
                *poisoned.into_inner() = origins;
            }
        }
    }

    /// Attach the live `ConnectionLimiter` after it's been built. Same
    /// shape as [`Self::attach_cache`]: must be called before the SIGHUP
    /// select loop, supports `None` for tests, recovers from a poisoned
    /// mutex by replacing the inner state.
    pub fn attach_limiter(&self, limiter: Option<Arc<ConnectionLimiter>>) {
        match self.security.limiter.lock() {
            Ok(mut guard) => *guard = limiter,
            Err(poisoned) => {
                tracing::error!(
                    "runtime reload limiter mutex poisoned during attach; recovering inner state"
                );
                *poisoned.into_inner() = limiter;
            }
        }
    }

    /// Attach the live `LoadShedController` after it's been built. Same
    /// shape as [`Self::attach_limiter`]: must be called before the SIGHUP
    /// select loop, supports `None` for tests, recovers from a poisoned
    /// mutex by replacing the inner state.
    pub fn attach_load_shed(&self, controller: Option<Arc<crate::load_shed::LoadShedController>>) {
        match self.load_shed.controller.lock() {
            Ok(mut guard) => *guard = controller,
            Err(poisoned) => {
                tracing::error!(
                    "runtime reload load-shed controller mutex poisoned during attach; \
                     recovering inner state"
                );
                *poisoned.into_inner() = controller;
            }
        }
    }

    /// Build a state for tests outside `runtime::reload::tests` that need
    /// to drive `reload()` end-to-end (e.g. `admin::tests` exercising
    /// `admin_v1_reload`). Centralised here rather than duplicated per
    /// test module so the boilerplate `ResolvedConfig` for which fields
    /// reload reads stays in one place — drift between two copies would
    /// give different test surfaces for the same code path.
    #[cfg(test)]
    // One flat `ResolvedConfig` literal enumerating every reload-relevant field;
    // it crossed 100 lines once both #651 (`discovery`) and #831 (node-pull cache
    // knobs) added fields. Splitting the single struct literal across helpers
    // would obscure which fields the reload path reads, not clarify it.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn for_test_with_setter(
        level: decdn_common::cli::common::LogLevel,
        log_level_setter: LogLevelSetter,
    ) -> Self {
        use std::path::PathBuf;

        use decdn_common::config::{
            ResolvedBlockchain, ResolvedCache, ResolvedConfig, ResolvedIdentity, ResolvedNetwork,
            ResolvedObservability, ResolvedPayment, ResolvedSecurity,
        };

        let cfg = ResolvedConfig {
            identity: ResolvedIdentity {
                data_dir: PathBuf::from("/tmp/decdn-test"),
                region: None,
            },
            network: ResolvedNetwork {
                bind_port: 4433,
                relay_urls: Vec::new(),
                external_addrs: Vec::new(),
                discovery: decdn_common::config::ResolvedDiscovery::default(),
            },
            blockchain: ResolvedBlockchain {
                origin_assignment_address: None,
                publisher_registry_address: None,
                rpc_url: "http://localhost:8545".into(),
                eth_keystore: PathBuf::from("/tmp/keystore.json"),
                keystore_password_file: None,
                payment_chains: vec![decdn_common::config::ResolvedPaymentChain {
                    rpc_url: "http://localhost:8545".into(),
                    chain_id: decdn_common::config::DEFAULT_CHAIN_ID,
                    payment_pools: vec![alloy::primitives::Address::with_last_byte(1)],
                    redeem_idle_floor_micro_usdc: 10_000,
                }],
                cctp_sweep_receiver_address: None,
                operator_registry_address: "0x0000000000000000000000000000000000000002".into(),
                rpc_watchdog_interval_sec: 30,
                receipt_poll_interval_ms: 7000,
                redeem_threshold_micro_usdc: 1_000_000,
                redeem_max_vouchers_per_tx: 300,
                redeem_interval_secs: 300,
                buyer_working_deposit_micro_usdc: 10_000_000,
                buyer_max_approve: true,
                pool_min_remaining_deposit_micro_usdc: 1_000_000,
                deposit_warn_epochs: 4,
                content_blacklist_address: None,
                content_blacklist_poll_interval_sec: 600,
                chain_staleness_grace_sec: 1800,
                chain_id: decdn_common::config::DEFAULT_CHAIN_ID,
            },
            cache: ResolvedCache {
                cache_dir: PathBuf::from("/tmp/cache"),
                cache_size_mb: 1024,
                disk_headroom_mb: 8192,
                max_blob_size_mb: 128,
                max_rate_per_mb: 0,
                origins: Vec::new(),
                pinned_hashes: decdn_cache::PinnedHashes::empty(),
                origin_retry: decdn_cache::RetryPolicy::default(),
                circuit_breaker: decdn_cache::CircuitBreakerPolicy::default(),
                user_agent: decdn_cache::DEFAULT_USER_AGENT.to_string(),
                gc_interval_sec: 0,
                fs_rescan_interval_sec: 0,
                origin_probe_ttl_sec: decdn_common::config::DEFAULT_ORIGIN_PROBE_TTL_SEC,
                origin_probe_negative_ttl_sec:
                    decdn_common::config::DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL_SEC,
                origin_probe_fault_ttl_sec:
                    decdn_common::config::DEFAULT_ORIGIN_PROBE_FAULT_TTL_SEC,
                origin_probe_timeout_ms: decdn_common::config::DEFAULT_ORIGIN_PROBE_TIMEOUT_MS,
                origin_probe_memo_capacity:
                    decdn_common::config::DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY,
                eviction_high_water_pct: 90,
                eviction_target_pct: 80,
                eviction_per_sweep_budget: 16,
                eviction_tick_secs: 1,
                node_to_node_pull_through_enabled: false,
                relay_foreign_namespaces: decdn_common::config::DEFAULT_RELAY_FOREIGN_NAMESPACES,
                attestation_ttl_sec: decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
                node_pull_open_fanout: decdn_common::config::DEFAULT_NODE_PULL_OPEN_FANOUT,
                node_pull_timeout_sec: decdn_common::config::DEFAULT_NODE_PULL_TIMEOUT_SEC,
                node_pull_stall_window_sec:
                    decdn_common::config::DEFAULT_NODE_PULL_STALL_WINDOW_SEC,
                node_pull_min_throughput_bps:
                    decdn_common::config::DEFAULT_NODE_PULL_MIN_THROUGHPUT_BPS,
                eviction_policy: decdn_common::config::DEFAULT_EVICTION_POLICY.to_string(),
                admission_policy: decdn_common::config::DEFAULT_ADMISSION_POLICY.to_string(),
                tinylfu: decdn_common::config::ResolvedTinyLfu {
                    sketch_bytes: decdn_common::config::DEFAULT_TINYLFU_SKETCH_BYTES,
                    promotion_threshold: decdn_common::config::DEFAULT_TINYLFU_PROMOTION_THRESHOLD,
                    probation_target_pct:
                        decdn_common::config::DEFAULT_TINYLFU_PROBATION_TARGET_PCT,
                    aging_halflife_sec: decdn_common::config::DEFAULT_TINYLFU_AGING_HALFLIFE_SEC,
                },
                serve_economics: decdn_common::config::ResolvedServeEconomics {
                    policy: decdn_common::config::DEFAULT_SERVE_ECONOMICS_POLICY.to_string(),
                    discount_bps: decdn_common::config::DEFAULT_SERVE_ECONOMICS_DISCOUNT_BPS,
                    n_max: decdn_common::config::DEFAULT_SERVE_ECONOMICS_N_MAX,
                    warming_budget: decdn_common::config::DEFAULT_SERVE_ECONOMICS_WARMING_BUDGET,
                    warming_refill: decdn_common::config::DEFAULT_SERVE_ECONOMICS_WARMING_REFILL,
                },
            },
            // Placeholder rate — `payment.*` is restart-required.
            payment: ResolvedPayment {
                rate_per_mb: 1,
                free_peers: std::collections::HashSet::new(),
                frame_target_bytes: decdn_common::config::DEFAULT_FRAME_TARGET_BYTES,
                voucher_commit_interval_ms:
                    decdn_common::config::DEFAULT_VOUCHER_COMMIT_INTERVAL_MS,
            },
            observability: ResolvedObservability {
                log_level: level,
                log_format: decdn_common::cli::common::LogFormat::Pretty,
                metrics_port: 9090,
                metrics_bind: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                admin_port: Some(9191),
                otlp_endpoint: None,
            },
            security: ResolvedSecurity {
                max_concurrent_handlers: 256,
                ..Default::default()
            },
            load_shed: decdn_common::config::ResolvedLoadShed::default(),
            dht: decdn_common::config::ResolvedDht::default(),
            serve: decdn_common::config::ResolvedServe::default(),
            content: decdn_common::config::ResolvedContent::default(),
        };
        Self::new(
            decdn_common::cli::run::ObservabilityArgs {
                log_level: None,
                log_format: None,
                metrics_port: None,
                metrics_bind: None,
                admin_port: None,
                otlp_endpoint: None,
            },
            NetworkArgs::default(),
            &cfg,
            log_level_setter,
        )
    }

    /// Snapshot the post-reload values an operator wants to confirm: the
    /// most recently applied log level.
    ///
    /// `log_level` is `None` until the first successful reload — the
    /// startup `EnvFilter` may have been built from `RUST_LOG` rather
    /// than the resolved config (see [`Self::new`]'s docs), so reporting
    /// the resolved-at-startup level there would be misleading. After
    /// any successful reload the field tracks what the setter actually
    /// applied.
    ///
    /// A poisoned `current_log_level` mutex collapses to `None` rather
    /// than propagating: the caller is `admin_v1_reload`, which has
    /// already received an `Ok(())` from `reload()`; the snapshot is
    /// best-effort metadata.
    pub fn current(&self) -> ReloadSnapshot {
        let log_level = self.log_level.current.lock().ok().and_then(|guard| *guard);
        ReloadSnapshot { log_level }
    }

    /// Re-read the config file at `path` and apply changes to reloadable
    /// fields. Triggered by SIGHUP (see `runtime::run`'s select loop). On
    /// parse error the previous values are retained and the error is
    /// logged; the caller (the SIGHUP arm of the select) discards the
    /// returned error so a malformed reload never propagates and stops
    /// the node.
    ///
    /// The whole reload runs under one async lock, so a concurrent SIGHUP and
    /// `admin_v1_reload` queue rather than interleave. It loads the file
    /// once, then runs the origin section's `prepare`, which resolves the
    /// origin list and builds each new backend (it awaits). Then three
    /// phases, each driven over the registered `sections` in registration
    /// order:
    ///
    /// 1. **Resolve.** Each section re-derives its `Resolved` value from
    ///    `file` (and any CLI overrides held on the section struct) and
    ///    stashes it in its buffer cell. Any failure aborts the reload
    ///    before any side-effect runs — the all-or-nothing contract.
    /// 2. **Fallible commit.** The log-level filter swap is the only
    ///    currently-fallible commit. **Rollback boundary:** commits
    ///    that already succeeded stay applied even if a later section's
    ///    `fallible_commit` fails. The trait makes this boundary
    ///    explicit.
    /// 3. **Infallible swap.** Atomic stores, `Arc` swaps, and
    ///    `ConnectionLimiter::reload`. Each section also emits a
    ///    `config reload section applied` tracing event keyed by
    ///    `section = name()`.
    ///
    /// A single "requires restart" info line is emitted for each
    /// non-reloadable section that carries a non-reloadable field in the
    /// new file (see `warn_restart_required_sections`) so an operator who
    /// edited one of those fields sees "you changed X but it needs a
    /// restart". It fires on presence of the field, not on a change to it
    /// (no diff against the previous file) — best-effort operator
    /// guidance, not a correctness gate.
    ///
    /// A failed reload counts into `decdn_config_reload_failures_total` once
    /// [`Self::attach_metrics`] has run.
    pub async fn reload(&self, path: &Path) -> anyhow::Result<()> {
        // Serialise concurrent reloads before *any* shared-state mutation:
        // two callers (a SIGHUP racing an `admin_v1_reload`) can run in true
        // parallel on a multi-threaded runtime. The per-section buffer cells
        // are filled by the origin `prepare` and phase 1 and drained in phase
        // 3, so the guard covers prepare through swap. Otherwise a second
        // reload could overwrite the first's prepared or resolved buffers
        // mid-flight and make it swap a mixed set.
        let _reload_guard = self.reload_lock.lock().await;
        let result = self.reload_file(path).await;
        if result.is_err()
            && let Some(metrics) = self.metrics.get()
        {
            metrics.config_reload_failure();
        }
        result
    }

    /// The body of [`Self::reload`]: load the file, prepare the origin list,
    /// then resolve, validate and commit every section.
    async fn reload_file(&self, path: &Path) -> anyhow::Result<()> {
        let file = match load_file_config(Some(path)) {
            Ok(f) => f,
            Err(err) => {
                tracing::warn!(error = %err, path = %path.display(), "config reload aborted (file load failed); previous values retained for every section");
                return Err(err);
            }
        };
        self.origins.prepare(&file).await;
        self.reload_sections(&file)
    }

    /// Resolve, validate and commit every section from the loaded `file`.
    /// Synchronous: the origin `prepare` has already done the awaiting.
    #[allow(clippy::cognitive_complexity)] // A few short phase loops; reads better as one unit than split apart.
    fn reload_sections(&self, file: &FileConfig) -> anyhow::Result<()> {
        // `[network]` is restart-required and reads only the file and
        // immutable fields, so it never touches the shared bag. A table the
        // next restart rejects is a fact about the file, true whether or not
        // this reload aborts below, so it warns before any gate.
        let network = resolve_network_for_notice(&self.network_cli, &self.log_level.cli, file);
        if let Err(err) = &network {
            tracing::warn!(
                error = %err,
                "config reload: [network] is invalid; the next restart fails"
            );
        }

        // Clear every section's buffer up-front so a panic-mid-reload
        // from a previous attempt can't leave stale `Resolved` data
        // behind. Each `clear_buffer` is infallible (poison-recovering).
        for section in &self.sections {
            section.clear_buffer();
        }

        // Phase 1: resolve every section into one shared bag, then
        // collapse it once. Non-empty bag → return early, no side-effects
        // committed (the all-or-nothing contract).
        let mut bag = ConfigDiagnostics::new();
        for section in &self.sections {
            section.resolve(file, &mut bag);
        }
        // Drain before `into_result` consumes the bag. Emitting waits until
        // every gate that can abort the reload has passed (below), because an
        // aborted reload retains the previous values and its notices would
        // describe a config the node is not running.
        let notices = bag.take_notices();
        let problem_count = bag.problem_count();
        if let Err(err) = bag.into_result() {
            tracing::warn!(
                error = %err,
                problem_count,
                "config reload aborted; entire reload rolled back \
                 (all-or-nothing) — all reloadable sections retained at \
                 their previous values",
            );
            return Err(err);
        }

        // Phase 2: fallible commits. The log-level section is the only
        // one that can fail here today; future sections may add more.
        // Rollback boundary: a section that already returned `Ok`
        // stays applied even if a later section fails. Surface the
        // first error and let the caller log/return.
        for section in &self.sections {
            if let Err(err) = section.fallible_commit() {
                // Sections that already committed in this loop stay
                // applied — that's the rollback boundary. We do *not*
                // run any infallible_swap to avoid driving sections
                // partway through a phase, so a setter failure returns
                // before any atomic swap (e.g. the rate swap) runs.
                tracing::warn!(
                    error = %err,
                    section = section.name(),
                    "config reload fallible_commit failed; later sections skipped"
                );
                return Err(err);
            }
        }

        // Past every gate that can abort: phase 1 collapsed clean, phase 2
        // committed, and phase 3 below cannot fail. A notice emitted earlier
        // would describe values a `fallible_commit` error left unapplied —
        // that path returns before any `infallible_swap`, which is where the
        // notice-bearing sections put their values.
        emit_config_notices(&notices);
        // The same holds for the "requires restart" notices: one for each
        // non-reloadable section the file carries, and one for each
        // restart-required observability or network field whose resolved
        // value differs from startup. An invalid `[network]` warned before the
        // gates. `warn_restart_required_changes` reads the observability
        // buffer, so it runs before phase 3 drains it.
        warn_restart_required_sections(file);
        self.log_level.warn_restart_required_changes();
        if let Ok((reloaded, network_notices)) = &network {
            emit_config_notices(network_notices);
            self.warn_network_changes(reloaded);
        }

        // Phase 3: infallible swaps. None can fail.
        for section in &self.sections {
            section.infallible_swap();
        }

        // The single completion marker for the whole reload. The
        // per-section `config reload section applied` events carry
        // the structured fields; this one says every section landed.
        tracing::info!("config reload applied");
        Ok(())
    }

    /// Warn once for each `[network]` field whose reloaded value (CLI/env >
    /// file > default) differs from startup. `[network]` is restart-required,
    /// so this applies nothing. An unchanged table is silent. Names fields
    /// only, never values: a relay URL can carry credentials.
    fn warn_network_changes(&self, reloaded: &ResolvedNetwork) {
        for field in network_restart_required_changes(&self.startup_network, reloaded) {
            tracing::warn!(
                field,
                "config reload: ignoring change to network.{field} (requires restart)"
            );
        }
    }
}

/// Resolve the reloaded `[network]` table with the startup rules, into a bag
/// of its own, and check the port layout of the reloaded `[network]` and
/// `[observability]` tables as startup does. `[network]` is
/// restart-required, so its problems never reach the shared reload bag and
/// never abort the reload.
///
/// `Ok` carries the resolved table and the notices startup would also emit
/// for it (the `--relay-url` override of a `relay_urls` list, a well-known
/// port). `Err` carries the problems, each naming its key (e.g.
/// `network.external_addrs[0]: …`). A rejected entry is echoed as startup
/// echoes it, with relay and discovery URL userinfo redacted.
///
/// An invalid `[observability]` table skips the port-layout check: the
/// shared reload bag reports it and aborts the reload.
fn resolve_network_for_notice(
    network_cli: &NetworkArgs,
    observability_cli: &ObservabilityArgs,
    file: &FileConfig,
) -> anyhow::Result<(ResolvedNetwork, Vec<ConfigNotice>)> {
    let mut bag = ConfigDiagnostics::new();
    let network = resolve_network_into(network_cli, file.network.as_ref(), &mut bag);
    let mut observability_bag = ConfigDiagnostics::new();
    let observability = resolve_observability_into(
        observability_cli,
        file.observability.as_ref(),
        &mut observability_bag,
    );
    if observability_bag.problem_count() == 0 {
        validate_port_layout_into(&network, &observability, &mut bag);
    }
    let notices = bag.take_notices();
    bag.into_result().map(|()| (network, notices))
}

/// Names of the `[network]` fields, as the config spells them, whose reloaded
/// value differs from startup. Every `[network]` field is restart-required.
/// Exhaustively destructured so a new field must be classified here.
fn network_restart_required_changes(
    startup: &ResolvedNetwork,
    reloaded: &ResolvedNetwork,
) -> Vec<&'static str> {
    let ResolvedNetwork {
        bind_port,
        relay_urls,
        external_addrs,
        discovery,
    } = reloaded;
    [
        ("bind_port", startup.bind_port != *bind_port),
        ("relay_urls", startup.relay_urls != *relay_urls),
        ("external_addrs", startup.external_addrs != *external_addrs),
        ("discovery", startup.discovery != *discovery),
    ]
    .into_iter()
    .filter_map(|(field, changed)| changed.then_some(field))
    .collect()
}

/// Emit a single info line naming a non-reloadable field group.
fn warn_ignored(field: &'static str) {
    tracing::info!(
        field,
        "config reload: ignoring change to {field} (requires restart)"
    );
}

/// Emit a "requires restart" notice for each non-reloadable field the
/// operator can't hot-apply. Fully non-reloadable sections (including
/// `payment`) warn whenever they are *present*; `cache` warns only when it
/// sets a field *outside* its reloadable subset, so the common
/// `cache.pinned_hashes`-only reload stays quiet. `security` is fully
/// reloadable and never warns. `observability` and `network` are not handled
/// here: their resolved values are diffed against startup by
/// [`LogLevelSection::warn_restart_required_changes`] and
/// [`RuntimeReloadState::warn_network_changes`]. Best-effort operator
/// guidance, not a correctness gate — this does not diff against the previous
/// file, so a present-but-unchanged non-reloadable field still warns on every
/// reload.
fn warn_restart_required_sections(file: &decdn_common::config::FileConfig) {
    if file.identity.is_some() {
        warn_ignored("identity.* (data_dir, region)");
    }
    if file.blockchain.is_some() {
        warn_ignored("blockchain.* (rpc_url, eth_keystore, contract addresses)");
    }
    if file
        .cache
        .as_ref()
        .is_some_and(cache_has_restart_required_field)
    {
        warn_ignored("cache.* (cache_dir, sizes, origin retry, breaker and probe knobs)");
    }
    if file.payment.as_ref().is_some_and(|p| {
        p.rate_per_mb.is_some()
            || p.frame_target_bytes.is_some()
            || p.voucher_commit_interval_ms.is_some()
    }) {
        // `[payment]` is restart-required except `free_peers`. `rate_per_mb`
        // is the served price — an economic commitment on the wire — so it
        // takes effect only at startup; reprice by draining and restarting.
        // The other serve knobs are read once at handler construction.
        warn_ignored("payment.* (rate_per_mb, frame_target_bytes, voucher_commit_interval_ms)");
    }
    if file.dht.is_some() {
        // `dht.*` (rate-limit caps) is not currently hot-reloadable — the
        // limiter is constructed once at startup.
        // Reloadability would follow the dispatch-limiter pattern
        // (`security.*`) once the limiter grows an ArcSwap on its inner
        // state.
        warn_ignored("dht.* (rate-limit)");
    }
    if file.serve.is_some() {
        // `serve.rate_limit` is read once at startup; changing it requires
        // a restart (same footing as `dht.*`).
        warn_ignored("serve.* (rate_limit)");
    }
    // `security.*` is fully reloadable — see `RuntimeReloadState::reload`'s
    // commit step. Invalid values reject the entire reload via
    // `resolve_security` upstream rather than landing here.
}

/// Whether the file's `[cache]` section sets any field that a restart is
/// required to apply — i.e. anything other than the hot-reloadable
/// `pinned_hashes` (#276) and origin list (#3039). Destructured exhaustively
/// so that adding a new `CacheConfig` field is a compile error here until
/// it's classified reloadable-or-not, rather than silently escaping the
/// restart notice.
const fn cache_has_restart_required_field(c: &decdn_common::config::types::CacheConfig) -> bool {
    let decdn_common::config::types::CacheConfig {
        // The hot-reloadable cache fields.
        pinned_hashes: _,
        origin: _,
        origins: _,
        cache_dir,
        cache_size_mb,
        disk_headroom_mb,
        max_blob_size_mb,
        max_rate_per_mb,
        origin_retry,
        circuit_breaker,
        user_agent,
        gc_interval_sec,
        fs_rescan_interval_sec,
        origin_probe_ttl_sec,
        origin_probe_negative_ttl_sec,
        origin_probe_fault_ttl_sec,
        origin_probe_timeout_ms,
        origin_probe_memo_capacity,
        eviction_high_water_pct,
        eviction_target_pct,
        eviction_per_sweep_budget,
        eviction_tick_secs,
        node_to_node_pull_through_enabled,
        relay_foreign_namespaces,
        attestation_ttl_sec,
        node_pull_open_fanout,
        node_pull_timeout_sec,
        node_pull_stall_window_sec,
        node_pull_min_throughput_bps,
        eviction_policy,
        admission_policy,
        tinylfu,
        serve_economics,
    } = c;
    cache_dir.is_some()
        || cache_size_mb.is_some()
        // The disk-headroom clamp is read once into the eviction driver's params
        // at bring-up (#1930); changing it needs a restart.
        || disk_headroom_mb.is_some()
        || max_blob_size_mb.is_some()
        || max_rate_per_mb.is_some()
        || origin_retry.is_some()
        || circuit_breaker.is_some()
        || user_agent.is_some()
        || gc_interval_sec.is_some()
        // The rescan *cadence* needs a restart to rebuild the interval timer;
        // a reload still re-runs one rescan to pick up newly-added files.
        || fs_rescan_interval_sec.is_some()
        // Live-origin probe memo (#1130 pt3) is built once at bring-up, so any
        // of its knobs changing needs a restart.
        || origin_probe_ttl_sec.is_some()
        || origin_probe_negative_ttl_sec.is_some()
        || origin_probe_fault_ttl_sec.is_some()
        || origin_probe_timeout_ms.is_some()
        || origin_probe_memo_capacity.is_some()
        || eviction_high_water_pct.is_some()
        || eviction_target_pct.is_some()
        || eviction_per_sweep_budget.is_some()
        || eviction_tick_secs.is_some()
        || node_to_node_pull_through_enabled.is_some()
        || relay_foreign_namespaces.is_some()
        // The self-signing origin identity is built once at bring-up.
        || attestation_ttl_sec.is_some()
        || node_pull_open_fanout.is_some()
        || node_pull_timeout_sec.is_some()
        || node_pull_stall_window_sec.is_some()
        || node_pull_min_throughput_bps.is_some()
        // Admission/eviction policy selection and its tuning knobs (ADR 040)
        // are wired once at bring-up — the estimator and policy objects are
        // constructed in `build_infra` and injected into the engine/driver;
        // changing them requires a restart.
        || eviction_policy.is_some()
        || admission_policy.is_some()
        || tinylfu.is_some()
        // Refuse-to-serve economics (ADR 041) is wired once at bring-up
        // alongside the admission/eviction policy objects; changing it
        // requires a restart.
        || serve_economics.is_some()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
