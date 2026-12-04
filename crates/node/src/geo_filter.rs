//! Operator-local country deny list (`security.deny_countries`).
//!
//! A node sees a client's IP on every direct QUIC connection. An operator who
//! must not serve some countries lists their ISO 3166-1 alpha-2 codes and
//! points `security.geoip_database` at a MaxMind-format country database that
//! the operator supplies. [`GeoFilter`] maps a client IP to a country with that
//! database, and the client handler refuses a denied client with `Declined`
//! (ADR 005 § Open-time refusal classes).
//!
//! The filter fails open in three cases, and each one is a statement that the
//! node has no knowledge of the client's country:
//!
//! - the connection arrives through a relay, so it carries no client address;
//! - the database does not list the address;
//! - the database cannot decode the entry.
//!
//! The node reads the database file at startup and again on every config
//! reload ([`crate::dispatch::ConnectionLimiter::set_geo_filter`]), so an
//! operator updates the data by replacing the file and sending `SIGHUP`. A
//! reload that cannot open the file keeps the previous filter.

use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use decdn_common::config::ResolvedSecurity;
use maxminddb::{Reader, geoip2};

/// A country deny list bound to the database that resolves addresses.
pub struct GeoFilter {
    reader: Reader<Vec<u8>>,
    /// Upper-case ISO 3166-1 alpha-2 codes, as `decdn_common` resolves them.
    denied: Vec<String>,
}

impl std::fmt::Debug for GeoFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GeoFilter")
            .field("denied", &self.denied)
            .finish_non_exhaustive()
    }
}

impl GeoFilter {
    /// Open the database at `database` and deny the countries in `denied`.
    ///
    /// # Errors
    ///
    /// The file is unreadable or is not a `MaxMind` DB file.
    pub fn open(database: &Path, denied: &[String]) -> anyhow::Result<Self> {
        let reader = Reader::open_readfile(database)
            .with_context(|| format!("security.geoip_database {}", database.display()))?;
        Ok(Self {
            reader,
            denied: denied.to_vec(),
        })
    }

    /// The filter `security` asks for: `None` when it denies no country, or
    /// names no database (the config resolver already reports that).
    ///
    /// # Errors
    ///
    /// The database file is unreadable or is not a `MaxMind` DB file.
    pub fn from_security(security: &ResolvedSecurity) -> anyhow::Result<Option<Arc<Self>>> {
        match (&security.geoip_database, security.deny_countries.is_empty()) {
            (Some(database), false) => {
                Self::open(database, &security.deny_countries).map(|f| Some(Arc::new(f)))
            }
            _ => Ok(None),
        }
    }

    /// The deny list this filter holds.
    #[must_use]
    pub fn denied_countries(&self) -> &[String] {
        &self.denied
    }

    /// Whether `ip` maps to a denied country. An address the database does not
    /// list, or cannot decode, is not denied.
    #[must_use]
    pub fn denies(&self, ip: IpAddr) -> bool {
        let country = match self
            .reader
            .lookup(ip)
            .and_then(|found| found.decode::<geoip2::Country<'_>>())
        {
            Ok(Some(entry)) => entry.country.iso_code,
            Ok(None) => return false,
            Err(error) => {
                tracing::debug!(%error, "geoip lookup failed; serving the client");
                return false;
            }
        };
        country.is_some_and(|code| self.denied.iter().any(|d| d.eq_ignore_ascii_case(code)))
    }
}

/// A hand-encoded database for tests, here and in the integration suite.
#[cfg(any(test, feature = "test-support"))]
pub mod fixture;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
