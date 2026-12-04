//! Operator-local region deny list (`security.deny_regions`).
//!
//! A node sees a client's IP on every direct QUIC connection. An operator who
//! must not serve some regions lists them and points `security.geoip_database`
//! at a MaxMind-format database that the operator supplies. An entry is an ISO
//! 3166-1 alpha-2 country code (`KP`) or an ISO 3166-2 subdivision code
//! (`UA-43`). [`GeoFilter`] maps a client IP to its country and subdivisions
//! with that database, and the client handler refuses a denied client with
//! `Declined` (ADR 005 § Open-time refusal classes). A subdivision entry
//! matches only with a database that carries subdivisions, such as a City
//! database. A country database lists none, so those entries never match.
//!
//! The filter fails open in three cases, and each one is a statement that the
//! node has no knowledge of the client's region:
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

/// A region deny list bound to the database that resolves addresses.
pub struct GeoFilter {
    reader: Reader<Vec<u8>>,
    /// Upper-case country codes (`KP`) and subdivision codes (`UA-43`), as
    /// `decdn_common` resolves them.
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
    /// Open the database at `database` and deny the regions in `denied`.
    ///
    /// A subdivision entry in `denied` needs a database that carries ISO 3166-2
    /// codes. DB-IP Lite City, for one, lists subdivisions by name only, so
    /// such an entry would never match and the operator would not know.
    /// `open` refuses that database instead.
    ///
    /// # Errors
    ///
    /// The file is unreadable or is not a `MaxMind` DB file, or `denied` holds a
    /// subdivision entry and the database carries no subdivision codes.
    pub fn open(database: &Path, denied: &[String]) -> anyhow::Result<Self> {
        let reader = Reader::open_readfile(database)
            .with_context(|| format!("security.geoip_database {}", database.display()))?;
        if denied.iter().any(|entry| entry.contains('-')) && !carries_subdivision_codes(&reader) {
            anyhow::bail!(
                "security.geoip_database {} carries no ISO 3166-2 subdivision codes, so a \
                 security.deny_regions entry such as \"UA-43\" could never match; use a \
                 database with subdivision codes (for example GeoLite2-City)",
                database.display()
            );
        }
        Ok(Self {
            reader,
            denied: denied.to_vec(),
        })
    }

    /// The filter `security` asks for: `None` when it denies no region, or
    /// names no database (the config resolver already reports that).
    ///
    /// # Errors
    ///
    /// The database file is unreadable or is not a `MaxMind` DB file.
    pub fn from_security(security: &ResolvedSecurity) -> anyhow::Result<Option<Arc<Self>>> {
        match (&security.geoip_database, security.deny_regions.is_empty()) {
            (Some(database), false) => {
                Self::open(database, &security.deny_regions).map(|f| Some(Arc::new(f)))
            }
            _ => Ok(None),
        }
    }

    /// The deny list this filter holds.
    #[must_use]
    pub fn denied_regions(&self) -> &[String] {
        &self.denied
    }

    /// Whether `ip` maps to a denied country or subdivision. An address the
    /// database does not list, or cannot decode, is not denied.
    #[must_use]
    pub fn denies(&self, ip: IpAddr) -> bool {
        let entry = match self
            .reader
            .lookup(ip)
            .and_then(|found| found.decode::<geoip2::City<'_>>())
        {
            Ok(Some(entry)) => entry,
            Ok(None) => return false,
            Err(error) => {
                tracing::debug!(%error, "geoip lookup failed; serving the client");
                return false;
            }
        };
        let Some(country) = entry.country.iso_code else {
            return false;
        };
        self.denied
            .iter()
            .any(|denied| match denied.split_once('-') {
                None => denied.eq_ignore_ascii_case(country),
                Some((denied_country, denied_subdivision)) => {
                    denied_country.eq_ignore_ascii_case(country)
                        && entry.subdivisions.iter().any(|subdivision| {
                            subdivision
                                .iso_code
                                .is_some_and(|code| denied_subdivision.eq_ignore_ascii_case(code))
                        })
                }
            })
    }
}

/// Whether any sampled address in `reader` has a subdivision with an ISO code.
/// The sample probes one address in each IPv4 /16, which reaches a populated
/// block of any database that carries subdivisions.
fn carries_subdivision_codes(reader: &Reader<Vec<u8>>) -> bool {
    (0..=u16::MAX).any(|block| {
        let ip = IpAddr::from(std::net::Ipv4Addr::from((u32::from(block) << 16) | 1));
        reader
            .lookup(ip)
            .ok()
            .and_then(|found| found.decode::<geoip2::City<'_>>().ok().flatten())
            .is_some_and(|entry| {
                entry
                    .subdivisions
                    .iter()
                    .any(|subdivision| subdivision.iso_code.is_some())
            })
    })
}

/// A hand-encoded database for tests, here and in the integration suite.
#[cfg(any(test, feature = "test-support"))]
pub mod fixture;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
