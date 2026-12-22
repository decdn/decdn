//! Site origins (#2457): a bundle served as a website on its own browser
//! origin, `http://[<ns>-]<hash32>.localhost:<port>/` on a loopback gateway
//! and `<scheme>://[<ns>-]<hash32>.<domain>/` on a public one
//! ([`SiteDomain`]).
//!
//! `<hash32>` is the manifest hash in RFC 4648 base32, lowercase and
//! unpadded: 52 characters, inside the 63-character DNS label limit that the
//! 64-character hex form exceeds. `<ns>` is the namespace routing hint in
//! decimal, at most [`MAX_HINT`]. Browsers resolve every `localhost` name to
//! loopback, and a public domain's wildcard record resolves every label, so
//! each bundle is its own origin, with its own storage and scripts. The hint
//! and the hash share one label, so every site is one label under the
//! domain, and one wildcard certificate, `*.<domain>`, covers them all. The
//! only domain above a site is the suffix, so where the suffix is a public
//! suffix, as `localhost` is, no page can claim a scope over other sites:
//! cookies and other site-scoped state stay separate per site, and
//! `<hash32>` and `<ns>-<hash32>` are two sites. A public domain's operator
//! registers it on the Public Suffix List, as `github.io` is. On a public
//! domain a namespace alone, `<ns>.<domain>`, names the bundle the
//! namespace's pointer gives.
//!
//! The browser's `Sec-Fetch-*` headers and `Origin`, which page scripts
//! cannot set, decide what a request to a loopback gateway may spend
//! ([`browser_gate`], [`may_spend`], and the interstitial a site shows when
//! another site links to it, `consent`).

use std::net::SocketAddr;

use data_encoding::BASE32_NOPAD;
use decdn_client::bundle::{BundleManifest, ManifestEntry};
use hyper::{HeaderMap, Method, StatusCode};
use url::Url;

/// A `<hash32>` label's length.
const LABEL_LEN: usize = 52;

/// The largest namespace hint a site label carries: 10 digits, a `-` and
/// the [`LABEL_LEN`]-character hash fill the 63-character DNS label limit.
pub(super) const MAX_HINT: u64 = 9_999_999_999;

/// Where site origins live: under `localhost` on the gateway's loopback port,
/// or under a public origin's host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SiteDomain {
    /// `http://[<ns>-]<hash32>.localhost:<port>`, the loopback gateway at
    /// `listen`.
    Loopback {
        /// The gateway's own address, and the port of every site.
        listen: SocketAddr,
    },
    /// `<scheme>://[<ns>-]<hash32>.<host>[:<port>]` and
    /// `<scheme>://<ns>.<host>[:<port>]` under the public `origin`.
    Public {
        /// The gateway's public origin, `https://decdn.link`.
        origin: Url,
    },
}

/// What a `Host` names under a [`SiteDomain`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Route {
    /// The public gateway's own origin.
    Bare,
    /// A bundle on its own origin.
    Site(Site),
    /// A namespace on its own origin, serving the bundle its pointer names.
    Namespace(u64),
}

impl SiteDomain {
    /// What every host under the domain ends with: `localhost:<port>`, or
    /// the public origin's `host[:port]`.
    fn suffix(&self) -> String {
        match self {
            Self::Loopback { listen } => format!("localhost:{}", listen.port()),
            Self::Public { origin } => match (origin.host_str(), origin.port()) {
                (Some(host), Some(port)) => format!("{host}:{port}"),
                (Some(host), None) => host.to_owned(),
                (None, _) => String::new(),
            },
        }
    }

    /// `site`'s host, `[<ns>-]<hash32>.<suffix>`. A hint above [`MAX_HINT`]
    /// makes a label longer than DNS allows, which [`Self::route`] refuses.
    pub(super) fn site_host(&self, site: &Site) -> String {
        let label = BASE32_NOPAD.encode(&site.hash).to_ascii_lowercase();
        let suffix = self.suffix();
        match site.namespace {
            Some(ns) => format!("{ns}-{label}.{suffix}"),
            None => format!("{label}.{suffix}"),
        }
    }

    /// Namespace `namespace`'s own host, `<ns>.<suffix>`: on a public domain
    /// the host its pointer serves at.
    pub(super) fn namespace_host(&self, namespace: u64) -> String {
        format!("{namespace}.{}", self.suffix())
    }

    /// The origin of `host`, a host under this domain: the scheme and, on
    /// loopback, the port.
    pub(super) fn origin(&self, host: &str) -> String {
        match self {
            Self::Loopback { listen } => {
                if host.contains(':') {
                    format!("http://{host}")
                } else {
                    format!("http://{host}:{}", listen.port())
                }
            }
            Self::Public { origin } => format!("{}://{host}", origin.scheme()),
        }
    }

    /// What `host` names under this domain, or `None` for a host the domain
    /// does not answer. On loopback the gateway's own names are the caller's
    /// to allow, and a namespace alone names nothing.
    pub(super) fn route(&self, host: &str) -> Option<Route> {
        let suffix = self.suffix();
        if suffix.is_empty() {
            return None;
        }
        let public = matches!(self, Self::Public { .. });
        if public && host == suffix {
            return Some(Route::Bare);
        }
        let labels = host.strip_suffix(suffix.as_str())?.strip_suffix('.')?;
        if let Some(hash) = decode_label(labels) {
            return Some(Route::Site(Site {
                hash,
                namespace: None,
            }));
        }
        if let Some((ns, label)) = labels.split_once('-') {
            return Some(Route::Site(Site {
                hash: decode_label(label)?,
                namespace: Some(parse_namespace(ns).filter(|&ns| ns <= MAX_HINT)?),
            }));
        }
        public
            .then(|| parse_namespace(labels))
            .flatten()
            .map(Route::Namespace)
    }
}

/// A bundle served as a website, by its manifest hash and namespace hint.
/// Its host is [`SiteDomain::site_host`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Site {
    pub(super) hash: [u8; 32],
    pub(super) namespace: Option<u64>,
}

/// The hash a canonical `<hash32>` label encodes.
fn decode_label(label: &str) -> Option<[u8; 32]> {
    if label.len() != LABEL_LEN
        || !label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b))
    {
        return None;
    }
    // The decoder refuses nonzero trailing bits, so each hash has one label.
    BASE32_NOPAD
        .decode(label.to_ascii_uppercase().as_bytes())
        .ok()?
        .try_into()
        .ok()
}

/// A canonical decimal namespace id: no leading zero, never `0`.
pub(super) fn parse_namespace(s: &str) -> Option<u64> {
    if s.starts_with('0') || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Whether a request may use a loopback gateway, from its method and its
/// browser headers. A top-level `GET` navigation passes from anywhere
/// (`Sec-Fetch-Mode: navigate`, `Sec-Fetch-Dest: document`), so a link on
/// any page opens content on the gateway. Every other request passes only
/// when it comes from no page on another site (`Sec-Fetch-Site:
/// cross-site`), from no page whose `Origin` is not one of the gateway's own
/// (`own` says which are), and from no browser that sends no
/// `Sec-Fetch-Site` (one with an `Origin`, or a `User-Agent` that starts
/// `Mozilla/`). A client outside a browser sends none of these and passes.
/// So another page can make the gateway pay only for content the user's
/// browser opens as a whole page, and reads no response, and the gateway
/// needs no token.
pub(super) fn browser_gate(
    method: &Method,
    headers: &HeaderMap,
    own: impl Fn(&str) -> bool,
) -> Result<(), (StatusCode, &'static str)> {
    let top_level = header(headers, "sec-fetch-mode") == Some("navigate")
        && header(headers, "sec-fetch-dest") == Some("document");
    if top_level && method == Method::GET {
        return Ok(());
    }
    let fetch_site = header(headers, "sec-fetch-site");
    if fetch_site == Some("cross-site") {
        return Err((
            StatusCode::FORBIDDEN,
            "a page on another site may not use the gateway\n",
        ));
    }
    let origin = header(headers, "origin");
    if let Some(origin) = origin
        && !origin.strip_prefix("http://").is_some_and(&own)
    {
        return Err((
            StatusCode::FORBIDDEN,
            "a page on another origin may not use the gateway\n",
        ));
    }
    let browser = origin.is_some()
        || header(headers, "user-agent").is_some_and(|ua| ua.starts_with("Mozilla/"));
    if fetch_site.is_none() && browser {
        return Err((
            StatusCode::FORBIDDEN,
            "a browser that sends no Sec-Fetch-Site may not use the gateway\n",
        ));
    }
    Ok(())
}

/// Whether a request that passed [`browser_gate`] may spend on a site
/// origin: in a browser, the site's own requests (`same-origin`), the user's
/// own (`none`: a typed URL, a bookmark), and a top-level navigation from
/// anywhere, so a link opens a site at any path (a link from another site
/// first gets the interstitial, `consent`). Every other request from a page
/// is refused, so no other page can make the gateway pay. A client outside a
/// browser sends no `Sec-Fetch-Site` and may.
pub(super) fn may_spend(headers: &HeaderMap) -> Result<(), (StatusCode, &'static str)> {
    let Some(fetch_site) = header(headers, "sec-fetch-site") else {
        return Ok(());
    };
    let top_level = is_navigation(headers) && header(headers, "sec-fetch-dest") == Some("document");
    if matches!(fetch_site, "same-origin" | "none") || top_level {
        Ok(())
    } else {
        Err((
            StatusCode::FORBIDDEN,
            "a site answers only its own pages and top-level navigation\n",
        ))
    }
}

/// Whether the request navigates a browsing context: a link, a form, an
/// iframe. A request with no `Sec-Fetch-Mode` comes from outside a browser,
/// or from one that sends none, and is taken as a navigation: another
/// bundle's pages then run on their own origin, never on this one.
pub(super) fn is_navigation(headers: &HeaderMap) -> bool {
    header(headers, "sec-fetch-mode").is_none_or(|mode| mode == "navigate")
}

/// The `Content-Type` for an entry on a site origin: the type its name
/// gives, text in UTF-8, and bytes for a name with no known extension.
pub(super) fn content_type(name: &str) -> String {
    let guess = mime_guess::from_path(name).first_or_octet_stream();
    if guess.type_() == mime_guess::mime::TEXT {
        format!("{}; charset=utf-8", guess.essence_str())
    } else {
        guess.essence_str().to_owned()
    }
}

/// The root entry a site serves, with status 404, for a path that names
/// nothing.
const NOT_FOUND_PAGE: &str = "404.html";

/// What a site answers for an entry path.
#[derive(Debug, Clone, Copy)]
pub(super) enum Lookup<'m> {
    /// The entry to serve at the requested URL: the entry at the path, or
    /// the page `<path>.html`.
    Entry(&'m ManifestEntry),
    /// The path names a directory with an `index.html`: a redirect to
    /// `<path>/`.
    Directory,
    /// The path names nothing: status 404, with the bundle's root `404.html`
    /// as the body when it has one.
    NotFound(Option<&'m ManifestEntry>),
}

/// What a site answers for `path`, an entry path with no leading `/`, where a
/// directory path (`<dir>/`) already names its `index.html`. The order is
/// fixed, so every gateway gives one answer for one bundle
/// (`adr/appendix-gateway.md` § Site paths): the entry at `path`; the
/// directory `path`, when `<path>/index.html` is an entry; the entry
/// `<path>.html`, when the last segment of `path` has no `.`; else nothing,
/// with the root `404.html`. `GET` and `HEAD` both resolve here.
pub(super) fn lookup<'m>(manifest: &'m BundleManifest, path: &str) -> Lookup<'m> {
    let entry = |wanted: &str| manifest.entries.iter().find(|e| e.path == wanted);
    if let Some(found) = entry(path) {
        return Lookup::Entry(found);
    }
    if entry(&format!("{path}/index.html")).is_some() {
        return Lookup::Directory;
    }
    let last = path.rsplit('/').next().unwrap_or(path);
    if !last.is_empty()
        && !last.contains('.')
        && let Some(page) = entry(&format!("{path}.html"))
    {
        return Lookup::Entry(page);
    }
    Lookup::NotFound(entry(NOT_FOUND_PAGE))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
