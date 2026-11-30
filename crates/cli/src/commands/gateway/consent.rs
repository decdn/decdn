//! The interstitial a site shows when a page on another site sends the user
//! to it (#2772). A site's pages spend the gateway's capabilities on what
//! they load, so on a loopback gateway a browser's top-level navigation to a
//! site from another site (`Sec-Fetch-Site: cross-site` or `same-site`) gets
//! a page that names the site, and the site serves nothing for that
//! navigation. A typed URL or a bookmark (`none`) and the site's own
//! navigation (`same-origin`) pass straight through, as does a client
//! outside a browser, which sends no `Sec-Fetch-Site`.
//!
//! The interstitial is stateless and lives on the site's own origin. Its
//! Continue is a link to its own URL (`href=""`), so following it is a
//! same-origin navigation, which the site serves. No other page can make a
//! navigation same-origin to the site, and the interstitial may not be
//! framed, so no other page overlays it. Each navigation from another site
//! asks again.

use hyper::{HeaderMap, StatusCode, header};

use super::site::Site;
use crate::commands::local_http::{Body, full};

/// The policy on the interstitial: no script, no subresource, and no page
/// may frame it.
pub(super) const POLICY: &str =
    "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'";

/// The interstitial for `site` at `host`: what the site is, what continuing
/// lets it do, and the Continue link.
pub(super) fn page(site: &Site, host: &str) -> hyper::Response<Body> {
    let hash = alloy::hex::encode(site.hash);
    let namespace = site
        .namespace
        .map(|ns| format!("<dt>Namespace</dt><dd><code>{ns}</code></dd>"))
        .unwrap_or_default();
    let page = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" \
         content=\"width=device-width\"><title>Open this decdn site?</title><style>\
         body{{font-family:system-ui,sans-serif;max-width:48rem;margin:3rem auto;\
         padding:0 1rem}}code{{word-break:break-all}}dd{{margin:0 0 .5rem}}\
         a.go{{font-size:1rem}}</style></head><body>\
         <h1>Open this decdn site?</h1>\
         <p>A page on another site sent you to a decdn site.</p>\
         <dl><dt>Site</dt><dd><code>{host}</code></dd>\
         <dt>Bundle</dt><dd><code>{hash}</code></dd>{namespace}</dl>\
         <p>Its pages pay for the content they load with the capabilities your \
         decdn gateway holds. Continue only if you trust this site.</p>\
         <p><a class=\"go\" href=\"\">Continue</a></p></body></html>"
    );
    let mut response = hyper::Response::new(full(page));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_TYPE, "text/html; charset=utf-8"),
        (header::CONTENT_SECURITY_POLICY, POLICY),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::CACHE_CONTROL, "no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
    ] {
        headers.insert(name, header::HeaderValue::from_static(value));
    }
    response
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Whether `headers` are a browser's top-level navigation from a page on
/// another site, which a site answers with the interstitial.
pub(super) fn asks(headers: &HeaderMap) -> bool {
    header(headers, "sec-fetch-mode") == Some("navigate")
        && header(headers, "sec-fetch-dest") == Some("document")
        && matches!(
            header(headers, "sec-fetch-site"),
            Some("cross-site" | "same-site")
        )
}
