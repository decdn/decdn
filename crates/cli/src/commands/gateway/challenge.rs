//! The proof of work a public gateway asks of a client before a large cache
//! miss.
//!
//! A cache miss is the one request that costs the gateway: a pull slot, a
//! network search and a capability's money. A miss of an object above the
//! paying capability's threshold (`challenge_above_mb`, else
//! `--challenge-above-mb`) needs a clearance: a cookie the gateway signed for
//! that host. A browser
//! earns one by solving an [ALTCHA](https://altcha.org) challenge
//! (PBKDF2/SHA-256) on an interstitial page. Any other client gets a 403 that
//! names the `decdn:` URI, so a paying client continues on its own. A request
//! the cache answers needs no clearance.
//!
//! The gateway keeps both keys in memory and makes new ones at each start,
//! as it does its delegate keys: a restart clears every visitor. It checks a
//! clearance with no store. It remembers each solved challenge until the
//! challenge expires, so one solution earns one clearance.

use std::collections::HashMap;
use std::sync::Mutex;

use altcha::{CreateChallengeOptions, Payload, VerifySolutionOptions};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use decdn_client::uri::DecdnUri;
use http_body_util::{BodyExt as _, Full};
use hyper::{HeaderMap, Response, StatusCode, header};

use super::{Body, html, json, text};

/// The path prefix of the challenge routes. They answer on every host of a
/// public gateway, so a site's page solves on its own origin.
pub(super) const PATH: &str = "/_challenge";

/// The prefix of the challenge's static files.
pub(super) const ASSETS: &str = "/_challenge/";

/// The path the interstitial loads the widget from.
pub(super) const WIDGET_PATH: &str = "/_challenge/altcha.js";

/// The ALTCHA widget, `altcha` 3.9.0 from npm (see `challenge/vendor/`).
const WIDGET: &[u8] = include_bytes!("challenge/vendor/altcha.min.js");

/// The seconds a challenge stays solvable.
const CHALLENGE_SECS: u64 = 10 * 60;

/// The seconds a clearance lasts.
const CLEARANCE_SECS: u64 = 24 * 60 * 60;

/// The solved challenges the gateway remembers at once. Past it, and after
/// the expired ones are dropped, a solution waits for room.
const MAX_SOLVED: usize = 65_536;

/// The clearance cookie's name.
const COOKIE: &str = "decdn_clearance";

/// The ALTCHA algorithm of every challenge.
const ALGORITHM: &str = "PBKDF2/SHA-256";

/// Who sent a request, as far as a cache miss goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Visitor {
    /// A client the gateway lets start a pull: any client of a loopback
    /// gateway or of a public one with no challenge, and a client with a
    /// valid clearance.
    Cleared,
    /// A browser's navigation with no clearance: it gets the interstitial.
    Browser,
    /// Any other request with no clearance: a subresource, `curl`, a read
    /// from another origin. It gets a 403.
    Other,
}

/// Why a solution earned no clearance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// The body is not an ALTCHA payload.
    Malformed,
    /// The challenge expired, is not the gateway's, or the solution is wrong.
    Invalid,
    /// The challenge was solved before.
    Replayed,
    /// The gateway remembers as many solved challenges as it holds.
    Busy,
}

/// The challenge state of a public gateway.
pub(super) struct Gate {
    /// The HMAC secret that signs each challenge.
    secret: String,
    /// The key that signs each clearance.
    clearance_key: [u8; 32],
    /// The PBKDF2 iterations of one attempt.
    cost: u32,
    /// The leading hex zeros a solution's derived key needs.
    difficulty: u8,
    /// Whether the clearance cookie is `Secure`: the public origin is HTTPS.
    secure: bool,
    /// Each solved challenge, by its signature, with when it expires.
    solved: Mutex<HashMap<String, u64>>,
}

impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gate")
            .field("cost", &self.cost)
            .field("difficulty", &self.difficulty)
            .field("secure", &self.secure)
            .finish_non_exhaustive()
    }
}

impl Gate {
    /// A gate with fresh keys, whose challenges take `cost` PBKDF2
    /// iterations per attempt and `difficulty` leading hex zeros, and whose
    /// cookie is `Secure` when `secure`.
    pub(super) fn new(cost: u32, difficulty: u8, secure: bool) -> Self {
        Self {
            secret: alloy::hex::encode(rand::random::<[u8; 32]>()),
            clearance_key: rand::random(),
            cost,
            difficulty,
            secure,
            solved: Mutex::new(HashMap::new()),
        }
    }

    /// A new challenge, signed and solvable for [`CHALLENGE_SECS`] from
    /// `now`.
    ///
    /// # Errors
    ///
    /// The challenge cannot be made (a parameter ALTCHA refuses).
    pub(super) fn issue(&self, now: u64) -> altcha::Result<altcha::Challenge> {
        altcha::create_challenge(CreateChallengeOptions {
            algorithm: ALGORITHM.to_owned(),
            cost: self.cost,
            key_prefix: "0".repeat(usize::from(self.difficulty)),
            expires_at: i64::try_from(now.saturating_add(CHALLENGE_SECS)).ok(),
            hmac_signature_secret: Some(self.secret.clone()),
            ..CreateChallengeOptions::default()
        })
    }

    /// Check the solved payload `body` (base64 JSON, as the widget sends it)
    /// at `now`, and return the clearance cookie for `host`.
    ///
    /// # Errors
    ///
    /// The [`Refusal`] when the payload earns no clearance.
    pub(super) fn redeem(&self, host: &str, body: &[u8], now: u64) -> Result<String, Refusal> {
        let raw = STANDARD
            .decode(body.trim_ascii())
            .map_err(|_| Refusal::Malformed)?;
        let payload: Payload = serde_json::from_slice(&raw).map_err(|_| Refusal::Malformed)?;
        let signature = payload
            .challenge
            .signature
            .clone()
            .ok_or(Refusal::Invalid)?;
        let expires = payload
            .challenge
            .parameters
            .expires_at
            .and_then(|at| u64::try_from(at).ok())
            .ok_or(Refusal::Invalid)?;
        if expires < now {
            return Err(Refusal::Invalid);
        }
        self.has_room(&signature, now)?;
        let verified = altcha::verify_solution(VerifySolutionOptions::new(
            &payload.challenge,
            &payload.solution,
            self.secret.as_str(),
        ))
        .is_ok_and(|result| result.verified);
        if !verified {
            return Err(Refusal::Invalid);
        }
        // A concurrent copy of the same solution may land between the check
        // and here: it clears the same client, so it costs nothing.
        self.solved
            .lock()
            .map_err(|_| Refusal::Busy)?
            .insert(signature, expires);
        Ok(self.cookie(host, now))
    }

    /// `Ok` when `signature` is not a solved challenge and the store has
    /// room for it, after the challenges expired at `now` are dropped.
    fn has_room(&self, signature: &str, now: u64) -> Result<(), Refusal> {
        let mut solved = self.solved.lock().map_err(|_| Refusal::Busy)?;
        if solved.contains_key(signature) {
            return Err(Refusal::Replayed);
        }
        if solved.len() >= MAX_SOLVED {
            solved.retain(|_, expires| *expires >= now);
        }
        if solved.len() >= MAX_SOLVED {
            return Err(Refusal::Busy);
        }
        Ok(())
    }

    /// The `Set-Cookie` value of a clearance for `host` from `now`.
    fn cookie(&self, host: &str, now: u64) -> String {
        let until = now.saturating_add(CLEARANCE_SECS);
        let mac = self.clearance_mac(host, until);
        let secure = if self.secure { "; Secure" } else { "" };
        format!(
            "{COOKIE}={until}.{mac}; Max-Age={CLEARANCE_SECS}; Path=/; HttpOnly; SameSite=Lax{secure}"
        )
    }

    /// The signature of a clearance for `host` that lasts until `until`.
    fn clearance_mac(&self, host: &str, until: u64) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.clearance_key);
        hasher.update(b"decdn-clearance\0");
        hasher.update(host.as_bytes());
        hasher.update(b"\0");
        hasher.update(&until.to_be_bytes());
        hasher.finalize()
    }

    /// Whether `headers` carry a clearance for `host` that holds at `now`.
    pub(super) fn cleared(&self, host: &str, headers: &HeaderMap, now: u64) -> bool {
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().strip_prefix(COOKIE)?.strip_prefix('='))
            .any(|token| self.holds(host, token, now))
    }

    /// Whether clearance `token` (`<until>.<mac>`) holds for `host` at `now`.
    fn holds(&self, host: &str, token: &str, now: u64) -> bool {
        let Some((until, mac)) = token.split_once('.') else {
            return false;
        };
        let Ok(until) = until.parse::<u64>() else {
            return false;
        };
        let Ok(mac) = blake3::Hash::from_hex(mac) else {
            return false;
        };
        // `blake3::Hash` compares in constant time.
        until >= now
            && until <= now.saturating_add(CLEARANCE_SECS)
            && mac == self.clearance_mac(host, until)
    }

    /// Who sent a request with `headers` to `host` at `now`.
    pub(super) fn visitor(&self, host: &str, headers: &HeaderMap, now: u64) -> Visitor {
        if self.cleared(host, headers, now) {
            return Visitor::Cleared;
        }
        let navigation = headers
            .get("sec-fetch-mode")
            .is_some_and(|mode| mode == "navigate");
        if navigation {
            Visitor::Browser
        } else {
            Visitor::Other
        }
    }
}

/// The answer to a `visitor` with no clearance whose request for `uri` would
/// start a pull: the interstitial for a browser, a 403 for anything else.
pub(super) fn challenged(visitor: Visitor, uri: &DecdnUri) -> Response<Body> {
    let mut response = if visitor == Visitor::Browser {
        interstitial()
    } else {
        refused(uri)
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

/// The 403 for a client outside a browser, in the form of the gateway's 503
/// when nothing can pay: the `decdn:` URI in a `Link` header and in the JSON
/// body, so a paying client fetches it on its own.
fn refused(uri: &DecdnUri) -> Response<Body> {
    let mut response = json(
        StatusCode::FORBIDDEN,
        &serde_json::json!({
            "error": "a request that the gateway cache cannot answer needs a browser's \
                      proof of work, or a paying client",
            "uri": uri.to_string(),
        }),
    );
    if let Ok(link) = header::HeaderValue::from_str(&format!("<{uri}>; rel=\"alternate\"")) {
        response.headers_mut().insert(header::LINK, link);
    }
    response
}

/// The interstitial: the widget solves a challenge from [`PATH`] on its own,
/// the page posts the solution back, and it reloads once the gateway has set
/// the clearance. It loads nothing from another origin.
fn interstitial() -> Response<Body> {
    html(
        StatusCode::FORBIDDEN,
        &format!(
            "<h1>One moment</h1><p>This gateway fetches content it does not hold yet only for a \
             browser that solves a small puzzle first. Your browser is solving it now; the page \
             reloads when it is done.</p>\
             <noscript><p>The puzzle needs JavaScript.</p></noscript>\
             <script src=\"{WIDGET_PATH}\"></script>\
             <altcha-widget auto=\"onload\" challenge=\"{PATH}\" \
             configuration='{{\"humanInteractionSignature\":false,\"hideFooter\":true}}'>\
             </altcha-widget>\
             <p id=\"failed\" hidden>The gateway did not accept the solution. Reload to try \
             again.</p>\
             <script>\
             document.querySelector('altcha-widget').addEventListener('statechange', async (ev) \
             => {{ if (ev.detail.state !== 'verified') return; \
             const r = await fetch('{PATH}', {{ method: 'POST', body: ev.detail.payload }}); \
             if (r.ok) location.reload(); else document.getElementById('failed').hidden = false; \
             }});\
             </script>"
        ),
    )
}

/// `GET /_challenge/altcha.js`: the widget, which never changes in one
/// binary.
pub(super) fn widget() -> Response<Body> {
    let body = Full::new(Bytes::from_static(WIDGET))
        .map_err(|never| match never {})
        .boxed();
    let mut response = Response::new(body);
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("text/javascript; charset=utf-8"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("public, max-age=86400"),
    );
    response
}

/// The answer to a solution `refusal`.
pub(super) fn refusal(refusal: Refusal) -> Response<Body> {
    match refusal {
        Refusal::Malformed => text(
            StatusCode::BAD_REQUEST,
            "expected the base64 ALTCHA payload\n",
        ),
        Refusal::Invalid => text(
            StatusCode::FORBIDDEN,
            "the challenge expired, is not this gateway's, or the solution is wrong\n",
        ),
        Refusal::Replayed => text(StatusCode::FORBIDDEN, "the challenge was solved before\n"),
        Refusal::Busy => {
            let mut response = text(
                StatusCode::SERVICE_UNAVAILABLE,
                "the gateway holds as many solved challenges as it can: retry\n",
            );
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("60"));
            response
        }
    }
}

/// The `204` that sets a clearance `cookie`.
pub(super) fn cleared(cookie: &str) -> Response<Body> {
    let mut response = text(StatusCode::NO_CONTENT, "");
    if let Ok(cookie) = header::HeaderValue::from_str(cookie) {
        response.headers_mut().insert(header::SET_COOKIE, cookie);
    }
    response
}

#[cfg(test)]
mod tests;
