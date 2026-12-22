//! The `Cache-Control` of a route object, the publisher's cache setting for
//! the file at the route's path (`adr/appendix-gateway.md` § Routes root).
//! `decdn origin routes` writes it and a public gateway returns it, so both
//! hold it to the same rule ([`accept`]).

use reqwest::header::HeaderValue;

/// The longest value a route carries. A gateway holds one for each route, and
/// a routes root is remote input.
pub(crate) const MAX_BYTES: usize = 256;

/// `raw` as the value a route carries, with the whitespace around it dropped:
/// visible ASCII, spaces and tabs, at most [`MAX_BYTES`]. `None` for an empty
/// value and for one that breaks the rule. The value owns a copy, so it keeps
/// no response buffer alive.
pub(crate) fn accept(raw: &[u8]) -> Option<HeaderValue> {
    let raw = raw.trim_ascii();
    if raw.is_empty() || raw.len() > MAX_BYTES {
        return None;
    }
    HeaderValue::from_bytes(raw)
        .ok()
        .filter(|value| value.to_str().is_ok())
}

/// The seconds a shared cache may serve an answer with `value` before it asks
/// again: 0 with a `no-cache` or `no-store`, else its `s-maxage`, else its
/// `max-age`. An age whose argument is not a number counts as absent, and a
/// number past `u64` as the largest one.
pub(crate) fn shared_max_age(value: &HeaderValue) -> Option<u64> {
    let value = value.to_str().ok()?;
    let asks_each_time = value.split(',').any(|directive| {
        let name = directive.split('=').next().unwrap_or_default().trim();
        name.eq_ignore_ascii_case("no-cache") || name.eq_ignore_ascii_case("no-store")
    });
    if asks_each_time {
        return Some(0);
    }
    let seconds = |wanted: &str| {
        value.split(',').find_map(|directive| {
            let (name, argument) = directive.split_once('=')?;
            if !name.trim().eq_ignore_ascii_case(wanted) {
                return None;
            }
            let digits = argument.trim().trim_matches('"');
            let number = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
            number.then(|| digits.parse().unwrap_or(u64::MAX))
        })
    };
    seconds("s-maxage").or_else(|| seconds("max-age"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
