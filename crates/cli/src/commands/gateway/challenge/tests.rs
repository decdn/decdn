#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use altcha::SolveChallengeOptions;
use sha2::Digest as _;

/// Far ahead of the wall clock, which ALTCHA's own expiry check reads.
const NOW: u64 = 4_000_000_000;
const HOST: &str = "abc.decdn.test";

/// A gate whose challenges solve in a few attempts.
fn easy() -> Gate {
    Gate::new(1, 1, true)
}

/// The solved payload of a challenge from `gate` at `now`, base64 JSON as the
/// widget posts it.
fn solved(gate: &Gate, now: u64) -> Vec<u8> {
    let challenge = gate.issue(now).unwrap();
    let solution = altcha::solve_challenge(SolveChallengeOptions::new(&challenge))
        .unwrap()
        .unwrap();
    let payload = serde_json::to_vec(&Payload {
        challenge,
        solution,
    })
    .unwrap();
    STANDARD.encode(payload).into_bytes()
}

/// Headers that carry `cookie`'s `name=value` part, as a browser sends it
/// back.
fn sending(cookie: &str) -> HeaderMap {
    let pair = cookie.split(';').next().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        header::HeaderValue::from_str(&format!("other=1; {pair}")).unwrap(),
    );
    headers
}

#[test]
fn a_solution_earns_a_clearance_for_its_host_alone() {
    let gate = easy();
    let cookie = gate.redeem(HOST, &solved(&gate, NOW), NOW).unwrap();
    assert!(cookie.starts_with("decdn_clearance="), "{cookie}");
    assert!(cookie.contains("HttpOnly") && cookie.contains("SameSite=Lax"));
    assert!(cookie.contains("; Secure"), "{cookie}");
    assert!(cookie.contains("Max-Age=86400"), "{cookie}");

    let headers = sending(&cookie);
    assert!(gate.cleared(HOST, &headers, NOW));
    assert!(gate.cleared(HOST, &headers, NOW + CLEARANCE_SECS));
    assert!(!gate.cleared(HOST, &headers, NOW + CLEARANCE_SECS + 1));
    assert!(!gate.cleared("other.decdn.test", &headers, NOW));
    assert_eq!(gate.visitor(HOST, &headers, NOW), Visitor::Cleared);
}

#[test]
fn a_clearance_from_another_gate_or_altered_does_not_hold() {
    let gate = easy();
    let cookie = gate.redeem(HOST, &solved(&gate, NOW), NOW).unwrap();
    assert!(!easy().cleared(HOST, &sending(&cookie), NOW));

    let pair = cookie.split(';').next().unwrap();
    let (name, token) = pair.split_once('=').unwrap();
    let (until, mac) = token.split_once('.').unwrap();
    let later = until.parse::<u64>().unwrap() + 1;
    for forged in [
        format!("{name}={later}.{mac}"),
        format!("{name}={until}.{}", "0".repeat(64)),
        format!("{name}={until}"),
        format!("{name}=x.{mac}"),
    ] {
        assert!(!gate.cleared(HOST, &sending(&forged), NOW), "{forged}");
    }
}

#[test]
fn a_cookie_is_not_secure_on_a_plain_http_origin() {
    let gate = Gate::new(1, 1, false);
    let cookie = gate.redeem(HOST, &solved(&gate, NOW), NOW).unwrap();
    assert!(!cookie.contains("Secure"), "{cookie}");
}

#[test]
fn one_solution_earns_one_clearance() {
    let gate = easy();
    let body = solved(&gate, NOW);
    assert!(gate.redeem(HOST, &body, NOW).is_ok());
    assert_eq!(gate.redeem(HOST, &body, NOW), Err(Refusal::Replayed));
}

#[test]
fn a_solution_the_gate_did_not_issue_or_too_late_is_refused() {
    let gate = easy();
    assert_eq!(
        gate.redeem(HOST, &solved(&easy(), NOW), NOW),
        Err(Refusal::Invalid)
    );
    let body = solved(&gate, NOW);
    assert_eq!(
        gate.redeem(HOST, &body, NOW + CHALLENGE_SECS + 1),
        Err(Refusal::Invalid)
    );
    assert_eq!(
        gate.redeem(HOST, b"not base64!", NOW),
        Err(Refusal::Malformed)
    );
    let not_json = STANDARD.encode(b"{}");
    assert_eq!(
        gate.redeem(HOST, not_json.as_bytes(), NOW),
        Err(Refusal::Malformed)
    );
}

#[test]
fn a_wrong_solution_is_refused_and_can_be_retried() {
    let gate = easy();
    let challenge = gate.issue(NOW).unwrap();
    let mut solution = altcha::solve_challenge(SolveChallengeOptions::new(&challenge))
        .unwrap()
        .unwrap();
    let right = solution.clone();
    solution.derived_key = "00".repeat(32);
    let wrong = STANDARD.encode(
        serde_json::to_vec(&Payload {
            challenge: challenge.clone(),
            solution,
        })
        .unwrap(),
    );
    assert_eq!(
        gate.redeem(HOST, wrong.as_bytes(), NOW),
        Err(Refusal::Invalid)
    );
    let right = STANDARD.encode(
        serde_json::to_vec(&Payload {
            challenge,
            solution: right,
        })
        .unwrap(),
    );
    assert!(gate.redeem(HOST, right.as_bytes(), NOW).is_ok());
}

#[test]
fn the_solved_store_drops_expired_challenges_before_it_refuses() {
    let gate = easy();
    {
        let mut solved = gate.solved.lock().unwrap();
        for i in 0..MAX_SOLVED {
            solved.insert(format!("old{i}"), NOW - 1);
        }
    }
    assert!(gate.redeem(HOST, &solved(&gate, NOW), NOW).is_ok());
    {
        let mut solved = gate.solved.lock().unwrap();
        for i in 0..MAX_SOLVED {
            solved.insert(format!("live{i}"), NOW + 60);
        }
    }
    assert_eq!(
        gate.redeem(HOST, &solved(&gate, NOW), NOW),
        Err(Refusal::Busy)
    );
}

#[test]
fn a_challenge_asks_for_the_configured_work() {
    let gate = Gate::new(1_000, 3, true);
    let challenge = gate.issue(NOW).unwrap();
    let parameters = &challenge.parameters;
    assert_eq!(parameters.algorithm, "PBKDF2/SHA-256");
    assert_eq!(parameters.cost, 1_000);
    assert_eq!(parameters.key_prefix, "000");
    assert_eq!(
        parameters.expires_at,
        Some(i64::try_from(NOW + CHALLENGE_SECS).unwrap())
    );
    assert!(challenge.signature.is_some());
}

#[test]
fn a_visitor_with_no_clearance_is_a_browser_only_when_it_navigates() {
    let gate = easy();
    let mut headers = HeaderMap::new();
    assert_eq!(gate.visitor(HOST, &headers, NOW), Visitor::Other);
    headers.insert(
        "sec-fetch-mode",
        header::HeaderValue::from_static("no-cors"),
    );
    assert_eq!(gate.visitor(HOST, &headers, NOW), Visitor::Other);
    headers.insert(
        "sec-fetch-mode",
        header::HeaderValue::from_static("navigate"),
    );
    assert_eq!(gate.visitor(HOST, &headers, NOW), Visitor::Browser);
}

#[test]
fn the_widget_is_the_vendored_file() {
    // The README's hash, so the two cannot drift apart.
    let hash = alloy::hex::encode(sha2::Sha256::digest(WIDGET));
    assert_eq!(
        hash,
        "7aafa044426e37fb7d57d59336e0d80d490b31eaa3c18263cf5a85cafedecd95"
    );
    assert!(include_str!("vendor/README.md").contains(&hash));
}
