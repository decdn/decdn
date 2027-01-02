use super::ClientFetchArgs;
use clap::Parser;
use std::time::Duration;

/// Parse `ClientFetchArgs` the way clap will at runtime, so the tests below
/// assert on the real defaults rather than a hand-built struct that could
/// drift from them.
#[derive(Debug, Parser)]
struct TestCli {
    #[command(flatten)]
    common: ClientFetchArgs,
}

fn parse(args: &[&str]) -> ClientFetchArgs {
    let mut with_bin = vec!["test"];
    with_bin.extend_from_slice(args);
    TestCli::parse_from(with_bin).common
}

/// `--keystore-password-file` reaches the field clap stores it on. Only the
/// explicit-flag direction is asserted: the arg also carries
/// `env = "DECDN_KEYSTORE_PASSWORD_FILE"`, so a developer who exports that
/// variable would see an "absent" assertion fail for the right reason.
#[test]
fn parse_keystore_password_file() {
    let parsed = parse(&["--keystore-password-file", "/abs/pw.txt"]);
    assert_eq!(
        parsed.keystore_password_file.as_deref(),
        Some(std::path::Path::new("/abs/pw.txt"))
    );
}

#[test]
fn give_up_after_is_unset_by_default_and_parses_whole_seconds() {
    let args = parse(&[]);
    assert_eq!(args.give_up_after(), None);
    let args = parse(&["--give-up-after-secs", "90"]);
    assert_eq!(args.give_up_after(), Some(Duration::from_secs(90)));
    assert!(
        TestCli::try_parse_from(["test", "--give-up-after-secs", "0"]).is_err(),
        "a zero limit would give up before the first byte"
    );
}

/// `--timeout-ms` bounds discovery and defaults to an hour, far above any
/// honest registry read.
#[test]
fn the_default_discovery_bound_is_an_hour() {
    assert_eq!(parse(&[]).discovery_cap(), Duration::from_hours(1));
}

/// `--region` is validated at parse time, not silently discarded. Before
/// this, `--region usa` parsed fine and then failed `Region::parse` deep in
/// discovery, so the user got round-robin selection with no hint that the
/// flag they passed had been thrown away.
#[test]
fn an_unrecognized_region_flag_is_rejected_not_ignored() {
    let err = TestCli::try_parse_from(["test", "--region", "usa"])
        .expect_err("`usa` is not an ISO 3166-1 alpha-2 code");
    let msg = err.to_string();
    assert!(
        msg.contains("ISO 3166-1"),
        "the error names the format: {msg}"
    );

    // Any spelling of a valid code is accepted, and normalized on the way in
    // so discovery compares canonical values.
    assert_eq!(parse(&["--region", " us "]).region.as_deref(), Some("US"));
    assert_eq!(parse(&["--region", "De"]).region.as_deref(), Some("DE"));
    assert_eq!(parse(&[]).region, None, "the flag stays optional");
}

/// Discovery must ALWAYS have a non-zero bound. `--timeout-ms` supplies it
/// (`discovery_cap`) and is a non-optional `Duration` — never absent — so the only thing
/// left for a test to pin is that it cannot be zero, which is clap's job. (The delivery
/// pull itself carries no overall wall-clock cap; a progressing pull is bounded only by
/// its stall window, #1134.)
#[test]
fn discovery_always_has_a_nonzero_bound() {
    assert!(
        !parse(&[]).discovery_cap().is_zero(),
        "an unbounded discovery could sit through the registry read's full retry schedule"
    );
    assert!(
        TestCli::try_parse_from(["test", "--timeout-ms", "0"]).is_err(),
        "a zero --timeout-ms would abort discovery on the first poll"
    );
}

/// `--timeout-ms` bounds discovery (#1349), so a small `--timeout-ms` does not sit
/// through the registry read's full retry schedule.
#[test]
fn discovery_is_bounded_by_the_timeout_flag() {
    let c = parse(&["--timeout-ms", "5000"]);
    assert_eq!(c.discovery_cap(), Duration::from_secs(5));
}

/// `--node-id` parses with no other flag: the node's answer names the
/// operator its lane pays.
#[test]
fn node_id_stands_alone() {
    let c = parse(&["--node-id", "n"]);
    assert_eq!(c.node_id.as_deref(), Some("n"));
}

/// No capability flag => the self-owned path (`None`), unchanged.
#[test]
fn capability_token_absent_is_none() {
    assert_eq!(parse(&[]).resolve_capability_token().unwrap(), None);
}

/// `--capability` returns the inline token verbatim.
#[test]
fn capability_token_inline_is_returned() {
    let token = parse(&["--capability", "dcap1:abc"])
        .resolve_capability_token()
        .unwrap();
    assert_eq!(token.as_deref(), Some("dcap1:abc"));
}

/// `--rediscover` bypasses the store fast path: absent it defaults
/// to `false` (the fast path is eligible), and the flag itself carries no
/// value — presence alone flips it to `true`.
#[test]
fn rediscover_defaults_false_and_flag_sets_true() {
    assert!(!parse(&[]).rediscover, "defaults to false");
    assert!(parse(&["--rediscover"]).rediscover, "flag sets it true");
}

/// `--capability-file` returns the file's trimmed contents; the two forms are
/// mutually exclusive at the clap layer.
#[test]
fn capability_token_from_file_is_trimmed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cap.txt");
    std::fs::write(&path, "  dcap1:fromfile\n").unwrap();
    let token = parse(&["--capability-file", path.to_str().unwrap()])
        .resolve_capability_token()
        .unwrap();
    assert_eq!(token.as_deref(), Some("dcap1:fromfile"));

    assert!(
        TestCli::try_parse_from(["test", "--capability", "dcap1:a", "--capability-file", "x",])
            .is_err(),
        "--capability and --capability-file are mutually exclusive"
    );
}

/// The governance chain and the payment pool have their own flags.
#[test]
fn governance_and_pool_flags_parse_apart() {
    let parsed = parse(&[
        "--governance-rpc-url",
        "http://gov",
        "--governance-chain-id",
        "11155111",
        "--pool",
        "eip155:421614:0x00000000000000000000000000000000000000aa",
        "--pool-rpc-url",
        "http://pay",
    ]);
    assert_eq!(
        parsed.governance.governance_rpc_url.as_deref(),
        Some("http://gov")
    );
    assert_eq!(parsed.governance.governance_chain_id, Some(11_155_111));
    assert_eq!(
        parsed.payment.pool.as_deref(),
        Some("eip155:421614:0x00000000000000000000000000000000000000aa")
    );
    assert_eq!(parsed.payment.pool_rpc_url.as_deref(), Some("http://pay"));
}

/// `--pool-rpc-url` names the RPC of `--pool`'s chain, so it needs `--pool`.
#[test]
fn pool_rpc_url_requires_pool() {
    assert!(TestCli::try_parse_from(["test", "--pool-rpc-url", "http://pay"]).is_err());
}

/// A fetch has a price limit unless its user sets another: 20 by default. Zero
/// does not turn it off, and the error names the value that does.
#[test]
fn a_price_limit_is_set_by_default_and_has_no_off_value() {
    assert_eq!(parse(&[]).max_rate_per_mb, 20);
    for set in ["1", "21", "1000"] {
        let parsed = parse(&["--max-rate-per-mb", set]).max_rate_per_mb;
        assert_eq!(parsed.to_string(), set);
    }
    for refused in ["0", "1001", "-1", "ten"] {
        let flag = format!("--max-rate-per-mb={refused}");
        let err = TestCli::try_parse_from(["test", &flag]).err();
        assert!(err.is_some(), "{refused}");
    }
    let err = TestCli::try_parse_from(["test", "--max-rate-per-mb", "0"]).err();
    let said = err.map_or_default(|e| e.to_string());
    assert!(
        said.contains("0 is not a price limit: use 1 to 1000"),
        "{said}"
    );
    assert!(said.contains("1000 accepts any price"), "{said}");
}

/// No speed target is set by default, and 0 is not one.
#[test]
fn a_speed_target_is_optional_and_at_least_1() {
    assert_eq!(parse(&[]).min_throughput_bps, None);
    let set = parse(&["--min-throughput-bps", "1"]).min_throughput_bps;
    assert_eq!(set, std::num::NonZeroU64::new(1));
    for refused in ["0", "-1", "1.5", "fast"] {
        let flag = format!("--min-throughput-bps={refused}");
        assert!(
            TestCli::try_parse_from(["test", &flag]).is_err(),
            "{refused}"
        );
    }
}
