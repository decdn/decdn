use super::*;

/// Clap builds subcommands lazily along the parsed path, so a malformed arg
/// definition (duplicate long flag, duplicate arg id) panics at *runtime* on
/// the first invocation of that subcommand rather than failing the build.
/// `debug_assert` walks the whole command tree eagerly, so it catches this
/// for every subcommand — including the ones no test parses.
///
/// This matters most for the flattened [`CommonChainArgs`]: it is embedded in
/// both `ChainArgs` and `PublishChainArgs`, so a future struct that flattens
/// two of them (or re-declares a shared flag by hand) would collide.
#[test]
fn cli_command_tree_is_clap_valid() {
    use clap::CommandFactory;
    Cli::command().debug_assert();
}

/// `--max-lane-streams` takes 1 to 64: one connection per node carries
/// every stream of the command, so the bound stays below the node's
/// per-connection stream limit.
#[test]
fn max_lane_streams_is_bounded_to_1_through_64() {
    let parse = |n: &str| {
        Cli::try_parse_from([
            "decdn",
            "get",
            "decdn:af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262/",
            "-o",
            "out",
            "--max-lane-streams",
            n,
        ])
    };
    let lanes = |cli: Cli| match cli.command {
        Command::Get(args) => args.max_lane_streams,
        _ => None,
    };
    assert_eq!(parse("64").ok().and_then(lanes), Some(64));
    assert_eq!(parse("1").ok().and_then(lanes), Some(1));
    assert!(parse("65").is_err(), "65 is above the bound");
    assert!(parse("0").is_err(), "0 is below the bound");
}

/// `deposit fund --for` pays another operator's deposit, so the payer names
/// the amount: `--for` parses only beside `--amount`. A fund of the signer's
/// own deposit takes `--epochs`, `--amount` or neither.
#[test]
fn deposit_fund_for_another_operator_requires_an_amount() {
    use clap::error::ErrorKind;
    const OPERATOR: &str = "0x0101010101010101010101010101010101010101";
    let parse = |extra: &[&str]| {
        let mut argv = vec!["decdn", "node", "deposit", "fund"];
        argv.extend_from_slice(extra);
        Cli::try_parse_from(argv)
    };
    let refusal = |extra: &[&str]| parse(extra).err().map(|err| err.kind());
    for own in [&[][..], &["--epochs", "4"], &["--amount", "150.5"]] {
        assert!(parse(own).is_ok(), "{own:?} funds the signer's own deposit");
    }
    for quoted in [
        &["--for", OPERATOR, "--amount", "150.5"][..],
        &["--for", OPERATOR, "--amount", "1", "--dry-run"],
    ] {
        assert!(parse(quoted).is_ok(), "{quoted:?} names the amount");
    }
    for unsized_top_up in [&["--for", OPERATOR][..], &["--for", OPERATOR, "--dry-run"]] {
        assert_eq!(
            refusal(unsized_top_up),
            Some(ErrorKind::MissingRequiredArgument),
            "{unsized_top_up:?} names no amount"
        );
    }
    for sized_in_epochs in [
        &["--for", OPERATOR, "--epochs", "1"][..],
        &["--for", OPERATOR, "--epochs", "1", "--dry-run"],
        &["--for", OPERATOR, "--epochs", "1", "--amount", "150.5"],
    ] {
        assert_eq!(
            refusal(sized_in_epochs),
            Some(ErrorKind::ArgumentConflict),
            "{sized_in_epochs:?} sizes a top-up in epochs"
        );
    }
}

/// `--json` is a per-subcommand flag, declared on each args struct that renders
/// JSON. [`json_requested`] finds it at whatever depth the parsed command
/// nests it, so the post-run update notice can stay out of machine-read output
/// without a hand-maintained list of JSON-capable commands.
#[test]
fn json_requested_sees_the_flag_at_every_depth() {
    use clap::CommandFactory;
    for argv in [
        &["decdn", "probe", "--json", "--node-id", "x", "--hash", "h"][..],
        &["decdn", "node", "status", "--json"][..],
        &["decdn", "pool", "list", "--json"][..],
        &["decdn", "get", "decdn:abc", "--json"][..],
    ] {
        let matches = Cli::command().get_matches_from(argv);
        assert!(json_requested(&matches), "{argv:?} asked for JSON");
    }
    for argv in [
        &["decdn", "probe", "--node-id", "x", "--hash", "h"][..],
        &["decdn", "whoami"][..],
        &["decdn", "node", "status"][..],
    ] {
        let matches = Cli::command().get_matches_from(argv);
        assert!(!json_requested(&matches), "{argv:?} did not ask for JSON");
    }
}

/// `decdn pool assign`: it takes exactly one of `--signer` and `--gateway`, a
/// gateway and the size limits need something to pay for, `--watch` needs a
/// gateway, a low-water mark and a relative expiry, and the watch-only flags
/// need `--watch`.
#[test]
#[allow(clippy::unwrap_used, clippy::panic)]
fn pool_assign_gateway_flags_go_together() {
    const POOL: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const SIGNER: [&str; 2] = ["--signer", "0x000000000000000000000000000000000000dEaD"];
    const GATEWAY: [&str; 2] = ["--gateway", "https://gw1.example.com"];
    const HOST: [&str; 2] = ["--host", "www.example.com"];
    const LIFE: [&str; 2] = ["--expiry-secs", "3600"];
    const LOW: [&str; 2] = ["--low-water-micro-usdc", "2"];
    const WATCH: [&str; 1] = ["--watch"];
    let parse = |extra: &[&[&str]]| {
        let mut argv = vec![
            "decdn",
            "pool",
            "assign",
            "--pool-id",
            POOL,
            "--cap-micro-usdc",
            "5",
        ];
        argv.extend(extra.iter().copied().flatten());
        Cli::try_parse_from(argv).map(|cli| match cli.command {
            Command::Pool(PoolArgs {
                command: PoolCommand::Assign(assign),
            }) => assign,
            other => panic!("parsed as {other:?}"),
        })
    };

    parse(&[&SIGNER, &LIFE]).unwrap();
    let once = parse(&[&GATEWAY, &HOST, &LIFE]).unwrap();
    assert!(!once.watch);
    assert_eq!(once.signer, None);
    parse(&[&GATEWAY, &["--any-host"], &LIFE]).unwrap();
    parse(&[&SIGNER, &HOST, &LIFE, &["--max-blob-mb", "10"]]).unwrap();
    let watch = parse(&[&GATEWAY, &HOST, &LIFE, &WATCH, &LOW]).unwrap();
    assert!(watch.watch);
    assert_eq!(watch.interval_secs, 60);

    for (refused, why) in [
        (&[&LIFE[..]][..], "neither a signer nor a gateway"),
        (&[&SIGNER, &GATEWAY, &HOST, &LIFE], "both"),
        (&[&GATEWAY, &LIFE], "a gateway with no scope"),
        (
            &[&SIGNER, &LIFE, &["--max-blob-mb", "10"]],
            "a limit with no registration",
        ),
        (
            &[&SIGNER, &LIFE, &["--challenge-above-mb", "1"]],
            "a threshold with no registration",
        ),
        (
            &[&SIGNER, &HOST, &LIFE, &["--max-blob-mb", "0"]],
            "a 0 MiB limit",
        ),
        (
            &[&SIGNER, &HOST, &LIFE, &WATCH, &LOW],
            "watching no gateway",
        ),
        (&[&GATEWAY, &HOST, &LIFE, &WATCH], "no low-water mark"),
        (
            &[
                &GATEWAY,
                &HOST,
                &["--expiry-at", "4000000000"],
                &WATCH,
                &LOW,
            ],
            "an absolute expiry that cannot renew",
        ),
        (
            &[&GATEWAY, &HOST, &LIFE, &LOW],
            "a low-water mark unwatched",
        ),
        (
            &[&GATEWAY, &HOST, &LIFE, &["--interval-secs", "5"]],
            "an interval unwatched",
        ),
        (
            &[
                &GATEWAY,
                &HOST,
                &LIFE,
                &["--metrics-listen", "127.0.0.1:9091"],
            ],
            "metrics unwatched",
        ),
        (
            &[
                &GATEWAY,
                &HOST,
                &LIFE,
                &WATCH,
                &LOW,
                &["--interval-secs", "0"],
            ],
            "a 0 interval",
        ),
    ] {
        assert!(parse(refused).is_err(), "accepted {why}");
    }
}

/// `decdn pool top-up`: the one-shot form parses as before, `--watch` needs
/// a low-water mark, the watch-only flags need `--watch`, and neither amount
/// may be 0.
#[test]
#[allow(clippy::unwrap_used, clippy::panic)]
fn pool_top_up_watch_flags_go_together() {
    const POOL: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    let parse = |extra: &[&str]| {
        let mut argv = vec![
            "decdn",
            "pool",
            "top-up",
            "--pool-id",
            POOL,
            "--amount-micro-usdc",
            "5",
        ];
        argv.extend_from_slice(extra);
        Cli::try_parse_from(argv).map(|cli| match cli.command {
            Command::Pool(PoolArgs {
                command: PoolCommand::TopUp(top_up),
            }) => top_up,
            other => panic!("parsed as {other:?}"),
        })
    };

    let once = parse(&[]).unwrap();
    assert!(!once.watch);
    assert_eq!(once.amount_micro_usdc, 5);
    assert_eq!(once.low_water_micro_usdc, None);
    assert_eq!(once.metrics_listen, None);

    let watch = parse(&[
        "--watch",
        "--low-water-micro-usdc",
        "7",
        "--interval-secs",
        "60",
        "--metrics-listen",
        "127.0.0.1:9091",
    ])
    .unwrap();
    assert!(watch.watch);
    assert_eq!(watch.low_water_micro_usdc, Some(7));
    assert_eq!(watch.interval_secs, 60);
    assert_eq!(
        watch.metrics_listen,
        Some(std::net::SocketAddr::from(([127, 0, 0, 1], 9091)))
    );
    assert_eq!(
        parse(&["--watch", "--low-water-micro-usdc", "7"])
            .unwrap()
            .interval_secs,
        3600
    );

    assert!(
        parse(&["--watch"]).is_err(),
        "--watch needs a low-water mark"
    );
    for watch_only in [
        &["--low-water-micro-usdc", "7"][..],
        &["--interval-secs", "60"][..],
        &["--metrics-listen", "127.0.0.1:9091"][..],
    ] {
        assert!(parse(watch_only).is_err(), "{watch_only:?} needs --watch");
    }
    assert!(
        parse(&["--watch", "--low-water-micro-usdc", "0"]).is_err(),
        "a 0 low-water mark is refused"
    );
    assert!(
        parse(&[
            "--watch",
            "--low-water-micro-usdc",
            "7",
            "--interval-secs",
            "0"
        ])
        .is_err(),
        "a 0 interval is refused: the keeper's timer panics on one"
    );
    assert!(
        Cli::try_parse_from([
            "decdn",
            "pool",
            "top-up",
            "--pool-id",
            POOL,
            "--amount-micro-usdc",
            "0",
        ])
        .is_err(),
        "a 0 amount is refused"
    );
}
