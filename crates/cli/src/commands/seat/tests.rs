use super::*;

const TOKEN: u128 = 1_000_000_000_000_000_000;

fn base(token: u128) -> U256 {
    U256::from(token)
}

/// A participating operator at 100 Mbps and 1 TOKEN per Mbps: 100 TOKEN an
/// epoch, on a deposit of 2600 TOKEN (26 epochs).
fn seat() -> Seat {
    Seat {
        operator: Address::repeat_byte(0x0E),
        registered: true,
        participating: true,
        participating_since: 2_900,
        deposit: base(2_600 * TOKEN),
        rate: base(TOKEN),
        effective_mbps: U256::from(100u64),
        declared_mbps: U256::from(80u64),
        floor_mbps: U256::from(100u64),
    }
}

#[test]
fn participation_follows_the_registry_reads() {
    assert_eq!(seat().participation(), Participation::Participating);
    let joining = Seat {
        participating: false,
        ..seat()
    };
    assert_eq!(joining.participation(), Participation::Joining);
    let lapsed = Seat {
        participating: false,
        participating_since: 0,
        ..seat()
    };
    assert_eq!(lapsed.participation(), Participation::Lapsed);
    let unregistered = Seat {
        registered: false,
        ..lapsed
    };
    assert_eq!(unregistered.participation(), Participation::Unregistered);
}

#[test]
fn burn_and_epochs_left_come_from_the_rate_and_the_capacity() {
    let s = seat();
    assert_eq!(s.burn_per_epoch(), base(100 * TOKEN));
    assert_eq!(s.epochs_left(), Some(26));
    assert!(s.covers_one_epoch());
    let short = Seat {
        deposit: base(99 * TOKEN),
        ..s
    };
    assert_eq!(short.epochs_left(), Some(0));
    assert!(!short.covers_one_epoch());
    let free = Seat {
        rate: U256::ZERO,
        ..s
    };
    assert_eq!(free.epochs_left(), None, "an epoch that burns nothing");
}

#[test]
fn a_deposit_under_four_epochs_is_low_only_for_a_run() {
    let low = Seat {
        deposit: base(399 * TOKEN),
        ..seat()
    };
    assert!(low.low_deposit());
    let four = Seat {
        deposit: base(400 * TOKEN),
        ..seat()
    };
    assert!(!four.low_deposit());
    let lapsed = Seat {
        participating: false,
        participating_since: 0,
        ..low
    };
    assert!(!lapsed.low_deposit(), "a lapse is its own finding");
}

#[test]
fn the_view_carries_every_field() {
    let v = serde_json::to_value(seat().view()).unwrap();
    assert_eq!(v["operator"], format!("{:#x}", Address::repeat_byte(0x0E)));
    assert_eq!(v["registered"], true);
    assert_eq!(v["participation"], "participating");
    assert_eq!(v["participating"], true);
    assert_eq!(v["lapsed"], false);
    assert_eq!(v["participating_since"], 2_900);
    assert_eq!(v["deposit_base"], (2_600 * TOKEN).to_string());
    assert_eq!(v["rate_base"], TOKEN.to_string());
    assert_eq!(v["burn_per_epoch_base"], (100 * TOKEN).to_string());
    assert_eq!(v["epochs_left"], 26);
    assert_eq!(v["low_deposit"], false);
    assert_eq!(v["effective_mbps"], 100);
    assert_eq!(v["declared_mbps"], 80);
    assert_eq!(v["floor_mbps"], 100);
    let lapsed = serde_json::to_value(
        Seat {
            participating: false,
            participating_since: 0,
            ..seat()
        }
        .view(),
    )
    .unwrap();
    assert_eq!(lapsed["lapsed"], true);
    assert!(lapsed["participating_since"].is_null());
}

#[test]
fn seat_read_is_tagged() {
    let ok = serde_json::to_value(SeatRead::Ok(seat().view())).unwrap();
    assert_eq!(ok["state"], "ok");
    assert_eq!(ok["participation"], "participating");
    let no = serde_json::to_value(SeatRead::Unavailable {
        reason: "no rpc".to_owned(),
    })
    .unwrap();
    assert_eq!(no["state"], "unavailable");
    assert_eq!(no["reason"], "no rpc");
}

#[test]
fn format_token_cuts_trailing_zeros() {
    assert_eq!(format_token(U256::ZERO), "0");
    assert_eq!(format_token(base(2_600 * TOKEN)), "2600");
    assert_eq!(format_token(base(2_600 * TOKEN + TOKEN / 2)), "2600.5");
    assert_eq!(format_token(U256::from(1u64)), "0.000000000000000001");
}

#[test]
fn the_seat_line_names_participation_and_the_burn() {
    let line = seat_line(&Ok(seat()));
    assert_eq!(
        line,
        "seat=participating since_epoch=2900 deposit_token=2600 epochs_left=26 \
         burn_per_epoch_token=100 rate_token_per_mbps=1 effective_mbps=100 declared_mbps=80 \
         floor_mbps=100"
    );
    let low = seat_line(&Ok(Seat {
        deposit: base(150 * TOKEN),
        ..seat()
    }));
    assert!(low.ends_with(" low_deposit=true"), "{low}");
    let lapsed = seat_line(&Ok(Seat {
        participating: false,
        participating_since: 0,
        ..seat()
    }));
    assert!(
        lapsed.starts_with("seat=lapsed since_epoch=none "),
        "{lapsed}"
    );
    let free = seat_line(&Ok(Seat {
        rate: U256::ZERO,
        ..seat()
    }));
    assert!(free.contains(" epochs_left=unbounded "), "{free}");
}

#[test]
fn an_unavailable_seat_says_why() {
    assert_eq!(seat_line(&Err(String::new())), "seat=unavailable");
    assert_eq!(
        seat_line(&Err("no rpc".to_owned())),
        "seat=unavailable reason=\"no rpc\""
    );
}

#[test]
fn the_chain_target_comes_from_the_config() {
    let file: FileConfig = toml::from_str(
        "[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n\
         operator_registry_address = \"0x0101010101010101010101010101010101010101\"\n",
    )
    .unwrap();
    let target = ChainTarget::from_sources(&file, no_env).unwrap();
    assert_eq!(target.rpc_url, "http://127.0.0.1:8545");
    assert_eq!(target.registry, Address::repeat_byte(0x01));

    let no_rpc: FileConfig = toml::from_str(
        "[blockchain]\noperator_registry_address = \"0x0101010101010101010101010101010101010101\"\n",
    )
    .unwrap();
    let err = ChainTarget::from_sources(&no_rpc, no_env).unwrap_err();
    assert!(format!("{err}").contains("blockchain.rpc_url"), "{err}");
    assert!(format!("{err}").contains("DECDN_RPC_URL"), "{err}");

    let no_registry: FileConfig =
        toml::from_str("[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n").unwrap();
    let err = ChainTarget::from_sources(&no_registry, no_env).unwrap_err();
    assert!(
        format!("{err}").contains("blockchain.operator_registry_address"),
        "{err}"
    );
    assert!(
        format!("{err}").contains("DECDN_OPERATOR_REGISTRY_ADDRESS"),
        "{err}"
    );
}

fn no_env(_: &str) -> Option<String> {
    None
}

/// `DECDN_RPC_URL` and `DECDN_OPERATOR_REGISTRY_ADDRESS` as a node reads them.
fn node_env(key: &str) -> Option<String> {
    match key {
        "DECDN_RPC_URL" => Some("http://10.0.0.1:8545".to_owned()),
        "DECDN_OPERATOR_REGISTRY_ADDRESS" => {
            Some("0x0202020202020202020202020202020202020202".to_owned())
        }
        _ => None,
    }
}

#[test]
fn the_chain_target_falls_back_to_the_node_environment() {
    let target = ChainTarget::from_sources(&FileConfig::default(), node_env).unwrap();
    assert_eq!(target.rpc_url, "http://10.0.0.1:8545");
    assert_eq!(target.registry, Address::repeat_byte(0x02));
}

#[test]
fn the_config_file_wins_over_the_environment() {
    let file: FileConfig = toml::from_str(
        "[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n\
         operator_registry_address = \"0x0101010101010101010101010101010101010101\"\n",
    )
    .unwrap();
    let target = ChainTarget::from_sources(&file, node_env).unwrap();
    assert_eq!(target.rpc_url, "http://127.0.0.1:8545");
    assert_eq!(target.registry, Address::repeat_byte(0x01));

    // Each value falls back on its own.
    let rpc_only: FileConfig =
        toml::from_str("[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n").unwrap();
    let target = ChainTarget::from_sources(&rpc_only, node_env).unwrap();
    assert_eq!(target.rpc_url, "http://127.0.0.1:8545");
    assert_eq!(target.registry, Address::repeat_byte(0x02));
}

#[test]
fn an_empty_environment_variable_counts_as_unset() {
    let err =
        ChainTarget::from_sources(&FileConfig::default(), |_| Some("  ".to_owned())).unwrap_err();
    assert!(format!("{err}").contains("DECDN_RPC_URL"), "{err}");
}

#[tokio::test]
async fn a_node_with_no_operator_has_no_seat() {
    let err = read_reported(None, None, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert_eq!(err, "the node reports no operator address");
}

#[test]
fn one_line_joins_the_causes() {
    let err = anyhow::anyhow!("inner\nsecond").context("outer");
    let line = one_line(&err);
    assert!(!line.contains('\n'), "{line}");
    assert!(line.contains("outer") && line.contains("inner"), "{line}");
    let secret = anyhow::anyhow!("error sending request for url (https://rpc.example/v2/s3cr3t)");
    assert!(
        !one_line(&secret).contains("s3cr3t"),
        "{}",
        one_line(&secret)
    );
}
