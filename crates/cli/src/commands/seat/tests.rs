use alloy::primitives::{Bytes, U64};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::sol_types::SolCall;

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
        origin: OriginNamespaces::default(),
    }
}

/// `backed` and `seated` as origin facts.
fn origin(backed: &[u64], seated: &[u64]) -> OriginNamespaces {
    OriginNamespaces {
        backed: backed.to_vec(),
        seated: seated.to_vec(),
    }
}

/// Every combination of the three facts (backed, seated, participating) for
/// a registered operator, with the state each one reads as.
#[test]
fn the_three_facts_decide_the_state() {
    let cases = [
        // (backed, seated, participating, state)
        (false, false, false, Participation::Lapsed),
        (false, false, true, Participation::Participating),
        (false, true, false, Participation::Origin),
        (false, true, true, Participation::Participating),
        (true, false, false, Participation::Origin),
        (true, false, true, Participation::Participating),
        (true, true, false, Participation::Origin),
        (true, true, true, Participation::Participating),
    ];
    for (backed, seated, participating, want) in cases {
        let s = Seat {
            participating,
            participating_since: if participating { 2_900 } else { 0 },
            origin: origin(
                if backed { &[7] } else { &[] },
                if seated { &[7] } else { &[] },
            ),
            ..seat()
        };
        let label = format!("backed={backed} seated={seated} participating={participating}");
        assert_eq!(s.participation(), want, "{label}");
        let view = s.view();
        assert_eq!(view.origin, backed || seated, "{label}");
        assert_eq!(view.lapsed, want == Participation::Lapsed, "{label}");
        let mismatch = !s.origin.unseated().is_empty() || !s.origin.unbacked().is_empty();
        assert_eq!(mismatch, backed != seated, "{label}");
    }
}

#[test]
fn an_origin_with_no_run_is_never_low_on_deposit() {
    let s = Seat {
        participating: false,
        participating_since: 0,
        deposit: U256::ZERO,
        origin: origin(&[7], &[7]),
        ..seat()
    };
    assert_eq!(s.participation(), Participation::Origin);
    assert!(!s.low_deposit());
}

#[test]
fn the_mismatch_lists_name_each_side() {
    let o = origin(&[1, 2, 5], &[2, 5, 9]);
    assert_eq!(o.unseated(), vec![1]);
    assert_eq!(o.unbacked(), vec![9]);
    assert!(origin(&[3], &[3]).unseated().is_empty());
    assert_eq!(format_namespaces(&[1, 3]), "1,3");
    assert_eq!(format_namespaces(&[]), "none");
}

#[test]
fn backed_namespaces_come_from_every_origin_entry() {
    let file: FileConfig = toml::from_str(
        "[[cache.origins]]\nkind = \"fs\"\npath = \"/a\"\nnamespaces = [5, 2]\n\
         [[cache.origins]]\nkind = \"http\"\nurl = \"https://o.example\"\nnamespaces = [2, 9]\n",
    )
    .unwrap();
    assert_eq!(backed_in_file(&file), vec![2, 5, 9]);
    let single: FileConfig =
        toml::from_str("[cache.origin]\nkind = \"fs\"\npath = \"/a\"\nnamespaces = [4]\n").unwrap();
    assert_eq!(backed_in_file(&single), vec![4]);
    assert!(backed_in_file(&FileConfig::default()).is_empty());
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
        ..lapsed.clone()
    };
    assert_eq!(unregistered.participation(), Participation::Unregistered);
    let unregistered_backed = Seat {
        registered: false,
        origin: origin(&[7], &[]),
        ..lapsed
    };
    assert_eq!(
        unregistered_backed.participation(),
        Participation::Unregistered
    );
}

#[test]
fn burn_and_epochs_left_come_from_the_rate_and_the_capacity() {
    let s = seat();
    assert_eq!(s.burn_per_epoch(), base(100 * TOKEN));
    assert_eq!(s.epochs_left(), Some(26));
    assert!(s.covers_one_epoch());
    let short = Seat {
        deposit: base(99 * TOKEN),
        ..s.clone()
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
    assert_eq!(v["origin"], false);
    assert_eq!(v["backed_namespaces"], serde_json::json!([]));
    assert_eq!(v["seated_namespaces"], serde_json::json!([]));
    let origin = serde_json::to_value(
        Seat {
            participating: false,
            participating_since: 0,
            origin: origin(&[3], &[3, 4]),
            ..seat()
        }
        .view(),
    )
    .unwrap();
    assert_eq!(origin["participation"], "origin");
    assert_eq!(origin["origin"], true);
    assert_eq!(origin["lapsed"], false);
    assert_eq!(origin["backed_namespaces"], serde_json::json!([3]));
    assert_eq!(origin["seated_namespaces"], serde_json::json!([3, 4]));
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
    assert!(!line.contains("namespaces="), "{line}");
    let origin = seat_line(&Ok(Seat {
        participating: false,
        participating_since: 0,
        origin: origin(&[3], &[3, 4]),
        ..seat()
    }));
    assert!(
        origin.starts_with("seat=origin since_epoch=none "),
        "{origin}"
    );
    assert!(
        origin.ends_with(" backed_namespaces=3 seated_namespaces=3,4"),
        "{origin}"
    );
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
    let target = ChainTarget::from_config(&file).unwrap();
    assert_eq!(target.rpc_url, "http://127.0.0.1:8545");
    assert_eq!(target.registry, Address::repeat_byte(0x01));
    assert_eq!(target.origin_assignment, None);
    assert!(target.backed.is_empty());

    let origin: FileConfig = toml::from_str(
        "[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n\
         operator_registry_address = \"0x0101010101010101010101010101010101010101\"\n\
         origin_assignment_address = \"0x0202020202020202020202020202020202020202\"\n\
         [cache.origin]\nkind = \"fs\"\npath = \"/a\"\nnamespaces = [6]\n",
    )
    .unwrap();
    let target = ChainTarget::from_config(&origin).unwrap();
    assert_eq!(target.origin_assignment, Some(Address::repeat_byte(0x02)));
    assert_eq!(target.backed, vec![6]);

    let no_rpc: FileConfig = toml::from_str(
        "[blockchain]\noperator_registry_address = \"0x0101010101010101010101010101010101010101\"\n",
    )
    .unwrap();
    let err = ChainTarget::from_config(&no_rpc).unwrap_err();
    assert!(format!("{err}").contains("blockchain.rpc_url"), "{err}");

    let no_registry: FileConfig =
        toml::from_str("[blockchain]\nrpc_url = \"http://127.0.0.1:8545\"\n").unwrap();
    let err = ChainTarget::from_config(&no_registry).unwrap_err();
    assert!(
        format!("{err}").contains("blockchain.operator_registry_address"),
        "{err}"
    );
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

/// Push the answers to the head read and the `assignedNamespaceCount` read.
fn push_head_and_count(asserter: &Asserter, count: u64) {
    asserter.push_success(&U64::from(0x2a));
    asserter.push_success(&Bytes::from(
        OriginAssignment::assignedNamespaceCountCall::abi_encode_returns(&U256::from(count)),
    ));
}

/// Push the answer to one `assignedOrigins` read.
fn push_page(asserter: &Asserter, namespaces: &[u64], origins: Vec<Vec<Address>>) {
    let ids: Vec<U256> = namespaces.iter().copied().map(U256::from).collect();
    asserter.push_success(&Bytes::from(
        OriginAssignment::assignedOriginsCall::abi_encode_returns_tuple(&(ids, origins)),
    ));
}

/// [`read_seated`] of operator 1 over the answers `asserter` holds.
async fn seated_of_one(asserter: &Asserter) -> anyhow::Result<Vec<u64>> {
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let assignment = OriginAssignment::new(Address::repeat_byte(0x22), provider);
    read_seated(&assignment, Address::repeat_byte(1)).await
}

/// The seat read pages the namespaces with their origins, one call a page at
/// one block, and returns those that seat the operator, ascending.
#[tokio::test]
async fn the_seat_read_takes_one_call_a_page_at_one_block() {
    let op = Address::repeat_byte;
    let asserter = Asserter::new();
    push_head_and_count(&asserter, 4);
    push_page(
        &asserter,
        &[9, 5, 6],
        vec![vec![op(2), op(1)], vec![op(2)], Vec::new()],
    );
    push_page(&asserter, &[3], vec![vec![op(1)]]);

    assert_eq!(seated_of_one(&asserter).await.unwrap(), vec![3, 9]);

    let calls = asserter.take_requests();
    assert_eq!(calls.len(), 4, "the head, the count, then one call a page");
    for call in calls.iter().skip(1).map(|r| format!("{r:?}")) {
        assert!(call.contains("0x2a"), "{call}");
    }
}

/// A page with a missing origin list, and a page that ends the list below the
/// count, each fail the seat read instead of hiding a seat.
#[tokio::test]
async fn a_short_page_fails_the_seat_read() {
    for (namespaces, origins, want) in [
        (
            vec![5, 6],
            vec![vec![Address::repeat_byte(2)]],
            "1 origin lists",
        ),
        (Vec::new(), Vec::new(), "ended below the count 2"),
    ] {
        let asserter = Asserter::new();
        push_head_and_count(&asserter, 2);
        push_page(&asserter, &namespaces, origins);
        let err = seated_of_one(&asserter).await.unwrap_err();
        assert!(format!("{err:#}").contains(want), "{err:#}");
    }
}
