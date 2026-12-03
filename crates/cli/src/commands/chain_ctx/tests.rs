use alloy::primitives::address;

use decdn_common::config::types::BlockchainConfig;

use super::*;
use std::assert_matches;

// Distinct valid 20-byte addresses standing in for the placeholder
// strings ("0xFLAG"/"0xCONFIG"/…). `resolve*` parse their address fields,
// so the fixtures must be real addresses; the mnemonic last byte maps back to
// the old placeholder. Inputs use `ADDR.to_string()` (round-trips through
// `parse`), expectations compare the `Address` directly.
const FLAG_ADDR: Address = address!("0x00000000000000000000000000000000000000F1");
const CONFIG_ADDR: Address = address!("0x00000000000000000000000000000000000000C0");
const OA_ADDR: Address = address!("0x000000000000000000000000000000000000000A");

/// The wrapper's own contract: it tilde-expands `password_file`, and hands
/// back what `eth_identity::standard_sources` builds from it. Expansion is
/// checked against a path assembled independently of `expand_tilde`, so
/// dropping the `map(expand_tilde)` fails here rather than comparing the
/// raw path with itself. `HOME` gates that half — `expand_tilde` returns
/// `~/pw.txt` unchanged where no home directory is available — and CI
/// always has one.
///
/// Matching the whole `[Env, File, Prompt]` shape is deliberate
/// redundancy. `standard_sources` owns the ordering and pins it in its own
/// crate; re-checking it at the boundary catches a wrapper that stops
/// delegating and rebuilds the list by hand.
#[test]
fn password_sources_expands_tilde_and_delegates() {
    let sources = password_sources(Some(Path::new("~/pw.txt")), PasswordUse::Unlock);
    let want = std::env::var_os("HOME").map(|home| PathBuf::from(home).join("pw.txt"));
    assert_matches!(
        sources.as_slice(),
        [
            PasswordSource::Env(name),
            PasswordSource::File(p),
            PasswordSource::Prompt {
                usage: PasswordUse::Unlock
            },
        ] if *name == eth_identity::KEYSTORE_PASSWORD_ENV
            && want.as_ref().is_none_or(|want| p == want),
        "got: {sources:?}, wanted file {want:?}"
    );

    // An already-expanded path arrives untouched: `fetch` and `pool` hand
    // the wrapper a path their own `resolve_chain` expanded, and a second
    // pass must not rewrite it.
    let absolute = password_sources(Some(Path::new("/abs/pw.txt")), PasswordUse::Unlock);
    assert_matches!(
        absolute.as_slice(),
        [_, PasswordSource::File(p), _] if p == Path::new("/abs/pw.txt"),
        "got: {absolute:?}"
    );

    let without = password_sources(None, PasswordUse::Create);
    assert_matches!(
        without.as_slice(),
        [
            PasswordSource::Env(_),
            PasswordSource::Prompt {
                usage: PasswordUse::Create
            },
        ],
        "got: {without:?}"
    );
}

fn empty_chain() -> cli::ChainArgs {
    cli::ChainArgs {
        common: cli::CommonChainArgs {
            config: None,
            rpc_url: None,
            chain_id: None,
            keystore: None,
            data_dir: Some(PathBuf::from("/tmp/decdn-test")),
            keystore_password_file: None,
            dry_run: true,
            json: false,
        },
        operator_registry_address: None,
    }
}

fn file_with(bc: BlockchainConfig) -> FileConfig {
    FileConfig {
        blockchain: Some(bc),
        ..FileConfig::default()
    }
}

fn parse(body: &str) -> FileConfig {
    toml::from_str(body).unwrap()
}

#[test]
fn bind_port_reads_the_network_section() {
    let file = parse("[network]\nbind_port = 5000\n");
    assert_eq!(file.network.and_then(|n| n.bind_port), Some(5000));
}

#[test]
fn external_addrs_read_the_network_section() {
    let file = parse(
        "[network]\nexternal_addrs = [\"8.8.8.8:30443\", \"8.8.8.8:30443\", \"1.1.1.1:4433\"]\n",
    );
    assert_eq!(
        external_addrs(&file).unwrap(),
        vec![
            "8.8.8.8:30443".parse::<std::net::SocketAddr>().unwrap(),
            "1.1.1.1:4433".parse().unwrap(),
        ]
    );
    assert!(external_addrs(&FileConfig::default()).unwrap().is_empty());
}

#[test]
fn external_addrs_refuse_a_private_entry() {
    let file = parse("[network]\nexternal_addrs = [\"192.168.1.2:4433\"]\n");
    let msg = format!("{:#}", external_addrs(&file).unwrap_err());
    assert!(msg.contains("network.external_addrs[0]"), "{msg}");
    assert!(msg.contains("192.168.1.2"), "{msg}");
}

#[test]
fn external_addrs_name_every_bad_entry() {
    let file = parse(
        "[network]\nexternal_addrs = [\"192.168.1.2:4433\", \"8.8.8.8:4433\", \"node.example:4433\"]\n",
    );
    let msg = format!("{:#}", external_addrs(&file).unwrap_err());
    assert!(msg.contains("network.external_addrs[0]"), "{msg}");
    assert!(msg.contains("192.168.1.2"), "{msg}");
    assert!(!msg.contains("network.external_addrs[1]"), "{msg}");
    assert!(msg.contains("network.external_addrs[2]"), "{msg}");
}

/// Pull-through resolves by the daemon's role rule: on with no origin, off with
/// one, and an explicit value wins either way. Both origin forms count.
#[test]
fn pull_through_follows_the_role_rule() {
    let on = |body: &str| pull_through(&parse(body));
    assert!(on(""), "no [cache] at all is a cache node");
    assert!(on("[cache]\ncache_size_mb = 10\n"), "no origin");
    assert!(!on("[cache.origin]\nkind = \"fs\"\npath = \"/o\"\n"));
    assert!(!on("[[cache.origins]]\nkind = \"fs\"\npath = \"/o\"\n"));
    assert!(on(
        "[cache]\nnode_to_node_pull_through_enabled = true\n[cache.origin]\nkind = \"fs\"\n\
         path = \"/o\"\n"
    ));
    assert!(!on("[cache]\nnode_to_node_pull_through_enabled = false\n"));
}

#[test]
fn buyer_working_deposit_defaults_and_reads_the_file() {
    assert_eq!(
        buyer_working_deposit_micro_usdc(&FileConfig::default()),
        decdn_common::config::DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC
    );
    let file = parse("[blockchain]\nbuyer_working_deposit_micro_usdc = 2500000\n");
    assert_eq!(buyer_working_deposit_micro_usdc(&file), 2_500_000);
}

/// An explicit path is read through the shared loader: its `${VAR}`
/// references expand, and the source names the file.
#[test]
fn load_config_reads_an_explicit_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    std::fs::write(&path, "[identity]\ndata_dir = \"${HOME}/decdn\"\n").unwrap();
    let loaded = load_config(Some(&path)).unwrap();
    assert_eq!(loaded.source, ConfigSource::Read(path.clone()));
    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap();
    assert_eq!(
        loaded.file.identity.and_then(|i| i.data_dir),
        Some(home.join("decdn"))
    );
}

/// A missing explicit file, a misspelt key and an unset `${VAR}` each stop
/// the command, naming the file.
#[test]
fn load_config_refuses_a_bad_explicit_file() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("absent.toml");
    let err = format!("{:#}", load_config(Some(&missing)).unwrap_err());
    assert!(err.contains("failed to read config file"), "{err}");

    let typo = dir.path().join("typo.toml");
    std::fs::write(&typo, "[network]\nexternal_addr = [\"8.8.8.8:4433\"]\n").unwrap();
    let err = format!("{:#}", load_config(Some(&typo)).unwrap_err());
    assert!(err.contains("external_addr"), "{err}");

    let unset = dir.path().join("unset.toml");
    std::fs::write(
        &unset,
        "[blockchain]\nrpc_url = \"${DECDN_CHAIN_CTX_TEST_UNSET_VAR}\"\n",
    )
    .unwrap();
    let err = format!("{:#}", load_config(Some(&unset)).unwrap_err());
    assert!(err.contains("DECDN_CHAIN_CTX_TEST_UNSET_VAR"), "{err}");
}

/// The data dir resolves flag > `identity.data_dir` > default, tilde-expanded,
/// and reports which step won.
#[test]
fn resolve_data_dir_precedence() {
    let file = parse("[identity]\ndata_dir = \"/config/dir\"\n");
    let default = || Some(PathBuf::from("/default/dir"));
    assert_eq!(
        resolve_data_dir(Some(Path::new("/flag/dir")), &file, default).unwrap(),
        (PathBuf::from("/flag/dir"), DataDirSource::Flag)
    );
    assert_eq!(
        resolve_data_dir(None, &file, default).unwrap(),
        (PathBuf::from("/config/dir"), DataDirSource::Config)
    );
    assert_eq!(
        resolve_data_dir(None, &FileConfig::default(), default).unwrap(),
        (PathBuf::from("/default/dir"), DataDirSource::Default)
    );
    let err = resolve_data_dir(None, &FileConfig::default(), || None).unwrap_err();
    assert!(err.to_string().contains("data_dir not set"), "{err}");
}

#[test]
fn flags_override_config() {
    let mut chain = empty_chain();
    chain.common.rpc_url = Some("http://flag:8545".to_string());
    chain.operator_registry_address = Some(FLAG_ADDR.to_string());
    chain.common.chain_id = Some(99);
    let file = file_with(BlockchainConfig {
        rpc_url: Some("http://config:8545".to_string()),
        chain_id: Some(1),
        operator_registry_address: Some(CONFIG_ADDR.to_string()),
        ..BlockchainConfig::default()
    });
    let r = resolve(&chain, &file).unwrap();
    assert_eq!(r.rpc_url, "http://flag:8545");
    assert_eq!(r.operator_registry_address, FLAG_ADDR);
    assert_eq!(r.chain_id, 99);
}

#[test]
fn config_fills_unset_flags() {
    let chain = empty_chain();
    let file = file_with(BlockchainConfig {
        rpc_url: Some("http://config:8545".to_string()),
        operator_registry_address: Some(CONFIG_ADDR.to_string()),
        eth_keystore: Some(PathBuf::from("/keys/ks.json")),
        ..BlockchainConfig::default()
    });
    let r = resolve(&chain, &file).unwrap();
    assert_eq!(r.rpc_url, "http://config:8545");
    assert_eq!(r.operator_registry_address, CONFIG_ADDR);
    // chain_id absent everywhere → default.
    assert_eq!(r.chain_id, DEFAULT_CHAIN_ID);
    assert_eq!(r.keystore, PathBuf::from("/keys/ks.json"));
}

#[test]
fn keystore_defaults_under_data_dir() {
    let chain = empty_chain();
    let file = file_with(BlockchainConfig {
        rpc_url: Some("http://x".to_string()),
        operator_registry_address: Some(CONFIG_ADDR.to_string()),
        ..BlockchainConfig::default()
    });
    let r = resolve(&chain, &file).unwrap();
    assert_eq!(r.keystore, PathBuf::from("/tmp/decdn-test/keystore.json"));
}

#[test]
fn missing_required_fields_error() {
    let chain = empty_chain();
    let err = resolve(&chain, &FileConfig::default()).unwrap_err();
    assert!(err.to_string().contains("rpc_url not set"), "{err}");
}

#[test]
fn resolve_rejects_zero_operator_registry_address() {
    // The zero address parses cleanly but is never a real deployment; the
    // shared guard rejects it at resolve time rather than as an opaque
    // `OperatorRegistry` revert later (#1153).
    let mut chain = empty_chain();
    chain.common.rpc_url = Some("http://x".to_string());
    chain.operator_registry_address = Some(Address::ZERO.to_string());
    let err = resolve(&chain, &FileConfig::default()).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("operator_registry_address"), "{err}");
    assert!(msg.contains("must not be the zero address"), "{err}");
}

/// Publish-side counterpart of [`empty_chain`], so the publish resolver's
/// precedence can be exercised as thoroughly as the node resolver's: both
/// route through `resolve_common`, so a regression there hits both.
fn empty_publish_chain() -> cli::PublishChainArgs {
    cli::PublishChainArgs {
        common: cli::CommonChainArgs {
            config: None,
            rpc_url: None,
            chain_id: None,
            keystore: None,
            data_dir: Some(PathBuf::from("/tmp/decdn-test")),
            keystore_password_file: None,
            dry_run: true,
            json: false,
        },
        publisher_registry_address: None,
        origin_assignment_address: None,
    }
}

/// `resolve_common` returns `(String, u64, PathBuf, PathBuf)` — `data_dir`
/// and `keystore` are the same type, so transposing them at *any* of the
/// three destructure sites compiles silently. The node path is guarded by
/// `keystore_defaults_under_data_dir`; this is the publish path's guard.
/// Without it, a swap confined to `resolve_publish` would ship green and
/// hand the data dir to the keystore loader on every `decdn publish` submit.
#[test]
fn resolve_publish_keystore_defaults_under_data_dir() {
    let mut args = empty_publish_chain();
    args.common.rpc_url = Some("http://x".to_string());
    let r = resolve_publish(&args, &FileConfig::default()).unwrap();
    assert_eq!(r.data_dir, PathBuf::from("/tmp/decdn-test"));
    assert_eq!(r.keystore, PathBuf::from("/tmp/decdn-test/keystore.json"));
}

#[test]
fn resolve_publish_config_fills_unset_flags() {
    let args = empty_publish_chain();
    let file = file_with(BlockchainConfig {
        rpc_url: Some("http://config:8545".to_string()),
        eth_keystore: Some(PathBuf::from("/keys/ks.json")),
        publisher_registry_address: Some(CONFIG_ADDR.to_string()),
        origin_assignment_address: Some(OA_ADDR.to_string()),
        ..BlockchainConfig::default()
    });
    let r = resolve_publish(&args, &file).unwrap();
    assert_eq!(r.rpc_url, "http://config:8545");
    // `chain_id` absent from both flag and config → the shared default.
    assert_eq!(r.chain_id, DEFAULT_CHAIN_ID);
    assert_eq!(r.keystore, PathBuf::from("/keys/ks.json"));
    assert_eq!(r.publisher_registry_address, Some(CONFIG_ADDR));
    assert_eq!(r.origin_assignment_address, Some(OA_ADDR));
}

#[test]
fn resolve_publish_missing_rpc_url_errors() {
    let args = empty_publish_chain();
    let err = resolve_publish(&args, &FileConfig::default()).unwrap_err();
    assert!(err.to_string().contains("rpc_url not set"), "{err}");
}

#[test]
fn resolve_publish_flag_beats_config() {
    let args = cli::PublishChainArgs {
        common: cli::CommonChainArgs {
            config: None,
            rpc_url: Some("http://flag:8545".to_string()),
            chain_id: Some(42),
            keystore: None,
            data_dir: Some(PathBuf::from("/tmp/decdn-test")),
            keystore_password_file: None,
            dry_run: true,
            json: false,
        },
        publisher_registry_address: Some(FLAG_ADDR.to_string()),
        origin_assignment_address: None,
    };
    let file = file_with(BlockchainConfig {
        rpc_url: Some("http://config:8545".to_string()),
        chain_id: Some(1),
        publisher_registry_address: Some(CONFIG_ADDR.to_string()),
        origin_assignment_address: Some(OA_ADDR.to_string()),
        ..BlockchainConfig::default()
    });
    let r = resolve_publish(&args, &file).unwrap();
    assert_eq!(r.rpc_url, "http://flag:8545");
    assert_eq!(r.chain_id, 42);
    assert_eq!(r.publisher_registry_address, Some(FLAG_ADDR));
    // unset flag falls through to config
    assert_eq!(r.origin_assignment_address, Some(OA_ADDR));
}

#[test]
fn resolve_publish_rejects_unparseable_address() {
    // A present-but-garbage address must surface as an Err, not be silently
    // dropped to `None` by the `.map(parse).transpose()?` — guards against a
    // future `.ok()` / `filter_map` rewrite that would swallow it and let
    // publish proceed as if the contract were unconfigured. Each field is
    // checked independently.
    let mut args = empty_publish_chain();
    args.common.rpc_url = Some("http://x".to_string());
    args.publisher_registry_address = Some("not-an-address".to_string());
    let err = resolve_publish(&args, &FileConfig::default()).unwrap_err();
    assert!(
        err.to_string().contains("publisher_registry_address"),
        "{err}"
    );

    let mut args = empty_publish_chain();
    args.common.rpc_url = Some("http://x".to_string());
    args.origin_assignment_address = Some("nope".to_string());
    let err = resolve_publish(&args, &FileConfig::default()).unwrap_err();
    assert!(
        err.to_string().contains("origin_assignment_address"),
        "{err}"
    );
}

#[test]
fn resolve_publish_rejects_zero_address() {
    // A present `0x0…0` for either publish address must fail at resolve time
    // via the shared guard, not surface as an opaque `PublisherRegistry` /
    // `OriginAssignment` revert later. Unset stays `None` (checked elsewhere);
    // only a *present* zero errors. Each field is checked independently
    // (#1153).
    let zero = Address::ZERO.to_string();

    let mut args = empty_publish_chain();
    args.common.rpc_url = Some("http://x".to_string());
    args.publisher_registry_address = Some(zero.clone());
    let err = resolve_publish(&args, &FileConfig::default()).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("publisher_registry_address"), "{err}");
    assert!(msg.contains("must not be the zero address"), "{err}");

    let mut args = empty_publish_chain();
    args.common.rpc_url = Some("http://x".to_string());
    args.origin_assignment_address = Some(zero);
    let err = resolve_publish(&args, &FileConfig::default()).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("origin_assignment_address"), "{err}");
    assert!(msg.contains("must not be the zero address"), "{err}");
}
