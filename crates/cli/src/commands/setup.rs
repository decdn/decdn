//! `decdn setup` — guided node onboarding wizard (ADR 019, #933).
//!
//! Thin orchestration over the existing primitives (`key-gen`, `node declare`,
//! `node deposit fund`, `node register`) with the pre-flight checks that catch
//! the mis-ordered-step / under-funded-wallet failure class ADR 019 § Context
//! calls out *before* any transaction is submitted, plus a final on-chain
//! readiness summary. It introduces **no new on-chain logic**: every contract
//! call here is one the primitives already make (`declare::execute`,
//! `deposit::execute_fund`, `register::submit_registration`, and read-only
//! registry views).
//!
//! Flow: pre-flight → confirm → declare + fund → register → readiness. The
//! deposit is sized for the declared capacity. With no live run the
//! declaration lands first; during a live run the deposit lands first, because
//! the registry accepts a raise only when the deposit covers one epoch of it.
//! A paused registry rejects a raise whatever the deposit, so under a pause
//! the declaration goes first and fails before any TOKEN moves.
//! The deposit lands before the registration so `registerNode` joins the
//! node from the next epoch. Each step skips what is already in place (the
//! capacity declared, the deposit at its target, the node registered), so a
//! re-run converges. The deposit target is
//! [`cli::DEFAULT_DEPOSIT_EPOCHS`] epochs of burn at the effective capacity
//! and the live rate, the rate the join is checked against.
//!
//! The signer is built up front and shared across the on-chain steps, so the
//! keystore is decrypted once for the on-chain phase. (On a first run that
//! *generates* keys, `key-gen` sets the password and the subsequent signer
//! load decrypts with it: two prompts only when the password isn't supplied
//! via `DECDN_KEYSTORE_PASSWORD` / `--keystore-password-file`.)

use std::io::{self, Write};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy::primitives::{Address, B256, U256};
use alloy::providers::{Provider, ProviderBuilder};
use anyhow::Context;
use decdn_common::cli;
use decdn_common::identity;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::Erc20;
use decdn_incentive::eth_identity;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::payment_pool::PaymentPool;

use crate::commands::node::format_usdc;
use crate::commands::{chain_ctx, declare, deposit, key_gen, node, register, terms};
use crate::known_chains;

/// Clock synchronization (ADR 019): the local clock should be within
/// 10 s of UTC before onboarding, catching a misconfigured host clock before
/// it affects time-sensitive on-chain interactions.
const CLOCK_SKEW_LIMIT_SECS: i64 = 10;

/// Conservative upper bound on the total gas for the on-chain onboarding transactions
/// (`declareMbps` + `approve` + `fund` + `registerNode`). Used only to size
/// the native-gas pre-flight check, so an over-estimate is the safe direction.
const PREFLIGHT_GAS_UNITS: u64 = 600_000;

/// Tri-state pre-flight outcome. `Warn` is non-blocking — it neither passes
/// silently (it renders distinctly from `Ok`) nor aborts a live run. Used for
/// the clock check when the reference time can't be determined.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

impl CheckStatus {
    /// Human-mode marker.
    const fn mark(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
        }
    }

    /// Whether this status blocks a live run. Only `Fail` blocks.
    const fn blocks(self) -> bool {
        matches!(self, Self::Fail)
    }
}

/// What the key pre-check decided. `Generate` means both keys are absent and
/// the default keystore path is in use (so `key-gen` can provision them).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyAction {
    Present,
    Generate,
}

/// Raw pre-flight readings. Predicates are *derived* (methods), so a check flag
/// can never disagree with the value it tests — that's why this struct exists
/// rather than passing nine loose scalars + flags through the summary emitter.
struct Preflight {
    rpc_chain_id: u64,
    signing_chain_id: u64,
    clock_skew: Option<i64>,
    token_balance: U256,
    shortfall: U256,
    native_balance: U256,
    gas_needed: U256,
    /// `None` when pull-through resolves off: the node buys nothing, so its
    /// wallet needs no USDC and setup prints no row.
    buyer_usdc: Option<BuyerUsdc>,
}

impl Preflight {
    /// Signing chain id matches the RPC's — a mismatch silently dooms every
    /// signature (they're signed for `signing_chain_id`).
    const fn chain_id_ok(&self) -> bool {
        self.rpc_chain_id == self.signing_chain_id
    }

    /// Clock check: within ±limit passes, beyond fails, undetermined warns.
    const fn clock_status(&self) -> CheckStatus {
        match self.clock_skew {
            None => CheckStatus::Warn,
            Some(s) if s.abs() <= CLOCK_SKEW_LIMIT_SECS => CheckStatus::Ok,
            Some(_) => CheckStatus::Fail,
        }
    }

    /// TOKEN balance covers the deposit top-up.
    fn token_ok(&self) -> bool {
        self.token_balance >= self.shortfall
    }

    /// Native-gas balance covers the estimated on-chain onboarding gas cost.
    fn native_ok(&self) -> bool {
        self.native_balance >= self.gas_needed
    }

    /// Every *blocking* check passes (a `Warn` does not block). The buyer-USDC
    /// row is never blocking, so it takes no part here.
    fn all_ok(&self) -> bool {
        self.chain_id_ok() && !self.clock_status().blocks() && self.token_ok() && self.native_ok()
    }
}

/// The buyer wallet's USDC against the working deposit, on a node whose
/// pull-through resolves on. Such a node buys its cache misses from peers.
/// Opening the pool those pulls pay from escrows the full working deposit, so
/// `openPool` reverts until the wallet holds it; once the pool is open, the
/// wallet funds only refills toward the deposit. The node still serves without
/// it, so the row warns and never blocks.
struct BuyerUsdc {
    /// `blockchain.buyer_working_deposit_micro_usdc`.
    working_deposit: u64,
    /// What the row knows about the wallet.
    balance: BuyerBalance,
}

/// The wallet side of the buyer-USDC row. Every reason string is already
/// redacted: it is printed as is, past `main`'s sanitizer.
enum BuyerBalance {
    /// The wallet's USDC as read from the chain, in micro-USDC.
    Read(u64),
    /// The keyless dry run: the keys do not exist yet, so the wallet holds
    /// nothing. No chain read happens.
    NoWallet,
    /// The config the row needs is one `decdn-node` refuses to start with: a
    /// missing or invalid `PaymentPool` address, or a zero working deposit.
    ConfigError(String),
    /// The chain read failed.
    ReadError(String),
}

impl BuyerUsdc {
    /// What the wallet lacks to cover the working deposit: all of it for a
    /// wallet that does not exist yet, `None` when the row has no balance.
    const fn shortfall(&self) -> Option<u64> {
        match self.balance {
            BuyerBalance::Read(balance) => Some(self.working_deposit.saturating_sub(balance)),
            BuyerBalance::NoWallet => Some(self.working_deposit),
            BuyerBalance::ConfigError(_) | BuyerBalance::ReadError(_) => None,
        }
    }

    /// `Ok` when the wallet covers the working deposit, else `Warn`. Never
    /// `Fail`: the row does not block.
    const fn status(&self) -> CheckStatus {
        match self.shortfall() {
            Some(0) => CheckStatus::Ok,
            _ => CheckStatus::Warn,
        }
    }

    /// The `state` discriminant of the `--json` value.
    const fn state(&self) -> &'static str {
        match (&self.balance, self.shortfall()) {
            (BuyerBalance::NoWallet, _) => "no_wallet",
            (BuyerBalance::ConfigError(_), _) => "config_error",
            (BuyerBalance::ReadError(_), _) => "read_error",
            (BuyerBalance::Read(_), Some(0)) => "covered",
            (BuyerBalance::Read(_), _) => "short",
        }
    }

    /// The redacted reason the row has no balance, if it has none.
    const fn error(&self) -> Option<&str> {
        match &self.balance {
            BuyerBalance::ConfigError(reason) | BuyerBalance::ReadError(reason) => {
                Some(reason.as_str())
            }
            BuyerBalance::Read(_) | BuyerBalance::NoWallet => None,
        }
    }
}

/// What the config decides about the buyer-USDC row, before any chain read.
enum BuyerUsdcPlan {
    /// Pull-through resolves off: no row.
    Off,
    /// The config alone settles the row (a config error).
    Settled(BuyerUsdc),
    /// Read the wallet's USDC through this `PaymentPool`.
    Read {
        /// `blockchain.buyer_working_deposit_micro_usdc`.
        working_deposit: u64,
        /// The `PaymentPool` whose `usdc()` is the wallet's token.
        pool: Address,
        /// The JSON-RPC endpoint of the pool's payment chain: the pool and
        /// its token are read there, never on the governance chain.
        rpc_url: String,
    },
}

/// Entry point for `decdn setup`.
// `run` is a linear onboarding script (pre-flight → confirm → declare + fund →
// register → readiness); the branch count reads as complex to clippy but the control flow
// is top-to-bottom with no shared mutable state, so splitting it further would
// scatter the sequence rather than clarify it.
#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
pub async fn run(args: &cli::SetupArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let loaded = chain_ctx::load_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &loaded.file)?;
    let registry_addr = resolved.operator_registry_address;
    let json = args.chain.common.json;
    let dry_run = args.chain.common.dry_run;
    // ---- Keys (idempotent — generate only on a clean slate). ----
    let key_path = identity::key_path(&resolved.data_dir);
    // On a clean slate a registration is certain, so `network.external_addrs`
    // is parsed here, once: a bad entry fails before any key generation or
    // prompt, and the registration below reuses the list. A node with a key
    // parses it once its registration state is known, when a registration is
    // due. Either way the chosen multiaddrs are checked against the on-chain
    // size ceiling before the terms prompt and any transaction.
    let clean_slate_external = (args.multiaddrs.is_empty() && !key_path.exists())
        .then(|| chain_ctx::external_addrs(&loaded.file))
        .transpose()?;
    let default_keystore = eth_identity::keystore_path(&resolved.data_dir);
    let mut keys_generated = false;
    match precheck_keys(
        key_path.exists(),
        resolved.keystore.exists(),
        &resolved.keystore,
        &default_keystore,
    )? {
        KeyAction::Present => hline(json, "keys: present"),
        KeyAction::Generate => {
            if dry_run {
                hline(
                    json,
                    "keys: would generate (node key + eth keystore absent)",
                );
                return dry_run_without_keys(
                    &resolved,
                    &loaded,
                    registry_addr,
                    args.mbps,
                    &args.multiaddrs,
                    clean_slate_external,
                    json,
                )
                .await;
            }
            hline(json, "keys: generating (node key + eth keystore absent)");
            let kg = cli::KeyGenArgs {
                output_dir: Some(resolved.data_dir.clone()),
                force: false,
                keystore_password_file: args.chain.common.keystore_password_file.clone(),
            };
            key_gen::key_gen(&kg).context("key generation failed")?;
            keys_generated = true;
        }
    }

    // ---- Load the signer once; share it across the on-chain steps. Derive
    //      the local node id for the register-divergence guard below. ----
    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);
    let node_secret = identity::load_or_generate(&resolved.data_dir).with_context(|| {
        format!(
            "failed to load node key from {}",
            resolved.data_dir.display()
        )
    })?;
    let local_node_id = B256::from_slice(node_secret.public().as_bytes());

    // ---- Pre-flight reads (read-only; abort before any tx). ----
    if !json {
        println!("pre-flight checks:");
    }
    // RPC reachability is implicit in the first read; a failure here surfaces
    // as "rpc_url is not reachable" before anything else.
    let rpc_chain_id = provider
        .get_chain_id()
        .await
        .context("rpc_url is not reachable (failed to read chainId)")?;
    // The declaration, the deposit target and the top-up toward it.
    let plan = build_onboard_plan(&registry, operator, args.mbps).await?;
    let token_balance = Erc20::new(plan.fund.state.token, &provider)
        .balanceOf(operator)
        .call()
        .await
        .with_context(|| {
            format!(
                "failed to read TOKEN balance from {}",
                plan.fund.state.token
            )
        })?;
    let native_balance = provider
        .get_balance(operator)
        .await
        .context("failed to read native-gas balance")?;
    let gas_price = provider
        .get_gas_price()
        .await
        .context("failed to read gas price")?;
    let clock_skew = measure_clock_skew(&resolved.rpc_url).await;
    let buyer_usdc = match buyer_usdc_plan(&loaded.file) {
        BuyerUsdcPlan::Off => None,
        BuyerUsdcPlan::Settled(row) => Some(row),
        BuyerUsdcPlan::Read {
            working_deposit,
            pool,
            rpc_url,
        } => Some(BuyerUsdc {
            working_deposit,
            balance: match decdn_client::provider::build_read_provider(&rpc_url) {
                Ok(pool_provider) => match read_wallet_usdc(&pool_provider, pool, operator).await {
                    Ok(balance) => BuyerBalance::Read(balance),
                    Err(reason) => BuyerBalance::ReadError(reason),
                },
                Err(err) => BuyerBalance::ReadError(sanitize_err_chain(&err)),
            },
        }),
    };

    // The onboarding transactions. Over-estimate is the safe direction.
    let gas_needed = U256::from(PREFLIGHT_GAS_UNITS) * U256::from(gas_price);

    let pf = Preflight {
        rpc_chain_id,
        signing_chain_id: resolved.chain_id,
        clock_skew,
        token_balance,
        shortfall: plan.fund.amount,
        native_balance,
        gas_needed,
        buyer_usdc,
    };

    check_line(
        json,
        "rpc",
        status(pf.chain_id_ok()),
        &format!("chainId {rpc_chain_id}, signing for {}", resolved.chain_id),
    );
    check_line(json, "clock", pf.clock_status(), &clock_detail(clock_skew));

    check_line(
        json,
        "token_balance",
        status(pf.token_ok()),
        &format!("need {} base units, hold {token_balance}", plan.fund.amount),
    );
    check_line(
        json,
        "native_gas",
        status(pf.native_ok()),
        &format!("est need ~{gas_needed} wei, hold {native_balance}"),
    );
    if let Some(buyer) = &pf.buyer_usdc {
        check_line(
            json,
            "buyer_usdc",
            buyer.status(),
            &buyer_usdc_detail(buyer, Some(operator), usdc_faucet(resolved.chain_id)),
        );
    }

    // ---- Dry run: report and stop before submitting anything. ----
    if dry_run {
        // Human mode prints the plan inline; JSON mode emits a single
        // aggregated object below (no second JSON object from the writers).
        if !json {
            let mut out = io::stdout().lock();
            write_onboard(&mut out, &plan, &OnboardOutcome::default(), true)
                .context("failed to write the dry-run plan")?;
        }
        let readiness = read_readiness(&registry, operator).await?;
        // Only a registration that is due reads the multiaddrs, and checks them
        // against the on-chain size ceiling as the live run does.
        let multiaddr_count =
            match registration_status(readiness.node_id, readiness.registered, local_node_id) {
                RegistrationStatus::Due => {
                    let multiaddrs =
                        register::registration_multiaddrs(&args.multiaddrs, &loaded, None)?;
                    register::ensure_multiaddrs_fit(&registry, registry_addr, &multiaddrs).await?;
                    multiaddrs.len()
                }
                RegistrationStatus::AlreadyRegistered | RegistrationStatus::Divergent => 0,
            };
        emit_readiness(json, &readiness, &args.region, multiaddr_count);
        if json {
            println!(
                "{}",
                build_summary(
                    &pf,
                    keys_generated,
                    &plan,
                    &OnboardOutcome::default(),
                    None,
                    true,
                    Some(&readiness),
                    None,
                    None,
                    &args.region,
                    multiaddr_count,
                )
            );
        }
        anyhow::ensure!(
            pf.all_ok(),
            "pre-flight checks failed (see above); resolve before a live run"
        );
        return Ok(());
    }

    // ---- Gate the live run on the pre-flight result. ----
    anyhow::ensure!(
        pf.all_ok(),
        "pre-flight checks failed (see above); nothing was submitted",
    );

    // ---- Register-divergence guard (before any tx). The operator must be
    //      unbound, or bound to *this* node key — never silently register a
    //      different key while reporting success. ----
    let (bound_node_id, registered) = read_registration(&registry, operator).await?;
    let already_registered = match registration_status(bound_node_id, registered, local_node_id) {
        RegistrationStatus::Divergent => anyhow::bail!(
            "operator {operator:#x} is already bound on-chain to node {bound_node_id:#x}, but \
             the local node key is {local_node_id:#x}; setup will not register a different key. \
             Restore the bound key under {}, or run `decdn node deregister` first",
            resolved.data_dir.display(),
        ),
        RegistrationStatus::AlreadyRegistered => true,
        RegistrationStatus::Due => false,
    };
    // ---- A due registration: `Some((terms_hash, multiaddrs))`; `None` when
    //      this key is already registered (acceptance was recorded at its own
    //      registration). The multiaddrs are chosen once, here (on a clean
    //      slate from the list parsed at the top of `run`), so a set over the
    //      on-chain size ceiling, or on a keyed node a bad
    //      `network.external_addrs` entry, fails before the terms prompt and
    //      any transaction. ADR 016
    //      § Operator-terms acceptance: the operator accepts the current terms *before*
    //      any transaction, so a refusal / stale-client abort happens before
    //      any TOKEN moves. ----
    let registration = if already_registered {
        None
    } else {
        let multiaddrs =
            register::registration_multiaddrs(&args.multiaddrs, &loaded, clean_slate_external)?;
        register::ensure_multiaddrs_fit(&registry, registry_addr, &multiaddrs).await?;
        let terms_hash = accept_current_terms(&registry, registry_addr, args.accept_terms).await?;
        Some((terms_hash, multiaddrs))
    };

    // ---- Confirm before submitting (unless --yes). ----
    if !args.yes && !confirm(&plan).context("failed to read confirmation from stdin")? {
        anyhow::bail!(
            "aborted by operator (no confirmation); re-run with --yes for non-interactive use"
        );
    }

    // ---- Live phases (declare + fund → register → read-back). ----
    //
    // Every outcome is owned HERE, outside the fallible section, so a sequence
    // that fails part-way is still reported (#1355). This matters most under
    // `--json`, where the aggregated summary below is the *only* carrier of the
    // transaction hashes. One reporting site rather than a bail-out per phase,
    // so it cannot go stale when a phase is added (#1355 review).
    let mut onboard_outcome = OnboardOutcome::default();
    let mut register_outcome: Option<register::RegisterOutcome> = None;
    // Separate from `register_outcome` because `submit_registration` returns its
    // outcome by value: on an unreadable receipt the `Err` takes the outcome
    // with it, and this slot is the only thing that survives to name the
    // in-flight registration in the partial summary.
    let mut register_tx: Option<B256> = None;
    let mut onboard_reported = false;
    // Whether the declare and fund steps completed. Gates the re-run guidance
    // below: once they landed, a later phase failing carries no funding hazard.
    let mut onboard_done = false;

    let live: anyhow::Result<Readiness> = async {
        // ---- Declare and fund, in the plan's order (each skipped when already in place). ----
        execute_onboard(&registry, &provider, &plan, &mut onboard_outcome).await?;
        onboard_done = true;
        if !json {
            let mut out = io::stdout().lock();
            write_onboard(&mut out, &plan, &onboard_outcome, false)
                .context("failed to write the deposit result")?;
            onboard_reported = true;
        }

        // ---- Register (skipped only when *this* key is already bound *and*
        //      active; `registration` is `Some` iff a fresh registration is due —
        //      which includes a deregistered node whose binding still stands). ----
        if let Some((terms_hash, multiaddrs)) = &registration {
            if !json {
                println!("register:");
            }
            let outcome = register::submit_registration(
                &provider,
                &signer,
                &resolved.data_dir,
                registry_addr,
                resolved.chain_id,
                &args.region,
                multiaddrs,
                *terms_hash,
                false,
                &mut register_tx,
            )
            .await?;
            if !json {
                let mut out = io::stdout().lock();
                register::write_outcome(&mut out, &outcome, false)
                    .context("failed to write register result")?;
            }
            register_outcome = Some(outcome);
        } else {
            hline(
                json,
                "register: skipped (this node key already registered on-chain)",
            );
        }

        // ---- Readiness summary (read back on-chain state). ----
        read_readiness(&registry, operator).await
    }
    .await;

    // What registration submitted, defaulted multiaddrs included; on a run that
    // failed before submitting, what it chose. 0 when no registration was due,
    // as on the dry-run path.
    let multiaddr_count = register_outcome.as_ref().map_or_else(
        || registration.as_ref().map_or(0, |(_, m)| m.len()),
        |o| o.multiaddr_count,
    );
    let summary = |readiness: Option<&Readiness>| {
        build_summary(
            &pf,
            keys_generated,
            &plan,
            &onboard_outcome,
            register_outcome.as_ref(),
            false,
            readiness,
            Some(registration.is_some()),
            register_tx,
            &args.region,
            multiaddr_count,
        )
    };

    let readiness = match live {
        Ok(readiness) => readiness,
        Err(err) => {
            // The single partial-report site. In `--json` the summary carries
            // every landed hash (declare, approve, fund, register) with
            // `partial: true`; in human mode each phase already printed its own
            // result as it landed, so the only gap is a declare or fund that
            // failed before reaching its writer.
            //
            // The write is NOT `?`-ed: a broken stdout must never displace the
            // chain error, which is the whole payload here, and `println!` is
            // avoided because it *panics* on EPIPE (`decdn setup --json | head`
            // would otherwise abort instead of reporting).
            let write_result = if json {
                writeln!(io::stdout().lock(), "{}", summary(None))
            } else if onboard_reported {
                Ok(())
            } else {
                write_onboard(&mut io::stdout().lock(), &plan, &onboard_outcome, false)
            };
            if let Err(write_err) = write_result {
                eprintln!("warning: failed to write the partial setup report: {write_err}");
            }
            // The re-run guidance applies only when the declare or fund step
            // failed: a re-run while a `fund` is pending funds again. A later
            // phase failing after those landed carries no such hazard.
            if onboard_done {
                return Err(err);
            }
            return Err(err).context(onboard_resume_hint(&onboard_outcome));
        }
    };

    emit_readiness(json, &readiness, &args.region, multiaddr_count);
    // What the node has earned so far (#2598), when a daemon is up to answer
    // within a short deadline: a re-run of `setup` on a working node closes
    // with the figure. No daemon listening prints nothing; a daemon with an
    // empty ledger prints a zero figure; a daemon that answers with an error,
    // does not answer in time, or an admin address that does not resolve
    // prints the reason.
    let earnings = node::earned_so_far(config_path, &resolved.data_dir, EARNINGS_TIMEOUT).await;
    if json {
        let mut summary = summary(Some(&readiness));
        attach_earnings(&mut summary, &earnings);
        println!("{summary}");
    } else if let Some(line) = node::earned_so_far_line(&earnings) {
        println!("  {line}");
    }

    Ok(())
}

/// How long `setup`'s closing earnings read waits for the daemon. Short: the
/// daemon is usually not running during a first `setup`, and the line is a
/// courtesy, not a step.
const EARNINGS_TIMEOUT: Duration = Duration::from_secs(2);

/// Add the `earnings` key to the `--json` summary object: the
/// `admin_v1_earnings` response when a daemon answered, `{"error": …}` when
/// it answered with an error, else `null`.
fn attach_earnings(
    summary: &mut serde_json::Value,
    earnings: &Result<Option<decdn_common::admin::EarningsResponse>, String>,
) {
    if let serde_json::Value::Object(map) = summary {
        let value = match earnings {
            Ok(Some(resp)) => serde_json::to_value(resp).unwrap_or_else(
                |err| serde_json::json!({ "error": format!("failed to encode earnings: {err}") }),
            ),
            Ok(None) => serde_json::Value::Null,
            Err(reason) => serde_json::json!({ "error": reason }),
        };
        map.insert("earnings".to_owned(), value);
    }
}

/// Decide what to do about the key material before any signer load. Pure
/// (no I/O beyond the `exists()` results the caller passes in) so the
/// branching — clean-slate generate, partial-material error, custom-keystore
/// error — is unit-testable.
fn precheck_keys(
    node_present: bool,
    keystore_present: bool,
    keystore: &Path,
    default_keystore: &Path,
) -> anyhow::Result<KeyAction> {
    if node_present && keystore_present {
        return Ok(KeyAction::Present);
    }
    anyhow::ensure!(
        node_present == keystore_present,
        "partial key material (node key {}, eth keystore {}); resolve manually before setup — \
         restore the missing file, or run `decdn key-gen --force` to regenerate both",
        present_label(node_present),
        present_label(keystore_present),
    );
    // Both absent. `key-gen` writes the keystore to `<data_dir>/keystore.json`;
    // a custom `--keystore` path can't be auto-provisioned here.
    anyhow::ensure!(
        keystore == default_keystore,
        "no keys yet and a custom keystore path is set ({}); run `decdn key-gen` to create keys \
         at that path first, then re-run setup",
        keystore.display(),
    );
    Ok(KeyAction::Generate)
}

/// Whether the operator's on-chain binding calls for a fresh registration,
/// derived from the bound node id (`addressToNodeId`) and registry membership
/// (`getNodeByAddress.active`) against the local node key.
enum RegistrationStatus {
    /// The operator is bound to a *different*, non-zero node key than the local
    /// one. Setup refuses rather than silently overwrite that binding with a new
    /// key (which would strand the previously bound key).
    Divergent,
    /// This node key is already bound and registered; registration is skipped.
    AlreadyRegistered,
    /// A (re-)registration is due: the operator is unbound, or bound to this key
    /// but not registered. `deregisterNode` clears the registration yet leaves
    /// the address↔nodeId binding in place, so a deregistered node keeps its
    /// binding and still needs to re-register.
    Due,
}

/// Classify the operator's binding for the register-divergence guard. Pure over
/// the on-chain read so the same-node deregistered case is covered by unit
/// tests. A binding to a different, non-zero node id is `Divergent` regardless
/// of `registered`; the same node id is `AlreadyRegistered` only while it is
/// `registered`, and `Due` once it is not.
///
/// `registered` is registry membership, never `isActive`: a node registered
/// this epoch participates only from the next one, and a second
/// `registerNode` reverts `NodeAlreadyRegistered`.
fn registration_status(
    bound_node_id: B256,
    registered: bool,
    local_node_id: B256,
) -> RegistrationStatus {
    if bound_node_id != B256::ZERO && bound_node_id != local_node_id {
        return RegistrationStatus::Divergent;
    }
    if bound_node_id == local_node_id && registered {
        RegistrationStatus::AlreadyRegistered
    } else {
        RegistrationStatus::Due
    }
}

/// ADR 016 § Operator-terms acceptance for `setup`: read the network's
/// current terms hash and require the operator to accept it. Returns the hash to feed a due
/// registration.
async fn accept_current_terms<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    registry_addr: Address,
    accept_flag: bool,
) -> anyhow::Result<B256> {
    let hash = registry.currentTermsHash().call().await.with_context(|| {
        format!("failed to read currentTermsHash from the registry at {registry_addr}")
    })?;
    terms::ensure_accepted_async(hash, accept_flag).await?;
    Ok(hash)
}

/// The operator's bound node id and registry membership.
async fn read_registration<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
) -> anyhow::Result<(B256, bool)> {
    let ctx = || {
        format!(
            "failed to read the registration from {}",
            registry.address()
        )
    };
    let node_id = registry
        .addressToNodeId(operator)
        .call()
        .await
        .with_context(ctx)?;
    let registered = registry
        .getNodeByAddress(operator)
        .call()
        .await
        .with_context(ctx)?
        .active;
    Ok((node_id, registered))
}

/// On-chain registration state, read back for the readiness summary.
struct Readiness {
    /// Registry membership.
    registered: bool,
    /// Participates in the current epoch (`isActive`). A node registered with
    /// a deposit participates from the next epoch.
    participating: bool,
    /// The first epoch of the live run (`participatingSince`), or 0 with no
    /// live run: tells a run that starts next epoch from one that never
    /// joined.
    participating_since: u64,
    /// The projected deposit, in base units.
    deposit: U256,
    declared_mbps: U256,
    node_id: B256,
}

/// Read the operator's current registration state.
async fn read_readiness<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
) -> anyhow::Result<Readiness> {
    let ctx = || "failed to read the registry readiness state".to_string();
    let (node_id, registered) = read_registration(registry, operator).await?;
    let participating = registry.isActive(operator).call().await.with_context(ctx)?;
    let participating_since = registry
        .participatingSince(operator)
        .call()
        .await
        .with_context(ctx)?;
    let deposit = registry
        .projectedDeposit(operator)
        .call()
        .await
        .with_context(ctx)?;
    let declared_mbps = registry
        .declaredMbps(operator)
        .call()
        .await
        .with_context(ctx)?;
    Ok(Readiness {
        registered,
        participating,
        participating_since,
        deposit,
        declared_mbps,
        node_id,
    })
}

/// The capacity and deposit steps `setup` runs before registering.
struct OnboardPlan {
    /// The `declareMbps` step.
    declare: declare::Plan,
    /// The `fund` step. Its `amount` is the top-up toward `target` (0 when the
    /// deposit already covers it) and its `effective_mbps` is the capacity
    /// the declaration sets.
    fund: deposit::FundPlan,
    /// The deposit setup aims for: `epochs × effective_mbps × rate`.
    target: U256,
    /// Fund before declaring: the operator holds a live run, which accepts a
    /// raise only when the deposit covers one epoch of it, and the registry
    /// is not paused. Under a pause a raise reverts whatever the deposit, so
    /// the declaration goes first and fails before any TOKEN moves.
    fund_first: bool,
}

/// Transaction hashes from the declare and fund steps.
#[derive(Default)]
struct OnboardOutcome {
    declare: Option<B256>,
    fund: deposit::FundOutcome,
    /// The fund step ran before the declaration, as it does during a live
    /// run.
    fund_first: bool,
    /// In fund-first order, the declare step was reached: the top-up
    /// confirmed, or there was none. The declare-first order leaves it
    /// false, because there the declaration's own hash says what ran.
    declare_attempted: bool,
}

impl OnboardOutcome {
    /// Whether any transaction may have taken effect.
    const fn submitted(&self) -> bool {
        self.declare.is_some() || self.fund.submitted()
    }
}

/// The top-up toward `target` from a projected deposit of `deposit`: zero
/// when the deposit already covers it, which is what makes a re-run converge.
const fn top_up(target: U256, deposit: U256) -> U256 {
    target.saturating_sub(deposit)
}

/// Read chain state and plan the declare and fund steps.
async fn build_onboard_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    mbps: u64,
) -> anyhow::Result<OnboardPlan> {
    let declare = declare::build_plan(registry, operator, mbps).await?;
    let state = deposit::read_state(registry, operator).await?;
    let effective_mbps = declare.effective_mbps();
    let epochs = cli::DEFAULT_DEPOSIT_EPOCHS;
    let target = deposit::epochs_burn(epochs, effective_mbps, state.rate)
        .with_context(|| format!("{epochs} epochs × {effective_mbps} Mbps × rate overflows"))?;
    let paused = if declare.run_floor.is_zero() {
        false
    } else {
        registry.paused().call().await.with_context(|| {
            format!(
                "failed to read paused from the registry at {}",
                registry.address()
            )
        })?
    };
    let fund_first = fund_first(&declare, paused);
    Ok(OnboardPlan {
        declare,
        fund: deposit::FundPlan {
            operator,
            payer: operator,
            registry: *registry.address(),
            amount: top_up(target, state.deposit),
            epochs: Some(epochs),
            state: deposit::DepositState {
                effective_mbps,
                ..state
            },
        },
        target,
        fund_first,
    })
}

/// Whether the top-up goes before the declaration: during a live run
/// (`run_floor` is non-zero), unless the registry is `paused`. See
/// [`OnboardPlan::fund_first`].
fn fund_first(declare: &declare::Plan, paused: bool) -> bool {
    !declare.run_floor.is_zero() && !paused
}

/// Declare (when the capacity differs) and fund the top-up (when there is
/// one), in the order [`OnboardPlan::fund_first`] gives. With no live run the
/// declaration lands first, so a `fund` that joins takes the new capacity.
/// During a live run the top-up lands first: the registry accepts a raise
/// only when the deposit covers one epoch of it.
/// `outcome` is caller-owned so a partial sequence survives the error.
async fn execute_onboard<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    provider: P,
    plan: &OnboardPlan,
    outcome: &mut OnboardOutcome,
) -> anyhow::Result<()> {
    let fund_first = plan.fund_first;
    outcome.fund_first = fund_first;
    if !fund_first {
        declare::execute(registry, &plan.declare, &mut outcome.declare).await?;
    }
    if plan.fund.amount > U256::ZERO {
        deposit::execute_fund(registry, provider, &plan.fund, &mut outcome.fund).await?;
    }
    if fund_first {
        outcome.declare_attempted = true;
        declare::execute(registry, &plan.declare, &mut outcome.declare).await?;
    }
    Ok(())
}

/// Human-mode report of the declare and fund steps, reusing the primitives'
/// writers.
fn write_onboard(
    w: &mut impl io::Write,
    plan: &OnboardPlan,
    outcome: &OnboardOutcome,
    dry_run: bool,
) -> io::Result<()> {
    writeln!(w, "declare{}:", if dry_run { " (dry-run)" } else { "" })?;
    declare::write_plan(w, &plan.declare, false, outcome.declare, dry_run)?;
    writeln!(w, "deposit{}:", if dry_run { " (dry-run)" } else { "" })?;
    writeln!(w, "target_deposit_base={}", plan.target)?;
    deposit::write_fund_plan(w, &plan.fund, false, &outcome.fund, dry_run)
}

/// Guidance attached to a failed declare or fund step, naming the latest step
/// that may have taken effect, in the order the steps ran.
fn onboard_resume_hint(outcome: &OnboardOutcome) -> String {
    if outcome.fund_first {
        return fund_first_resume_hint(outcome);
    }
    match outcome.declare {
        Some(tx) if !outcome.fund.submitted() => format!(
            "declareMbps tx {tx:#x} may have taken effect: it was submitted, and if the error \
             below is a receipt-fetch timeout rather than a revert its outcome is still \
             unknown. No fund is recorded as having taken effect, but if the cause below says \
             a send's outcome is unknown, one may have been broadcast: check this signer's \
             pending and mined transactions and `projectedDeposit`. Do NOT re-run until \
             {tx:#x} has settled. A re-run then skips the declaration and tops up the deposit."
        ),
        _ => deposit::fund_resume_hint(&outcome.fund),
    }
}

/// [`onboard_resume_hint`] for the fund-first order of a live run. The declare
/// step runs only once the top-up has confirmed, so a fund hash with an
/// attempted declaration is a fund that landed. A declaration with no
/// recorded hash may still have been broadcast: the send records none when
/// its outcome is unknown.
fn fund_first_resume_hint(outcome: &OnboardOutcome) -> String {
    let landed_fund = |tx: B256| format!("fund tx {tx:#x} confirmed before the declaration. ");
    match (outcome.declare, outcome.fund.fund) {
        (Some(tx), fund) => format!(
            "{}declareMbps tx {tx:#x} may have taken effect: it was submitted, and if the error \
             below is a receipt-fetch timeout rather than a revert its outcome is still unknown. \
             Do NOT re-run until {tx:#x} has settled. A re-run then skips what landed.",
            fund.map_or_else(String::new, landed_fund)
        ),
        (None, fund) if outcome.declare_attempted => format!(
            "{}No declareMbps is recorded as having taken effect, but if the cause below says a \
             send's outcome is unknown, one may have been broadcast: check this signer's pending \
             and mined transactions and `declaredMbps`. Once nothing is pending, a re-run tops \
             up only what is missing and declares.",
            fund.map_or_else(String::new, landed_fund)
        ),
        (None, _) => format!(
            "{} The declaration was not sent: during a run the deposit is topped up first.",
            deposit::fund_resume_hint(&outcome.fund)
        ),
    }
}

/// A keys-absent dry run can't decrypt a keystore (none exists yet), so it
/// reads only the operator-independent figures (the floor a join takes and
/// the live rate) through a read-only provider and reports what *would*
/// run. A clean slate always registers, so it also checks the registration
/// multiaddrs against the on-chain size ceiling, as the live run does, from
/// `external`, the `network.external_addrs` list `run` already parsed (`None`
/// when `--multiaddr` is given).
/// On a pull-through node it also prints the buyer-USDC row: the keys do not
/// exist yet, so the row reports a wallet that holds nothing, without a chain
/// read.
async fn dry_run_without_keys(
    resolved: &chain_ctx::Resolved,
    loaded: &chain_ctx::LoadedConfig,
    registry_addr: Address,
    mbps: u64,
    explicit_multiaddrs: &[String],
    external: Option<Vec<std::net::SocketAddr>>,
    json: bool,
) -> anyhow::Result<()> {
    let provider =
        ProviderBuilder::new().connect_http(resolved.rpc_url.parse().with_context(|| {
            // An rpc_url secret commonly lives in the path/query (Infura/Alchemy
            // keys), which userinfo redaction wouldn't scrub — so hide the value
            // entirely, matching `config validate`'s `<redacted> (N chars)`.
            format!(
                "rpc_url is not a valid URL (<redacted>, {} chars)",
                resolved.rpc_url.len()
            )
        })?);
    let registry = OperatorRegistry::new(registry_addr, &provider);
    let min_declared = registry
        .minDeclaredMbps()
        .call()
        .await
        .context("failed to read minDeclaredMbps (RPC reachable?)")?;
    let k = registry.k().call().await.context("failed to read k")?;
    let token = registry
        .token()
        .call()
        .await
        .context("failed to read token")?;
    let total_supply = Erc20::new(token, &provider)
        .totalSupply()
        .call()
        .await
        .with_context(|| format!("failed to read totalSupply from {token}"))?;
    let rate = deposit::live_rate(k, total_supply)
        .with_context(|| format!("k {k} × totalSupply {total_supply} overflows"))?;
    // A fresh address holds no run, so it pays for `max(mbps, minDeclaredMbps)`.
    let effective_mbps = U256::from(mbps).max(min_declared);
    let epochs = cli::DEFAULT_DEPOSIT_EPOCHS;
    let target = deposit::epochs_burn(epochs, effective_mbps, rate)
        .with_context(|| format!("{epochs} epochs × {effective_mbps} Mbps × rate overflows"))?;
    let multiaddrs = register::registration_multiaddrs(explicit_multiaddrs, loaded, external)?;
    register::ensure_multiaddrs_fit(&registry, registry_addr, &multiaddrs).await?;
    let buyer_usdc = keyless_buyer_usdc(buyer_usdc_plan(&loaded.file));
    if json {
        let value = serde_json::json!({
            "dry_run": true,
            "keys_generated": false,
            "would_generate_keys": true,
            "preflight": {
                "buyer_usdc": buyer_usdc_json(buyer_usdc.as_ref()),
            },
            "mbps": mbps,
            "effective_mbps": effective_mbps.to_string(),
            "epochs": epochs,
            "rate_base": rate.to_string(),
            "target_deposit_base": target.to_string(),
        });
        println!("{value}");
    } else {
        if let Some(buyer) = &buyer_usdc {
            println!("pre-flight checks:");
            check_line(
                json,
                "buyer_usdc",
                buyer.status(),
                &buyer_usdc_detail(buyer, None, usdc_faucet(resolved.chain_id)),
            );
        }
        println!("deposit (dry-run, no keys yet):");
        println!("  mbps={mbps}");
        println!("  effective_mbps={effective_mbps}");
        println!("  epochs={epochs}");
        println!("  rate_base={rate}");
        println!("  target_deposit_base={target}");
        println!("note: run setup without --dry-run to generate keys and submit");
    }
    Ok(())
}

/// Print one human-readable line, suppressed in `--json` mode.
fn hline(json: bool, line: &str) {
    if !json {
        println!("{line}");
    }
}

/// `Ok`/`Fail` from a boolean predicate (for the binary checks).
const fn status(ok: bool) -> CheckStatus {
    if ok {
        CheckStatus::Ok
    } else {
        CheckStatus::Fail
    }
}

/// Print an indented `  <label>: ok|WARN|FAIL (detail)` pre-flight line (human
/// mode). `WARN` renders distinctly from `ok` so a non-verified-but-tolerated
/// check (an undetermined clock) isn't mistaken for a pass.
fn check_line(json: bool, label: &str, status: CheckStatus, detail: &str) {
    if json {
        return;
    }
    let mark = status.mark();
    if detail.is_empty() {
        println!("  {label}: {mark}");
    } else {
        println!("  {label}: {mark} ({detail})");
    }
}

/// `present`/`absent` label for the partial-key-material error.
const fn present_label(present: bool) -> &'static str {
    if present { "present" } else { "absent" }
}

/// Human-readable clock-skew detail.
fn clock_detail(skew: Option<i64>) -> String {
    match skew {
        Some(s) => format!("local clock offset {s}s vs reference"),
        None => "reference time unavailable — could not verify, proceeding".to_string(),
    }
}

/// Decide the buyer-USDC row from the config, as `decdn-node` resolves it:
/// pull-through by the daemon's role rule, the working deposit, and the
/// `PaymentPool` the node buys on, the first pool of the first
/// `[[blockchain.payment_chains]]` entry. A value the daemon refuses to start
/// with settles the row as a config error.
fn buyer_usdc_plan(file: &decdn_common::config::FileConfig) -> BuyerUsdcPlan {
    if !chain_ctx::pull_through(file) {
        return BuyerUsdcPlan::Off;
    }
    let working_deposit = chain_ctx::buyer_working_deposit_micro_usdc(file);
    let config_error = |reason: String| {
        BuyerUsdcPlan::Settled(BuyerUsdc {
            working_deposit,
            balance: BuyerBalance::ConfigError(reason),
        })
    };
    if working_deposit == 0 {
        return config_error("blockchain.buyer_working_deposit_micro_usdc must be > 0".to_owned());
    }
    let Some((chain, raw)) = chain_ctx::payment_chains(file)
        .iter()
        .find_map(|chain| chain.payment_pools.first().map(|raw| (chain, raw)))
    else {
        return config_error(
            "no [[blockchain.payment_chains]] entry names a payment pool".to_owned(),
        );
    };
    let Some(rpc_url) = chain.rpc_url.clone() else {
        return config_error(
            "the [[blockchain.payment_chains]] entry of the node's buyer pool sets no rpc_url"
                .to_owned(),
        );
    };
    match chain_ctx::parse_nonzero_address(raw, "payment_pools") {
        Ok(pool) => BuyerUsdcPlan::Read {
            working_deposit,
            pool,
            rpc_url,
        },
        Err(err) => config_error(sanitize_err_chain(&err)),
    }
}

/// The keyless dry run's buyer-USDC row: no wallet yet, so no chain read.
fn keyless_buyer_usdc(plan: BuyerUsdcPlan) -> Option<BuyerUsdc> {
    match plan {
        BuyerUsdcPlan::Off => None,
        BuyerUsdcPlan::Settled(row) => Some(row),
        BuyerUsdcPlan::Read {
            working_deposit, ..
        } => Some(BuyerUsdc {
            working_deposit,
            balance: BuyerBalance::NoWallet,
        }),
    }
}

/// Read `operator`'s USDC in micro-USDC. The token is `PaymentPool.usdc()`, as
/// the node's own buyer path reads it. A failure comes back as a redacted
/// reason for the row rather than an abort: the row never blocks.
async fn read_wallet_usdc<P: Provider>(
    provider: &P,
    pool: Address,
    operator: Address,
) -> Result<u64, String> {
    async {
        let token = PaymentPool::new(pool, provider)
            .usdc()
            .call()
            .await
            .with_context(|| format!("failed to read PaymentPool.usdc() at {pool}"))?;
        let balance = Erc20::new(token, provider)
            .balanceOf(operator)
            .call()
            .await
            .with_context(|| format!("failed to read the USDC balance from {token}"))?;
        anyhow::Ok(balance.saturating_to::<u64>())
    }
    .await
    .map_err(|err| sanitize_err_chain(&err))
}

/// The known chain's USDC faucet, for the buyer-USDC row's funding pointer.
fn usdc_faucet(chain_id: u64) -> Option<&'static str> {
    known_chains::by_chain_id(chain_id).and_then(|chain| chain.usdc_faucet)
}

/// Human-readable buyer-USDC detail: the working deposit and the balance; on a
/// shortfall, what it costs the node and where to fund it; with no balance,
/// why and what to do. `operator` is `None` on the keyless dry run, before the
/// wallet exists.
fn buyer_usdc_detail(buyer: &BuyerUsdc, operator: Option<Address>, faucet: Option<&str>) -> String {
    let deposit = format!(
        "pull-through on: working deposit {} USDC",
        format_usdc(buyer.working_deposit)
    );
    let balance = match &buyer.balance {
        BuyerBalance::Read(balance) => format_usdc(*balance),
        BuyerBalance::NoWallet => "nothing (no keys yet)".to_owned(),
        BuyerBalance::ConfigError(reason) => {
            return format!("{deposit}; {reason}: decdn-node refuses to start until it is fixed");
        }
        BuyerBalance::ReadError(reason) => {
            return format!(
                "{deposit}; could not read the wallet's USDC ({reason}); re-run setup, or read \
                 `decdn node status` once the node runs"
            );
        }
    };
    let shortfall = match buyer.shortfall() {
        Some(0) | None => return format!("{deposit}, hold {balance}"),
        Some(shortfall) => shortfall,
    };
    let to = operator.map_or_else(
        || "the operator address once keys exist (`decdn whoami`'s `eth address:` line)".to_owned(),
        |operator| format!("{operator:#x}"),
    );
    let faucet = faucet.map_or_else(String::new, |faucet| format!(" (faucet: {faucet})"));
    format!(
        "{deposit}, hold {balance}, short {} — opening the pool the node's cache-miss pulls pay \
         from escrows the full deposit (a pool already open draws only refills; `decdn pool \
         list --config <node config>` lists it); send USDC to {to}{faucet}",
        format_usdc(shortfall),
    )
}

/// The `preflight.buyer_usdc` `--json` value: `null` when pull-through
/// resolves off. Otherwise `state` is `covered`, `short`, `no_wallet` (the
/// keyless dry run: no read, zero balance), `config_error` or `read_error`;
/// `ok` is `state == "covered"`; the balance and shortfall are `null` and
/// `error` carries the reason for the two error states.
fn buyer_usdc_json(buyer: Option<&BuyerUsdc>) -> serde_json::Value {
    let Some(buyer) = buyer else {
        return serde_json::Value::Null;
    };
    let balance = match buyer.balance {
        BuyerBalance::Read(balance) => Some(balance),
        BuyerBalance::NoWallet => Some(0),
        BuyerBalance::ConfigError(_) | BuyerBalance::ReadError(_) => None,
    };
    serde_json::json!({
        "state": buyer.state(),
        "working_deposit_micro_usdc": buyer.working_deposit,
        "balance_micro_usdc": balance,
        "shortfall_micro_usdc": buyer.shortfall(),
        "ok": buyer.status() == CheckStatus::Ok,
        "error": buyer.error(),
    })
}

/// Measure local-vs-reference clock skew (local − reference, seconds) using the
/// RFC 7231 `Date` header of an HTTP response from the RPC host. Best-effort:
/// returns `None` if no trusted `Date` could be read (the check then renders
/// `WARN` rather than blocking onboarding). Avoids a new NTP dependency.
async fn measure_clock_skew(rpc_url: &str) -> Option<i64> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .ok()?;
    // HEAD first; fall back to GET for servers that reject HEAD. Either way the
    // standard `Date` response header is what we read — non-2xx is fine.
    let date = match fetch_date_header(&client, rpc_url, true).await {
        Some(d) => d,
        None => fetch_date_header(&client, rpc_url, false).await?,
    };
    let reference = parse_http_date(&date)?;
    let local = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    let local = i64::try_from(local).unwrap_or(i64::MAX);
    Some(local - reference)
}

/// Issue a single HEAD/GET and return the `Date` header value, if present.
async fn fetch_date_header(client: &reqwest::Client, url: &str, head: bool) -> Option<String> {
    let req = if head {
        client.head(url)
    } else {
        client.get(url)
    };
    let resp = req.send().await.ok()?;
    resp.headers()
        .get(reqwest::header::DATE)?
        .to_str()
        .ok()
        .map(str::to_string)
}

/// Parse an RFC 9110 HTTP date (IMF-fixdate, RFC 850 or asctime) to a Unix
/// timestamp (seconds). Returns `None` for anything `httpdate` rejects: a
/// zone other than `GMT`, a weekday that does not match the date, an invalid
/// calendar day, a leap second, or a year outside 1970..=9999.
fn parse_http_date(s: &str) -> Option<i64> {
    let at = httpdate::parse_http_date(s).ok()?;
    let secs = at.duration_since(UNIX_EPOCH).ok()?.as_secs();
    i64::try_from(secs).ok()
}

/// The confirmation question for the planned deposit. Pure so its wording is
/// testable.
fn confirm_prompt(plan: &OnboardPlan) -> String {
    let target = plan.target;
    let effective = plan.fund.state.effective_mbps;
    let epochs = plan.fund.epochs.unwrap_or(cli::DEFAULT_DEPOSIT_EPOCHS);
    if plan.fund.amount == U256::ZERO {
        // The deposit already covers the target (e.g. `node deposit fund` was
        // run by hand): `declareMbps` and/or `registerNode` may still submit.
        format!(
            "Deposit already covers the target of {target} base units ({epochs} epochs at \
             {effective} Mbps); proceed with on-chain setup (declare and/or register, as \
             needed)? [y/N] "
        )
    } else {
        format!(
            "Fund the deposit with {} base units (target {target}: {epochs} epochs at {effective} \
             Mbps) and complete on-chain setup (declare + register, as needed)? [y/N] ",
            plan.fund.amount,
        )
    }
}

/// Prompt `[y/N]` for the deposit submission. Returns `false` on EOF / a
/// non-affirmative answer, and reads stdin unconditionally so a piped answer
/// (`echo y | decdn setup …`) is honored regardless of whether stdout is a TTY;
/// `--yes` remains the documented fully non-interactive path.
fn confirm(plan: &OnboardPlan) -> io::Result<bool> {
    print!("{}", confirm_prompt(plan));
    io::stdout().flush()?;
    let mut line = String::new();
    if io::stdin().read_line(&mut line)? == 0 {
        return Ok(false);
    }
    Ok(matches!(line.trim(), "y" | "Y" | "yes" | "Yes" | "YES"))
}

/// Print the readiness summary (human mode). The on-chain subset
/// reachable without a running daemon (registration, participation, deposit,
/// declared capacity, node id) plus the region/multiaddrs as submitted.
fn emit_readiness(json: bool, r: &Readiness, region: &str, multiaddrs: usize) {
    if json {
        return;
    }
    println!("readiness:");
    println!("  registered={}", r.registered);
    println!("  participating={}", r.participating);
    println!("  participating_since={}", r.participating_since);
    println!("  deposit_base={}", r.deposit);
    println!("  declared_mbps={}", r.declared_mbps);
    println!("  node_id={:#x}", r.node_id);
    println!("  region={region}");
    println!("  multiaddrs={multiaddrs}");
}

/// Build the single aggregated `--json` summary object. Pure (returns the
/// `Value`) so the output contract — the `register` skipped/submitted
/// discriminant, the `clock_skew_secs: null` warn signal — is unit-testable.
#[allow(clippy::too_many_arguments)]
fn build_summary(
    pf: &Preflight,
    keys_generated: bool,
    plan: &OnboardPlan,
    onboard_outcome: &OnboardOutcome,
    register_outcome: Option<&register::RegisterOutcome>,
    dry_run: bool,
    // `None` when a live phase failed before the readiness read-back; the
    // object is then flagged `partial` rather than being a different shape.
    readiness: Option<&Readiness>,
    // Whether a fresh registration was owed at all. Distinguishes "skipped
    // because this key is already registered" from "owed but never completed".
    // `None` on the dry-run path, which returns before due-ness is determined.
    register_due: Option<bool>,
    // A `registerNode` that was broadcast but whose outcome is unresolved. Only
    // ever `Some` alongside `register_outcome: None` — a resolved registration
    // reports its hash through the outcome instead.
    register_tx: Option<B256>,
    region: &str,
    multiaddrs: usize,
) -> serde_json::Value {
    let tx_hex = |h: Option<B256>| h.map(|v| format!("{v:#x}"));
    serde_json::json!({
        "dry_run": dry_run,
        "preflight": {
            "rpc_chain_id": pf.rpc_chain_id,
            "signing_chain_id": pf.signing_chain_id,
            "chain_id_ok": pf.chain_id_ok(),
            "clock_skew_secs": pf.clock_skew,
            "clock_ok": !pf.clock_status().blocks(),
            "token_balance_base": pf.token_balance.to_string(),
            "token_ok": pf.token_ok(),
            "native_balance_wei": pf.native_balance.to_string(),
            "native_gas_needed_wei": pf.gas_needed.to_string(),
            "native_ok": pf.native_ok(),
            "buyer_usdc": buyer_usdc_json(pf.buyer_usdc.as_ref()),
        },
        "keys_generated": keys_generated,
        "declare": {
            "old_mbps": plan.declare.old_mbps.to_string(),
            "new_mbps": plan.declare.new_mbps.to_string(),
            "needs_declare": plan.declare.needs_declare(),
            "declare_tx": tx_hex(onboard_outcome.declare),
        },
        "deposit": {
            "epochs": plan.fund.epochs,
            "effective_mbps": plan.fund.state.effective_mbps.to_string(),
            "rate_base": plan.fund.state.rate.to_string(),
            "target_deposit_base": plan.target.to_string(),
            "deposit_before_base": plan.fund.state.deposit.to_string(),
            "amount_base": plan.fund.amount.to_string(),
            "approve_tx": tx_hex(onboard_outcome.fund.approve),
            "fund_tx": tx_hex(onboard_outcome.fund.fund),
        },
        "submitted": onboard_outcome.submitted()
            || register_outcome.is_some_and(|o| o.tx.is_some())
            || register_tx.is_some(),
        // `skipped` alone cannot distinguish three states: not due, not reached,
        // and attempted-and-failed. `due` disambiguates — `skipped: true, due: true` is a
        // registration that was owed and did not complete — and `tx` carries the
        // hash when one was broadcast without a readable receipt, which is the
        // case where the operator most needs it.
        "register": match register_outcome {
            Some(o) => serde_json::json!({
                "skipped": false,
                "due": true,
                "submitted": o.tx.is_some(),
                "tx": tx_hex(o.tx),
                "node_id": format!("{:#x}", o.node_id),
            }),
            None => serde_json::json!({
                "skipped": true,
                "due": register_due,
                "tx": tx_hex(register_tx),
            }),
        },
        // `null` on the partial-failure path, where the run never reached the
        // read-back. `partial` below is the flag a consumer should branch on.
        "readiness": match readiness {
            Some(r) => serde_json::json!({
                "registered": r.registered,
                "participating": r.participating,
                "participating_since": r.participating_since,
                "deposit_base": r.deposit.to_string(),
                "declared_mbps": r.declared_mbps.to_string(),
                "node_id": format!("{:#x}", r.node_id),
                "region": region,
                "multiaddrs": multiaddrs,
            }),
            None => serde_json::Value::Null,
        },
        // True when a live phase failed part-way: the transaction fields above
        // record what landed, and the process exits non-zero. Emitting the SAME
        // object shape on both paths is deliberate — a `--json` consumer parses
        // one schema and branches on this flag, rather than having to recognise
        // a differently-shaped error object (#1355 review).
        "partial": readiness.is_none(),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
