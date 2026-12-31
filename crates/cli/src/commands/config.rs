//! `decdn config init` and `decdn config validate` — manage the deCDN
//! node TOML config file from the operator side.

use anyhow::Context;
use decdn_common::{cli, config};

use crate::known_chains;

/// Validate a configuration and print a resolved summary.
///
/// Runs the daemon's resolver against the same TOML + CLI + env-var
/// inputs `decdn-node run` would use, then prints the result. Does not
/// bind any ports, does not connect to the JSON-RPC endpoint, and does
/// not open the cache. Does touch the filesystem to verify the config
/// itself: reads the TOML, and stats / opens the configured
/// `blockchain.eth_keystore` for readability (the resolver rejects
/// missing paths, directories, and broken symlinks at this point so
/// the daemon doesn't fail later in startup).
pub fn config_validate(
    config_path: Option<&std::path::Path>,
    args: &cli::ConfigValidateArgs,
) -> anyhow::Result<()> {
    let (resolved, notices) = config::resolve_config(config_path, &args.run)?;
    let source = effective_source(config_path, cli::common::default_config_path)?;
    let mut stdout = std::io::stdout().lock();
    write_validate_summary(&mut stdout, source.as_deref(), &resolved, &notices)
        .map_err(|e| anyhow::anyhow!("failed to write summary: {e}"))
}

/// Resolve the config source actually consulted. When `--config` is omitted,
/// the default path is auto-loaded only if present, so report the file that
/// `resolve_config` will actually read — not just the explicit flag.
///
/// Uses `try_exists` rather than `exists`: a permission error on the default
/// path must be surfaced, not silently reported as "no config file" — the
/// whole point of `validate` is telling the operator what the node sees.
pub fn effective_source(
    config_path: Option<&std::path::Path>,
    default: impl FnOnce() -> Option<std::path::PathBuf>,
) -> anyhow::Result<Option<std::path::PathBuf>> {
    if let Some(p) = config_path {
        return Ok(Some(p.to_path_buf()));
    }
    let Some(default) = default() else {
        return Ok(None);
    };
    match default.try_exists() {
        Ok(true) => Ok(Some(default)),
        Ok(false) => Ok(None),
        Err(e) => Err(anyhow::anyhow!(
            "cannot determine whether default config {} exists: {e}",
            default.display()
        )),
    }
}

/// Render the validation summary. Separated from [`config_validate`] so tests
/// can capture the output into a buffer and assert on the printed contract —
/// in particular that `rpc_url` and `otlp_endpoint` values never appear.
// Linear "print each resolved config field" flow sitting right at the 100-line
// boundary; splitting the writeln! sequence across helpers would obscure the
// field-by-field narrative more than the length does.
#[allow(clippy::too_many_lines)]
pub fn write_validate_summary<W: std::io::Write>(
    w: &mut W,
    source: Option<&std::path::Path>,
    resolved: &config::ResolvedConfig,
    notices: &[config::ConfigNotice],
) -> std::io::Result<()> {
    writeln!(w, "config valid")?;
    match source {
        Some(path) => writeln!(w, "  source:                   {}", path.display())?,
        None => writeln!(
            w,
            "  source:                   (defaults + env only, no config file)"
        )?,
    }
    writeln!(
        w,
        "  data_dir:                 {}",
        resolved.identity.data_dir.display()
    )?;
    if let Some(region) = &resolved.identity.region {
        writeln!(w, "  region:                   {region}")?;
    }
    writeln!(
        w,
        "  bind_port:                {}",
        resolved.network.bind_port
    )?;
    // One line per configured relay; nothing when the list is empty (the node
    // then falls back to the n0 default relays). Relay URLs can carry
    // `user:pass@` userinfo, so redact it (host stays visible) — the same
    // treatment pkarr_url gets below, and the reason rpc_url/otlp_endpoint are
    // fully hidden in this same summary (#862).
    for relay in &resolved.network.relay_urls {
        writeln!(
            w,
            "  relay_url:                {}",
            decdn_common::redact::redact_userinfo(relay)
        )?;
    }
    // One line per configured external address; nothing when unset.
    for addr in &resolved.network.external_addrs {
        writeln!(w, "  external_addr:            {addr}")?;
    }
    // Operator-configurable discovery (#818); nothing printed when unset (the
    // node then uses the n0 pkarr/DNS default). A pkarr_url is an infra relay
    // endpoint — pkarr authenticates by the Ed25519-signed packet, not a URL
    // token — so its credentials, if any, are normally `user:pass@` userinfo.
    // Redact that (host stays visible for diagnostics) rather than fully hiding
    // it like rpc_url/otlp_endpoint, whose secret commonly lives in the path or
    // query. Caveat: `redact_userinfo` does NOT scrub a path/query secret, so a
    // nonstandard relay that put one there would still print it — acceptable
    // given pkarr's auth model and that relays themselves redact userinfo
    // above. dns_origin is a plain domain. Peer entries (id/relay/addrs) are
    // not echoed (verbose) — only the count.
    let discovery = &resolved.network.discovery;
    if let Some(pkarr) = &discovery.pkarr_url {
        writeln!(
            w,
            "  discovery.pkarr_url:      {}",
            decdn_common::redact::redact_userinfo(pkarr)
        )?;
    }
    if let Some(origin) = &discovery.dns_origin {
        writeln!(w, "  discovery.dns_origin:     {origin}")?;
    }
    if !discovery.peers.is_empty() {
        writeln!(w, "  discovery.peers:          {}", discovery.peers.len())?;
    }
    writeln!(
        w,
        "  rpc_url:                  <redacted> ({} chars)",
        resolved.blockchain.rpc_url.len()
    )?;
    writeln!(
        w,
        "  eth_keystore:             {}",
        resolved.blockchain.eth_keystore.display()
    )?;
    writeln!(
        w,
        "  chain_id:                 {}",
        resolved.blockchain.chain_id
    )?;
    for chain in &resolved.blockchain.payment_chains {
        writeln!(
            w,
            "  payment_chain {}:      rpc_url <redacted> ({} chars)",
            chain.chain_id,
            chain.rpc_url.len()
        )?;
        for pool in &chain.payment_pools {
            writeln!(w, "    payment_pool:           {pool}")?;
        }
    }
    writeln!(
        w,
        "  cctp_sweep_receiver_address: {}",
        resolved
            .blockchain
            .cctp_sweep_receiver_address
            .as_deref()
            .unwrap_or("(unset — `decdn node receive-sweeps` needs it)")
    )?;
    writeln!(
        w,
        "  operator_registry_address: {}",
        resolved.blockchain.operator_registry_address
    )?;
    writeln!(
        w,
        "  origin_assignment_address: {}",
        resolved
            .blockchain
            .origin_assignment_address
            .as_deref()
            .unwrap_or("(unset — origin directory empty: pull-through gate and FIND_VALUE fallback find no origins)")
    )?;
    writeln!(
        w,
        "  publisher_registry_address: {}",
        resolved
            .blockchain
            .publisher_registry_address
            .as_deref()
            .unwrap_or("(unset — origin directory empty: pull-through gate and FIND_VALUE fallback find no origins)")
    )?;
    writeln!(
        w,
        "  content_blacklist_address: {}",
        resolved
            .blockchain
            .content_blacklist_address
            .as_deref()
            .unwrap_or("(unset — REQUIRED: the node refuses to start without it)")
    )?;
    writeln!(
        w,
        "  content_blacklist_poll_interval_sec: {}",
        resolved.blockchain.content_blacklist_poll_interval_sec
    )?;
    writeln!(
        w,
        "  chain_staleness_grace_sec: {}",
        resolved.blockchain.chain_staleness_grace_sec
    )?;
    writeln!(
        w,
        "  rpc_watchdog_interval_sec: {}",
        resolved.blockchain.rpc_watchdog_interval_sec
    )?;
    writeln!(
        w,
        "  receipt_poll_interval_ms: {}",
        resolved.blockchain.receipt_poll_interval_ms
    )?;
    writeln!(
        w,
        "  redeem_threshold_micro_usdc: {}",
        resolved.blockchain.redeem_threshold_micro_usdc
    )?;
    writeln!(
        w,
        "  redeem_interval_secs: {}",
        resolved.blockchain.redeem_interval_secs
    )?;
    writeln!(
        w,
        "  buyer_working_deposit_micro_usdc: {}",
        resolved.blockchain.buyer_working_deposit_micro_usdc
    )?;
    writeln!(
        w,
        "  buyer_max_approve: {}",
        resolved.blockchain.buyer_max_approve
    )?;
    writeln!(
        w,
        "  pool_min_remaining_deposit_micro_usdc: {}",
        resolved.blockchain.pool_min_remaining_deposit_micro_usdc
    )?;
    writeln!(
        w,
        "  deposit_warn_epochs: {}",
        resolved.blockchain.deposit_warn_epochs
    )?;
    writeln!(
        w,
        "  cache_dir:                {}",
        resolved.cache.cache_dir.display()
    )?;
    writeln!(
        w,
        "  cache_size_mb:            {}",
        resolved.cache.cache_size_mb
    )?;
    writeln!(
        w,
        "  max_blob_size_mb:         {}",
        resolved.cache.max_blob_size_mb
    )?;
    match resolved.cache.max_rate_per_mb {
        0 => writeln!(w, "  max_rate_per_mb:          unlimited (buyer)")?,
        n => writeln!(w, "  max_rate_per_mb:          {n} (buyer ceiling)")?,
    }
    match resolved.cache.gc_interval_sec {
        0 => writeln!(w, "  gc_interval_sec:          disabled")?,
        n => writeln!(w, "  gc_interval_sec:          {n}")?,
    }
    match resolved.cache.fs_rescan_interval_sec {
        0 => writeln!(
            w,
            "  fs_rescan_interval_sec:   disabled (startup + reload only)"
        )?,
        n => writeln!(w, "  fs_rescan_interval_sec:   {n}")?,
    }
    writeln!(
        w,
        "  eviction:                 high_water_pct={}, target_pct={}, per_sweep_budget={}, tick_secs={}",
        resolved.cache.eviction_high_water_pct,
        resolved.cache.eviction_target_pct,
        resolved.cache.eviction_per_sweep_budget,
        resolved.cache.eviction_tick_secs
    )?;
    if resolved.cache.node_to_node_pull_through_enabled {
        writeln!(
            w,
            "  node_to_node_pull:        enabled (open_fanout={}, pull_timeout_sec={}, stall_window_sec={}, min_throughput_bps={})",
            resolved.cache.node_pull_open_fanout,
            resolved.cache.node_pull_timeout_sec,
            resolved.cache.node_pull_stall_window_sec,
            resolved.cache.node_pull_min_throughput_bps
        )?;
    } else if resolved.cache.origins.is_empty() {
        writeln!(w, "  node_to_node_pull:        disabled")?;
    } else {
        writeln!(w, "  node_to_node_pull:        disabled (origin node)")?;
    }
    // The pull's stall window and throughput floor also bound each read of this
    // node's own origins (ADR 037), with node-to-node pull off or on.
    if !resolved.cache.origins.is_empty() {
        let window = resolved.cache.node_pull_stall_window_sec;
        match resolved.cache.node_pull_min_throughput_bps {
            0 => writeln!(
                w,
                "  origin_read_budget:       unbounded (stall_window_sec={window}, min_throughput_bps=0)"
            )?,
            floor => writeln!(
                w,
                "  origin_read_budget:       stall_window_sec={window} plus the read size at min_throughput_bps={floor}"
            )?,
        }
    }
    if resolved.cache.relay_foreign_namespaces {
        writeln!(w, "  relay_foreign_namespaces: true")?;
    } else {
        writeln!(w, "  relay_foreign_namespaces: false (origin-only node)")?;
    }
    writeln!(
        w,
        "  rate_per_mb:              {}",
        resolved.payment.rate_per_mb
    )?;
    if !resolved.payment.free_peers.is_empty() {
        writeln!(
            w,
            "  free_peers:               {} (quoted zero)",
            resolved.payment.free_peers.len()
        )?;
    }
    writeln!(
        w,
        "  log_level:                {}",
        resolved.observability.log_level
    )?;
    writeln!(
        w,
        "  metrics_port:             {}",
        resolved.observability.metrics_port
    )?;
    writeln!(
        w,
        "  metrics_bind:             {}",
        resolved.observability.metrics_bind
    )?;
    match resolved.observability.admin_port {
        Some(p) => writeln!(w, "  admin_port:               {p}")?,
        None => writeln!(w, "  admin_port:               disabled")?,
    }
    // otlp_endpoint URLs commonly carry bearer tokens or API keys in the
    // path or query, so redact like rpc_url.
    if let Some(otlp) = &resolved.observability.otlp_endpoint {
        writeln!(
            w,
            "  otlp_endpoint:            <redacted> ({} chars)",
            otlp.len()
        )?;
    }
    // Surface the kill-switch / rate-limit knobs of the otherwise-silent
    // sections — the throttles an operator most needs to confirm, not every
    // field. All numeric/bool/bind-addr, so no secret-redaction concern.
    writeln!(
        w,
        "  security.max_concurrent_handlers: {}",
        resolved.security.max_concurrent_handlers
    )?;
    writeln!(
        w,
        "  dht.per_peer_rate_per_sec: {}",
        resolved.dht.per_peer_rate_per_sec
    )?;
    writeln!(
        w,
        "  serve.per_peer_rate_per_sec: {}",
        resolved.serve.per_peer_rate_per_sec
    )?;
    // Counts, not contents. An operator running `config validate` after adding a
    // takedown wants confirmation the entries were accepted — and a zero here is
    // the tell that a `[content]` section landed in the wrong file. Printing the
    // hashes themselves would put the subject of a legal order into terminal
    // scrollback and any CI log that captures it.
    writeln!(
        w,
        "  content.denied_hashes:    {}",
        resolved.content.denied_hashes.len()
    )?;
    writeln!(
        w,
        "  content.regions:          {}",
        resolved.content.regions.len()
    )?;
    write_notices(w, notices)
}

/// Render the resolve-time notices under the field summary, one line each.
///
/// The config still resolved — a notice never fails validation — so these sit
/// below the summary rather than replacing it, and the leading `config valid`
/// line stands. They go to the same writer as the summary, not to stderr,
/// because `config validate` exists to tell an operator what the node sees and
/// a notice is part of that answer.
fn write_notices<W: std::io::Write>(
    w: &mut W,
    notices: &[config::ConfigNotice],
) -> std::io::Result<()> {
    if notices.is_empty() {
        return Ok(());
    }
    writeln!(w, "notices ({}):", notices.len())?;
    for notice in notices {
        let level = match notice.level {
            config::ConfigNoticeLevel::Warn => "warning",
            config::ConfigNoticeLevel::Info => "info",
        };
        writeln!(w, "  - {level}: {}: {}", notice.field, notice.message)?;
    }
    Ok(())
}

/// The config shape `config init` writes, implied by the role flags (#1772).
///
/// Role is implied by `--origin`, not a separate flag: presence of an origin
/// backend IS the role signal, exactly mirroring the runtime's role-derived
/// `cache.relay_foreign_namespaces` and `cache.node_to_node_pull_through_enabled`
/// defaults — so the generated config and the resolver agree by construction. `--client` is a distinct role, not the
/// absence of the others: a consumer that fetches and pays, with none of the
/// serving sections.
#[derive(Debug)]
pub enum Role {
    /// No role flag: a serving node with no origin backend — relays foreign
    /// namespaces for pay and fills its misses from peers
    /// (`relay_foreign_namespaces` and `node_to_node_pull_through_enabled`
    /// derive to `true`).
    Relay,
    /// `--origin <URL>`: a serving node with an active `[cache.origin]`
    /// backend (`relay_foreign_namespaces` and
    /// `node_to_node_pull_through_enabled` derive to `false`, origin-only).
    Origin(OriginSpec),
    /// `--client`: a fetch-only consumer — identity + chain coordinates,
    /// none of the cache/origin/serving sections.
    Client,
}

/// The `[cache.origin]` backend `--origin` asked for, one variant per
/// `OriginConfig` kind. Each spelling of the flag value maps to exactly one:
/// `http(s)://` → [`OriginSpec::Http`], `file:///` → [`OriginSpec::Fs`],
/// `s3` / `s3://<bucket>` → [`OriginSpec::S3`].
#[derive(Debug)]
pub enum OriginSpec {
    /// HTTP(S) pull-through base URL.
    Http(decdn_config_types::OriginUrl),
    /// Local filesystem root (from a `file:///` URL).
    Fs(std::path::PathBuf),
    /// S3-compatible origin. `bucket` is `None` for the bare `s3` spelling —
    /// the emitted block then carries a placeholder bucket to edit.
    S3 {
        /// The bucket named in `s3://<bucket>`, or `None` for the bare `s3`
        /// spelling.
        bucket: Option<String>,
    },
}

/// Map the `config init` role flags to a [`Role`]. `--origin` and `--client`
/// are mutually exclusive at the clap layer (`conflicts_with`).
fn resolve_role(args: &cli::ConfigInitArgs) -> anyhow::Result<Role> {
    if args.client {
        return Ok(Role::Client);
    }
    match args.origin.as_deref() {
        Some(raw) => Ok(Role::Origin(parse_origin_spec(raw)?)),
        None => Ok(Role::Relay),
    }
}

/// Parse the `--origin` flag value into an [`OriginSpec`].
///
/// Every accepted value is validated through the same guard the daemon's
/// config resolver applies to that origin kind — `parse_origin_url` for http,
/// `validate_s3_bucket_name` for a named bucket — so a value `config init`
/// accepts cannot fail resolution. The S3 key `prefix` stays a commented key
/// (its validation and normalization live in the resolver alone), so an
/// `s3://bucket/prefix` spelling is rejected rather than half-supported.
fn parse_origin_spec(raw: &str) -> anyhow::Result<OriginSpec> {
    if raw == "s3" {
        return Ok(OriginSpec::S3 { bucket: None });
    }
    // The raw value is not echoed on a parse failure: an unparseable origin
    // string can still carry `user:pass@` userinfo, and the redaction helpers
    // only work on values that parsed.
    let url = url::Url::parse(raw).context(
        "invalid --origin value (expected an http(s):// or file:/// URL, `s3`, or s3://<bucket>)",
    )?;
    match url.scheme() {
        "http" | "https" => Ok(OriginSpec::Http(decdn_config_types::parse_origin_url(raw)?)),
        "file" => {
            // `to_file_path` rejects a remote host (`file://host/path`) and
            // percent-decodes the path; the result is absolute by construction.
            let path = url.to_file_path().map_err(|()| {
                anyhow::anyhow!(
                    "--origin file:// URL must name a local absolute path \
                     (file:///var/lib/decdn/origin)"
                )
            })?;
            Ok(OriginSpec::Fs(path))
        }
        "s3" => {
            let bucket = url
                .host_str()
                .ok_or_else(|| anyhow::anyhow!("--origin s3:// URL must name a bucket"))?
                .to_string();
            decdn_common::config::validate_s3_bucket_name(&bucket)
                .with_context(|| format!("invalid --origin s3 bucket `{bucket}`"))?;
            anyhow::ensure!(
                url.path().is_empty() || url.path() == "/",
                "--origin s3://<bucket> takes no key prefix; set the commented `prefix` key \
                 in the generated [cache.origin] section instead"
            );
            Ok(OriginSpec::S3 {
                bucket: Some(bucket),
            })
        }
        other => anyhow::bail!(
            "unsupported --origin scheme {other:?}: pass an http(s):// or file:/// URL, `s3`, \
             or s3://<bucket>"
        ),
    }
}

/// Write `contents` to the config file `output` owner-only: on unix the file
/// is mode 0600, an overwritten one included, and each directory created for
/// it is mode 0700. The file is the home of a provider `rpc_url`, which can
/// carry an API key.
fn write_private_config(output: &std::path::Path, contents: &[u8]) -> anyhow::Result<()> {
    if let Some(parent) = output.parent() {
        let mut dirs = std::fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            dirs.mode(0o700);
        }
        dirs.create(parent)
            .map_err(|e| anyhow::anyhow!("failed to create directory {}: {e}", parent.display()))?;
    }
    let write_err = |e: std::io::Error| {
        anyhow::anyhow!("failed to write config file {}: {e}", output.display())
    };
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options.open(output).map_err(write_err)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(write_err)?;
    }
    std::io::Write::write_all(&mut file, contents).map_err(write_err)
}

/// Write a default TOML configuration file.
pub fn config_init(args: &cli::ConfigInitArgs) -> anyhow::Result<()> {
    let output = args
        .output
        .as_deref()
        .map(cli::common::expand_tilde)
        .or_else(cli::default_config_path)
        .ok_or_else(|| anyhow::anyhow!("cannot determine config path: home dir not found"))?;

    if output.exists() && !args.force {
        anyhow::bail!(
            "config file already exists at {}; use --force to overwrite",
            output.display()
        );
    }

    let role = resolve_role(args)?;
    let chain = known_chains::resolve(args.chain.as_deref())?;
    let contents = render_config(chain, &role)?;

    write_private_config(&output, contents.as_bytes())?;

    let role_word = match &role {
        Role::Relay => "relay-node",
        Role::Origin(_) => "origin-node",
        Role::Client => "client",
    };
    // A client's keystore lives in the client-scoped data dir, not `key-gen`'s
    // node-shaped default.
    let key_gen = match &role {
        Role::Client => "decdn key-gen --output-dir ~/.decdn/client",
        Role::Relay | Role::Origin(_) => "decdn key-gen",
    };
    match chain {
        Some(c) => println!(
            "wrote {} {role_word} config to {} (run `{key_gen}` to create the keystore)",
            c.label,
            output.display()
        ),
        None => println!(
            "wrote blank {role_word} config template to {}",
            output.display()
        ),
    }
    if let Role::Origin(spec) = &role {
        let backend = match spec {
            OriginSpec::Http(url) => decdn_config_types::redact_for_log(url.as_url()),
            OriginSpec::Fs(path) => format!("fs {}", path.display()),
            OriginSpec::S3 { bucket: Some(b) } => format!("s3 bucket {b}"),
            OriginSpec::S3 { bucket: None } => {
                "s3 (edit the MUST-EDIT bucket in [cache.origin])".to_string()
            }
        };
        println!(
            "origin backend: {backend} — cache.relay_foreign_namespaces and \
             cache.node_to_node_pull_through_enabled derive to false (origin-only)"
        );
    }
    Ok(())
}

/// Render the config `config init` writes for the selected chain and role.
///
/// Chain `None` starts from the blank template; `Some(chain)` bakes that
/// chain's id, RPC, and manifest contract addresses into the `[blockchain]`
/// section — so the file runs out of the box once a keystore exists. The role
/// then picks the shape: [`Role::Client`] uses the trimmed [`CLIENT_CONFIG`]
/// template, [`Role::Origin`] additionally activates a `[cache.origin]` block,
/// and [`Role::Relay`] leaves the node template as-is.
fn render_config(chain: Option<&known_chains::KnownChain>, role: &Role) -> anyhow::Result<String> {
    if let Role::Client = role {
        let Some(chain) = chain else {
            return Ok(CLIENT_CONFIG.to_string());
        };
        let filled = render_client_blockchain_section(chain)?;
        // The client template ends with `[blockchain]`, so the splice runs to EOF.
        return splice_section(CLIENT_CONFIG, &filled, "\n[blockchain]\n", None);
    }
    let base = match chain {
        None => DEFAULT_CONFIG.to_string(),
        Some(chain) => {
            let filled = render_blockchain_section(chain)?;
            splice_section(
                DEFAULT_CONFIG,
                &filled,
                "\n[blockchain]\n",
                Some("\n[cache]\n"),
            )?
        }
    };
    match role {
        Role::Origin(spec) => insert_origin_block(&base, spec),
        Role::Relay | Role::Client => Ok(base),
    }
}

/// Build the filled `[blockchain]` section for a known chain: the governance
/// keys, then one `[[blockchain.payment_chains]]` table per payment chain.
fn render_blockchain_section(chain: &known_chains::KnownChain) -> anyhow::Result<String> {
    let a = chain.addresses()?;
    Ok(format!(
        "[blockchain]\n\
         # Baked in for {label} (governance chain {chain_id}) from the shipped\n\
         # deployment manifests (contracts/deployments/). Ready to run as-is;\n\
         # `eth_keystore` defaults to <data_dir>/keystore.json — create it with\n\
         # `decdn key-gen`. Point each `rpc_url` at your own provider for production.\n\
         rpc_url = \"{rpc}\"\n\
         chain_id = {chain_id}\n\
         # eth_keystore = \"~/.decdn/keystore.json\"   # defaults to <data_dir>/keystore.json\n\
         # --- Governance contracts (from deployments/{chain_id}.json) ---\n\
         operator_registry_address       = \"{operator_registry}\"\n\
         content_blacklist_address   = \"{content_blacklist}\"\n\
         origin_assignment_address   = \"{origin_assignment}\"\n\
         publisher_registry_address  = \"{publisher_registry}\"\n\
         cctp_sweep_receiver_address = \"{cctp_sweep_receiver}\"\n\
         cctp_iris_url               = \"{iris}\"\n\
         # Optional tuning knobs (economics, poll intervals) are commented in the\n\
         # blank template — see `decdn config init --chain none`.\n\
         {payment}\n",
        label = chain.label,
        chain_id = chain.chain_id,
        rpc = chain.public_rpc,
        operator_registry = a.operator_registry,
        content_blacklist = a.content_blacklist,
        origin_assignment = a.origin_assignment,
        publisher_registry = a.publisher_registry,
        cctp_sweep_receiver = a.cctp_sweep_receiver,
        iris = chain.cctp_iris_url,
        payment = render_payment_chains(chain)?,
    ))
}

/// The `[[blockchain.payment_chains]]` tables of a known chain, one per
/// payment manifest. Array tables close the `[blockchain]` table, so every
/// caller places them after the last plain `[blockchain]` key.
fn render_payment_chains(chain: &known_chains::KnownChain) -> anyhow::Result<String> {
    Ok(chain
        .payment_chains()?
        .iter()
        .map(|payment| {
            let pools = payment
                .payment_pools
                .iter()
                .map(|pool| format!("\"{pool}\""))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "\n# --- Payment chain: {label} (from deployments/{chain_id}-payment.json) ---\n\
                 [[blockchain.payment_chains]]\n\
                 rpc_url = \"{rpc}\"\n\
                 chain_id = {chain_id}\n\
                 payment_pools = [{pools}]\n",
                label = payment.label,
                chain_id = payment.chain_id,
                rpc = payment.public_rpc,
            )
        })
        .collect::<Vec<_>>()
        .concat())
}

/// Build the filled `[blockchain]` section for the client shape of a known
/// chain. The client consumes `eth_keystore`, the buyer knobs, the payment
/// chains and `operator_registry_address` (the registry it discovers nodes from
/// and the domain every answer signs under); the other governance contract
/// addresses are daemon/operator keys the client ignores, kept active so the
/// same file also passes `decdn config validate` (whose resolver requires
/// `content_blacklist_address`).
fn render_client_blockchain_section(chain: &known_chains::KnownChain) -> anyhow::Result<String> {
    let a = chain.addresses()?;
    Ok(format!(
        "[blockchain]\n\
         # Baked in for {label} (governance chain {chain_id}) from the shipped\n\
         # deployment manifests (contracts/deployments/). The client pays on the\n\
         # payment chains below and discovers and verifies nodes through\n\
         # OperatorRegistry; the other governance contract addresses are\n\
         # daemon/operator keys it ignores, kept active so this file also passes\n\
         # `decdn config validate`. Ready to fetch as-is once the keystore exists\n\
         # (`decdn key-gen --output-dir ~/.decdn/client`) and holds USDC. Point each\n\
         # `rpc_url` at your own provider for production.\n\
         rpc_url = \"{rpc}\"\n\
         chain_id = {chain_id}\n\
         # eth_keystore = \"~/.decdn/client/keystore.json\"   # defaults to <data_dir>/keystore.json\n\
         # buyer_working_deposit_micro_usdc = 10000000  # deposit when OPENING a pool and refill target; must be > 0; keep it at least 1.25 times (a node's refundable floor + the price of one chunk); default 10 USDC\n\
         # buyer_max_approve = false          # exact deposit-sized USDC approvals (client default); true opts into an unlimited standing approval\n\
         # --- Node registry and signing domain ---\n\
         operator_registry_address       = \"{operator_registry}\"\n\
         # --- Daemon/operator addresses (ignored by the client) ---\n\
         content_blacklist_address   = \"{content_blacklist}\"\n\
         origin_assignment_address   = \"{origin_assignment}\"\n\
         publisher_registry_address  = \"{publisher_registry}\"\n\
         cctp_sweep_receiver_address = \"{cctp_sweep_receiver}\"\n\
         {payment}",
        label = chain.label,
        chain_id = chain.chain_id,
        rpc = chain.public_rpc,
        operator_registry = a.operator_registry,
        content_blacklist = a.content_blacklist,
        origin_assignment = a.origin_assignment,
        publisher_registry = a.publisher_registry,
        cctp_sweep_receiver = a.cctp_sweep_receiver,
        payment = render_payment_chains(chain)?,
    ))
}

/// Replace one top-level section of a template with a filled block.
///
/// The section runs from `start_header` to `end_header` — or to the end of the
/// template when `end_header` is `None` (for a template whose spliced section
/// is last). The needed headers are guaranteed present by the template guard
/// tests; a missing marker is a hard error rather than a silent mis-splice.
fn splice_section(
    template: &str,
    filled: &str,
    start_header: &str,
    end_header: Option<&str>,
) -> anyhow::Result<String> {
    let start = template
        .find(start_header)
        .map(|i| i + 1)
        .with_context(|| {
            format!(
                "template is missing the {} section header",
                start_header.trim()
            )
        })?;
    let rest = template
        .get(start..)
        .context("template section slice out of bounds")?;
    let end = match end_header {
        Some(header) => {
            let rel = rest.find(header).map(|i| i + 1).with_context(|| {
                format!(
                    "template is missing the {} section header after {}",
                    header.trim(),
                    start_header.trim()
                )
            })?;
            start + rel
        }
        None => template.len(),
    };
    let head = template
        .get(..start)
        .context("template head slice out of bounds")?;
    let tail = template
        .get(end..)
        .context("template tail slice out of bounds")?;
    Ok(format!("{head}{filled}{tail}"))
}

/// Splice the active `[cache.origin]` block `--origin <URL>` asked for into a
/// rendered node config, at the end of its `[cache]` section — immediately
/// before the `[payment]` header.
///
/// Everything between the `[cache]` header and `[payment]` in the template is
/// comments, so the last active header above the insertion point is `[cache]`
/// itself. That placement is why the commented `relay_foreign_namespaces`
/// override line sits *above* the `[cache.origin]` header: uncommented in
/// place it lands in `[cache]`, where the key belongs — below the header it
/// would parse as an unknown `[cache.origin]` field and fail resolution.
fn insert_origin_block(template: &str, spec: &OriginSpec) -> anyhow::Result<String> {
    let at = template
        .find("\n[payment]\n")
        .map(|i| i + 1)
        .context("rendered config is missing the [payment] section header")?;
    let head = template
        .get(..at)
        .context("rendered config head slice out of bounds")?;
    let tail = template
        .get(at..)
        .context("rendered config tail slice out of bounds")?;
    let backend = match spec {
        // `url` came through `parse_origin_url`, whose normalization
        // percent-encodes characters that could break out of a TOML basic
        // string.
        OriginSpec::Http(url) => format!(
            "[cache.origin]\n\
             kind = \"http\"\n\
             url = \"{url}\"\n\
             namespaces = []                          # MUST-EDIT: list the namespace ids this root serves\n"
        ),
        OriginSpec::Fs(path) => {
            let path = path
                .to_str()
                .context("--origin file:// path is not valid UTF-8, so it cannot be written to a TOML config")?;
            format!(
                "[cache.origin]\n\
                 kind = \"fs\"\n\
                 path = {}\n\
                 namespaces = []                          # MUST-EDIT: list the namespace ids this root serves\n",
                toml_basic_string(path)?
            )
        }
        OriginSpec::S3 { bucket } => {
            let (bucket_line, edit_note) = match bucket {
                Some(b) => (format!("bucket = {}", toml_basic_string(b)?), ""),
                None => (
                    "bucket = \"your-origin-bucket\"    # MUST-EDIT: your bucket name".to_string(),
                    " Edit the MUST-EDIT bucket, then",
                ),
            };
            format!(
                "# S3-compatible origin (AWS S3 / Cloudflare R2 / Backblaze B2 / MinIO).{edit_note}\n\
                 # confirm `region`; for non-AWS providers uncomment `endpoint_url` (and\n\
                 # `path_style = true` for MinIO). Credentials default to the AWS chain\n\
                 # (env / ~/.aws / IAM role) — uncomment [cache.origin.credentials] to override.\n\
                 [cache.origin]\n\
                 kind = \"s3\"\n\
                 {bucket_line}\n\
                 region = \"us-east-1\"                      # required even with a custom endpoint_url (SigV4 signing)\n\
                 namespaces = []                            # MUST-EDIT: list the namespace ids this root serves\n\
                 # endpoint_url = \"https://<accountid>.r2.cloudflarestorage.com\"  # for R2/B2/MinIO; omit for AWS\n\
                 # path_style = true                         # required true for MinIO\n\
                 # prefix = \"blobs/\"                         # optional key prefix; keys are {{prefix}}<path> and {{prefix}}.decdn/<hh>/<hash>.meta\n\
                 # [cache.origin.credentials]\n\
                 # source = \"default-chain\"                  # or \"static\" with access_key_id = \"...\" and secret_access_key = \"...\"\n"
            )
        }
    };
    let block = format!(
        "# --- Origin backend (written by `decdn config init --origin`) ---\n\
         # An active origin backend makes this an ORIGIN node: the runtime derives\n\
         # relay_foreign_namespaces = false (serve own namespaces only) and\n\
         # node_to_node_pull_through_enabled = false (buy no misses from peers).\n\
         # Uncomment a line to override its derived value — set true to also relay\n\
         # foreign content for pay, or to fill misses from peers, while running an\n\
         # origin backend.\n\
         # relay_foreign_namespaces = false\n\
         # node_to_node_pull_through_enabled = false\n\
         {backend}\
         \n"
    );
    Ok(format!("{head}{block}{tail}"))
}

/// Quote a value as a TOML basic string, escaping `\` and `"`.
///
/// Needed for values that did not come through `parse_origin_url`'s
/// percent-encoding — a filesystem path or a bucket name — where a quote or
/// backslash in the value would otherwise break out of the emitted string.
/// Control characters (which TOML basic strings also forbid) are rejected
/// rather than escaped: none has a legitimate place in a path or bucket name.
fn toml_basic_string(value: &str) -> anyhow::Result<String> {
    anyhow::ensure!(
        !value.chars().any(char::is_control),
        "value contains a control character, which cannot be written to a TOML config"
    );
    Ok(format!(
        "\"{}\"",
        value.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}

/// Trimmed TOML template `decdn config init --client` writes.
///
/// A client is a fetch-only consumer (`decdn get`): it
/// needs an identity, chain coordinates, and USDC to deposit — none of the
/// cache/origin/serving sections a `decdn-node` daemon reads. The
/// `client_config_template_is_trimmed_and_parses` guard keeps this template
/// parsing against the live `FileConfig` schema with only the `[identity]`
/// and `[blockchain]` sections present.
const CLIENT_CONFIG: &str = r#"# deCDN client configuration — fetch-only consumer.
# A client fetches and pays (`decdn get`); it needs an
# identity, chain coordinates, and USDC to deposit. The cache/origin/serving
# sections a `decdn-node` daemon reads do not apply and are omitted.
# CLI flags override values in this file.

[identity]
# data_dir = "~/.decdn/client"       # holds the eth keystore and the buyer pool store

[blockchain]
# rpc_url = ""                       # REQUIRED: governance-chain JSON-RPC URL
# chain_id = 421614                  # governance-chain EIP-712 chain id; default Arbitrum Sepolia
# eth_keystore = "~/.decdn/client/keystore.json"   # defaults to <data_dir>/keystore.json; create with `decdn key-gen --output-dir ~/.decdn/client`
# buyer_working_deposit_micro_usdc = 10000000  # deposit when OPENING a pool and refill target; must be > 0; keep it at least 1.25 times (a node's refundable floor + the price of one chunk); default 10 USDC
# buyer_max_approve = false          # exact deposit-sized USDC approvals (client default); true opts into an unlimited standing approval
# One table per payment chain, after every other [blockchain] key. The client
# opens its pool on a listed PaymentPool; the token is the pool's own usdc().
# [[blockchain.payment_chains]]
# rpc_url = ""                       # REQUIRED: payment-chain JSON-RPC URL
# chain_id = 84532                   # REQUIRED: payment-chain EIP-155 id
# payment_pools = [""]               # REQUIRED: one or more 0x-prefixed PaymentPool addresses

# [self_update]
# check = true                       # once a day, print a notice when a newer signed release exists; `decdn self-update` applies it
"#;

/// Default TOML config file content, written by `decdn config init`.
///
/// This is the **canonical, fully-commented node config template** — the one
/// place that enumerates every section and knob. There is no hand-maintained
/// sample config beside it: `config init` (role flags + `--chain` presets) is
/// the single source of a valid config. The one other hand-maintained copy
/// (the e2e `render_config` template) is not derived from it, so CI guards
/// against drift instead:
///
/// - `default_config_template_parses_with_every_section` — this template
///   parses under `deny_unknown_fields` (no stale/typo'd section headers) and
///   carries a header for *every* top-level `FileConfig` section, so adding a
///   schema section without surfacing it here fails CI.
/// - `render_config_emits_parseable_toml` (in `decdn_e2e`) — the e2e template
///   parses as valid TOML and spot-checks the daemon-critical keys.
///
/// When adding a config knob, update this template first — the
/// `default_config_template_covers_every_wired_field` guard below enforces
/// field-level coverage for the daemon-config sections.
const DEFAULT_CONFIG: &str = r#"# deCDN node configuration
# CLI flags override values in this file.

[identity]
# data_dir = "~/.decdn"
# region = "US"

[network]
# bind_port = 4433
# Multiple relays give redundancy/failover; the node logs whether a relay connected
# after bring-up but never fails on it (iroh retries in the background).
# relay_urls = ["https://relay-a.example.", "https://relay-b.example."]
# Public IP:port addresses where peers reach this node through a port forward or a
# load balancer (IPv6 in brackets). The node publishes each one. `decdn setup` and
# `decdn node register` register them when no --multiaddr is given; when they do,
# a bad entry stops the command. A ${VAR} in an entry expands from the environment
# of whatever reads it: the daemon's, or the shell that runs `decdn`. Restart to apply.
# external_addrs = ["<public-ip>:4433"]
# Operator-configurable address discovery (#818). Absent => n0-hosted pkarr/DNS.
# Present => the node drops the n0 discovery leg and uses only what is set here.
# [network.discovery]
# pkarr_url = "https://pkarr.example./"      # publish this node's signed address record here
# dns_origin = "discovery.example."          # resolve peers via DNS TXT under this origin
# Static peer address book (fully offline; keyed by NodeId — 64-char lowercase hex):
# [network.discovery.peers.0000000000000000000000000000000000000000000000000000000000000000]
# relay_url = "https://relay.example./"
# addrs = ["203.0.113.4:4433"]

[blockchain]
# rpc_url = ""                       # REQUIRED: governance-chain JSON-RPC URL
# eth_keystore = "~/.decdn/keystore.json"
# operator_registry_address = ""        # REQUIRED: 0x-prefixed hex; also the EIP-712 verifyingContract of stream and attestation signatures (ADR 005)
# origin_assignment_address = ""     # OPTIONAL: 0x-prefixed hex; `decdn publish assign` target, the chain-backed origin directory for cache-miss pull-through fallback (ADR 022), and what `decdn get` and `decdn gateway` read to ask a namespace's origins once no node serves (ADR 012).
# publisher_registry_address = ""    # OPTIONAL: 0x-prefixed hex; `decdn publish namespace create` target (#1029).
# content_blacklist_address = ""     # REQUIRED: 0x-prefixed hex; deployed ContentBlacklist (ADR 011/031). Absent => startup fails before any ALPN accepts; the zero address is rejected (it is a fail-open compliance trap).
# content_blacklist_poll_interval_sec = 300  # blacklist mutation-ledger poll cadence (ADR 011); 1 to 300; default 300s
# chain_staleness_grace_sec = 1800   # stop serving after this long without a successful chain read (ADR 011); guards deny-set/pool/signer-cap staleness; must be > 0; set large to opt out; default 1800s
# chain_id = 421614                  # governance-chain EIP-712 chain id (stream, attestation, bind-node and pointer signatures); default Arbitrum Sepolia
# rpc_watchdog_interval_sec = 30     # 0 disables the connectivity watchdog
# receipt_poll_interval_ms = 7000    # pending-tx receipt polling cadence (#1011); default 7000ms, min 250ms (lower for a local anvil)
# get_logs_max_block_span = 10000    # max blocks per eth_getLogs request of the CLI's chain scans (`decdn receipt settle`, `decdn node earnings --address`); set to your RPC provider's range limit; default 10000, must be > 0
# redeem_threshold_micro_usdc = 50000            # seller redeems accrued vouchers on-chain at this µUSDC balance (#327); default 0.05 USDC
# redeem_max_vouchers_per_tx = 300  # max vouchers per redeemMany tx; the redeemer chunks a sweep to stay under the block gas limit (default 300)
# redeem_interval_secs = 300                      # redeemer self-tick sweep cadence, the backstop beside the per-voucher hints (#327/#751); default 300s, must be > 0
# buyer_working_deposit_micro_usdc = 10000000    # deposit when OPENING a pool and refill target on reuse or mid-transfer shortfall; must be > 0; default 10 USDC
# buyer_max_approve = true                       # unlimited USDC approval for PaymentPool (#744); node default true, decdn client default false (exact deposit-sized approval); set true on the client to opt into unlimited
# pool_min_remaining_deposit_micro_usdc = 1000000 # refundable floor M the node keeps in reserve on a pool it serves (ADR 003 § Pool solvency and the refundable floor `M`); default 1 USDC
# deposit_warn_epochs = 4            # warn (and see decdn_operator_deposit_epochs_remaining) when the OperatorRegistry deposit pays fewer epochs than this; 0 turns the warning off; default 4
# CLI-only [blockchain] keys — consumed by the CLI, NOT the daemon.
# They live here because [blockchain] denies unknown fields and a node's node.toml is
# shared with the CLI, so a config that drives them must still pass `config validate`.
# cctp_sweep_receiver_address = ""   # governance-chain CctpSweepReceiver; `decdn node receive-sweeps` submits attested sweeps to it
# cctp_iris_url = ""                 # Circle CCTP attestation service base URL for `decdn node receive-sweeps` (https://iris-api-sandbox.circle.com on testnets, https://iris-api.circle.com on mainnet)
# Payment chains: one table per chain, after every other [blockchain] key (at
# least one; no pool twice). Settlement token = each pool's own usdc().
# [[blockchain.payment_chains]]
# rpc_url = ""                       # REQUIRED: payment-chain JSON-RPC URL
# chain_id = 84532                   # REQUIRED: payment-chain EIP-155 id (voucher and capability domains)
# payment_pools = [""]               # REQUIRED: one or more 0x-prefixed PaymentPool addresses
# redeem_idle_floor_micro_usdc = 20000  # a lane with no voucher for half a redeem interval redeems at this µUSDC, below the threshold; size it above this chain's gas for one lane plus one tx; past a fixed count of idle lanes below it, the node gives up the lowest never-redeemed claims; default 0.02 USDC, must be > 0

[cache]
# cache_dir = "~/.decdn/cache"
# cache_size_mb = 102400                  # UPPER bound on the cache; the eviction driver clamps it down to keep disk_headroom_mb free on the volume (#1930). Set it large to let free disk size the cache.
# disk_headroom_mb = 8192                  # free disk (MiB) the eviction driver keeps unused on the cache_dir volume, defended against ANY process (#1930); default 8 GiB. A value below 2 GiB, 0 included, keeps 2 GiB: below that the node stores nothing and refuses cache misses
# max_blob_size_mb = 51200             # cap on the bytes of one blob held (an own-origin blob over it streams the rest from the origin unstored; a pull-through serves any offset while the bytes held fit); unset => 50 GB capped to cache_size_mb. Must be <= cache_size_mb; 0 = unlimited
# max_rate_per_mb = 0                      # buyer-side per-MB rate ceiling for paid cache-miss pulls (USDC base units); 0 = unlimited (#1375). Refuses a provider quote above the lower of this and the rate the candidate quoted at discovery, before paying. A buyer-side ceiling only; the node never bounds its own sell rate
# pinned_hashes = []                       # blob hashes (hex) exempted from LRU eviction (#276)
# user_agent = "decdn-node/<version>"      # User-Agent on HTTP origin pull-through (#435); default embeds the crate version
# Pull-through origin (singular). Mutually exclusive with the plural [[cache.origins]] form below.
# Empty => no origin; the node serves only cached content.
# [cache.origin]
# kind = "http"
# url = "https://origin.example/"
# namespaces = [1]                         # REQUIRED on every origin: the namespace ids this origin serves (positive integers)
# Or a local filesystem origin rooted at {path}:
# [cache.origin]
# kind = "fs"
# path = "/var/lib/decdn/origin"
# namespaces = [1]
# Or an S3-compatible origin (AWS S3 / Cloudflare R2 / Backblaze B2 / MinIO):
# [cache.origin]
# kind = "s3"
# bucket = "decdn-blobs"
# region = "us-east-1"                      # required even with a custom endpoint_url (SigV4 signing)
# namespaces = [1]
# endpoint_url = "https://<accountid>.r2.cloudflarestorage.com"  # for R2/B2/MinIO; omit for AWS
# path_style = true                         # required true for MinIO; AWS/R2 default to virtual-hosted-style
# prefix = "blobs/"                         # optional key prefix; keys are {prefix}<path> and {prefix}.decdn/<hh>/<hash>.meta
# [cache.origin.credentials]               # omit entirely to use the AWS default credential chain (env / ~/.aws / IAM role)
# source = "default-chain"                  # or "static" with access_key_id = "..." and secret_access_key = "..."
# Multi-origin fallback (#284), tried in order on a miss. [cache.origin] and [[cache.origins]] reload with `decdn node reload` (no restart):
# [[cache.origins]]
# kind = "http"
# url = "https://primary.example/"
# namespaces = [1, 2]
# Origin pull-through retry policy (#285); restart-required.
# [cache.origin_retry]
# max_retries = 3
# Circuit breakers (#963), two per origin: one for the reads of a fill, in front of the retry loop,
# and one for presence reads; restart-required. Each works the same way: after
# failure_threshold consecutive origin-unavailable failures it trips OPEN and fast-fails
# its reads for cooldown_ms, then admits half_open_max_calls trial pulls. Structurally
# identical to [cache.origin_retry]. Set enabled = false (or failure_threshold = 0) to opt out.
# [cache.circuit_breaker]
# enabled = true
# failure_threshold = 5
# cooldown_ms = 30000
# half_open_max_calls = 1
# NOTE: the keys below belong to [cache], NOT to the [cache.origin_retry] table
# above — uncomment this header along with them or TOML will nest them wrongly.
# [cache]
# gc_interval_sec = 300                    # iroh-blobs GC sweep cadence; 0 disables (#518). NOTE: the eviction driver only drops GC protection, so with 0 it can never reclaim disk and cache_size_mb is unenforceable (#1173)
# fs_rescan_interval_sec = 60              # re-walk the fs origin + re-check pins into the origin-held index, so a file dropped into the origin becomes open-answerable and DHT-announced within one interval (#1130); 0 disables the timer (startup and `decdn node reload` still rescan)
# origin_probe_ttl_sec = 15                # TTL for a memoised positive live-origin probe answer; a hash absent from the fs/pins index falls back to a .meta header read against the http/s3 origin, a present answer cached this long (#1130 pt3)
# origin_probe_negative_ttl_sec = 2        # TTL for a memoised negative (absent) live-origin probe answer; short on purpose so a stale absent cannot hide newly-available own content for long (#1130 pt3)
# origin_probe_fault_ttl_sec = 5           # TTL for a memoised fault (backend outage) live-origin probe answer; the memo is per hash, so this collapses one hash's repeats rather than a namespace's load. Must satisfy origin_probe_negative_ttl_sec <= this <= origin_probe_ttl_sec: patient enough to beat the negative TTL on a retried hash, eager enough that a recovered origin stops refusing clients soon (#1130 pt3, #1789 item 6)
# origin_probe_timeout_ms = 2000           # ceiling on one live .meta walk of the origin roots; on timeout the node does not advertise the blob and memoises the fault for one fault TTL (#1130 pt3)
# origin_probe_memo_capacity = 4096        # max distinct hashes per answer class in the live-origin probe memo (present, and absent or fault, apart); bounds memo memory under a random-hash request flood (#1130 pt3)
# eviction_high_water_pct = 90             # LRU driver evicts above this % of cache_size_mb (#1173); bounds [60,95]
# eviction_target_pct = 80                 # LRU driver evicts down to this % (#1173); bounds [40,90], must be <= high_water-5
# eviction_per_sweep_budget = 16           # max LRU victims per tick before yielding (#1173); bounds [1,256]
# eviction_tick_secs = 1                   # LRU driver wakeup cadence in seconds (#1173); bounds [1,60]
# node_to_node_pull_through_enabled = true # paid cache-miss pull from upstream nodes (#831, ADR 001/022); default is role-derived — off when a [cache.origin]/[[cache.origins]] backend is configured, on when none is; set explicitly to override
# relay_foreign_namespaces = true          # relay content this node's own backend does not hold (#1759); default is role-derived — origin-only (false) when a [cache.origin]/[[cache.origins]] backend is configured, relay (true) when none is; set explicitly to override
# attestation_ttl_sec = 43200              # lifetime of the origin attestations this node signs for its own backend's content when its operator holds an origin seat (ADR 022 § Origin Attestation); the takedown latency of a hash it stops attesting; bounds [3600,86400]
# node_pull_open_fanout = 5               # providers a node-to-node pull opens a discovery stream on before ranking (#831)
# node_pull_timeout_sec = 20               # per-upstream STREAM-OPEN timeout (connect/handshake/response) on a node-to-node miss; NOT the pool open, which has its own 5s budget. The overall pull-through deadline is derived from this, the pool-open budget, and the stall window, so every ranked upstream can be tried before falling back (#831, #859)
# node_pull_stall_window_sec = 20          # per-upstream THROUGHPUT-FLOOR window while streaming (#1797); bytes are counted off the stream sub-frame, so it trips only when throughput falls below the floor — not on a large blob or a big frame. Budgeted per candidate, so raising it raises the worst-case client wait ~3x (169s at defaults); also the head start of each own-origin range-pull read's time budget (ADR 037)
# node_pull_min_throughput_bps = 65536     # minimum sustained upstream throughput (bytes/sec) over node_pull_stall_window_sec (#1797); catches a slow-drip wedge. 0 = idle detection only (one byte per window). The abort is requester-local and does not score the upstream's reputation. With no other source, the pull and the requester's stream end, and this node asks that upstream for the blob again only after 30 s. Also the average throughput each own-origin range-pull read (the outboard or one data window) must sustain after that head start, 0 = those reads unbounded; lower it if your own origin delivers less than about 50 KiB/s
# eviction_policy = "lru"                  # ADR 040: "lru" or "tinylfu"; restart-required
# admission_policy = "always"              # ADR 040: "always" or "tinylfu"; restart-required
# [cache.tinylfu]                          # W-TinyLFU tuning (ADR 040); promotion_threshold/probation_target_pct apply only under a "tinylfu" selector, but sketch_bytes also sizes the serve_economics "margin" heat estimator (the default), so it is live on a stock node
# sketch_bytes = 262144                    # count-min sketch size, shared by admission and eviction; minimum 16384
# promotion_threshold = 2                  # prior sightings before a probation member promotes to main
# probation_target_pct = 10                # % of cache_size_mb the probation segment is capped to; bounds [1,50]
# aging_halflife_sec = 600                 # reserved: not yet consulted by the shipped sketch (fixed observation-count window)
# [cache.serve_economics]                  # refuse-to-serve economics (ADR 041)
# policy = "margin"                        # "off" or "margin"
# discount = 0.5                           # (0.0, 1.0]; discount applied to the sell price for the margin gate
# n_max = 64                               # max concurrent speculative-warming sources; >= 1
# warming_budget = 5000000                 # per-source warming allowance, in payment base units; > 0
# warming_refill = 58                      # per-source allowance refill rate, base units/sec; 0 disables time-based refill

[payment]
# rate_per_mb = 10
# free_peers = []                          # NodeIds of your own nodes and gateways; each gets a zero quote and pays nothing (ADR 005 § Quote rules); hot-reloadable
# frame_target_bytes = 1048576              # serve-path wire-frame target in bytes (ADR 005 §cdn/client/v1); node-local, never negotiated; clamped down to the stream's credit; must be in 1..=1048576 (one payment chunk); default 1 MiB
# voucher_commit_interval_ms = 5000        # background flush period (ms) for durable voucher persistence (ADR 003); must be > 0; default 5000 (5s)

[observability]
# log_level = "info"
# log_format = "pretty"
# metrics_port = 9090
# metrics_bind = "127.0.0.1"               # IP the metrics HTTP server binds; default loopback only
# admin_port = 9191                        # loopback-only; 0 disables (appendix-binaries.md § Admin surface)
# otlp_endpoint = "http://localhost:4317"  # OTLP gRPC collector (http:// only); enables span export

[security]
# max_concurrent_handlers = 256             # cap on working connections, and on idle warm ones; 0 disables both
# deny_regions = ["KP", "UA-43", "UA-40"]   # countries ("KP") and subdivisions ("UA-43" Crimea, "UA-40" Sevastopol) to refuse with `Declined`; needs geoip_database; default empty
# geoip_database = "/var/lib/decdn/city.mmdb"     # MaxMind-format database you supply (subdivision entries need subdivision codes, e.g. GeoLite2-City); re-read on SIGHUP

[load_shed]
# policy = "resource-pressure"              # "resource-pressure" (default) or "always-admit"
# egress_budget_mbps = 0                    # serving egress budget in Mbps; 0 disables the egress ceiling
# max_concurrent_serves_high = 256          # concurrency high-water mark; at/above it, shed misses, or end a stalled stream to make room
# max_concurrent_serves_low = 192           # concurrency low-water mark; resume at/below
# per_client_serve_cap = 32                 # per-client concurrent-serve cap under pressure; 0 disables

[dht.rate_limit]
# per_peer_rate_per_sec = 20.0              # per-peer (NodeId) sustained rate (ADR 022); 0.0 disables the limiter
# per_peer_burst = 40                       # per-peer burst capacity; required > 0 when the rate is > 0
# max_tracked_per_peer = 4096               # cap on the per-peer keyed-limiter map (#645); 0 = unbounded

[serve.rate_limit]
# per_peer_rate_per_sec = 100.0             # inbound cdn/client/v1 requests per peer (NodeId), sustained (ADR 005); 0.0 disables
# per_peer_burst = 400                      # per-peer burst capacity; required > 0 when the rate is > 0
# max_tracked_per_peer = 4096               # cap on the per-peer keyed-limiter map; 0 = unbounded

[content]
# ADR 011 local denylist — this operator's own removal lever. Entries take
# effect on `decdn node reload` (no restart) and bind only this node. This is
# the fastest removal path the protocol offers and the one sized to a sub-day
# statutory deadline (e.g. the EU TCO one-hour clock), because it is entirely
# within the order recipient's control. Refused requests are signed as
# Declined, which does not reveal whether the entry is local or on a regional
# notice list.
#
# Hashes are bare 64-char lowercase hex — the same spelling as
# cache.pinned_hashes. An invalid entry FAILS startup rather than being skipped:
# a typo in a takedown must not silently leave content served.
# denied_hashes = ["0000000000000000000000000000000000000000000000000000000000000000"]
#
# The node follows the ContentBlacklist notice list of its own on-chain region.
# List further ISO 3166-1 alpha-2 regions here when this operator has legal
# obligations in more than one jurisdiction. Applied at restart.
# regions = ["DE"]

[client]
# `decdn get` discovery pre-filter (independent of the
# node-scoped [network.discovery] address discovery above). Narrows which
# registered nodes discovery opens; never ranks them. Absent/empty =>
# no filter, every registered node is eligible.
# region_allowlist = ["US", "DE"]

[self_update]
# Once a day, after a command's own work, `decdn` checks for a newer signed
# release and prints one line on stderr when it finds one. `false` turns the
# check off; `DECDN_SELF_UPDATE_CHECK=0` does the same for one shell.
# check = true
"#;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
