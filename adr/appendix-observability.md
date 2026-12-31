# Appendix: Observability and Metrics

> **This is an appendix, not a core protocol ADR.** Operators choose their own monitoring stack, dashboards, and alerting. This appendix specifies the naming convention, the export contract, the required metrics, and the alert thresholds for notice-list compliance and chain-read health.

## Context

Operators need one vocabulary to build dashboards, to detect a missed takedown, and to compare metrics across nodes. Each series documents its own meaning in its doc comment in code. This appendix holds only the rules that span the series.

## Decision

### Naming Convention

All metrics use the `decdn_` prefix, snake_case, and Prometheus-standard unit suffixes. The public gateway's series use the `decdn_gateway_` prefix and the same rules.

| Pattern | Example | Rule |
|---------|---------|------|
| `decdn_{subsystem}_{noun}_{unit}` | `decdn_cache_bytes` | Gauge: descriptive noun + unit |
| `decdn_{subsystem}_{noun}_total` | `decdn_streams_completed_total` | Counter: always `_total` suffix |
| `decdn_{subsystem}_{noun}_seconds` | `decdn_open_collection_latency_seconds` | Histogram: `_seconds` for duration |

Label names: snake_case, no abbreviations. Label values: lowercase where possible.

#### Reason splits: sibling counters, not labels

When a subsystem classifies an outcome into a small closed set of reasons, each reason gets one unlabeled sibling counter, for example `decdn_serve_stream_rejected_*`, `decdn_load_shed_refused_*` and `decdn_dispatch_*_refused_total`. Each reason has its own operator remedy, so no single alert spans the family and a shared label buys nothing. A sibling also needs no pre-materialized label set to export at zero.

A labelled reason split fits only when the values share one aggregate that operators query first. `decdn_rpc_requests_total{method,outcome}` meets this bar: its error ratio is a sum over `outcome` divided by the request total. `decdn_capability_intake_dropped_total{reason}` meets it too: to the client, every intake drop is the same unknown-lane refusal.

Two rules hold for every metric:

- No metric silently stops exporting at zero. The one exception is `decdn_participating_set_by_region{node_region}`, which has no series for a region with no active node. `decdn_participating_set_count` and `decdn_participating_set_unknown_region` always export and show the zero case.
- An alert whose remedy applies to only one reason carries that reason's filter.

#### Inbound failure accounting

Every ended inbound `cdn/client/v1` stream counts once in `decdn_streams_completed_total` or `decdn_streams_failed_total`. Each inbound failure also counts in exactly one reason counter. So `decdn_streams_failed_total{direction="inbound"}` minus the sum of the reason counters is zero, and a positive residual is a bug. Routine outcomes (a cache-miss refusal, a declined quote, a client that leaves) count as failures, so `completed / (completed + failed)` is not a health ratio.

### Export contract

The node exports every metric in Prometheus text format on `/metrics` at a configurable loopback port (default `9090`). The port must not be publicly reachable without authentication. Health is the `admin_v1_health` method on the admin surface ([Binaries § Admin surface](appendix-binaries.md#admin-surface)), not a route on this port.

### Metric Registry

The node exports far more series than this registry lists. The registry lists only the **required** (M-tier) metrics: notice-list compliance, delivery accountability, cache disk, payment, and chain-read health. A node exports each of them from startup. The `adr_registry_names_are_exported` test in `crates/node/src/metrics/tests.rs` fails when a row names a series the node does not export. Every other series is recommended, and its doc comment in code is its definition.

| Metric | Type | Tier | Status |
|--------|------|------|--------|
| `decdn_streams_active` | Gauge | M | live |
| `decdn_streams_completed_total` | Counter | M | live |
| `decdn_streams_failed_total` | Counter | M | live |
| `decdn_bytes_served_total` | Counter | M | live |
| `decdn_bytes_received_total` | Counter | M | live |
| `decdn_cache_bytes` | Gauge | M | live |
| `decdn_disk_low` | Gauge | M | live |
| `decdn_serve_cache_hit_total` | Counter | M | live |
| `decdn_serve_cache_miss_total` | Counter | M | live |
| `decdn_open_collection_latency_seconds` | Histogram | M | live |
| `decdn_lanes_open` | Gauge | M | live |
| `decdn_pool_redemptions_total` | Counter | M | live |
| `decdn_redemption_failures_total` | Counter | M | live |
| `decdn_redemption_claims_rejected_total` | Counter | M | live |
| `decdn_pool_deposit_usdc` | Gauge | M | live |
| `decdn_unredeemed_usdc` | Gauge | M | live |
| `decdn_buyer_wallet_usdc` | Gauge | M | live |
| `decdn_operator_gas_gwei` | Gauge | M | live |
| `decdn_operator_gas_read_failures_total` | Counter | M | live |
| `decdn_buyer_lane_seed_failures_total` | Counter | M | live |
| `decdn_buyer_pool_open_unresolved` | Gauge | M | live |
| `decdn_buyer_topup_unresolved` | Gauge | M | live |
| `decdn_buyer_pool_adoption_failures_total` | Counter | M | live |
| `decdn_buyer_pool_store_skipped_undecodable_records_total` | Counter | M | live |
| `decdn_operator_registry_resync_failures_total` | Counter | M | live |
| `decdn_operator_registry_last_resync_timestamp_seconds` | Gauge | M | live |
| `decdn_operator_deposit_epochs_remaining` | Gauge | M | live |
| `decdn_operator_participating` | Gauge | M | live |
| `decdn_origin_seat_reseed_failures_total` | Counter | M | live |
| `decdn_origin_seat_last_reseed_timestamp_seconds` | Gauge | M | live |
| `decdn_blacklist_watcher_last_tick_timestamp_seconds` | Gauge | M | live |
| `decdn_blacklist_ledger_poll_failures_total` | Counter | M | live |
| `decdn_blacklist_enforcement_failures_total` | Counter | M | live |

The node reads chain state with `eth_call` only, one refresh loop per projection ([ADR 019 § Chain state reads](019-node-onboarding.md#chain-state-reads)). A failed refresh keeps the projection the node already has. The timestamp gauges above read `0` until bootstrap completes.

### Recommended alerts

| Metric | Warning | Critical | Action |
|--------|---------|----------|--------|
| `max_over_time(decdn_node_boot_ready[15m])` | `== 0` for 10 m | — | The node has not finished bring-up. A node that exits before its first scrape has no series; `up == 0` finds it. If `decdn_chain_boot_read_retries_total` does not rise, read the first `WARN` or `ERROR` line after `deCDN node starting`. |
| `decdn_rpc_healthy` | — | `== 0` for 2 m | The node cannot reach the RPC provider. |
| Error ratio of `decdn_rpc_requests_total` (every `outcome` except `ok` and `reverted`) over 10 m, with a request rate above 0.05/s | > 10% for 15 m | — | The provider is reachable but unreliable. For `rate_limited`, raise the provider plan or lower the poll cadence. For `transport_error` or `timeout`, check the provider. For `rpc_error`, check that the provider supports the `safe` block tag. |
| `(decdn_operator_registry_last_resync_timestamp_seconds > 0) and (time() - decdn_operator_registry_last_resync_timestamp_seconds > 15m)` | ✓ | sustained | No registry refresh succeeded in three intervals. The cached participating set can drift and mis-admit DHT records. Check the provider's `eth_call` path. |
| `(decdn_origin_seat_last_reseed_timestamp_seconds > 0) and (time() - decdn_origin_seat_last_reseed_timestamp_seconds > 30m)` | ✓ | sustained | The seated-origin set is stale. If `decdn_origin_seat_reseed_failures_total` rises, the reads fail: fix the provider and do not restart (the boot read cannot finish). If the counter is flat, the loop stopped: restart the daemon. |
| `(decdn_blacklist_watcher_last_tick_timestamp_seconds > 0) and (time() - decdn_blacklist_watcher_last_tick_timestamp_seconds > 3 × poll_interval)` | ✓ | sustained | No notice-list poll succeeded in three intervals. The node can serve content whose tag a followed list added since. Check the provider, then restart the daemon. |
| `decdn_disk_low` | `== 1` for 10 m | — | The free disk of the cache volume is below 2 GiB. The node stores nothing and refuses every miss. `decdn_load_shed_refused_low_disk_total` counts the misses, and `decdn_serve_stream_midstream_low_disk_total` counts the streams whose fill stopped, and `decdn_serve_stream_low_disk_stalled_total` counts the stalled streams that it ends. Free disk space, or give `cache.cache_dir` its own volume. |
| `increase(decdn_cache_size_measure_failures_total[15m])` | > 0 | > 0 sustained | The node cannot list its cache store, so it does not enforce the cache ceiling. The node keeps running, because one unreadable entry causes this. Read the `WARN` line for the cause. |
| `decdn_blacklist_enforcement_failures_total` (rate) | > 0 | > 0 sustained | A listed blob is refused but stays on disk. Check disk health. |
| `increase(decdn_blacklist_ledger_poll_failures_total[1h])` | > 0 | > 0 sustained | New takedowns wait. Check the provider's `eth_call` path and its `safe` block support. |
| `increase(decdn_operator_registry_resync_failures_total[1h])` | > 0 | > 0 sustained | Registry refreshes fail. Check the provider's `eth_call` path. |
| `increase(decdn_origin_seat_reseed_failures_total[1h])` | > 0 | > 0 sustained | Origin-seat refreshes fail. Check the provider's `eth_call` path. |
| `decdn_dht_republish_lag_seconds` | `>= 600` for 10 m | — | The node announces its blobs too late, so their DHT records expire. It holds more blobs than it can keep announced ([ADR 022 § STORE Flow](022-content-discovery.md#store-flow-cache-event--dht-publish)). |
| `min_over_time(decdn_attestation_refresh_backlog[30m])` | > 0 for 10 m | — | Hashes that came due for an attestation refresh still wait. After a long stop the node can need this time to catch up. Otherwise hashes come due faster than the node refreshes them, or the node cannot ask other nodes because its payment pool did not start: read the log for the buyer pool. A hash whose attestation expires first is not served. If `decdn_attestation_refresh_failed_total` rises, the seated origins of a namespace do not answer. A value of `0` is no proof of health while `decdn_seated_origins` is `0` ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). |
| `decdn_seated_origins` | `== 0` for 10 m | — | The node knows no seated origin, so no attestation is valid. It serves and publishes nothing, and refreshes no attestation. Check that the chain addresses are those of the live deployment and that `OriginAssignment` holds a seat ([ADR 022 § Origin Attestation](022-content-discovery.md#origin-attestation)). |
| `increase(decdn_chain_snapshot_head_fallbacks_total[1h])` | >= 6 | — | Snapshot reads pin at the head, with no protection against upstream lag. Use a provider that keeps state at least 256 blocks back. |

The `> 0` guard on each timestamp alert is required, because the gauge reads `0` until bootstrap completes.

**Deposit runway.** A deposit that runs out lapses the operator at the next unpaid epoch, and the node leaves the DHT ([ADR 042 § Lapse](042-participation-and-capacity-burn.md#lapse)). Alert on `decdn_operator_deposit_epochs_remaining` below `blockchain.deposit_warn_epochs`, or on `decdn_operator_participating` at `0` for an operator with no origin seat.

### Structured Logging

Metrics cover aggregates; structured logs cover per-event detail.

- **Format:** JSON for production. A human-readable `pretty` format serves local development.
- **Levels:** `ERROR` needs operator action. `WARN` is a recoverable degraded condition. `INFO` is a lifecycle event. `DEBUG` is per-stream detail.
- **Mandatory fields:** every JSON event carries `node_id`, `timestamp`, `level`, `target` and `fields`.
- **Field names:** one concept has one name on every event: `error`, `peer`, `hash`, `tx`.
- **Peer-triggered warnings:** a `WARN` line that a remote peer can fire at any rate passes a per-cause throttle. The admitted line carries `suppressed`, the count of the lines it dropped.

### Trace Spans

The node exports spans over OTLP when `observability.otlp_endpoint` is set, with `service.name = "decdn"`. A span covers one stream, pull, lookup or transaction, never a single frame. The export filter admits `INFO` spans from the deCDN crates and only `WARN` and `ERROR` events from other crates. No trace context crosses the wire, because a remote trace parent lets a peer set this node's sampling decision. Instead, both ends of a transfer record the same `hash`, `pool_id` and `byte_offset`, and each side's `local_node_id` is the other side's `peer`, so one query finds both spans. Latency SLOs use the first-byte histograms, not span durations, because a stream's duration grows with blob size.

### Reference dashboards and alerts

Reference Grafana dashboards and Prometheus alert rules live in the [`decdn/devops`](https://github.com/decdn/devops/tree/main/charts/decdn-node/files/monitoring) repository. They are an operator starting point, not a normative deliverable. A dashboard or alert may name any series that `decdn-node` exports.

## Consequences

### Positive

- One rule set for naming, reason splits and export, and one short list of required series.
- Each series' meaning lives beside the code that emits it, so the two do not drift.
- Alert thresholds give new operators actionable defaults.

### Negative

- The registry lists only the required series. An operator reads the code, or the `HELP` text on `/metrics`, for the rest.
