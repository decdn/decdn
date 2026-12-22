//! Implementations of the user-facing `decdn` CLI subcommands.
//!
//! `node` talks to a running daemon over the loopback admin RPC surface
//! (`appendix-binaries.md` § Admin surface). The other modules are one-shot publisher/operator
//! operations: generate a key, render or validate a config file, probe
//! a remote node.

pub(crate) mod activity;
pub mod bundle_pull;
pub(crate) mod buyer_store;
pub(crate) mod cache_control;
pub(crate) mod capability_pool;
pub mod chain_ctx;
pub(crate) mod civil_time;
pub mod config;
pub mod dashboard;
pub mod declare;
pub mod deposit;
pub mod deregister;
pub mod doctor;
pub mod fetch;
pub(crate) mod fetch_timings;
pub mod gateway;
pub mod get;
pub mod interrupt;
pub mod key_gen;
pub(crate) mod key_source;
pub(crate) mod local_http;
pub mod manifest;
pub mod node;
pub mod node_top;
pub mod origin;
pub mod poke;
pub mod pool;
pub(crate) mod pool_select;
pub(crate) mod price;
pub mod probe;
pub mod publish;
pub mod pull_progress;
pub mod receipt;
pub mod register;
pub mod rotate_key;
pub mod seal;
pub(crate) mod seat;
pub mod self_update;
pub mod setup;
pub mod sweep;
pub(crate) mod tab_progress;
pub mod terms;
pub mod update_multiaddrs;
pub mod update_region;
pub mod whoami;
