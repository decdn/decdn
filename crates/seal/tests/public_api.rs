//! Public-API surface snapshot for `decdn-seal`, the sealed-blob library.
//!
//! Third parties build on this crate directly: the format types, the keys,
//! sealing and opening, and, under the `grant` feature, the key server and its
//! wire messages. The snapshot renders the crate with every feature on, so a
//! change to the `grant` surface shows up too. Any diff fails CI and shows up as
//! a reviewable `.snap` change.
//!
//! Gated behind the `public-api-test` feature (see this crate's `Cargo.toml`)
//! so it stays out of the default `cargo nextest --workspace` coverage run. Run
//! or update it with:
//!
//! ```text
//! INSTA_UPDATE=always cargo nextest run -p decdn-seal --features public-api-test
//! ```
//!
//! The toolchain notes in `crates/protocol/tests/public_api.rs` apply here too:
//! the rustdoc JSON comes from the pinned stable toolchain via
//! `RUSTC_BOOTSTRAP=1`, so a toolchain bump can require a `public-api` bump and a
//! regenerated `.snap` in the same PR.

use std::error::Error;

#[test]
fn public_api() -> Result<(), Box<dyn Error>> {
    let rustdoc_json = rustdoc_json::Builder::default()
        // Use the active (pinned stable) toolchain; `RUSTC_BOOTSTRAP=1` lets it
        // accept the otherwise nightly-only `--output-format json`.
        .clear_toolchain()
        .env("RUSTC_BOOTSTRAP", "1")
        .all_features(true)
        .build()?;

    let public_api = public_api::Builder::from_rustdoc_json(rustdoc_json)
        .omit_auto_derived_impls(true)
        .omit_auto_trait_impls(true)
        .omit_blanket_impls(true)
        .build()?;

    insta::assert_snapshot!(public_api.to_string());

    Ok(())
}
