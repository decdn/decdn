//! The process-wide rustls crypto provider.
//!
//! Every build links one TLS backend, aws-lc-rs, which iroh's QUIC stack uses
//! too. The workspace builds reqwest with `rustls-no-provider`, so reqwest takes
//! its provider from the process default and panics in `Client::build` when none
//! is installed — and alloy's HTTP transport builds a `reqwest::Client` for every
//! `connect_http`, whatever the URL scheme. Call [`install_crypto_provider`]
//! before building one.

/// Install aws-lc-rs as the process-wide rustls crypto provider.
///
/// Idempotent and cheap: a second call, or a host application that installed
/// its own provider first, leaves the installed provider in place.
pub fn install_crypto_provider() {
    // `Err` means a provider is already installed, which is the goal.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}
