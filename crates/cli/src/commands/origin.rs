//! `decdn origin`: index an origin root in place and bundle its folders
//! (issue #3038).
//!
//! An origin root is a local directory or an S3 bucket that holds the
//! publisher's own files. `index` writes one `.decdn/{hh}/{H}.meta` per distinct
//! content, naming every path that holds it, so a node serves each blob from the
//! path it already lives at. `bundle` writes the manifest of a folder at
//! `<folder>/.decdn-bundle`, so one `decdn:` URI addresses the whole folder.
//!
//! Both subcommands are offline: they read and write the root through
//! `store::OriginStore` and need no daemon, `node.toml` or chain.

use decdn_common::cli::{OriginArgs, OriginCommand};

mod bundle;
mod index;
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod s3_stub;
mod store;
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod test_support;

pub use bundle::BUNDLE_FILE_NAME;

/// Dispatcher for `decdn origin ...`. Every subcommand is offline, config-free
/// work against an origin root, so no `config_path` is threaded through.
pub async fn origin_dispatch(args: &OriginArgs) -> anyhow::Result<()> {
    match &args.cmd {
        OriginCommand::Index(index_args) => index::origin_index(index_args).await,
        OriginCommand::Bundle(bundle_args) => bundle::origin_bundle(bundle_args).await,
    }
}
