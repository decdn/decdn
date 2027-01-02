//! Every public error type of `decdn-client` is a `std::error::Error` that
//! can cross threads. The public-API snapshot omits derived impls, so it does
//! not show a dropped `Error` derive; this test fails to build instead.

use decdn_client::bundle::{MalformedManifest, NotAManifest};
use decdn_client::buyer_pool::{
    AllowanceShortfall, EscrowUntracked, OpenUnconfirmed, PoolNotOpen, TopUpUnconfirmed,
    WalletShortfall,
};
use decdn_client::credential::{CredentialMismatch, FundingNeeded};
use decdn_client::driver::{LegNoProgress, PoolExhausted};
use decdn_client::fault::{HealExhausted, LaneBuildFault, PoolOpenRefused};
use decdn_client::provider::ChainMismatch;
use decdn_client::source::PoolReplaced;
use decdn_client::source_set::{NoAffordableSource, NoNodeWillServe, NoSourceHasBlob};
use decdn_client::stop::GaveUp;
use decdn_client::targets::ResolveConfigFault;
use decdn_client::uri::UriError;
use decdn_client::{
    BlobTooLarge, DeadlineError, LocalPullFault, PriceAboveLimit, PullStalled, PullTimeout,
    RateAboveCeiling, ResumeOffsetPastEnd, UnprovenSize, UnverifiedAnswer, UpstreamRefused,
    UpstreamVoucherRejected,
};

/// Compiles only when `T` is an error `anyhow` can carry.
const fn is_error<T: std::error::Error + Send + Sync + 'static>() {}

#[test]
fn every_public_error_type_is_an_error() {
    is_error::<MalformedManifest>();
    is_error::<NotAManifest>();
    is_error::<AllowanceShortfall>();
    is_error::<EscrowUntracked>();
    is_error::<OpenUnconfirmed>();
    is_error::<PoolNotOpen>();
    is_error::<TopUpUnconfirmed>();
    is_error::<WalletShortfall>();
    is_error::<CredentialMismatch>();
    is_error::<FundingNeeded>();
    is_error::<LegNoProgress>();
    is_error::<PoolExhausted>();
    is_error::<HealExhausted>();
    is_error::<LaneBuildFault>();
    is_error::<PoolOpenRefused>();
    is_error::<BlobTooLarge>();
    is_error::<DeadlineError>();
    is_error::<LocalPullFault>();
    is_error::<PullStalled>();
    is_error::<PullTimeout>();
    is_error::<RateAboveCeiling>();
    is_error::<PriceAboveLimit>();
    is_error::<ResumeOffsetPastEnd>();
    is_error::<UnprovenSize>();
    is_error::<UpstreamRefused>();
    is_error::<UpstreamVoucherRejected>();
    is_error::<UnverifiedAnswer>();
    is_error::<ChainMismatch>();
    is_error::<PoolReplaced>();
    is_error::<NoAffordableSource>();
    is_error::<NoNodeWillServe>();
    is_error::<NoSourceHasBlob>();
    is_error::<GaveUp>();
    is_error::<ResolveConfigFault>();
    is_error::<UriError>();
}
