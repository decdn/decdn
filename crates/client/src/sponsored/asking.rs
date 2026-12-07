//! When a sponsored pull asks the application for a capability (ADR 003 §
//! Funding recovery): the loop around a pull's attempts, apart from what an
//! attempt does.

use crate::FundingNeeded;
use crate::sponsored::SponsoredError;

/// Where a pull's credentials come from.
pub(super) trait Credentials {
    /// What an attempt pays with.
    type Credential;

    /// The stored credential, while it has time left to pay with.
    fn stored(&self) -> Option<Self::Credential>;

    /// A new credential from the application, for a key that has signed
    /// nothing.
    async fn renew(&mut self) -> Result<Self::Credential, SponsoredError>;

    /// The stored credential, or a new one when none is stored.
    async fn current(&mut self) -> Result<Self::Credential, SponsoredError> {
        match self.stored() {
            Some(credential) => Ok(credential),
            None => self.renew().await,
        }
    }
}

/// How one attempt ended.
#[derive(Debug)]
pub(super) struct Attempted<T> {
    /// The content bytes the attempt BLAKE3-verified.
    pub(super) verified: u64,
    /// Its result.
    pub(super) end: Result<T, SponsoredError>,
}

/// Run `attempt` until it ends with anything but a spent capability, under a
/// new credential each time.
///
/// The first spent capability always asks. A later one asks only when a byte
/// was verified since the last ask: a node cannot fake a verified byte, so
/// nodes that refuse every capability cost the application at most two asks.
///
/// # Errors
///
/// What the last attempt ended with, or why no credential came.
pub(super) async fn run_attempts<C, T>(
    credentials: &mut C,
    mut attempt: impl AsyncFnMut(C::Credential) -> Attempted<T>,
) -> Result<T, SponsoredError>
where
    C: Credentials,
{
    let mut credential = credentials.current().await?;
    let mut renewed = false;
    let mut verified_since_ask = 0u64;
    loop {
        let Attempted { verified, end } = attempt(credential).await;
        verified_since_ask = verified_since_ask.saturating_add(verified);
        let spent = matches!(
            end,
            Err(SponsoredError::Funding(FundingNeeded::NewCapability { .. }))
        );
        if !spent || (renewed && verified_since_ask == 0) {
            return end;
        }
        credential = credentials.renew().await?;
        renewed = true;
        verified_since_ask = 0;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
