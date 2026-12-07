//! A sponsored client's throwaway key and the capability issued to it, in
//! `<data_dir>/delegate.json`.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use alloy::primitives::B256;
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::payment_pool::PaymentPool::Status;
use decdn_incentive::{CapabilityGrant, Deployment};
use serde::{Deserialize, Serialize};

use super::asking::Credentials;
use super::{SponsoredError, TokenSource, in_time, other};
use crate::capability_pool::{CapabilityPoolError, capability_pool, read_pool_signer};
use crate::credential::{Credential, NODE_EXPIRY_MARGIN_SECS, unix_now};
use crate::session::PaymentPoolChain;

/// The key file's name in the data directory.
const KEY_FILE: &str = "delegate.json";

/// The on-chain half of the token check.
pub(super) trait GrantCheck {
    /// Whether the payment pool pays for `grant`: [`SponsoredError::BadToken`]
    /// when it does not, and any other error when the chain cannot say.
    async fn check(&self, grant: &CapabilityGrant) -> Result<(), SponsoredError>;
}

/// [`GrantCheck`] against the pool contract.
pub(super) struct OnChain(pub(super) PaymentPoolChain);

impl GrantCheck for OnChain {
    async fn check(&self, grant: &CapabilityGrant) -> Result<(), SponsoredError> {
        in_time(self.read(grant)).await.map_err(other)?
    }
}

impl OnChain {
    /// [`GrantCheck::check`], for as long as the chain takes to answer.
    async fn read(&self, grant: &CapabilityGrant) -> Result<(), SponsoredError> {
        capability_pool(
            grant,
            std::slice::from_ref(&self.0),
            |pool, pool_id, key| {
                let pool = pool.clone();
                async move {
                    read_pool_signer(&pool, pool_id, key)
                        .await
                        .map_err(|e| decdn_common::redact::sanitize_err_chain(&e))
                }
            },
        )
        .await
        .map_err(|e| match e {
            CapabilityPoolError::Malformed(_) | CapabilityPoolError::NoMatch(_) => {
                SponsoredError::BadToken(e.to_string())
            }
            CapabilityPoolError::Unread(_) => SponsoredError::Other(e.to_string()),
        })?;
        let read = async || -> anyhow::Result<_> {
            let rpc = crate::provider::build_read_provider(&self.0.rpc_url)?;
            let contract = PaymentPool::new(self.0.deployment.payment_pool, rpc);
            let pool = contract.getPool(grant.pool_id).call().await?;
            let used = contract
                .getAuthorization(grant.pool_id, grant.signer)
                .call()
                .await?;
            Ok((pool.status, used.spent))
        };
        let (status, spent) = read().await.map_err(other)?;
        cannot_pay(grant, status, spent)
            .map_or(Ok(()), |why| Err(SponsoredError::BadToken(why.to_owned())))
    }
}

/// Why a pool in `status`, which has paid out `spent` for `grant`'s key,
/// pays nothing more for it.
const fn cannot_pay(grant: &CapabilityGrant, status: Status, spent: u64) -> Option<&'static str> {
    if !matches!(status, Status::Open) {
        Some("its payment pool is closed or closing")
    } else if spent >= grant.spending_cap {
        Some("its spending cap is spent")
    } else {
        None
    }
}

/// What the key file holds.
#[derive(Default, Serialize, Deserialize)]
struct KeyFile {
    /// The CAIP-10 account of the payment pool contract the rest is for.
    pool: String,
    /// The key the client pays with, and its capability token.
    current: Option<Issued>,
    /// A key the application was asked about, with no token accepted or
    /// refused yet.
    pending: Option<B256>,
}

/// A key and the capability token issued to it.
#[derive(Serialize, Deserialize)]
struct Issued {
    key: B256,
    token: String,
}

/// The client's key and capability, and where new ones come from.
pub(super) struct Keyring<G> {
    path: PathBuf,
    file: KeyFile,
    tokens: Arc<dyn TokenSource>,
    on_chain: G,
}

impl<G: GrantCheck> Keyring<G> {
    /// The keyring of `data_dir`, which exists, for the payment pool `pool`.
    /// A key file that is not one, or that is for another pool, is started
    /// over: the key is a throwaway, and a new one costs one more ask.
    ///
    /// # Errors
    ///
    /// The key file is there and cannot be read.
    pub(super) fn open(
        data_dir: &Path,
        pool: Deployment,
        tokens: Arc<dyn TokenSource>,
        on_chain: G,
    ) -> Result<Self, SponsoredError> {
        let path = data_dir.join(KEY_FILE);
        let pool = pool.pool_account().to_string();
        let stored = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<KeyFile>(&bytes)
                .inspect_err(|e| {
                    tracing::warn!(
                        path = %path.display(),
                        // The error's position, and never the text, which
                        // holds the key.
                        line = e.line(),
                        column = e.column(),
                        "the sponsored client's key file is not readable; starting over"
                    );
                })
                .ok(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                return Err(other(
                    anyhow::Error::new(e).context(format!("read {}", path.display())),
                ));
            }
        };
        let file = stored
            .filter(|file| file.pool == pool)
            .unwrap_or_else(|| KeyFile {
                pool,
                ..KeyFile::default()
            });
        Ok(Self {
            path,
            file,
            tokens,
            on_chain,
        })
    }

    /// [`parse_token`], and the on-chain check of its grant.
    async fn checked(
        &self,
        token: &str,
        signer: PrivateKeySigner,
    ) -> Result<(CapabilityGrant, Credential), SponsoredError> {
        let (grant, credential) = parse_token(token, signer)?;
        self.on_chain.check(&grant).await?;
        Ok((grant, credential))
    }

    /// Write the key file, readable by its owner only.
    fn save(&self) -> Result<(), SponsoredError> {
        let write = || -> anyhow::Result<()> {
            let dir = self.path.parent().unwrap_or(Path::new("."));
            // A temp file is created `0600`, and the rename keeps its mode.
            let tmp = tempfile::NamedTempFile::new_in(dir)?;
            tmp.as_file().write_all(&serde_json::to_vec(&self.file)?)?;
            tmp.as_file().sync_all()?;
            tmp.persist(&self.path)?;
            Ok(())
        };
        write().map_err(|e| other(e.context(format!("write {}", self.path.display()))))
    }
}

/// `token` as a grant and a credential for `signer`, when it can pay: it was
/// issued to `signer`, has a cap, and has time left.
///
/// # Errors
///
/// [`SponsoredError::BadToken`] when it cannot.
fn parse_token(
    token: &str,
    signer: PrivateKeySigner,
) -> Result<(CapabilityGrant, Credential), SponsoredError> {
    let bad = SponsoredError::BadToken;
    let grant = CapabilityGrant::from_token(token.trim()).map_err(|e| bad(e.to_string()))?;
    let address = signer.address();
    if grant.signer != address {
        return Err(bad(format!(
            "it was issued to {}, and the client asked for {address}",
            grant.signer
        )));
    }
    if grant.spending_cap == 0 {
        return Err(bad("its spending cap is zero".to_owned()));
    }
    if decdn_common::config::inside_capability_expiry_margin(
        grant.expiry,
        NODE_EXPIRY_MARGIN_SECS,
        unix_now(),
    ) {
        return Err(bad(format!(
            "it expires at Unix second {}, and nodes take no payment under a capability with \
             {NODE_EXPIRY_MARGIN_SECS} seconds or less to go",
            grant.expiry
        )));
    }
    let capability = grant
        .to_signed_capability()
        .map_err(|e| bad(e.to_string()))?;
    let credential = Credential {
        signer: Arc::new(signer),
        capability,
    };
    Ok((grant, credential))
}

impl<G: GrantCheck> Credentials for Keyring<G> {
    type Credential = Credential;

    async fn stored(&self) -> Option<Credential> {
        let Issued { key, token } = self.file.current.as_ref()?;
        let signer = PrivateKeySigner::from_bytes(key).ok()?;
        let (grant, credential) = parse_token(token, signer).ok()?;
        match self.on_chain.check(&grant).await {
            Err(SponsoredError::BadToken(why)) => {
                tracing::info!(why, "the stored capability no longer pays");
                None
            }
            // A chain that cannot be read says nothing about the capability.
            Err(e) => {
                tracing::warn!(error = %e, "the stored capability could not be checked");
                Some(credential)
            }
            Ok(()) => Some(credential),
        }
    }

    async fn renew(&mut self) -> Result<Credential, SponsoredError> {
        let pending = self
            .file
            .pending
            .and_then(|key| PrivateKeySigner::from_bytes(&key).ok());
        let signer = if let Some(signer) = pending {
            signer
        } else {
            let signer = PrivateKeySigner::random();
            self.file.pending = Some(signer.to_bytes());
            // Saved before the ask: an application killed while it asks asks
            // again for this key, and does not lose the token issued to it.
            self.save()?;
            signer
        };
        let key = signer.to_bytes();
        let token = self
            .tokens
            .token(signer.address())
            .await
            .map_err(|e| SponsoredError::Token(e.to_string()))?;
        let checked = self.checked(&token, signer).await;
        if matches!(checked, Err(SponsoredError::BadToken(_))) {
            // A backend that gives each key one token would give this one the
            // same again.
            self.file.pending = None;
            self.save()?;
        }
        let (grant, credential) = checked?;
        self.file.current = Some(Issued {
            key,
            token: grant.to_token(),
        });
        self.file.pending = None;
        self.save()?;
        Ok(credential)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
