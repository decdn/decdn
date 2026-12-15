//! What a download pays with.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use decdn_client::CredentialSlot;
use decdn_incentive::Capability;

use crate::locks::{Guard, Locks};
use crate::{GetError, invalid, parse_capability, parse_key};

/// What a download pays from.
#[derive(Debug)]
pub(crate) enum Payer {
    /// A capability the application can swap.
    Capability(CredentialSlot),
    /// The key's own pool.
    Own(Arc<PrivateKeySigner>),
}

/// A download's payer, and its hold on every key it has paid with. Two
/// downloads at once on one key would sign competing vouchers.
#[derive(Debug)]
pub(crate) struct Payment {
    pub(crate) payer: Payer,
    keys: Arc<Locks<Address>>,
    /// `None` once the download has ended. A key it swapped away stays held:
    /// payments under it go on for a moment.
    held: Mutex<Option<Vec<(Address, Guard)>>>,
}

impl Payment {
    /// Pay with `key`, under the token `capability` or from its own pool. The
    /// client's downloads share `keys`.
    pub(crate) fn new(
        key: &[u8],
        capability: Option<String>,
        keys: &Arc<Locks<Address>>,
    ) -> Result<Self, GetError> {
        let key = parse_key(key)?;
        let payer = match capability {
            None => Payer::Own(key),
            Some(token) => Payer::Capability(
                CredentialSlot::new(key, parse_capability(&token)?)
                    .map_err(|e| invalid("capability", e))?,
            ),
        };
        Ok(Self {
            payer,
            keys: Arc::clone(keys),
            held: Mutex::new(Some(Vec::new())),
        })
    }

    /// Hold the key, once every download before this one is done with it. The
    /// order is that of the calls.
    pub(crate) fn hold(self: &Arc<Self>) -> impl Future<Output = ()> + use<> {
        // Held until the wait has its place, so no swap falls in between.
        let held = self.held();
        let key = match &self.payer {
            Payer::Capability(slot) => slot.current().signer.address(),
            Payer::Own(key) => key.address(),
        };
        let already = held
            .as_ref()
            .is_some_and(|held| held.iter().any(|(of, _)| *of == key));
        let wait = (!already).then(|| self.keys.hold(key));
        drop(held);
        let this = Arc::clone(self);
        async move {
            if let Some(wait) = wait {
                let guard = wait.await;
                if let Some(held) = this.held().as_mut() {
                    held.push((key, guard));
                }
            }
        }
    }

    /// The download has ended: let its keys go, and take no other.
    pub(crate) fn release(&self) {
        self.held().take();
    }

    /// Pay with `capability` for `key` from now on.
    pub(crate) fn swap(&self, key: &[u8], capability: &str) -> Result<(), GetError> {
        let Payer::Capability(slot) = &self.payer else {
            return Err(invalid(
                "capability",
                "this download pays from its key's own pool",
            ));
        };
        let (key, capability) = (parse_key(key)?, parse_capability(capability)?);
        // Taken over the whole swap, so no other swap falls in between.
        let mut held = self.held();
        let Some(held) = held.as_mut() else {
            return Err(GetError::Other {
                reason: "the download has ended: start it again with the capability".to_owned(),
            });
        };
        let (old, new) = (slot.current().capability.capability, &capability.capability);
        if (old.signer, old.pool_id) == (new.signer, new.pool_id) {
            let terms = |of: &Capability| (of.spending_cap, of.expiry);
            let lowers = new.spending_cap < old.spending_cap || new.expiry < old.expiry;
            if lowers || terms(new) == terms(&old) {
                return Err(invalid(
                    "capability",
                    "it must raise the cap or the expiry of the one before it, and lower neither",
                ));
            }
        }
        let address = key.address();
        // A queued download does not hold its own key yet.
        let mine = address == old.signer || held.iter().any(|(of, _)| *of == address);
        let taken = if mine {
            None
        } else {
            let guard = self.keys.try_hold(address);
            Some(guard.ok_or(GetError::KeyInUse)?)
        };
        slot.swap(key, capability)
            .map_err(|e| invalid("capability", e))?;
        held.extend(taken.map(|guard| (address, guard)));
        Ok(())
    }

    fn held(&self) -> MutexGuard<'_, Option<Vec<(Address, Guard)>>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
