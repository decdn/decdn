//! Master keys, epoch keys and content ids, with their text forms, and the
//! [`KeySet`] a reader opens blobs with.

use std::fmt;
use std::str::FromStr;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroize;

use crate::error::SealError;

const MASTER_PREFIX: &str = "sealm1_";
const EPOCH_PREFIX: &str = "seale1_";
const KEY_LEN: usize = 32;
const CONTENT_ID_LEN: usize = 16;
/// The HKDF `info` prefix; the epoch number (u64 LE) follows it.
const EPOCH_KEY_INFO: &[u8] = b"decdn-seal epoch key";

fn random<const N: usize>() -> Result<[u8; N], SealError> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(std::io::Error::other)?;
    Ok(bytes)
}

fn encode_key(bytes: &[u8; KEY_LEN]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

fn decode_key(text: &str) -> Result<[u8; KEY_LEN], SealError> {
    let mut decoded = URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|_| SealError::BadKey)?;
    let key = <[u8; KEY_LEN]>::try_from(decoded.as_slice()).map_err(|_| SealError::BadKey);
    decoded.zeroize();
    key
}

/// The publisher's root secret. It never leaves the publisher: it derives the
/// [`EpochKey`]s a participant receives. Its text form is `sealm1_<key>`
/// (base64url, unpadded). The bytes are zeroed on drop and `Debug` omits them.
#[derive(Clone)]
pub struct MasterKey([u8; KEY_LEN]);

impl MasterKey {
    /// A fresh random master key.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when the operating system's random source fails.
    pub fn generate() -> Result<Self, SealError> {
        Ok(Self(random()?))
    }

    /// The key for `epoch` of the object named by `content_id`:
    /// `HKDF-SHA256(ikm = master, salt = content_id, info = "decdn-seal epoch key" || epoch u64 LE)`.
    #[must_use]
    pub fn epoch_key(&self, content_id: &ContentId, epoch: u64) -> EpochKey {
        let mut info = Vec::with_capacity(EPOCH_KEY_INFO.len() + 8);
        info.extend_from_slice(EPOCH_KEY_INFO);
        info.extend_from_slice(&epoch.to_le_bytes());
        let mut key = [0u8; KEY_LEN];
        #[expect(
            clippy::expect_used,
            reason = "a 32-byte HKDF-SHA256 output never exceeds the expand limit"
        )]
        Hkdf::<Sha256>::new(Some(&content_id.0), &self.0)
            .expand(&info, &mut key)
            .expect("32 bytes is within the HKDF-SHA256 output limit");
        EpochKey {
            content_id: *content_id,
            epoch,
            key,
        }
    }
}

impl Drop for MasterKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MasterKey(..)")
    }
}

impl fmt::Display for MasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{MASTER_PREFIX}{}", encode_key(&self.0))
    }
}

impl FromStr for MasterKey {
    type Err = SealError;

    fn from_str(text: &str) -> Result<Self, SealError> {
        let body = text.strip_prefix(MASTER_PREFIX).ok_or(SealError::BadKey)?;
        Ok(Self(decode_key(body)?))
    }
}

/// The key of one epoch of one sealed object. It reads that epoch and nothing
/// else. Its text form is `seale1_<content id>_<epoch>_<key>`: the object and
/// the epoch are part of the text, so keys of several objects can sit in one
/// [`KeySet`]. The bytes are zeroed on drop and `Debug` omits them.
///
/// The cipher is symmetric, so a holder can also encrypt under the key. A
/// reader that needs to know the bytes are the publisher's checks the blob's
/// BLAKE3 hash against one it got from the publisher.
#[derive(Clone)]
pub struct EpochKey {
    content_id: ContentId,
    epoch: u64,
    key: [u8; KEY_LEN],
}

impl EpochKey {
    /// The object this key belongs to.
    #[must_use]
    pub const fn content_id(&self) -> ContentId {
        self.content_id
    }

    /// The epoch this key opens.
    #[must_use]
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The raw key bytes, which the chunk cipher keys on.
    pub(crate) const fn as_bytes(&self) -> &[u8; KEY_LEN] {
        &self.key
    }

    /// The key of `epoch` of the object `content_id` from its raw bytes, as a
    /// grant carries them.
    #[cfg(feature = "grant")]
    pub(crate) const fn from_raw(content_id: ContentId, epoch: u64, key: [u8; KEY_LEN]) -> Self {
        Self {
            content_id,
            epoch,
            key,
        }
    }
}

impl Drop for EpochKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

impl fmt::Debug for EpochKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "EpochKey {{ content_id: {}, epoch: {}, key: .. }}",
            self.content_id, self.epoch
        )
    }
}

impl fmt::Display for EpochKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{EPOCH_PREFIX}{}_{}_{}",
            self.content_id,
            self.epoch,
            encode_key(&self.key)
        )
    }
}

impl FromStr for EpochKey {
    type Err = SealError;

    fn from_str(text: &str) -> Result<Self, SealError> {
        let rest = text.strip_prefix(EPOCH_PREFIX).ok_or(SealError::BadKey)?;
        let (content_id, rest) = rest.split_once('_').ok_or(SealError::BadKey)?;
        let content_id = content_id.parse().map_err(|_| SealError::BadKey)?;
        // The base64url alphabet contains `_`, so split at the first one: the
        // epoch is decimal digits and holds none.
        let (epoch, body) = rest.split_once('_').ok_or(SealError::BadKey)?;
        // The epoch is canonical decimal: no leading zero except `0` itself.
        if epoch.is_empty()
            || !epoch.bytes().all(|b| b.is_ascii_digit())
            || (epoch.len() > 1 && epoch.starts_with('0'))
        {
            return Err(SealError::BadKey);
        }
        let epoch = epoch.parse::<u64>().map_err(|_| SealError::BadKey)?;
        Ok(Self {
            content_id,
            epoch,
            key: decode_key(body)?,
        })
    }
}

/// The public random name of one sealed object: 16 bytes, written in the blob
/// header and mixed into every epoch key. Its text form is 32 hex digits.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct ContentId(pub [u8; CONTENT_ID_LEN]);

impl ContentId {
    /// A fresh random content id.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when the operating system's random source fails.
    pub fn generate() -> Result<Self, SealError> {
        Ok(Self(random()?))
    }
}

impl fmt::Display for ContentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl FromStr for ContentId {
    type Err = SealError;

    fn from_str(text: &str) -> Result<Self, SealError> {
        if text.len() != CONTENT_ID_LEN * 2 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(SealError::BadHeader);
        }
        let mut bytes = [0u8; CONTENT_ID_LEN];
        for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
            let pair = std::str::from_utf8(pair).map_err(|_| SealError::BadHeader)?;
            *byte = u8::from_str_radix(pair, 16).map_err(|_| SealError::BadHeader)?;
        }
        Ok(Self(bytes))
    }
}

/// The keys a reader holds for sealed blobs: epoch keys of any number of
/// objects, a master key, or both. A held key for the object and epoch wins;
/// otherwise the master key derives it; otherwise the epoch has no key.
/// `Debug` shows the objects and epochs held and whether a master key is set,
/// never a key.
#[derive(Clone, Default)]
pub struct KeySet {
    epoch_keys: Vec<EpochKey>,
    master: Option<MasterKey>,
}

impl KeySet {
    /// An empty set, which holds no key for any epoch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `key`, which opens its own epoch of its own object.
    #[must_use]
    pub fn with_epoch_key(mut self, key: EpochKey) -> Self {
        self.epoch_keys.push(key);
        self
    }

    /// Sets the master key, which derives the key of every epoch.
    #[must_use]
    pub fn with_master(mut self, master: MasterKey) -> Self {
        self.master = Some(master);
        self
    }

    /// The key of `epoch` of the object named by `content_id`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::MissingEpochKey`] when the set holds no key for
    /// `epoch` of `content_id` and no master key.
    pub fn epoch_key(&self, content_id: &ContentId, epoch: u64) -> Result<EpochKey, SealError> {
        let held = self
            .epoch_keys
            .iter()
            .find(|key| key.content_id == *content_id && key.epoch == epoch);
        if let Some(key) = held {
            return Ok(key.clone());
        }
        self.master
            .as_ref()
            .map(|master| master.epoch_key(content_id, epoch))
            .ok_or(SealError::MissingEpochKey {
                content_id: *content_id,
                epoch,
            })
    }
}

impl From<MasterKey> for KeySet {
    fn from(master: MasterKey) -> Self {
        Self::new().with_master(master)
    }
}

impl FromIterator<EpochKey> for KeySet {
    fn from_iter<I: IntoIterator<Item = EpochKey>>(keys: I) -> Self {
        Self {
            epoch_keys: keys.into_iter().collect(),
            master: None,
        }
    }
}

impl fmt::Debug for KeySet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeySet")
            .field("epoch_keys", &self.epoch_keys)
            .field("master", &self.master.is_some())
            .finish()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
mod tests;
