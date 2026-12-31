//! The state format of the shared web container, and the rules that decide
//! which of two states wins.
//!
//! This file is compiled twice: into `fdev`, and into the contract
//! (`contracts/web-container` includes it by path). Any change to it changes the
//! contract's WASM, and with it the address of every site. See
//! `contracts/web-container/README.md` before editing.
//!
//! # Address
//!
//! The contract's only parameter is the site id: the full 32 bytes of
//! `key_set_id(SITE_DOMAIN, first key set)`. The keys themselves are in the
//! state, and the contract checks them against the id.
//!
//! # State
//!
//! The framing is the one the node unpacks for every web app:
//!
//! ```text
//! metadata length: u64 BE | metadata | archive length: u64 BE | archive
//! ```
//!
//! and the metadata, with every `bytes` written as `length: u32 BE | bytes`, is
//!
//! ```text
//! "FWC2"
//! first key set: bytes
//! key change number: u32 BE, 0 if the keys never changed
//!   if not 0: current key set: bytes | signatures of the first keys: bytes
//! version: u64 BE, not 0
//! BLAKE3 hash of the archive: 32 bytes
//! signatures of the current keys: bytes
//! ```
//!
//! Nothing may follow either part, so nobody but the owner can produce a second
//! encoding of a valid state.
//!
//! # Keys
//!
//! A key set names the algorithms it uses, and **every** key in a set must sign.
//! So the owner decides which algorithms are required by choosing the key set,
//! and can drop a broken one with a key change. A set without a post-quantum
//! key is refused.
//!
//! A key change is a numbered record in which all of the first keys name the new
//! current keys. The first keys never change, because the address is their hash.
//!
//! # Which state wins
//!
//! The one with the greater [`Rank`]: key change number, then version, then a
//! hash of the metadata. That is a total order, so nodes agree whatever order
//! they see states in, including when the owner signs two archives with one
//! version. The key change number comes first so that someone holding replaced
//! keys cannot win with a high version.

use freenet_crypto::{
    AlgId, Error as CryptoError, SignatureSet, VerifyingKeySet, contains_post_quantum, key_set_id,
};

/// Domain of the key set id that is the contract's parameter.
pub const SITE_DOMAIN: &[u8] = b"freenet web-container v2 site";
/// Domain in which the first keys sign a key change.
pub const KEY_CHANGE_DOMAIN: &[u8] = b"freenet web-container v2 key change";
/// Domain in which the current keys sign a release.
pub const RELEASE_DOMAIN: &[u8] = b"freenet web-container v2 release";

pub const MAGIC: &[u8; 4] = b"FWC2";

/// The node's own limit on web app metadata. The largest valid metadata, two
/// sets of all four algorithms, is about 41 KB.
const MAX_METADATA_LEN: u64 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// The bytes are not in the format above.
    Malformed(&'static str),
    /// The parameters are not a 32-byte site id.
    BadParameters,
    /// The first key set does not hash to the site id.
    WrongSite,
    /// A key set without a post-quantum key.
    NoPostQuantumKey,
    /// The archive does not have the signed hash.
    WrongArchive,
    /// A key or signature was refused.
    Crypto(CryptoError),
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Error::Malformed(what) => write!(f, "malformed web container state: {what}"),
            Error::BadParameters => f.write_str("the parameters must be a 32-byte site id"),
            Error::WrongSite => f.write_str("the first key set does not match the site id"),
            Error::NoPostQuantumKey => f.write_str("a key set has no post-quantum key"),
            Error::WrongArchive => f.write_str("the archive does not match its signed hash"),
            Error::Crypto(e) => write!(f, "key or signature refused: {e:?}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<CryptoError> for Error {
    fn from(e: CryptoError) -> Self {
        Error::Crypto(e)
    }
}

/// The contract's parameter. See the module docs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SiteId(pub [u8; 32]);

impl SiteId {
    pub fn of(first_keys: &VerifyingKeySet) -> Result<Self, Error> {
        Ok(Self(key_set_id(SITE_DOMAIN, first_keys)?))
    }

    pub fn from_parameters(parameters: &[u8]) -> Result<Self, Error> {
        parameters
            .try_into()
            .map(Self)
            .map_err(|_| Error::BadParameters)
    }
}

/// Where a state stands among all states of its site: key change number (u32
/// BE), version (u64 BE), BLAKE3 of the metadata. Greater wins. These bytes are
/// also the contract's state summary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank(pub [u8; Rank::LEN]);

impl Rank {
    pub const LEN: usize = 4 + 8 + 32;
    /// Below every state: the rank of having none.
    const NONE: Rank = Rank([0; Rank::LEN]);

    pub fn from_summary(summary: &[u8]) -> Result<Self, Error> {
        if summary.is_empty() {
            return Ok(Self::NONE);
        }
        summary
            .try_into()
            .map(Self)
            .map_err(|_| Error::Malformed("summary length"))
    }

    /// The rank of `state`, which may be empty.
    pub fn of_state(state: &[u8]) -> Result<Self, Error> {
        if state.is_empty() {
            return Ok(Self::NONE);
        }
        Ok(Site::parse(state)?.rank())
    }
}

/// The first keys' decision to replace the current keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyChange {
    /// Not 0. The highest number wins.
    pub number: u32,
    pub keys: VerifyingKeySet,
    pub signatures: SignatureSet,
}

impl KeyChange {
    pub fn signed_payload(site: &SiteId, number: u32, keys: &VerifyingKeySet) -> Vec<u8> {
        let mut payload = site.0.to_vec();
        payload.extend_from_slice(&number.to_be_bytes());
        payload.extend_from_slice(&keys.to_bytes());
        payload
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metadata {
    pub first_keys: VerifyingKeySet,
    pub key_change: Option<KeyChange>,
    pub version: u64,
    pub archive_hash: [u8; 32],
    pub signatures: SignatureSet,
}

impl Metadata {
    /// Binds the key change number, so that a release signed before a key change
    /// cannot be combined with a later one that names the same keys again.
    pub fn signed_payload(
        site: &SiteId,
        key_change_number: u32,
        version: u64,
        archive_hash: &[u8; 32],
    ) -> Vec<u8> {
        let mut payload = site.0.to_vec();
        payload.extend_from_slice(&key_change_number.to_be_bytes());
        payload.extend_from_slice(&version.to_be_bytes());
        payload.extend_from_slice(archive_hash);
        payload
    }

    pub fn key_change_number(&self) -> u32 {
        self.key_change.as_ref().map_or(0, |c| c.number)
    }

    fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let mut r = Reader(bytes);
        if r.array::<4>()? != *MAGIC {
            return Err(Error::Malformed("not web container v2 metadata"));
        }
        let first_keys = VerifyingKeySet::from_bytes(r.bytes()?)?;
        let key_change = match u32::from_be_bytes(r.array()?) {
            0 => None,
            number => Some(KeyChange {
                number,
                keys: VerifyingKeySet::from_bytes(r.bytes()?)?,
                signatures: SignatureSet::from_bytes(r.bytes()?)?,
            }),
        };
        let version = u64::from_be_bytes(r.array()?);
        if version == 0 {
            return Err(Error::Malformed("version 0"));
        }
        let archive_hash = r.array()?;
        let signatures = SignatureSet::from_bytes(r.bytes()?)?;
        r.end()?;
        Ok(Self {
            first_keys,
            key_change,
            version,
            archive_hash,
            signatures,
        })
    }

    fn verify(&self, site: &SiteId) -> Result<(), Error> {
        if SiteId::of(&self.first_keys)? != *site {
            return Err(Error::WrongSite);
        }
        let mut current = &self.first_keys;
        if let Some(change) = &self.key_change {
            verify_all(
                &self.first_keys,
                KEY_CHANGE_DOMAIN,
                &KeyChange::signed_payload(site, change.number, &change.keys),
                &change.signatures,
            )?;
            current = &change.keys;
        }
        verify_all(
            current,
            RELEASE_DOMAIN,
            &Self::signed_payload(
                site,
                self.key_change_number(),
                self.version,
                &self.archive_hash,
            ),
            &self.signatures,
        )
    }
}

/// A signature by every key in `keys`, and no other.
fn verify_all(
    keys: &VerifyingKeySet,
    domain: &[u8],
    payload: &[u8],
    signatures: &SignatureSet,
) -> Result<(), Error> {
    let required: Vec<AlgId> = keys.keys().iter().map(|k| k.alg()).collect();
    if !contains_post_quantum(&required) {
        return Err(Error::NoPostQuantumKey);
    }
    Ok(keys.verify_exact(&required, domain, payload, signatures)?)
}

/// A parsed state. Parsing checks no signature: see [`Site::verify`].
#[derive(Debug)]
pub struct Site<'a> {
    pub metadata: Metadata,
    metadata_bytes: &'a [u8],
    pub archive: &'a [u8],
}

impl<'a> Site<'a> {
    pub fn parse(state: &'a [u8]) -> Result<Self, Error> {
        let mut r = Reader(state);
        let len = u64::from_be_bytes(r.array()?);
        if len > MAX_METADATA_LEN {
            return Err(Error::Malformed("metadata over 64 KiB"));
        }
        let metadata_bytes = r.take(len)?;
        let len = u64::from_be_bytes(r.array()?);
        let archive = r.take(len)?;
        r.end()?;
        Ok(Self {
            metadata: Metadata::parse(metadata_bytes)?,
            metadata_bytes,
            archive,
        })
    }

    pub fn verify(&self, site: &SiteId) -> Result<(), Error> {
        self.metadata.verify(site)?;
        if *blake3::hash(self.archive).as_bytes() != self.metadata.archive_hash {
            return Err(Error::WrongArchive);
        }
        Ok(())
    }

    /// The metadata holds the archive's hash, so hashing it covers everything.
    pub fn rank(&self) -> Rank {
        let mut rank = [0; Rank::LEN];
        rank[..4].copy_from_slice(&self.metadata.key_change_number().to_be_bytes());
        rank[4..12].copy_from_slice(&self.metadata.version.to_be_bytes());
        rank[12..].copy_from_slice(blake3::hash(self.metadata_bytes).as_bytes());
        Rank(rank)
    }
}

/// The state that wins among `current` and `candidates`. Empty means none.
///
/// A candidate that would replace `current` must verify, or the whole call
/// fails. Whether it fails does not depend on the order of `candidates`.
///
/// It moves states and copies none: they can be 50 MiB each, and the contract's
/// memory has room for only a few.
pub fn winner(site: &SiteId, current: Vec<u8>, candidates: Vec<Vec<u8>>) -> Result<Vec<u8>, Error> {
    let current_rank = Rank::of_state(&current)?;
    let mut best = (current_rank, current);
    for bytes in candidates {
        if bytes.is_empty() {
            continue;
        }
        let candidate = Site::parse(&bytes)?;
        let rank = candidate.rank();
        if rank > current_rank {
            candidate.verify(site)?;
            if rank > best.0 {
                best = (rank, bytes);
            }
        }
    }
    Ok(best.1)
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: u64) -> Result<&'a [u8], Error> {
        let (head, tail) = usize::try_from(len)
            .ok()
            .and_then(|len| self.0.split_at_checked(len))
            .ok_or(Error::Malformed("truncated"))?;
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (head, tail) = self
            .0
            .split_first_chunk()
            .ok_or(Error::Malformed("truncated"))?;
        self.0 = tail;
        Ok(*head)
    }

    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let len = u32::from_be_bytes(self.array()?);
        self.take(len.into())
    }

    fn end(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Malformed("trailing bytes"))
        }
    }
}
