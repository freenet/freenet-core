//! The hybrid post-quantum key exchange group X25519MLKEM768 (TLS
//! `NamedGroup` 0x11EC, draft-ietf-tls-ecdhe-mlkem), for rustls with the ring
//! provider.
//!
//! rustls ships this group only in its aws-lc-rs provider, which `deny.toml`
//! bans, so it is built here from RustCrypto `ml-kem` (FIPS 203 ML-KEM-768)
//! and `x25519-dalek`. The layout follows the draft exactly, with the ML-KEM
//! part first in every field:
//!
//! - client key share: ML-KEM-768 encapsulation key (1184 bytes) followed by
//!   the client's X25519 public key (32 bytes);
//! - server key share: ML-KEM-768 ciphertext (1088 bytes) followed by the
//!   server's X25519 public key (32 bytes);
//! - shared secret: the ML-KEM shared secret (32 bytes) followed by the X25519
//!   shared secret (32 bytes).
//!
//! A share of any other length is refused, as is an encapsulation key that
//! fails the FIPS 203 section 7.2 modulus check and an X25519 result of all
//! zeros (a small-order peer point). The randomness for both halves comes from
//! ring's `SystemRandom`, the source rustls's ring provider uses for its own
//! ephemeral keys.
//!
//! The client also offers its X25519 half as a plain X25519 share
//! ([`ActiveKeyExchange::hybrid_component`]), so a peer that does not know this
//! group selects X25519 without a HelloRetryRequest.

use ml_kem::array::Array;
use ml_kem::kem::Decapsulate;
use ml_kem::{DecapsulationKey768, EncapsulationKey768, KeyExport};
use ring_crypto::rand::{SecureRandom, SystemRandom};
use rustls::crypto::{ActiveKeyExchange, CompletedKeyExchange, SharedSecret, SupportedKxGroup};
use rustls::ffdhe_groups::FfdheGroup;
use rustls::{Error, NamedGroup, PeerMisbehaved, ProtocolVersion};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

/// X25519MLKEM768, for a [`rustls::crypto::CryptoProvider`]'s `kx_groups`.
pub(crate) static X25519MLKEM768: &dyn SupportedKxGroup = &X25519MlKem768;

/// ML-KEM-768 encapsulation key (FIPS 203, table 3).
const MLKEM768_ENCAPSULATION_KEY_LEN: usize = 1184;
/// ML-KEM-768 ciphertext (FIPS 203, table 3).
const MLKEM768_CIPHERTEXT_LEN: usize = 1088;
/// An X25519 public key or shared secret (RFC 7748).
const X25519_LEN: usize = 32;
/// The client's key share: encapsulation key, then X25519 public key.
/// `pub(crate)` (with [`SERVER_SHARE_LEN`]) for the known-answer harness in
/// `hybrid_kx/aws-lc-interop/`, which checks its vectors against them.
pub(crate) const CLIENT_SHARE_LEN: usize = MLKEM768_ENCAPSULATION_KEY_LEN + X25519_LEN;
/// The server's key share: ciphertext, then X25519 public key.
pub(crate) const SERVER_SHARE_LEN: usize = MLKEM768_CIPHERTEXT_LEN + X25519_LEN;
/// The shared secret: ML-KEM's 32 bytes, then X25519's 32.
const SHARED_SECRET_LEN: usize = 32 + X25519_LEN;

const INVALID_KEY_SHARE: Error = Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare);

#[derive(Debug)]
struct X25519MlKem768;

impl SupportedKxGroup for X25519MlKem768 {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let mut seed = Zeroizing::new([0u8; 64]);
        let mut scalar = Zeroizing::new([0u8; 32]);
        fill_random(&mut seed[..])?;
        fill_random(&mut scalar[..])?;
        Ok(Box::new(ClientKeyExchange::new(&seed, &scalar)))
    }

    fn start_and_complete(&self, client_share: &[u8]) -> Result<CompletedKeyExchange, Error> {
        let mut message = Zeroizing::new([0u8; 32]);
        let mut scalar = Zeroizing::new([0u8; 32]);
        fill_random(&mut message[..])?;
        fill_random(&mut scalar[..])?;
        server_complete(client_share, &message, &scalar)
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn name(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        version == ProtocolVersion::TLSv1_3
    }
}

/// Fill `out` from the system random source.
fn fill_random(out: &mut [u8]) -> Result<(), Error> {
    SystemRandom::new()
        .fill(out)
        .map_err(|_| Error::FailedToGetRandomBytes)
}

/// The X25519 shared secret with `peer`, refusing a wrong length or an
/// all-zero result (RFC 7748 section 6.1; RFC 8446 section 7.4.2).
fn x25519(secret: &StaticSecret, peer: &[u8]) -> Result<Zeroizing<[u8; 32]>, Error> {
    let peer: [u8; X25519_LEN] = peer.try_into().map_err(|_| INVALID_KEY_SHARE)?;
    let shared = secret.diffie_hellman(&PublicKey::from(peer));
    if !shared.was_contributory() {
        return Err(INVALID_KEY_SHARE);
    }
    Ok(Zeroizing::new(shared.to_bytes()))
}

/// `ml_kem || x25519`, the hybrid shared secret.
fn combine(ml_kem: &[u8], x25519: &[u8; 32]) -> SharedSecret {
    let mut secret = Zeroizing::new([0u8; SHARED_SECRET_LEN]);
    secret[..32].copy_from_slice(ml_kem);
    secret[32..].copy_from_slice(x25519);
    SharedSecret::from(&secret[..])
}

/// The server's side: encapsulate to the client's key with `message` (the
/// FIPS 203 `m`, 32 random bytes) and agree on X25519 with `scalar`.
///
/// `pub(crate)`, like [`ClientKeyExchange`] and [`CLIENT_SHARE_LEN`], only
/// for the known-answer harness in `hybrid_kx/aws-lc-interop/`, which compiles
/// this file as its own module; nothing outside this module calls it.
///
/// Secret copies: `StaticSecret::from(*scalar)` and `Array::from(*message)`
/// take their input by value, so each makes a copy that the compiler may leave
/// on the stack after this returns. The caller holds `message` and `scalar` in
/// `Zeroizing`, `StaticSecret` and the ML-KEM shared secret are wiped on drop,
/// and the combined secret is built in a `Zeroizing` buffer, but Rust cannot
/// guarantee that a moved temporary is wiped. Avoiding that needs a
/// constructor taking a reference, which neither `x25519-dalek` nor
/// `hybrid-array` offers. The exposure is an ephemeral per-handshake secret
/// in this process's own stack.
pub(crate) fn server_complete(
    client_share: &[u8],
    message: &[u8; 32],
    scalar: &[u8; 32],
) -> Result<CompletedKeyExchange, Error> {
    if client_share.len() != CLIENT_SHARE_LEN {
        return Err(INVALID_KEY_SHARE);
    }
    let (encapsulation_key, client_x25519) = client_share.split_at(MLKEM768_ENCAPSULATION_KEY_LEN);
    let encapsulation_key = Array::try_from(encapsulation_key).map_err(|_| INVALID_KEY_SHARE)?;
    // The FIPS 203 section 7.2 encapsulation key check (the draft requires it).
    let encapsulation_key =
        EncapsulationKey768::new(&encapsulation_key).map_err(|_| INVALID_KEY_SHARE)?;
    let secret = StaticSecret::from(*scalar);
    let x25519_secret = x25519(&secret, client_x25519)?;
    let (ciphertext, mut ml_kem_secret) =
        encapsulation_key.encapsulate_deterministic(&Array::from(*message));
    let mut pub_key = Vec::with_capacity(SERVER_SHARE_LEN);
    pub_key.extend_from_slice(&ciphertext);
    pub_key.extend_from_slice(PublicKey::from(&secret).as_bytes());
    let shared = combine(&ml_kem_secret, &x25519_secret);
    ml_kem_secret.zeroize();
    Ok(CompletedKeyExchange {
        group: NamedGroup::X25519MLKEM768,
        pub_key,
        secret: shared,
    })
}

/// The client's side, between its ClientHello and the server's reply.
/// `pub(crate)` for the known-answer harness, as for [`server_complete`].
pub(crate) struct ClientKeyExchange {
    decapsulation_key: DecapsulationKey768,
    x25519: StaticSecret,
    /// The key share sent: encapsulation key, then X25519 public key.
    share: Vec<u8>,
}

impl ClientKeyExchange {
    /// Keys from `seed` (the FIPS 203 `d || z`) and the X25519 `scalar`.
    /// `Array::from(*seed)` and `StaticSecret::from(*scalar)` copy their
    /// input by value; see [`server_complete`] on such copies.
    pub(crate) fn new(seed: &[u8; 64], scalar: &[u8; 32]) -> Self {
        let decapsulation_key = DecapsulationKey768::from_seed(Array::from(*seed));
        let x25519 = StaticSecret::from(*scalar);
        let mut share = Vec::with_capacity(CLIENT_SHARE_LEN);
        share.extend_from_slice(&decapsulation_key.encapsulation_key().to_bytes());
        share.extend_from_slice(PublicKey::from(&x25519).as_bytes());
        Self {
            decapsulation_key,
            x25519,
            share,
        }
    }
}

impl ActiveKeyExchange for ClientKeyExchange {
    fn complete(self: Box<Self>, server_share: &[u8]) -> Result<SharedSecret, Error> {
        if server_share.len() != SERVER_SHARE_LEN {
            return Err(INVALID_KEY_SHARE);
        }
        let (ciphertext, server_x25519) = server_share.split_at(MLKEM768_CIPHERTEXT_LEN);
        let x25519_secret = x25519(&self.x25519, server_x25519)?;
        // A ciphertext of the right length always decapsulates: ML-KEM
        // rejects implicitly, so a bad one yields a secret the server does
        // not share and the handshake fails at Finished.
        let mut ml_kem_secret = self
            .decapsulation_key
            .decapsulate_slice(ciphertext)
            .map_err(|_| INVALID_KEY_SHARE)?;
        let shared = combine(&ml_kem_secret, &x25519_secret);
        ml_kem_secret.zeroize();
        Ok(shared)
    }

    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        Some((
            NamedGroup::X25519,
            &self.share[MLKEM768_ENCAPSULATION_KEY_LEN..],
        ))
    }

    fn complete_hybrid_component(
        self: Box<Self>,
        server_share: &[u8],
    ) -> Result<SharedSecret, Error> {
        let secret = x25519(&self.x25519, server_share)?;
        Ok(SharedSecret::from(&secret[..]))
    }

    fn pub_key(&self) -> &[u8] {
        &self.share
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn group(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }
}

#[cfg(test)]
mod tests;
