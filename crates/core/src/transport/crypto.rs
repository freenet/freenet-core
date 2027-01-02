use std::path::Path;

use chacha20poly1305::{ChaCha20Poly1305, KeyInit, Nonce, aead::Aead};
use serde::{Deserialize, Serialize};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::ZeroizeOnDrop;

use crate::config::GlobalRng;

/// Size of X25519 public key
pub const X25519_PUBLIC_KEY_SIZE: usize = 32;

/// Size of ChaCha20Poly1305 authentication tag
const CHACHA_TAG_SIZE: usize = 16;

/// Packet type discriminator for intro packets (X25519 encrypted)
pub const PACKET_TYPE_INTRO: u8 = 0x01;

/// Packet type discriminator for symmetric packets (AES-GCM encrypted)
pub const PACKET_TYPE_SYMMETRIC: u8 = 0x02;

/// Size of packet type discriminator
pub const PACKET_TYPE_SIZE: usize = 1;

/// Size of encrypted intro packet:
/// packet_type (1) + ephemeral_public (32) + encrypted_data + tag (16)
#[allow(dead_code)] // Used in tests and as public API
pub const fn intro_packet_size(plaintext_len: usize) -> usize {
    PACKET_TYPE_SIZE + X25519_PUBLIC_KEY_SIZE + plaintext_len + CHACHA_TAG_SIZE
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TransportKeypair {
    pub(super) public: TransportPublicKey,
    pub(super) secret: TransportSecretKey,
}

impl TransportKeypair {
    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        use std::io::Write;

        let path = path.as_ref();
        // Atomic write: tmp file at 0o600 (owner-only) on Unix, then rename.
        // Process-wide umask used to leave this world-readable.
        let temp_path = path.with_extension("tmp");
        // Unlink any surviving `.tmp` from a prior crashed save so
        // `mode(0o600)` is applied to a fresh inode. Without this, a
        // legacy 0o644 tmp file from before this helper landed would
        // be reused with its old mode (OpenOptions::mode is honored
        // only on file creation).
        match std::fs::remove_file(&temp_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&temp_path)?;
        // Save as hex-encoded private key bytes
        let hex = hex::encode(self.secret.0.as_bytes());
        file.write_all(hex.as_bytes())?;
        file.sync_all()?; // Ensure data is flushed to disk
        std::fs::rename(&temp_path, path)?;
        Ok(())
    }

    pub fn load(path: impl AsRef<Path>) -> std::io::Result<Self> {
        use std::fs::File;
        use std::io::Read;

        let mut file = File::open(path)?;
        let mut hex_str = String::new();
        file.read_to_string(&mut hex_str)?;

        let bytes = hex::decode(hex_str.trim())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        if bytes.len() != 32 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid key length",
            ));
        }

        let mut key_bytes = [0u8; 32];
        key_bytes.copy_from_slice(&bytes);
        let secret = StaticSecret::from(key_bytes);
        let public = PublicKey::from(&secret);

        Ok(TransportKeypair {
            public: TransportPublicKey(public),
            secret: TransportSecretKey(secret),
        })
    }
}

impl TransportKeypair {
    /// XEdDSA signer for authenticating this node out-of-band (the OTel
    /// collector bearer token — `tracing::otel::bearer_token`).
    ///
    /// XEdDSA (Signal's construction) signs with the x25519 transport secret
    /// itself, so signatures verify against the SAME public key peers and
    /// UIs already know: the verifier converts the Montgomery public key to
    /// Edwards (sign bit 0) and runs stock Ed25519 verification. No second
    /// identity, nothing to cross-certify.
    pub(crate) fn auth_token_signer(&self) -> xeddsa::xed25519::PrivateKey {
        xeddsa::xed25519::PrivateKey::from(self.secret.0.as_bytes())
    }

    /// The full 32-byte public key, e.g. for the base58 identity the OTel
    /// exporter publishes (`Display` is a truncated fingerprint).
    pub(crate) fn public_key_bytes(&self) -> [u8; 32] {
        *self.public.0.as_bytes()
    }
}

impl Default for TransportKeypair {
    fn default() -> Self {
        Self::new()
    }
}

impl TransportKeypair {
    pub fn new() -> Self {
        // Generate random bytes for the secret key using GlobalRng
        // This allows deterministic key generation in simulation mode
        let mut secret_bytes = [0u8; 32];
        GlobalRng::fill_bytes(&mut secret_bytes);
        let secret = StaticSecret::from(secret_bytes);
        let public = PublicKey::from(&secret);
        TransportKeypair {
            public: TransportPublicKey(public),
            secret: TransportSecretKey(secret),
        }
    }

    pub fn public(&self) -> &TransportPublicKey {
        &self.public
    }

    #[cfg(test)]
    pub(crate) fn secret(&self) -> &TransportSecretKey {
        &self.secret
    }
}

#[derive(Clone)]
pub struct TransportPublicKey(PublicKey);

/// Whether `bytes` is the one reduced encoding of its X25519 u-coordinate:
/// little-endian, top bit clear, and below the field prime `2^255 - 19`.
///
/// Every key derived from a secret is. Only bytes a peer made up can fail
/// this, because `from_bytes` and deserialization accept any 32 bytes.
fn is_canonical_u_coordinate(bytes: &[u8; 32]) -> bool {
    match bytes[31].cmp(&0x7f) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => bytes[0] < 0xed || bytes[1..31].iter().any(|b| *b != 0xff),
    }
}

/// Gives the same answer as `x25519_dalek::PublicKey`, which compares field
/// elements: two encodings of one u-coordinate are the same key. That
/// comparison does Curve25519 field arithmetic on every call, and peer scans
/// call this once per connection, so it is kept for the only case that needs
/// it. Two distinct canonical encodings are always distinct keys. Public keys
/// are not secret, so this need not run in constant time.
impl PartialEq for TransportPublicKey {
    fn eq(&self, other: &Self) -> bool {
        let (a, b) = (self.0.as_bytes(), other.0.as_bytes());
        if a == b {
            return true;
        }
        if is_canonical_u_coordinate(a) && is_canonical_u_coordinate(b) {
            return false;
        }
        self.0 == other.0
    }
}

impl Eq for TransportPublicKey {}

/// Equal keys must hash alike, so the hash is over the canonical encoding, as
/// in `x25519_dalek::PublicKey`. A canonical key is already that encoding.
impl std::hash::Hash for TransportPublicKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let bytes = self.0.as_bytes();
        if is_canonical_u_coordinate(bytes) {
            bytes.hash(state);
        } else {
            self.0.hash(state);
        }
    }
}

impl PartialOrd for TransportPublicKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TransportPublicKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.as_bytes().cmp(other.0.as_bytes())
    }
}

impl TransportPublicKey {
    /// Encrypt data using static-ephemeral X25519 key exchange.
    ///
    /// Returns: packet_type (1 byte) || ephemeral_public (32 bytes) || ciphertext || tag (16 bytes)
    ///
    /// The encryption uses:
    /// 1. Generate ephemeral X25519 keypair
    /// 2. Compute shared_secret = ECDH(ephemeral_private, recipient_static_public)
    /// 3. Use shared_secret as ChaCha20Poly1305 key with zero nonce (safe because key is unique per message)
    /// 4. Return packet_type || ephemeral_public || AEAD_encrypt(data)
    pub fn encrypt(&self, data: &[u8]) -> Vec<u8> {
        // Generate ephemeral keypair using GlobalRng for deterministic simulation
        let mut ephemeral_bytes = [0u8; 32];
        GlobalRng::fill_bytes(&mut ephemeral_bytes);
        let ephemeral_secret = StaticSecret::from(ephemeral_bytes);
        let ephemeral_public = PublicKey::from(&ephemeral_secret);

        // Compute shared secret
        let shared_secret = ephemeral_secret.diffie_hellman(&self.0);

        // Use shared secret as ChaCha20Poly1305 key
        let cipher = ChaCha20Poly1305::new(shared_secret.as_bytes().into());

        // Zero nonce is safe because we use a fresh ephemeral key for each encryption
        let nonce = Nonce::default();

        let ciphertext = cipher.encrypt(&nonce, data).expect("encryption failure");

        // Prepend packet type and ephemeral public key
        let mut result =
            Vec::with_capacity(PACKET_TYPE_SIZE + X25519_PUBLIC_KEY_SIZE + ciphertext.len());
        result.push(PACKET_TYPE_INTRO);
        result.extend_from_slice(ephemeral_public.as_bytes());
        result.extend_from_slice(&ciphertext);
        result
    }

    /// Save the public key to a file in hex format.
    ///
    /// File mode is deliberately `0o644` on Unix (world-readable):
    /// X25519 public keys are public and other tools / operators may
    /// need to read them. The explicit mode avoids depending on the
    /// process umask so a `find $SECRETS_DIR -perm -004 -type f`
    /// audit by an operator distinguishes "intentionally world-
    /// readable public key" from "accidentally world-readable secret".
    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        use std::io::Write;

        let path = path.as_ref();
        let temp_path = path.with_extension("tmp");
        match std::fs::remove_file(&temp_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o644);
        }
        let mut file = opts.open(&temp_path)?;
        let hex = hex::encode(self.0.as_bytes());
        file.write_all(hex.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temp_path, path)?;
        Ok(())
    }

    /// Get the raw bytes of the public key
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }

    /// Create from raw bytes
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        TransportPublicKey(PublicKey::from(bytes))
    }

    /// Decode a public key written as text, such as a gateway key file or a
    /// `--gateway` value: 64 hex characters, or the base58 (Bitcoin alphabet)
    /// encoding of the 32 bytes. Surrounding whitespace is ignored.
    ///
    /// Text made only of hex digits is always read as hex. A base58 key almost
    /// never is (about 1 in 10^19 for a random key, since base58 has 21 of
    /// hex's characters and a key is 43 or 44 of them), and reading it as hex
    /// means a truncated hex key is refused rather than misread as some other,
    /// valid base58 key.
    ///
    /// Releases before base58 support read ONLY hex. Anything the node writes
    /// for a key (key files, the index key cache) therefore stays hex, since
    /// crash-loop rollback can put such a release back on the same data, and
    /// the published gateway index and key files must stay hex until no
    /// supported release predates base58 support.
    ///
    /// # Errors
    ///
    /// [`PublicKeyTextError::Length`] when the text decodes to anything but 32
    /// bytes, [`PublicKeyTextError::TextLength`] for non-hex text too long to
    /// be base58 of 32 bytes, otherwise the hex or base58 decoding error.
    pub(crate) fn from_text(text: &str) -> Result<Self, PublicKeyTextError> {
        let text = text.trim();
        let bytes = if !text.is_empty() && text.bytes().all(|b| b.is_ascii_hexdigit()) {
            hex::decode(text)?
        } else if text.len() > MAX_BASE58_KEY_CHARS {
            // Base58 decoding is quadratic in the input length and the text
            // can be a downloaded index key, so text too long to be a key is
            // refused without decoding it.
            return Err(PublicKeyTextError::TextLength(text.len()));
        } else {
            bs58::decode(text)
                .into_vec()
                .map_err(PublicKeyTextError::Base58)?
        };
        let key: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| PublicKeyTextError::Length(bytes.len()))?;
        Ok(Self::from_bytes(key))
    }
}

/// The longest base58 encoding of 32 bytes (`[0xff; 32]`); a key in base58 is
/// never longer.
const MAX_BASE58_KEY_CHARS: usize = 44;

/// Why [`TransportPublicKey::from_text`] refused a key.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PublicKeyTextError {
    #[error("invalid public key length {0} (expected 32 bytes)")]
    Length(usize),
    #[error(
        "public key text is {0} characters (expected 64 hex characters or at most 44 base58 characters)"
    )]
    TextLength(usize),
    #[error("public key is not valid hex: {0}")]
    Hex(#[from] hex::FromHexError),
    #[error("public key is neither 64 hex characters nor base58: {0}")]
    Base58(bs58::decode::Error),
}

// Custom Serialize/Deserialize for TransportPublicKey
impl Serialize for TransportPublicKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_bytes(self.0.as_bytes())
    }
}

impl<'de> Deserialize<'de> for TransportPublicKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{Error, Visitor};

        struct PublicKeyVisitor;

        impl<'de> Visitor<'de> for PublicKeyVisitor {
            type Value = TransportPublicKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("32 bytes for X25519 public key")
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
            where
                E: Error,
            {
                if v.len() != 32 {
                    return Err(E::custom(format!("expected 32 bytes, got {}", v.len())));
                }
                let mut bytes = [0u8; 32];
                bytes.copy_from_slice(v);
                Ok(TransportPublicKey(PublicKey::from(bytes)))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut bytes = [0u8; 32];
                for (i, byte) in bytes.iter_mut().enumerate() {
                    *byte = seq
                        .next_element()?
                        .ok_or_else(|| Error::invalid_length(i, &self))?;
                }
                Ok(TransportPublicKey(PublicKey::from(bytes)))
            }
        }

        deserializer.deserialize_bytes(PublicKeyVisitor)
    }
}

impl std::fmt::Debug for TransportPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        <Self as std::fmt::Display>::fmt(self, f)
    }
}

impl std::fmt::Display for TransportPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Use first 12 bytes of public key encoded in base58 for display
        write!(
            f,
            "{}",
            bs58::encode(&self.0.as_bytes()[..12]).into_string()
        )
    }
}

/// Secret key wrapper that zeroizes memory on drop.
///
/// Note: x25519_dalek's StaticSecret implements Zeroize internally when the
/// `zeroize` feature is enabled (which it is via our dependency).
#[derive(Clone, ZeroizeOnDrop)]
pub(crate) struct TransportSecretKey(#[zeroize(skip)] StaticSecret);

impl TransportSecretKey {
    /// Decrypt data that was encrypted with our public key using static-ephemeral X25519.
    ///
    /// Input format: packet_type (1 byte) || ephemeral_public (32 bytes) || ciphertext || tag (16 bytes)
    pub fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, DecryptionError> {
        if data.len() < PACKET_TYPE_SIZE + X25519_PUBLIC_KEY_SIZE + CHACHA_TAG_SIZE {
            return Err(DecryptionError::InvalidLength);
        }

        // Check packet type
        if data[0] != PACKET_TYPE_INTRO {
            return Err(DecryptionError::InvalidPacketType);
        }

        // Extract ephemeral public key (skip packet type byte)
        let mut ephemeral_bytes = [0u8; 32];
        ephemeral_bytes
            .copy_from_slice(&data[PACKET_TYPE_SIZE..PACKET_TYPE_SIZE + X25519_PUBLIC_KEY_SIZE]);
        let ephemeral_public = PublicKey::from(ephemeral_bytes);

        // Compute shared secret, refusing an all-zero result (RFC 7748
        // section 6.1), as the QUIC key exchange does (quic/hybrid_kx.rs).
        let shared_secret = self.0.diffie_hellman(&ephemeral_public);
        if !shared_secret.was_contributory() {
            return Err(DecryptionError::DecryptionFailed);
        }

        // Use shared secret as ChaCha20Poly1305 key
        let cipher = ChaCha20Poly1305::new(shared_secret.as_bytes().into());

        // Zero nonce (same as encryption)
        let nonce = Nonce::default();

        // Decrypt the ciphertext
        let ciphertext = &data[PACKET_TYPE_SIZE + X25519_PUBLIC_KEY_SIZE..];
        cipher
            .decrypt(&nonce, ciphertext)
            .map_err(|_| DecryptionError::DecryptionFailed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecryptionError {
    InvalidLength,
    DecryptionFailed,
    InvalidPacketType,
}

impl std::fmt::Display for DecryptionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecryptionError::InvalidLength => write!(f, "invalid ciphertext length"),
            DecryptionError::DecryptionFailed => write!(f, "decryption failed"),
            DecryptionError::InvalidPacketType => write!(f, "invalid packet type"),
        }
    }
}

impl std::error::Error for DecryptionError {}

// Implement equality for TransportSecretKey by comparing derived public keys
impl PartialEq for TransportSecretKey {
    fn eq(&self, other: &Self) -> bool {
        PublicKey::from(&self.0) == PublicKey::from(&other.0)
    }
}

impl Eq for TransportSecretKey {}

impl std::fmt::Debug for TransportSecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransportSecretKey")
            .field("public", &PublicKey::from(&self.0))
            .finish()
    }
}

// Custom Serialize/Deserialize for TransportSecretKey
impl Serialize for TransportSecretKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_bytes(self.0.as_bytes())
    }
}

impl<'de> Deserialize<'de> for TransportSecretKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{Error, Visitor};

        struct SecretKeyVisitor;

        impl<'de> Visitor<'de> for SecretKeyVisitor {
            type Value = TransportSecretKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("32 bytes for X25519 secret key")
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
            where
                E: Error,
            {
                if v.len() != 32 {
                    return Err(E::custom(format!("expected 32 bytes, got {}", v.len())));
                }
                let mut bytes = [0u8; 32];
                bytes.copy_from_slice(v);
                Ok(TransportSecretKey(StaticSecret::from(bytes)))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut bytes = [0u8; 32];
                for (i, byte) in bytes.iter_mut().enumerate() {
                    *byte = seq
                        .next_element()?
                        .ok_or_else(|| Error::invalid_length(i, &self))?;
                }
                Ok(TransportSecretKey(StaticSecret::from(bytes)))
            }
        }

        deserializer.deserialize_bytes(SecretKeyVisitor)
    }
}

#[cfg(test)]
thread_local! {
    static CACHED_KEYPAIR: std::cell::RefCell<Option<TransportKeypair>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl<'a> arbitrary::Arbitrary<'a> for TransportKeypair {
    fn arbitrary(_u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        // Cache the keypair to avoid repeated generation
        Ok(CACHED_KEYPAIR.with(|cached| {
            let mut cached = cached.borrow_mut();
            match &*cached {
                Some(k) => k.clone(),
                None => {
                    let key = TransportKeypair::new();
                    cached.replace(key.clone());
                    key
                }
            }
        }))
    }
}

#[cfg(test)]
impl<'a> arbitrary::Arbitrary<'a> for TransportPublicKey {
    fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        let keypair = TransportKeypair::arbitrary(u)?;
        Ok(keypair.public)
    }
}

#[cfg(test)]
#[test]
fn key_sizes_and_decryption() {
    let pair = TransportKeypair::new();
    let mut sym_key_bytes = [0u8; 16];
    crate::config::GlobalRng::fill_bytes(&mut sym_key_bytes);
    let encrypted: Vec<u8> = pair.public.encrypt(&sym_key_bytes);

    // X25519 intro packet: 1 (packet type) + 32 (ephemeral pub) + 16 (data) + 16 (tag) = 65 bytes
    assert_eq!(encrypted.len(), intro_packet_size(16));
    assert!(
        encrypted.len() <= super::packet_data::MAX_PACKET_SIZE,
        "packet size is too big"
    );

    let bytes = pair.secret.decrypt(&encrypted).unwrap();
    assert_eq!(bytes, sym_key_bytes.as_slice());
}

#[cfg(test)]
mod display_uniqueness_tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn display_produces_unique_strings_for_100_keys() {
        let mut seen = HashSet::new();
        for i in 0..100 {
            let keypair = TransportKeypair::new();
            let display_str = format!("{}", keypair.public());
            assert!(
                seen.insert(display_str.clone()),
                "Duplicate display string found at key {}: {}",
                i,
                display_str
            );
        }
    }
}

#[cfg(test)]
mod crypto_tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn test_default_creates_valid_keypair() {
        let keypair = TransportKeypair::default();
        // Verify we can encrypt/decrypt with the default keypair
        let data = b"test data";
        let encrypted = keypair.public.encrypt(data);
        let decrypted = keypair.secret.decrypt(&encrypted).unwrap();
        assert_eq!(data.as_slice(), decrypted.as_slice());
    }

    #[test]
    fn test_keypair_save_and_load() {
        let keypair = TransportKeypair::new();
        let temp_dir = std::env::temp_dir();
        let key_path = temp_dir.join("test_x25519_keypair.key");

        // Save the keypair
        keypair.save(&key_path).unwrap();

        // Verify file exists and contains hex data
        let mut contents = String::new();
        std::fs::File::open(&key_path)
            .unwrap()
            .read_to_string(&mut contents)
            .unwrap();

        assert_eq!(contents.len(), 64); // 32 bytes as hex = 64 chars

        // Load the key back
        let loaded_keypair = TransportKeypair::load(&key_path).unwrap();

        // Test that encryption/decryption works across save/load
        let data = b"round trip test";
        let encrypted = keypair.public.encrypt(data);
        let decrypted = loaded_keypair.secret.decrypt(&encrypted).unwrap();
        assert_eq!(data.as_slice(), decrypted.as_slice());

        // Cleanup
        std::fs::remove_file(&key_path).ok();
    }

    #[test]
    fn test_public_key_save() {
        let keypair = TransportKeypair::new();
        let temp_dir = std::env::temp_dir();
        let key_path = temp_dir.join("test_x25519_pubkey.key");

        // Save the public key
        keypair.public.save(&key_path).unwrap();

        // Verify file exists and contains hex data
        let mut contents = String::new();
        std::fs::File::open(&key_path)
            .unwrap()
            .read_to_string(&mut contents)
            .unwrap();

        assert_eq!(contents.len(), 64); // 32 bytes as hex = 64 chars

        // Cleanup
        std::fs::remove_file(&key_path).ok();
    }

    #[test]
    fn test_debug_impl_uses_display() {
        let keypair = TransportKeypair::new();
        let display_str = format!("{}", keypair.public);
        let debug_str = format!("{:?}", keypair.public);

        // Debug should use the Display implementation
        assert_eq!(display_str, debug_str);
    }

    #[test]
    fn test_secret_accessor() {
        let keypair = TransportKeypair::new();
        let secret = keypair.secret();

        // Verify the secret can decrypt what the public key encrypts
        let data = b"secret accessor test";
        let encrypted = keypair.public.encrypt(data);
        let decrypted = secret.decrypt(&encrypted).unwrap();
        assert_eq!(data.as_slice(), decrypted.as_slice());
    }

    #[test]
    fn test_intro_packet_size() {
        // Protocol version (8) + symmetric key (16) = 24 bytes plaintext
        // Encrypted: 1 (packet type) + 32 (ephemeral pub) + 24 (data) + 16 (tag) = 73 bytes
        assert_eq!(intro_packet_size(24), 73);

        // Compare to old RSA: 256 bytes
        // New X25519: 73 bytes (3.5x smaller!)
    }

    #[test]
    fn test_public_key_serialization() {
        let keypair = TransportKeypair::new();

        // Serialize
        let serialized = bincode::serialize(&keypair.public).unwrap();

        // Deserialize
        let deserialized: TransportPublicKey = bincode::deserialize(&serialized).unwrap();

        // Should be equal
        assert_eq!(keypair.public, deserialized);
    }

    #[test]
    fn test_decryption_error_invalid_length() {
        let keypair = TransportKeypair::new();

        // Too short - less than ephemeral public key + tag
        let short_data = [0u8; 40];
        let result = keypair.secret.decrypt(&short_data);
        assert_eq!(result.unwrap_err(), DecryptionError::InvalidLength);
    }

    #[test]
    fn test_decryption_error_wrong_key() {
        let keypair1 = TransportKeypair::new();
        let keypair2 = TransportKeypair::new();

        let data = b"test data";
        let encrypted = keypair1.public.encrypt(data);

        // Try to decrypt with wrong key
        let result = keypair2.secret.decrypt(&encrypted);
        assert_eq!(result.unwrap_err(), DecryptionError::DecryptionFailed);
    }

    #[test]
    fn test_decryption_error_tampered_ciphertext() {
        let keypair = TransportKeypair::new();

        let data = b"test data";
        let mut encrypted = keypair.public.encrypt(data);

        // Tamper with ciphertext
        encrypted[40] ^= 0xFF;

        let result = keypair.secret.decrypt(&encrypted);
        assert_eq!(result.unwrap_err(), DecryptionError::DecryptionFailed);
    }

    /// Hex (what every release has written) and base58 decode to the same
    /// key, in either hex case and with surrounding whitespace, including a
    /// key whose base58 starts with `1` (a leading zero byte) and one whose
    /// hex is all letters.
    #[test]
    fn public_key_from_text_accepts_hex_and_base58() {
        for bytes in [
            {
                let mut leading_zero = [0xabu8; 32];
                leading_zero[0] = 0;
                leading_zero
            },
            [0xffu8; 32],
            *TransportKeypair::new().public().as_bytes(),
        ] {
            let key = TransportPublicKey::from_bytes(bytes);
            let b58 = bs58::encode(bytes).into_string();
            for text in [
                hex::encode(bytes),
                hex::encode_upper(bytes),
                format!("{}\n", hex::encode(bytes)),
                b58.clone(),
                format!("  {b58}\n"),
            ] {
                assert_eq!(TransportPublicKey::from_text(&text).unwrap(), key, "{text}");
            }
        }
    }

    /// Every malformed key is refused, a wrong length with the decoded length
    /// whichever encoding it is in, and 64 characters is never read as base58.
    #[test]
    fn public_key_from_text_rejects_malformed_keys() {
        use PublicKeyTextError::{Base58, Hex, Length, TextLength};
        let decode = |text: &str| TransportPublicKey::from_text(text).unwrap_err();
        assert!(matches!(decode(""), Length(0)));
        assert!(matches!(decode("   \n"), Length(0)));
        assert!(matches!(decode(&hex::encode([7u8; 31])), Length(31)));
        assert!(matches!(decode(&hex::encode([7u8; 33])), Length(33)));
        assert!(matches!(
            decode(&bs58::encode([7u8; 31]).into_string()),
            Length(31)
        ));
        assert!(matches!(
            // 32 zero bytes then 0xff: 34 base58 characters, not all hex digits.
            decode(&bs58::encode([[0u8; 32].as_slice(), &[0xff]].concat()).into_string()),
            Length(33)
        ));
        assert!(matches!(decode(&"z".repeat(64)), TextLength(64)));
        assert!(matches!(decode(&"0".repeat(63)), Hex(_)));
        assert!(matches!(decode("abc"), Hex(_)));
        assert!(matches!(decode("zz-not-a-key"), Base58(_)));
        assert!(matches!(decode("-----BEGIN PUBLIC KEY-----"), Base58(_)));
    }

    /// A truncated hex key that happens to be valid base58 of 32 bytes is
    /// refused as hex of the wrong length, not misread as a different key.
    #[test]
    fn public_key_from_text_reads_all_hex_digit_text_as_hex() {
        let truncated = "2".repeat(44);
        assert_eq!(bs58::decode(&truncated).into_vec().unwrap().len(), 32);
        assert!(matches!(
            TransportPublicKey::from_text(&truncated),
            Err(PublicKeyTextError::Length(22))
        ));
    }

    /// 44 characters is the longest base58 a 32-byte key has, and text longer
    /// than that is refused without a base58 decode (quadratic in the length,
    /// and the text can be a downloaded index key). A long all-hex text still
    /// reports the length its hex encodes, as before base58 was accepted.
    #[test]
    fn public_key_from_text_bounds_base58_length() {
        use PublicKeyTextError::{Length, TextLength};
        assert_eq!(
            bs58::encode([0xffu8; 32]).into_string().len(),
            MAX_BASE58_KEY_CHARS
        );
        // One character past the bound.
        let b58_45 = bs58::encode([7u8; 33]).into_string();
        assert_eq!(b58_45.len(), 45);
        let decode = |text: &str| TransportPublicKey::from_text(text).unwrap_err();
        assert!(matches!(decode(&b58_45), TextLength(45)));
        // A megabyte of valid base58 alphabet is refused promptly.
        let huge = "z".repeat(1 << 20);
        let started = std::time::Instant::now();
        assert!(matches!(decode(&huge), TextLength(n) if n == huge.len()));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(matches!(decode(&hex::encode([7u8; 4096])), Length(4096)));
    }
}

#[cfg(test)]
mod packet_type_tests {
    use super::*;

    #[test]
    fn test_intro_packet_has_correct_type_byte() {
        let keypair = TransportKeypair::new();
        let data = b"test data for intro packet";
        let encrypted = keypair.public.encrypt(data);

        assert_eq!(
            encrypted[0], PACKET_TYPE_INTRO,
            "First byte of intro packet should be PACKET_TYPE_INTRO (0x01)"
        );
        assert_eq!(encrypted.len(), intro_packet_size(data.len()));
    }

    #[test]
    fn test_intro_packet_decryption_validates_type() {
        let keypair = TransportKeypair::new();
        let data = b"test";
        let mut encrypted = keypair.public.encrypt(data);

        // Corrupt the packet type byte
        encrypted[0] = PACKET_TYPE_SYMMETRIC; // Wrong type

        let result = keypair.secret.decrypt(&encrypted);
        assert!(
            matches!(result, Err(DecryptionError::InvalidPacketType)),
            "Decryption should fail with InvalidPacketType when packet type is wrong"
        );
    }

    #[test]
    fn test_intro_packet_decryption_rejects_invalid_type() {
        let keypair = TransportKeypair::new();
        let data = b"test";
        let mut encrypted = keypair.public.encrypt(data);

        // Set invalid packet type
        encrypted[0] = 0xFF;

        let result = keypair.secret.decrypt(&encrypted);
        assert!(
            matches!(result, Err(DecryptionError::InvalidPacketType)),
            "Decryption should fail with InvalidPacketType for unknown type 0xFF"
        );
    }

    #[test]
    fn test_intro_packet_type_preserved_after_encryption() {
        let keypair = TransportKeypair::new();

        // Test with various data sizes
        for size in [0, 16, 24, 100, 500] {
            let data = vec![0xAB; size];
            let encrypted = keypair.public.encrypt(&data);

            assert_eq!(
                encrypted[0], PACKET_TYPE_INTRO,
                "Packet type should be PACKET_TYPE_INTRO for data size {}",
                size
            );

            // Verify successful decryption
            let decrypted = keypair.secret.decrypt(&encrypted).unwrap();
            assert_eq!(
                decrypted, data,
                "Decrypted data should match for size {}",
                size
            );
        }
    }
}

#[cfg(test)]
pub(crate) mod contributory_tests {
    use super::*;

    /// The u-coordinate encodings below 2^255 of the small-order Curve25519
    /// points (the list libsodium blocks): 0, 1, the two points of order 8,
    /// p - 1, and p and p + 1 (non-canonical encodings of 0 and 1). With any
    /// of them as the ephemeral key X25519 yields the all-zero shared secret,
    /// which RFC 7748 section 6.1 says to refuse.
    const SMALL_ORDER_U: [[u8; 32]; 7] = {
        let mut p = [[0u8; 32]; 7];
        // 0, then 1
        p[1][0] = 1;
        // order 8
        p[2] = [
            0xe0, 0xeb, 0x7a, 0x7c, 0x3b, 0x41, 0xb8, 0xae, 0x16, 0x56, 0xe3, 0xfa, 0xf1, 0x9f,
            0xc4, 0x6a, 0xda, 0x09, 0x8d, 0xeb, 0x9c, 0x32, 0xb1, 0xfd, 0x86, 0x62, 0x05, 0x16,
            0x5f, 0x49, 0xb8, 0x00,
        ];
        p[3] = [
            0x5f, 0x9c, 0x95, 0xbc, 0xa3, 0x50, 0x8c, 0x24, 0xb1, 0xd0, 0xb1, 0x55, 0x9c, 0x83,
            0xef, 0x5b, 0x04, 0x44, 0x5c, 0xc4, 0x58, 0x1c, 0x8e, 0x86, 0xd8, 0x22, 0x4e, 0xdd,
            0xd0, 0x9f, 0x11, 0x57,
        ];
        // p - 1, p, p + 1
        let mut i = 0;
        while i < 3 {
            let mut v = [0xffu8; 32];
            v[0] = 0xec + i as u8;
            v[31] = 0x7f;
            p[4 + i] = v;
            i += 1;
        }
        p
    };

    /// Every encoding of a small-order point: each u-coordinate with bit 255
    /// clear and set (X25519 ignores that bit, so both reach the same point).
    pub(crate) fn small_order_encodings() -> Vec<[u8; 32]> {
        SMALL_ORDER_U
            .iter()
            .flat_map(|u| {
                let mut high = *u;
                high[31] |= 0x80;
                [*u, high]
            })
            .collect()
    }

    /// An intro whose ephemeral key is `point`, sealed under the all-zero key
    /// that a small-order point produces.
    pub(crate) fn intro_sealed_under_zero_key(point: &[u8; 32], payload: &[u8]) -> Vec<u8> {
        let cipher = ChaCha20Poly1305::new(&[0u8; 32].into());
        let ciphertext = cipher
            .encrypt(&Nonce::default(), payload)
            .expect("encryption");
        let mut packet = vec![PACKET_TYPE_INTRO];
        packet.extend_from_slice(point);
        packet.extend_from_slice(&ciphertext);
        packet
    }

    #[test]
    fn an_intro_with_a_small_order_ephemeral_key_is_refused() {
        let keypair = TransportKeypair::new();
        let encodings = small_order_encodings();
        assert_eq!(encodings.len(), 14);
        for (i, point) in encodings.iter().enumerate() {
            // The fixture really is small order: without this, a mistyped
            // point would also fail to decrypt (under a non-zero key) and the
            // assertion below would pass without the refusal.
            assert!(
                !keypair
                    .secret
                    .0
                    .diffie_hellman(&PublicKey::from(*point))
                    .was_contributory(),
                "encoding {i} is not a small-order point"
            );
            let packet = intro_sealed_under_zero_key(point, b"intro payload");
            assert_eq!(
                keypair.secret.decrypt(&packet),
                Err(DecryptionError::DecryptionFailed),
                "encoding {i} must not yield a usable shared secret"
            );
        }
    }

    #[test]
    fn an_intro_from_an_honest_ephemeral_key_still_decrypts() {
        let keypair = TransportKeypair::new();
        for _ in 0..64 {
            let packet = keypair.public.encrypt(b"intro payload");
            assert_eq!(keypair.secret.decrypt(&packet).unwrap(), b"intro payload");
        }
    }
}

#[cfg(test)]
mod public_key_equality_tests {
    use super::*;
    use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};

    /// Encodings around every boundary of `is_canonical_u_coordinate`.
    fn encodings() -> Vec<[u8; 32]> {
        let with = |first: u8, middle: u8, last: u8| {
            let mut bytes = [middle; 32];
            bytes[0] = first;
            bytes[31] = last;
            bytes
        };
        let mut all = vec![
            with(0, 0, 0),          // 0
            with(1, 0, 0),          // 1
            with(18, 0, 0),         // 18
            with(0xec, 0xff, 0x7f), // p - 1, the largest canonical value
            with(0xed, 0xff, 0x7f), // p, an alias of 0
            with(0xee, 0xff, 0x7f), // p + 1, an alias of 1
            with(0xff, 0xff, 0x7f), // p + 18, an alias of 18
            with(0xff, 0xff, 0x7e),
            with(0xff, 0xfe, 0x7f),
            with(0, 0, 0x80),       // 0 with the ignored top bit set
            with(0xed, 0xff, 0xff), // p with the ignored top bit set
            with(0xec, 0xff, 0xff), // p - 1 with the ignored top bit set
        ];
        // Only byte 30 tells this from p.
        let mut below_p = with(0xed, 0xff, 0x7f);
        below_p[30] = 0xfe;
        all.push(below_p);
        // A real key, and the same key with the ignored top bit set.
        let real = *TransportKeypair::new().public().as_bytes();
        let mut aliased = real;
        aliased[31] |= 0x80;
        all.extend([real, aliased]);
        all
    }

    #[test]
    fn equality_and_hash_match_the_field_element_comparison() {
        let hasher = BuildHasherDefault::<DefaultHasher>::default();
        let mut equal_but_differently_encoded = 0;
        for a in encodings() {
            let (key_a, dalek_a) = (TransportPublicKey::from_bytes(a), PublicKey::from(a));
            assert_eq!(
                hasher.hash_one(&key_a),
                hasher.hash_one(dalek_a),
                "hash of {a:02x?}"
            );
            for b in encodings() {
                let (key_b, dalek_b) = (TransportPublicKey::from_bytes(b), PublicKey::from(b));
                assert_eq!(key_a == key_b, dalek_a == dalek_b, "{a:02x?} vs {b:02x?}");
                if key_a == key_b {
                    assert_eq!(hasher.hash_one(&key_a), hasher.hash_one(&key_b));
                    equal_but_differently_encoded += usize::from(a != b);
                }
            }
        }
        assert!(equal_but_differently_encoded > 0, "no aliased pair tested");
    }

    #[test]
    fn canonical_check_agrees_with_field_reduction_at_the_boundaries() {
        for bytes in encodings() {
            // Canonical means below p as a 256-bit number, which also rules
            // out a set top bit.
            let mut big_endian = bytes;
            big_endian.reverse();
            let mut prime = [0xffu8; 32];
            prime[0] = 0x7f;
            prime[31] = 0xed;
            assert_eq!(
                is_canonical_u_coordinate(&bytes),
                big_endian < prime,
                "{bytes:02x?}"
            );
        }
    }

    #[test]
    fn generated_keys_take_the_fast_path() {
        for _ in 0..64 {
            assert!(is_canonical_u_coordinate(
                TransportKeypair::new().public().as_bytes()
            ));
        }
    }
}
