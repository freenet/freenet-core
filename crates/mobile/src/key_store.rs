//! The host app's key store for the node's secrets key.
//!
//! Core encrypts delegate secrets with one key per node and keeps it in a file
//! beside them. Whoever copies the app's files, such as a phone backup, then
//! has both. An app that passes a [`SecretKeyStore`] keeps the key in the iOS
//! Keychain or behind the Android Keystore instead, and Core moves an existing
//! key there on the next start.

use std::sync::{Arc, OnceLock};

use freenet::config::{HostKeyStore, HostKeyStoreHandle, KEK_SIZE, KekError};
use zeroize::Zeroizing;

use crate::settings::NodeMode;

/// Why the app's key store could not do what was asked. `reason` is logged,
/// so it must never contain key bytes.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum SecretKeyStoreError {
    #[error("{reason}")]
    Failed { reason: String },
}

// Without this an exception the app did not declare would panic the node.
impl From<uniffi::UnexpectedUniFFICallbackError> for SecretKeyStoreError {
    fn from(err: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed { reason: err.reason }
    }
}

/// Keeps the node's secrets key for the app. Losing the key loses every
/// delegate secret, so:
///
/// - Use a separate store for every `data_dir`. `name` only tells apart the
///   modes inside one.
/// - Return `None` from `load` only when there is no key. A locked device or
///   any other failure must be an error.
/// - Return from `save` only once the key would survive a power loss: Core
///   removes its own copy next. On Android that means `commit()`, not `apply()`.
/// - Make the key readable while the device is locked, once it has been unlocked
///   after a restart, if the node may start in the background.
///
/// Calls arrive on a runtime thread and may block.
#[uniffi::export(with_foreign)]
pub trait SecretKeyStore: Send + Sync {
    fn load(&self, name: String) -> Result<Option<Vec<u8>>, SecretKeyStoreError>;
    /// Store `key`. Must fail when there is already a key under `name`.
    fn save(&self, name: String, key: Vec<u8>) -> Result<(), SecretKeyStoreError>;
}

struct Adapter {
    store: Arc<dyn SecretKeyStore>,
    name: String,
    /// The key once the app has returned it. A running node opens its secrets
    /// again when it replaces an executor, which must not depend on the device
    /// being unlocked at that moment.
    loaded: OnceLock<Zeroizing<[u8; KEK_SIZE]>>,
}

fn failed(err: SecretKeyStoreError) -> KekError {
    KekError::Host(err.to_string())
}

impl HostKeyStore for Adapter {
    fn load(&self) -> Result<Option<Zeroizing<[u8; KEK_SIZE]>>, KekError> {
        if let Some(key) = self.loaded.get() {
            return Ok(Some(key.clone()));
        }
        let Some(bytes) = self.store.load(self.name.clone()).map_err(failed)? else {
            return Ok(None);
        };
        let bytes = Zeroizing::new(bytes);
        let mut key = Zeroizing::new([0u8; KEK_SIZE]);
        if bytes.len() != KEK_SIZE {
            return Err(KekError::InvalidLength {
                actual: bytes.len(),
                expected: KEK_SIZE,
            });
        }
        key.copy_from_slice(&bytes);
        Ok(Some(self.loaded.get_or_init(|| key).clone()))
    }

    fn save(&self, kek: &[u8; KEK_SIZE]) -> Result<(), KekError> {
        self.store
            .save(self.name.clone(), kek.to_vec())
            .map_err(failed)
    }
}

/// Core's handle for the key of the node in `mode`: each mode has its own
/// secrets directory, so its own key.
pub(crate) fn handle(store: Arc<dyn SecretKeyStore>, mode: NodeMode) -> HostKeyStoreHandle {
    HostKeyStoreHandle(Arc::new(Adapter {
        store,
        name: format!("node-kek-{}", mode.dir_name()),
        loaded: OnceLock::new(),
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use parking_lot::Mutex;

    use super::*;

    /// Answers each `load` with the next scripted key, then fails like a
    /// locked device.
    struct Script(Mutex<VecDeque<Option<Vec<u8>>>>);

    impl SecretKeyStore for Script {
        fn load(&self, _name: String) -> Result<Option<Vec<u8>>, SecretKeyStoreError> {
            self.0
                .lock()
                .pop_front()
                .ok_or(SecretKeyStoreError::Failed {
                    reason: "locked".into(),
                })
        }

        fn save(&self, _name: String, _key: Vec<u8>) -> Result<(), SecretKeyStoreError> {
            Ok(())
        }
    }

    fn scripted(answers: impl IntoIterator<Item = Option<Vec<u8>>>) -> HostKeyStoreHandle {
        let script = Script(Mutex::new(answers.into_iter().collect()));
        handle(Arc::new(script), NodeMode::Local)
    }

    #[test]
    fn a_key_read_once_stays_readable_when_the_device_locks() {
        let store = scripted([None, Some(vec![7; KEK_SIZE])]).0;
        // "No key" is asked again: the node may save one in between.
        assert!(store.load().unwrap().is_none());
        for _ in 0..2 {
            assert_eq!(*store.load().unwrap().unwrap(), [7; KEK_SIZE]);
        }
    }

    #[test]
    fn a_key_of_the_wrong_length_is_an_error_and_not_a_missing_key() {
        for len in [0, KEK_SIZE - 1, KEK_SIZE + 1] {
            let err = scripted([Some(vec![7; len])]).0.load().unwrap_err();
            assert!(
                matches!(err, KekError::InvalidLength { actual, .. } if actual == len),
                "{err:?}"
            );
        }
    }
}
