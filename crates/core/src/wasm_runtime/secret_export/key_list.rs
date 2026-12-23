//! Combining a delegate's own list of its keys on import.
//!
//! A delegate that serves a key-value store to its app cannot enumerate its
//! secrets on older nodes, so it keeps the list of stored keys in a secret of
//! its own. River's chat delegate stores it as `<app contract id>:::key_index`,
//! the CBOR map `{"keys": [<key bytes>, ...]}`, and shows only the rooms listed
//! there.
//!
//! Import treats every other secret as opaque: on a collision one side wins. For
//! the key list that loses data from the user's point of view. Someone who
//! opened River on their own peer and then moved their rooms there kept the
//! peer's list, so the moved rooms were stored and never shown, while the import
//! reported success. The list is therefore the one secret that is combined. An
//! app that keeps its list in another form still gets the ordinary rule.
//!
//! The fix is here rather than in River's delegate because changing that
//! delegate's code changes its key, and it would not help the delegates already
//! deployed.

use std::collections::HashSet;

use freenet_stdlib::prelude::{DelegateKey, SecretsId};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use super::TargetScope;
use crate::wasm_runtime::secrets_store::SecretsStore;

/// How the raw name of a key list ends.
const KEY_LIST_NAME_SUFFIX: &[u8] = b"::key_index";

/// The stored form of a key list. Unknown fields make it something else, which
/// is left alone rather than rewritten without them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyList {
    keys: Vec<Vec<u8>>,
}

/// Decrypted bytes, so wiped like the rest of the import's plaintext.
impl Drop for KeyList {
    fn drop(&mut self) {
        self.keys.zeroize();
    }
}

impl KeyList {
    /// `None` unless `bytes` is exactly one key list.
    fn decode(mut bytes: &[u8]) -> Option<Self> {
        let list = ciborium::de::from_reader(&mut bytes).ok()?;
        bytes.is_empty().then_some(list)
    }

    fn encode(&self) -> Option<Zeroizing<Vec<u8>>> {
        let mut out = Zeroizing::new(Vec::new());
        ciborium::ser::into_writer(self, &mut *out).ok()?;
        Some(out)
    }
}

/// Whether `plaintext` has the form of a key list.
pub(super) fn is_key_list(plaintext: &[u8]) -> bool {
    KeyList::decode(plaintext).is_some()
}

/// What to do with a bundle entry, given what is stored under its name.
pub(super) enum Collision {
    /// Apply the ordinary collision rule.
    Ordinary,
    /// Keep the stored value whatever `overwrite` says.
    KeepStored,
    /// Store this list: the stored keys in their order, then the new ones.
    Combined(Zeroizing<Vec<u8>>),
}

/// Decide how to import `incoming` over what is stored under its name.
///
/// Two key lists are combined. The exception is a stored list that already has
/// every key, which the ordinary rule keeps; with `overwrite` it is combined
/// too, since that rule would drop the stored keys the bundle lacks.
pub(super) fn resolve(
    store: &SecretsStore,
    delegate: &DelegateKey,
    secret_hash: &[u8; 32],
    target_scope: &TargetScope,
    incoming: &[u8],
    overwrite: bool,
) -> Collision {
    let Some(incoming) = KeyList::decode(incoming) else {
        return Collision::Ordinary;
    };
    // Nothing stored, or a value that cannot be read: nothing to combine with.
    let Ok(stored) = store.read_secret_by_hash(delegate, secret_hash, &target_scope.as_scope())
    else {
        return Collision::Ordinary;
    };
    let named_key_list = match raw_name(store, delegate, secret_hash, target_scope) {
        Ok(name) => name.map(|name| name.ends_with(KEY_LIST_NAME_SUFFIX)),
        // The stored value may be a key list, which replacing would lose, or
        // something else, which must not be combined. Importing again once the
        // names are readable settles it.
        Err(e) => {
            tracing::warn!(
                delegate = %delegate.encode(),
                error = %e,
                "Import kept a stored secret that may be a key list: the secret names are \
                 unreadable. Import again to add the moved data"
            );
            return Collision::KeepStored;
        }
    };
    let Some(mut list) = KeyList::decode(&stored) else {
        if named_key_list == Some(true) {
            tracing::warn!(
                delegate = %delegate.encode(),
                replaced = overwrite,
                "Import could not combine a delegate's key list: the stored one has an unknown \
                 format. The app may not show data from the side whose list was dropped"
            );
        }
        return Collision::Ordinary;
    };
    if named_key_list == Some(false) {
        return Collision::Ordinary;
    }

    let before = list.keys.len();
    let additions: Vec<Vec<u8>> = {
        let mut seen: HashSet<&[u8]> = list.keys.iter().map(Vec::as_slice).collect();
        incoming
            .keys
            .iter()
            .filter(|key| seen.insert(key.as_slice()))
            .cloned()
            .collect()
    };
    list.keys.extend(additions);
    let added = list.keys.len() - before;
    if added == 0 && !overwrite {
        return Collision::Ordinary;
    }
    tracing::info!(
        delegate = %delegate.encode(),
        kept = before,
        added,
        "Import combined a delegate's key list with the one already stored"
    );
    // Encoding into memory does not fail; if it did, keeping is the safe side.
    list.encode()
        .map_or(Collision::KeepStored, Collision::Combined)
}

/// The raw name of a stored secret, if the store knows it.
///
/// `Ok(None)` for a secret that itself arrived in an import (a bundle carries
/// only name hashes) and was not rewritten since, and for one missing from a
/// full or corrupt name registry (`list_secret_keys` lists a corrupt one as
/// empty, and retrying cannot help). Form alone then decides, so that a second
/// move still combines. The cost is that an unrelated secret of exactly this
/// form is combined as well.
///
/// `Err` only for an I/O error, which may pass.
fn raw_name(
    store: &SecretsStore,
    delegate: &DelegateKey,
    secret_hash: &[u8; 32],
    target_scope: &TargetScope,
) -> std::io::Result<Option<Vec<u8>>> {
    let names = store.list_secret_keys(delegate, target_scope.as_scope(), b"")?;
    Ok(names
        .into_iter()
        .find(|name| SecretsId::new(name.clone()).hash() == secret_hash))
}
