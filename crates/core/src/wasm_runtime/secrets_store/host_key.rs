//! Keeping the node KEK in the key store of the app that embeds the node.
//!
//! The KEK normally sits in `secrets_dir/node_kek`, so a copy of the app's
//! files, such as a phone backup, can decrypt the secrets beside it. An app
//! that sets `Secrets::host_key_store` holds the key instead, and an existing
//! file is moved over on the next start.
//!
//! Losing or replacing the right key loses the secrets, so every step here
//! keeps the old copy until the new one is proven: a key is read back from the
//! app's store before the marker names it, and the file goes last. When the
//! evidence does not say which key is right, this fails and changes nothing.

use std::path::Path;

use zeroize::Zeroizing;

use super::kek_check::KekCheckState;
use super::store::inspect_kek_check;
use crate::config::kek::FileKek;
use crate::config::{
    HostKeyStore, KEK_SIZE, KekBackend, KekBackendKind, KekError, Secrets, read_backend_marker,
    replace_backend_marker,
};

type Kek = Zeroizing<[u8; KEK_SIZE]>;

/// The node's KEK, from the app's key store. Moves it there first when it is
/// still in `node_kek`, and generates one when the node has no secrets yet.
///
/// The caller must hold the node's database open, which keeps any other node
/// out of `secrets_dir`.
pub(super) fn resolve(
    secrets_dir: &Path,
    secrets: &Secrets,
    store: &dyn HostKeyStore,
    generate: impl FnOnce() -> Kek,
) -> Result<(KekBackendKind, Kek), KekError> {
    // Executors of one node open their stores one after another, but nothing
    // promises it, and two first starts must not each generate a key.
    static RESOLVING: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    let _resolving = RESOLVING.lock();

    // Whether `kek` can be taken for the key that wrote the secrets on disk.
    let fits = |kek: &Kek| {
        let found = inspect_kek_check(secrets_dir, kek, secrets);
        found.state != KekCheckState::Mismatch
            && found
                .census
                .is_none_or(|c| c.io_errors == 0 && (c.undecryptable == 0 || c.kek > 0))
    };
    let marker = read_backend_marker(secrets_dir)?;
    let file = FileKek::new(secrets_dir);
    match marker {
        Some(KekBackendKind::Host) => {
            if let Some(kek) = store.load()? {
                // Not `fits`: one unreadable entry must not stop a node whose
                // key was already accepted.
                if inspect_kek_check(secrets_dir, &kek, secrets).state == KekCheckState::Mismatch {
                    return Err(refuse("its key does not match this node's secrets"));
                }
                remove_leftover_file(&file, &kek);
                return Ok((KekBackendKind::Host, kek));
            }
            // The app lost the key before `node_kek` was removed.
            let kek = file.load()?.filter(|kek| fits(kek)).ok_or_else(|| {
                refuse("it no longer has this node's key, so its secrets cannot be read")
            })?;
            save_and_confirm(store, &kek)?;
            // The file stays until a later start finds the key in the app.
            return Ok((KekBackendKind::Host, kek));
        }
        Some(other @ (KekBackendKind::Keyring | KekBackendKind::Systemd)) => {
            return Err(refuse(&format!(
                "this node's key is in the `{other}` backend, which cannot be moved"
            )));
        }
        Some(KekBackendKind::File) | None => {}
    }

    if let Some(kek) = file.load()? {
        if !fits(&kek) {
            return Err(refuse(
                "node_kek could not be matched to this node's secrets, so it was not moved",
            ));
        }
        match store.load()? {
            Some(held) if held == kek => {}
            // Never overwritten: it may be the only copy of another node's key.
            Some(_) => {
                return Err(refuse(
                    "it already holds a different key from this node's node_kek",
                ));
            }
            None => save_and_confirm(store, &kek)?,
        }
        replace_backend_marker(secrets_dir, KekBackendKind::Host)?;
        remove_leftover_file(&file, &kek);
        tracing::info!("Moved the node KEK into the app's key store");
        return Ok((KekBackendKind::Host, kek));
    }

    let kek = match store.load()? {
        // The app was reinstalled (the iOS Keychain outlives it), or a move
        // was cut short after the file was removed.
        Some(held) => {
            if !fits(&held) {
                return Err(refuse(
                    "its key could not be matched to this node's secrets",
                ));
            }
            held
        }
        None if marker.is_some() => {
            return Err(refuse("neither it nor node_kek has this node's key"));
        }
        None => {
            let kek = generate();
            if !fits(&kek) {
                return Err(refuse(
                    "it has no key, but this node already has secrets that need one",
                ));
            }
            save_and_confirm(store, &kek)?;
            kek
        }
    };
    replace_backend_marker(secrets_dir, KekBackendKind::Host)?;
    Ok((KekBackendKind::Host, kek))
}

fn refuse(reason: &str) -> KekError {
    KekError::Host(reason.to_string())
}

fn save_and_confirm(store: &dyn HostKeyStore, kek: &Kek) -> Result<(), KekError> {
    store.save(kek)?;
    match store.load()? {
        Some(stored) if stored == *kek => Ok(()),
        Some(_) | None => Err(refuse("it did not return the key it was just given")),
    }
}

/// Remove `node_kek` when it only repeats the key the app holds. A failure is
/// not fatal: the next start tries again.
fn remove_leftover_file(file: &FileKek, kek: &Kek) {
    let removed = match file.load() {
        Ok(None) => return,
        Ok(Some(left)) if left == *kek => file.delete(),
        Ok(Some(_)) => {
            tracing::warn!("node_kek differs from the key in the app's key store; leaving it");
            return;
        }
        Err(e) => Err(e),
    };
    if let Err(e) = removed {
        tracing::warn!("could not remove node_kek after moving it: {e}");
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use freenet_stdlib::prelude::*;
    use parking_lot::Mutex;

    use super::super::store::SecretsStore;
    use super::super::user::SecretScope;
    use super::*;
    use crate::config::HostKeyStoreHandle;
    use crate::contract::storages::Storage;

    const KEK_A: [u8; KEK_SIZE] = [0xA1; KEK_SIZE];
    const KEK_B: [u8; KEK_SIZE] = [0xB2; KEK_SIZE];

    /// An app's key store that can be told to misbehave.
    #[derive(Default)]
    struct AppStore {
        key: Mutex<Option<[u8; KEK_SIZE]>>,
        load_fails: bool,
        save_fails: bool,
        drops_saves: bool,
    }

    impl AppStore {
        fn holding(key: [u8; KEK_SIZE]) -> Self {
            Self {
                key: Mutex::new(Some(key)),
                ..Default::default()
            }
        }
    }

    impl HostKeyStore for AppStore {
        fn load(&self) -> Result<Option<Kek>, KekError> {
            if self.load_fails {
                return Err(KekError::Host("locked".into()));
            }
            Ok(self.key.lock().map(Zeroizing::new))
        }

        fn save(&self, kek: &[u8; KEK_SIZE]) -> Result<(), KekError> {
            if self.save_fails {
                return Err(KekError::Host("full".into()));
            }
            if !self.drops_saves {
                *self.key.lock() = Some(*kek);
            }
            Ok(())
        }
    }

    struct Node {
        _tmp: tempfile::TempDir,
        secrets_dir: PathBuf,
        db_dir: PathBuf,
    }

    impl Node {
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let secrets_dir = tmp.path().join("secrets");
            let db_dir = tmp.path().join("db");
            std::fs::create_dir_all(&secrets_dir).unwrap();
            std::fs::create_dir_all(&db_dir).unwrap();
            Self {
                _tmp: tmp,
                secrets_dir,
                db_dir,
            }
        }

        fn write_file_key(&self, key: &[u8; KEK_SIZE]) {
            std::fs::write(self.secrets_dir.join("node_kek"), key).unwrap();
        }

        fn write_marker(&self, marker: &str) {
            std::fs::write(self.secrets_dir.join("kek_backend"), marker).unwrap();
        }

        fn file_key(&self) -> Option<Vec<u8>> {
            std::fs::read(self.secrets_dir.join("node_kek")).ok()
        }

        fn marker(&self) -> Option<KekBackendKind> {
            read_backend_marker(&self.secrets_dir).unwrap()
        }

        fn resolve(&self, store: &AppStore) -> Result<(KekBackendKind, Kek), KekError> {
            resolve(&self.secrets_dir, &Secrets::default(), store, || {
                Zeroizing::new(KEK_B)
            })
        }

        async fn open(&self, store: Option<Arc<AppStore>>) -> SecretsStore {
            let mut secrets = Secrets::default();
            secrets.host_key_store = store.map(|s| HostKeyStoreHandle(s));
            let db = Storage::new(&self.db_dir).await.unwrap();
            SecretsStore::new(self.secrets_dir.clone(), secrets, db).unwrap()
        }

        /// A node whose one secret was written with KEK A from `node_kek`.
        async fn with_secret() -> Self {
            let node = Self::new();
            node.write_file_key(&KEK_A);
            node.write_marker("file");
            node.open(None)
                .await
                .store_secret(
                    &delegate(),
                    &SecretsId::new(b"id".to_vec()),
                    SecretScope::Local,
                    Zeroizing::new(b"identity".to_vec()),
                )
                .unwrap();
            node
        }

        /// The same node after its key metadata is lost.
        async fn with_secret_and_no_key() -> Self {
            let node = Self::with_secret().await;
            std::fs::remove_file(node.secrets_dir.join("node_kek")).unwrap();
            std::fs::remove_file(node.secrets_dir.join("kek_backend")).unwrap();
            node
        }
    }

    fn delegate() -> DelegateKey {
        Delegate::from((&vec![1].into(), &vec![].into()))
            .key()
            .clone()
    }

    fn read_secret(store: &SecretsStore) -> Vec<u8> {
        store
            .get_secret(
                &delegate(),
                &SecretsId::new(b"id".to_vec()),
                SecretScope::Local,
            )
            .unwrap()
            .to_vec()
    }

    #[test]
    fn a_new_node_keeps_its_key_only_in_the_app() {
        let node = Node::new();
        let app = AppStore::default();
        let (kind, kek) = node.resolve(&app).unwrap();
        assert_eq!((kind, *kek), (KekBackendKind::Host, KEK_B));
        assert_eq!(*app.key.lock(), Some(KEK_B));
        assert_eq!(node.marker(), Some(KekBackendKind::Host));
        assert_eq!(node.file_key(), None);
        // And finds it again.
        assert_eq!(*node.resolve(&app).unwrap().1, KEK_B);
    }

    #[tokio::test]
    async fn moving_the_key_keeps_the_secrets_readable() {
        let node = Node::with_secret().await;
        let app = Arc::new(AppStore::default());
        for _ in 0..2 {
            let store = node.open(Some(app.clone())).await;
            assert_eq!(store.kek_backend(), KekBackendKind::Host);
            assert_eq!(read_secret(&store), b"identity");
            assert_eq!(*app.key.lock(), Some(KEK_A));
            assert_eq!(node.file_key(), None);
        }
    }

    #[test]
    fn a_move_cut_short_is_finished_on_the_next_start() {
        // Saved, but the marker was not replaced yet.
        let node = Node::new();
        node.write_file_key(&KEK_A);
        node.write_marker("file");
        assert_eq!(*node.resolve(&AppStore::holding(KEK_A)).unwrap().1, KEK_A);
        assert_eq!(node.marker(), Some(KekBackendKind::Host));
        assert_eq!(node.file_key(), None);

        // The marker was replaced, but the file was not removed yet.
        node.write_file_key(&KEK_A);
        assert_eq!(*node.resolve(&AppStore::holding(KEK_A)).unwrap().1, KEK_A);
        assert_eq!(node.file_key(), None);

        // The file's removal reached the disk and the new marker did not.
        node.write_marker("file");
        assert_eq!(*node.resolve(&AppStore::holding(KEK_A)).unwrap().1, KEK_A);
        assert_eq!(node.marker(), Some(KekBackendKind::Host));
    }

    #[test]
    fn a_store_that_fails_leaves_the_file_in_charge() {
        for app in [
            AppStore {
                load_fails: true,
                ..Default::default()
            },
            AppStore {
                save_fails: true,
                ..Default::default()
            },
            AppStore {
                drops_saves: true,
                ..Default::default()
            },
        ] {
            let node = Node::new();
            node.write_file_key(&KEK_A);
            node.write_marker("file");
            assert!(node.resolve(&app).is_err());
            assert_eq!(node.marker(), Some(KekBackendKind::File));
            assert_eq!(node.file_key(), Some(KEK_A.to_vec()));
        }
    }

    /// The app's store can be locked, as a Keychain is before the first unlock.
    /// That is not a lost key, so the leftover file must not stand in for it.
    #[test]
    fn a_locked_app_store_does_not_fall_back_to_the_file() {
        let node = Node::new();
        node.write_file_key(&KEK_A);
        node.write_marker("host");
        let app = AppStore {
            load_fails: true,
            ..Default::default()
        };
        assert!(node.resolve(&app).is_err());
        assert_eq!(*app.key.lock(), None);
        assert_eq!(node.marker(), Some(KekBackendKind::Host));
        assert_eq!(node.file_key(), Some(KEK_A.to_vec()));
    }

    #[test]
    fn a_new_node_does_not_start_on_a_key_the_app_failed_to_keep() {
        for app in [
            AppStore {
                load_fails: true,
                ..Default::default()
            },
            AppStore {
                save_fails: true,
                ..Default::default()
            },
            AppStore {
                drops_saves: true,
                ..Default::default()
            },
        ] {
            let node = Node::new();
            assert!(node.resolve(&app).is_err());
            assert_eq!(node.marker(), None);
        }
    }

    #[test]
    fn a_different_key_in_the_app_is_never_overwritten() {
        for marker in [Some("file"), None] {
            let node = Node::new();
            node.write_file_key(&KEK_A);
            if let Some(marker) = marker {
                node.write_marker(marker);
            }
            let app = AppStore::holding(KEK_B);
            assert!(node.resolve(&app).is_err());
            assert_eq!(*app.key.lock(), Some(KEK_B));
            assert_eq!(node.file_key(), Some(KEK_A.to_vec()));
        }
    }

    #[test]
    fn a_lost_key_is_an_error_and_not_a_new_key() {
        for marker in ["host", "file"] {
            let node = Node::new();
            node.write_marker(marker);
            let app = AppStore::default();
            assert!(node.resolve(&app).is_err());
            assert_eq!(*app.key.lock(), None);
        }
    }

    #[tokio::test]
    async fn no_key_is_generated_over_secrets_that_need_another() {
        let node = Node::with_secret_and_no_key().await;
        let app = AppStore::default();
        assert!(node.resolve(&app).is_err());
        assert_eq!(*app.key.lock(), None);
        assert_eq!(node.marker(), None);
    }

    #[tokio::test]
    async fn a_key_found_in_the_app_must_fit_the_secrets() {
        let node = Node::with_secret_and_no_key().await;
        assert!(node.resolve(&AppStore::holding(KEK_B)).is_err());
        assert_eq!(node.marker(), None);
        assert_eq!(*node.resolve(&AppStore::holding(KEK_A)).unwrap().1, KEK_A);
        assert_eq!(node.marker(), Some(KekBackendKind::Host));
    }

    #[tokio::test]
    async fn a_file_key_that_does_not_fit_is_not_moved() {
        let node = Node::with_secret().await;
        node.write_file_key(&KEK_B);
        let app = AppStore::default();
        assert!(node.resolve(&app).is_err());
        assert_eq!(*app.key.lock(), None);
        assert_eq!(node.marker(), Some(KekBackendKind::File));
        assert_eq!(node.file_key(), Some(KEK_B.to_vec()));
    }

    #[tokio::test]
    async fn a_moved_node_does_not_start_on_a_key_that_does_not_fit() {
        let node = Node::with_secret().await;
        node.write_marker("host");
        assert!(node.resolve(&AppStore::holding(KEK_B)).is_err());
        assert_eq!(node.file_key(), Some(KEK_A.to_vec()));
    }

    #[tokio::test]
    async fn a_key_the_app_lost_is_saved_again_from_a_fitting_file() {
        let node = Node::with_secret().await;
        node.write_marker("host");
        let app = AppStore::default();
        assert_eq!(*node.resolve(&app).unwrap().1, KEK_A);
        assert_eq!(*app.key.lock(), Some(KEK_A));
        assert_eq!(node.file_key(), Some(KEK_A.to_vec()));
        // Removed once a later start finds the key in the app.
        node.resolve(&app).unwrap();
        assert_eq!(node.file_key(), None);

        node.write_file_key(&KEK_B);
        let app = AppStore::default();
        assert!(node.resolve(&app).is_err());
        assert_eq!(*app.key.lock(), None);
        assert_eq!(node.file_key(), Some(KEK_B.to_vec()));
    }

    #[test]
    fn a_leftover_file_with_another_key_is_kept() {
        let node = Node::new();
        node.write_marker("host");
        node.write_file_key(&KEK_B);
        assert_eq!(*node.resolve(&AppStore::holding(KEK_A)).unwrap().1, KEK_A);
        assert_eq!(node.file_key(), Some(KEK_B.to_vec()));
    }

    #[test]
    fn other_backends_are_refused() {
        for marker in ["keyring", "systemd"] {
            let node = Node::new();
            node.write_marker(marker);
            assert!(node.resolve(&AppStore::default()).is_err());
            assert!(node.marker().is_some_and(|m| m.as_str() == marker));
        }
    }

    #[tokio::test]
    async fn without_the_app_the_secrets_stay_closed() {
        let node = Node::with_secret().await;
        drop(node.open(Some(Arc::new(AppStore::default()))).await);
        let db = Storage::new(&node.db_dir).await.unwrap();
        let err = SecretsStore::new(node.secrets_dir.clone(), Secrets::default(), db)
            .err()
            .unwrap();
        assert!(err.to_string().contains("held by the app"), "{err}");
        assert_eq!(node.file_key(), None);
    }
}
