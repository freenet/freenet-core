//! A node whose secrets key the app holds, driven the way Swift and Kotlin
//! drive it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use freenet_mobile::{
    MobileError, MobileNode, NodeMode, NodeSettings, SecretKeyStore, SecretKeyStoreError,
};
use futures::executor::block_on;

#[derive(Default)]
struct AppKeys {
    keys: Mutex<HashMap<String, Vec<u8>>>,
    locked: bool,
}

impl SecretKeyStore for AppKeys {
    fn load(&self, name: String) -> Result<Option<Vec<u8>>, SecretKeyStoreError> {
        if self.locked {
            return Err(SecretKeyStoreError::Failed {
                reason: "the device is locked".into(),
            });
        }
        Ok(self.keys.lock().unwrap().get(&name).cloned())
    }

    fn save(&self, name: String, key: Vec<u8>) -> Result<(), SecretKeyStoreError> {
        self.keys.lock().unwrap().insert(name, key);
        Ok(())
    }
}

fn settings(root: &Path) -> NodeSettings {
    NodeSettings {
        data_dir: root.join("data").display().to_string(),
        config_dir: root.join("config").display().to_string(),
        log_dir: root.join("logs").display().to_string(),
        cache_dir: None,
        mode: NodeMode::Local,
        preferred_ws_port: None,
        network_port: None,
        gateways: vec![],
        wasm_backend: None,
        log_filter: None,
        module_cache_budget_bytes: None,
        max_hosting_storage_bytes: None,
        max_hosting_disk_bytes: None,
    }
}

fn run_once(node: &Arc<MobileNode>) -> Result<(), MobileError> {
    block_on(node.clone().start())?;
    block_on(node.clone().stop())
}

/// Every `node_kek` below `dir`, wherever Core puts its secrets directory.
fn key_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(key_files(&path));
        } else if path.file_name().is_some_and(|name| name == "node_kek") {
            found.push(path);
        }
    }
    found
}

#[test]
fn a_new_node_leaves_no_key_in_its_files() {
    let root = tempfile::tempdir().unwrap();
    let app = Arc::new(AppKeys::default());
    let node = MobileNode::with_key_store(settings(root.path()), app.clone()).unwrap();
    run_once(&node).unwrap();
    run_once(&node).unwrap();
    assert_eq!(key_files(root.path()), Vec::<PathBuf>::new());
    let keys = app.keys.lock().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys["node-kek-local"].len(), 32);
}

#[test]
fn an_existing_key_file_moves_to_the_app() {
    let root = tempfile::tempdir().unwrap();
    run_once(&MobileNode::new(settings(root.path())).unwrap()).unwrap();
    let files = key_files(root.path());
    assert_eq!(files.len(), 1, "{files:?}");
    let before = std::fs::read(&files[0]).unwrap();

    let app = Arc::new(AppKeys::default());
    let node = MobileNode::with_key_store(settings(root.path()), app.clone()).unwrap();
    run_once(&node).unwrap();
    assert_eq!(app.keys.lock().unwrap()["node-kek-local"], before);
    assert_eq!(key_files(root.path()), Vec::<PathBuf>::new());

    // Without the app's key the node does not start, and makes no new one.
    let err = run_once(&MobileNode::new(settings(root.path())).unwrap()).unwrap_err();
    assert!(matches!(err, MobileError::SecretsKey { .. }), "{err:?}");
    run_once(&node).unwrap();
}

#[test]
fn a_locked_key_store_stops_the_start_and_keeps_the_file() {
    let root = tempfile::tempdir().unwrap();
    run_once(&MobileNode::new(settings(root.path())).unwrap()).unwrap();
    let app = Arc::new(AppKeys {
        locked: true,
        ..Default::default()
    });
    let node = MobileNode::with_key_store(settings(root.path()), app).unwrap();
    let err = run_once(&node).unwrap_err();
    assert!(matches!(err, MobileError::SecretsKey { .. }), "{err:?}");
    assert!(err.to_string().contains("the device is locked"), "{err}");
    assert_eq!(key_files(root.path()).len(), 1);
}
