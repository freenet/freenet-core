use std::{path::Path, str::FromStr};

use freenet_stdlib::prelude::*;
use sqlx::{
    ConnectOptions, Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteRow},
};

use crate::wasm_runtime::{ContractError, StateStorage, StateStoreError};

/// Metadata about a hosted contract, persisted to survive restarts.
/// (Duplicated from redb.rs for sqlite feature-only builds)
#[derive(Debug, Clone, Copy)]
pub struct HostingMetadata {
    /// Milliseconds since UNIX epoch when contract was last accessed
    pub last_access_ms: u64,
    /// How the contract was accessed (0=Get, 1=Put, 2=Subscribe)
    pub access_type: u8,
    /// Size of the contract state in bytes
    pub size_bytes: u64,
    /// Code hash of the contract (needed to reconstruct ContractKey)
    pub code_hash: [u8; 32],
    /// Whether this contract was accessed by a local client (HTTP/WebSocket).
    pub local_client_access: bool,
}

impl HostingMetadata {
    pub fn new(
        last_access_ms: u64,
        access_type: u8,
        size_bytes: u64,
        code_hash: [u8; 32],
        local_client_access: bool,
    ) -> Self {
        Self {
            last_access_ms,
            access_type,
            size_bytes,
            code_hash,
            local_client_access,
        }
    }
}

async fn create_contracts_table(pool: &SqlitePool) -> Result<(), SqlDbError> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS states (
            contract        BLOB PRIMARY KEY,
                    state           BLOB,
                    params          BLOB
                )",
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn create_hosting_metadata_table(pool: &SqlitePool) -> Result<(), SqlDbError> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS hosting_metadata (
            contract        BLOB PRIMARY KEY,
            last_access_ms  INTEGER NOT NULL,
            access_type     INTEGER NOT NULL,
            size_bytes      INTEGER NOT NULL,
            code_hash       BLOB NOT NULL,
            local_client_access INTEGER NOT NULL DEFAULT 0
        )",
    )
    .execute(pool)
    .await?;

    // Migrate existing databases: add local_client_access column if missing.
    // CREATE TABLE IF NOT EXISTS won't alter an existing table's schema.
    // Ignore the error if the column already exists.
    drop(
        sqlx::query(
            "ALTER TABLE hosting_metadata ADD COLUMN local_client_access INTEGER NOT NULL DEFAULT 0",
        )
        .execute(pool)
        .await,
    );

    Ok(())
}

#[derive(Clone)]
pub struct Pool(SqlitePool);

impl Pool {
    #[cfg_attr(feature = "redb", allow(unused))]
    pub async fn new(db_dir: Option<&Path>) -> Result<Self, SqlDbError> {
        let opts = if let Some(db_dir) = db_dir {
            let file = db_dir.join("freenet.db");
            tracing::info!(
                db_file = ?file,
                phase = "store_init",
                "Loading contract store"
            );
            SqliteConnectOptions::new()
                .create_if_missing(true)
                .filename(file)
        } else {
            SqliteConnectOptions::from_str("sqlite::memory:").unwrap()
        };
        let opts = opts.log_statements(tracing::log::LevelFilter::Debug);
        let pool = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async move { SqlitePool::connect_with(opts).await })
        })
        .unwrap();
        create_contracts_table(&pool).await?;
        create_hosting_metadata_table(&pool).await?;
        Ok(Self(pool.clone()))
    }

    // ==================== Hosting Metadata Methods ====================

    /// Store hosting metadata for a contract.
    pub async fn store_hosting_metadata(
        &self,
        key: &ContractKey,
        metadata: HostingMetadata,
    ) -> Result<(), SqlDbError> {
        sqlx::query(
            "INSERT INTO hosting_metadata (contract, last_access_ms, access_type, size_bytes, code_hash, local_client_access)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT(contract) DO UPDATE SET
                last_access_ms = excluded.last_access_ms,
                access_type = excluded.access_type,
                size_bytes = excluded.size_bytes,
                code_hash = excluded.code_hash,
                local_client_access = MAX(hosting_metadata.local_client_access, excluded.local_client_access)",
        )
        .bind(key.as_bytes())
        .bind(metadata.last_access_ms as i64)
        .bind(metadata.access_type as i32)
        .bind(metadata.size_bytes as i64)
        .bind(metadata.code_hash.as_slice())
        .bind(i32::from(metadata.local_client_access))
        .execute(&self.0)
        .await?;
        Ok(())
    }

    /// Get hosting metadata for a contract.
    pub async fn get_hosting_metadata(
        &self,
        key: &ContractKey,
    ) -> Result<Option<HostingMetadata>, SqlDbError> {
        match sqlx::query(
            "SELECT last_access_ms, access_type, size_bytes, code_hash, local_client_access FROM hosting_metadata WHERE contract = ?",
        )
        .bind(key.as_bytes())
        .map(|row: SqliteRow| {
            let code_hash_vec: Vec<u8> = row.get("code_hash");
            let mut code_hash = [0u8; 32];
            if code_hash_vec.len() >= 32 {
                code_hash.copy_from_slice(&code_hash_vec[..32]);
            }
            HostingMetadata::new(
                row.get::<i64, _>("last_access_ms") as u64,
                row.get::<i32, _>("access_type") as u8,
                row.get::<i64, _>("size_bytes") as u64,
                code_hash,
                row.get::<i32, _>("local_client_access") != 0,
            )
        })
        .fetch_one(&self.0)
        .await
        {
            Ok(metadata) => Ok(Some(metadata)),
            Err(sqlx::Error::RowNotFound) => Ok(None),
            Err(e) => Err(SqlDbError::SqliteError(e)),
        }
    }

    /// Remove hosting metadata for a contract.
    pub async fn remove_hosting_metadata(&self, key: &ContractKey) -> Result<(), SqlDbError> {
        sqlx::query("DELETE FROM hosting_metadata WHERE contract = ?")
            .bind(key.as_bytes())
            .execute(&self.0)
            .await?;
        Ok(())
    }

    /// Load all hosting metadata from the database.
    pub async fn load_all_hosting_metadata(
        &self,
    ) -> Result<Vec<(Vec<u8>, HostingMetadata)>, SqlDbError> {
        let rows = sqlx::query(
            "SELECT contract, last_access_ms, access_type, size_bytes, code_hash, local_client_access FROM hosting_metadata",
        )
        .map(|row: SqliteRow| {
            let contract: Vec<u8> = row.get("contract");
            let code_hash_vec: Vec<u8> = row.get("code_hash");
            let mut code_hash = [0u8; 32];
            if code_hash_vec.len() >= 32 {
                code_hash.copy_from_slice(&code_hash_vec[..32]);
            }
            let metadata = HostingMetadata::new(
                row.get::<i64, _>("last_access_ms") as u64,
                row.get::<i32, _>("access_type") as u8,
                row.get::<i64, _>("size_bytes") as u64,
                code_hash,
                row.get::<i32, _>("local_client_access") != 0,
            );
            (contract, metadata)
        })
        .fetch_all(&self.0)
        .await?;
        Ok(rows)
    }

    /// Get the size of a contract's state.
    pub async fn get_state_size(&self, key: &ContractKey) -> Result<Option<u64>, SqlDbError> {
        match sqlx::query("SELECT LENGTH(state) as size FROM states WHERE contract = ?")
            .bind(key.as_bytes())
            .map(|row: SqliteRow| row.get::<i64, _>("size") as u64)
            .fetch_one(&self.0)
            .await
        {
            Ok(size) => Ok(Some(size)),
            Err(sqlx::Error::RowNotFound) => Ok(None),
            Err(e) => Err(SqlDbError::SqliteError(e)),
        }
    }

    /// Stored parameter size per contract instance id, read in one query
    /// (for charging parameters to the hosting cache and disk tracker on
    /// restore). Rows without parameters, or whose key is not 32 bytes, are
    /// skipped.
    pub async fn load_all_params_sizes(
        &self,
    ) -> Result<std::collections::HashMap<[u8; 32], u64>, SqlDbError> {
        let rows = sqlx::query(
            "SELECT contract, LENGTH(params) AS size FROM states WHERE params IS NOT NULL",
        )
        .map(|row: SqliteRow| (row.get::<Vec<u8>, _>("contract"), row.get::<i64, _>("size")))
        .fetch_all(&self.0)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|(contract, size)| {
                <[u8; 32]>::try_from(contract.as_slice())
                    .ok()
                    .map(|id| (id, size.max(0) as u64))
            })
            .collect())
    }

    /// Iterate all contract keys that have stored state.
    pub async fn iter_all_state_keys(&self) -> Result<Vec<Vec<u8>>, SqlDbError> {
        let rows = sqlx::query("SELECT contract FROM states")
            .map(|row: SqliteRow| row.get::<Vec<u8>, _>("contract"))
            .fetch_all(&self.0)
            .await?;
        Ok(rows)
    }
}

impl StateStorage for Pool {
    type Error = SqlDbError;

    async fn store(&self, key: ContractKey, state: WrappedState) -> Result<(), Self::Error> {
        let state_size = state.size() as u64;

        sqlx::query(
            "INSERT INTO states (contract, state)
                     VALUES ($1, $2)
                     ON CONFLICT(contract) DO UPDATE SET state = excluded.state
                     ",
        )
        .bind(key.as_bytes())
        .bind(state.as_ref())
        .execute(&self.0)
        .await?;

        // Also update hosting metadata to track this contract
        // This ensures the contract is reloaded into hosting cache on restart
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        // Default to PUT access type (1) since we're storing state
        // Store the code hash so we can reconstruct ContractKey on load
        let code_hash: [u8; 32] = **key.code_hash();
        let metadata = HostingMetadata::new(now_ms, 1, state_size, code_hash, false);
        self.store_hosting_metadata(&key, metadata).await?;

        Ok(())
    }

    async fn get(&self, key: &ContractKey) -> Result<Option<WrappedState>, Self::Error> {
        match sqlx::query("SELECT state FROM states WHERE contract = ?")
            .bind(key.as_bytes())
            .map(|row: SqliteRow| Some(WrappedState::new(row.get("state"))))
            .fetch_one(&self.0)
            .await
        {
            Ok(result) => Ok(result),
            Err(sqlx::Error::RowNotFound) => Ok(None),
            Err(_) => Err(SqlDbError::ContractNotFound),
        }
    }

    async fn exists(&self, key: &ContractKey) -> Result<bool, Self::Error> {
        match sqlx::query("SELECT 1 FROM states WHERE contract = ? AND state IS NOT NULL")
            .bind(key.as_bytes())
            .fetch_optional(&self.0)
            .await
        {
            Ok(row) => Ok(row.is_some()),
            Err(_) => Err(SqlDbError::ContractNotFound),
        }
    }

    async fn store_params(
        &self,
        key: ContractKey,
        params: Parameters<'static>,
    ) -> Result<(), Self::Error> {
        sqlx::query(
            "INSERT OR REPLACE INTO states (contract, params)
                     VALUES ($1, $2)
                     ON CONFLICT(contract) DO UPDATE SET params = excluded.params
                     ",
        )
        .bind(key.as_bytes())
        .bind(params.as_ref())
        .execute(&self.0)
        .await?;
        Ok(())
    }

    async fn get_params<'a>(
        &'a self,
        key: &'a ContractKey,
    ) -> Result<Option<Parameters<'static>>, Self::Error> {
        match sqlx::query("SELECT params FROM states WHERE contract = ?")
            .bind(key.as_bytes())
            // `params` is NULL for a row stored with state only.
            .map(|row: SqliteRow| {
                row.get::<Option<Vec<u8>>, _>("params")
                    .map(Parameters::from)
            })
            .fetch_one(&self.0)
            .await
        {
            Ok(result) => Ok(result),
            Err(sqlx::Error::RowNotFound) => Ok(None),
            Err(_) => Err(SqlDbError::ContractNotFound),
        }
    }

    async fn remove(&self, key: &ContractKey) -> Result<(), Self::Error> {
        // State and params share the `states` row; `hosting_metadata` is a
        // separate table. A `DELETE` of an absent row is a no-op, so this is
        // idempotent.
        sqlx::query("DELETE FROM states WHERE contract = ?")
            .bind(key.as_bytes())
            .execute(&self.0)
            .await?;
        sqlx::query("DELETE FROM hosting_metadata WHERE contract = ?")
            .bind(key.as_bytes())
            .execute(&self.0)
            .await?;
        Ok(())
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    //! Tests for the SQLite `StateStorage::remove` implementation — mirrors
    //! redb's `test_remove_deletes_state_and_params` so eviction-driven disk
    //! reclamation is covered on both storage backends.

    use super::*;

    fn make_test_key() -> ContractKey {
        let code = ContractCode::from(vec![1, 2, 3, 4]);
        let params = Parameters::from(vec![5, 6, 7, 8]);
        ContractKey::from_params_and_code(&params, &code)
    }

    /// `remove` deletes both the state and the params for a contract.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_remove_deletes_state_and_params() {
        // `Pool::new(None)` uses an in-memory database; `block_in_place` inside
        // it requires the multi-thread runtime flavor.
        let pool = Pool::new(None).await.expect("create in-memory sqlite pool");

        let key = make_test_key();
        let state = WrappedState::new(vec![1, 2, 3]);
        let params = Parameters::from(vec![10, 20, 30]);

        // Store state + params and confirm they are present.
        pool.store(key, state.clone()).await.unwrap();
        pool.store_params(key, params.clone()).await.unwrap();
        assert_eq!(pool.get(&key).await.unwrap(), Some(state));
        assert_eq!(pool.get_params(&key).await.unwrap(), Some(params));

        // Remove and confirm both are gone.
        pool.remove(&key).await.unwrap();
        assert_eq!(pool.get(&key).await.unwrap(), None);
        assert_eq!(pool.get_params(&key).await.unwrap(), None);
    }

    /// A row stored with state only has a NULL `params` column: `get_params`
    /// reports it as absent instead of failing to decode it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_params_of_a_state_only_row_is_none() {
        let pool = Pool::new(None).await.expect("create in-memory sqlite pool");
        let key = make_test_key();
        pool.store(key, WrappedState::new(vec![1, 2, 3]))
            .await
            .unwrap();
        assert_eq!(pool.get_params(&key).await.unwrap(), None);
    }

    /// `load_all_params_sizes` returns the stored parameter size per instance
    /// id and leaves out rows without parameters.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_load_all_params_sizes_reports_stored_params_only() {
        let pool = Pool::new(None).await.expect("create in-memory sqlite pool");
        let with_params = make_test_key();
        let code = ContractCode::from(vec![9, 9, 9]);
        let state_only = ContractKey::from_params_and_code(Parameters::from(vec![1]), &code);

        pool.store(with_params, WrappedState::new(vec![1]))
            .await
            .unwrap();
        pool.store_params(with_params, Parameters::from(vec![7u8; 300]))
            .await
            .unwrap();
        pool.store(state_only, WrappedState::new(vec![2]))
            .await
            .unwrap();

        let sizes = pool.load_all_params_sizes().await.unwrap();
        assert_eq!(sizes.len(), 1, "got {sizes:?}");
        let id: [u8; 32] = with_params.as_bytes().try_into().expect("32-byte id");
        assert_eq!(sizes.get(&id), Some(&300));
    }

    /// `remove` on a contract that was never stored is a no-op (idempotent):
    /// a `DELETE` of an absent row affects zero rows and must not error.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_remove_never_stored_is_idempotent() {
        let pool = Pool::new(None).await.expect("create in-memory sqlite pool");

        let key = make_test_key();
        pool.remove(&key)
            .await
            .expect("removing a never-stored contract should be Ok");

        // A second remove is equally harmless.
        pool.remove(&key)
            .await
            .expect("double remove should remain Ok");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_exists_requires_non_null_state() {
        let pool = Pool::new(None).await.expect("create in-memory sqlite pool");
        let key = make_test_key();

        assert!(!pool.exists(&key).await.unwrap());
        pool.store_params(key, Parameters::from(vec![7u8; 4]))
            .await
            .unwrap();
        assert!(
            !pool.exists(&key).await.unwrap(),
            "params-only row (state = NULL) must not report existing state"
        );
        pool.store(key, WrappedState::new(vec![1u8; 8]))
            .await
            .unwrap();
        assert!(pool.exists(&key).await.unwrap());
        pool.remove(&key).await.unwrap();
        assert!(!pool.exists(&key).await.unwrap());
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SqlDbError {
    #[error("Contract not found")]
    ContractNotFound,
    #[error(transparent)]
    SqliteError(#[from] sqlx::Error),
    #[error(transparent)]
    RuntimeError(#[from] ContractError),
    #[error("{0}")]
    IOError(#[from] std::io::Error),
    #[error(transparent)]
    StateStore(#[from] StateStoreError),
}
