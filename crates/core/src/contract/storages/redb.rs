use std::path::Path;
use std::sync::{Arc, Mutex};

use dashmap::DashMap;
use freenet_stdlib::prelude::*;
use redb::{
    Database, DatabaseError, ReadTransaction, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, StorageError, TableDefinition, TransactionError, WriteTransaction,
};

use crate::wasm_runtime::StateStorage;

/// Fraction of the memory the node may use that the redb page cache may hold.
const PAGE_CACHE_RAM_DIVISOR: usize = 32;

/// Floor for the redb page cache (16 MiB) — small enough for a tightly
/// constrained peer, large enough to keep the hot index pages resident.
const PAGE_CACHE_MIN_BYTES: usize = 16 * 1024 * 1024;

/// Ceiling for the redb page cache (1 GiB), which is also redb's own default, so
/// an unconstrained gateway keeps exactly the cache it had.
const PAGE_CACHE_MAX_BYTES: usize = 1024 * 1024 * 1024;

/// Page cache size for the contract database for a node with `total_ram`
/// bytes of effective memory: `clamp(total_ram / 32, 16 MiB, 1 GiB)`.
///
/// The cache is a maximum, not a reservation (redb fills it only as pages are
/// read), so lowering it costs extra reads on a working set larger than the
/// cache, never correctness.
pub(crate) fn page_cache_size_for(total_ram: usize) -> usize {
    (total_ram / PAGE_CACHE_RAM_DIVISOR).clamp(PAGE_CACHE_MIN_BYTES, PAGE_CACHE_MAX_BYTES)
}

/// Fallback total-RAM estimate (1 GiB) when the OS query fails, mirroring the
/// module and summary/delta caches' own fallbacks.
pub(crate) const PAGE_CACHE_FALLBACK_TOTAL_RAM_BYTES: usize = 1024 * 1024 * 1024;

/// Open (creating if needed) the contract database with a memory-composed page
/// cache. Every production open MUST go through this rather than
/// `Database::create`, which silently applies redb's 1 GiB default.
fn open_database_with_cache(
    db_path: &Path,
    page_cache_bytes: usize,
) -> Result<Database, DatabaseError> {
    redb::Builder::new()
        .set_cache_size(page_cache_bytes)
        .create(db_path)
}

/// Minimum reclaimable bytes before a startup compaction is worth the whole-file
/// rewrite it costs. Paired with [`MIN_COMPACTION_RECLAIM_FRACTION`].
const MIN_COMPACTION_RECLAIM_BYTES: u64 = 64 * 1024 * 1024;

/// Minimum reclaimable share of the file before compaction runs, so a large
/// database with proportionally trivial dead space is left alone.
const MIN_COMPACTION_RECLAIM_FRACTION: f64 = 0.25;

/// Records the file size the last compaction attempt settled at, so a database
/// that cannot be compacted further is not rewritten on every start.
///
/// redb's compaction leaves a variable amount of unreclaimable free space: a
/// gateway settled at 1.9% but a laptop peer at 28.4%, which is above the
/// gate's 25% fraction. Without this marker that peer re-ran a full (and
/// entirely futile) compaction pass on every single restart.
const COMPACTION_MARKER_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("compaction_marker");

/// Key under which the post-compaction file size is stored.
const COMPACTION_MARKER_KEY: &[u8] = b"settled_at_bytes";

/// Key under which the sum of `HostingMetadata::size_bytes` at settlement is
/// stored, paired with [`COMPACTION_MARKER_HELD_FOR_KEY`].
///
/// Stored as additional keys in [`COMPACTION_MARKER_TABLE`] so older releases
/// (which read only [`COMPACTION_MARKER_KEY`]) remain forward- and
/// backward-compatible without any schema change.
const COMPACTION_MARKER_HELD_KEY: &[u8] = b"settled_held_bytes";

/// Key recording the exact `settled_at_bytes` value that
/// [`COMPACTION_MARKER_HELD_KEY`] was written alongside. If a rollback to an
/// older release later compacts and overwrites only [`COMPACTION_MARKER_KEY`],
/// this mismatch detects the stale held-state value and falls back to comparing
/// current held state against `settled_at_bytes`.
const COMPACTION_MARKER_HELD_FOR_KEY: &[u8] = b"settled_held_for_bytes";

/// How much the file must grow past the last settled size before compaction is
/// worth attempting again. Compaction cannot help until genuinely new dead
/// space has accumulated, and the marker records where it bottomed out.
const COMPACTION_REGROWTH_FACTOR: f64 = 1.25;

/// Fraction of the held hosted-state sum at last compaction at or below which
/// the settled marker is lifted (a 40% drop).
///
/// redb reuses freed pages without shrinking the file, so a node that compacted
/// at e.g. 20 GiB and later trims to 5 GiB stays within
/// [`COMPACTION_REGROWTH_FACTOR`] forever unless a large drop in held state
/// also lifts the marker (#5853).
///
/// Stricter than `1.0 - MIN_COMPACTION_RECLAIM_FRACTION` (0.75) so normal
/// restart-to-restart hosting churn does not trigger futile stats walks, while
/// loose enough that desktop peers settled in the 8.5-10 GiB range or
/// restarting midway through #6729's paced shrink to 5 GiB still lift the
/// marker and reclaim their dead space.
const COMPACTION_HELD_SHRINK_FACTOR: f64 = 0.6;

/// Minimum free disk space on the database mount required before running
/// trailing-slack trim or [`Database::compact`].
///
/// redb compacts in-place by relocating high pages into lower free slots, which
/// normally reuses space inside the file on non-CoW mounts. However, even
/// `Database::drop` commits `ALLOCATOR_STATE_TABLE` before trimming, and
/// `compact()` can need transient disk space (buddy-allocator `grow()`, CoW
/// blocks on APFS/Btrfs/ZFS or sparse holes, and commit/repair metadata). An
/// `ENOSPC` mid-trim or mid-compaction can leave the file needing repair on
/// reopen, which fails startup on a full disk.
///
/// Pre-trim requires at least `MIN_COMPACTION_FREE_DISK_BYTES` (64 MiB) before
/// any stats walk or close/reopen. Pre-compaction scales as `in_use_bytes / 8`
/// clamped to `[MIN_COMPACTION_FREE_DISK_BYTES, MAX_COMPACTION_FREE_DISK_BYTES]`
/// (64-256 MiB): enough to protect a nearly full disk from `ENOSPC` during
/// startup compaction without trapping a tight-disk peer (e.g. 300 MiB free
/// with a bloated 20 GiB file) from reclaiming 15 GiB. On CoW filesystems with
/// snapshots (e.g. APFS) or heavily sparse files, a single relocation commit
/// can transiently need more than 256 MiB; if `compact()` exhausts the disk to
/// 0 bytes, no data is lost (redb's commit protocol preserves the last durable
/// slot), but reopening to repair will still require space to be freed first.
const MIN_COMPACTION_FREE_DISK_BYTES: u64 = 64 * 1024 * 1024;
const MAX_COMPACTION_FREE_DISK_BYTES: u64 = 256 * 1024 * 1024;
const COMPACTION_FREE_DISK_IN_USE_DIVISOR: u64 = 8;

/// Persisted snapshot of where the last compaction settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactionMarker {
    settled_bytes: u64,
    /// Sum of `HostingMetadata::size_bytes` when `settled_bytes` was recorded,
    /// or `None` if written (or later overwritten) by a pre-#5853 build.
    settled_held_bytes: Option<u64>,
}

/// Result of reading the held hosted-state sum from `HOSTING_METADATA_TABLE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldStateRead {
    /// Sum of `HostingMetadata::size_bytes` across valid 32-byte-keyed rows.
    Bytes(u64),
    /// `HOSTING_METADATA_TABLE` is absent or empty while `STATE_TABLE` still
    /// holds rows (an unmigrated legacy database, a crash before migration, or
    /// a test fixture without hosting metadata). Kept distinct from `Bytes(0)`
    /// so startup does not mistake unpopulated metadata for "all contracts
    /// evicted" or persist `settled_held_bytes = Some(0)` before
    /// `HostingManager::load_from_storage` runs.
    Unpopulated,
}

impl HeldStateRead {
    fn as_bytes(self) -> Option<u64> {
        match self {
            Self::Bytes(b) => Some(b),
            Self::Unpopulated => None,
        }
    }
}

/// Decision made by consulting [`CompactionMarker`] before running the
/// full-file `pages_in_use_bytes` walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerDecision {
    /// File has not regrown past the factor and held state has not shrunk
    /// past [`COMPACTION_HELD_SHRINK_FACTOR`].
    Skip,
    /// File grew past `settled_bytes * COMPACTION_REGROWTH_FACTOR`.
    Regrown,
    /// Held hosted state fell to at most `COMPACTION_HELD_SHRINK_FACTOR` of
    /// the recorded baseline (`settled_held_bytes`, or `settled_bytes` for a
    /// legacy marker).
    HeldShrank,
}

/// What the startup reclaim pass decided. Returned so the decision itself is
/// observable: asserting on the resulting file size cannot distinguish "the gate
/// declined" from "compaction ran and happened to reclaim little", which made an
/// earlier round of these tests pass with the gate entirely disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReclaimOutcome {
    /// File is below the absolute floor; skipped without measuring.
    BelowFloor,
    /// Measured, but the dead space did not clear both gates.
    NotWorthwhile,
    /// Trailing slack accounted for it; the free trim sufficed, no rewrite.
    TrimSufficed,
    /// A full compaction ran.
    Compacted,
    /// Already compacted at (about) this size and held state has not shrunk
    /// sharply; compaction cannot help until the file grows or state is shed.
    AlreadySettled,
    /// Not enough free space on the database mount to compact safely; skipped
    /// without updating the marker so a later restart can reclaim once space
    /// is available.
    InsufficientDiskSpace,
    /// Could not be determined (stat, stats, free-space read, or transaction
    /// failure); skipped.
    Undetermined,
}

#[cfg(test)]
thread_local! {
    static LAST_RECLAIM: std::cell::Cell<Option<ReclaimOutcome>> =
        const { std::cell::Cell::new(None) };
}

/// Record the reclaim decision so tests can assert on it. Compiled out of
/// non-test builds.
fn record_reclaim(outcome: ReclaimOutcome) -> ReclaimOutcome {
    #[cfg(test)]
    LAST_RECLAIM.with(|c| c.set(Some(outcome)));
    outcome
}

#[cfg(test)]
fn last_reclaim() -> Option<ReclaimOutcome> {
    LAST_RECLAIM.with(|c| c.get())
}

#[cfg(test)]
fn clear_last_reclaim() {
    LAST_RECLAIM.with(|c| c.set(None));
}

/// Whether reclaiming `file_bytes - in_use_bytes` justifies rewriting the whole
/// database file.
///
/// BOTH gates must pass. The absolute floor stops a small file being rewritten
/// for a small win; the fraction stops a multi-GB file being rewritten when its
/// dead space is proportionally trivial. Without them, a node in a restart loop
/// would rewrite its entire database on every start.
///
/// Pure so the boundary cases are unit-testable without building a real
/// database, following the same split as `budget_for_ram` /
/// `disk_budget_for_clamped`.
fn compaction_is_worthwhile(file_bytes: u64, in_use_bytes: u64) -> bool {
    let reclaimable = file_bytes.saturating_sub(in_use_bytes);
    let meets_floor = reclaimable >= MIN_COMPACTION_RECLAIM_BYTES;
    // Multiply rather than divide so a zero-length file can't produce a NaN.
    let meets_fraction =
        (reclaimable as f64) >= (file_bytes as f64) * MIN_COMPACTION_RECLAIM_FRACTION;
    meets_floor && meets_fraction
}

/// Decide whether an existing [`CompactionMarker`] still suppresses compaction
/// or has been lifted by file regrowth or a sharp drop in held hosted state.
///
/// Pure so every boundary and legacy-fallback case is unit-testable without
/// constructing a multi-hundred-MiB database.
fn marker_decision(
    marker: CompactionMarker,
    file_bytes: u64,
    current_held_bytes: Option<u64>,
) -> MarkerDecision {
    if (file_bytes as f64) > (marker.settled_bytes as f64) * COMPACTION_REGROWTH_FACTOR {
        return MarkerDecision::Regrown;
    }
    let Some(current_held) = current_held_bytes else {
        // `None` represents `HeldStateRead::Unpopulated` (missing/empty
        // `HOSTING_METADATA_TABLE` while `STATE_TABLE` is non-empty); do not
        // mistake unpopulated metadata for "0 bytes held".
        return MarkerDecision::Skip;
    };
    let baseline = marker.settled_held_bytes.unwrap_or(marker.settled_bytes);
    // A zero baseline means no held state was recorded when compaction settled
    // (for example a database holding only non-state tables); held state cannot
    // shrink further from zero, so do not trigger a repeat stats walk.
    if baseline > 0 && (current_held as f64) <= (baseline as f64) * COMPACTION_HELD_SHRINK_FACTOR {
        return MarkerDecision::HeldShrank;
    }
    MarkerDecision::Skip
}

/// Free disk space required on the database mount before running
/// [`Database::compact`] for a database with `in_use_bytes` of live pages.
fn compaction_required_free_disk_bytes(in_use_bytes: u64) -> u64 {
    (in_use_bytes / COMPACTION_FREE_DISK_IN_USE_DIVISOR).clamp(
        MIN_COMPACTION_FREE_DISK_BYTES,
        MAX_COMPACTION_FREE_DISK_BYTES,
    )
}

/// Directory whose mount free space governs compaction of `db_path`.
///
/// Resolves symlinks first so a `db` file symlinked onto another mount checks
/// that target mount, then takes its parent directory (required on Windows by
/// `GetDiskFreeSpaceExW`), falling back to `.` for bare relative filenames.
fn compaction_mount_dir(db_path: &Path) -> std::path::PathBuf {
    let resolved = std::fs::canonicalize(db_path).unwrap_or_else(|_| db_path.to_path_buf());
    match resolved.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => std::path::PathBuf::from("."),
    }
}

const CONTRACT_PARAMS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("contract_params");
const STATE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("state");

/// Table for persisting hosting metadata across restarts.
/// Key: ContractKey bytes
/// Value: HostingMetadata serialized (last_access_ms, access_type, size_bytes)
const HOSTING_METADATA_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("hosting_metadata");

/// Index table mapping ContractInstanceId to CodeHash.
/// This replaces the legacy KEY_DATA file in the contracts directory.
/// Key: ContractInstanceId (32 bytes)
/// Value: CodeHash (32 bytes)
pub(crate) const CONTRACT_INDEX_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("contract_index");

/// Index table mapping DelegateKey to CodeHash.
/// This replaces the legacy KEY_DATA file in the delegates directory.
/// Key: DelegateKey (32 bytes key + 32 bytes code_hash = 64 bytes)
/// Value: CodeHash (32 bytes)
pub(crate) const DELEGATE_INDEX_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_index");

/// Per-contract record of detected CRDT-invariant violations (e.g. a
/// non-idempotent `update_state`). One row per offending contract; presence
/// alone is the flag (diagnostic only since #6190). See `ring::broken_invariants` for the in-memory
/// tracker that hydrates from this table at startup.
///
/// Key: ContractInstanceId (32 bytes)
/// Value: single byte encoding [`BrokenInvariant`] (currently 0 = NonIdempotent)
pub(crate) const BROKEN_INVARIANTS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("broken_invariants");

/// Index table mapping DelegateKey to secret key hashes.
/// This replaces the legacy KEY_DATA file in the secrets directory.
/// Key: DelegateKey (64 bytes)
/// Value: Concatenated secret key hashes (N * 32 bytes)
pub(crate) const SECRETS_INDEX_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("secrets_index");

/// Index table for the per-user secret dimension (P1 of #4381). SEPARATE
/// from [`SECRETS_INDEX_TABLE`] so the existing single-user index keeps its
/// exact schema and a pre-#4381 database opens unchanged (this table is
/// simply absent → created empty on first open).
///
/// Key: DelegateKey (64 bytes) || UserId (32 bytes) = 96 bytes
/// Value: Concatenated secret key hashes (N * 32 bytes)
pub(crate) const USER_SECRETS_INDEX_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("user_secrets_index");

/// One-shot idempotence / anti-resurrection marker for delegate secret
/// copy-forward (`SecretsStore::migrate_secrets`, #4117). One row per
/// `(predecessor, successor)` delegate pair. Presence alone gates the copy:
/// once a `(predecessor, successor)` migration has run, it is NEVER re-run, so
/// a secret the user deleted from the successor after migration cannot be
/// resurrected by a later re-registration. The row value is a small AUDIT FACT
/// (schema version, the originating contract when known, and the copied/skipped
/// counts) — see `SecretsStore::migrate_secrets`. Created on first open of
/// upgraded databases too (redb materializes a missing table inside the same
/// write txn that opens it), so a pre-#4117 database gains an empty table
/// without disturbing any existing table.
///
/// Key: predecessor DelegateKey (64 bytes) || successor DelegateKey (64 bytes) = 128 bytes
/// Value: versioned marker blob (see `migration_marker` codec in the secrets store)
pub(crate) const MIGRATION_MARKER_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_secret_migration_marker");

/// Durable record of the web-app contract origins under which each delegate has
/// been registered (#4117 H1 same-origin gate). Written on EVERY successful
/// delegate registration. `SecretsStore::migrate_secrets` consults it: a
/// predecessor's Local secrets are copied into a successor ONLY when the
/// registering request's origin is among the predecessor's recorded origins (or
/// both are the Admin/None class).
///
/// **This gate alone is NOT sufficient protection (GHSA-824h-7x5x-wfmf).**
/// The registering request's `origin_contract` is itself forgeable by any HTTP
/// client (see GHSA-824h-7x5x-wfmf for the exploit chain), so a malicious web-app CAN obtain
/// a value that matches an unrelated victim delegate's recorded origin. The
/// actual protection today is that `migrate_secrets` has NO caller at all: its
/// only network-reachable one was `DelegateRequest::RegisterDelegateWithPredecessors`,
/// which #5199 disabled and freenet-stdlib 0.9.0 then removed from the wire
/// entirely (freenet/freenet-stdlib#91) — so this gate is not invoked in
/// production. Do not treat this table as a sufficient authorization control if
/// a copy-forward is ever re-wired; `origin_contract` attestation needs
/// hardening first. See `SecretsStore::delegate_origins` and
/// `SecretsStore::migrate_secrets`.
///
/// Key: DelegateKey (64 bytes)
/// Value: `[has_admin_none: 1][N × ContractInstanceId(32)]` — `has_admin_none`
///        records that the delegate was at least once registered with no contract
///        origin (loopback / CLI / admin).
pub(crate) const DELEGATE_ORIGINS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_registration_origins");

/// Durable, UNCAPPED set of the secret hashes each delegate holds in the reserved
/// `\0freenet-migrate/` coordination namespace (#4117 finding 4a). Recorded at
/// `store_secret` time whenever a Local secret's raw key is under that namespace
/// (covers both this node's `pred-done:` markers and the app-side `pred-wip:`
/// markers, since both are written via the registering `set_secret`/`store_secret`
/// path). Copy-forward excludes these hashes from BOTH the value copy and the
/// enumeration copy. It exists because the advisory `.keys` enumeration registry
/// is CAPPED (`MAX_REGISTERED_KEYS_PER_SCOPE`) and may be unreadable — at/above
/// the cap or with a missing registry, a marker's raw key would be invisible to a
/// registry-based check and could chain-copy as user data, poisoning `had_data`
/// and falsely gating a later migration. This table is registry-independent.
/// INDIVIDUALLY KEYED (#4117 P2a): one row per `(delegate, hash)`, so recording a
/// marker is a single insert, never a read-modify-write of a growing blob (an
/// amplification vector). Per-delegate rows are bounded
/// (`MAX_RESERVED_MARKER_HASHES_PER_DELEGATE`) and read via a prefix range scan.
///
/// Key: DelegateKey (64 bytes) || secret hash (32 bytes) = 96 bytes
/// Value: single presence byte
pub(crate) const RESERVED_MARKER_HASHES_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_reserved_marker_hashes");

/// Delegate capability records (manifest, registered parameters, bound apps,
/// lifecycle flags), written by `contract::delegate_capabilities` when an app
/// registers a delegate that declares a manifest. Encoding is owned by that
/// module.
///
/// Key: DelegateKey bytes (32) || CodeHash (32) = 64 bytes
pub(crate) const DELEGATE_CAPABILITY_RECORDS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_capability_records");

/// The user's answers to node-enforced capability prompts, per app. Encoding
/// is owned by `contract::delegate_capabilities`.
///
/// Key: user scope (tag byte, plus a 32-byte user id for a hosted user) ||
/// app identity (tag byte || id bytes) || capability code (u16 BE)
pub(crate) const APP_CAPABILITY_GRANTS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("app_capability_grants");

/// User-approved grants letting a native (non-browser) client act as a web
/// app's identity (#5264). Encoding is owned by
/// `contract::delegate_capabilities::native_grants`.
///
/// Key: SHA-256 of the grant token (32 bytes). The token itself is never
/// stored.
pub(crate) const NATIVE_APP_GRANTS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("native_app_grants");

/// Durable half of the delegate contract-subscription registry
/// (`wasm_runtime::delegate_subscriptions`), so a delegate's subscriptions
/// survive a node restart (#5493). One row per `(contract, delegate)` pair,
/// written and cleared ONLY through that module's writers, which keep it in step
/// with the in-memory registry.
///
/// Contract-major so per-contract teardown (contract removal) is a prefix range
/// scan rather than a full table walk.
///
/// Key: ContractInstanceId (32) || DelegateKey bytes (32) || delegate CodeHash (32) = 96 bytes
/// Value: single format-version byte ([`DELEGATE_SUBSCRIPTION_ROW_V1`])
pub(crate) const DELEGATE_SUBSCRIPTIONS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_contract_subscriptions");

/// The apps whose runs created a delegate subscription, persisted so the
/// owning app still receives the delegate's pushes after a restart. One row per
/// `(contract, delegate, app)`, in a table of its own so that a binary which
/// does not know it reads [`DELEGATE_SUBSCRIPTIONS_TABLE`] unchanged.
/// Cleared with the subscription row it belongs to.
///
/// Key: the 96-byte [`DELEGATE_SUBSCRIPTIONS_TABLE`] key || app ContractInstanceId (32) = 128 bytes
/// Value: single format-version byte ([`DELEGATE_SUBSCRIPTION_ROW_V1`])
pub(crate) const DELEGATE_SUBSCRIPTION_ORIGINS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("delegate_contract_subscription_origins");

/// Format version stored as the value of every [`DELEGATE_SUBSCRIPTIONS_TABLE`]
/// row. A row with any other value is treated as corrupt and dropped at load.
pub(crate) const DELEGATE_SUBSCRIPTION_ROW_V1: u8 = 1;

/// Node-wide ceiling on persisted delegate subscriptions.
///
/// The in-memory registry bounds each delegate at
/// `MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE` (256) but has no node-wide bound,
/// because the number of delegates is not bounded on every registration path
/// (see that constant's doc). The durable copy must not inherit that: it is
/// read in full at every boot, so it gets its own absolute ceiling. 4096 rows
/// is 16 delegates at their full per-delegate cap, orders of magnitude above
/// legitimate use (River holds single digits per user, Harvest 4-5 per seller),
/// and 4096 * 96 bytes is under 400 KiB on disk.
///
/// At the ceiling the table stays FAIR rather than first-come: a new row
/// displaces one row of the delegate holding the most, provided that delegate
/// holds more than one row more than the newcomer's (see
/// [`ReDb::record_delegate_subscription`]). Otherwise the new subscription still
/// works for the life of the process and is only not persisted, which is
/// logged. Refusing the in-memory subscription instead would turn a durability
/// bound into a functional one.
pub(crate) const MAX_DURABLE_DELEGATE_SUBSCRIPTIONS: u64 = 4096;

/// What [`ReDb::record_delegate_subscription`] did with the new row.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DurableRecord {
    /// Written (or already present).
    Recorded,
    /// Written at the ceiling by displacing one row of this delegate, the one
    /// holding the most rows. The displaced subscription still works in memory
    /// but will not survive a restart.
    RecordedDisplacing(DelegateKey),
    /// Not written: at the ceiling and no delegate holds disproportionately more
    /// than this one.
    Refused,
}

/// What [`ReDb::load_delegate_subscriptions`] found.
#[derive(Debug, Default)]
pub(crate) struct DurableDelegateSubscriptions {
    /// Well-formed rows, in key order, at most `max_rows` of them.
    pub valid: Vec<(ContractInstanceId, DelegateKey)>,
    /// Raw keys of rows with the wrong key length: garbage under any format,
    /// so the caller deletes them rather than re-reading them forever.
    pub malformed: Vec<Vec<u8>>,
    /// Count of rows with a correct key but an unknown format byte. Skipped and
    /// deliberately NOT deleted: a later version may have written them, and an
    /// auto-update rollback to this binary must not destroy its data.
    pub unknown_version: usize,
    /// Count of well-formed rows beyond `max_rows`. Skipped, NOT deleted, for
    /// the same reason (a later version may have raised the ceiling).
    pub excess: usize,
}

/// Metadata about a hosted contract, persisted to survive restarts.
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

    /// Serialize to bytes: [last_access_ms: 8][access_type: 1][size_bytes: 8][code_hash: 32][local_client_access: 1] = 50 bytes
    pub fn to_bytes(&self) -> [u8; 50] {
        let mut buf = [0u8; 50];
        buf[0..8].copy_from_slice(&self.last_access_ms.to_le_bytes());
        buf[8] = self.access_type;
        buf[9..17].copy_from_slice(&self.size_bytes.to_le_bytes());
        buf[17..49].copy_from_slice(&self.code_hash);
        buf[49] = u8::from(self.local_client_access);
        buf
    }

    /// Deserialize from bytes. Backward-compatible: 49-byte entries
    /// from before the local_client_access field default to false.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 49 {
            return None;
        }
        let last_access_ms = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
        let access_type = bytes[8];
        let size_bytes = u64::from_le_bytes(bytes[9..17].try_into().ok()?);
        let code_hash: [u8; 32] = bytes[17..49].try_into().ok()?;
        let local_client_access = bytes.get(49).copied().unwrap_or(0) != 0;
        Some(Self {
            last_access_ms,
            access_type,
            size_bytes,
            code_hash,
            local_client_access,
        })
    }
}

/// Does this redb [`StorageError`] indicate the database is *poisoned* by an
/// underlying I/O failure — i.e. unusable until closed and reopened — rather than a
/// benign, app-level condition (a missing key returns `Ok(None)`; a missing/mismatched
/// table is a `TableError`, never one of these)? See issue #4604.
///
/// redb sets an in-memory poison flag after any I/O error: the triggering op returns
/// [`StorageError::Io`], and EVERY subsequent transaction then returns
/// [`StorageError::PreviousIo`] ("Previous I/O error occurred. Please close and
/// re-open the database.") until the `Database` is dropped and re-created.
/// [`StorageError::LockPoisoned`] (a redb-internal mutex poisoned by a panic) and
/// [`StorageError::DatabaseClosed`] are likewise unrecoverable for the live handle.
///
/// Matched against the typed variants (not the message string) so it cannot drift
/// with a redb wording change. `StorageError` is `#[non_exhaustive]`; `matches!`
/// keeps every OTHER (benign / app-level) error off the restart path — exactly the
/// precise-detection requirement of #4604. Notably `Corrupted`, `ValueTooLarge`,
/// and the table/type errors are NOT treated as poison.
fn storage_error_is_poison(e: &StorageError) -> bool {
    matches!(
        e,
        StorageError::PreviousIo
            | StorageError::Io(_)
            | StorageError::LockPoisoned(_)
            | StorageError::DatabaseClosed
    )
}

/// True if a transaction-begin error (`begin_read` / `begin_write`) signals a
/// poisoned database. Once poisoned, EVERY `begin_write` returns
/// `TransactionError::Storage(StorageError::PreviousIo)`, so this is the universal
/// post-poison choke point the #4604 fix keys off. (`ReadTransactionStillInUse` and
/// any future non-storage variant are benign usage errors, not a poison.)
fn transaction_error_is_poison(e: &TransactionError) -> bool {
    matches!(e, TransactionError::Storage(s) if storage_error_is_poison(s))
}

/// True if the umbrella [`redb::Error`] signals a poisoned database. Used to catch
/// poison that surfaces on the READ path AFTER `begin_read` has already succeeded
/// (redb's `begin_read` does not check the poison flag, so a poisoned read fails
/// later at `open_table` / `get` / iteration as a `StorageError` flattened into this
/// umbrella type).
///
/// IMPORTANT — this deliberately does NOT match `redb::Error::Io`, unlike
/// [`storage_error_is_poison`]. Several read methods in this file SYNTHESIZE
/// `redb::Error::Io(ErrorKind::InvalidData)` for a benign malformed-data row (e.g. a
/// wrong-length `CodeHash`). Treating that as poison would exit-and-restart the node
/// on a single bad row → a crash loop. A genuine backend I/O poison is safe to skip
/// here regardless: redb latches its poison flag on the first backend `Io`, so the
/// very next backend read returns `PreviousIo` (caught here) and the next
/// `begin_write` returns `PreviousIo` (caught by [`storage_error_is_poison`]). So
/// `PreviousIo` (plus the unambiguous `LockPoisoned` / `DatabaseClosed`) is the
/// precise, false-positive-free read-path signal.
fn redb_error_is_poison(e: &redb::Error) -> bool {
    matches!(
        e,
        redb::Error::PreviousIo | redb::Error::LockPoisoned(_) | redb::Error::DatabaseClosed
    )
}

/// True if an error raised on a WRITE path signals a poisoned database.
///
/// Unlike [`redb_error_is_poison`], this DOES match `redb::Error::Io`. That
/// exclusion exists solely because several READ helpers in this file synthesize
/// `Io(ErrorKind::InvalidData)` for a benign malformed row, and treating those
/// as poison would crash-loop the node. No write path synthesizes `Io`, so on a
/// write it can only be a genuine backend failure — at which point redb has
/// already latched its poison flag and the handle is unusable for any further
/// write. Classifying it as benign is what would hand a dead handle to
/// `initialize_database` and stop the node booting.
fn redb_write_error_is_poison(e: &redb::Error) -> bool {
    matches!(e, redb::Error::Io(_)) || redb_error_is_poison(e)
}

/// Test-only observable proof that the storage layer routed a detected poison to
/// the recovery (process-exit) path. The real handler ([`abort_process_on_redb_poison`])
/// exits the process, which a unit test cannot observe; this counter lets the test
/// assert the wrapper recognised poison (and would have exited in production) without
/// killing the test process.
#[cfg(test)]
static POISON_RECOVERY_TRIGGERED: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// A contract-index row as read by [`ReDb::contract_index_entry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractIndexEntry {
    /// No row for the instance.
    Absent,
    /// A row holding a 32-byte code hash.
    Valid(CodeHash),
    /// A row whose value is not a 32-byte code hash.
    Malformed,
}

/// The rows of an index table, read by `load_all_contract_index` or
/// `load_all_delegate_index`.
///
/// A corrupted index row (a key or value of the wrong length) does not stop
/// the other rows from loading. It is reported in `corrupted` and left in
/// ReDb: a later valid write for the same key replaces it, and until then it
/// stays available for inspection.
#[derive(Debug)]
pub struct IndexRows<T> {
    pub rows: Vec<T>,
    pub corrupted: Vec<CorruptedIndexRow>,
}

/// A corrupted index row: its raw key, the length of its value, and the code
/// hash the value names when only the key has the wrong length.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorruptedIndexRow {
    pub key: Vec<u8>,
    pub value_len: usize,
    /// `Some` when the value is a 32-byte code hash (only the key is bad).
    pub code_hash: Option<CodeHash>,
}

impl<T> IndexRows<T> {
    /// How many corrupted rows `describe_corrupted` lists individually.
    const DESCRIBED_ROWS: usize = 16;

    /// The first corrupted rows, as hex key and value length, for a log line.
    pub fn describe_corrupted(&self) -> String {
        let mut out = self
            .corrupted
            .iter()
            .take(Self::DESCRIBED_ROWS)
            .map(|row| format!("{} (value {} bytes)", hex::encode(&row.key), row.value_len))
            .collect::<Vec<_>>()
            .join(", ");
        if self.corrupted.len() > Self::DESCRIBED_ROWS {
            out.push_str(&format!(
                ", and {} more",
                self.corrupted.len() - Self::DESCRIBED_ROWS
            ));
        }
        out
    }
}

/// In-memory copy of the keys of [`STATE_TABLE`] and the length of each value.
///
/// redb answers a lookup by reading the value's whole page run, so asking the
/// table for a state's size (or only whether it exists) reads the entire state,
/// which can be tens of MB. The node asks that per contract on every
/// interest-sync message.
///
/// Not built from [`HOSTING_METADATA_TABLE`], whose rows are also written and
/// removed separately from the state, so a row there does not prove that the
/// state exists.
///
/// Holds one small entry per row of `STATE_TABLE`, so it is bounded by what the
/// hosting budget lets the node keep on disk.
struct StateSizeIndex {
    /// Keyed by the raw table key (the contract instance id).
    sizes: DashMap<Vec<u8>, u64>,
    /// Held from before a state write begins until `sizes` reflects its commit.
    /// Without it two writers of one key could commit in one order and update
    /// `sizes` in the other, leaving a wrong entry until the next write.
    write_order: parking_lot::Mutex<()>,
}

/// ReDb wraps a redb Database in Arc for thread-safe sharing.
/// redb supports MVCC (multiple concurrent readers, single writer) internally,
/// so multiple clones of ReDb can safely access the same database.
#[derive(Clone)]
pub struct ReDb {
    db: Arc<Database>,
    /// Cross-`ContractStore` mutual-exclusion lock for the shared-WASM
    /// store/remove race (issue #4216).
    ///
    /// Each runtime-pool executor owns a *separate* `ContractStore` but they
    /// all share one `ReDb` handle (cloned into each store). redb's MVCC gives
    /// no cross-transaction locking, so without this lock a
    /// `store_contract(X2)` on one executor and a `remove_contract(X1)` on
    /// another — where X1 and X2 share a code hash — can interleave: the
    /// remover's `load_all_contract_index()` scan runs after the storer wrote
    /// the `.wasm` blob but before it committed the index entry, sees no
    /// remaining reference, and deletes the blob the storer just wrote. The
    /// storer then commits an index entry pointing at a deleted blob.
    ///
    /// This lock serializes those two critical sections. It travels with the
    /// database handle (cloned with every `ReDb::clone`), so all
    /// `ContractStore`s built over the same database share it automatically
    /// with no constructor plumbing, while stores over *different* databases
    /// (per-test isolation) get independent locks.
    contract_blob_lock: Arc<Mutex<()>>,
    /// Size of every state in [`STATE_TABLE`], shared by all clones of this
    /// handle. `None` if the scan that fills it failed on open; size and key
    /// lookups then read the table.
    state_sizes: Option<Arc<StateSizeIndex>>,
    /// Page cache size in bytes that this database handle was opened with.
    #[cfg(test)]
    page_cache_bytes: usize,
}

impl ReDb {
    /// Clone the shared cross-`ContractStore` blob lock (issue #4216). The
    /// `ContractStore` store/remove paths lock this clone for the duration of
    /// their blob-vs-index critical section; see the field docs above.
    pub fn contract_blob_lock(&self) -> Arc<Mutex<()>> {
        self.contract_blob_lock.clone()
    }
}

impl ReDb {
    /// Begin a write transaction, routing a *poisoned*-database error to the #4604
    /// recovery path (process exit for a supervised restart with a fresh handle) so
    /// the node does not fail every contract op forever while looking "running". A
    /// benign error is returned unchanged.
    ///
    /// This is the RELIABLE post-poison choke point: redb latches an in-memory poison
    /// flag (`io_failed`) on ANY backend read OR write error, and `begin_write` checks
    /// it on every call (returning `PreviousIo`). Because the node writes hosting
    /// metadata on essentially every contract access, a poisoned database is detected
    /// here within one write — whatever the original error was a read or a write.
    fn begin_write(&self) -> Result<WriteTransaction, TransactionError> {
        self.db.begin_write().map_err(Self::route_txn_error)
    }

    /// Begin a read transaction with the same poison-recovery routing as
    /// [`ReDb::begin_write`]. Note redb's `begin_read` does NOT itself check the
    /// poison flag (it serves the last committed snapshot from cache), so it only
    /// surfaces poison when the read transaction registration itself does I/O; a
    /// poisoned read that reaches the backend fails later inside the transaction.
    /// Either way the next `begin_write` (above) catches the poison promptly.
    fn begin_read(&self) -> Result<ReadTransaction, TransactionError> {
        self.db.begin_read().map_err(Self::route_txn_error)
    }

    /// If `e` indicates a poisoned database, trigger the #4604 recovery path
    /// ([`abort_process_on_redb_poison`], a no-op outside the real node binary).
    /// Always returns the error untouched so callers still propagate it.
    fn route_txn_error(e: TransactionError) -> TransactionError {
        if transaction_error_is_poison(&e) {
            #[cfg(test)]
            POISON_RECOVERY_TRIGGERED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            crate::node::abort_process_on_redb_poison(&e.to_string());
        }
        e
    }

    /// Umbrella-error counterpart of [`ReDb::route_txn_error`], for poison that
    /// surfaces on the read path AFTER `begin_read` succeeded (at `open_table` /
    /// `get` / iteration). Returns the error untouched.
    fn route_redb_error(e: redb::Error) -> redb::Error {
        if redb_error_is_poison(&e) {
            #[cfg(test)]
            POISON_RECOVERY_TRIGGERED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            crate::node::abort_process_on_redb_poison(&e.to_string());
        }
        e
    }

    /// Run a read-transaction body, routing ANY poison error to the #4604 recovery
    /// path — not just a poison at `begin_read`, but one that surfaces later at
    /// `open_table` / `get` / iteration (redb's `begin_read` does not check the
    /// poison flag, so a poisoned read can fail mid-transaction). This gives
    /// read-only workloads the same prompt exit-for-restart that `begin_write`
    /// already gives write workloads, instead of failing every read until the next
    /// write happens to hit `begin_write`.
    fn read_guarded<T>(
        &self,
        f: impl FnOnce(&ReadTransaction) -> Result<T, redb::Error>,
    ) -> Result<T, redb::Error> {
        // begin_read already routes a poison at transaction start.
        let txn = self.begin_read()?;
        f(&txn).map_err(Self::route_redb_error)
    }

    /// Commit a write transaction, routing a poison error to the #4604 recovery
    /// path. The FIRST backend I/O failure usually surfaces HERE (redb reports it as
    /// `CommitError::Storage(StorageError::Io)`), on the very op that poisons the
    /// handle — so catching it at commit triggers the restart immediately instead of
    /// waiting for the next `begin_write` to trip `PreviousIo`. Unlike the read path,
    /// commit/begin errors come straight from redb and are never the synthetic
    /// `Io(InvalidData)` of a malformed row, so it is safe to match `Io` here via
    /// [`storage_error_is_poison`].
    fn commit_guarded(txn: WriteTransaction) -> Result<(), redb::Error> {
        #[cfg(test)]
        COMMITS.with(|commits| commits.set(commits.get() + 1));
        match txn.commit() {
            Ok(()) => Ok(()),
            Err(e) => {
                if let redb::CommitError::Storage(s) = &e {
                    if storage_error_is_poison(s) {
                        #[cfg(test)]
                        POISON_RECOVERY_TRIGGERED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        crate::node::abort_process_on_redb_poison(&e.to_string());
                    }
                }
                Err(e.into())
            }
        }
    }

    /// Take the lock that orders writes to [`STATE_TABLE`]. Call it before
    /// `begin_write` and hand the guard to [`ReDb::commit_state_write`].
    ///
    /// redb allows one write transaction at a time, so writers wait here
    /// instead of in `begin_write`, not any longer.
    fn lock_state_writes(&self) -> Option<parking_lot::MutexGuard<'_, ()>> {
        self.state_sizes.as_ref().map(|i| i.write_order.lock())
    }

    /// Commit a transaction that set the state of `key` to `new_size` bytes
    /// (`None`: removed it), then record that size in the index.
    ///
    /// Every write to [`STATE_TABLE`] MUST commit through here, or
    /// [`ReDb::get_state_size`] goes stale. If the commit fails the index keeps
    /// the previous size: redb serves the previous snapshot unless it failed
    /// after publishing the new one, which takes a broken store.
    fn commit_state_write(
        &self,
        txn: WriteTransaction,
        _order: Option<parking_lot::MutexGuard<'_, ()>>,
        key: &ContractKey,
        new_size: Option<u64>,
    ) -> Result<(), redb::Error> {
        Self::commit_guarded(txn)?;
        if let Some(index) = &self.state_sizes {
            match new_size {
                Some(size) => {
                    index.sizes.insert(key.as_bytes().to_vec(), size);
                }
                None => {
                    index.sizes.remove(key.as_bytes());
                }
            }
        }
        Ok(())
    }

    /// Build the [`StateSizeIndex`] by scanning [`STATE_TABLE`].
    ///
    /// Reads every state once. Startup already paid for that scan in
    /// [`ReDb::iter_all_state_keys`], which now answers from the index.
    /// An unreadable table must not stop the node from opening its store, so a
    /// failed scan is logged and leaves the handle without an index.
    fn load_state_sizes(&self) -> Option<Arc<StateSizeIndex>> {
        let sizes = self.read_guarded(|txn| {
            let tbl = txn.open_table(STATE_TABLE)?;
            let sizes = crate::util::compact_dashmap();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                sizes.insert(key.value().to_vec(), value.value().len() as u64);
            }
            Ok(sizes)
        });
        match sizes {
            Ok(sizes) => Some(Arc::new(StateSizeIndex {
                sizes,
                write_order: parking_lot::Mutex::new(()),
            })),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    phase = "state_size_scan_failed",
                    "Could not index contract state sizes; each size lookup will read the whole state"
                );
                None
            }
        }
    }

    pub async fn new(data_dir: &Path) -> Result<Self, redb::Error> {
        let total_ram = crate::wasm_runtime::read_total_ram_bytes()
            .unwrap_or(PAGE_CACHE_FALLBACK_TOTAL_RAM_BYTES);
        Self::new_with_memory_limit(data_dir, total_ram).await
    }

    /// Open (creating if needed) the contract database with its redb page cache
    /// sized against an explicit `memory_limit` in bytes (so desktop peers can
    /// cap their page cache via `crate::config::MemoryProfile`).
    pub async fn new_with_memory_limit(
        data_dir: &Path,
        memory_limit: usize,
    ) -> Result<Self, redb::Error> {
        let page_cache_bytes = page_cache_size_for(memory_limit);
        let db_path = data_dir.join("db");
        tracing::info!(
            db_path = ?db_path,
            page_cache_bytes,
            phase = "store_init",
            "Loading contract store"
        );

        match open_database_with_cache(&db_path, page_cache_bytes) {
            Ok(db) => {
                let db = Self::reclaim_free_pages(db, &db_path, page_cache_bytes)?;
                Self::initialize_database(db, page_cache_bytes)
            }
            Err(e) if Self::is_version_mismatch(&e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    phase = "version_mismatch",
                    "Database format mismatch detected, automatically migrating"
                );

                // Attempt to back up the old database
                Self::backup_and_remove_database(&db_path)?;

                // Retry with fresh database
                tracing::info!(
                    db_path = ?db_path,
                    page_cache_bytes,
                    phase = "create_new_db",
                    "Creating new database"
                );
                let db = open_database_with_cache(&db_path, page_cache_bytes)?;
                // No reclaim pass here: the database was just created empty.
                Self::initialize_database(db, page_cache_bytes)
            }
            Err(e) => {
                tracing::error!(
                    db_path = ?db_path,
                    error = %e,
                    phase = "store_init_failed",
                    "Failed to load contract store"
                );
                Err(e.into())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn page_cache_bytes(&self) -> usize {
        self.page_cache_bytes
    }

    /// Return free pages left behind by redb's copy-on-write writes to the OS.
    ///
    /// redb reuses freed pages for later writes but keeps the file at its
    /// all-time high-water mark: an ordinary commit only truncates *trailing*
    /// free space, so the *interior* dead space a long-running peer accumulates
    /// is unreclaimable by any normal operation. Measured on production peers
    /// (2026-07): a gateway holding 1.38 GB of live pages in a 2.59 GB file;
    /// compacting returned it to 1.41 GB with every row intact.
    ///
    /// Runs at startup because that is the one point where no transaction is
    /// live ([`Database::compact`] refuses otherwise) and the store is not
    /// serving anything yet. It is also the only point where a `&mut Database`
    /// exists at all: after `initialize_database` the handle is behind an `Arc`
    /// shared with every pool executor, so a background or on-eviction variant
    /// is not merely awkward, it is unrepresentable without reworking that
    /// sharing.
    ///
    /// Six stages, cheapest first, so an already-healthy node pays almost
    /// nothing:
    ///
    /// 1. Skip outright when the file is below the absolute floor; reclaimable
    ///    can never exceed the file, so no measurement is needed.
    /// 2. Check the settled compaction marker (`settled_at_bytes` plus the
    ///    cheap `HOSTING_METADATA_TABLE` sum); skip unless the file regrew past
    ///    [`COMPACTION_REGROWTH_FACTOR`] or held state fell to at most
    ///    [`COMPACTION_HELD_SHRINK_FACTOR`] of its baseline.
    /// 3. Pre-trim free-disk floor (`MIN_COMPACTION_FREE_DISK_BYTES`): skip
    ///    before any full-file tree walk or close/reopen on a critically full
    ///    disk so startup never risks a failed `ALLOCATOR_STATE_TABLE` commit
    ///    and repair on reopen.
    /// 4. Measure live pages via `WriteTransaction::stats()`, and skip unless
    ///    dead space clears both gates.
    /// 5. Close and reopen before compacting. Dropping the handle runs redb's
    ///    maximum-shrink trim, which returns *trailing* slack for free. That
    ///    slack is not dead space: it re-grows on the next write, and a node
    ///    that exits uncleanly (this binary calls `std::process::exit`, so the
    ///    destructor is skipped) can present 40% of it with zero fragmentation.
    ///    If trimming shrank the file, re-measure to see if `ftruncate` alone
    ///    sufficed; otherwise reuse stage 4's `in_use_bytes` to avoid a second
    ///    full-file walk.
    /// 6. Check post-trim free-disk headroom (`compaction_required_free_disk_bytes`)
    ///    and run [`Database::compact`], recording the new settled marker.
    ///
    /// Returns the handle to use, reopening it if the file was touched or if
    /// any read/write/compaction error may have latched redb's `io_failed` flag
    /// or invalidated its allocator state — otherwise `initialize_database`'s
    /// own `begin_write` would fail startup with `PreviousIo` or `Corrupted`.
    fn reclaim_free_pages(
        db: Database,
        db_path: &Path,
        page_cache_bytes: usize,
    ) -> Result<Database, redb::Error> {
        Self::reclaim_free_pages_with_free_disk(
            db,
            db_path,
            page_cache_bytes,
            crate::ring::disk_available_bytes,
        )
    }

    fn reclaim_free_pages_with_free_disk<F>(
        db: Database,
        db_path: &Path,
        page_cache_bytes: usize,
        free_disk_bytes: F,
    ) -> Result<Database, redb::Error>
    where
        F: Fn(&Path) -> Option<u64>,
    {
        let file_bytes = match std::fs::metadata(db_path) {
            Ok(m) => m.len(),
            Err(e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    "Could not stat the contract database; skipping compaction"
                );
                record_reclaim(ReclaimOutcome::Undetermined);
                return Ok(db);
            }
        };

        // Stage 1: reclaimable can never exceed the file, so anything under the
        // floor is decided without paying for a stats read.
        if file_bytes < MIN_COMPACTION_RECLAIM_BYTES {
            tracing::info!(
                db_path = ?db_path,
                file_bytes,
                phase = "compaction_skipped",
                "Contract database below the compaction floor; skipping"
            );
            record_reclaim(ReclaimOutcome::BelowFloor);
            return Ok(db);
        }

        // Stage 2: a previous compaction recorded where it bottomed out and how
        // much hosted state was held at that point. Skip while the file stays
        // within the regrowth factor AND held state has not dropped sharply (#5853).
        let marker = match Self::read_compaction_marker(&db) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    phase = "compaction_skipped",
                    "Could not read compaction marker; reopening and skipping compaction"
                );
                drop(db);
                record_reclaim(ReclaimOutcome::Undetermined);
                return Self::reopen_after_trim(db_path, page_cache_bytes);
            }
        };
        let mut cached_held: Option<HeldStateRead> = None;
        let mut marker_bypassed_by_shrink: Option<CompactionMarker> = None;
        if let Some(marker) = marker {
            // Avoid scanning HOSTING_METADATA_TABLE when file regrowth alone
            // already lifts the marker.
            if (file_bytes as f64) > (marker.settled_bytes as f64) * COMPACTION_REGROWTH_FACTOR {
                tracing::info!(
                    db_path = ?db_path,
                    file_bytes,
                    settled_bytes = marker.settled_bytes,
                    phase = "compaction_marker_lifted",
                    reason = "regrown",
                    "Contract database grew past settled size; re-evaluating compaction"
                );
            } else {
                let held = match Self::read_held_state_bytes(&db) {
                    Ok(h) => h,
                    Err(e) => {
                        tracing::warn!(
                            db_path = ?db_path,
                            error = %e,
                            phase = "compaction_skipped",
                            "Could not read hosting metadata sum; reopening and skipping compaction"
                        );
                        drop(db);
                        record_reclaim(ReclaimOutcome::Undetermined);
                        return Self::reopen_after_trim(db_path, page_cache_bytes);
                    }
                };
                cached_held = Some(held);
                match marker_decision(marker, file_bytes, held.as_bytes()) {
                    MarkerDecision::Skip => {
                        tracing::info!(
                            db_path = ?db_path,
                            file_bytes,
                            settled_bytes = marker.settled_bytes,
                            settled_held_bytes = ?marker.settled_held_bytes,
                            held_state = ?held,
                            phase = "compaction_skipped",
                            "Contract database already compacted at this size; skipping"
                        );
                        record_reclaim(ReclaimOutcome::AlreadySettled);
                        return Ok(db);
                    }
                    MarkerDecision::Regrown => {
                        unreachable!("regrowth branch handled before reading hosting metadata");
                    }
                    MarkerDecision::HeldShrank => {
                        tracing::info!(
                            db_path = ?db_path,
                            file_bytes,
                            settled_bytes = marker.settled_bytes,
                            settled_held_bytes = ?marker.settled_held_bytes,
                            held_state = ?held,
                            phase = "compaction_marker_lifted",
                            reason = "held_state_shrank",
                            "Hosted state shrank sharply since last compaction; re-evaluating compaction"
                        );
                        marker_bypassed_by_shrink = Some(marker);
                    }
                }
            }
        }

        // Stage 3: check the minimum free-disk floor BEFORE running a full-file
        // stats walk or dropping/reopening the handle (`Database::drop` commits
        // `ALLOCATOR_STATE_TABLE` before `ftruncate`, so a 0-free-byte disk can
        // fail close + repair on reopen). Do NOT update the marker on skip.
        let mount_dir = compaction_mount_dir(db_path);
        match free_disk_bytes(&mount_dir) {
            None => {
                tracing::warn!(
                    db_path = ?db_path,
                    mount_dir = ?mount_dir,
                    file_bytes,
                    required_free_bytes = MIN_COMPACTION_FREE_DISK_BYTES,
                    phase = "compaction_skipped",
                    reason = "unreadable_disk_space",
                    "Could not read available disk space on database mount; skipping compaction"
                );
                record_reclaim(ReclaimOutcome::Undetermined);
                return Ok(db);
            }
            Some(avail) if avail < MIN_COMPACTION_FREE_DISK_BYTES => {
                tracing::warn!(
                    db_path = ?db_path,
                    mount_dir = ?mount_dir,
                    file_bytes,
                    available_free_bytes = avail,
                    required_free_bytes = MIN_COMPACTION_FREE_DISK_BYTES,
                    phase = "compaction_skipped",
                    reason = "insufficient_disk_space",
                    "Insufficient free disk space to safely trim or compact contract database; skipping"
                );
                record_reclaim(ReclaimOutcome::InsufficientDiskSpace);
                return Ok(db);
            }
            Some(_) => {}
        }

        // Stage 4: measure live pages and check worthwhileness.
        let in_use_bytes = match Self::pages_in_use_bytes(&db, db_path) {
            Ok(bytes) => bytes,
            Err(_) => {
                drop(db);
                record_reclaim(ReclaimOutcome::Undetermined);
                return Self::reopen_after_trim(db_path, page_cache_bytes);
            }
        };
        if !compaction_is_worthwhile(file_bytes, in_use_bytes) {
            tracing::info!(
                db_path = ?db_path,
                file_bytes,
                in_use_bytes,
                phase = "compaction_skipped",
                "Contract database compaction not worthwhile; skipping"
            );
            // If held-state shrink (or a legacy marker missing the held key)
            // lifted the marker yet stats show compaction is not worthwhile,
            // refresh the marker's held-state baseline without raising
            // `settled_bytes`, so future restarts do not repeat the full-file
            // stats walk. (`HostingManager::load_from_storage` raises the
            // baseline again if it migrates rows that were missing metadata.)
            let healthy = if let Some(old_marker) = marker_bypassed_by_shrink {
                let refreshed_settled = old_marker.settled_bytes.min(file_bytes);
                let held_bytes = cached_held.and_then(HeldStateRead::as_bytes);
                Self::write_compaction_marker(&db, db_path, refreshed_settled, held_bytes)
            } else {
                true
            };
            record_reclaim(ReclaimOutcome::NotWorthwhile);
            return if healthy {
                Ok(db)
            } else {
                drop(db);
                Self::reopen_after_trim(db_path, page_cache_bytes)
            };
        }

        // Stage 5: trim trailing slack for free, then re-measure only if
        // trimming actually shrank the file. Dropping the handle is the only
        // public route to redb's maximum-shrink (`set_shrink_policy` is
        // crate-private).
        drop(db);
        let db = Self::reopen_after_trim(db_path, page_cache_bytes)?;
        let trimmed_bytes = match std::fs::metadata(db_path) {
            Ok(m) => m.len(),
            Err(e) => {
                // Fall back to skipping rather than to the pre-trim size: an
                // unknown size must not push us toward the expensive rewrite.
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    "Could not stat the contract database after trimming; skipping compaction"
                );
                record_reclaim(ReclaimOutcome::Undetermined);
                return Ok(db);
            }
        };
        // Only pay for a second full-file `pages_in_use_bytes` walk when
        // trimming actually shrank the file; if `trimmed_bytes >= file_bytes`,
        // no user data changed and the stage-4 measurement still holds.
        let in_use_bytes = if trimmed_bytes < file_bytes {
            match Self::pages_in_use_bytes(&db, db_path) {
                Ok(bytes) => bytes,
                Err(_) => {
                    drop(db);
                    record_reclaim(ReclaimOutcome::Undetermined);
                    return Self::reopen_after_trim(db_path, page_cache_bytes);
                }
            }
        } else {
            in_use_bytes
        };
        if !compaction_is_worthwhile(trimmed_bytes, in_use_bytes) {
            tracing::info!(
                db_path = ?db_path,
                was_bytes = file_bytes,
                now_bytes = trimmed_bytes,
                in_use_bytes,
                phase = "compaction_trim_sufficed",
                "Trailing slack trimmed; full compaction not needed"
            );
            let healthy = if let Some(old_marker) = marker_bypassed_by_shrink {
                let refreshed_settled = old_marker.settled_bytes.min(trimmed_bytes);
                let held_bytes = cached_held.and_then(HeldStateRead::as_bytes);
                Self::write_compaction_marker(&db, db_path, refreshed_settled, held_bytes)
            } else {
                true
            };
            record_reclaim(ReclaimOutcome::TrimSufficed);
            return if healthy {
                Ok(db)
            } else {
                drop(db);
                Self::reopen_after_trim(db_path, page_cache_bytes)
            };
        }

        // Stage 6: re-check free space AFTER trailing-slack trim (which may
        // have freed gigabytes) against the live-size-scaled compaction
        // headroom. Do NOT update the marker on skip so a later restart
        // reclaims once space is freed.
        let required_free_bytes = compaction_required_free_disk_bytes(in_use_bytes);
        let reclaimable_bytes = trimmed_bytes.saturating_sub(in_use_bytes);
        let available_free_bytes = match free_disk_bytes(&mount_dir) {
            Some(avail) => avail,
            None => {
                tracing::warn!(
                    db_path = ?db_path,
                    mount_dir = ?mount_dir,
                    now_bytes = trimmed_bytes,
                    in_use_bytes,
                    reclaimable_bytes,
                    required_free_bytes,
                    phase = "compaction_skipped",
                    reason = "unreadable_disk_space",
                    "Could not read available disk space on database mount; skipping compaction"
                );
                record_reclaim(ReclaimOutcome::Undetermined);
                return Ok(db);
            }
        };
        if available_free_bytes < required_free_bytes {
            tracing::warn!(
                db_path = ?db_path,
                mount_dir = ?mount_dir,
                now_bytes = trimmed_bytes,
                in_use_bytes,
                reclaimable_bytes,
                available_free_bytes,
                required_free_bytes,
                phase = "compaction_skipped",
                reason = "insufficient_disk_space",
                "Insufficient free disk space to compact contract database safely; skipping"
            );
            record_reclaim(ReclaimOutcome::InsufficientDiskSpace);
            return Ok(db);
        }

        // Logged either side rather than timed: `std::time::Instant` is barred
        // in this crate (see .claude/rules/code-style.md). The pair also makes
        // an interrupted compaction diagnosable — redb's `compact` is not
        // resumable, so a kill in this window forces a repair on next open
        // (crash-safe via redb's checksums, secondary commit slot, and
        // two-phase commit on `drain_pending_free_pages`, so no data is lost).
        tracing::info!(
            db_path = ?db_path,
            was_bytes = file_bytes,
            now_bytes = trimmed_bytes,
            in_use_bytes,
            reclaimable_bytes,
            available_free_bytes,
            required_free_bytes,
            phase = "compaction_start",
            "Compacting contract database to reclaim free pages"
        );

        let mut db = db;
        match db.compact() {
            Ok(compacted) => {
                let now_bytes = std::fs::metadata(db_path)
                    .map(|m| m.len())
                    .unwrap_or(trimmed_bytes);
                let (settled_held_bytes, held_read_healthy) = match cached_held {
                    Some(h) => (h.as_bytes(), true),
                    None => match Self::read_held_state_bytes(&db) {
                        Ok(h) => (h.as_bytes(), true),
                        Err(e) => {
                            tracing::warn!(
                                db_path = ?db_path,
                                error = %e,
                                "Could not read hosting metadata sum after compaction; reopening"
                            );
                            (None, false)
                        }
                    },
                };
                tracing::info!(
                    db_path = ?db_path,
                    was_bytes = file_bytes,
                    now_bytes,
                    settled_held_bytes = ?settled_held_bytes,
                    compacted,
                    phase = "compaction_done",
                    "Contract database compaction finished"
                );
                // Record where it settled alongside the held-state sum. Whatever
                // free space remains at this size is unreclaimable, so the next
                // start skips until the file grows past it or held state shrinks
                // sharply.
                let healthy = if held_read_healthy {
                    Self::write_compaction_marker(&db, db_path, now_bytes, settled_held_bytes)
                } else {
                    false
                };
                record_reclaim(ReclaimOutcome::Compacted);
                if healthy {
                    Ok(db)
                } else {
                    drop(db);
                    Self::reopen_after_trim(db_path, page_cache_bytes)
                }
            }
            Err(e) => {
                // Deliberately NOT routed through `storage_error_is_poison` /
                // `abort_process_on_redb_poison` like the store's other I/O
                // errors: aborting here would loop the supervisor at startup.
                // Reopening clears redb's per-instance `io_failed` latch, which
                // would otherwise make every later `begin_write` return
                // `PreviousIo` and turn a survivable compaction failure into a
                // node that cannot boot. It does NOT rescue a persistent cause
                // (a full disk fails the reopen's repair too) — it converts the
                // transient case from fatal to survivable, nothing more.
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    phase = "compaction_failed",
                    "Contract database compaction failed; reopening and continuing"
                );
                drop(db);
                record_reclaim(ReclaimOutcome::Undetermined);
                Self::reopen_after_trim(db_path, page_cache_bytes)
            }
        }
    }

    /// Reopen the database after the handle was deliberately dropped.
    ///
    /// The drop released the file lock, so a competing opener can briefly win
    /// it; retry rather than failing startup over a microseconds-wide race.
    /// A failure here IS fatal (there is no handle left to fall back on), so it
    /// is logged with a phase before propagating — otherwise it would surface as
    /// a bare redb error with no hint that compaction was involved.
    fn reopen_after_trim(db_path: &Path, page_cache_bytes: usize) -> Result<Database, redb::Error> {
        const ATTEMPTS: usize = 5;
        let mut last_err = None;
        for attempt in 1..=ATTEMPTS {
            match open_database_with_cache(db_path, page_cache_bytes) {
                Ok(db) => return Ok(db),
                Err(e) => {
                    tracing::warn!(
                        db_path = ?db_path,
                        error = %e,
                        attempt,
                        phase = "compaction_reopen_retry",
                        "Could not reopen the contract database after trimming; retrying"
                    );
                    last_err = Some(e);
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
            }
        }
        let e = last_err.expect("loop runs at least once");
        tracing::error!(
            db_path = ?db_path,
            error = %e,
            phase = "compaction_reopen_failed",
            "Could not reopen the contract database after trimming; cannot continue"
        );
        Err(e.into())
    }

    /// The file size and held hosted-state sum the last compaction settled at,
    /// if a marker has been recorded.
    ///
    /// A missing table or `settled_at_bytes` key returns `Ok(None)`. Real
    /// backend/storage errors are returned as `Err` so the caller can reopen
    /// rather than hand a `PreviousIo`-latched `Database` to
    /// `initialize_database`.
    ///
    /// If `settled_held_for_bytes` is absent (pre-#5853 build) or does not
    /// match `settled_at_bytes` (rollback to an older build compacted and
    /// overwrote only `settled_at_bytes`), `settled_held_bytes` is returned as
    /// `None` so the caller falls back to comparing against `settled_bytes`.
    fn read_compaction_marker(db: &Database) -> Result<Option<CompactionMarker>, redb::Error> {
        let txn = db.begin_read()?;
        Self::read_compaction_marker_in_txn(&txn)
    }

    fn read_compaction_marker_in_txn(
        txn: &ReadTransaction,
    ) -> Result<Option<CompactionMarker>, redb::Error> {
        let table = match txn.open_table(COMPACTION_MARKER_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let Some(settled_bytes) = table.get(COMPACTION_MARKER_KEY)?.map(|g| g.value()) else {
            return Ok(None);
        };
        let held_for_bytes = table
            .get(COMPACTION_MARKER_HELD_FOR_KEY)?
            .map(|g| g.value());
        let settled_held_bytes = if held_for_bytes == Some(settled_bytes) {
            table.get(COMPACTION_MARKER_HELD_KEY)?.map(|g| g.value())
        } else {
            None
        };
        Ok(Some(CompactionMarker {
            settled_bytes,
            settled_held_bytes,
        }))
    }

    /// Cheap sum of `HostingMetadata::size_bytes` across valid 32-byte-keyed
    /// rows of [`HOSTING_METADATA_TABLE`].
    ///
    /// Unlike `WriteTransaction::stats()`, which walks every page of every
    /// table in the file, `HOSTING_METADATA_TABLE` holds one 50-byte row per
    /// hosted contract, and `table.len()` is O(1) in redb's btree header.
    ///
    /// Returns [`HeldStateRead::Unpopulated`] if `HOSTING_METADATA_TABLE` is
    /// missing or empty while `STATE_TABLE` is non-empty, [`HeldStateRead::Bytes`]
    /// otherwise, and `Err` on a storage/transaction failure so the caller can
    /// reopen a potentially poisoned handle rather than treating an I/O error
    /// as zero held bytes.
    fn read_held_state_bytes(db: &Database) -> Result<HeldStateRead, redb::Error> {
        let txn = db.begin_read()?;
        let state_is_non_empty = match txn.open_table(STATE_TABLE) {
            Ok(state_tbl) => state_tbl.len()? > 0,
            Err(redb::TableError::TableDoesNotExist(_)) => false,
            Err(e) => return Err(e.into()),
        };
        let table = match txn.open_table(HOSTING_METADATA_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => {
                return Ok(if state_is_non_empty {
                    HeldStateRead::Unpopulated
                } else {
                    HeldStateRead::Bytes(0)
                });
            }
            Err(e) => return Err(e.into()),
        };
        if table.len()? == 0 {
            return Ok(if state_is_non_empty {
                HeldStateRead::Unpopulated
            } else {
                HeldStateRead::Bytes(0)
            });
        }
        let mut total: u64 = 0;
        let mut valid_rows: usize = 0;
        for entry in table.iter()? {
            let (k, v) = entry?;
            if k.value().len() != 32 {
                continue;
            }
            if let Some(meta) = HostingMetadata::from_bytes(v.value()) {
                valid_rows += 1;
                total = total.saturating_add(meta.size_bytes);
            }
        }
        if valid_rows == 0 && state_is_non_empty {
            return Ok(HeldStateRead::Unpopulated);
        }
        Ok(HeldStateRead::Bytes(total))
    }

    /// Record where compaction bottomed out, alongside the held-state sum.
    ///
    /// Returns `false` if the write failed, so the caller reopens the handle
    /// rather than handing a `PreviousIo`-latched or allocator-state-invalidated
    /// `Database` to `initialize_database` (whose own `begin_write` would fail
    /// startup). Any commit failure in redb can invalidate the handle's
    /// in-memory `AllocatorStateLatch`, so every error triggers a reopen.
    #[must_use]
    fn write_compaction_marker(
        db: &Database,
        db_path: &Path,
        settled_bytes: u64,
        settled_held_bytes: Option<u64>,
    ) -> bool {
        let result: Result<(), redb::Error> = (|| {
            let txn = db.begin_write()?;
            {
                let mut table = txn.open_table(COMPACTION_MARKER_TABLE)?;
                table.insert(COMPACTION_MARKER_KEY, settled_bytes)?;
                if let Some(held) = settled_held_bytes {
                    table.insert(COMPACTION_MARKER_HELD_KEY, held)?;
                    table.insert(COMPACTION_MARKER_HELD_FOR_KEY, settled_bytes)?;
                } else {
                    // Clear any previous held-state pairing so a later open
                    // falls back to `settled_bytes` instead of reading a stale
                    // held sum.
                    table.remove(COMPACTION_MARKER_HELD_KEY)?;
                    table.remove(COMPACTION_MARKER_HELD_FOR_KEY)?;
                }
            }
            txn.commit()?;
            Ok(())
        })();
        match result {
            Ok(()) => true,
            Err(e) => {
                let poisoned = redb_write_error_is_poison(&e);
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    poisoned,
                    "Could not record the compaction marker; reopening so startup stays healthy"
                );
                false
            }
        }
    }

    /// Raise an existing compaction marker's `settled_held_bytes` up to at
    /// least `total_held_bytes` after `HostingManager::load_from_storage`
    /// migrates `STATE_TABLE` rows that lacked `HOSTING_METADATA_TABLE` rows
    /// when `ReDb::new` ran (#5853).
    ///
    /// Closes the eviction-lag crash window where `HOSTING_METADATA_TABLE` was
    /// temporarily lower than `STATE_TABLE` during startup reclaim (causing
    /// `NotWorthwhile` to lower `settled_held_bytes`) before `load_from_storage`
    /// resurrected those rows back into `HOSTING_METADATA_TABLE`.
    ///
    /// No-op when no compaction marker exists, when the marker has no valid
    /// `settled_held_bytes` pairing, or when the stored `settled_held_bytes`
    /// is already `>= total_held_bytes`.
    pub(crate) fn raise_compaction_marker_held_bytes(
        &self,
        total_held_bytes: u64,
    ) -> Result<(), redb::Error> {
        let Some(marker) = self.read_guarded(Self::read_compaction_marker_in_txn)? else {
            return Ok(());
        };
        let Some(existing_held) = marker.settled_held_bytes else {
            return Ok(());
        };
        if existing_held >= total_held_bytes {
            return Ok(());
        }
        let txn = self.begin_write()?;
        {
            let mut table = txn.open_table(COMPACTION_MARKER_TABLE)?;
            // Re-verify the full marker pairing and monotonic raise condition
            // atomically inside the write transaction.
            let current_settled = table.get(COMPACTION_MARKER_KEY)?.map(|g| g.value());
            let current_held_for = table
                .get(COMPACTION_MARKER_HELD_FOR_KEY)?
                .map(|g| g.value());
            let current_held = table.get(COMPACTION_MARKER_HELD_KEY)?.map(|g| g.value());
            if current_settled == Some(marker.settled_bytes)
                && current_held_for == Some(marker.settled_bytes)
                && current_held.is_some_and(|h| h < total_held_bytes)
            {
                table.insert(COMPACTION_MARKER_HELD_KEY, total_held_bytes)?;
                table.insert(COMPACTION_MARKER_HELD_FOR_KEY, marker.settled_bytes)?;
            }
        }
        Self::commit_guarded(txn)
    }

    #[cfg(test)]
    pub(crate) fn test_set_compaction_marker(
        &self,
        settled_bytes: u64,
        settled_held_bytes: Option<u64>,
    ) {
        assert!(Self::write_compaction_marker(
            &self.db,
            Path::new("test_db"),
            settled_bytes,
            settled_held_bytes,
        ));
    }

    #[cfg(test)]
    pub(crate) fn test_compaction_marker_held_bytes(&self) -> Option<u64> {
        Self::read_compaction_marker(&self.db)
            .expect("read compaction marker")
            .and_then(|m| m.settled_held_bytes)
    }

    /// Bytes held by pages the btrees actually occupy, or `Err` if sizing
    /// failed (in which case the caller reopens the handle and skips
    /// compaction).
    ///
    /// `stats` lives on the write transaction, so one is opened purely to read
    /// it and explicitly aborted. `WriteTransaction::new` performs no disk
    /// writes and `abort` consumes the transaction, so nothing is left behind;
    /// redb's own `Database::new` uses the same begin/read/abort shape.
    fn pages_in_use_bytes(db: &Database, db_path: &Path) -> Result<u64, redb::Error> {
        let txn = match db.begin_write() {
            Ok(txn) => txn,
            Err(e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    "Could not open a transaction to size the contract database; skipping compaction"
                );
                return Err(e.into());
            }
        };
        let stats = txn.stats();
        // Abort regardless of the stats outcome so no transaction is left live
        // to block the compaction below.
        if let Err(e) = txn.abort() {
            tracing::warn!(
                db_path = ?db_path,
                error = %e,
                "Could not abort the sizing transaction; skipping compaction"
            );
            return Err(e.into());
        }
        match stats {
            Ok(stats) => Ok(stats
                .allocated_pages()
                .saturating_mul(stats.page_size() as u64)),
            Err(e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    "Could not read contract database stats; skipping compaction"
                );
                Err(e.into())
            }
        }
    }

    fn initialize_database(
        db: Database,
        #[cfg_attr(not(test), allow(unused_variables))] page_cache_bytes: usize,
    ) -> Result<Self, redb::Error> {
        let mut db = Self {
            db: Arc::new(db),
            contract_blob_lock: Arc::new(Mutex::new(())),
            state_sizes: None,
            #[cfg(test)]
            page_cache_bytes,
        };
        let txn = db.db.begin_write()?;
        {
            txn.open_table(STATE_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "STATE_TABLE",
                    phase = "table_init_failed",
                    "Failed to open STATE_TABLE"
                );
                e
            })?;

            txn.open_table(CONTRACT_PARAMS_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "CONTRACT_PARAMS_TABLE",
                    phase = "table_init_failed",
                    "Failed to open CONTRACT_PARAMS_TABLE"
                );
                e
            })?;

            txn.open_table(HOSTING_METADATA_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "HOSTING_METADATA_TABLE",
                    phase = "table_init_failed",
                    "Failed to open HOSTING_METADATA_TABLE"
                );
                e
            })?;

            // Index tables for contract/delegate/secrets stores
            // These replace the legacy KEY_DATA files
            txn.open_table(CONTRACT_INDEX_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "CONTRACT_INDEX_TABLE",
                    phase = "table_init_failed",
                    "Failed to open CONTRACT_INDEX_TABLE"
                );
                e
            })?;

            txn.open_table(DELEGATE_INDEX_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "DELEGATE_INDEX_TABLE",
                    phase = "table_init_failed",
                    "Failed to open DELEGATE_INDEX_TABLE"
                );
                e
            })?;

            txn.open_table(SECRETS_INDEX_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "SECRETS_INDEX_TABLE",
                    phase = "table_init_failed",
                    "Failed to open SECRETS_INDEX_TABLE"
                );
                e
            })?;

            // Per-user secrets index (P1 of #4381). Created on first open of
            // upgraded databases too — redb creates missing tables inside the
            // same write txn that opens them, so old DBs gain an empty table
            // without disturbing the single-user SECRETS_INDEX_TABLE above.
            txn.open_table(USER_SECRETS_INDEX_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "USER_SECRETS_INDEX_TABLE",
                    phase = "table_init_failed",
                    "Failed to open USER_SECRETS_INDEX_TABLE"
                );
                e
            })?;

            // Created on first open of upgraded databases too — redb creates
            // missing tables inside the same write txn that opens them.
            txn.open_table(BROKEN_INVARIANTS_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "BROKEN_INVARIANTS_TABLE",
                    phase = "table_init_failed",
                    "Failed to open BROKEN_INVARIANTS_TABLE"
                );
                e
            })?;

            // Delegate secret copy-forward marker (#4117). Created on first open
            // of upgraded databases too (same missing-table-in-write-txn
            // materialization as the tables above), so a pre-#4117 database
            // gains an empty table without disturbing any existing one.
            txn.open_table(MIGRATION_MARKER_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "MIGRATION_MARKER_TABLE",
                    phase = "table_init_failed",
                    "Failed to open MIGRATION_MARKER_TABLE"
                );
                e
            })?;

            // Delegate registration origins (#4117 H1) + reserved-marker hashes
            // (#4117 4a). Both created on first open of upgraded databases too.
            txn.open_table(DELEGATE_ORIGINS_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "DELEGATE_ORIGINS_TABLE",
                    phase = "table_init_failed",
                    "Failed to open DELEGATE_ORIGINS_TABLE"
                );
                e
            })?;

            txn.open_table(RESERVED_MARKER_HASHES_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "RESERVED_MARKER_HASHES_TABLE",
                    phase = "table_init_failed",
                    "Failed to open RESERVED_MARKER_HASHES_TABLE"
                );
                e
            })?;

            // Delegate capabilities: manifests + app grants. Created on first
            // open of upgraded databases too.
            for (table, name) in [
                (
                    DELEGATE_CAPABILITY_RECORDS_TABLE,
                    "DELEGATE_CAPABILITY_RECORDS_TABLE",
                ),
                (APP_CAPABILITY_GRANTS_TABLE, "APP_CAPABILITY_GRANTS_TABLE"),
                (NATIVE_APP_GRANTS_TABLE, "NATIVE_APP_GRANTS_TABLE"),
            ] {
                txn.open_table(table).map_err(|e| {
                    tracing::error!(
                        error = %e,
                        table = name,
                        phase = "table_init_failed",
                        "Failed to open delegate capability table"
                    );
                    e
                })?;
            }

            // Durable delegate subscriptions (#5493). Created empty on first
            // open of upgraded databases too, so an older database gains the
            // table without disturbing any existing one.
            txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE).map_err(|e| {
                tracing::error!(
                    error = %e,
                    table = "DELEGATE_SUBSCRIPTIONS_TABLE",
                    phase = "table_init_failed",
                    "Failed to open DELEGATE_SUBSCRIPTIONS_TABLE"
                );
                e
            })?;
            txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)
                .map_err(|e| {
                    tracing::error!(
                        error = %e,
                        table = "DELEGATE_SUBSCRIPTION_ORIGINS_TABLE",
                        phase = "table_init_failed",
                        "Failed to open DELEGATE_SUBSCRIPTION_ORIGINS_TABLE"
                    );
                    e
                })?;
        }
        txn.commit()?;
        db.state_sizes = db.load_state_sizes();
        Ok(db)
    }

    fn is_version_mismatch(error: &DatabaseError) -> bool {
        // Match on the specific UpgradeRequired error variant in redb 3.x
        // This is more robust than string matching on error messages
        matches!(error, DatabaseError::UpgradeRequired(..))
    }

    fn backup_and_remove_database(db_path: &Path) -> Result<(), redb::Error> {
        use std::io::ErrorKind;

        // Generate timestamped backup path
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let backup_path = db_path.with_extension(format!("db.backup.{}", timestamp));

        // Attempt to backup before removing
        match std::fs::rename(db_path, &backup_path) {
            Ok(_) => {
                tracing::info!(
                    backup_path = ?backup_path,
                    phase = "backup_complete",
                    "Old database backed up - you can safely delete this backup after verifying the new database works correctly"
                );
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // Database doesn't exist, nothing to backup
                tracing::debug!(
                    db_path = ?db_path,
                    "No existing database to backup"
                );
                Ok(())
            }
            Err(e) => {
                tracing::warn!(
                    db_path = ?db_path,
                    error = %e,
                    phase = "backup_failed",
                    "Failed to backup old database, attempting to remove it directly"
                );

                // If backup fails, try to remove directly
                std::fs::remove_file(db_path).map_err(|remove_err| {
                    tracing::error!(
                        db_path = ?db_path,
                        error = %remove_err,
                        phase = "remove_failed",
                        "Failed to remove incompatible database"
                    );
                    redb::Error::Io(remove_err)
                })?;

                tracing::info!(
                    db_path = ?db_path,
                    phase = "db_removed",
                    "Removed incompatible database (backup failed)"
                );
                Ok(())
            }
        }
    }

    // ==================== Hosting Metadata Methods ====================

    /// Store hosting metadata for a contract.
    pub fn store_hosting_metadata(
        &self,
        key: &ContractKey,
        metadata: HostingMetadata,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(HOSTING_METADATA_TABLE)?;
            tbl.insert(key.as_bytes(), metadata.to_bytes().as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Get hosting metadata for a contract.
    pub fn get_hosting_metadata(
        &self,
        key: &ContractKey,
    ) -> Result<Option<HostingMetadata>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(HOSTING_METADATA_TABLE)?;
            Ok(match tbl.get(key.as_bytes())? {
                Some(v) => HostingMetadata::from_bytes(v.value()),
                None => None,
            })
        })
    }

    /// Remove hosting metadata for a contract.
    pub fn remove_hosting_metadata(&self, key: &ContractKey) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(HOSTING_METADATA_TABLE)?;
            tbl.remove(key.as_bytes())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all hosting metadata from the database.
    /// Returns a vector of (ContractKey bytes, HostingMetadata) pairs.
    /// The caller must reconstruct ContractKey from the bytes.
    pub fn load_all_hosting_metadata(
        &self,
    ) -> Result<Vec<(Vec<u8>, HostingMetadata)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(HOSTING_METADATA_TABLE)?;

            let mut result = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                if let Some(metadata) = HostingMetadata::from_bytes(value.value()) {
                    result.push((key.value().to_vec(), metadata));
                }
            }
            Ok(result)
        })
    }

    /// Stored parameter size per contract instance id, read in one pass over
    /// the parameters table (for charging parameters to the hosting cache and
    /// disk tracker on restore). Rows whose key is not 32 bytes are skipped.
    pub fn load_all_params_sizes(
        &self,
    ) -> Result<std::collections::HashMap<[u8; 32], u64>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(CONTRACT_PARAMS_TABLE)?;
            let mut result = std::collections::HashMap::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                if let Ok(id) = <[u8; 32]>::try_from(key.value()) {
                    result.insert(id, value.value().len() as u64);
                }
            }
            Ok(result)
        })
    }

    /// Size of a contract's state in bytes, or `None` if no state is stored.
    ///
    /// Answered from memory, so it is cheap however large the state is, unless
    /// the index could not be built (see [`ReDb::load_state_sizes`]).
    pub fn get_state_size(&self, key: &ContractKey) -> Result<Option<u64>, redb::Error> {
        if let Some(index) = &self.state_sizes {
            return Ok(index.sizes.get(key.as_bytes()).map(|size| *size));
        }
        self.read_guarded(|txn| {
            let tbl = txn.open_table(STATE_TABLE)?;
            Ok(tbl.get(key.as_bytes())?.map(|v| v.value().len() as u64))
        })
    }

    /// Store a contract's state synchronously. Test-only.
    ///
    /// This is the same as `StateStorage::store` but without the async wrapper
    /// and **without hosting metadata updates**: `last_access_ms`,
    /// `access_type`, `state_size` and `code_hash` are not recorded, so a state
    /// written this way is not part of the hosting cache on restart. Tests use
    /// it to seed on-disk state in exactly that shape.
    ///
    /// Its production caller was the delegate `put_contract_state` host
    /// function, removed in #5637 because a write through here bypasses
    /// `StateStore` and so skips the executor chokepoints' side effects. Before
    /// giving this a production caller again: such a write MUST also invalidate
    /// `StateStore`'s change-detector and moka state-bytes cache, or the
    /// summarize/delta fast path can serve a STALE summary/delta against the
    /// new state → peer state divergence (#4621).
    #[cfg(test)]
    pub fn store_state_sync(
        &self,
        key: &ContractKey,
        state: WrappedState,
    ) -> Result<(), redb::Error> {
        let order = self.lock_state_writes();
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(STATE_TABLE)?;
            tbl.insert(key.as_bytes(), state.as_ref())?;
        }
        self.commit_state_write(txn, order, key, Some(state.size() as u64))
    }

    /// Read a contract's state synchronously.
    ///
    /// This is the same as `StateStorage::get` but without the async wrapper.
    /// Used by the delegate `local_contract_state` host function, which runs
    /// synchronously inside WASM `process()` execution.
    pub fn get_state_sync(&self, key: &ContractKey) -> Result<Option<WrappedState>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(STATE_TABLE)?;
            Ok(tbl
                .get(key.as_bytes())?
                .map(|v| WrappedState::new(v.value().to_vec())))
        })
    }

    /// Iterate all contract keys that have stored state.
    /// Returns the raw key bytes in key order - caller must reconstruct ContractKey.
    pub fn iter_all_state_keys(&self) -> Result<Vec<Vec<u8>>, redb::Error> {
        if let Some(index) = &self.state_sizes {
            let mut keys: Vec<_> = index.sizes.iter().map(|e| e.key().clone()).collect();
            keys.sort_unstable();
            return Ok(keys);
        }
        self.read_guarded(|txn| {
            let tbl = txn.open_table(STATE_TABLE)?;

            let mut result = Vec::new();
            for entry in tbl.iter()? {
                let (key, _) = entry?;
                result.push(key.value().to_vec());
            }
            Ok(result)
        })
    }

    // ==================== Contract Index Methods ====================
    // These replace the legacy KEY_DATA file in contracts directory

    /// Store a contract index entry: ContractInstanceId → CodeHash
    pub(crate) fn store_contract_index(
        &self,
        instance_id: &ContractInstanceId,
        code_hash: &CodeHash,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;
            tbl.insert(instance_id.as_ref(), code_hash.as_ref())?;
        }
        Self::commit_guarded(txn)
    }

    /// Get the CodeHash for a ContractInstanceId
    pub fn get_contract_index(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<Option<CodeHash>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;
            match tbl.get(instance_id.as_ref())? {
                Some(v) => {
                    let bytes: [u8; 32] = v.value().try_into().map_err(|_| {
                        redb::Error::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Invalid CodeHash length",
                        ))
                    })?;
                    Ok(Some(CodeHash::from(&bytes)))
                }
                None => Ok(None),
            }
        })
    }

    /// The index row for `instance_id`, telling a row whose value is not a
    /// 32-byte code hash apart from an absent row. [`Self::get_contract_index`]
    /// reports such a row as an `Io(InvalidData)` error, which a caller cannot
    /// tell apart from a read failure without matching on the error kind.
    pub fn contract_index_entry(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<ContractIndexEntry, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;
            Ok(match tbl.get(instance_id.as_ref())? {
                Some(v) => match <[u8; 32]>::try_from(v.value()) {
                    Ok(bytes) => ContractIndexEntry::Valid(CodeHash::from(&bytes)),
                    Err(_) => ContractIndexEntry::Malformed,
                },
                None => ContractIndexEntry::Absent,
            })
        })
    }

    /// Write a raw contract-index row, bypassing the key and value shapes, so
    /// tests can build the corrupted rows the read paths must handle.
    #[cfg(test)]
    pub(crate) fn insert_raw_contract_index_row(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;
            tbl.insert(key, value)?;
        }
        Self::commit_guarded(txn)
    }

    /// The stored parameters of the contract `instance_id`.
    pub(crate) fn contract_params(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<Option<Parameters<'static>>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(CONTRACT_PARAMS_TABLE)?;
            Ok(tbl
                .get(instance_id.as_ref())?
                .map(|v| Parameters::from(v.value().to_vec())))
        })
    }

    /// Remove a contract index entry
    pub fn remove_contract_index(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;
            tbl.remove(instance_id.as_ref())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all contract index entries. A corrupted index row is skipped,
    /// reported in [`IndexRows::corrupted`] and left in ReDb.
    pub fn load_all_contract_index(
        &self,
    ) -> Result<IndexRows<(ContractInstanceId, CodeHash)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(CONTRACT_INDEX_TABLE)?;

            let mut rows = Vec::new();
            let mut corrupted = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                match (
                    <[u8; 32]>::try_from(key.value()),
                    <[u8; 32]>::try_from(value.value()),
                ) {
                    (Ok(key_bytes), Ok(value_bytes)) => rows.push((
                        ContractInstanceId::new(key_bytes),
                        CodeHash::from(&value_bytes),
                    )),
                    (_, value_bytes) => corrupted.push(CorruptedIndexRow {
                        key: key.value().to_vec(),
                        value_len: value.value().len(),
                        code_hash: value_bytes.ok().map(|v| CodeHash::from(&v)),
                    }),
                }
            }
            Ok(IndexRows { rows, corrupted })
        })
    }

    // ==================== Delegate Index Methods ====================
    // These replace the legacy KEY_DATA file in delegates directory

    /// Store a delegate index entry: DelegateKey → CodeHash
    /// DelegateKey is serialized as 64 bytes (32 byte key + 32 byte code_hash)
    pub(crate) fn store_delegate_index(
        &self,
        delegate_key: &DelegateKey,
        code_hash: &CodeHash,
    ) -> Result<(), redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_INDEX_TABLE)?;
            tbl.insert(key_bytes.as_slice(), code_hash.as_ref())?;
        }
        Self::commit_guarded(txn)
    }

    /// Get the CodeHash for a DelegateKey
    pub fn get_delegate_index(
        &self,
        delegate_key: &DelegateKey,
    ) -> Result<Option<CodeHash>, redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_INDEX_TABLE)?;
            match tbl.get(key_bytes.as_slice())? {
                Some(v) => {
                    let bytes: [u8; 32] = v.value().try_into().map_err(|_| {
                        redb::Error::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Invalid CodeHash length",
                        ))
                    })?;
                    Ok(Some(CodeHash::from(&bytes)))
                }
                None => Ok(None),
            }
        })
    }

    /// Remove a delegate index entry
    pub fn remove_delegate_index(&self, delegate_key: &DelegateKey) -> Result<(), redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_INDEX_TABLE)?;
            tbl.remove(key_bytes.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all delegate index entries. A corrupted index row is skipped,
    /// reported in [`IndexRows::corrupted`] and left in ReDb.
    pub fn load_all_delegate_index(
        &self,
    ) -> Result<IndexRows<(DelegateKey, CodeHash)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_INDEX_TABLE)?;

            let mut rows = Vec::new();
            let mut corrupted = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let key_bytes = key.value();
                let value_bytes = <[u8; 32]>::try_from(value.value());
                let (64, Ok(value_bytes)) = (key_bytes.len(), value_bytes) else {
                    corrupted.push(CorruptedIndexRow {
                        key: key_bytes.to_vec(),
                        value_len: value.value().len(),
                        code_hash: value_bytes.ok().map(|v| CodeHash::from(&v)),
                    });
                    continue;
                };
                let delegate_key_bytes: [u8; 32] = key_bytes[..32].try_into().unwrap();
                let code_hash_bytes: [u8; 32] = key_bytes[32..].try_into().unwrap();

                let delegate_key =
                    DelegateKey::new(delegate_key_bytes, CodeHash::from(&code_hash_bytes));
                rows.push((delegate_key, CodeHash::from(&value_bytes)));
            }
            Ok(IndexRows { rows, corrupted })
        })
    }

    /// Write a raw delegate-index row, bypassing the key and value shapes, so
    /// tests can build the corrupted rows the read paths must handle.
    #[cfg(test)]
    pub(crate) fn insert_raw_delegate_index_row(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_INDEX_TABLE)?;
            tbl.insert(key, value)?;
        }
        Self::commit_guarded(txn)
    }

    // ==================== Secrets Index Methods ====================
    // These replace the legacy KEY_DATA file in secrets directory

    /// Store a secrets index entry: DelegateKey → concatenated secret key hashes
    pub fn store_secrets_index(
        &self,
        delegate_key: &DelegateKey,
        secret_keys: &[[u8; 32]],
    ) -> Result<(), redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        // Concatenate all secret keys
        let mut value_bytes = Vec::with_capacity(secret_keys.len() * 32);
        for sk in secret_keys {
            value_bytes.extend_from_slice(sk);
        }

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(SECRETS_INDEX_TABLE)?;
            tbl.insert(key_bytes.as_slice(), value_bytes.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Get the secret key hashes for a DelegateKey
    pub fn get_secrets_index(
        &self,
        delegate_key: &DelegateKey,
    ) -> Result<Option<Vec<[u8; 32]>>, redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        self.read_guarded(|txn| {
            let tbl = txn.open_table(SECRETS_INDEX_TABLE)?;
            match tbl.get(key_bytes.as_slice())? {
                Some(v) => {
                    let value = v.value();
                    if value.len() % 32 != 0 {
                        return Err(redb::Error::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Invalid secrets index value length",
                        )));
                    }
                    let mut result = Vec::with_capacity(value.len() / 32);
                    for chunk in value.chunks(32) {
                        let arr: [u8; 32] = chunk.try_into().unwrap();
                        result.push(arr);
                    }
                    Ok(Some(result))
                }
                None => Ok(None),
            }
        })
    }

    /// Remove a secrets index entry
    pub fn remove_secrets_index(&self, delegate_key: &DelegateKey) -> Result<(), redb::Error> {
        let mut key_bytes = [0u8; 64];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..].copy_from_slice(delegate_key.code_hash().as_ref());

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(SECRETS_INDEX_TABLE)?;
            tbl.remove(key_bytes.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all secrets index entries
    #[allow(clippy::type_complexity)]
    pub fn load_all_secrets_index(&self) -> Result<Vec<(DelegateKey, Vec<[u8; 32]>)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(SECRETS_INDEX_TABLE)?;

            let mut result = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let key_bytes = key.value();
                if key_bytes.len() != 64 {
                    continue; // Skip malformed entries
                }
                let delegate_key_bytes: [u8; 32] = key_bytes[..32].try_into().unwrap();
                let code_hash_bytes: [u8; 32] = key_bytes[32..].try_into().unwrap();

                let value_bytes = value.value();
                if value_bytes.len() % 32 != 0 {
                    continue; // Skip malformed entries
                }
                let mut secret_keys = Vec::with_capacity(value_bytes.len() / 32);
                for chunk in value_bytes.chunks(32) {
                    let arr: [u8; 32] = chunk.try_into().unwrap();
                    secret_keys.push(arr);
                }

                let delegate_key =
                    DelegateKey::new(delegate_key_bytes, CodeHash::from(&code_hash_bytes));
                result.push((delegate_key, secret_keys));
            }
            Ok(result)
        })
    }

    /// The code hashes recorded for the 32-byte delegate key `key` in the
    /// secrets index: in the single-user table when `user` is `None`, else in
    /// the per-user table, keeping only `user`'s rows. A prefix range scan
    /// over this key's rows: in the per-user table that visits the key's rows
    /// for EVERY user and filters them, so the cost is all of this key's rows,
    /// never the whole table.
    /// Used by the secrets export to recover a delegate's real code hash
    /// (`SecretsStore::walk_scope_secrets_on_disk`).
    pub fn code_hashes_for_delegate(
        &self,
        key: &[u8; 32],
        user: Option<&[u8; 32]>,
    ) -> Result<Vec<[u8; 32]>, redb::Error> {
        let suffix = if user.is_some() { 64 } else { 32 };
        let mut lo = vec![0u8; 32 + suffix];
        let mut hi = vec![0xffu8; 32 + suffix];
        lo[..32].copy_from_slice(key);
        hi[..32].copy_from_slice(key);
        let table = if user.is_some() {
            USER_SECRETS_INDEX_TABLE
        } else {
            SECRETS_INDEX_TABLE
        };
        self.read_guarded(|txn| {
            let tbl = txn.open_table(table)?;
            let mut out = Vec::new();
            for entry in tbl.range(lo.as_slice()..=hi.as_slice())? {
                let (k, _) = entry?;
                let k = k.value();
                if k.len() != 32 + suffix {
                    continue;
                }
                if let Some(user) = user
                    && &k[64..] != user.as_slice()
                {
                    continue;
                }
                let code_hash: [u8; 32] = k[32..64].try_into().unwrap();
                out.push(code_hash);
            }
            Ok(out)
        })
    }

    // ============== Per-User Secrets Index Methods (P1 of #4381) ==============
    // SEPARATE table from the single-user index above; the DelegateKey is
    // suffixed with the 32-byte UserId so each user's set is independent. The
    // single-user SECRETS_INDEX_TABLE is never touched by these methods.

    /// Build the 96-byte composite key `DelegateKey(64) || UserId(32)`.
    fn user_index_key(delegate_key: &DelegateKey, user_id: &[u8; 32]) -> [u8; 96] {
        let mut key_bytes = [0u8; 96];
        key_bytes[..32].copy_from_slice(delegate_key.as_ref());
        key_bytes[32..64].copy_from_slice(delegate_key.code_hash().as_ref());
        key_bytes[64..].copy_from_slice(user_id);
        key_bytes
    }

    /// Store a per-user secrets index entry:
    /// `(DelegateKey, UserId) → concatenated secret key hashes`.
    pub fn store_user_secrets_index(
        &self,
        delegate_key: &DelegateKey,
        user_id: &[u8; 32],
        secret_keys: &[[u8; 32]],
    ) -> Result<(), redb::Error> {
        let key_bytes = Self::user_index_key(delegate_key, user_id);

        let mut value_bytes = Vec::with_capacity(secret_keys.len() * 32);
        for sk in secret_keys {
            value_bytes.extend_from_slice(sk);
        }

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(USER_SECRETS_INDEX_TABLE)?;
            tbl.insert(key_bytes.as_slice(), value_bytes.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Write `value` as the raw user secrets index row, so a test can plant a
    /// malformed one.
    #[cfg(test)]
    pub(crate) fn test_put_raw_user_secrets_index(
        &self,
        delegate_key: &DelegateKey,
        user_id: &[u8; 32],
        value: &[u8],
    ) {
        let key_bytes = Self::user_index_key(delegate_key, user_id);
        let txn = self.begin_write().unwrap();
        {
            let mut tbl = txn.open_table(USER_SECRETS_INDEX_TABLE).unwrap();
            tbl.insert(key_bytes.as_slice(), value).unwrap();
        }
        Self::commit_guarded(txn).unwrap();
    }

    /// Get the secret key hashes for a `(DelegateKey, UserId)` pair, or `None`
    /// when there is no row. This is how `SecretsStore` reads the per-user
    /// index; it keeps no copy in memory. A row whose length is not a multiple
    /// of 32 is an `Io` error of kind `InvalidData`.
    pub fn get_user_secrets_index(
        &self,
        delegate_key: &DelegateKey,
        user_id: &[u8; 32],
    ) -> Result<Option<Vec<[u8; 32]>>, redb::Error> {
        let key_bytes = Self::user_index_key(delegate_key, user_id);

        self.read_guarded(|txn| {
            let tbl = txn.open_table(USER_SECRETS_INDEX_TABLE)?;
            match tbl.get(key_bytes.as_slice())? {
                Some(v) => {
                    let value = v.value();
                    if value.len() % 32 != 0 {
                        return Err(redb::Error::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Invalid user secrets index value length",
                        )));
                    }
                    let mut result = Vec::with_capacity(value.len() / 32);
                    for chunk in value.chunks(32) {
                        let arr: [u8; 32] = chunk.try_into().unwrap();
                        result.push(arr);
                    }
                    Ok(Some(result))
                }
                None => Ok(None),
            }
        })
    }

    /// Remove a per-user secrets index entry. Called by the inactive-user TTL
    /// reclaim (#4561, P5 of #4381) in production, and by index tests.
    pub fn remove_user_secrets_index(
        &self,
        delegate_key: &DelegateKey,
        user_id: &[u8; 32],
    ) -> Result<(), redb::Error> {
        let key_bytes = Self::user_index_key(delegate_key, user_id);

        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(USER_SECRETS_INDEX_TABLE)?;
            tbl.remove(key_bytes.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all per-user secrets index entries as
    /// `((DelegateKey, UserId bytes), secret key hashes)`.
    #[allow(clippy::type_complexity)]
    pub fn load_all_user_secrets_index(
        &self,
    ) -> Result<Vec<((DelegateKey, [u8; 32]), Vec<[u8; 32]>)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(USER_SECRETS_INDEX_TABLE)?;

            let mut result = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let key_bytes = key.value();
                if key_bytes.len() != 96 {
                    // Skip malformed entries. The write path always emits a
                    // 96-byte composite key (DelegateKey(64) || UserId(32)); a
                    // wrong length means an externally-corrupted or
                    // future-format row. Drop it rather than panic on the
                    // fixed-size `try_into`s below, and warn so the corruption
                    // is visible in monitoring.
                    tracing::warn!(
                        len = key_bytes.len(),
                        "Skipping malformed user-secrets-index row (key length != 96)"
                    );
                    continue;
                }
                let delegate_key_bytes: [u8; 32] = key_bytes[..32].try_into().unwrap();
                let code_hash_bytes: [u8; 32] = key_bytes[32..64].try_into().unwrap();
                let user_id_bytes: [u8; 32] = key_bytes[64..].try_into().unwrap();

                let value_bytes = value.value();
                if value_bytes.len() % 32 != 0 {
                    // Skip malformed entries. The value is a concatenation of
                    // 32-byte secret-key hashes, so a length not divisible by
                    // 32 is corruption. Warn and drop rather than splitting a
                    // partial hash.
                    tracing::warn!(
                        len = value_bytes.len(),
                        "Skipping malformed user-secrets-index row (value length not a multiple of 32)"
                    );
                    continue;
                }
                let mut secret_keys = Vec::with_capacity(value_bytes.len() / 32);
                for chunk in value_bytes.chunks(32) {
                    let arr: [u8; 32] = chunk.try_into().unwrap();
                    secret_keys.push(arr);
                }

                let delegate_key =
                    DelegateKey::new(delegate_key_bytes, CodeHash::from(&code_hash_bytes));
                result.push(((delegate_key, user_id_bytes), secret_keys));
            }
            Ok(result)
        })
    }

    // ============ Delegate Secret Copy-Forward Marker (#4117) ============
    // One-shot idempotence / anti-resurrection marker keyed on the
    // `(predecessor, successor)` delegate pair. See `MIGRATION_MARKER_TABLE`
    // and `SecretsStore::migrate_secrets`.

    /// Build the 128-byte composite key `predecessor(64) || successor(64)`,
    /// where each 64-byte half is `DelegateKey.key(32) || code_hash(32)` — the
    /// same DelegateKey encoding the secrets-index tables use.
    fn migration_marker_key(predecessor: &DelegateKey, successor: &DelegateKey) -> [u8; 128] {
        let mut key_bytes = [0u8; 128];
        key_bytes[..32].copy_from_slice(predecessor.as_ref());
        key_bytes[32..64].copy_from_slice(predecessor.code_hash().as_ref());
        key_bytes[64..96].copy_from_slice(successor.as_ref());
        key_bytes[96..].copy_from_slice(successor.code_hash().as_ref());
        key_bytes
    }

    /// Persist the copy-forward marker for `(predecessor, successor)`. The
    /// `value` is the opaque, versioned audit blob built by the secrets store.
    /// Idempotent: re-writing the same pair overwrites in place.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb write transaction, table open, or
    /// commit fails (e.g. a backend I/O error).
    pub fn store_migration_marker(
        &self,
        predecessor: &DelegateKey,
        successor: &DelegateKey,
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let key_bytes = Self::migration_marker_key(predecessor, successor);
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(MIGRATION_MARKER_TABLE)?;
            tbl.insert(key_bytes.as_slice(), value)?;
        }
        Self::commit_guarded(txn)
    }

    /// Fetch the copy-forward marker for `(predecessor, successor)`, or `None`
    /// if this pair has never been migrated. The returned bytes are the opaque
    /// audit blob the secrets store wrote; only the store interprets them.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb read transaction, table open, or
    /// lookup fails (e.g. a backend I/O error).
    pub fn get_migration_marker(
        &self,
        predecessor: &DelegateKey,
        successor: &DelegateKey,
    ) -> Result<Option<Vec<u8>>, redb::Error> {
        let key_bytes = Self::migration_marker_key(predecessor, successor);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(MIGRATION_MARKER_TABLE)?;
            match tbl.get(key_bytes.as_slice())? {
                Some(v) => Ok(Some(v.value().to_vec())),
                None => Ok(None),
            }
        })
    }

    // ========== Delegate registration origins (#4117 H1) ==========

    /// 64-byte delegate key `DelegateKey.key(32) || code_hash(32)` — the same
    /// encoding the secrets-index tables use.
    ///
    /// NOTE (#4117 L3): this redb row key includes the `code_hash`, whereas the
    /// copy-forward's on-disk namespace and the migration gate are keyed on the
    /// 32-byte delegate KEY only (`DelegateKey::encode()`). This is harmless:
    /// `key = BLAKE3(code_hash || params)`, so key and code_hash move together —
    /// two `DelegateKey`s that share a key but differ in code_hash cannot occur
    /// for a real delegate. The wider row key just matches the sibling
    /// secrets-index tables' convention.
    fn delegate_key64(delegate: &DelegateKey) -> [u8; 64] {
        let mut b = [0u8; 64];
        b[..32].copy_from_slice(delegate.as_ref());
        b[32..].copy_from_slice(delegate.code_hash().as_ref());
        b
    }

    /// Record the origin under which `delegate` was FIRST registered —
    /// FIRST-WRITER-WINS and IMMUTABLE (#4117 H1). The record is written only if
    /// none exists; a later registration NEVER modifies it. This is the whole
    /// security property: an attacker who re-registers a victim's
    /// (public-derivable) WASM later cannot add itself to the origin set, so it
    /// can never satisfy the copy-forward same-origin gate for that delegate.
    /// `origin = None` records the Admin/None class (a token-less / loopback
    /// registration), which the gate treats as NEVER privileged. Returns whether
    /// a NEW record was written (`false` if one already existed).
    ///
    /// Value encoding (unchanged): `[has_admin_none: 1][origin: 32 if Some]` — a
    /// first-Some writer stores `[0][C]`, a first-None writer stores `[1]`.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb write transaction, table open,
    /// lookup, or commit fails (e.g. a backend I/O error). The caller MUST fail
    /// the registration on `Err` (persistence-succeeds-before-usable).
    pub fn record_delegate_origin_first_writer(
        &self,
        delegate: &DelegateKey,
        origin: Option<[u8; 32]>,
    ) -> Result<bool, redb::Error> {
        let key = Self::delegate_key64(delegate);
        let txn = self.begin_write()?;
        let wrote = {
            let mut tbl = txn.open_table(DELEGATE_ORIGINS_TABLE)?;
            if tbl.get(key.as_slice())?.is_some() {
                false
            } else {
                let mut value = Vec::with_capacity(1 + 32);
                match origin {
                    None => value.push(1u8), // Admin/None class, no Some origin
                    Some(o) => {
                        value.push(0u8);
                        value.extend_from_slice(&o);
                    }
                }
                tbl.insert(key.as_slice(), value.as_slice())?;
                true
            }
        };
        Self::commit_guarded(txn)?;
        Ok(wrote)
    }

    // ==================== Delegate Capability Methods ====================
    // Raw byte storage for `contract::delegate_capabilities`, which owns the
    // encoding. Two tables, both small: one row per manifest-declaring
    // delegate, one per (app, capability) the user answered.

    pub(crate) fn put_delegate_capability_record(
        &self,
        delegate: &DelegateKey,
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let key = Self::delegate_key64(delegate);
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_CAPABILITY_RECORDS_TABLE)?;
            tbl.insert(key.as_slice(), value)?;
        }
        Self::commit_guarded(txn)
    }

    pub(crate) fn get_delegate_capability_record(
        &self,
        delegate: &DelegateKey,
    ) -> Result<Option<Vec<u8>>, redb::Error> {
        let key = Self::delegate_key64(delegate);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_CAPABILITY_RECORDS_TABLE)?;
            Ok(tbl.get(key.as_slice())?.map(|v| v.value().to_vec()))
        })
    }

    pub(crate) fn remove_delegate_capability_record(
        &self,
        delegate: &DelegateKey,
    ) -> Result<(), redb::Error> {
        let key = Self::delegate_key64(delegate);
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_CAPABILITY_RECORDS_TABLE)?;
            tbl.remove(key.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Every record, skipping rows whose key is not 64 bytes.
    pub(crate) fn load_all_delegate_capability_records(
        &self,
    ) -> Result<Vec<(DelegateKey, Vec<u8>)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_CAPABILITY_RECORDS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let k = key.value();
                let (Ok(dk), Ok(ch)) = (
                    <[u8; 32]>::try_from(&k[..k.len().min(32)]),
                    <[u8; 32]>::try_from(&k[k.len().min(32)..]),
                ) else {
                    continue;
                };
                out.push((
                    DelegateKey::new(dk, CodeHash::new(ch)),
                    value.value().to_vec(),
                ));
            }
            Ok(out)
        })
    }

    pub(crate) fn put_app_capability_grant(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(APP_CAPABILITY_GRANTS_TABLE)?;
            tbl.insert(key, value)?;
        }
        Self::commit_guarded(txn)
    }

    pub(crate) fn get_app_capability_grant(
        &self,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(APP_CAPABILITY_GRANTS_TABLE)?;
            Ok(tbl.get(key)?.map(|v| v.value().to_vec()))
        })
    }

    pub(crate) fn remove_app_capability_grant(&self, key: &[u8]) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(APP_CAPABILITY_GRANTS_TABLE)?;
            tbl.remove(key)?;
        }
        Self::commit_guarded(txn)
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn load_all_app_capability_grants(
        &self,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(APP_CAPABILITY_GRANTS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                out.push((key.value().to_vec(), value.value().to_vec()));
            }
            Ok(out)
        })
    }

    /// Insert unless the table already holds `max` rows; count and insert in
    /// one write transaction. `Ok(false)` when refused. A key already present
    /// is left as it is and reported `Ok(true)`.
    pub(crate) fn insert_native_app_grant_capped(
        &self,
        token_hash: &[u8; 32],
        value: &[u8],
        max: usize,
    ) -> Result<bool, redb::Error> {
        let txn = self.begin_write()?;
        let (stored, wrote) = {
            let mut tbl = txn.open_table(NATIVE_APP_GRANTS_TABLE)?;
            if tbl.get(token_hash.as_slice())?.is_some() {
                // Idempotent: already stored, not counted against the cap.
                (true, false)
            } else if tbl.len()? >= max as u64 {
                (false, false)
            } else {
                tbl.insert(token_hash.as_slice(), value)?;
                (true, true)
            }
        };
        if wrote {
            Self::commit_guarded(txn)?;
        } else {
            txn.abort()?;
        }
        Ok(stored)
    }

    /// Rewrite an existing row with `update(old)` in one write transaction;
    /// never recreates an absent (revoked) row.
    pub(crate) fn update_native_app_grant_if_present(
        &self,
        token_hash: &[u8; 32],
        update: &mut dyn FnMut(&[u8]) -> Option<Vec<u8>>,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        let changed = {
            let mut tbl = txn.open_table(NATIVE_APP_GRANTS_TABLE)?;
            let new = tbl
                .get(token_hash.as_slice())?
                .and_then(|old| update(old.value()));
            match new {
                Some(new) => {
                    tbl.insert(token_hash.as_slice(), new.as_slice())?;
                    true
                }
                None => false,
            }
        };
        if changed {
            Self::commit_guarded(txn)?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    pub(crate) fn get_native_app_grant(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<Option<Vec<u8>>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(NATIVE_APP_GRANTS_TABLE)?;
            Ok(tbl.get(token_hash.as_slice())?.map(|v| v.value().to_vec()))
        })
    }

    /// `true` if a row was removed.
    pub(crate) fn remove_native_app_grant(
        &self,
        token_hash: &[u8; 32],
    ) -> Result<bool, redb::Error> {
        let txn = self.begin_write()?;
        let removed = {
            let mut tbl = txn.open_table(NATIVE_APP_GRANTS_TABLE)?;
            tbl.remove(token_hash.as_slice())?.is_some()
        };
        if removed {
            Self::commit_guarded(txn)?;
        } else {
            txn.abort()?;
        }
        Ok(removed)
    }

    /// Every native grant, skipping rows whose key is not 32 bytes.
    #[allow(clippy::type_complexity)]
    pub(crate) fn load_all_native_app_grants(
        &self,
    ) -> Result<Vec<([u8; 32], Vec<u8>)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(NATIVE_APP_GRANTS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let Ok(hash) = <[u8; 32]>::try_from(key.value()) else {
                    continue;
                };
                out.push((hash, value.value().to_vec()));
            }
            Ok(out)
        })
    }

    /// Fetch `delegate`'s FIRST-registration origin as `(has_admin_none,
    /// origins)`, or `None` if the delegate has never been registered on this
    /// node (the NoProvenance case — copy-forward refuses). With first-writer
    /// -wins, `origins` holds at most one entry.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb read transaction, table open, or
    /// lookup fails (e.g. a backend I/O error). Copy-forward treats an `Err`
    /// here as fail-closed (refuse the copy).
    #[allow(clippy::type_complexity)]
    pub fn get_delegate_origins(
        &self,
        delegate: &DelegateKey,
    ) -> Result<Option<(bool, Vec<[u8; 32]>)>, redb::Error> {
        let key = Self::delegate_key64(delegate);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_ORIGINS_TABLE)?;
            match tbl.get(key.as_slice())? {
                Some(v) => Ok(Some(Self::decode_origins(v.value()))),
                None => Ok(None),
            }
        })
    }

    fn decode_origins(bytes: &[u8]) -> (bool, Vec<[u8; 32]>) {
        if bytes.is_empty() {
            return (false, Vec::new());
        }
        let has_admin_none = bytes[0] != 0;
        let rest = &bytes[1..];
        // `as_chunks` yields `[u8; 32]` arrays directly, so decoding needs no
        // fallible conversion; a trailing partial chunk is ignored.
        let origins = rest.as_chunks::<32>().0.to_vec();
        (has_admin_none, origins)
    }

    // ========== Reserved-marker hashes (#4117 finding 4a / P2a) ==========

    /// Per-delegate cap on recorded reserved-marker hashes. Bounds the table
    /// against a delegate that somehow accretes many reserved entries; a real
    /// delegate's reserved set is at most its predecessor count (itself capped at
    /// registration). Over the cap, further entries are not recorded (the
    /// below-cap `.keys` union still covers a freshly-written marker).
    pub(crate) const MAX_RESERVED_MARKER_HASHES_PER_DELEGATE: usize = 256;

    /// 96-byte row key `delegate_key64(64) || hash(32)` for the individually
    /// -keyed reserved-marker table (no read-modify-write of a growing blob —
    /// #4117 P2a).
    fn reserved_marker_row_key(delegate: &DelegateKey, hash: &[u8; 32]) -> [u8; 96] {
        let mut k = [0u8; 96];
        k[..64].copy_from_slice(&Self::delegate_key64(delegate));
        k[64..].copy_from_slice(hash);
        k
    }

    /// Record that `delegate` holds a reserved-namespace coordination secret with
    /// hash `hash`, as an individually-keyed row (#4117 P2a — no read-modify
    /// -write amplification). Idempotent; bounded at
    /// [`Self::MAX_RESERVED_MARKER_HASHES_PER_DELEGATE`] per delegate.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb write transaction, table open, range
    /// count, or commit fails (e.g. a backend I/O error).
    pub fn add_reserved_marker_hash(
        &self,
        delegate: &DelegateKey,
        hash: &[u8; 32],
    ) -> Result<(), redb::Error> {
        let row_key = Self::reserved_marker_row_key(delegate, hash);
        let (lo, hi) = Self::reserved_marker_range(delegate);
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(RESERVED_MARKER_HASHES_TABLE)?;
            // Idempotent + capped. Counting the existing rows is bounded by the
            // cap; a present row means we're done.
            if tbl.get(row_key.as_slice())?.is_none() {
                let count = tbl.range(lo.as_slice()..=hi.as_slice())?.count();
                if count < Self::MAX_RESERVED_MARKER_HASHES_PER_DELEGATE {
                    tbl.insert(row_key.as_slice(), [1u8].as_slice())?;
                } else {
                    tracing::warn!(
                        delegate = %delegate.encode(),
                        cap = Self::MAX_RESERVED_MARKER_HASHES_PER_DELEGATE,
                        "reserved-marker hash set at cap; not recording (below-cap .keys union still covers fresh markers)"
                    );
                }
            }
        }
        Self::commit_guarded(txn)
    }

    /// Inclusive `[lo, hi]` 96-byte range bounds covering every reserved-marker
    /// row for `delegate` (its 64-byte prefix followed by all-zero .. all-ones
    /// hash).
    fn reserved_marker_range(delegate: &DelegateKey) -> ([u8; 96], [u8; 96]) {
        let mut lo = [0u8; 96];
        lo[..64].copy_from_slice(&Self::delegate_key64(delegate));
        let mut hi = [0xffu8; 96];
        hi[..64].copy_from_slice(&Self::delegate_key64(delegate));
        (lo, hi)
    }

    /// All reserved-namespace secret hashes recorded for `delegate`. Callers use
    /// this to EXCLUDE markers from copy-forward, so a read failure MUST NOT be
    /// silently treated as "no markers" (that would let a marker chain-copy as
    /// user data): the caller fails closed on `Err`.
    ///
    /// # Errors
    /// Returns `Err` if the underlying redb read transaction, table open, or
    /// range scan fails (e.g. a backend I/O error). Callers MUST fail closed on
    /// `Err` rather than treating it as "no markers".
    pub fn get_reserved_marker_hashes(
        &self,
        delegate: &DelegateKey,
    ) -> Result<Vec<[u8; 32]>, redb::Error> {
        let (lo, hi) = Self::reserved_marker_range(delegate);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(RESERVED_MARKER_HASHES_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.range(lo.as_slice()..=hi.as_slice())? {
                let (k, _v) = entry?;
                let key_bytes = k.value();
                // Rows are always 96 bytes (delegate64||hash), but decode
                // fallibly (no production `.unwrap()`): a malformed row is
                // skipped rather than panicking the read.
                if let Some(suffix) = key_bytes.get(64..) {
                    if let Ok(hash) = <[u8; 32]>::try_from(suffix) {
                        out.push(hash);
                    }
                }
            }
            Ok(out)
        })
    }

    // ==================== Broken Invariants Methods ====================
    // Per-contract record of detected CRDT-invariant violations. See
    // `ring::broken_invariants` for the in-memory tracker.

    /// Persist a broken-invariant flag for the given contract instance.
    /// `kind_byte` is the single-byte encoding produced by
    /// `BrokenInvariant::to_byte`. Repeated calls overwrite — the tracker's
    /// in-memory layer suppresses redundant writes for already-flagged
    /// contracts, but we don't depend on that here.
    pub fn store_broken_invariant(
        &self,
        instance_id: &ContractInstanceId,
        kind_byte: u8,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(BROKEN_INVARIANTS_TABLE)?;
            tbl.insert(instance_id.as_ref(), &[kind_byte][..])?;
        }
        Self::commit_guarded(txn)
    }

    /// Remove a persisted broken-invariant flag. Paired with
    /// `BrokenInvariantsTracker::clear` — without on-disk removal, an
    /// operator's unflag would be undone on the next restart's
    /// `set_storage` rehydration.
    pub fn remove_broken_invariant(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(BROKEN_INVARIANTS_TABLE)?;
            tbl.remove(instance_id.as_ref())?;
        }
        Self::commit_guarded(txn)
    }

    /// Load all persisted broken-invariant flags. Malformed rows (wrong
    /// key length, wrong value length) are skipped with a warning rather
    /// than failing the entire load — a corrupted entry should not block
    /// startup, and the worst case is we lose a flag and re-detect it.
    pub fn load_all_broken_invariants(&self) -> Result<Vec<(ContractInstanceId, u8)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(BROKEN_INVARIANTS_TABLE)?;

            let mut result = Vec::new();
            for entry in tbl.iter()? {
                let (key, value) = entry?;
                let key_bytes: [u8; 32] = match key.value().try_into() {
                    Ok(b) => b,
                    Err(_) => {
                        tracing::warn!(
                            len = key.value().len(),
                            "Skipping malformed broken-invariants row (key length)"
                        );
                        continue;
                    }
                };
                let v = value.value();
                if v.len() != 1 {
                    tracing::warn!(
                        len = v.len(),
                        "Skipping malformed broken-invariants row (value length)"
                    );
                    continue;
                }
                result.push((ContractInstanceId::new(key_bytes), v[0]));
            }
            Ok(result)
        })
    }

    // ==================== Delegate Subscription Methods ====================
    // Durable half of `wasm_runtime::delegate_subscriptions` (#5493). Called
    // only from that module, which owns keeping it in step with memory.

    fn delegate_subscription_row_key(
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
    ) -> [u8; 96] {
        let mut key = [0u8; 96];
        key[..32].copy_from_slice(contract.as_ref());
        key[32..].copy_from_slice(&Self::delegate_key64(delegate));
        key
    }

    /// Inclusive bounds covering every row for `contract`.
    fn delegate_subscription_contract_range(contract: &ContractInstanceId) -> ([u8; 96], [u8; 96]) {
        let mut lo = [0u8; 96];
        lo[..32].copy_from_slice(contract.as_ref());
        let mut hi = [0xffu8; 96];
        hi[..32].copy_from_slice(contract.as_ref());
        (lo, hi)
    }

    /// Decode a row KEY. `None` only for a wrong length; the value (format
    /// byte) is judged separately so an unknown version can be skipped without
    /// being deleted.
    fn decode_delegate_subscription_key(key: &[u8]) -> Option<(ContractInstanceId, DelegateKey)> {
        if key.len() != 96 {
            return None;
        }
        let contract: [u8; 32] = key[..32].try_into().ok()?;
        let delegate: [u8; 32] = key[32..64].try_into().ok()?;
        let code_hash: [u8; 32] = key[64..].try_into().ok()?;
        Some((
            ContractInstanceId::new(contract),
            DelegateKey::new(delegate, CodeHash::new(code_hash)),
        ))
    }

    /// Persist `(contract, delegate)`, and drop `evicted`'s row for the same
    /// delegate in the SAME transaction when the registry evicted one to admit
    /// it, so the cap can never be exceeded on disk by a crash between two
    /// writes.
    ///
    /// At `max_rows` the table stays fair: the delegate holding the most rows
    /// gives one up to the newcomer if it holds more than one row more than the
    /// newcomer's delegate does; otherwise the new row is refused. The scan
    /// that decides this runs only at the ceiling, over at most `max_rows`
    /// rows. The eviction, if any, is applied in every case.
    ///
    /// The per-delegate cap is also enforced ON DISK (`per_delegate_cap`).
    /// Rows outlive their in-memory entry when a contract is removed for
    /// housekeeping (the row is kept so the next boot re-subscribes), and the
    /// in-memory cap cannot see those rows, so without this a delegate's rows
    /// could grow past its cap one eviction at a time. When a new row would
    /// take the delegate to the cap, one of its rows whose subscription is no
    /// longer live in memory (`is_live` false) is dropped first. The scan runs
    /// only when the whole table already holds at least `per_delegate_cap`
    /// rows, so a node with few subscriptions never pays it.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_delegate_subscription(
        &self,
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
        evicted: Option<&ContractInstanceId>,
        max_rows: u64,
        per_delegate_cap: usize,
        is_live: &dyn Fn(&ContractInstanceId) -> bool,
    ) -> Result<DurableRecord, redb::Error> {
        self.record_delegate_subscription_with_origin(
            contract,
            delegate,
            evicted,
            None,
            max_rows,
            per_delegate_cap,
            is_live,
        )
    }

    /// [`Self::record_delegate_subscription`], also persisting `origin` (the
    /// app whose run created the subscription) in the SAME transaction as the
    /// new row, so a crash cannot leave a subscription without its owner. Any
    /// origin rows already on disk for a row this call inserts are stale (left
    /// by a downgrade) and are cleared in that transaction first. A row that
    /// was already present is left as it is, origin rows included.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_delegate_subscription_with_origin(
        &self,
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
        evicted: Option<&ContractInstanceId>,
        origin: Option<&ContractInstanceId>,
        max_rows: u64,
        per_delegate_cap: usize,
        is_live: &dyn Fn(&ContractInstanceId) -> bool,
    ) -> Result<DurableRecord, redb::Error> {
        let row = Self::delegate_subscription_row_key(contract, delegate);
        let txn = self.begin_write()?;
        let outcome;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            let mut freed_own_row = false;
            if let Some(evicted) = evicted {
                let evicted_row = Self::delegate_subscription_row_key(evicted, delegate);
                freed_own_row = tbl.remove(evicted_row.as_slice())?.is_some();
                Self::clear_subscription_origins(&txn, &evicted_row)?;
            }
            let present = tbl.get(row.as_slice())?.is_some();
            if !present {
                Self::clear_subscription_origins(&txn, &row)?;
            }
            // The scan is skipped when this call already freed one of the
            // delegate's own rows (a cap eviction): its count is then unchanged
            // by the insert. That keeps the scan out of the path a delegate at
            // its cap drives on every subscribe. It cannot let the count grow;
            // a count ALREADY over the cap (not produced by this code, e.g. an
            // older version's rows) is trimmed by restore at the next boot.
            if !present && !freed_own_row && tbl.len()? >= per_delegate_cap as u64 {
                let mine = Self::delegate_key64(delegate);
                let mut own_rows: Vec<Vec<u8>> = Vec::new();
                for entry in tbl.iter()? {
                    let (k, v) = entry?;
                    let key = k.value();
                    // Only this version's rows: another version's are never
                    // dropped by this binary (forward compatibility).
                    if key.len() == 96
                        && key[32..] == mine
                        && v.value() == [DELEGATE_SUBSCRIPTION_ROW_V1]
                    {
                        own_rows.push(key.to_vec());
                    }
                }
                if own_rows.len() >= per_delegate_cap {
                    let stale = own_rows.iter().find(|key| {
                        let mut id = [0u8; 32];
                        id.copy_from_slice(&key[..32]);
                        !is_live(&ContractInstanceId::new(id))
                    });
                    // With `is_live` answering from the index the in-memory cap
                    // counts, at least one row must be stale here (memory holds
                    // at most the cap, and the new pair is not on disk yet).
                    // The fallback only keeps the on-disk cap exact if that
                    // ever stops holding.
                    if let Some(victim) = stale.or(own_rows.first()) {
                        tbl.remove(victim.as_slice())?;
                        Self::clear_subscription_origins(&txn, victim)?;
                    }
                }
            }
            if present {
                // Includes a row another version wrote for this pair: it is
                // left as is (never overwritten), so after a rollback this
                // binary does not restore that one pair. Accepted: a rollback
                // is transient and the alternative destroys newer data.
                outcome = DurableRecord::Recorded;
            } else if tbl.len()? < max_rows {
                tbl.insert(row.as_slice(), [DELEGATE_SUBSCRIPTION_ROW_V1].as_slice())?;
                Self::insert_subscription_origin(&txn, &row, origin)?;
                outcome = DurableRecord::Recorded;
            } else {
                // Fair share at the ceiling. Count rows per delegate and find
                // the heaviest holder, remembering one of its rows to give up.
                // Only this version's rows count and can be displaced: another
                // version's are never dropped by this binary.
                let mine = Self::delegate_key64(delegate);
                let mut counts: std::collections::HashMap<[u8; 64], usize> =
                    std::collections::HashMap::new();
                for entry in tbl.iter()? {
                    let (k, v) = entry?;
                    let key = k.value();
                    if key.len() != 96 || v.value() != [DELEGATE_SUBSCRIPTION_ROW_V1] {
                        continue;
                    }
                    let mut holder = [0u8; 64];
                    holder.copy_from_slice(&key[32..]);
                    *counts.entry(holder).or_insert(0) += 1;
                }
                let my_count = counts.get(&mine).copied().unwrap_or(0);
                let heaviest = counts
                    .iter()
                    .max_by(|a, b| a.1.cmp(b.1).then_with(|| a.0.cmp(b.0)))
                    .map(|(holder, n)| (*holder, *n));
                // Second pass only when a displacement will happen, to find one
                // of the heaviest holder's rows without allocating per row.
                let victim = match heaviest {
                    Some((holder, n)) if holder != mine && n > my_count + 1 => {
                        let mut found = None;
                        for entry in tbl.iter()? {
                            let (k, v) = entry?;
                            let key = k.value();
                            if key.len() == 96
                                && key[32..] == holder
                                && v.value() == [DELEGATE_SUBSCRIPTION_ROW_V1]
                            {
                                found = Some(key.to_vec());
                                break;
                            }
                        }
                        found.map(|victim| (holder, victim))
                    }
                    _ => None,
                };
                match victim {
                    Some((holder, victim)) => {
                        tbl.remove(victim.as_slice())?;
                        Self::clear_subscription_origins(&txn, &victim)?;
                        tbl.insert(row.as_slice(), [DELEGATE_SUBSCRIPTION_ROW_V1].as_slice())?;
                        Self::insert_subscription_origin(&txn, &row, origin)?;
                        let mut dk = [0u8; 32];
                        dk.copy_from_slice(&holder[..32]);
                        let mut ch = [0u8; 32];
                        ch.copy_from_slice(&holder[32..]);
                        outcome = DurableRecord::RecordedDisplacing(DelegateKey::new(
                            dk,
                            CodeHash::new(ch),
                        ));
                    }
                    None => outcome = DurableRecord::Refused,
                }
            }
        }
        Self::commit_guarded(txn)?;
        Ok(outcome)
    }

    /// Drop exactly one persisted `(contract, delegate)` row. Reached only
    /// from the (currently test-only) single-pair `unsubscribe` (#5600).
    #[cfg(test)]
    pub(crate) fn remove_delegate_subscription(
        &self,
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
    ) -> Result<(), redb::Error> {
        let row = Self::delegate_subscription_row_key(contract, delegate);
        let present = self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            Ok(tbl.get(row.as_slice())?.is_some())
        })?;
        if !present {
            return Ok(());
        }
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            tbl.remove(row.as_slice())?;
            Self::clear_subscription_origins(&txn, row.as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Drop every persisted row for `contract`. Returns how many were dropped.
    ///
    /// Checks with a READ transaction first and returns without writing when
    /// there is nothing to drop. This runs on every contract removal, and a
    /// node with no delegate subscriptions must not pay a write transaction
    /// (and its fsync) per eviction for a table it never uses.
    pub(crate) fn remove_delegate_subscriptions_for_contract(
        &self,
        contract: &ContractInstanceId,
    ) -> Result<usize, redb::Error> {
        let (lo, hi) = Self::delegate_subscription_contract_range(contract);
        let rows: Vec<Vec<u8>> = self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            let mut rows = Vec::new();
            for entry in tbl.range(lo.as_slice()..=hi.as_slice())? {
                let (k, _) = entry?;
                rows.push(k.value().to_vec());
            }
            Ok(rows)
        })?;
        self.remove_delegate_subscription_rows(&rows)?;
        Ok(rows.len())
    }

    /// Drop every persisted row for `delegate`. Returns how many were dropped.
    ///
    /// A full scan, deliberately: the table is bounded by
    /// [`MAX_DURABLE_DELEGATE_SUBSCRIPTIONS`] and this runs only on
    /// `UnregisterDelegate`, so a second, delegate-major index kept in step
    /// with the first would cost more in consistency risk than it saves.
    /// Read-then-write for the same inertness reason as the per-contract form.
    pub(crate) fn remove_delegate_subscriptions_for_delegate(
        &self,
        delegate: &DelegateKey,
    ) -> Result<usize, redb::Error> {
        let suffix = Self::delegate_key64(delegate);
        let rows: Vec<Vec<u8>> = self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            let mut rows = Vec::new();
            for entry in tbl.iter()? {
                let (k, _) = entry?;
                let key = k.value();
                if key.len() == 96 && key[32..] == suffix {
                    rows.push(key.to_vec());
                }
            }
            Ok(rows)
        })?;
        self.remove_delegate_subscription_rows(&rows)?;
        Ok(rows.len())
    }

    /// Delete the given raw rows in one transaction. No-op (no write
    /// transaction) for an empty slice.
    pub(crate) fn remove_delegate_subscription_rows(
        &self,
        rows: &[Vec<u8>],
    ) -> Result<(), redb::Error> {
        if rows.is_empty() {
            return Ok(());
        }
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            for row in rows {
                tbl.remove(row.as_slice())?;
                Self::clear_subscription_origins(&txn, row)?;
            }
        }
        Self::commit_guarded(txn)
    }

    /// Remove every origin row belonging to the subscription row `row` (the
    /// 96-byte key), inside the caller's transaction.
    fn clear_subscription_origins(
        txn: &redb::WriteTransaction,
        row: &[u8],
    ) -> Result<(), redb::Error> {
        if row.len() != 96 {
            return Ok(());
        }
        let mut lo = row.to_vec();
        lo.extend_from_slice(&[0u8; 32]);
        let mut hi = row.to_vec();
        hi.extend_from_slice(&[0xffu8; 32]);
        let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
        let keys: Vec<Vec<u8>> = tbl
            .range(lo.as_slice()..=hi.as_slice())?
            .map(|e| e.map(|(k, _)| k.value().to_vec()))
            .collect::<Result<_, _>>()?;
        for k in keys {
            tbl.remove(k.as_slice())?;
        }
        Ok(())
    }

    fn insert_subscription_origin(
        txn: &redb::WriteTransaction,
        row: &[u8],
        origin: Option<&ContractInstanceId>,
    ) -> Result<(), redb::Error> {
        if let Some(app) = origin {
            let mut key = row.to_vec();
            key.extend_from_slice(app.as_ref());
            txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?
                .insert(key.as_slice(), [DELEGATE_SUBSCRIPTION_ROW_V1].as_slice())?;
        }
        Ok(())
    }

    /// Whether a persisted subscription row exists for the pair.
    pub(crate) fn delegate_subscription_row_exists(
        &self,
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
    ) -> Result<bool, redb::Error> {
        let row = Self::delegate_subscription_row_key(contract, delegate);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            Ok(tbl.get(row.as_slice())?.is_some())
        })
    }

    /// The apps persisted as origins of one subscription.
    pub(crate) fn load_origins_of_delegate_subscription(
        &self,
        contract: &ContractInstanceId,
        delegate: &DelegateKey,
    ) -> Result<Vec<ContractInstanceId>, redb::Error> {
        let row = Self::delegate_subscription_row_key(contract, delegate);
        let mut lo = row.to_vec();
        lo.extend_from_slice(&[0u8; 32]);
        let mut hi = row.to_vec();
        hi.extend_from_slice(&[0xffu8; 32]);
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.range(lo.as_slice()..=hi.as_slice())? {
                let (k, v) = entry?;
                let key = k.value();
                if key.len() == 128 && v.value() == [DELEGATE_SUBSCRIPTION_ROW_V1] {
                    let mut app = [0u8; 32];
                    app.copy_from_slice(&key[96..]);
                    out.push(ContractInstanceId::new(app));
                }
            }
            Ok(out)
        })
    }

    /// Delete origin rows whose subscription row is gone (left by a
    /// downgrade, or by a crash between two writes of an older build). Returns
    /// how many were dropped. Reads first and writes only when there is
    /// something to drop.
    pub(crate) fn remove_orphan_delegate_subscription_origins(&self) -> Result<usize, redb::Error> {
        let orphans: Vec<Vec<u8>> = self.read_guarded(|txn| {
            let rows = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (k, _) = entry?;
                let key = k.value();
                if key.len() != 128 || rows.get(&key[..96])?.is_none() {
                    out.push(key.to_vec());
                }
            }
            Ok(out)
        })?;
        if orphans.is_empty() {
            return Ok(0);
        }
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
            for key in &orphans {
                tbl.remove(key.as_slice())?;
            }
        }
        Self::commit_guarded(txn)?;
        Ok(orphans.len())
    }

    /// Every persisted `(contract, delegate, app)` origin. Malformed or
    /// unknown-version rows are skipped.
    pub(crate) fn load_delegate_subscription_origins(
        &self,
    ) -> Result<Vec<(ContractInstanceId, DelegateKey, ContractInstanceId)>, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
            let mut out = Vec::new();
            for entry in tbl.iter()? {
                let (k, v) = entry?;
                let key = k.value();
                if key.len() != 128 || v.value() != [DELEGATE_SUBSCRIPTION_ROW_V1] {
                    continue;
                }
                if let Some((contract, delegate)) =
                    Self::decode_delegate_subscription_key(&key[..96])
                {
                    let mut app = [0u8; 32];
                    app.copy_from_slice(&key[96..]);
                    out.push((contract, delegate, ContractInstanceId::new(app)));
                }
            }
            Ok(out)
        })
    }

    /// Read the persisted subscriptions, at most `max_rows` valid ones.
    ///
    /// Never fails on a bad ROW: wrong-length rows are reported in
    /// [`DurableDelegateSubscriptions::malformed`] for the caller to delete;
    /// unknown-version rows and rows past `max_rows` are counted and left in
    /// place (forward compatibility). Fails only when the table
    /// itself cannot be read, and a caller must treat that as "unknown", not as
    /// "empty" (deleting on a transient read error would drop every delegate's
    /// subscriptions).
    pub(crate) fn load_delegate_subscriptions(
        &self,
        max_rows: usize,
    ) -> Result<DurableDelegateSubscriptions, redb::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            let mut out = DurableDelegateSubscriptions::default();
            for entry in tbl.iter()? {
                let (k, v) = entry?;
                match Self::decode_delegate_subscription_key(k.value()) {
                    None => out.malformed.push(k.value().to_vec()),
                    Some(_) if v.value() != [DELEGATE_SUBSCRIPTION_ROW_V1] => {
                        out.unknown_version += 1
                    }
                    Some(pair) if out.valid.len() < max_rows => out.valid.push(pair),
                    Some(_) => out.excess += 1,
                }
            }
            Ok(out)
        })
    }

    /// Insert a raw row, bypassing every check. Test-only: lets tests plant
    /// corrupt or over-cap tables that the real writers can never produce.
    #[cfg(test)]
    pub(crate) fn insert_raw_delegate_subscription_row(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            tbl.insert(key, value)?;
        }
        Self::commit_guarded(txn)
    }

    /// Insert a raw origin row (`key` is the 128-byte key), bypassing every
    /// check. Test-only: plants stale or orphan origin rows.
    #[cfg(test)]
    pub(crate) fn insert_raw_delegate_subscription_origin_row(
        &self,
        key: &[u8],
    ) -> Result<(), redb::Error> {
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(DELEGATE_SUBSCRIPTION_ORIGINS_TABLE)?;
            tbl.insert(key, [DELEGATE_SUBSCRIPTION_ROW_V1].as_slice())?;
        }
        Self::commit_guarded(txn)
    }

    /// Number of persisted delegate-subscription rows. Test-only.
    #[cfg(test)]
    pub(crate) fn delegate_subscription_row_count(&self) -> u64 {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(DELEGATE_SUBSCRIPTIONS_TABLE)?;
            Ok(tbl.len()?)
        })
        .expect("count delegate subscription rows")
    }
}

#[cfg(test)]
thread_local! {
    /// Write transactions the current thread has committed. Each one is an
    /// fsync.
    static COMMITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl ReDb {
    /// Write `state` and the contract's hosting metadata in `txn`, which must be
    /// committed with [`ReDb::commit_state_write`].
    fn write_state(
        txn: &WriteTransaction,
        key: &ContractKey,
        state: &WrappedState,
    ) -> Result<(), redb::Error> {
        let state_size = state.size() as u64;
        {
            let mut tbl = txn.open_table(STATE_TABLE)?;
            tbl.insert(key.as_bytes(), state.as_ref())?;
        }

        // Also update hosting metadata to track this contract
        // This ensures the contract is reloaded into hosting cache on restart
        {
            let mut tbl = txn.open_table(HOSTING_METADATA_TABLE)?;
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let code_hash: [u8; 32] = **key.code_hash();
            // When updating an already-stored contract (such as UPDATE merges),
            // preserve existing `last_access_ms`, `access_type`, and
            // `local_client_access` so background UPDATE churn does not reset
            // persisted idle age or overwrite an `AccessType::Get` marker
            // across restarts. Real GET/PUT/SUBSCRIBE accesses refresh metadata
            // via `store_hosting_metadata`.
            let existing = tbl
                .get(key.as_bytes())
                .ok()
                .flatten()
                .and_then(|v| HostingMetadata::from_bytes(v.value()));
            let (last_access_ms, access_type, existing_local) = match existing {
                Some(m) => (m.last_access_ms, m.access_type, m.local_client_access),
                None => (now_ms, 1, false),
            };
            let metadata = HostingMetadata::new(
                last_access_ms,
                access_type,
                state_size,
                code_hash,
                existing_local,
            );
            tbl.insert(key.as_bytes(), metadata.to_bytes().as_slice())?;
        }
        Ok(())
    }

    fn write_params(
        txn: &WriteTransaction,
        key: &ContractKey,
        params: &Parameters<'_>,
    ) -> Result<(), redb::Error> {
        let mut tbl = txn.open_table(CONTRACT_PARAMS_TABLE)?;
        tbl.insert(key.as_bytes(), params.as_ref())?;
        Ok(())
    }
}

impl StateStorage for ReDb {
    type Error = redb::Error;

    async fn store(&self, key: ContractKey, state: WrappedState) -> Result<(), Self::Error> {
        let order = self.lock_state_writes();
        let txn = self.begin_write()?;
        Self::write_state(&txn, &key, &state)?;
        self.commit_state_write(txn, order, &key, Some(state.size() as u64))
    }

    /// One transaction, so one fsync, and never a state without its parameters.
    async fn store_with_params(
        &self,
        key: ContractKey,
        state: WrappedState,
        params: Parameters<'static>,
    ) -> Result<(), Self::Error> {
        let order = self.lock_state_writes();
        let txn = self.begin_write()?;
        Self::write_state(&txn, &key, &state)?;
        Self::write_params(&txn, &key, &params)?;
        self.commit_state_write(txn, order, &key, Some(state.size() as u64))
    }

    async fn get(&self, key: &ContractKey) -> Result<Option<WrappedState>, Self::Error> {
        self.read_guarded(|txn| {
            let tbl = txn.open_table(STATE_TABLE)?;
            Ok(tbl
                .get(key.as_bytes())?
                .map(|v| WrappedState::new(v.value().to_vec())))
        })
    }

    async fn store_params(
        &self,
        key: ContractKey,
        params: Parameters<'static>,
    ) -> Result<(), Self::Error> {
        let txn = self.begin_write()?;
        Self::write_params(&txn, &key, &params)?;
        Self::commit_guarded(txn)
    }

    async fn get_params<'a>(
        &'a self,
        key: &'a ContractKey,
    ) -> Result<Option<Parameters<'static>>, Self::Error> {
        self.contract_params(key.id())
    }

    async fn remove(&self, key: &ContractKey) -> Result<(), Self::Error> {
        // Delete from all three per-key tables in a single write transaction
        // so the removal is atomic. `redb`'s `Table::remove` does not error
        // when the key is absent, so this is naturally idempotent.
        let order = self.lock_state_writes();
        let txn = self.begin_write()?;
        {
            let mut tbl = txn.open_table(STATE_TABLE)?;
            tbl.remove(key.as_bytes())?;
        }
        {
            let mut tbl = txn.open_table(CONTRACT_PARAMS_TABLE)?;
            tbl.remove(key.as_bytes())?;
        }
        {
            let mut tbl = txn.open_table(HOSTING_METADATA_TABLE)?;
            tbl.remove(key.as_bytes())?;
        }
        self.commit_state_write(txn, order, key, None)
    }
}

// Test-only fault-injection helpers, re-exported so sibling modules' tests
// (e.g. the secrets-store origin-record failure path, #4117) can build a
// `ReDb` whose backend I/O can be flipped to fail on demand. Defined inside
// `mod tests` below; surfaced at module level here for cross-module test use.
#[cfg(test)]
pub(crate) use tests::{FailingBackend, open_redb_with_backend};

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    /// Storing a contract writes its state, hosting metadata and parameters in
    /// ONE transaction: one fsync, and no state left without its parameters.
    #[tokio::test]
    async fn storing_a_contract_commits_once() {
        use crate::wasm_runtime::StateStore;
        let dir = TempDir::new().unwrap();
        let db = ReDb::new(dir.path()).await.unwrap();
        let params = Parameters::from(vec![5u8, 6]);
        let key = ContractKey::from_params_and_code(&params, ContractCode::from(vec![1u8, 2]));
        let state = WrappedState::new(vec![9u8; 32]);
        let mut store = StateStore::new(db.clone(), 10_000).unwrap();

        let before = COMMITS.with(std::cell::Cell::get);
        store
            .store(key, state.clone(), params.clone())
            .await
            .unwrap();
        assert_eq!(COMMITS.with(std::cell::Cell::get) - before, 1);

        assert_eq!(db.get(&key).await.unwrap(), Some(state));
        assert_eq!(db.get_params(&key).await.unwrap(), Some(params));
        let hosted = db
            .get_hosting_metadata(&key)
            .unwrap()
            .expect("metadata row");
        assert_eq!(hosted.size_bytes, 32);
    }

    // Note: Direct unit testing of is_version_mismatch is difficult because
    // DatabaseError::UpgradeRequired is created internally by redb and cannot
    // be easily constructed in tests. The real validation happens via:
    // 1. The backup tests below (verify backup logic works)
    // 2. Integration tests with actual v2 databases (verify migration works)
    // 3. Manual testing with actual version mismatches

    /// Write `count` entries of `size` bytes, then delete all but every
    /// `keep_every`-th (always retaining the last, so the tail stays pinned).
    ///
    /// The scattering matters. redb truncates *trailing* free space on commit,
    /// so deleting a contiguous tail would simply shrink the file and prove
    /// nothing. Real peers accumulate *interior* dead space, which no ordinary
    /// commit can return to the OS — that is the state compaction exists to
    /// fix, and the state this fixture reproduces.
    ///
    /// Returns the number of rows left alive.
    fn bloat_database(db_path: &Path, count: usize, size: usize, keep_every: usize) -> usize {
        let keep = |i: usize| i % keep_every == 0 || i == count - 1;
        let db = Database::create(db_path).unwrap();
        {
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(STATE_TABLE).unwrap();
                let value = vec![0xABu8; size];
                for i in 0..count {
                    table
                        .insert(&i.to_be_bytes()[..], value.as_slice())
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }
        {
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(STATE_TABLE).unwrap();
                for i in 0..count {
                    if !keep(i) {
                        table.remove(&i.to_be_bytes()[..]).unwrap();
                    }
                }
            }
            txn.commit().unwrap();
        }
        drop(db);
        (0..count).filter(|i| keep(*i)).count()
    }

    /// Exact surviving contents: every key plus a digest of its value, so a
    /// compaction that corrupted, truncated or swapped values is caught. A bare
    /// row count would pass through all of those.
    fn state_contents(db_path: &Path) -> Vec<(Vec<u8>, usize, u64)> {
        let db = Database::open(db_path).unwrap();
        let txn = db.begin_read().unwrap();
        let table = txn.open_table(STATE_TABLE).unwrap();
        let mut out = Vec::new();
        for entry in table.iter().unwrap() {
            let (k, v) = entry.unwrap();
            let bytes = v.value();
            // Cheap order-sensitive digest; full equality would hold 190 MiB.
            let digest = bytes
                .iter()
                .enumerate()
                .fold(1469598103934665603u64, |h, (i, b)| {
                    (h ^ ((*b as u64).wrapping_add(i as u64))).wrapping_mul(1099511628211)
                });
            out.push((k.value().to_vec(), bytes.len(), digest));
        }
        drop(txn);
        drop(db);
        out
    }

    /// Regression test for the unbounded on-disk growth: redb never returns
    /// freed pages to the OS, so a long-running peer's file keeps its all-time
    /// high-water mark. Production peers were sitting at 84% dead space.
    ///
    /// Fails without `reclaim_free_pages` (the file stays at its bloated size).
    #[tokio::test]
    async fn startup_compaction_reclaims_dead_pages_and_preserves_rows() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");

        // ~192 MiB written (redb doubles, so the file lands near 386 MiB), every
        // 16th row kept: clears both gates with the dead space interior.
        let live_rows = bloat_database(&db_path, 192, 1024 * 1024, 16);
        let expected = state_contents(&db_path);
        assert_eq!(expected.len(), live_rows);

        let before = std::fs::metadata(&db_path).unwrap().len();

        // Opening the store is what triggers the reclaim pass.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "the fixture should have been compacted"
        );

        let after = std::fs::metadata(&db_path).unwrap().len();
        // The live rows are ~13 MiB, so a correct compaction lands far below
        // this. A loose `before / 2` would let a compaction that reclaimed only
        // part of the dead space pass silently.
        assert!(
            after < 64 * 1024 * 1024,
            "compaction should reclaim nearly all dead pages: {before} -> {after}"
        );
        assert_eq!(
            state_contents(&db_path),
            expected,
            "compaction must preserve every key and value byte-for-byte"
        );

        // Restart idempotence: the gate must DECLINE on the compacted file, or
        // the node would rewrite its whole database on every start forever.
        // Asserting the decision, not the size: re-compacting an already
        // compacted file also leaves it the same size, so a size assertion
        // would pass even if it recompacted every time.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_ne!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "a second open must NOT recompact; got {:?}",
            last_reclaim()
        );
        assert_eq!(state_contents(&db_path), expected);
    }

    /// Regression test for repeat compaction on every restart.
    ///
    /// redb's compaction leaves a variable amount of unreclaimable free space.
    /// A production laptop peer settled at 28.4% free — above the 25% fraction
    /// gate — and so re-ran a full, futile compaction pass on every restart
    /// (observed live: `compacted=false`, file byte-identical). A gateway
    /// settled at 1.9% and was unaffected.
    ///
    /// That data-dependence is exactly why this does NOT rely on a fixture
    /// reproducing the 28% residual: a synthetic fixture settles near 7%, where
    /// the ordinary gate already declines, so it would pass with or without the
    /// marker and prove nothing. Instead it plants a marker at the current size
    /// and asserts the decision, which pins the marker path deterministically
    /// whatever redb's allocator happens to leave behind.
    #[tokio::test]
    async fn startup_compaction_skips_when_already_settled_at_this_size() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        // A fixture that WOULD otherwise be compacted (verified by the sibling
        // test), so a skip here can only be the marker's doing.
        let live_rows = bloat_database(&db_path, 192, 1024 * 1024, 16);
        let expected = state_contents(&db_path);
        let file_bytes = std::fs::metadata(&db_path).unwrap().len();

        // Plant the marker: "compaction already bottomed out at this size".
        {
            let db = Database::create(&db_path).unwrap();
            let held = ReDb::read_held_state_bytes(&db).unwrap().as_bytes();
            assert!(ReDb::write_compaction_marker(
                &db, &db_path, file_bytes, held
            ));
            drop(db);
        }

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);

        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::AlreadySettled),
            "a database already settled at this size must not be recompacted; got {:?}",
            last_reclaim()
        );
        assert_eq!(state_contents(&db_path), expected);
        assert_eq!(expected.len(), live_rows);
    }

    /// A completed compaction must record where it settled, otherwise the next
    /// start has nothing to consult and the repeat-compaction loop returns.
    #[tokio::test]
    async fn compaction_records_where_it_settled() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        bloat_database(&db_path, 192, 1024 * 1024, 16);

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Compacted));

        let after = std::fs::metadata(&db_path).unwrap().len();
        let marker = {
            let db = Database::create(&db_path).unwrap();
            let m = ReDb::read_compaction_marker(&db).unwrap();
            drop(db);
            m
        };
        let marker = marker.expect("compaction must record a marker");
        // Written from the post-compaction size, before the marker's own commit
        // grows the file slightly, so allow a small delta.
        assert!(
            marker.settled_bytes.abs_diff(after) < 8 * 1024 * 1024,
            "marker {} should record the settled size {after}",
            marker.settled_bytes
        );
        assert_eq!(
            marker.settled_held_bytes, None,
            "bloat_database has STATE_TABLE rows with no HOSTING_METADATA_TABLE, so held must stay Unpopulated (None) rather than recording a bogus 0"
        );
    }

    /// A backend I/O failure during the marker write must be classified as
    /// poison. It is the exact scenario the reopen exists for, and the
    /// read-path classifier silently gets it wrong: it excludes
    /// `redb::Error::Io` so that a malformed row cannot crash-loop the node.
    /// Using it on the write path would report "benign", skip the reopen, and
    /// hand a latched handle to `initialize_database`, whose own `begin_write`
    /// then fails and stops the node booting.
    #[test]
    fn marker_write_io_failure_classifies_as_poison() {
        let io = redb::Error::Io(std::io::Error::other("injected backend failure"));
        assert!(
            redb_write_error_is_poison(&io),
            "a backend Io error on the WRITE path must count as poison"
        );
        // The read-path classifier must keep excluding it, or a single bad row
        // would exit-and-restart the node.
        assert!(
            !redb_error_is_poison(&io),
            "the read-path classifier must still treat Io as benign"
        );
        // Both agree on the unambiguous signals.
        for e in [redb::Error::PreviousIo, redb::Error::DatabaseClosed] {
            assert!(redb_write_error_is_poison(&e));
            assert!(redb_error_is_poison(&e));
        }
    }

    /// End-to-end: with the backend failing, `ReDb::new` must still return a
    /// usable store rather than propagating the poisoned handle.
    #[tokio::test]
    async fn marker_write_failure_does_not_break_store_init() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        bloat_database(&db_path, 192, 1024 * 1024, 16);

        // A normal open compacts and records the marker; the store must be
        // usable afterwards. This is the control for the classifier test above,
        // which covers the failure branch directly (a real backend fault cannot
        // be injected through `ReDb::new`, which owns its file backend).
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await;
        assert!(
            store.is_ok(),
            "store init must succeed through the marker write"
        );
        drop(store);
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Compacted));
    }

    /// Pin the exact `COMPACTION_REGROWTH_FACTOR` boundary. Without this the
    /// constant survives mutation: the sibling tests sit far either side of it.
    #[test]
    fn compaction_marker_regrowth_boundary() {
        let settled: u64 = 400 * 1024 * 1024;
        let marker = CompactionMarker {
            settled_bytes: settled,
            settled_held_bytes: Some(300 * 1024 * 1024),
        };
        let unchanged_held = Some(300 * 1024 * 1024);

        // 1.25 x 400 MiB = exactly 500 MiB.
        assert_eq!(
            marker_decision(marker, 500 * 1024 * 1024, unchanged_held),
            MarkerDecision::Skip,
            "exactly at the threshold must skip"
        );
        assert_eq!(
            marker_decision(marker, 500 * 1024 * 1024 + 1, unchanged_held),
            MarkerDecision::Regrown,
            "one byte past the threshold must re-evaluate"
        );
        // Well inside: a settled database at its own size.
        assert_eq!(
            marker_decision(marker, settled, unchanged_held),
            MarkerDecision::Skip
        );
        // Well past: genuine regrowth.
        assert_eq!(
            marker_decision(marker, settled * 2, unchanged_held),
            MarkerDecision::Regrown
        );
        // Regrowth takes precedence over both `None` (unpopulated metadata) and
        // held-state shrink (so `marker_bypassed_by_shrink` is not conflated).
        assert_eq!(
            marker_decision(marker, settled * 2, None),
            MarkerDecision::Regrown
        );
        assert_eq!(
            marker_decision(marker, settled * 2, Some(0)),
            MarkerDecision::Regrown
        );
        // Degenerate legacy marker with settled_bytes == 0.
        let zero_legacy = CompactionMarker {
            settled_bytes: 0,
            settled_held_bytes: None,
        };
        assert_eq!(
            marker_decision(zero_legacy, 0, Some(0)),
            MarkerDecision::Skip
        );
        assert_eq!(
            marker_decision(zero_legacy, 1, Some(0)),
            MarkerDecision::Regrown
        );
    }

    /// Pin `COMPACTION_HELD_SHRINK_FACTOR`, the zero-baseline non-loop guard,
    /// unpopulated-metadata conservatism, and legacy marker fallback.
    #[test]
    fn compaction_marker_held_shrink_boundary() {
        const MIB: u64 = 1024 * 1024;
        let marker = CompactionMarker {
            settled_bytes: 20_000 * MIB,
            settled_held_bytes: Some(10_000 * MIB),
        };

        // 0.6 x 10,000 MiB = exactly 6,000 MiB.
        assert_eq!(
            marker_decision(marker, 20_000 * MIB, Some(6_000 * MIB)),
            MarkerDecision::HeldShrank,
            "held state at exactly COMPACTION_HELD_SHRINK_FACTOR must lift the marker"
        );
        assert_eq!(
            marker_decision(marker, 20_000 * MIB, Some(6_000 * MIB + 1)),
            MarkerDecision::Skip,
            "one byte above COMPACTION_HELD_SHRINK_FACTOR must still skip"
        );
        // #6729 mid-paced-shrink / 9.5 GiB -> 5 GiB desktop trim lifts the marker.
        let mid_shrink_marker = CompactionMarker {
            settled_bytes: 12_000 * MIB,
            settled_held_bytes: Some(9_500 * MIB),
        };
        assert_eq!(
            marker_decision(mid_shrink_marker, 12_000 * MIB, Some(5_000 * MIB)),
            MarkerDecision::HeldShrank
        );
        // Evicting every contract (0 held) lifts a non-zero baseline.
        assert_eq!(
            marker_decision(marker, 20_000 * MIB, Some(0)),
            MarkerDecision::HeldShrank
        );
        // Unpopulated metadata (`None`) must not masquerade as 0 held.
        assert_eq!(
            marker_decision(marker, 20_000 * MIB, None),
            MarkerDecision::Skip
        );

        // Zero baseline: DB settled with 0 hosted contracts (e.g. non-state
        // tables only) must not loop on every restart.
        let zero_held_marker = CompactionMarker {
            settled_bytes: 400 * MIB,
            settled_held_bytes: Some(0),
        };
        assert_eq!(
            marker_decision(zero_held_marker, 400 * MIB, Some(0)),
            MarkerDecision::Skip,
            "0 held against a 0 baseline must not trigger a shrink loop"
        );

        // Legacy marker (no settled_held_bytes): falls back to settled_bytes.
        // 0.6 x 20,000 MiB = 12,000 MiB.
        let legacy = CompactionMarker {
            settled_bytes: 20_000 * MIB,
            settled_held_bytes: None,
        };
        assert_eq!(
            marker_decision(legacy, 20_000 * MIB, Some(12_000 * MIB)),
            MarkerDecision::HeldShrank
        );
        assert_eq!(
            marker_decision(legacy, 20_000 * MIB, Some(12_000 * MIB + 1)),
            MarkerDecision::Skip
        );
        assert_eq!(
            marker_decision(legacy, 20_000 * MIB, None),
            MarkerDecision::Skip
        );
    }

    #[test]
    fn compaction_required_free_disk_bytes_bounds() {
        const MIB: u64 = 1024 * 1024;
        // Pin exact literal bounds (64 MiB floor, in_use / 8 slope, 256 MiB ceiling)
        // plus interior neighbors so constant mutations cannot slip through.
        assert_eq!(compaction_required_free_disk_bytes(0), 64 * MIB);
        assert_eq!(compaction_required_free_disk_bytes(512 * MIB), 64 * MIB);
        assert_eq!(
            compaction_required_free_disk_bytes(512 * MIB + 8),
            64 * MIB + 1
        );
        assert_eq!(compaction_required_free_disk_bytes(1024 * MIB), 128 * MIB);
        assert_eq!(
            compaction_required_free_disk_bytes(2048 * MIB - 8),
            256 * MIB - 1
        );
        assert_eq!(compaction_required_free_disk_bytes(2048 * MIB), 256 * MIB);
        assert_eq!(
            compaction_required_free_disk_bytes(50 * 1024 * MIB),
            256 * MIB
        );
        assert_eq!(compaction_required_free_disk_bytes(u64::MAX), 256 * MIB);
    }

    #[test]
    fn compaction_mount_dir_resolves_parent_bare_name_and_symlinks() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        std::fs::File::create(&db_path).unwrap();
        let canonical_dir = std::fs::canonicalize(temp_dir.path()).unwrap();
        assert_eq!(compaction_mount_dir(&db_path), canonical_dir);

        // Bare relative filename with empty parent falls back to `.`.
        assert_eq!(
            compaction_mount_dir(Path::new("nonexistent_bare_db_name_5853")),
            Path::new(".")
        );

        #[cfg(unix)]
        {
            let link_dir = TempDir::new().unwrap();
            let link_path = link_dir.path().join("db");
            std::os::unix::fs::symlink(&db_path, &link_path).unwrap();
            assert_eq!(
                compaction_mount_dir(&link_path),
                canonical_dir,
                "symlinked db file must resolve to the target file's mount directory"
            );
        }
    }

    /// The marker must not wedge compaction shut: once the file grows well past
    /// where it settled, a fresh compaction is allowed again.
    #[tokio::test]
    async fn compaction_resumes_after_the_file_grows_past_the_marker() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        bloat_database(&db_path, 192, 1024 * 1024, 16);

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Compacted));

        // Grow well past the marker, then create fresh interior dead space.
        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(STATE_TABLE).unwrap();
                let v = vec![0x5Au8; 1024 * 1024];
                for i in 1000..1400usize {
                    t.insert(&i.to_be_bytes()[..], v.as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(STATE_TABLE).unwrap();
                for i in 1000..1400usize {
                    if i % 16 != 0 {
                        t.remove(&i.to_be_bytes()[..]).unwrap();
                    }
                }
            }
            txn.commit().unwrap();
            drop(db);
        }

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "a database that grew past its marker must be compactable again; got {:?}",
            last_reclaim()
        );
    }

    /// Seed `count` contracts of `size` bytes into BOTH `STATE_TABLE` and
    /// `HOSTING_METADATA_TABLE` (keys `start..start + count`, 32-byte key ids).
    fn seed_hosted_contracts(db_path: &Path, start: usize, count: usize, size: usize) {
        let db = Database::create(db_path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
            let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
            let value = vec![0xCDu8; size];
            for i in start..(start + count) {
                let mut key = [0u8; 32];
                key[..8].copy_from_slice(&(i as u64).to_be_bytes());
                state_tbl.insert(&key[..], value.as_slice()).unwrap();
                let meta =
                    HostingMetadata::new(1_700_000_000_000, 1, size as u64, [0x11; 32], false);
                meta_tbl
                    .insert(&key[..], meta.to_bytes().as_slice())
                    .unwrap();
            }
        }
        txn.commit().unwrap();
        drop(db);
    }

    /// Evict contracts in `indices` from BOTH `STATE_TABLE` and
    /// `HOSTING_METADATA_TABLE`, mirroring `HostingManager` eviction + state
    /// deletion.
    fn evict_hosted_contracts(db_path: &Path, indices: impl IntoIterator<Item = usize>) {
        let db = Database::create(db_path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
            let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
            for i in indices {
                let mut key = [0u8; 32];
                key[..8].copy_from_slice(&(i as u64).to_be_bytes());
                state_tbl.remove(&key[..]).unwrap();
                meta_tbl.remove(&key[..]).unwrap();
            }
        }
        txn.commit().unwrap();
        drop(db);
    }

    /// Regression test for #5853: a node that compacted at a higher hosted-state
    /// watermark and later sheds a large share of its hosted data (for example
    /// under #6729's 5 GiB desktop cap) must compact on the next restart instead
    /// of staying pinned at the old file size forever.
    #[tokio::test]
    async fn compaction_resumes_after_held_state_halves() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        const MIB: usize = 1024 * 1024;
        // 768 KiB fits in a 1 MiB redb buddy page (avoiding 2x page doubling).
        let value_size = 768 * KIB;

        // Seed 240 contracts (~245 MiB file), evict 80 -> 160 live (120 MiB held),
        // compact to establish the settled marker around ~165 MiB.
        seed_hosted_contracts(&db_path, 0, 240, value_size);
        evict_hosted_contracts(&db_path, (0..240).filter(|i| i % 3 == 0));

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "initial bloated fixture must compact to establish the settled marker"
        );
        let settled_file_bytes = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            settled_file_bytes >= 140 * MIB as u64,
            "settled file should hold ~160 MiB of pages; got {settled_file_bytes}"
        );
        // Pin that the initial compaction (`cached_held == None`) read and
        // persisted the held-state sum beside `settled_at_bytes`.
        {
            let db = Database::create(&db_path).unwrap();
            let marker = ReDb::read_compaction_marker(&db)
                .unwrap()
                .expect("initial compaction must record marker");
            assert_eq!(
                marker.settled_held_bytes,
                Some((160 * value_size) as u64),
                "initial compaction must persist exact held-state sum"
            );
            drop(db);
        }

        // Unchanged restart: marker must hold (no repeat compaction).
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::AlreadySettled),
            "unchanged settled DB must skip compaction"
        );

        // Trim hosted state sharply: 160 -> 70 contracts (52.5 MiB <= 120 * 0.6 = 72 MiB).
        // The file stays within 1.25x of the marker, which is the exact #5853 trap.
        let kept_before: Vec<usize> = (0..240).filter(|i| i % 3 != 0).collect();
        assert_eq!(kept_before.len(), 160);
        evict_hosted_contracts(&db_path, kept_before.iter().copied().take(90));
        let expected = state_contents(&db_path);
        assert_eq!(expected.len(), 70);

        let before_recompact = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            (before_recompact as f64) <= (settled_file_bytes as f64) * COMPACTION_REGROWTH_FACTOR,
            "precondition: file must stay within regrowth factor so only HeldShrank can lift the marker"
        );

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "shedding hosted state past COMPACTION_HELD_SHRINK_FACTOR must lift the marker and compact; got {:?}",
            last_reclaim()
        );

        let after_recompact = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            after_recompact < before_recompact - 64 * MIB as u64,
            "compaction must return the trimmed space to the OS: {before_recompact} -> {after_recompact}"
        );
        assert_eq!(
            state_contents(&db_path),
            expected,
            "compaction must preserve all surviving rows byte-for-byte"
        );
        {
            let db = Database::create(&db_path).unwrap();
            let marker = ReDb::read_compaction_marker(&db)
                .unwrap()
                .expect("re-compaction must record updated marker");
            assert_eq!(
                marker.settled_held_bytes,
                Some((70 * value_size) as u64),
                "re-compaction must persist updated held-state sum"
            );
            drop(db);
        }

        // Re-settled: the next restart must skip compaction again.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::AlreadySettled),
            "after compacting the trimmed DB, the next restart must settle; got {:?}",
            last_reclaim()
        );
    }

    /// Upgrade compatibility for #5853: a marker written by an older release
    /// contains only `settled_at_bytes` (no held-state key). If held state is
    /// now at most `COMPACTION_HELD_SHRINK_FACTOR` of `settled_at_bytes`,
    /// startup must lift the marker and compact once.
    #[tokio::test]
    async fn compaction_resumes_on_legacy_marker_without_held_key() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        let value_size = 768 * KIB;

        seed_hosted_contracts(&db_path, 0, 160, value_size);
        // Evict 3 of every 4 contracts -> 40 * 768 KiB = 30 MiB held in a ~165-260 MiB file.
        evict_hosted_contracts(&db_path, (0..160).filter(|i| i % 4 != 0));
        let expected = state_contents(&db_path);
        assert_eq!(expected.len(), 40);

        let file_bytes = std::fs::metadata(&db_path).unwrap().len();
        // Write ONLY the legacy key, mimicking a pre-fix binary.
        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                table.insert(COMPACTION_MARKER_KEY, file_bytes).unwrap();
            }
            txn.commit().unwrap();
            drop(db);
        }

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "legacy marker must be lifted when held state <= shrink_factor * settled_at_bytes; got {:?}",
            last_reclaim()
        );
        let after = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            after < file_bytes / 2,
            "legacy marker compaction must reclaim the dead space: {file_bytes} -> {after}"
        );
        assert_eq!(state_contents(&db_path), expected);

        // After compacting, the marker must now carry the new held-state sum.
        let marker = {
            let db = Database::create(&db_path).unwrap();
            let m = ReDb::read_compaction_marker(&db).unwrap();
            drop(db);
            m
        }
        .expect("compaction must persist the upgraded marker");
        assert_eq!(
            marker.settled_held_bytes,
            Some((40 * value_size) as u64),
            "upgraded marker must record the held hosted-state sum"
        );
    }

    /// Upgrade compatibility: an untrimmed database with a legacy marker
    /// (missing `settled_held_bytes`) whose held state is still above
    /// `COMPACTION_HELD_SHRINK_FACTOR` of `settled_at_bytes` must skip
    /// compaction without paying for a stats walk.
    #[tokio::test]
    async fn compaction_skips_legacy_marker_when_held_state_still_high() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        // 768 KiB + btree leaf header fits inside a 1 MiB redb buddy page
        // (an exact 1 MiB value spills into a 2 MiB buddy page, making held
        // bytes slightly under half the file even when 100% live).
        let value_size = 768 * KIB;

        // Seed 240 contracts, evict 80, and compact once to obtain a realistic
        // settled file (~165 MiB) holding 160 * 768 KiB = 120 MiB (~73% > 60%).
        seed_hosted_contracts(&db_path, 0, 240, value_size);
        evict_hosted_contracts(&db_path, (0..240).filter(|i| i % 3 == 0));

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Compacted));

        // Strip the new keys so the marker looks identical to a pre-#5853 build.
        let file_bytes = std::fs::metadata(&db_path).unwrap().len();
        let expected_held = (160 * value_size) as u64;
        assert!(
            (expected_held as f64) > (file_bytes as f64) * COMPACTION_HELD_SHRINK_FACTOR,
            "fixture precondition: held {expected_held} must exceed shrink factor of {file_bytes}"
        );
        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                table.insert(COMPACTION_MARKER_KEY, file_bytes).unwrap();
                table.remove(COMPACTION_MARKER_HELD_KEY).unwrap();
                table.remove(COMPACTION_MARKER_HELD_FOR_KEY).unwrap();
            }
            txn.commit().unwrap();
            drop(db);
        }

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::AlreadySettled),
            "legacy marker with held state still high must stay settled; got {:?}",
            last_reclaim()
        );
    }

    /// Rollback + re-upgrade safety: if an older build ran after this build,
    /// compacted at a larger size, and overwrote only `settled_at_bytes`
    /// (leaving an older smaller `settled_held_bytes`), `settled_held_for_bytes`
    /// mismatches `settled_at_bytes` and forces the legacy fallback so a
    /// subsequent shed still compacts.
    #[tokio::test]
    async fn compaction_recovers_after_rollback_overwrote_settled_bytes() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        const MIB: usize = 1024 * 1024;
        let value_size = 768 * KIB;

        seed_hosted_contracts(&db_path, 0, 160, value_size);
        // Leave 40 * 768 KiB = 30 MiB live in a ~165-260 MiB file.
        evict_hosted_contracts(&db_path, (0..160).filter(|i| i % 4 != 0));
        let expected = state_contents(&db_path);
        let file_bytes = std::fs::metadata(&db_path).unwrap().len();
        let current_held = (40 * value_size) as u64; // 30 MiB

        // Simulate: new build once settled at 80 MiB file / 45 MiB held, then
        // a rolled-back older build later compacted at `file_bytes` and
        // overwrote only `COMPACTION_MARKER_KEY`.
        // Without `settled_held_for_bytes`, comparing 30 MiB against stale
        // 45 MiB * 0.6 = 27 MiB would wrongly return AlreadySettled.
        assert!((current_held as f64) > ((45 * MIB) as f64) * COMPACTION_HELD_SHRINK_FACTOR);
        assert!((current_held as f64) <= (file_bytes as f64) * COMPACTION_HELD_SHRINK_FACTOR);
        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                table.insert(COMPACTION_MARKER_KEY, file_bytes).unwrap();
                table
                    .insert(COMPACTION_MARKER_HELD_KEY, (45 * MIB) as u64)
                    .unwrap();
                table
                    .insert(COMPACTION_MARKER_HELD_FOR_KEY, (80 * MIB) as u64)
                    .unwrap();
            }
            txn.commit().unwrap();
            drop(db);
        }

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "mismatched settled_held_for_bytes must ignore stale held sum and compact; got {:?}",
            last_reclaim()
        );
        assert_eq!(state_contents(&db_path), expected);
    }

    /// If held-state shrink lifts the marker (or a legacy marker had a small
    /// held sum relative to non-state tables) and `pages_in_use_bytes` shows
    /// compaction is `NotWorthwhile`, refresh the marker's held baseline
    /// without raising `settled_bytes`, so subsequent restarts do not repeat
    /// the full-file stats walk forever.
    #[tokio::test]
    async fn compaction_refreshes_marker_when_held_shrank_but_not_worthwhile() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        const MIB: usize = 1024 * 1024;
        let value_size = 768 * KIB;

        // 140 * 768 KiB (~105 MiB) in STATE_TABLE with ZERO deleted rows
        // (healthy, <25% free), so `compaction_is_worthwhile` is false.
        let db = Database::create(&db_path).unwrap();
        {
            let txn = db.begin_write().unwrap();
            {
                let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                let value = vec![0x77u8; value_size];
                for i in 0..140usize {
                    let mut key = [0u8; 32];
                    key[..8].copy_from_slice(&(i as u64).to_be_bytes());
                    state_tbl.insert(&key[..], value.as_slice()).unwrap();
                    // Only 20 contracts (~15 MiB) recorded in hosting metadata so
                    // held <= 0.6 * settled even though the file is full of live pages.
                    if i < 20 {
                        let meta = HostingMetadata::new(
                            1_700_000_000_000,
                            1,
                            value_size as u64,
                            [0x22; 32],
                            false,
                        );
                        meta_tbl
                            .insert(&key[..], meta.to_bytes().as_slice())
                            .unwrap();
                    }
                }
            }
            txn.commit().unwrap();
        }
        drop(db);

        // Trim any initial doubling slack so `compaction_is_worthwhile` is false.
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        let file_bytes = std::fs::metadata(&db_path).unwrap().len();
        assert!(file_bytes >= MIN_COMPACTION_RECLAIM_BYTES);

        // Plant a legacy marker strictly BELOW `file_bytes` (still within 1.25x)
        // to pin the invariant that NotWorthwhile refresh does NOT raise `settled_bytes`.
        let lower_settled = file_bytes - 12 * MIB as u64;
        assert!(
            (file_bytes as f64) <= (lower_settled as f64) * COMPACTION_REGROWTH_FACTOR,
            "precondition: file_bytes {file_bytes} must stay within 1.25x of {lower_settled}"
        );
        {
            let db = Database::create(&db_path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut table = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                table.insert(COMPACTION_MARKER_KEY, lower_settled).unwrap();
                table.remove(COMPACTION_MARKER_HELD_KEY).unwrap();
                table.remove(COMPACTION_MARKER_HELD_FOR_KEY).unwrap();
            }
            txn.commit().unwrap();
            drop(db);
        }

        // First open: legacy fallback lifts the marker, stats see a healthy DB
        // -> NotWorthwhile, and marker is refreshed without raising settled_bytes.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::NotWorthwhile),
            "healthy DB lifted by legacy fallback must report NotWorthwhile"
        );
        let refreshed = {
            let db = Database::create(&db_path).unwrap();
            let m = ReDb::read_compaction_marker(&db).unwrap();
            drop(db);
            m
        }
        .expect("marker must remain present after NotWorthwhile refresh");
        assert_eq!(
            refreshed.settled_bytes, lower_settled,
            "NotWorthwhile refresh must NOT raise settled_bytes from {lower_settled} to {file_bytes}"
        );
        assert_eq!(
            refreshed.settled_held_bytes,
            Some((20 * value_size) as u64),
            "NotWorthwhile refresh must record the current held sum"
        );

        // Second open: refreshed marker records settled_held_bytes, so startup
        // immediately skips without another stats walk.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::AlreadySettled),
            "refreshed marker must stop repeated stats walks on subsequent restarts; got {:?}",
            last_reclaim()
        );
    }

    /// When held-state shrink lifts the marker and trailing-slack trim alone
    /// brings dead space below the compaction gate (`TrimSufficed`), refresh
    /// the marker with `old_settled.min(trimmed_bytes)` and the new held sum so
    /// subsequent restarts hit `AlreadySettled`.
    #[tokio::test]
    async fn compaction_refreshes_marker_when_held_shrank_and_trim_sufficed() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        let value_size = 768 * KIB;

        // 200 * 768 KiB (~200 MiB of 1 MiB buddy pages) pushes redb past its
        // ~192 MiB doubling step to ~384 MiB (~184 MiB of trailing growth slack,
        // clearing both the 64 MiB floor and 25% fraction). Write the marker in
        // the SAME transaction BEFORE the bulk rows so no later commit allocates
        // a small page at the tail that would pin trailing free space. Passing
        // the still-open `db` directly to `reclaim_free_pages_with_free_disk`
        // models an unclean exit whose trailing slack is reclaimed by stage-5
        // `drop(db)` maximum-shrink trim (`TrimSufficed`).
        let row_count = 200usize;
        let current_held = (row_count * value_size) as u64;
        let prior_settled = 400 * 1024 * 1024u64;
        let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
        {
            let txn = db.begin_write().unwrap();
            {
                let mut marker_tbl = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                marker_tbl
                    .insert(COMPACTION_MARKER_KEY, prior_settled)
                    .unwrap();
                marker_tbl
                    .insert(COMPACTION_MARKER_HELD_KEY, current_held * 3)
                    .unwrap();
                marker_tbl
                    .insert(COMPACTION_MARKER_HELD_FOR_KEY, prior_settled)
                    .unwrap();

                let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                let value = vec![0x66u8; value_size];
                for i in 0..row_count {
                    let mut key = [0u8; 32];
                    key[..8].copy_from_slice(&(i as u64).to_be_bytes());
                    state_tbl.insert(&key[..], value.as_slice()).unwrap();
                    let meta = HostingMetadata::new(
                        1_700_000_000_000,
                        1,
                        value_size as u64,
                        [0x33; 32],
                        false,
                    );
                    meta_tbl
                        .insert(&key[..], meta.to_bytes().as_slice())
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }
        let pre_reclaim_bytes = std::fs::metadata(&db_path).unwrap().len();
        let pre_in_use = ReDb::pages_in_use_bytes(&db, &db_path).unwrap();
        assert!(
            (pre_reclaim_bytes as f64) <= (prior_settled as f64) * COMPACTION_REGROWTH_FACTOR,
            "precondition: file {pre_reclaim_bytes} must stay within 1.25x of {prior_settled}"
        );
        assert!(
            compaction_is_worthwhile(pre_reclaim_bytes, pre_in_use),
            "precondition: trailing slack must clear both gates before trim; file={pre_reclaim_bytes} in_use={pre_in_use}"
        );

        // First verify stage-3 pre-trim floor runs BEFORE `drop(db)` trim:
        // with free space 1 byte below MIN_COMPACTION_FREE_DISK_BYTES, the
        // file must stay inflated at `pre_reclaim_bytes` and marker untouched.
        clear_last_reclaim();
        let db =
            ReDb::reclaim_free_pages_with_free_disk(db, &db_path, PAGE_CACHE_MIN_BYTES, |_| {
                Some(MIN_COMPACTION_FREE_DISK_BYTES - 1)
            })
            .unwrap();
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::InsufficientDiskSpace));
        assert_eq!(
            std::fs::metadata(&db_path).unwrap().len(),
            pre_reclaim_bytes,
            "stage-3 pre-trim floor must skip BEFORE drop(db) trims trailing slack"
        );
        assert_eq!(
            ReDb::read_compaction_marker(&db).unwrap(),
            Some(CompactionMarker {
                settled_bytes: prior_settled,
                settled_held_bytes: Some(current_held * 3),
            })
        );

        clear_last_reclaim();
        let disk_calls = std::cell::Cell::new(0usize);
        let db =
            ReDb::reclaim_free_pages_with_free_disk(db, &db_path, PAGE_CACHE_MIN_BYTES, |_| {
                disk_calls.set(disk_calls.get() + 1);
                Some(MAX_COMPACTION_FREE_DISK_BYTES * 2)
            })
            .unwrap();
        let trimmed_bytes = std::fs::metadata(&db_path).unwrap().len();
        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::TrimSufficed),
            "trailing-only slack must resolve via TrimSufficed; inflated={pre_reclaim_bytes} trimmed={trimmed_bytes}"
        );
        // Only the stage-3 pre-trim floor check ran; stage-6 compaction check did not.
        assert_eq!(disk_calls.get(), 1);
        let marker = ReDb::read_compaction_marker(&db)
            .unwrap()
            .expect("TrimSufficed refresh must keep marker present");
        assert!(
            trimmed_bytes < prior_settled,
            "precondition: trim must shrink below prior_settled ({prior_settled} -> {trimmed_bytes})"
        );
        // `write_compaction_marker` commits after reading `trimmed_bytes`, so
        // the file may grow by a few pages after recording the marker.
        assert!(
            marker.settled_bytes < prior_settled
                && marker.settled_bytes.abs_diff(trimmed_bytes) < 8 * 1024 * 1024,
            "TrimSufficed refresh should record trimmed size (~{trimmed_bytes}), got {}",
            marker.settled_bytes
        );
        assert_eq!(marker.settled_held_bytes, Some(current_held));
        drop(db);

        // Next startup must settle immediately without another stats walk.
        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::AlreadySettled));
    }

    /// Free-disk headroom gate: on a nearly full disk (both stage-3 pre-trim
    /// floor and stage-6 pre-compaction headroom) or unreadable mount stats,
    /// compaction must be skipped without failing startup and WITHOUT modifying
    /// an existing lifted marker, so a later restart still lifts and compacts
    /// once space becomes available.
    #[tokio::test]
    async fn compaction_skips_cleanly_on_insufficient_disk_space_and_preserves_marker() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");
        const KIB: usize = 1024;
        const MIB: usize = 1024 * 1024;
        let value_size = 768 * KIB;
        let expected_mount_dir = std::fs::canonicalize(temp_dir.path()).unwrap();

        // Bloated DB (~165-260 MiB file, 40 * 768 KiB = 30 MiB live) that clears both gates.
        seed_hosted_contracts(&db_path, 0, 160, value_size);
        evict_hosted_contracts(&db_path, (0..160).filter(|i| i % 4 != 0));
        let expected = state_contents(&db_path);
        let before = std::fs::metadata(&db_path).unwrap().len();
        let in_use = {
            let db = Database::create(&db_path).unwrap();
            let n = ReDb::pages_in_use_bytes(&db, &db_path).unwrap();
            drop(db);
            n
        };
        let required = compaction_required_free_disk_bytes(in_use);

        // Plant an EXISTING settled marker that `HeldShrank` lifts (30 MiB <= 200 MiB * 0.6).
        // Low-disk skips must leave this exact marker untouched so space recovery later compacts.
        let prior_marker = CompactionMarker {
            settled_bytes: before,
            settled_held_bytes: Some((200 * MIB) as u64),
        };
        {
            let db = Database::create(&db_path).unwrap();
            assert!(ReDb::write_compaction_marker(
                &db,
                &db_path,
                prior_marker.settled_bytes,
                prior_marker.settled_held_bytes,
            ));
            drop(db);
        }

        // 1. Stage-3 pre-trim floor: 1 byte below MIN_COMPACTION_FREE_DISK_BYTES ->
        //    InsufficientDiskSpace before stats walk or drop/reopen, marker untouched.
        clear_last_reclaim();
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let seen_dir = std::cell::RefCell::new(None);
            let db = ReDb::reclaim_free_pages_with_free_disk(
                db,
                &db_path,
                PAGE_CACHE_MIN_BYTES,
                |dir| {
                    *seen_dir.borrow_mut() = Some(dir.to_path_buf());
                    Some(MIN_COMPACTION_FREE_DISK_BYTES - 1)
                },
            )
            .expect("low disk space must not fail startup");
            assert_eq!(
                seen_dir.into_inner().as_deref(),
                Some(expected_mount_dir.as_path())
            );
            let store = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES)
                .expect("returned handle must remain usable for writes");
            drop(store);
        }
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::InsufficientDiskSpace));
        assert_eq!(std::fs::metadata(&db_path).unwrap().len(), before);
        {
            let db = Database::create(&db_path).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(prior_marker),
                "stage-3 low-disk skip must leave the existing lifted marker untouched"
            );
            drop(db);
        }
        assert_eq!(state_contents(&db_path), expected);

        // 2. Stage-3 unreadable disk stats (`None`) -> Undetermined, marker untouched.
        clear_last_reclaim();
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let db = ReDb::reclaim_free_pages_with_free_disk(
                db,
                &db_path,
                PAGE_CACHE_MIN_BYTES,
                |dir| {
                    assert_eq!(dir, expected_mount_dir.as_path());
                    None
                },
            )
            .expect("unreadable mount stats must not fail startup");
            let store = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES)
                .expect("returned handle must remain usable");
            drop(store);
        }
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Undetermined));
        {
            let db = Database::create(&db_path).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(prior_marker),
                "unreadable mount stats must leave the existing lifted marker untouched"
            );
            drop(db);
        }

        // 3. Stage-6 post-trim headroom: pass stage-3 floor on call 1, fail stage-6
        //    right before `db.compact()` on call 2 -> InsufficientDiskSpace, marker untouched.
        clear_last_reclaim();
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let call = std::cell::Cell::new(0usize);
            let db = ReDb::reclaim_free_pages_with_free_disk(
                db,
                &db_path,
                PAGE_CACHE_MIN_BYTES,
                |dir| {
                    assert_eq!(dir, expected_mount_dir.as_path());
                    let n = call.get();
                    call.set(n + 1);
                    if n == 0 {
                        Some(MIN_COMPACTION_FREE_DISK_BYTES)
                    } else {
                        Some(required - 1)
                    }
                },
            )
            .expect("stage-6 low disk space must not fail startup");
            assert_eq!(
                call.get(),
                2,
                "must exercise both stage-3 and stage-6 checks"
            );
            let store = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES)
                .expect("returned handle must remain usable");
            drop(store);
        }
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::InsufficientDiskSpace));
        {
            let db = Database::create(&db_path).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(prior_marker),
                "stage-6 low-disk skip must leave the existing lifted marker untouched"
            );
            drop(db);
        }
        assert_eq!(state_contents(&db_path), expected);

        // 4. Exactly at required free space -> untouched marker lifts and compacts.
        clear_last_reclaim();
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let db = ReDb::reclaim_free_pages_with_free_disk(
                db,
                &db_path,
                PAGE_CACHE_MIN_BYTES,
                |dir| {
                    assert_eq!(dir, expected_mount_dir.as_path());
                    Some(required)
                },
            )
            .unwrap();
            let store = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES).unwrap();
            drop(store);
        }
        assert_eq!(last_reclaim(), Some(ReclaimOutcome::Compacted));
        let after = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            after < 64 * MIB as u64,
            "once disk space is available, compaction must reclaim dead pages: {before} -> {after}"
        );
        assert_eq!(state_contents(&db_path), expected);
    }

    /// Fast unit coverage for `read_held_state_bytes`, `write_compaction_marker`
    /// clearing (`None`), partial marker keys, and `raise_compaction_marker_held_bytes`.
    #[test]
    fn held_state_read_marker_clearing_and_migration_raise_invariants() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");

        // 1. Fresh empty DB (no tables yet) -> Bytes(0).
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Bytes(0)
            );
            drop(db);
        }

        // 2. Non-empty STATE_TABLE with missing or empty HOSTING_METADATA_TABLE -> Unpopulated.
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
                state_tbl.insert(&[1u8; 32][..], &[0xAAu8; 16][..]).unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Unpopulated,
                "missing metadata table with live state rows must read as Unpopulated"
            );
            // Open an empty HOSTING_METADATA_TABLE too.
            let txn = db.begin_write().unwrap();
            {
                let _meta = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Unpopulated,
                "empty metadata table with live state rows must read as Unpopulated"
            );
            // Malformed-only / non-32-byte metadata rows with live state -> Unpopulated.
            let txn = db.begin_write().unwrap();
            {
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                meta_tbl.insert(&[9u8; 32][..], &[0u8; 10][..]).unwrap();
                meta_tbl.insert(&[9u8; 16][..], &[0u8; 50][..]).unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Unpopulated,
                "malformed-only metadata rows with live state must read as Unpopulated"
            );
            // Clean up malformed rows and evict the sole STATE_TABLE row: both
            // tables exist and are empty -> Bytes(0) (all contracts evicted).
            let txn = db.begin_write().unwrap();
            {
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                meta_tbl.remove(&[9u8; 32][..]).unwrap();
                meta_tbl.remove(&[9u8; 16][..]).unwrap();
                let mut state_tbl = txn.open_table(STATE_TABLE).unwrap();
                state_tbl.remove(&[1u8; 32][..]).unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Bytes(0),
                "empty metadata table with empty STATE_TABLE (all evicted) must read as Bytes(0)"
            );
            drop(db);
        }

        // 3. Valid 50-byte row + legacy 49-byte row + malformed <49-byte row +
        //    non-32-byte key row + u64::MAX saturation.
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                let m50 = HostingMetadata::new(100, 1, 1_000, [0x11; 32], true);
                meta_tbl
                    .insert(&[1u8; 32][..], m50.to_bytes().as_slice())
                    .unwrap();
                // 49-byte legacy entry (without local_client_access byte).
                let m49 = HostingMetadata::new(100, 0, 2_500, [0x22; 32], false);
                meta_tbl
                    .insert(&[2u8; 32][..], &m49.to_bytes()[..49])
                    .unwrap();
                // Malformed <49-byte value: skipped.
                meta_tbl.insert(&[3u8; 32][..], &[0u8; 12][..]).unwrap();
                // Non-32-byte key: ignored to match HostingManager::load_from_storage.
                let m_bad_key = HostingMetadata::new(100, 1, 999_999, [0x33; 32], false);
                meta_tbl
                    .insert(&[4u8; 16][..], m_bad_key.to_bytes().as_slice())
                    .unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Bytes(3_500)
            );
            // Overflow saturation.
            let txn = db.begin_write().unwrap();
            {
                let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                let huge = HostingMetadata::new(100, 1, u64::MAX, [0x44; 32], false);
                meta_tbl
                    .insert(&[5u8; 32][..], huge.to_bytes().as_slice())
                    .unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_held_state_bytes(&db).unwrap(),
                HeldStateRead::Bytes(u64::MAX)
            );
            drop(db);
        }

        // 4. `write_compaction_marker(..., None)` clears stale held keys even
        //    when `settled_bytes` stays identical, and partial keys yield `None`.
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            assert!(ReDb::write_compaction_marker(&db, &db_path, 500, Some(300)));
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 500,
                    settled_held_bytes: Some(300),
                })
            );
            assert!(ReDb::write_compaction_marker(&db, &db_path, 500, None));
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 500,
                    settled_held_bytes: None,
                }),
                "writing None must clear prior held keys even at the same settled_bytes"
            );

            // Partial key: `settled_held_for_bytes` present without `settled_held_bytes`.
            let txn = db.begin_write().unwrap();
            {
                let mut t = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                t.insert(COMPACTION_MARKER_KEY, 500).unwrap();
                t.insert(COMPACTION_MARKER_HELD_FOR_KEY, 500).unwrap();
                t.remove(COMPACTION_MARKER_HELD_KEY).unwrap();
            }
            txn.commit().unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 500,
                    settled_held_bytes: None,
                })
            );
            drop(db);
        }

        // 5. `raise_compaction_marker_held_bytes` (eviction-lag resurrection recovery).
        {
            let db = open_database_with_cache(&db_path, PAGE_CACHE_MIN_BYTES).unwrap();
            // Clear marker completely: raise with no marker must remain None.
            {
                let txn = db.begin_write().unwrap();
                {
                    let mut t = txn.open_table(COMPACTION_MARKER_TABLE).unwrap();
                    t.remove(COMPACTION_MARKER_KEY).unwrap();
                    t.remove(COMPACTION_MARKER_HELD_KEY).unwrap();
                    t.remove(COMPACTION_MARKER_HELD_FOR_KEY).unwrap();
                }
                txn.commit().unwrap();
            }
            let store = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES).unwrap();
            store.raise_compaction_marker_held_bytes(16_000).unwrap();
            assert_eq!(ReDb::read_compaction_marker(&store.db).unwrap(), None);

            // Legacy marker (None held): raise must be a no-op.
            assert!(ReDb::write_compaction_marker(
                &store.db, &db_path, 20_000, None
            ));
            store.raise_compaction_marker_held_bytes(16_000).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&store.db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 20_000,
                    settled_held_bytes: None,
                })
            );
            // Plant a poisoned-low held baseline (5_000) and raise to 16_000.
            assert!(ReDb::write_compaction_marker(
                &store.db,
                &db_path,
                20_000,
                Some(5_000)
            ));
            store.raise_compaction_marker_held_bytes(16_000).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&store.db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 20_000,
                    settled_held_bytes: Some(16_000),
                })
            );
            // Lower value must never lower an already-higher baseline.
            store.raise_compaction_marker_held_bytes(8_000).unwrap();
            assert_eq!(
                ReDb::read_compaction_marker(&store.db).unwrap(),
                Some(CompactionMarker {
                    settled_bytes: 20_000,
                    settled_held_bytes: Some(16_000),
                })
            );
        }
    }

    /// Backend I/O errors during marker/held-state reads or marker writes must
    /// surface as `Err` / `false` (never silently returning `Ok(None)` or `true`)
    /// so `reclaim_free_pages` drops and reopens the latched handle instead of
    /// passing a poisoned `Database` to `initialize_database`.
    #[test]
    #[serial_test::serial(redb_poison_recovery)]
    fn compaction_helpers_surface_backend_io_errors_for_reopen() {
        let dummy_path = Path::new("in_memory_db");
        let make_seeded_db = || {
            let backend = FailingBackend::new();
            let db = Database::builder()
                .set_cache_size(0)
                .create_with_backend(backend.clone())
                .unwrap();
            {
                let txn = db.begin_write().unwrap();
                {
                    let mut meta_tbl = txn.open_table(HOSTING_METADATA_TABLE).unwrap();
                    let meta = HostingMetadata::new(1, 1, 1024, [0x55; 32], false);
                    meta_tbl
                        .insert(&[1u8; 32][..], meta.to_bytes().as_slice())
                        .unwrap();
                }
                txn.commit().unwrap();
            }
            assert!(ReDb::write_compaction_marker(
                &db,
                dummy_path,
                1000,
                Some(1024)
            ));
            (backend, db)
        };

        // Use an independent `FailingBackend` per helper so each hits a fresh
        // backend `Io` error rather than short-circuiting on `PreviousIo`.
        let (b1, db1) = make_seeded_db();
        b1.start_failing();
        assert!(
            ReDb::read_compaction_marker(&db1).is_err(),
            "backend I/O failure reading marker must return Err so caller reopens"
        );

        let (b2, db2) = make_seeded_db();
        b2.start_failing();
        assert!(
            ReDb::read_held_state_bytes(&db2).is_err(),
            "backend I/O failure reading hosting metadata must return Err so caller reopens"
        );

        let (b3, db3) = make_seeded_db();
        b3.start_failing();
        assert!(
            ReDb::pages_in_use_bytes(&db3, dummy_path).is_err(),
            "backend I/O failure reading stats must return Err so caller reopens"
        );

        let (b4, db4) = make_seeded_db();
        b4.start_failing();
        assert!(
            !ReDb::write_compaction_marker(&db4, dummy_path, 2000, Some(1024)),
            "backend I/O failure writing marker must return false so caller reopens"
        );
    }

    /// The gate must leave a healthy database alone, so a restart loop never
    /// rewrites a multi-GB file for a trivial gain.
    #[tokio::test]
    async fn startup_compaction_skips_database_without_meaningful_dead_space() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");

        // Aim for the discriminating case: enough dead space that the FRACTION
        // gate passes, but under the 64 MiB absolute floor. The precondition is
        // asserted below rather than assumed, because redb's doubling makes the
        // resulting file size awkward to predict.
        let live_rows = bloat_database(&db_path, 60, 1024 * 1024, 2);
        let expected = state_contents(&db_path);
        assert_eq!(expected.len(), live_rows);

        let before = std::fs::metadata(&db_path).unwrap().len();
        let in_use = {
            let db = Database::create(&db_path).unwrap();
            let n = ReDb::pages_in_use_bytes(&db, &db_path).unwrap();
            drop(db);
            n
        };
        let reclaimable = before.saturating_sub(in_use);

        // Precondition: only the floor may be what declines here, otherwise the
        // test would pass for the wrong reason (nothing to reclaim at all).
        assert!(
            (reclaimable as f64) >= (before as f64) * MIN_COMPACTION_RECLAIM_FRACTION,
            "fixture must clear the fraction gate so the FLOOR is what declines; \
             file={before} in_use={in_use} reclaimable={reclaimable}"
        );
        assert!(
            reclaimable < MIN_COMPACTION_RECLAIM_BYTES,
            "fixture must sit below the floor; file={before} reclaimable={reclaimable}"
        );

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);

        assert_eq!(
            last_reclaim(),
            Some(ReclaimOutcome::NotWorthwhile),
            "the absolute floor should be what declines here"
        );
        let after = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            after >= before,
            "a declined compaction must not shrink the file: {before} -> {after}"
        );
        assert_eq!(state_contents(&db_path), expected);
    }

    /// A healthy, never-deleted database must NOT be compacted. redb grows by
    /// doubling, so a freshly-grown file has ~50% never-allocated slack that
    /// `allocated_pages` reports as free — if the gate keys on that, every
    /// healthy node rewrites its whole database on every restart.
    #[tokio::test]
    async fn startup_compaction_skips_large_healthy_database() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");

        // Nothing deleted: zero dead pages, only growth slack. ~386 MiB file.
        let live_rows = bloat_database(&db_path, 192, 1024 * 1024, 1);
        let before = std::fs::metadata(&db_path).unwrap().len();

        clear_last_reclaim();
        let store = ReDb::new(temp_dir.path()).await.unwrap();
        drop(store);

        // Assert the DECISION, not the size: compacting a healthy database
        // barely changes its length, so a size assertion cannot tell "declined"
        // from "compacted and reclaimed almost nothing".
        assert_ne!(
            last_reclaim(),
            Some(ReclaimOutcome::Compacted),
            "a healthy database must not be compacted; got {:?}",
            last_reclaim()
        );
        let after = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            after <= before,
            "a healthy database must not grow: {before} -> {after}"
        );
        assert_eq!(state_contents(&db_path).len(), live_rows);
    }

    #[test]
    fn compaction_gate_requires_both_floor_and_fraction() {
        const MIB: u64 = 1024 * 1024;

        // Huge absolute reclaim but a trivial share of the file: skip.
        assert!(!compaction_is_worthwhile(10_000 * MIB, 9_000 * MIB));
        // Huge share but below the absolute floor: skip.
        assert!(!compaction_is_worthwhile(60 * MIB, 0));
        // Both satisfied: compact. This is the production shape (84% dead).
        assert!(compaction_is_worthwhile(2_680 * MIB, 430 * MIB));

        // Boundaries. The pair below sits where BOTH gates land simultaneously,
        // so on its own it cannot attribute a decision to either constant.
        assert!(compaction_is_worthwhile(256 * MIB, 192 * MIB));
        assert!(!compaction_is_worthwhile(256 * MIB, 193 * MIB));

        // Isolate the FLOOR: fraction comfortably satisfied (~91%), so only the
        // 64 MiB floor can decide. Pins MIN_COMPACTION_RECLAIM_BYTES.
        assert!(compaction_is_worthwhile(70 * MIB, 6 * MIB)); // exactly 64 MiB
        assert!(!compaction_is_worthwhile(70 * MIB, 7 * MIB)); // 63 MiB

        // Isolate the FRACTION: floor comfortably satisfied (250 MiB), so only
        // the 25% share can decide. Pins MIN_COMPACTION_RECLAIM_FRACTION.
        assert!(compaction_is_worthwhile(1000 * MIB, 750 * MIB)); // exactly 25%
        assert!(!compaction_is_worthwhile(1000 * MIB, 751 * MIB));

        // Degenerate inputs must not divide by zero or panic.
        assert!(!compaction_is_worthwhile(0, 0));
        assert!(
            !compaction_is_worthwhile(100, 500),
            "in_use > file saturates"
        );
    }

    #[tokio::test]
    async fn test_backup_nonexistent_database() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("nonexistent_db");

        // Should succeed even if database doesn't exist
        let result = ReDb::backup_and_remove_database(&db_path);
        assert!(
            result.is_ok(),
            "Should handle nonexistent database gracefully"
        );
    }

    #[tokio::test]
    async fn test_backup_creates_timestamped_backup() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("db");

        // Create a dummy database file (use "db" like the real code does)
        let mut file = std::fs::File::create(&db_path).unwrap();
        file.write_all(b"dummy database content").unwrap();
        drop(file);

        // Backup the database
        ReDb::backup_and_remove_database(&db_path).unwrap();

        // Original should be gone
        assert!(!db_path.exists(), "Original database should be removed");

        // Backup should exist with timestamp format like "db.backup.{timestamp}"
        let backups: Vec<_> = std::fs::read_dir(temp_dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with("db.backup.") || name.starts_with("db.db.backup.")
            })
            .collect();

        assert!(
            !backups.is_empty(),
            "Should create at least one backup. Found files: {:?}",
            std::fs::read_dir(temp_dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name())
                .collect::<Vec<_>>()
        );

        // Verify backup has the same content
        let backup_path = backups[0].path();
        let backup_content = std::fs::read_to_string(&backup_path).unwrap();
        assert_eq!(
            backup_content, "dummy database content",
            "Backup should preserve original content"
        );
    }

    #[tokio::test]
    async fn test_migration_with_fresh_database() {
        let temp_dir = TempDir::new().unwrap();

        // This should succeed and create a new database
        let result = ReDb::new(temp_dir.path()).await;
        assert!(result.is_ok(), "Should successfully create fresh database");

        // Verify database file was created
        let db_path = temp_dir.path().join("db");
        assert!(db_path.exists(), "Database file should exist");
    }

    /// Round-trip test: to_bytes -> from_bytes preserves all fields.
    #[test]
    fn test_hosting_metadata_roundtrip() {
        let metadata = HostingMetadata::new(1234567890, 1, 4096, [0xAB; 32], true);
        let bytes = metadata.to_bytes();
        let restored = HostingMetadata::from_bytes(&bytes).unwrap();
        assert_eq!(restored.last_access_ms, 1234567890);
        assert_eq!(restored.access_type, 1);
        assert_eq!(restored.size_bytes, 4096);
        assert_eq!(restored.code_hash, [0xAB; 32]);
        assert!(restored.local_client_access);

        // Also test with local_client_access = false
        let metadata2 = HostingMetadata::new(9999, 0, 100, [0x01; 32], false);
        let restored2 = HostingMetadata::from_bytes(&metadata2.to_bytes()).unwrap();
        assert!(!restored2.local_client_access);
    }

    /// Backward compatibility: 49-byte legacy entries (pre-local_client_access)
    /// should deserialize with local_client_access = false.
    #[test]
    fn test_hosting_metadata_legacy_49_byte_compat() {
        // Build a legacy 49-byte entry manually
        let mut legacy = [0u8; 49];
        legacy[0..8].copy_from_slice(&1000u64.to_le_bytes());
        legacy[8] = 0; // GET
        legacy[9..17].copy_from_slice(&512u64.to_le_bytes());
        legacy[17..49].copy_from_slice(&[0xCC; 32]);

        let restored = HostingMetadata::from_bytes(&legacy).unwrap();
        assert_eq!(restored.last_access_ms, 1000);
        assert_eq!(restored.access_type, 0);
        assert_eq!(restored.size_bytes, 512);
        assert_eq!(restored.code_hash, [0xCC; 32]);
        assert!(
            !restored.local_client_access,
            "Legacy 49-byte entries must default to local_client_access=false"
        );
    }

    /// Entries shorter than 49 bytes should fail to deserialize.
    #[test]
    fn test_hosting_metadata_too_short() {
        assert!(HostingMetadata::from_bytes(&[0u8; 48]).is_none());
        assert!(HostingMetadata::from_bytes(&[]).is_none());
    }

    #[tokio::test]
    async fn test_store_preserves_existing_last_access_ms_and_access_type() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let key = make_test_key();
        let code_hash: [u8; 32] = **key.code_hash();

        // 1. Storing a brand-new key (`existing == None`) initializes metadata
        //    with fresh `last_access_ms > 0`, `access_type == 1` (Put),
        //    matching `size_bytes` and `code_hash`, and `local_client_access == false`.
        db.store(key, WrappedState::new(vec![0x11u8; 32]))
            .await
            .unwrap();
        let fresh = db.get_hosting_metadata(&key).unwrap().unwrap();
        assert!(fresh.last_access_ms > 0);
        assert_eq!(fresh.access_type, 1);
        assert_eq!(fresh.size_bytes, 32);
        assert_eq!(fresh.code_hash, code_hash);
        assert!(!fresh.local_client_access);

        // 2. Seed existing metadata as a genuine GET from long ago with local_client_access = true.
        let seeded = HostingMetadata::new(42_000, 0, 16, code_hash, true);
        db.store_hosting_metadata(&key, seeded).unwrap();

        // 3. A subsequent state write (e.g. UPDATE merge) updates size_bytes
        //    without clobbering last_access_ms, access_type, or local_client_access.
        db.store(key, WrappedState::new(vec![0xAAu8; 128]))
            .await
            .unwrap();
        let after = db.get_hosting_metadata(&key).unwrap().unwrap();
        assert_eq!(after.last_access_ms, 42_000);
        assert_eq!(after.access_type, 0);
        assert_eq!(after.size_bytes, 128);
        assert!(after.local_client_access);
    }

    fn make_test_key() -> ContractKey {
        let code = ContractCode::from(vec![1, 2, 3, 4]);
        let params = Parameters::from(vec![5, 6, 7, 8]);
        ContractKey::from_params_and_code(&params, &code)
    }

    /// `remove` deletes both the state and the params for a contract.
    #[tokio::test]
    async fn test_remove_deletes_state_and_params() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();

        let key = make_test_key();
        let state = WrappedState::new(vec![1, 2, 3]);
        let params = Parameters::from(vec![10, 20, 30]);

        // Store state + params and confirm they are present.
        db.store(key, state.clone()).await.unwrap();
        db.store_params(key, params.clone()).await.unwrap();
        assert_eq!(db.get(&key).await.unwrap(), Some(state));
        assert_eq!(db.get_params(&key).await.unwrap(), Some(params));

        // Remove and confirm both are gone.
        db.remove(&key).await.unwrap();
        assert_eq!(db.get(&key).await.unwrap(), None);
        assert_eq!(db.get_params(&key).await.unwrap(), None);
    }

    /// `remove` on a contract that was never stored is a no-op (idempotent).
    #[tokio::test]
    async fn test_remove_never_stored_is_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();

        let key = make_test_key();
        db.remove(&key)
            .await
            .expect("removing a never-stored contract should be Ok");
    }

    // ==================== Broken Invariants Persistence ====================

    fn fake_instance_id(seed: u8) -> ContractInstanceId {
        let mut bytes = [0u8; 32];
        bytes[0] = seed;
        ContractInstanceId::new(bytes)
    }

    /// Full store → reopen → load round trip for the broken-invariants
    /// table. This is the load-bearing guarantee for the
    /// "node that detected the bug stays gated after restart" claim in
    /// PR #4279. A regression that swapped key/value order, dropped the
    /// commit, or wrote to the wrong table would ship green without this.
    #[tokio::test]
    async fn broken_invariants_persistence_round_trip() {
        let temp_dir = TempDir::new().unwrap();

        let id_a = fake_instance_id(0xA1);
        let id_b = fake_instance_id(0xB2);

        // Initial open + write.
        {
            let db = ReDb::new(temp_dir.path()).await.unwrap();
            db.store_broken_invariant(&id_a, 0).expect("store id_a");
            db.store_broken_invariant(&id_b, 0).expect("store id_b");
        }

        // Reopen. The exact instance must come back through
        // `load_all_broken_invariants` — this is what
        // `BrokenInvariantsTracker::set_storage` calls at executor wire-up
        // to hydrate the in-memory flag map.
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let mut loaded = db.load_all_broken_invariants().expect("load");
        loaded.sort_by_key(|(id, _)| id.as_bytes().to_vec());

        let mut expected = vec![(id_a, 0u8), (id_b, 0u8)];
        expected.sort_by_key(|(id, _)| id.as_bytes().to_vec());

        assert_eq!(
            loaded, expected,
            "broken-invariants table must survive close-and-reopen exactly"
        );
    }

    /// `remove_broken_invariant` deletes the on-disk row, so a clear()
    /// in `BrokenInvariantsTracker` followed by a process restart
    /// genuinely keeps the contract unflagged. Without this, `set_storage`
    /// would re-hydrate from the stale row and the unflag would be undone.
    #[tokio::test]
    async fn broken_invariants_remove_makes_load_empty() {
        let temp_dir = TempDir::new().unwrap();
        let id = fake_instance_id(0x42);

        {
            let db = ReDb::new(temp_dir.path()).await.unwrap();
            db.store_broken_invariant(&id, 0).unwrap();
            assert_eq!(db.load_all_broken_invariants().unwrap().len(), 1);
            db.remove_broken_invariant(&id).unwrap();
            assert!(db.load_all_broken_invariants().unwrap().is_empty());
        }

        // Round-trip across a close/reopen — the removal must persist.
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        assert!(
            db.load_all_broken_invariants().unwrap().is_empty(),
            "removal must survive a close/reopen"
        );
    }

    /// `store_broken_invariant` is treated as upsert (single in-memory
    /// flag → single on-disk row). Repeated stores with the same key
    /// must collapse to one row, not produce duplicates.
    #[tokio::test]
    async fn broken_invariants_store_is_upsert_not_append() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let id = fake_instance_id(0x77);

        db.store_broken_invariant(&id, 0).unwrap();
        db.store_broken_invariant(&id, 0).unwrap();
        db.store_broken_invariant(&id, 0).unwrap();

        let rows = db.load_all_broken_invariants().unwrap();
        assert_eq!(rows.len(), 1, "repeated stores must collapse to one row");
        assert_eq!(rows[0].0, id);
    }

    /// Malformed value-length rows must be skipped (not panic, not abort
    /// load). The current write path always writes 1 byte; this pins the
    /// forward-compat behavior so future format extensions can roll out
    /// without bricking startup for older nodes' on-disk state.
    #[tokio::test]
    async fn broken_invariants_load_skips_malformed_value() {
        use redb::Database;
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        // Write a deliberately-too-long value bypassing the helper.
        let db_path = temp_dir.path().join("db");
        // Drop the wrapper so the raw redb file lock is released before
        // we open it directly to inject the malformed row.
        drop(db);
        let raw = Database::open(&db_path).unwrap();
        {
            let txn = raw.begin_write().unwrap();
            {
                let mut tbl = txn.open_table(BROKEN_INVARIANTS_TABLE).unwrap();
                let id = fake_instance_id(0xCC);
                let bogus: [u8; 4] = [1, 2, 3, 4];
                tbl.insert(id.as_ref(), &bogus[..]).unwrap();
            }
            txn.commit().unwrap();
        }
        drop(raw);

        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let rows = db.load_all_broken_invariants().unwrap();
        assert!(
            rows.is_empty(),
            "malformed row must be silently skipped; got: {:?}",
            rows
        );
    }

    // ==================== Per-User Secrets Index (P1 of #4381) ====================

    /// Build a deterministic `DelegateKey` from two seed bytes (one for the
    /// instance key, one for the code hash) for the per-user index tests.
    fn fake_delegate_key(key_seed: u8, code_seed: u8) -> DelegateKey {
        DelegateKey::new([key_seed; 32], CodeHash::from(&[code_seed; 32]))
    }

    /// #4117 H1: the delegate-origin record is FIRST-WRITER-WINS — the first
    /// write wins and returns `true`, a later write is a no-op returning `false`,
    /// and the read observes the ORIGINAL (a racing loser sees the winner's
    /// record). A `None` first-writer records the Admin/None class.
    #[tokio::test]
    async fn delegate_origin_first_writer_wins() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let d = fake_delegate_key(0x33, 0x44);
        assert!(db.get_delegate_origins(&d).unwrap().is_none());

        let a = [0xA1u8; 32];
        assert!(db.record_delegate_origin_first_writer(&d, Some(a)).unwrap());
        // A later, different origin is a no-op (loser).
        let b = [0xB2u8; 32];
        assert!(!db.record_delegate_origin_first_writer(&d, Some(b)).unwrap());
        let (has_none, origins) = db.get_delegate_origins(&d).unwrap().unwrap();
        assert!(!has_none);
        assert_eq!(origins, vec![a], "the read observes only the first origin");

        // A None first-writer records the Admin/None class (never privileged).
        let d2 = fake_delegate_key(0x55, 0x66);
        assert!(db.record_delegate_origin_first_writer(&d2, None).unwrap());
        assert!(
            !db.record_delegate_origin_first_writer(&d2, Some(a))
                .unwrap()
        );
        let (has_none2, origins2) = db.get_delegate_origins(&d2).unwrap().unwrap();
        assert!(has_none2);
        assert!(origins2.is_empty());
    }

    /// #4117 H1 (persistence-succeeds-before-usable): a durable-write failure in
    /// `record_delegate_origin_first_writer` SURFACES as `Err` — it is never
    /// swallowed into a silent `Ok`. This is the storage-layer foundation of the
    /// rule that a failed origin record must ABORT the whole registration (a
    /// registered-but-recordless delegate has a claimable first-writer slot).
    /// Uses the fault-injecting backend to produce a REAL redb I/O failure.
    /// `#[serial(redb_poison_recovery)]`: poisons a backend, which increments
    /// the process-global `POISON_RECOVERY_TRIGGERED`. Overlapping
    /// `poisoned_redb_takes_recovery_path_benign_does_not`'s
    /// store-zero/assert-zero window makes that test fail. See its doc.
    #[test]
    #[serial_test::serial(redb_poison_recovery)]
    fn record_delegate_origin_first_writer_surfaces_backend_failure() {
        let backend = FailingBackend::new();
        let db = open_redb_with_backend(backend.clone());
        let d = fake_delegate_key(0x12, 0x34);

        // Healthy: the first write succeeds and is observable.
        assert!(
            db.record_delegate_origin_first_writer(&d, Some([0x11u8; 32]))
                .unwrap(),
            "healthy first write must succeed and return `true`"
        );

        // Disk fails: a subsequent origin write MUST return Err, never a silent Ok.
        backend.start_failing();
        let d2 = fake_delegate_key(0x56, 0x78);
        assert!(
            db.record_delegate_origin_first_writer(&d2, Some([0x22u8; 32]))
                .is_err(),
            "a durable-write failure must surface as Err, never a silent Ok"
        );
    }

    /// #4117 P2a: the reserved-marker-hash table is individually keyed,
    /// idempotent, per-delegate isolated, and per-delegate CAPPED.
    #[tokio::test]
    async fn reserved_marker_hashes_capped_and_isolated() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let d = fake_delegate_key(0x77, 0x88);
        let other = fake_delegate_key(0x99, 0xAA);

        let h1 = [1u8; 32];
        let h2 = [2u8; 32];
        db.add_reserved_marker_hash(&d, &h1).unwrap();
        db.add_reserved_marker_hash(&d, &h1).unwrap(); // idempotent
        db.add_reserved_marker_hash(&d, &h2).unwrap();
        db.add_reserved_marker_hash(&other, &[9u8; 32]).unwrap();

        let mut got = db.get_reserved_marker_hashes(&d).unwrap();
        got.sort();
        assert_eq!(got, vec![h1, h2]);
        assert_eq!(
            db.get_reserved_marker_hashes(&other).unwrap(),
            vec![[9u8; 32]],
            "reserved hashes are per-delegate isolated"
        );

        // Cap: adding well past the per-delegate cap never exceeds it.
        let cap = ReDb::MAX_RESERVED_MARKER_HASHES_PER_DELEGATE;
        for i in 0..(cap as u32 + 10) {
            let mut h = [0u8; 32];
            h[..4].copy_from_slice(&i.to_le_bytes());
            db.add_reserved_marker_hash(&d, &h).unwrap();
        }
        assert_eq!(
            db.get_reserved_marker_hashes(&d).unwrap().len(),
            cap,
            "per-delegate reserved-hash count is bounded at the cap"
        );
    }

    /// Full store → get → remove → load round trip for the per-user secrets
    /// index, exercising `store_user_secrets_index`, `get_user_secrets_index`,
    /// `remove_user_secrets_index` (otherwise uncalled in non-test builds),
    /// and `load_all_user_secrets_index`. Pins that the composite
    /// `(DelegateKey, UserId)` key round-trips and that two users under the
    /// same delegate are independent.
    #[tokio::test]
    async fn user_secrets_index_store_get_remove_load_round_trip() {
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();

        let delegate = fake_delegate_key(0x11, 0x22);
        let alice: [u8; 32] = [0xAA; 32];
        let bob: [u8; 32] = [0xBB; 32];
        let alice_secrets = vec![[1u8; 32], [2u8; 32]];
        let bob_secrets = vec![[3u8; 32]];

        // Store under two distinct users of the same delegate.
        db.store_user_secrets_index(&delegate, &alice, &alice_secrets)
            .unwrap();
        db.store_user_secrets_index(&delegate, &bob, &bob_secrets)
            .unwrap();

        // Point-query each user back.
        assert_eq!(
            db.get_user_secrets_index(&delegate, &alice).unwrap(),
            Some(alice_secrets.clone()),
            "alice's secret set must round-trip"
        );
        assert_eq!(
            db.get_user_secrets_index(&delegate, &bob).unwrap(),
            Some(bob_secrets.clone()),
            "bob's secret set must round-trip independently"
        );

        // load_all returns both rows.
        let mut loaded = db.load_all_user_secrets_index().unwrap();
        loaded.sort_by_key(|((_, user), _)| *user);
        let mut expected = vec![
            ((delegate.clone(), alice), alice_secrets.clone()),
            ((delegate.clone(), bob), bob_secrets.clone()),
        ];
        expected.sort_by_key(|((_, user), _)| *user);
        assert_eq!(loaded, expected, "load_all must return both users' rows");

        // Remove alice; bob is untouched, alice point-query is now None.
        db.remove_user_secrets_index(&delegate, &alice).unwrap();
        assert_eq!(
            db.get_user_secrets_index(&delegate, &alice).unwrap(),
            None,
            "removed user must read back as None"
        );
        assert_eq!(
            db.get_user_secrets_index(&delegate, &bob).unwrap(),
            Some(bob_secrets.clone()),
            "removing alice must not touch bob"
        );
        let remaining = db.load_all_user_secrets_index().unwrap();
        assert_eq!(
            remaining,
            vec![((delegate, bob), bob_secrets)],
            "only bob's row must remain after removing alice"
        );
    }

    /// Malformed rows in `USER_SECRETS_INDEX_TABLE` must be skipped (not
    /// panic, not abort the whole load), mirroring
    /// `broken_invariants_load_skips_malformed_value`. We inject (a) a 95-byte
    /// key (composite key must be 96 bytes) and (b) a value whose length is
    /// not a multiple of 32, then assert a well-formed row still loads and the
    /// malformed ones are dropped.
    #[tokio::test]
    async fn user_secrets_index_load_skips_malformed_rows() {
        use redb::Database;
        let temp_dir = TempDir::new().unwrap();
        let db = ReDb::new(temp_dir.path()).await.unwrap();

        // Seed one well-formed row through the public API so we can confirm
        // the good row survives alongside the malformed injections.
        let good_delegate = fake_delegate_key(0x01, 0x02);
        let good_user: [u8; 32] = [0x03; 32];
        let good_secrets = vec![[0x44u8; 32]];
        db.store_user_secrets_index(&good_delegate, &good_user, &good_secrets)
            .unwrap();

        let db_path = temp_dir.path().join("db");
        // Drop the wrapper so the raw redb file lock is released before we
        // open it directly to inject the malformed rows.
        drop(db);
        let raw = Database::open(&db_path).unwrap();
        {
            let txn = raw.begin_write().unwrap();
            {
                let mut tbl = txn.open_table(USER_SECRETS_INDEX_TABLE).unwrap();
                // (a) 95-byte key (one short of the required 96) with an
                // otherwise valid value.
                let short_key = [0xEE_u8; 95];
                let valid_value = [0x55_u8; 32];
                tbl.insert(short_key.as_slice(), valid_value.as_slice())
                    .unwrap();
                // (b) valid 96-byte key but a value whose length is not a
                // multiple of 32 (33 bytes).
                let valid_key = [0xCD_u8; 96];
                let bogus_value = [0x66_u8; 33];
                tbl.insert(valid_key.as_slice(), bogus_value.as_slice())
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        drop(raw);

        let db = ReDb::new(temp_dir.path()).await.unwrap();
        let loaded = db.load_all_user_secrets_index().unwrap();
        assert_eq!(
            loaded,
            vec![((good_delegate, good_user), good_secrets)],
            "malformed key/value rows must be skipped, leaving only the good row"
        );
    }

    // ==================== #4604: redb poison-recovery ====================

    /// A redb [`redb::StorageBackend`] over an in-memory buffer that can be flipped
    /// to return `io::Error` from every I/O method. Used to produce a REAL redb
    /// poison deterministically (a genuine `StorageError::Io` that makes redb set its
    /// in-memory poison flag, after which every transaction returns
    /// `StorageError::PreviousIo`) so the poison-detection and recovery path can be
    /// exercised without relying on the error message string.
    #[derive(Debug, Clone)]
    pub(crate) struct FailingBackend {
        inner: Arc<redb::backends::InMemoryBackend>,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }

    impl FailingBackend {
        pub(crate) fn new() -> Self {
            Self {
                inner: Arc::new(redb::backends::InMemoryBackend::new()),
                fail: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }

        /// Make every subsequent I/O call fail, simulating a disk EIO / csum failure.
        pub(crate) fn start_failing(&self) {
            self.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn check(&self) -> std::io::Result<()> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                Err(std::io::Error::other(
                    "injected I/O failure (#4604 redb-poison test)",
                ))
            } else {
                Ok(())
            }
        }
    }

    impl redb::StorageBackend for FailingBackend {
        fn len(&self) -> std::io::Result<u64> {
            self.check()?;
            self.inner.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
            self.check()?;
            self.inner.read(offset, out)
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.check()?;
            self.inner.set_len(len)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            self.check()?;
            self.inner.sync_data()
        }
        fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
            self.check()?;
            self.inner.write(offset, data)
        }
    }

    /// An in-memory [`redb::StorageBackend`] that counts the bytes read from it.
    #[derive(Debug, Clone, Default)]
    struct CountingBackend {
        inner: Arc<redb::backends::InMemoryBackend>,
        bytes_read: Arc<std::sync::atomic::AtomicU64>,
    }

    impl CountingBackend {
        fn bytes_read(&self) -> u64 {
            self.bytes_read.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl redb::StorageBackend for CountingBackend {
        fn len(&self) -> std::io::Result<u64> {
            self.inner.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
            self.bytes_read
                .fetch_add(out.len() as u64, std::sync::atomic::Ordering::SeqCst);
            self.inner.read(offset, out)
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            self.inner.sync_data()
        }
        fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
            self.inner.write(offset, data)
        }
    }

    fn size_test_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed; 32]),
        )
    }

    /// The size recorded in redb itself, bypassing the in-memory index.
    fn size_in_redb(db: &ReDb, key: &ContractKey) -> Option<u64> {
        db.get_state_sync(key).unwrap().map(|s| s.size() as u64)
    }

    /// redb reads a value's whole page run to answer a lookup, so asking for a
    /// state's size through the table cost a full read of a state that can be
    /// tens of MB. The states together exceed the page cache, so a lookup that
    /// goes to redb has to go to the backend.
    #[tokio::test]
    async fn state_size_lookup_does_not_read_the_state() {
        const STATE_LEN: usize = 8 * 1024 * 1024;
        let backend = CountingBackend::default();
        // `open_redb_with_backend` keeps redb's 1 GiB default cache, which would
        // hold every state and hide the reads.
        let db = Database::builder()
            .set_cache_size(PAGE_CACHE_MIN_BYTES)
            .create_with_backend(backend.clone())
            .unwrap();
        let db = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES).unwrap();
        let keys: Vec<_> = (1..=4).map(size_test_key).collect();
        assert!(keys.len() * STATE_LEN > PAGE_CACHE_MIN_BYTES);
        for key in &keys {
            db.store(*key, WrappedState::new(vec![7; STATE_LEN]))
                .await
                .unwrap();
        }

        // The harness must be able to see a full read, or the assertion below
        // would hold for any implementation.
        let before = backend.bytes_read();
        for key in &keys {
            assert_eq!(size_in_redb(&db, key), Some(STATE_LEN as u64));
        }
        assert!(backend.bytes_read() - before >= STATE_LEN as u64);

        let before = backend.bytes_read();
        for key in &keys {
            assert_eq!(db.get_state_size(key).unwrap(), Some(STATE_LEN as u64));
        }
        assert_eq!(db.get_state_size(&size_test_key(9)).unwrap(), None);
        assert_eq!(db.iter_all_state_keys().unwrap().len(), keys.len());
        assert_eq!(
            backend.bytes_read() - before,
            0,
            "looking up state sizes or keys must not read from the database file"
        );
    }

    /// The index must agree with the table after every kind of state write, and
    /// a metadata row on its own must not count as state.
    #[tokio::test]
    async fn state_size_index_follows_put_update_remove_and_restart() {
        let dir = TempDir::new().unwrap();
        let [updated, removed, emptied, metadata_only] = [3, 1, 2, 4].map(size_test_key);
        let check = |db: &ReDb, expected: [Option<u64>; 4]| {
            for (key, size) in [updated, removed, emptied, metadata_only]
                .iter()
                .zip(expected)
            {
                assert_eq!(db.get_state_size(key).unwrap(), size);
                assert_eq!(size_in_redb(db, key), size);
            }
        };
        let state = |len| WrappedState::new(vec![1; len]);

        let db = ReDb::new(dir.path()).await.unwrap();
        check(&db, [None; 4]);
        assert!(db.iter_all_state_keys().unwrap().is_empty());

        for key in [updated, removed, emptied] {
            db.store(key, state(100)).await.unwrap();
        }
        let metadata = HostingMetadata::new(1, 0, 500, [4; 32], false);
        db.store_hosting_metadata(&metadata_only, metadata).unwrap();
        check(&db, [Some(100), Some(100), Some(100), None]);

        // A clone shares the index in both directions.
        let clone = db.clone();
        clone.store(updated, state(300)).await.unwrap();
        clone.remove(&removed).await.unwrap();
        // Removing an absent state is a no-op.
        clone.remove(&removed).await.unwrap();
        // An empty state is present, with size 0.
        db.store(emptied, state(0)).await.unwrap();
        // Dropping the metadata leaves the state in place.
        db.remove_hosting_metadata(&updated).unwrap();
        let expected = [Some(300), None, Some(0), None];
        check(&db, expected);
        check(&clone, expected);
        drop((db, clone));

        let db = ReDb::new(dir.path()).await.unwrap();
        check(&db, expected);
        // In key order, as the table yields them.
        assert_eq!(
            db.iter_all_state_keys().unwrap(),
            [emptied, updated].map(|k| k.as_bytes().to_vec())
        );
        db.store(removed, state(7)).await.unwrap();
        check(&db, [Some(300), Some(7), Some(0), None]);
    }

    /// Storing a state with its parameters records its size, for a new contract
    /// and for one already stored.
    #[tokio::test]
    async fn state_size_index_follows_a_store_with_params() {
        let dir = TempDir::new().unwrap();
        let db = ReDb::new(dir.path()).await.unwrap();
        let key = size_test_key(1);
        for len in [40, 90, 10] {
            db.store_with_params(key, WrappedState::new(vec![1; len]), vec![5u8].into())
                .await
                .unwrap();
            assert_eq!(db.get_state_size(&key).unwrap(), Some(len as u64));
            assert_eq!(size_in_redb(&db, &key), Some(len as u64));
        }
        assert_eq!(db.iter_all_state_keys().unwrap(), [key.as_bytes().to_vec()]);
    }

    /// A writer must hold `write_order` until the index has its commit.
    /// Otherwise a second writer of the key could commit and update the index in
    /// between, and the first would then overwrite the newer size.
    ///
    /// Holding a read guard on the index entry stops the writer exactly there:
    /// committed to redb, not yet in the index.
    #[tokio::test]
    async fn state_writer_excludes_others_until_the_index_has_its_commit() {
        type Write = fn(&ReDb, ContractKey) -> Result<(), redb::Error>;
        let writes: [(&str, Write, Option<u64>); 4] = [
            (
                "store_with_params",
                |db, key| {
                    let state = WrappedState::new(vec![1; 40]);
                    futures::executor::block_on(db.store_with_params(key, state, vec![5u8].into()))
                },
                Some(40),
            ),
            (
                "store",
                |db, key| {
                    futures::executor::block_on(db.store(key, WrappedState::new(vec![1; 20])))
                },
                Some(20),
            ),
            (
                "remove",
                |db, key| futures::executor::block_on(db.remove(&key)),
                None,
            ),
            (
                "store_state_sync",
                |db, key| db.store_state_sync(&key, WrappedState::new(vec![1; 30])),
                Some(30),
            ),
        ];
        for (name, write, new_size) in writes {
            let db = open_redb_with_backend(CountingBackend::default());
            let key = size_test_key(1);
            db.store(key, WrappedState::new(vec![1; 10])).await.unwrap();

            let index = db.state_sizes.clone().unwrap();
            let entry = index.sizes.get(key.as_bytes()).unwrap();
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| write(&db, key));
                // Bounded (10 s), so a writer that updates the index before it
                // commits, and so waits for `entry` uncommitted, fails the test
                // instead of hanging it.
                let mut polls = 0;
                while size_in_redb(&db, &key) != new_size && polls < 10_000 {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    polls += 1;
                }
                let committed = size_in_redb(&db, &key) == new_size;
                let excluded = index.write_order.is_locked();
                // Release the writer before asserting, or a failure would hang.
                drop(entry);
                writer.join().unwrap().unwrap();
                assert!(committed, "{name}: the index was updated before the commit");
                assert!(
                    excluded,
                    "{name}: another writer could commit before the index update"
                );
            });
            assert!(!index.write_order.is_locked());
            assert_eq!(db.get_state_size(&key).unwrap(), new_size);
        }
    }

    /// A write that fails must not be recorded: redb keeps serving the previous
    /// state.
    #[tokio::test]
    #[serial_test::serial(redb_poison_recovery)]
    async fn failed_state_write_leaves_the_indexed_size_unchanged() {
        let (held, absent) = (size_test_key(1), size_test_key(2));
        // A new store for each write: the first failure poisons redb, and later
        // writes then fail before they reach the commit.
        for failing_write in 0..4 {
            let backend = FailingBackend::new();
            let db = open_redb_with_backend(backend.clone());
            db.store(held, WrappedState::new(vec![1; 10]))
                .await
                .unwrap();

            backend.start_failing();
            let bigger = WrappedState::new(vec![1; 20]);
            match failing_write {
                0 => db.store(held, bigger).await,
                1 => db.store(absent, bigger).await,
                2 => db.store_with_params(held, bigger, vec![5u8].into()).await,
                _ => db.remove(&held).await,
            }
            .unwrap_err();

            assert_eq!(db.get_state_size(&held).unwrap(), Some(10));
            assert_eq!(db.get_state_size(&absent).unwrap(), None);
        }
    }

    /// If the opening scan cannot read the table the store must still work, with
    /// lookups answered by the table instead of by an index missing entries.
    #[tokio::test]
    #[serial_test::serial(redb_poison_recovery)]
    async fn lookups_fall_back_to_the_table_when_the_size_scan_fails() {
        let backend = FailingBackend::new();
        let db = Database::builder()
            .set_cache_size(PAGE_CACHE_MIN_BYTES)
            .create_with_backend(backend.clone())
            .unwrap();
        let db = ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES).unwrap();
        // More than the cache holds, so the scan has to reach the backend.
        for seed in 1..=4 {
            let state = WrappedState::new(vec![1; 8 * 1024 * 1024]);
            db.store(size_test_key(seed), state).await.unwrap();
        }
        backend.start_failing();
        assert!(db.load_state_sizes().is_none());

        let mut db = open_redb_with_backend(FailingBackend::new());
        db.state_sizes = None;
        let (kept, removed) = (size_test_key(1), size_test_key(2));
        db.store(kept, WrappedState::new(vec![1; 10]))
            .await
            .unwrap();
        db.store(removed, WrappedState::new(vec![1; 20]))
            .await
            .unwrap();
        db.remove(&removed).await.unwrap();
        assert_eq!(db.get_state_size(&kept).unwrap(), Some(10));
        assert_eq!(db.get_state_size(&removed).unwrap(), None);
        assert_eq!(
            db.iter_all_state_keys().unwrap(),
            [kept.as_bytes().to_vec()]
        );
    }

    /// Open a fully-initialised [`ReDb`] over an arbitrary backend (test-only).
    pub(crate) fn open_redb_with_backend<B: redb::StorageBackend>(backend: B) -> ReDb {
        let db = Database::builder()
            .create_with_backend(backend)
            .expect("create_with_backend");
        ReDb::initialize_database(db, PAGE_CACHE_MIN_BYTES).expect("initialize_database")
    }

    /// Poison detection must be PRECISE (issue #4604, requirement 1): it must fire on
    /// the real underlying-I/O / poison errors and NOT on benign app-level errors.
    /// Uses REAL redb errors produced via the fault-injecting backend, so it is
    /// resilient to redb wording changes (we match variants, not strings).
    /// `#[serial(redb_poison_recovery)]`: poisons a backend, which increments
    /// the process-global `POISON_RECOVERY_TRIGGERED`. Overlapping
    /// `poisoned_redb_takes_recovery_path_benign_does_not`'s
    /// store-zero/assert-zero window makes that test fail. See its doc.
    #[test]
    #[serial_test::serial(redb_poison_recovery)]
    fn redb_poison_classifier_is_precise() {
        let backend = FailingBackend::new();
        let db = Database::builder()
            .create_with_backend(backend.clone())
            .unwrap();
        {
            let w = db.begin_write().unwrap();
            w.open_table(STATE_TABLE).unwrap();
            w.commit().unwrap();
        }

        // Benign: opening a non-existent table is a TableError, never an I/O poison.
        // (TableDoesNotExist is not a `Storage(..)` variant at all, so it can never
        // classify as poison; a `Storage(_)` here would still have to be non-poison.)
        {
            let r = db.begin_read().unwrap();
            let missing: TableDefinition<&[u8], &[u8]> = TableDefinition::new("nope");
            if let redb::TableError::Storage(s) = r.open_table(missing).unwrap_err() {
                assert!(
                    !storage_error_is_poison(&s),
                    "a benign table-open storage error must not classify as poison"
                );
            }
        }

        // Trigger a REAL I/O failure → the triggering op returns StorageError::Io,
        // which must classify as poison (the "underlying-I/O-error class").
        backend.start_failing();
        // The injected I/O error surfaces either when `begin_write` does I/O or, more
        // commonly, at `commit` — capture whichever StorageError it is.
        let storage_err: StorageError = match db.begin_write() {
            // begin itself may hit the injected I/O error first.
            Err(TransactionError::Storage(s)) => s,
            Err(other) => panic!("unexpected begin error: {other:?}"),
            Ok(w) => {
                {
                    let mut t = w.open_table(STATE_TABLE).unwrap();
                    // Buffered write; the backend failure surfaces at commit.
                    let _insert = t.insert([1u8, 2, 3].as_slice(), [4u8, 5, 6].as_slice());
                }
                match w.commit() {
                    Ok(()) => {
                        panic!("commit unexpectedly succeeded while backend was failing")
                    }
                    Err(redb::CommitError::Storage(s)) => s,
                    Err(other) => panic!("unexpected commit error: {other:?}"),
                }
            }
        };
        assert!(
            storage_error_is_poison(&storage_err),
            "the underlying I/O error (StorageError::Io) must classify as poison"
        );

        // redb is now poisoned: every begin returns PreviousIo, which the universal
        // begin_* choke point classifies as poison.
        let begin_err = match db.begin_write() {
            Ok(_) => panic!("a poisoned database must reject begin_write"),
            Err(e) => e,
        };
        assert!(
            transaction_error_is_poison(&begin_err),
            "PreviousIo from a poisoned database's begin_write must classify as poison"
        );

        // The umbrella read-path classifier must also flag the real PreviousIo...
        let umbrella: redb::Error = begin_err.into();
        assert!(
            redb_error_is_poison(&umbrella),
            "PreviousIo must classify as poison on the umbrella read path too"
        );

        // ...but must NOT flag the synthetic `Io(InvalidData)` that several read
        // methods produce for a benign malformed-data row. Misclassifying it would
        // exit-and-restart the node on a single bad row (a crash loop) — the
        // false-positive this asymmetry exists to prevent (#4604).
        let malformed_row = redb::Error::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid CodeHash length",
        ));
        assert!(
            !redb_error_is_poison(&malformed_row),
            "a synthetic Io(InvalidData) malformed-row error must NOT be treated as poison"
        );
    }

    /// Every TEST that drives the redb fault injector must carry the
    /// `redb_poison_recovery` serial key — enforced across the whole crate, not
    /// just this module.
    ///
    /// The tag on any one test is worth nothing on its own. The counter these
    /// tests contend over, `POISON_RECOVERY_TRIGGERED`, is process-global, and
    /// `serial_test` serializes on the KEY rather than the module — so a single
    /// untagged user anywhere in the crate can still land inside the benign
    /// test's store-zero/assert-zero window and make it fail. That is exactly
    /// what happened: three tests in this module were tagged and a fourth,
    /// `register_aborts_when_origin_record_fails_then_recovers` over in
    /// `contract::executor::runtime`, was missed, which NARROWED the race
    /// instead of closing it. A reviewer caught it; nothing in the tree would
    /// have.
    ///
    /// So this pin walks `src/` from disk rather than using `include_str!`. A
    /// fixed list of files is the same defect one level up: the next user of the
    /// injector will be in a file nobody thought to add. Any test that so much
    /// as mentions `FailingBackend` or `start_failing(` must be tagged, and
    /// over-inclusion is the deliberate bias — a spurious tag costs a little
    /// serialization, a missing one costs an intermittent failure that CI
    /// cannot see (`cargo nextest` gives each test its own process; see
    /// `.claude/rules/testing.md`).
    #[test]
    fn every_test_using_the_failure_injector_is_serialized() {
        const INJECTOR_MARKERS: [&str; 2] = ["FailingBackend", "start_failing("];
        const SERIAL_KEY: &str = "serial(redb_poison_recovery)";

        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src, &mut files);
        assert!(
            files.len() > 50,
            "the walk found only {} files under {}; if the layout moved, FIX THE \
             WALK rather than letting this pin pass vacuously",
            files.len(),
            src.display()
        );

        let mut untagged = Vec::new();
        let mut checked = 0usize;
        for path in &files {
            let text = std::fs::read_to_string(path).expect("read source file");
            for (attrs, name, body) in functions_with_attributes(&text) {
                let is_test = attrs.contains("test]") || attrs.contains("test(");
                if !is_test {
                    continue;
                }
                // This pin names the markers in its own source, so it matches
                // itself. Excluded by name rather than by weakening the search.
                if name == "every_test_using_the_failure_injector_is_serialized" {
                    continue;
                }
                if !INJECTOR_MARKERS.iter().any(|m| body.contains(m)) {
                    continue;
                }
                checked += 1;
                if !attrs.contains(SERIAL_KEY) {
                    untagged.push(format!("{}::{name}", path.display()));
                }
            }
        }

        // The pin must not pass because it found nothing to look at.
        assert!(
            checked >= 4,
            "expected at least the four known injector tests, found {checked}; a \
             parser that matches nothing would report success forever"
        );
        assert!(
            untagged.is_empty(),
            "these tests drive the redb fault injector without \
             `#[serial_test::serial(redb_poison_recovery)]`, so they can run \
             concurrently with the poison-recovery tests and corrupt the \
             process-global POISON_RECOVERY_TRIGGERED counter they share: {untagged:#?}"
        );
    }

    /// Blank out string literals and `//` comments so brace counting sees only
    /// code. Handles escapes and raw strings (`r"..."`, `r#"..."#`).
    fn strip_strings_and_comments(line: &str) -> String {
        let bytes: Vec<char> = line.chars().collect();
        let mut out = String::with_capacity(line.len());
        let mut i = 0;
        while i < bytes.len() {
            let c = bytes[i];
            // Raw string: r, then any number of #, then a quote.
            if c == 'r' {
                let mut j = i + 1;
                let mut hashes = 0;
                while j < bytes.len() && bytes[j] == '#' {
                    hashes += 1;
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == '"' {
                    let close: String = std::iter::once('"')
                        .chain(std::iter::repeat_n('#', hashes))
                        .collect();
                    let rest: String = bytes[j + 1..].iter().collect();
                    match rest.find(&close) {
                        Some(end) => {
                            i = j + 1 + end + close.len();
                            continue;
                        }
                        // Unterminated on this line: the rest is string.
                        None => break,
                    }
                }
            }
            if c == '"' {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == '\\' {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == '"' {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            if c == '\'' {
                // Char literal or a lifetime. Only skip when it looks like a
                // literal, so `'static` does not swallow the rest of the line.
                if i + 2 < bytes.len() && bytes[i + 1] == '\\' {
                    i += 2;
                    while i < bytes.len() && bytes[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                    continue;
                }
                if i + 2 < bytes.len() && bytes[i + 2] == '\'' {
                    i += 3;
                    continue;
                }
            }
            if c == '/' && i + 1 < bytes.len() && bytes[i + 1] == '/' {
                break;
            }
            out.push(c);
            i += 1;
        }
        out
    }

    fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }

    /// Split Rust source into `(attributes, name, body)` for every `fn`.
    ///
    /// Braces are counted only on text with string literals and line comments
    /// removed, which is not cosmetic: `export_dispatch_arm_defers_off_loop` in
    /// `contract::executor::runtime` embeds an unbalanced `{` inside a string
    /// literal, so a naive counter never closes that function and runs its
    /// "body" to end of file — reporting it, and everything after it, as an
    /// injector user. The first version of this pin did exactly that.
    ///
    /// Where it is still crude the bias is deliberately toward over-matching: a
    /// spurious hit costs a serial tag on a test that did not need one, and is
    /// visible. Under-matching would silently drop a function from the sweep,
    /// which is the failure this pin exists to prevent.
    fn functions_with_attributes(text: &str) -> Vec<(String, String, String)> {
        let lines: Vec<&str> = text.lines().collect();
        let mut out = Vec::new();
        let mut attrs = String::new();
        for (i, raw) in lines.iter().enumerate() {
            let line = raw.trim_start();
            if line.starts_with("#[") || line.starts_with("///") || line.starts_with("//!") {
                attrs.push_str(line);
                attrs.push('\n');
                continue;
            }
            if line.is_empty() || line.starts_with("//") {
                continue;
            }
            if line.contains("fn ") {
                let after_fn = line
                    .strip_prefix("pub ")
                    .unwrap_or(line)
                    .strip_prefix("async ")
                    .map(|rest| rest.strip_prefix("fn ").unwrap_or(rest))
                    .or_else(|| line.split_once("fn ").map(|(_, rest)| rest));
                if let Some(rest) = after_fn {
                    let name = rest
                        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                        .next()
                        .unwrap_or("")
                        .to_string();
                    if !name.is_empty() {
                        let mut depth = 0i32;
                        let mut body = String::new();
                        let mut started = false;
                        for l in &lines[i..] {
                            body.push_str(l);
                            body.push('\n');
                            let code = strip_strings_and_comments(l);
                            depth += code.matches('{').count() as i32;
                            depth -= code.matches('}').count() as i32;
                            if code.contains('{') {
                                started = true;
                            }
                            if started && depth <= 0 {
                                break;
                            }
                        }
                        out.push((std::mem::take(&mut attrs), name, body));
                        continue;
                    }
                }
            }
            attrs.clear();
        }
        out
    }

    /// End-to-end (issue #4604, requirement 3): a poisoned database routes contract
    /// ops to the recovery path (process-exit-for-restart in production) rather than
    /// failing forever, while a benign not-found does NOT. The recovery handler is
    /// opt-in and OFF in tests, so it returns instead of exiting; the test-only
    /// counter proves the `begin_*` wrapper recognised the poison and would have
    /// exited under the real node binary.
    /// `#[serial(redb_poison_recovery)]` because this test asserts on
    /// `POISON_RECOVERY_TRIGGERED`, a PROCESS-GLOBAL counter that the `begin_*`
    /// choke points increment for ANY poisoned handle in the process. Three
    /// tests in this module poison a backend
    /// (`record_delegate_origin_first_writer_surfaces_backend_failure`,
    /// `redb_poison_classifier_is_precise`, and this one), so under the default
    /// multi-threaded runner a sibling's increment lands inside another's
    /// store-zero/assert-zero window and fails it.
    ///
    /// Measured, not theorised: 1 failure in 15 full-suite runs of
    /// `cargo test --lib`, as
    /// `assertion left == right failed: benign not-found / normal ops must NOT
    /// take the poison-recovery path, left: 1, right: 0`. It is invisible under
    /// `cargo nextest` at any repeat count, because nextest gives every test its
    /// own process and the interference needs two tests in ONE — the exact
    /// blindness `.claude/rules/testing.md` describes, and the reason CI never
    /// caught it. Same shape and same fix as the version-discovery statics in
    /// `transport.rs`.
    #[test]
    #[serial_test::serial(redb_poison_recovery)]
    fn poisoned_redb_takes_recovery_path_benign_does_not() {
        use std::sync::atomic::Ordering;

        let backend = FailingBackend::new();
        let db = open_redb_with_backend(backend.clone());
        let key = make_test_key();

        // Benign not-found: Ok(None), recovery path NOT taken.
        POISON_RECOVERY_TRIGGERED.store(0, Ordering::SeqCst);
        assert!(db.get_state_sync(&key).unwrap().is_none());
        db.store_state_sync(&key, WrappedState::new(vec![1, 2, 3]))
            .unwrap();
        assert_eq!(
            POISON_RECOVERY_TRIGGERED.load(Ordering::SeqCst),
            0,
            "benign not-found / normal ops must NOT take the poison-recovery path"
        );

        // Poison the backend; the write that triggers the FIRST backend I/O error
        // (usually at commit) must take the recovery path on the very op that
        // poisons the handle — not wait for a later op. redb also latches its
        // in-memory poison flag (io_failed) here, set on ANY backend read/write error.
        backend.start_failing();
        POISON_RECOVERY_TRIGGERED.store(0, Ordering::SeqCst);
        assert!(
            db.store_state_sync(&key, WrappedState::new(vec![4, 5, 6]))
                .is_err(),
            "the injected I/O failure must surface as an error"
        );
        assert!(
            POISON_RECOVERY_TRIGGERED.load(Ordering::SeqCst) >= 1,
            "the poisoning write (commit-time I/O error) must take the recovery path \
             on the same op, not only on a later one"
        );

        // The database stays poisoned: redb's poison flag is checked by every
        // `begin_write` (the node writes hosting metadata on essentially every
        // contract op), so the next write returns PreviousIo, which the begin_write
        // wrapper also routes to the recovery (exit-for-restart) path instead of the
        // old fail-forever behaviour.
        POISON_RECOVERY_TRIGGERED.store(0, Ordering::SeqCst);
        assert!(
            db.store_state_sync(&key, WrappedState::new(vec![7, 8, 9]))
                .is_err(),
            "a poisoned write must return an error, not silently no-op"
        );
        assert!(
            POISON_RECOVERY_TRIGGERED.load(Ordering::SeqCst) >= 1,
            "a poisoned database write must take the recovery (exit-for-restart) path \
             rather than failing forever"
        );

        // Read path: redb's `begin_read` does not check the poison flag, so a poison
        // surfaces inside the read body (at open_table/get/iter) as a `PreviousIo`.
        // Feed `read_guarded` a real `PreviousIo` (obtained from the now-poisoned
        // handle's begin_write) to prove the read path routes to recovery too, not
        // just the write path. (A poisoned read served from cache would succeed and
        // is not a failure; this exercises the failing-read body deterministically.)
        let previous_io: redb::Error = match db.begin_write() {
            Ok(_) => panic!("database should still be poisoned"),
            Err(e) => e.into(),
        };
        assert!(
            redb_error_is_poison(&previous_io),
            "a poisoned handle's PreviousIo must classify as poison on the read path"
        );
        POISON_RECOVERY_TRIGGERED.store(0, Ordering::SeqCst);
        let routed: Result<(), redb::Error> = db.read_guarded(|_txn| Err(previous_io));
        assert!(routed.is_err());
        assert!(
            POISON_RECOVERY_TRIGGERED.load(Ordering::SeqCst) >= 1,
            "read_guarded must route a poison surfacing inside the read body to recovery"
        );
    }

    #[tokio::test]
    async fn new_with_memory_limit_caps_desktop_page_cache() {
        let desktop_dir = tempfile::tempdir().unwrap();
        let desktop_db = ReDb::new_with_memory_limit(
            desktop_dir.path(),
            crate::config::DESKTOP_MEMORY_LIMIT_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(
            desktop_db.page_cache_bytes(),
            page_cache_size_for(crate::config::DESKTOP_MEMORY_LIMIT_BYTES),
            "desktop redb open must apply the 16 MiB desktop page cache cap"
        );
        assert_eq!(desktop_db.page_cache_bytes(), 16 * 1024 * 1024);

        let server_dir = tempfile::tempdir().unwrap();
        let server_db = ReDb::new_with_memory_limit(server_dir.path(), 32 * 1024 * 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(server_db.page_cache_bytes(), 1024 * 1024 * 1024);
    }
}
