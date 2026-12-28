//! Delegate secrets-at-rest storage.
//!
//! Split into focused submodules; this file is the module root and re-exports
//! the complete public API so every external `use super::secrets_store::…`
//! path continues to resolve unchanged.
//!
//! # Submodule layout
//!
//! - `user`: [`UserId`], [`SecretScope`], [`UserSecretContext`], token
//!   derivation helpers (`user_id`, `user_dek_secret`),
//!   `DEFAULT_LAST_SEEN_DEBOUNCE_SECS`
//! - `quota`: per-user byte quota tracking (`QuotaTracker`,
//!   `USER_QUOTA_TRACKER`, `apply_signed_delta`, `QuotaCommit`),
//!   quota consts, `#[cfg(test)]` quota test helpers
//! - `sweep`: filesystem permission helpers (`create_owner_only`,
//!   `ensure_owner_only_dir`), inactive-user TTL reclaim
//!   (`stamp_user_last_seen`, `reclaim_inactive_users`,
//!   `should_spawn_inactive_user_sweep`, `spawn_inactive_user_sweep`,
//!   `SweepOutcome`)
//! - `kek_check`: the node KEK check value (`secrets_dir/kek_check`, #6368)
//! - `host_key`: moving the KEK into the key store of an app that embeds the node
//! - `store`: [`SecretStoreError`], [`SecretsStore`] struct + impl,
//!   [`ExportSecretEntry`], [`ExportScopeError`],
//!   `decrypt_secret_blob`, `log_legacy_decrypt`, and the
//!   `#[cfg(test)]` test module

mod host_key;
pub(crate) mod kek_check;
mod quota;
pub(crate) mod read_failures;
mod store;
// `pub(crate)` for `sweep::create_owner_only`, which is the project's one correct way
// to create a secret file (owner-only at creation, not chmod-ed afterwards). The
// conformance focus salt needs it too, and a second implementation would be a second
// chance to get the window wrong.
pub(crate) mod sweep;
mod user;

// ── Public re-exports ─────────────────────────────────────────────────────────
// Keep every path that existed before the split resolving identically.

// Intentional public re-exports of the full API surface. Some items are only
// used from external callers or tests; the allow suppresses spurious
// unused-import warnings that the compiler emits for re-exported items with no
// direct use site in this compilation unit.
#[allow(unused_imports)]
pub use user::{
    DEFAULT_LAST_SEEN_DEBOUNCE_SECS, SecretScope, UserId, UserSecretContext, user_dek_secret,
    user_id,
};

pub(crate) use quota::invalidate_local_quota_counters;
#[allow(unused_imports)]
pub use quota::{
    DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES, DEFAULT_PER_USER_INACTIVE_TTL_SECS,
    DEFAULT_PER_USER_SECRET_QUOTA_BYTES, MAX_RECLAIMS_PER_SWEEP, SWEEP_MAX_GAP_INTERVAL_MULTIPLE,
};
pub(crate) use store::{MAX_SECRET_KEY_BYTES, MAX_SECRET_VALUE_BYTES};

#[allow(unused_imports)]
pub use sweep::{
    SweepOutcome, reclaim_inactive_users, should_spawn_inactive_user_sweep,
    spawn_inactive_user_sweep, stamp_user_last_seen, wall_clock_unix_secs,
};

#[allow(unused_imports)]
pub use store::{
    ExportScopeError, ExportSecretEntry, MigrationReport, SecretStoreError, SecretsStore,
    refused_unauthenticated_overwrites,
};

#[allow(unused_imports)]
pub use kek_check::{BlobCensus, KekCheckState, kek_mismatch_detected};
#[allow(unused_imports)]
pub use store::{
    KekCheckInspection, KekResetError, KekResetReport, inspect_kek_check, kek_reset,
    refused_under_kek_mismatch,
};

// ── pub(super) re-exports ─────────────────────────────────────────────────────
// `secret_snapshots` and other wasm_runtime siblings import these.

pub(super) use sweep::{create_owner_only, ensure_owner_only_dir};
