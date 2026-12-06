//! Progress of an HTTP gateway's contract fetch, readable by its waiter (#6639).
//!
//! The gateway starts a GET through a transient client and waits for the
//! answer. Alone it can only see "no reply yet", and a fixed wait cuts off a
//! slow but healthy streamed transfer. So the gateway's fetch registers a
//! [`ProgressCell`] under its transient client id before it sends the GET, and
//! the GET driver, which learns the cell where the client's GET starts
//! ([`with_progress_scope`]), bumps it whenever a streamed assembly receives
//! another fragment. The waiter treats "no reply and no bump for the stall
//! timeout" as a stall.
//!
//! The cell belongs to the one fetch that registered it and lives exactly as
//! long as that fetch ([`ProgressRegistration`]), so it spans the retry
//! attempts and the store after the last assembly without any retention or
//! sweeping. Only HTTP-originated GETs have a cell; every other client's GET,
//! relay task and sub-operation runs without a scope and reports nothing.
//!
//! The registry is keyed by `ClientId`, which is unique across the whole
//! process, so several nodes in one process (simulations, tests) never see
//! each other's cells. An entry exists only while its registration does, and
//! the gateway bounds how many fetches it runs at once, so the map is bounded
//! by that.
//!
//! Times are `tokio::time::Instant`: the reader is the gateway's wait, which
//! runs on tokio's clock like the rest of `server/`, and under `start_paused`
//! tests that clock is deterministic. Nothing here feeds a simulated decision.

use std::future::Future;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::compact_dashmap::compact_dashmap;
use crate::client_events::ClientId;

/// When one fetch last received a fragment, or started if none has yet.
#[derive(Debug)]
pub(crate) struct ProgressCell(Mutex<Instant>);

impl ProgressCell {
    fn new() -> Self {
        Self(Mutex::new(Instant::now()))
    }

    /// The last sign of life from the fetch's GET.
    pub(crate) fn last_progress(&self) -> Instant {
        *self.0.lock()
    }

    fn bump(&self) {
        *self.0.lock() = Instant::now();
    }
}

static CELLS: LazyLock<DashMap<ClientId, Arc<ProgressCell>>> = LazyLock::new(compact_dashmap);

tokio::task_local! {
    /// The cell of the fetch whose GET the current driver task serves.
    static PROGRESS_SCOPE: Arc<ProgressCell>;
}

/// A fetch's registered cell. Dropping it (every exit, including a cancelled or
/// timed-out fetch) removes the registry entry.
#[derive(Debug)]
#[must_use = "dropping the registration immediately unregisters the cell"]
pub(crate) struct ProgressRegistration {
    client_id: ClientId,
    cell: Arc<ProgressCell>,
}

impl ProgressRegistration {
    /// Register a cell for `client_id`'s GET, before the GET is sent. Returns
    /// `None` if the id is already registered, which leaves that fetch
    /// reporting nothing rather than disturbing the first.
    pub(crate) fn register(client_id: ClientId) -> Option<Self> {
        let cell = Arc::new(ProgressCell::new());
        match CELLS.entry(client_id) {
            dashmap::mapref::entry::Entry::Occupied(_) => None,
            dashmap::mapref::entry::Entry::Vacant(v) => {
                v.insert(cell.clone());
                Some(Self { client_id, cell })
            }
        }
    }

    pub(crate) fn cell(&self) -> &ProgressCell {
        &self.cell
    }
}

impl Drop for ProgressRegistration {
    fn drop(&mut self) {
        let mine = &self.cell;
        CELLS.remove_if(&self.client_id, |_, cell| Arc::ptr_eq(cell, mine));
    }
}

/// Run `driver` with the progress cell of `client_id`'s fetch in scope, if that
/// client is a gateway fetch. Called where a client's GET is started.
pub(crate) async fn with_progress_scope<F: Future>(client_id: ClientId, driver: F) -> F::Output {
    let cell = CELLS.get(&client_id).map(|c| c.value().clone());
    match cell {
        Some(cell) => PROGRESS_SCOPE.scope(cell, driver).await,
        None => driver.await,
    }
}

/// One streamed assembly's reports into the current scope's cell.
pub(crate) struct AssemblyProgress {
    cell: Arc<ProgressCell>,
    /// Highest fragment count this assembly has reported. Per assembly: a retry
    /// attempt starts again from zero and its first fragments still count.
    fragments: AtomicUsize,
}

impl AssemblyProgress {
    /// `None` on a task that serves no gateway fetch.
    pub(crate) fn for_current_scope() -> Option<Self> {
        let cell = PROGRESS_SCOPE.try_with(Arc::clone).ok()?;
        Some(Self {
            cell,
            fragments: AtomicUsize::new(0),
        })
    }

    /// Record the stream's received-fragment count; counts as progress only
    /// when it grew since this assembly's last report.
    pub(crate) fn observe(&self, fragments: usize) {
        if fragments > self.fragments.fetch_max(fragments, Ordering::Relaxed) {
            self.cell.bump();
        }
    }
}

#[cfg(test)]
pub(crate) fn registered_len() -> usize {
    CELLS.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A client id no other test uses.
    fn client() -> ClientId {
        ClientId::next()
    }

    #[tokio::test(start_paused = true)]
    async fn the_cell_advances_only_when_fragments_grow() {
        let id = client();
        let reg = ProgressRegistration::register(id).unwrap();
        let started = reg.cell().last_progress();
        with_progress_scope(id, async {
            let progress = AssemblyProgress::for_current_scope().expect("scoped");
            tokio::time::advance(Duration::from_secs(5)).await;
            progress.observe(0);
            assert_eq!(reg.cell().last_progress(), started, "no growth");
            progress.observe(10);
            let grew = reg.cell().last_progress();
            assert!(grew > started);
            tokio::time::advance(Duration::from_secs(5)).await;
            progress.observe(10);
            assert_eq!(reg.cell().last_progress(), grew, "same count is a stall");
        })
        .await;
    }

    /// A retry attempt restarts at zero fragments and must still count.
    #[tokio::test(start_paused = true)]
    async fn the_fragment_count_is_per_assembly() {
        let id = client();
        let reg = ProgressRegistration::register(id).unwrap();
        with_progress_scope(id, async {
            AssemblyProgress::for_current_scope().unwrap().observe(500);
            tokio::time::advance(Duration::from_secs(10)).await;
            let before = reg.cell().last_progress();
            AssemblyProgress::for_current_scope().unwrap().observe(3);
            assert!(
                reg.cell().last_progress() > before,
                "3 fragments on a fresh attempt"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn only_a_registered_gateway_fetch_has_a_scope() {
        // Not registered: the driver runs unscoped and reports nothing.
        with_progress_scope(client(), async {
            assert!(AssemblyProgress::for_current_scope().is_none());
        })
        .await;
        assert!(
            AssemblyProgress::for_current_scope().is_none(),
            "no ambient scope"
        );
    }

    #[tokio::test]
    async fn another_fetchs_assembly_does_not_move_this_cell() {
        let (a, b) = (client(), client());
        let (reg_a, reg_b) = (
            ProgressRegistration::register(a).unwrap(),
            ProgressRegistration::register(b).unwrap(),
        );
        let before_a = reg_a.cell().last_progress();
        tokio::time::sleep(Duration::from_millis(5)).await;
        with_progress_scope(b, async {
            AssemblyProgress::for_current_scope().unwrap().observe(1);
        })
        .await;
        assert_eq!(reg_a.cell().last_progress(), before_a);
        assert!(reg_b.cell().last_progress() > before_a);
    }

    #[tokio::test]
    async fn dropping_the_registration_removes_the_entry_and_only_its_own() {
        let id = client();
        let first = ProgressRegistration::register(id).unwrap();
        assert!(
            ProgressRegistration::register(id).is_none(),
            "no clobbering"
        );
        drop(first);
        let again = ProgressRegistration::register(id).expect("free after drop");
        drop(again);
        let before = registered_len();
        let other = ProgressRegistration::register(client()).unwrap();
        assert_eq!(registered_len(), before + 1);
        drop(other);
        assert_eq!(registered_len(), before);
    }
}
