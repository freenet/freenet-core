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
//! The cell also carries why a failed GET failed, when that was an interrupted
//! download ([`note_download_interrupted`]): the client API reports it as the
//! same `OperationError` as a terminal failure, and changing that would take
//! the contract id and cause away from every WebSocket client.
//!
//! The cell belongs to the one fetch that registered it and lives exactly as
//! long as that fetch ([`ProgressRegistration`]), so it spans the retry
//! attempts and the store after the last assembly without any retention or
//! sweeping. Only HTTP-originated GETs have a cell; every other client's GET,
//! relay task and sub-operation runs without a scope and reports nothing.
//!
//! The map is keyed by (node, `ClientId`). `ClientId`s are only unique within
//! one node: threads that share an index (a pinned seed, a reset counter) mint
//! the same ids, so several nodes in one process (simulations, tests) could
//! otherwise hand a colliding id each other's cell. An entry exists only while
//! its registration does, so the map holds one entry per gateway fetch running
//! at that moment and nothing else.
//!
//! Times are `tokio::time::Instant`: the reader is the gateway's wait, which
//! runs on tokio's clock like the rest of `server/`, and under `start_paused`
//! tests that clock is deterministic. Nothing here feeds a simulated decision.

use std::future::Future;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::compact_dashmap::compact_dashmap;
use crate::client_events::ClientId;

/// Which node in this process a client id belongs to: the address of its
/// `OpManager`, which both the gateway (via the handle the node fills at
/// startup) and the GET driver can name. Only compared, never dereferenced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NodeKey(usize);

impl NodeKey {
    pub(crate) fn of(op_manager: &Arc<crate::node::OpManager>) -> Self {
        Self(Arc::as_ptr(op_manager) as usize)
    }

    #[cfg(test)]
    pub(crate) fn for_test(n: usize) -> Self {
        Self(n)
    }
}

/// What one fetch's GET has reported so far.
#[derive(Debug)]
pub(crate) struct ProgressCell {
    /// When the fetch last received a fragment, or started if none has yet.
    last_progress: Mutex<Instant>,
    /// The GET failed because its download was interrupted.
    download_interrupted: AtomicBool,
}

impl ProgressCell {
    fn new() -> Self {
        Self {
            last_progress: Mutex::new(Instant::now()),
            download_interrupted: AtomicBool::new(false),
        }
    }

    /// The last sign of life from the fetch's GET.
    pub(crate) fn last_progress(&self) -> Instant {
        *self.last_progress.lock()
    }

    /// Whether the GET's failure was an interrupted download, which a later
    /// attempt may well complete. Meaningful once the GET has answered.
    pub(crate) fn download_interrupted(&self) -> bool {
        self.download_interrupted.load(Ordering::Acquire)
    }

    fn bump(&self) {
        *self.last_progress.lock() = Instant::now();
    }
}

static CELLS: LazyLock<DashMap<(NodeKey, ClientId), Arc<ProgressCell>>> =
    LazyLock::new(compact_dashmap);

tokio::task_local! {
    /// The cell of the fetch whose GET the current driver task serves.
    static PROGRESS_SCOPE: Arc<ProgressCell>;
}

/// A fetch's registered cell. Dropping it (every exit, including a cancelled or
/// timed-out fetch) removes the map entry.
#[derive(Debug)]
#[must_use = "dropping the registration immediately unregisters the cell"]
pub(crate) struct ProgressRegistration {
    key: (NodeKey, ClientId),
    cell: Arc<ProgressCell>,
}

impl ProgressRegistration {
    /// Register a cell for `client_id`'s GET on `node`, before the GET is sent.
    /// Returns `None` if the id is already registered, which leaves that fetch
    /// reporting nothing rather than disturbing the first. Loud: a second
    /// holder of one (node, client) key means ids are not unique where they
    /// must be.
    pub(crate) fn register(node: NodeKey, client_id: ClientId) -> Option<Self> {
        let registration = Self::try_register(node, client_id);
        debug_assert!(
            registration.is_some(),
            "duplicate progress registration for client {client_id}"
        );
        registration
    }

    /// [`register`](Self::register) without the debug assertion, for the test
    /// that exercises the duplicate case itself.
    fn try_register(node: NodeKey, client_id: ClientId) -> Option<Self> {
        let key = (node, client_id);
        let cell = Arc::new(ProgressCell::new());
        match CELLS.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(_) => {
                tracing::warn!(
                    client = %client_id,
                    "progress cell already registered for this client id; this fetch's \
                     wait will not follow its GET's progress"
                );
                None
            }
            dashmap::mapref::entry::Entry::Vacant(v) => {
                v.insert(cell.clone());
                Some(Self { key, cell })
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
        CELLS.remove_if(&self.key, |_, cell| Arc::ptr_eq(cell, mine));
    }
}

/// Run `driver` with the progress cell of `client_id`'s fetch in scope, if that
/// client is a gateway fetch. Called where a client's GET is started.
pub(crate) async fn with_progress_scope<F: Future>(
    node: NodeKey,
    client_id: ClientId,
    driver: F,
) -> F::Output {
    let cell = CELLS.get(&(node, client_id)).map(|c| c.value().clone());
    match cell {
        Some(cell) => PROGRESS_SCOPE.scope(cell, driver).await,
        None => driver.await,
    }
}

/// Record that the current scope's GET is failing because its download was
/// interrupted. Call before the failure is published, so the waiter sees it
/// with the reply. Does nothing on a task that serves no gateway fetch.
pub(crate) fn note_download_interrupted() {
    PROGRESS_SCOPE
        .try_with(|cell| cell.download_interrupted.store(true, Ordering::Release))
        .ok();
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
mod tests {
    use super::*;
    use std::time::Duration;

    /// A client id no other test uses.
    fn client() -> ClientId {
        ClientId::next()
    }

    /// A node key no other test uses (the map is process-wide and tests share
    /// the process).
    fn node() -> NodeKey {
        static NEXT: AtomicUsize = AtomicUsize::new(1);
        NodeKey::for_test(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    #[tokio::test(start_paused = true)]
    async fn the_cell_advances_only_when_fragments_grow() {
        let (n, id) = (node(), client());
        let reg = ProgressRegistration::register(n, id).unwrap();
        let started = reg.cell().last_progress();
        with_progress_scope(n, id, async {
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
        let (n, id) = (node(), client());
        let reg = ProgressRegistration::register(n, id).unwrap();
        with_progress_scope(n, id, async {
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
        with_progress_scope(node(), client(), async {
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
        let n = node();
        let (a, b) = (client(), client());
        let (reg_a, reg_b) = (
            ProgressRegistration::register(n, a).unwrap(),
            ProgressRegistration::register(n, b).unwrap(),
        );
        let before_a = reg_a.cell().last_progress();
        tokio::time::sleep(Duration::from_millis(5)).await;
        with_progress_scope(n, b, async {
            AssemblyProgress::for_current_scope().unwrap().observe(1);
        })
        .await;
        assert_eq!(reg_a.cell().last_progress(), before_a);
        assert!(reg_b.cell().last_progress() > before_a);
    }

    /// The same client id on two nodes in one process is two different fetches.
    #[tokio::test]
    async fn the_same_client_id_on_another_node_has_its_own_cell() {
        let (n1, n2, id) = (node(), node(), client());
        let reg1 = ProgressRegistration::register(n1, id).unwrap();
        let reg2 = ProgressRegistration::register(n2, id).expect("other node, same id");
        let before = reg1.cell().last_progress();
        tokio::time::sleep(Duration::from_millis(5)).await;
        with_progress_scope(n2, id, async {
            AssemblyProgress::for_current_scope().unwrap().observe(1);
        })
        .await;
        assert_eq!(reg1.cell().last_progress(), before, "node 1 untouched");
        assert!(reg2.cell().last_progress() > before);
        // A third node with that id has no fetch registered, so no scope.
        with_progress_scope(node(), id, async {
            assert!(AssemblyProgress::for_current_scope().is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn dropping_the_registration_removes_the_entry() {
        let (n, id) = (node(), client());
        let first = ProgressRegistration::register(n, id).unwrap();
        assert!(
            ProgressRegistration::try_register(n, id).is_none(),
            "no clobbering"
        );
        assert!(CELLS.contains_key(&(n, id)));
        drop(first);
        assert!(!CELLS.contains_key(&(n, id)), "removed on drop");
        let again = ProgressRegistration::register(n, id).expect("free after drop");
        assert!(CELLS.contains_key(&(n, id)));
        drop(again);
        assert!(!CELLS.contains_key(&(n, id)));
    }
}
