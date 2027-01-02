//! A client request's claim on the subscription it registered.
//!
//! A Subscribe, or a GET or PUT with `subscribe: true`, registers its client's
//! listener before it runs, so that no update is missed. The registration takes
//! one of the client's and one of the contract's subscription slots. If the
//! request then fails, its client is told so and holds no subscription, so the
//! slots must be given back then, not when the client disconnects.

use std::sync::Arc;
use std::time::Duration;

use freenet_stdlib::prelude::ContractInstanceId;

use super::{ClientId, lock_subscription_change, remove_client_subscription};
use crate::config::GlobalExecutor;
use crate::node::OpManager;
use crate::ring::SubscribeAttemptId;

/// How long a failed request waits for its slots to be given back before its
/// client is told, so that a client at its limit can retry at once. Normally
/// this takes one short contract-handler event. A busy handler must not hold up
/// the error, and the removal goes on without the request.
const REMOVAL_WAIT: Duration = Duration::from_secs(5);

/// Held by a request from registration until its outcome is known, then given
/// to [`Self::settle`]. Dropping it unsettled (the request could not be
/// started, or its driver panicked) counts as a failure.
///
/// A failure removes the subscription only if no other request of the client has
/// established it and none is still trying: a failed repeat of a Subscribe that
/// worked leaves it in place.
#[must_use = "dropping an attempt removes the subscription it registered"]
pub(crate) struct ClientSubscribeAttempt {
    op_manager: Arc<OpManager>,
    contract: ContractInstanceId,
    client_id: ClientId,
    /// `None` once settled, or if the client was already subscribed.
    id: Option<SubscribeAttemptId>,
}

impl ClientSubscribeAttempt {
    pub(crate) fn new(
        op_manager: Arc<OpManager>,
        contract: ContractInstanceId,
        client_id: ClientId,
        id: Option<SubscribeAttemptId>,
    ) -> Self {
        Self {
            op_manager,
            contract,
            client_id,
            id,
        }
    }

    /// Record the request's outcome. Call it before publishing the result.
    ///
    /// Must not be awaited while holding the client's subscription-change lock
    /// for the contract: the removal takes it.
    pub(crate) async fn settle(mut self, succeeded: bool) {
        if succeeded {
            if let Some(id) = self.id.take() {
                self.op_manager.ring.establish_client_subscription(
                    &self.contract,
                    self.client_id,
                    id,
                );
            }
        } else if let Some(removal) = self.spawn_removal() {
            if tokio::time::timeout(REMOVAL_WAIT, removal).await.is_err() {
                tracing::debug!(
                    client_id = %self.client_id,
                    contract = %self.contract,
                    "Still removing a failed request's subscription; answering the client first"
                );
            }
        }
    }

    /// Runs as its own task so that it completes even if the request is
    /// cancelled, and so that `Drop` can start it.
    fn spawn_removal(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let id = self.id.take()?;
        let op_manager = self.op_manager.clone();
        let (contract, client_id) = (self.contract, self.client_id);
        Some(GlobalExecutor::spawn(async move {
            let _subscription_change = lock_subscription_change(client_id, contract).await;
            if !op_manager
                .ring
                .abandon_subscribe_attempt(&contract, client_id, id)
            {
                return;
            }
            match remove_client_subscription(&op_manager, contract, client_id).await {
                Ok(_) => tracing::debug!(
                    %client_id,
                    %contract,
                    "Removed the subscription of a request that failed"
                ),
                // The client still counts as subscribed without an established
                // subscription, so its next failed request, an Unsubscribe or
                // its disconnect removes it.
                Err(reason) => tracing::warn!(
                    %client_id,
                    %contract,
                    reason,
                    "Could not remove the subscription of a request that failed"
                ),
            }
        }))
    }
}

impl Drop for ClientSubscribeAttempt {
    fn drop(&mut self) {
        // No runtime means the node is going away, and its subscriptions too.
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.spawn_removal());
        }
    }
}
