//! A disconnected client leaves no subscription behind in `freenet local`.
//!
//! Local mode has no contract-handling loop: `node::serve_local_clients` calls
//! a standalone `Executor` directly, so nothing the network node does on a
//! `Disconnect` happens there unless that loop does it. These tests drive the
//! real loop and a real executor.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use freenet_stdlib::client_api::{
    ClientError, ClientRequest, ContractRequest, ContractResponse, ErrorKind, HostResponse,
};
use freenet_stdlib::prelude::*;
use futures::FutureExt;
use futures::future::BoxFuture;

use super::unregister_tests::fixture;
use crate::client_events::{ClientEventsProxy, ClientId, HostIncomingMsg, OpenRequest};
use crate::contract::executor::{Executor, SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE};
use crate::wasm_runtime::Runtime;

/// Yields the queued requests in order, then fails, which ends the loop.
struct ScriptedClients {
    requests: VecDeque<OpenRequest<'static>>,
    responses: Vec<Result<HostResponse, ClientError>>,
}

impl ClientEventsProxy for ScriptedClients {
    fn recv(&mut self) -> BoxFuture<'_, HostIncomingMsg> {
        let next = self.requests.pop_front();
        async move { next.ok_or_else(|| ErrorKind::ChannelClosed.into()) }.boxed()
    }

    fn send(
        &mut self,
        _id: ClientId,
        response: Result<HostResponse, ClientError>,
    ) -> BoxFuture<'_, Result<(), ClientError>> {
        self.responses.push(response);
        async { Ok(()) }.boxed()
    }
}

/// A proxy whose clients never say anything.
struct NoClients;

impl ClientEventsProxy for NoClients {
    fn recv(&mut self) -> BoxFuture<'_, HostIncomingMsg> {
        std::future::pending().boxed()
    }

    fn send(
        &mut self,
        id: ClientId,
        _response: Result<HostResponse, ClientError>,
    ) -> BoxFuture<'_, Result<(), ClientError>> {
        panic!("client {id} did not come from this proxy")
    }
}

/// Run `requests` through local mode's request loop and return the answers,
/// all of which must be successes.
async fn run_locally(
    executor: &mut Executor<Runtime>,
    requests: Vec<OpenRequest<'static>>,
) -> Vec<HostResponse> {
    let mut clients = ScriptedClients {
        requests: requests.into(),
        responses: Vec::new(),
    };
    crate::node::serve_local_clients(executor, &mut NoClients, &mut clients)
        .await
        .expect_err("the loop ends when the scripted clients run out");
    assert!(clients.requests.is_empty(), "the loop stopped early");
    clients
        .responses
        .into_iter()
        .map(|response| response.expect("request must succeed"))
        .collect()
}

fn op(client: ClientId, request: ContractRequest<'static>) -> OpenRequest<'static> {
    OpenRequest::new(client, Box::new(ClientRequest::ContractOp(request)))
}

fn contract(params: u8) -> ContractContainer {
    // Build once so parallel tests cannot replace the WASM file while another reads it.
    static CODE: std::sync::LazyLock<Vec<u8>> = std::sync::LazyLock::new(|| {
        crate::wasm_runtime::tests::get_test_module_release("test_contract_mock_aligned")
            .expect("build the test contract")
    });
    ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
        Arc::new(ContractCode::from(CODE.clone())),
        Parameters::from(vec![params]),
    )))
}

/// The clients the executor holds a notification channel and a summary for,
/// per contract, and every client's subscription count.
fn assert_only_subscriber(
    executor: &Executor<Runtime>,
    client: ClientId,
    contracts: &[ContractKey],
    when: &str,
) {
    let expected: HashMap<ContractInstanceId, HashSet<ClientId>> = contracts
        .iter()
        .map(|key| (*key.id(), HashSet::from([client])))
        .collect();
    let channels: HashMap<_, HashSet<_>> = executor
        .update_notifications
        .iter()
        .map(|(id, subs)| (*id, subs.iter().map(|sub| sub.client_id).collect()))
        .collect();
    let summaries: HashMap<_, HashSet<_>> = executor
        .subscriber_summaries
        .iter()
        .map(|(id, subs)| (*id, subs.keys().copied().collect()))
        .collect();
    assert_eq!(channels, expected, "{when}: notification channels");
    assert_eq!(summaries, expected, "{when}: summaries");
    assert_eq!(
        executor.client_subscription_counts,
        HashMap::from([(client, contracts.len())]),
        "{when}: per-client counts"
    );
}

/// Regression for #6070, reported against `freenet local`: a page being
/// reloaded is a new client each time, and local mode ignored the `Disconnect`
/// of the old one. It stayed subscribed until an update failed to reach it, or
/// for good on a contract that is never updated, using up that contract's
/// `MAX_SUBSCRIBERS_PER_CONTRACT` slots.
///
/// One client stays connected throughout. It proves that subscriptions are
/// registered at all, and must keep its own.
///
/// FALSIFY by dropping the `remove_client` call from the `Disconnect` arm of
/// `serve_local_clients`: every client that left is still subscribed.
#[tokio::test(flavor = "multi_thread")]
async fn clients_that_disconnect_in_local_mode_leave_no_subscriptions() {
    const RECONNECTS: usize = 16;

    let updated = contract(1);
    let never_updated = contract(2);
    let keys = [updated.key(), never_updated.key()];
    let mut f = fixture().await;

    let staying = ClientId::next();
    let mut requests = Vec::new();
    for contract in [&updated, &never_updated] {
        requests.push(op(
            staying,
            ContractRequest::Put {
                contract: contract.clone(),
                state: WrappedState::new(vec![0]),
                related_contracts: RelatedContracts::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
        ));
    }
    // Receivers are kept until the end: a client is removed because it
    // disconnected, not because its channel was found closed.
    let mut receivers = Vec::new();
    let mut subscribe = |requests: &mut Vec<OpenRequest<'static>>, client| {
        for key in &keys {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            receivers.push((client, *key, rx));
            requests.push(
                op(
                    client,
                    ContractRequest::Subscribe {
                        key: *key.id(),
                        summary: None,
                    },
                )
                .with_notification(tx),
            );
        }
    };
    subscribe(&mut requests, staying);
    for _ in 0..RECONNECTS {
        let client = ClientId::next();
        subscribe(&mut requests, client);
        requests.push(OpenRequest::new(
            client,
            Box::new(ClientRequest::Disconnect { cause: None }),
        ));
    }

    let responses = run_locally(&mut f.executor, requests).await;
    assert_eq!(
        responses
            .iter()
            .filter(|r| matches!(
                r,
                HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                    subscribed: true,
                    ..
                })
            ))
            .count(),
        keys.len() * (RECONNECTS + 1),
        "every subscribe must succeed: {responses:?}"
    );
    assert_only_subscriber(&f.executor, staying, &keys, "after the reconnects");

    // The next update reaches the client that stayed, and only that one.
    let update = op(
        staying,
        ContractRequest::Update {
            key: updated.key(),
            data: UpdateData::State(State::from(vec![1])),
        },
    );
    run_locally(&mut f.executor, vec![update]).await;
    for (client, key, rx) in &mut receivers {
        assert_eq!(
            rx.try_recv().is_ok(),
            *client == staying && *key == updated.key(),
            "client {client}, contract {key}: wrong notification"
        );
    }
    assert_only_subscriber(&f.executor, staying, &keys, "after an update");

    // When the last client leaves, nothing at all remains.
    let disconnect = OpenRequest::new(staying, Box::new(ClientRequest::Disconnect { cause: None }));
    run_locally(&mut f.executor, vec![disconnect]).await;
    assert!(f.executor.update_notifications.is_empty());
    assert!(f.executor.subscriber_summaries.is_empty());
    assert!(f.executor.client_subscription_counts.is_empty());
}

/// Local mode (`serve_local_clients`) forwards `OpenRequest::user_context`'s
/// `UserId` into `Executor::register_contract_notifier`, while tokenless
/// requests record `user: None`.
#[tokio::test(flavor = "multi_thread")]
async fn serve_local_clients_forwards_hosted_user_to_executor() {
    let c = contract(9);
    let key = c.key();
    let mut f = fixture().await;

    let putter = ClientId::next();
    let hosted_client = ClientId::next();
    let local_client = ClientId::next();
    let user_ctx = crate::wasm_runtime::UserSecretContext::from_token(b"local-mode-hosted-user");
    let expected_user = *user_ctx.user_id();

    let (hosted_tx, _hosted_rx) =
        tokio::sync::mpsc::channel(crate::contract::executor::SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (local_tx, _local_rx) =
        tokio::sync::mpsc::channel(crate::contract::executor::SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);

    let requests = vec![
        op(
            putter,
            ContractRequest::Put {
                contract: c,
                state: WrappedState::new(vec![0]),
                related_contracts: RelatedContracts::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
        ),
        op(
            hosted_client,
            ContractRequest::Subscribe {
                key: *key.id(),
                summary: None,
            },
        )
        .with_notification(hosted_tx)
        .with_user_context(Some(user_ctx)),
        op(
            local_client,
            ContractRequest::Subscribe {
                key: *key.id(),
                summary: None,
            },
        )
        .with_notification(local_tx),
    ];

    run_locally(&mut f.executor, requests).await;

    let entries = f
        .executor
        .update_notifications
        .get(key.id())
        .expect("contract must have subscribers");
    let hosted_entry = entries
        .iter()
        .find(|e| e.client_id == hosted_client)
        .expect("hosted client registered");
    assert_eq!(
        hosted_entry.user,
        Some(expected_user),
        "serve_local_clients must forward hosted UserId into SubscriberEntry"
    );
    let local_entry = entries
        .iter()
        .find(|e| e.client_id == local_client)
        .expect("local client registered");
    assert_eq!(
        local_entry.user, None,
        "tokenless request in serve_local_clients must record user: None"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn local_get_and_put_subscribe_to_the_next_update() {
    let mut f = fixture().await;
    let c = contract(3);
    let key = c.key();
    let writer = ClientId::next();
    let reader = ClientId::next();
    let (put_tx, mut put_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (get_tx, mut get_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let put = ContractRequest::Put {
        contract: c,
        state: WrappedState::new(vec![0]),
        related_contracts: RelatedContracts::default(),
        subscribe: true,
        blocking_subscribe: true,
    };
    let get = ContractRequest::Get {
        key: *key.id(),
        return_contract_code: false,
        subscribe: true,
        blocking_subscribe: false,
    };
    let update = ContractRequest::Update {
        key,
        data: UpdateData::State(State::from(vec![1])),
    };
    let requests = vec![
        op(writer, put).with_notification(put_tx),
        op(reader, get).with_notification(get_tx),
        op(ClientId::next(), update),
    ];
    run_locally(&mut f.executor, requests).await;
    for rx in [&mut put_rx, &mut get_rx] {
        let notification = rx.try_recv().expect("receive the next update");
        assert!(matches!(
            notification.as_result(),
            Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                update: UpdateData::State(state), ..
            })) if state.as_ref() == [1]
        ));
    }

    let unsubscribe = ContractRequest::Unsubscribe { key: *key.id() };
    let replies = run_locally(&mut f.executor, vec![op(reader, unsubscribe)]).await;
    assert!(matches!(
        replies.as_slice(),
        [HostResponse::ContractResponse(
            ContractResponse::UnsubscribeResponse {
                was_subscribed: true,
                ..
            }
        )]
    ));
    assert_only_subscriber(&f.executor, writer, &[key], "after reader unsubscribes");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(subscriber_logs)]
async fn local_subscription_limits_apply_before_put() {
    use crate::contract::executor::MAX_SUBSCRIPTIONS_PER_CLIENT;
    use freenet_stdlib::client_api::{ContractError, RequestError};

    let mut f = fixture().await;
    let c = contract(4);
    let key = c.key();
    let client = ClientId::next();
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let put = |subscribe| ContractRequest::Put {
        contract: c.clone(),
        state: WrappedState::new(vec![0]),
        related_contracts: RelatedContracts::default(),
        subscribe,
        blocking_subscribe: false,
    };
    let get = ContractRequest::Get {
        key: *key.id(),
        return_contract_code: false,
        subscribe: true,
        blocking_subscribe: false,
    };
    let executor = &mut f.executor;
    executor
        .client_subscription_counts
        .insert(client, MAX_SUBSCRIPTIONS_PER_CLIENT);
    let error = executor
        .contract_requests(put(true), client, Some(tx.clone()), None)
        .await
        .expect_err("reject the subscription before storing the contract");
    assert!(matches!(
        error.unwrap_request(),
        RequestError::ContractError(ContractError::Subscribe { key: refused, .. })
            if refused == key && refused.code_hash() == key.code_hash()
    ));
    executor.client_subscription_counts.clear();
    executor
        .contract_requests(get.clone(), client, Some(tx.clone()), None)
        .await
        .expect_err("a refused PUT must leave no state");
    assert!(executor.update_notifications.is_empty());

    // A caller can supply a channel without opting in. HTTP can do the reverse.
    run_locally(
        executor,
        vec![
            op(client, put(false)).with_notification(tx.clone()),
            op(client, get),
        ],
    )
    .await;
    assert!(executor.update_notifications.is_empty());

    // A repeat PUT can refresh the channel but must keep the original owner.
    let user = crate::wasm_runtime::UserSecretContext::from_token(b"first");
    let owner = *user.user_id();
    let (fresh, _fresh_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let replies = run_locally(
        executor,
        vec![
            op(client, put(true))
                .with_notification(tx)
                .with_user_context(Some(user)),
            op(client, put(true)).with_notification(fresh.clone()),
        ],
    )
    .await;
    assert!(matches!(
        replies.last(),
        Some(HostResponse::ContractResponse(
            ContractResponse::UpdateResponse { .. }
        ))
    ));
    assert_only_subscriber(executor, client, &[key], "after repeated PUTs");
    let entry = &executor.update_notifications[key.id()][0];
    assert_eq!(entry.user, Some(owner));
    assert!(entry.sender.same_channel(&fresh));
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(subscriber_logs)]
async fn local_get_at_subscription_limit_only_rejects_subscribed_reads() {
    use crate::contract::executor::MAX_SUBSCRIPTIONS_PER_CLIENT;
    use freenet_stdlib::client_api::{ContractError, RequestError};

    let mut f = fixture().await;
    let contract = contract(5);
    let key = contract.key();
    let put = ContractRequest::Put {
        contract,
        state: WrappedState::new(vec![1]),
        related_contracts: RelatedContracts::default(),
        subscribe: false,
        blocking_subscribe: false,
    };
    let executor = &mut f.executor;
    run_locally(executor, vec![op(ClientId::next(), put)]).await;

    let client = ClientId::next();
    executor
        .client_subscription_counts
        .insert(client, MAX_SUBSCRIPTIONS_PER_CLIENT);
    let get = |subscribe| ContractRequest::Get {
        key: *key.id(),
        return_contract_code: false,
        subscribe,
        blocking_subscribe: false,
    };
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let error = executor
        .contract_requests(get(true), client, Some(tx), None)
        .await
        .expect_err("a subscribed GET must report the subscription limit");
    assert!(matches!(
        error.unwrap_request(),
        RequestError::ContractError(ContractError::Subscribe { key: refused, .. })
            if refused == key && refused.code_hash() == key.code_hash()
    ));
    assert!(executor.update_notifications.is_empty());
    assert!(executor.subscriber_summaries.is_empty());
    assert_eq!(
        executor.client_subscription_counts[&client],
        MAX_SUBSCRIPTIONS_PER_CLIENT
    );

    let replies = run_locally(executor, vec![op(client, get(false))]).await;
    assert!(matches!(
        replies.as_slice(),
        [HostResponse::ContractResponse(ContractResponse::GetResponse { state, .. })]
            if state.as_ref() == [1]
    ));
}
