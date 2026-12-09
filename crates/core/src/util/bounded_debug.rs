//! Bounded `Debug` formatting wrappers for payload-bearing types.
//!
//! `freenet-stdlib` types such as `State`, `StateDelta`, `StateSummary`,
//! `Parameters`, `UpdateData`, `RelatedContracts`, `ContractContainer`,
//! `DelegateRequest`, `ClientRequest`, and `HostResponse`, as well as raw
//! `Vec<u8>` / `Bytes` fields, derive `Debug` and print every payload byte as a
//! decimal list (~4.5 log bytes per payload byte). Wrapping them with the
//! helpers below inside custom `Debug` implementations keeps formatted output
//! O(1) in payload size at every log level, by construction.

use std::fmt;

use freenet_stdlib::client_api::{ClientRequest, DelegateRequest, HostResponse};
use freenet_stdlib::prelude::{ContractContainer, RelatedContracts, UpdateData};

use crate::client_events::HostResult;

/// Maximum number of leading payload bytes rendered in hex previews.
const PREVIEW_BYTES: usize = 8;

/// Formats a byte slice as `<N bytes, 0x0102030405060708...>` (or `<0 bytes>`
/// when empty), keeping `Debug` output strictly O(1) regardless of slice size.
pub(crate) struct BytesPreview<'a>(pub(crate) &'a [u8]);

impl fmt::Debug for BytesPreview<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self.0.len();
        if len == 0 {
            return f.write_str("<0 bytes>");
        }
        write!(f, "<{len} bytes, 0x")?;
        for b in self.0.iter().take(PREVIEW_BYTES) {
            write!(f, "{b:02x}")?;
        }
        if len > PREVIEW_BYTES {
            f.write_str("...")?;
        }
        f.write_str(">")
    }
}

/// Formats an `Option<&[u8]>` using [`BytesPreview`].
pub(crate) struct OptBytesPreview<'a>(pub(crate) Option<&'a [u8]>);

impl fmt::Debug for OptBytesPreview<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(bytes) => f.debug_tuple("Some").field(&BytesPreview(bytes)).finish(),
            None => f.write_str("None"),
        }
    }
}

/// Formats a slice/collection count as `<N items>` without printing elements.
pub(crate) struct SliceCount(pub(crate) usize);

impl fmt::Debug for SliceCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} items>", self.0)
    }
}

/// Bounded `Debug` wrapper for [`UpdateData`].
pub(crate) struct UpdateDataSummary<'a, 'b>(pub(crate) &'a UpdateData<'b>);

impl fmt::Debug for UpdateDataSummary<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            UpdateData::State(state) => f
                .debug_tuple("State")
                .field(&BytesPreview(state.as_ref()))
                .finish(),
            UpdateData::Delta(delta) => f
                .debug_tuple("Delta")
                .field(&BytesPreview(delta.as_ref()))
                .finish(),
            UpdateData::StateAndDelta { state, delta } => f
                .debug_struct("StateAndDelta")
                .field("state", &BytesPreview(state.as_ref()))
                .field("delta", &BytesPreview(delta.as_ref()))
                .finish(),
            UpdateData::RelatedState { related_to, state } => f
                .debug_struct("RelatedState")
                .field("related_to", related_to)
                .field("state", &BytesPreview(state.as_ref()))
                .finish(),
            UpdateData::RelatedDelta { related_to, delta } => f
                .debug_struct("RelatedDelta")
                .field("related_to", related_to)
                .field("delta", &BytesPreview(delta.as_ref()))
                .finish(),
            UpdateData::RelatedStateAndDelta {
                related_to,
                state,
                delta,
            } => f
                .debug_struct("RelatedStateAndDelta")
                .field("related_to", related_to)
                .field("state", &BytesPreview(state.as_ref()))
                .field("delta", &BytesPreview(delta.as_ref()))
                .finish(),
            other => write!(f, "UpdateData::Other(<{} bytes>)", other.size()),
        }
    }
}

/// Bounded `Debug` wrapper for [`RelatedContracts`].
pub(crate) struct RelatedContractsSummary<'a>(pub(crate) &'a RelatedContracts<'static>);

impl fmt::Debug for RelatedContractsSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut count = 0usize;
        let mut total_state_bytes = 0usize;
        for (_, state) in self.0.states() {
            count += 1;
            if let Some(s) = state {
                total_state_bytes += s.size();
            }
        }
        f.debug_struct("RelatedContracts")
            .field("count", &count)
            .field("total_state_bytes", &total_state_bytes)
            .finish()
    }
}

/// Bounded `Debug` wrapper for [`ContractContainer`].
///
/// Prints the contract key, WASM byte length, and a bounded preview of its
/// parameters (never full WASM or parameter bytes).
pub(crate) struct ContractContainerSummary<'a>(pub(crate) &'a ContractContainer);

impl fmt::Debug for ContractContainerSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let params = self.0.params();
        f.debug_struct("ContractContainer")
            .field("key", &self.0.key())
            .field("code_bytes", &self.0.data().len())
            .field("params", &BytesPreview(params.as_ref()))
            .finish()
    }
}

/// Bounded `Debug` wrapper for `Option<&ContractContainer>`.
pub(crate) struct OptContractContainerSummary<'a>(pub(crate) Option<&'a ContractContainer>);

impl fmt::Debug for OptContractContainerSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(c) => f
                .debug_tuple("Some")
                .field(&ContractContainerSummary(c))
                .finish(),
            None => f.write_str("None"),
        }
    }
}

/// Bounded `Debug` wrapper for [`ClientRequest`].
///
/// Delegates to `ClientRequest`'s `Display` implementation, which omits state,
/// delta, WASM, parameters, stream chunks, delegate cipher/nonce, and auth
/// tokens.
pub(crate) struct ClientRequestSummary<'a, 'b>(pub(crate) &'a ClientRequest<'b>);

impl fmt::Debug for ClientRequestSummary<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.0, f)
    }
}

/// Bounded `Debug` wrapper for [`HostResponse`].
///
/// Delegates to `HostResponse`'s `Display` implementation, which names the
/// variant and key without dumping state, update data, parameters, delegate
/// messages, or stream chunks.
pub(crate) struct HostResponseSummary<'a>(pub(crate) &'a HostResponse);

impl fmt::Debug for HostResponseSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.0, f)
    }
}

/// Bounded `Debug` wrapper for [`HostResult`] (`Result<HostResponse, ClientError>`).
pub(crate) struct HostResultSummary<'a>(pub(crate) &'a HostResult);

impl fmt::Debug for HostResultSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Ok(resp) => f
                .debug_tuple("Ok")
                .field(&HostResponseSummary(resp))
                .finish(),
            Err(err) => f.debug_tuple("Err").field(err).finish(),
        }
    }
}

/// Bounded `Debug` wrapper for [`DelegateRequest`].
///
/// Never prints delegate WASM bytes, parameter bytes, cipher/nonce secrets, or
/// inbound application message payloads.
pub(crate) struct DelegateRequestSummary<'a, 'b>(pub(crate) &'a DelegateRequest<'b>);

impl fmt::Debug for DelegateRequestSummary<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            DelegateRequest::ApplicationMessages {
                key,
                params,
                inbound,
            } => f
                .debug_struct("ApplicationMessages")
                .field("key", key)
                .field("params", &BytesPreview(params.as_ref()))
                .field("inbound_count", &inbound.len())
                .finish(),
            DelegateRequest::RegisterDelegate { delegate, .. } => f
                .debug_struct("RegisterDelegate")
                .field("key", delegate.key())
                .field("code_bytes", &delegate.code().as_ref().len())
                .field("cipher", &"<redacted>")
                .field("nonce", &"<redacted>")
                .finish(),
            DelegateRequest::UnregisterDelegate(key) => {
                f.debug_tuple("UnregisterDelegate").field(key).finish()
            }
            other => f
                .debug_struct("DelegateRequest::Other")
                .field("key", other.key())
                .finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use freenet_stdlib::client_api::{ContractRequest, ContractResponse};
    use freenet_stdlib::prelude::{
        CodeHash, ContractCode, ContractInstanceId, ContractKey, ContractWasmAPIVersion,
        Parameters, State, StateDelta, StateSummary, WrappedContract, WrappedState,
    };

    const BIG_LEN: usize = 256 * 1024;
    const MAX_BOUNDED_LEN: usize = 1_024;

    fn big_bytes(byte: u8) -> Vec<u8> {
        vec![byte; BIG_LEN]
    }

    fn test_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([1u8; 32]), CodeHash::new([2u8; 32]))
    }

    fn big_contract() -> ContractContainer {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(big_bytes(0xAA))),
            Parameters::from(big_bytes(0xBB)),
        )))
    }

    fn big_related() -> RelatedContracts<'static> {
        let mut map = std::collections::HashMap::new();
        map.insert(
            ContractInstanceId::new([9u8; 32]),
            Some(State::from(big_bytes(0xCC))),
        );
        RelatedContracts::from(map)
    }

    fn assert_bounded(label: &str, rendered: &str) {
        assert!(
            rendered.len() < MAX_BOUNDED_LEN,
            "{label} formatted to {} bytes (limit {MAX_BOUNDED_LEN}): payload leaked",
            rendered.len()
        );
    }

    #[test]
    fn bytes_preview_handles_empty_short_and_large() {
        assert_eq!(format!("{:?}", BytesPreview(&[])), "<0 bytes>");
        assert_eq!(
            format!("{:?}", BytesPreview(&[0xDE, 0xAD, 0xBE, 0xEF])),
            "<4 bytes, 0xdeadbeef>"
        );
        let big = big_bytes(0xAB);
        let rendered = format!("{:?}", BytesPreview(&big));
        assert_eq!(
            rendered,
            format!("<{BIG_LEN} bytes, 0xabababababababab...>")
        );
    }

    #[test]
    fn net_message_debug_and_display_are_bounded() {
        use crate::message::{
            DeltaOrFullState, InterestMessage, NeighborHostingMessage, NetMessage, NetMessageV1,
            SummariesEmitter, SummaryEntry, Transaction,
        };
        use crate::operations::get::{GetMsg, GetMsgResult};
        use crate::operations::put::PutMsg;
        use crate::operations::update::UpdateMsg;

        let key = test_key();

        let resync = NetMessage::V1(NetMessageV1::InterestSync {
            message: InterestMessage::ResyncResponse {
                key,
                state_bytes: big_bytes(0x11),
                summary_bytes: big_bytes(0x22),
            },
        });
        assert_bounded(
            "NetMessage InterestSync Resync Display",
            &format!("{resync}"),
        );
        assert_bounded(
            "NetMessage InterestSync Resync Debug",
            &format!("{resync:?}"),
        );

        let summaries = NetMessage::V1(NetMessageV1::InterestSync {
            message: InterestMessage::Summaries {
                entries: vec![SummaryEntry {
                    hash: 42,
                    summary_bytes: Some(big_bytes(0x33)),
                }],
                emitter: SummariesEmitter::Notification,
            },
        });
        assert_bounded(
            "NetMessage InterestSync Summaries Display",
            &format!("{summaries}"),
        );
        assert_bounded(
            "NetMessage InterestSync Summaries Debug",
            &format!("{summaries:?}"),
        );

        let hosting = NetMessage::V1(NetMessageV1::NeighborHosting {
            message: NeighborHostingMessage::HostingStateResponse {
                contracts: (0..2_000u32)
                    .map(|i| {
                        let mut b = [0u8; 32];
                        b[..4].copy_from_slice(&i.to_le_bytes());
                        ContractInstanceId::new(b)
                    })
                    .collect(),
            },
        });
        assert_bounded("NetMessage NeighborHosting Display", &format!("{hosting}"));
        assert_bounded("NetMessage NeighborHosting Debug", &format!("{hosting:?}"));

        let put_req = NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
            id: Transaction::new::<PutMsg>(),
            contract: big_contract(),
            related_contracts: big_related(),
            value: WrappedState::new(big_bytes(0x44)),
            htl: 5,
            skip_list: Default::default(),
        }));
        assert_bounded("NetMessage PutMsg::Request Debug", &format!("{put_req:?}"));

        let put_probe = NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse {
            id: Transaction::new::<PutMsg>(),
            key,
            holder_found: true,
            hop_count: 1,
            holder_summary: Some(StateSummary::from(big_bytes(0x45))),
            reverse_delta: Some(StateDelta::from(big_bytes(0x46))),
        }));
        assert_bounded(
            "NetMessage PutMsg::ProbeResponse Debug",
            &format!("{put_probe:?}"),
        );

        let get_code = NetMessage::V1(NetMessageV1::Get(GetMsg::CodeResponse {
            id: Transaction::new::<GetMsg>(),
            code_hash: CodeHash::new([3u8; 32]),
            code: Some(big_bytes(0x55)),
        }));
        assert_bounded(
            "NetMessage GetMsg::CodeResponse Debug",
            &format!("{get_code:?}"),
        );

        let get_resp = NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
            id: Transaction::new::<GetMsg>(),
            instance_id: *key.id(),
            result: GetMsgResult::Found {
                key,
                value: crate::contract::StoreResponse {
                    state: Some(WrappedState::new(big_bytes(0x56))),
                    contract: Some(big_contract()),
                },
            },
            hop_count: 1,
        }));
        assert_bounded(
            "NetMessage GetMsg::Response Debug",
            &format!("{get_resp:?}"),
        );

        let upd_bcast = NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastTo {
            id: Transaction::new::<UpdateMsg>(),
            key,
            payload: DeltaOrFullState::FullState(big_bytes(0x66)),
            sender_summary_bytes: big_bytes(0x67),
        }));
        assert_bounded(
            "NetMessage UpdateMsg::BroadcastTo Debug",
            &format!("{upd_bcast:?}"),
        );
    }

    #[test]
    fn handler_and_server_types_debug_are_bounded() {
        use crate::client_events::ClientId;
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use crate::server::{ClientConnection, HostCallbackResult};

        let key = test_key();

        let store_resp = StoreResponse {
            state: Some(WrappedState::new(big_bytes(0x71))),
            contract: Some(big_contract()),
        };
        assert_bounded("StoreResponse Debug", &format!("{store_resp:?}"));

        let upd_ev = ContractHandlerEvent::UpdateQuery {
            key,
            data: UpdateData::State(State::from(big_bytes(0x72))),
            related_contracts: big_related(),
        };
        assert_bounded(
            "ContractHandlerEvent::UpdateQuery Debug",
            &format!("{upd_ev:?}"),
        );

        let delta_ev = ContractHandlerEvent::GetDeltaResponse {
            key,
            delta: Ok(StateDelta::from(big_bytes(0x73))),
        };
        assert_bounded(
            "ContractHandlerEvent::GetDeltaResponse Debug",
            &format!("{delta_ev:?}"),
        );

        let export_ev = ContractHandlerEvent::ExportUserSecretsResponse(Ok(big_bytes(0x74)));
        assert_bounded(
            "ContractHandlerEvent::ExportUserSecretsResponse Debug",
            &format!("{export_ev:?}"),
        );

        let host_cb = HostCallbackResult::Result {
            id: ClientId::next(),
            result: Ok(HostResponse::ContractResponse(
                ContractResponse::UpdateNotification {
                    key,
                    update: UpdateData::State(State::from(big_bytes(0x75))),
                },
            )),
            delegate_origin: None,
        };
        assert_bounded("HostCallbackResult::Result Debug", &format!("{host_cb:?}"));

        let client_conn = ClientConnection::Request {
            client_id: ClientId::next(),
            req: Box::new(ClientRequest::ContractOp(ContractRequest::Update {
                key,
                data: UpdateData::State(State::from(big_bytes(0x76))),
            })),
            auth_token: None,
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            api_version: crate::server::ApiVersion::V1,
        };
        assert_bounded(
            "ClientConnection::Request Debug",
            &format!("{client_conn:?}"),
        );

        let delegate_code = freenet_stdlib::prelude::DelegateCode::from(big_bytes(0x77));
        let delegate = freenet_stdlib::prelude::Delegate::from((
            &delegate_code,
            &Parameters::from(big_bytes(0x78)),
        ));
        let delegate_container = freenet_stdlib::prelude::DelegateContainer::Wasm(
            freenet_stdlib::prelude::DelegateWasmAPIVersion::V1(delegate.into_owned()),
        );
        let delegate_ev = ContractHandlerEvent::DelegateRequest {
            req: DelegateRequest::RegisterDelegate {
                delegate: delegate_container,
                cipher: [0x5A; 32],
                nonce: [0xA5; 24],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        };
        let rendered_delegate = format!("{delegate_ev:?}");
        assert_bounded(
            "ContractHandlerEvent::DelegateRequest Debug",
            &rendered_delegate,
        );
        assert!(
            rendered_delegate.contains("<redacted>"),
            "cipher/nonce must be redacted: {rendered_delegate}"
        );
        assert!(
            !rendered_delegate.contains("90, 90, 90"),
            "cipher bytes leaked into Debug: {rendered_delegate}"
        );
    }

    #[test]
    fn streaming_and_transport_types_debug_are_bounded() {
        use crate::operations::get::GetCodeHashStreamingPayload;
        use crate::operations::put::PutStreamingPayload;
        use crate::operations::update::{BroadcastStreamingPayload, UpdateStreamingPayload};
        use crate::transport::demux::QuicDatagram;

        let key = test_key();

        let put_stream = PutStreamingPayload {
            contract: big_contract(),
            related_contracts: big_related(),
            value: WrappedState::new(big_bytes(0x81)),
        };
        assert_bounded("PutStreamingPayload Debug", &format!("{put_stream:?}"));

        let get_stream = GetCodeHashStreamingPayload {
            key,
            state: WrappedState::new(big_bytes(0x82)),
            params: Parameters::from(big_bytes(0x83)),
        };
        assert_bounded(
            "GetCodeHashStreamingPayload Debug",
            &format!("{get_stream:?}"),
        );

        let upd_stream = UpdateStreamingPayload {
            related_contracts: big_related(),
            value: WrappedState::new(big_bytes(0x84)),
        };
        assert_bounded("UpdateStreamingPayload Debug", &format!("{upd_stream:?}"));

        let bcast_stream = BroadcastStreamingPayload {
            state_bytes: big_bytes(0x85),
            sender_summary_bytes: big_bytes(0x86),
        };
        assert_bounded(
            "BroadcastStreamingPayload Debug",
            &format!("{bcast_stream:?}"),
        );

        let dgram = QuicDatagram {
            bytes: big_bytes(0x87),
            from: "127.0.0.1:12345".parse().unwrap(),
            joiner_slot: false,
        };
        assert_bounded("QuicDatagram Debug", &format!("{dgram:?}"));
    }
}
