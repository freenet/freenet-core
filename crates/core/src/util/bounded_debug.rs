//! Bounded `Debug` formatting wrappers for payload-bearing types.
//!
//! `freenet-stdlib` types such as `State`, `StateDelta`, `StateSummary`,
//! `Parameters`, `UpdateData`, `RelatedContracts`, `ContractContainer`,
//! `DelegateRequest`, `ClientRequest`, and `HostResponse`, as well as raw
//! `Vec<u8>` / `Bytes` fields, derive `Debug` and print every payload byte as a
//! decimal list (~4.5 log bytes per payload byte). Wrapping them with the
//! helpers below inside custom `Debug` implementations keeps formatted output
//! O(1) in payload size at every log level, by construction.
//!
//! Note: `freenet-stdlib`'s `Display` for `ClientRequest` formats
//! `ClientRequest::NodeQueries(query)` via `{:?}`, which prints
//! `NodeDiagnosticsConfig::contract_keys` verbatim. Callers logging a
//! `ClientRequest` must format it through [`ClientRequestSummary`] rather than
//! `%req`.

use std::borrow::Cow;
use std::fmt;

use freenet_stdlib::client_api::{
    ClientRequest, ContractError as StdContractError, DelegateError as StdDelegateError,
    DelegateRequest, HostResponse, NodeDiagnosticsConfig, NodeQuery, RequestError,
};
use freenet_stdlib::prelude::{
    ContractContainer, ContractWasmAPIVersion, RelatedContracts, UpdateData,
};

use crate::client_events::HostResult;

/// Maximum number of leading payload bytes rendered in hex previews.
const HEX_PREVIEW_LEN: usize = 8;

/// Maximum number of characters rendered before truncating arbitrary wire/error strings.
const PREVIEW_CHARS: usize = 256;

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
        for b in self.0.iter().take(HEX_PREVIEW_LEN) {
            write!(f, "{b:02x}")?;
        }
        if len > HEX_PREVIEW_LEN {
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

/// Formats an arbitrary string with a bounded character prefix so wire-supplied
/// or guest-supplied strings cannot produce unbounded log lines.
pub(crate) struct StrPreview<'a>(pub(crate) &'a str);

impl StrPreview<'_> {
    fn write_bounded(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.char_indices().nth(PREVIEW_CHARS) {
            None => f.write_str(self.0),
            Some((byte_idx, _)) => {
                write!(f, "{}... (<{} bytes>)", &self.0[..byte_idx], self.0.len())
            }
        }
    }
}

impl fmt::Display for StrPreview<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_bounded(f)
    }
}

impl fmt::Debug for StrPreview<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.char_indices().nth(PREVIEW_CHARS) {
            None => fmt::Debug::fmt(self.0, f),
            Some((byte_idx, _)) => {
                write!(f, "{:?}... (<{} bytes>)", &self.0[..byte_idx], self.0.len())
            }
        }
    }
}

/// Streams any `Display` value into `Formatter` without heap allocation,
/// stopping output after `PREVIEW_CHARS` characters while counting total bytes
/// and appending `... (<N bytes>)` when truncated.
pub(crate) struct DisplayPreview<'a, T: fmt::Display + ?Sized>(pub(crate) &'a T);

struct BoundedWriter<'a, 'b> {
    out: &'a mut fmt::Formatter<'b>,
    chars_written: usize,
    total_bytes: usize,
    truncated: bool,
}

impl fmt::Write for BoundedWriter<'_, '_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.total_bytes = self.total_bytes.saturating_add(s.len());
        if self.truncated {
            return Ok(());
        }
        let remaining = PREVIEW_CHARS - self.chars_written;
        if remaining == 0 {
            if !s.is_empty() {
                self.truncated = true;
            }
            return Ok(());
        }
        match s.char_indices().nth(remaining) {
            None => {
                self.out.write_str(s)?;
                self.chars_written += s.chars().count();
            }
            Some((byte_idx, _)) => {
                self.out.write_str(&s[..byte_idx])?;
                self.chars_written = PREVIEW_CHARS;
                self.truncated = true;
            }
        }
        Ok(())
    }
}

impl<T: fmt::Display + ?Sized> fmt::Display for DisplayPreview<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut writer = BoundedWriter {
            out: f,
            chars_written: 0,
            total_bytes: 0,
            truncated: false,
        };
        fmt::write(&mut writer, format_args!("{}", self.0))?;
        let (truncated, total_bytes) = (writer.truncated, writer.total_bytes);
        if truncated {
            write!(f, "... (<{total_bytes} bytes>)")?;
        }
        Ok(())
    }
}

impl<T: fmt::Display + ?Sized> fmt::Debug for DisplayPreview<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Bounded `Debug` wrapper for [`NodeQuery`].
pub(crate) struct NodeQuerySummary<'a>(pub(crate) &'a NodeQuery);

impl fmt::Debug for NodeQuerySummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            NodeQuery::ConnectedPeers => f.write_str("ConnectedPeers"),
            NodeQuery::SubscriptionInfo => f.write_str("SubscriptionInfo"),
            NodeQuery::NodeDiagnostics { config } => f
                .debug_struct("NodeDiagnostics")
                .field("config", &NodeDiagnosticsConfigSummary(config))
                .finish(),
            NodeQuery::NeighborHostingInfo => f.write_str("NeighborHostingInfo"),
        }
    }
}

/// Structured, bounded `Debug` wrapper for [`RequestError`].
///
/// Preserves variant names and full [`freenet_stdlib::prelude::ContractKey`]
/// `Debug` output (including `CodeHash`), while bounding `cause` strings via
/// [`StrPreview`] and formatting `SecretsId` via base58 `Display` rather than
/// raw key bytes.
pub(crate) struct RequestErrorSummary<'a>(pub(crate) &'a RequestError);

struct ContractErrorSummary<'a>(&'a StdContractError);

impl fmt::Debug for ContractErrorSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            StdContractError::Get { key, cause } => f
                .debug_struct("Get")
                .field("key", key)
                .field("cause", &StrPreview(cause))
                .finish(),
            StdContractError::Put { key, cause } => f
                .debug_struct("Put")
                .field("key", key)
                .field("cause", &StrPreview(cause))
                .finish(),
            StdContractError::Update { key, cause } => f
                .debug_struct("Update")
                .field("key", key)
                .field("cause", &StrPreview(cause))
                .finish(),
            StdContractError::Subscribe { key, cause } => f
                .debug_struct("Subscribe")
                .field("key", key)
                .field("cause", &StrPreview(cause))
                .finish(),
            StdContractError::ContractStackOverflow { key } => f
                .debug_struct("ContractStackOverflow")
                .field("key", key)
                .finish(),
            StdContractError::MissingRelated { key } => {
                f.debug_struct("MissingRelated").field("key", key).finish()
            }
            StdContractError::MissingContract { key } => {
                f.debug_struct("MissingContract").field("key", key).finish()
            }
            other => fmt::Debug::fmt(&DisplayPreview(other), f),
        }
    }
}

struct DelegateErrorSummary<'a>(&'a StdDelegateError);

impl fmt::Debug for DelegateErrorSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            StdDelegateError::RegisterError(key) => {
                f.debug_tuple("RegisterError").field(key).finish()
            }
            StdDelegateError::ExecutionError(cause) => f
                .debug_tuple("ExecutionError")
                .field(&StrPreview(cause))
                .finish(),
            StdDelegateError::Missing(key) => f.debug_tuple("Missing").field(key).finish(),
            StdDelegateError::MissingSecret { key, secret } => f
                .debug_struct("MissingSecret")
                .field("key", key)
                .field("secret", &format_args!("{secret}"))
                .finish(),
            StdDelegateError::ForbiddenSecretAccess(secret) => f
                .debug_tuple("ForbiddenSecretAccess")
                .field(&format_args!("{secret}"))
                .finish(),
            other => fmt::Debug::fmt(&DisplayPreview(other), f),
        }
    }
}

impl fmt::Debug for RequestErrorSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            RequestError::ContractError(err) => f
                .debug_tuple("ContractError")
                .field(&ContractErrorSummary(err))
                .finish(),
            RequestError::DelegateError(err) => f
                .debug_tuple("DelegateError")
                .field(&DelegateErrorSummary(err))
                .finish(),
            RequestError::Disconnect => f.write_str("Disconnect"),
            RequestError::Timeout => f.write_str("Timeout"),
            other => fmt::Debug::fmt(&DisplayPreview(other), f),
        }
    }
}

/// Borrows parameter bytes from a [`ContractContainer`] without cloning for V1
/// contracts, falling back to an owned copy only for unknown future variants.
pub(crate) fn contract_params_bytes(contract: &ContractContainer) -> Cow<'_, [u8]> {
    if let ContractContainer::Wasm(ContractWasmAPIVersion::V1(v1)) = contract {
        return Cow::Borrowed(v1.params().as_ref());
    }
    Cow::Owned(contract.params().into_bytes())
}

/// Bounded `Debug` wrapper for [`NodeDiagnosticsConfig`].
pub(crate) struct NodeDiagnosticsConfigSummary<'a>(pub(crate) &'a NodeDiagnosticsConfig);

impl fmt::Debug for NodeDiagnosticsConfigSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let NodeDiagnosticsConfig {
            include_node_info,
            include_network_info,
            include_subscriptions,
            contract_keys,
            include_system_metrics,
            include_detailed_peer_info,
            include_subscriber_peer_ids,
        } = self.0;
        f.debug_struct("NodeDiagnosticsConfig")
            .field("include_node_info", include_node_info)
            .field("include_network_info", include_network_info)
            .field("include_subscriptions", include_subscriptions)
            .field("contract_keys", &SliceCount(contract_keys.len()))
            .field("include_system_metrics", include_system_metrics)
            .field("include_detailed_peer_info", include_detailed_peer_info)
            .field("include_subscriber_peer_ids", include_subscriber_peer_ids)
            .finish()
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
        let params = contract_params_bytes(self.0);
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

impl fmt::Display for ClientRequestSummary<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let ClientRequest::NodeQueries(query) = self.0 {
            return write!(f, "node queries: {:?}", NodeQuerySummary(query));
        }
        fmt::Display::fmt(self.0, f)
    }
}

impl fmt::Debug for ClientRequestSummary<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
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
            Err(err) => {
                // Stream Display through DisplayPreview so SecretsId formats as
                // its base58 hash and large error causes stay O(1) without allocation.
                f.debug_tuple("Err").field(&DisplayPreview(err)).finish()
            }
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
            DelegateRequest::RegisterDelegate {
                delegate,
                cipher: _,
                nonce: _,
            } => f
                .debug_struct("RegisterDelegate")
                .field("key", delegate.key())
                .field("code_bytes", &delegate.code().as_ref().len())
                .field("cipher", &format_args!("<redacted>"))
                .field("nonce", &format_args!("<redacted>"))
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
    fn bytes_and_str_preview_handle_boundaries() {
        assert_eq!(format!("{:?}", BytesPreview(&[])), "<0 bytes>");
        assert_eq!(format!("{:?}", BytesPreview(&[0x01])), "<1 bytes, 0x01>");
        assert_eq!(
            format!("{:?}", BytesPreview(&[0xDE, 0xAD, 0xBE, 0xEF])),
            "<4 bytes, 0xdeadbeef>"
        );
        assert_eq!(
            format!("{:?}", BytesPreview(&[1, 2, 3, 4, 5, 6, 7, 8])),
            "<8 bytes, 0x0102030405060708>"
        );
        assert_eq!(
            format!("{:?}", BytesPreview(&[1, 2, 3, 4, 5, 6, 7, 8, 9])),
            "<9 bytes, 0x0102030405060708...>"
        );
        assert_eq!(format!("{:?}", OptBytesPreview(None)), "None");
        assert_eq!(format!("{:?}", OptContractContainerSummary(None)), "None");

        let big = big_bytes(0xAB);
        let rendered = format!("{:?}", BytesPreview(&big));
        assert_eq!(
            rendered,
            format!("<{BIG_LEN} bytes, 0xabababababababab...>")
        );

        let short = "ok";
        assert_eq!(format!("{}", StrPreview("")), "");
        assert_eq!(format!("{}", StrPreview(short)), "ok");
        assert_eq!(format!("{:?}", StrPreview(short)), "\"ok\"");
        let exact = "x".repeat(PREVIEW_CHARS);
        assert_eq!(format!("{}", StrPreview(&exact)), exact);
        let one_over = "x".repeat(PREVIEW_CHARS + 1);
        assert_eq!(
            format!("{}", StrPreview(&one_over)),
            format!("{exact}... (<{} bytes>)", PREVIEW_CHARS + 1)
        );
        let long_utf8 = "é".repeat(PREVIEW_CHARS + 100);
        let truncated = format!("{}", StrPreview(&long_utf8));
        assert_bounded("StrPreview Display", &truncated);
        assert!(truncated.contains(&format!("(<{} bytes>)", long_utf8.len())));
        let truncated_debug = format!("{:?}", StrPreview(&long_utf8));
        assert_bounded("StrPreview Debug", &truncated_debug);
        assert!(
            truncated_debug.contains(&format!("... (<{} bytes>)", long_utf8.len())),
            "StrPreview Debug must truncate and include byte count: {truncated_debug}"
        );

        // DisplayPreview streaming across multiple write_str chunks
        struct ChunkedDisplay<'a>(&'a [&'a str]);
        impl fmt::Display for ChunkedDisplay<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                for chunk in self.0 {
                    f.write_str(chunk)?;
                }
                Ok(())
            }
        }
        let a200 = "a".repeat(200);
        let b56 = "b".repeat(56);
        assert_eq!(
            format!("{}", DisplayPreview(&ChunkedDisplay(&[&a200, &b56, ""]))),
            format!("{a200}{b56}")
        );
        assert_eq!(
            format!("{}", DisplayPreview(&ChunkedDisplay(&[&a200, &b56, "Z"]))),
            format!("{a200}{b56}... (<257 bytes>)")
        );
        // Mid-chunk truncation + subsequent chunks accumulate total_bytes cleanly.
        let c100 = "c".repeat(100);
        assert_eq!(
            format!(
                "{}",
                DisplayPreview(&ChunkedDisplay(&[&a200, &c100, "extra"]))
            ),
            format!("{a200}{}... (<305 bytes>)", "c".repeat(56))
        );
        // Multi-byte UTF-8 across chunk boundary.
        let e250 = "é".repeat(250);
        let e20 = "é".repeat(20);
        assert_eq!(
            format!("{}", DisplayPreview(&ChunkedDisplay(&[&e250, &e20]))),
            format!("{}... (<540 bytes>)", "é".repeat(256))
        );
    }

    #[test]
    fn summary_helpers_cover_all_variants() {
        use freenet_stdlib::client_api::{ClientError, ErrorKind, NodeQuery};
        use freenet_stdlib::prelude::{
            ApplicationMessage, Delegate, DelegateCode, DelegateContainer, DelegateKey,
            DelegateWasmAPIVersion, InboundDelegateMsg, OutboundDelegateMsg, SecretsId,
        };

        let key = test_key();
        let inst = *key.id();

        // UpdateDataSummary across all 6 variants
        let variants = [
            UpdateData::State(State::from(big_bytes(0x10))),
            UpdateData::Delta(StateDelta::from(big_bytes(0x11))),
            UpdateData::StateAndDelta {
                state: State::from(big_bytes(0x12)),
                delta: StateDelta::from(big_bytes(0x13)),
            },
            UpdateData::RelatedState {
                related_to: inst,
                state: State::from(big_bytes(0x14)),
            },
            UpdateData::RelatedDelta {
                related_to: inst,
                delta: StateDelta::from(big_bytes(0x15)),
            },
            UpdateData::RelatedStateAndDelta {
                related_to: inst,
                state: State::from(big_bytes(0x16)),
                delta: StateDelta::from(big_bytes(0x17)),
            },
        ];
        for v in &variants {
            assert_bounded("UpdateDataSummary", &format!("{:?}", UpdateDataSummary(v)));
        }

        // RelatedContractsSummary with mixed Some and None entries
        let mut rel_map = std::collections::HashMap::new();
        rel_map.insert(
            ContractInstanceId::new([1u8; 32]),
            Some(State::from(big_bytes(0x20))),
        );
        rel_map.insert(ContractInstanceId::new([2u8; 32]), None);
        let rel = RelatedContracts::from(rel_map);
        let rel_rendered = format!("{:?}", RelatedContractsSummary(&rel));
        assert!(rel_rendered.contains("count: 2"), "{rel_rendered}");
        assert!(
            rel_rendered.contains(&format!("total_state_bytes: {BIG_LEN}")),
            "{rel_rendered}"
        );

        // Zero-copy contract_params_bytes borrows for V1
        let contract = big_contract();
        assert!(matches!(contract_params_bytes(&contract), Cow::Borrowed(_)));

        // DelegateRequestSummary across all 3 variants
        let del_code = DelegateCode::from(big_bytes(0x30));
        let del = Delegate::from((&del_code, &Parameters::from(big_bytes(0x31))));
        let del_key = del.key().clone();
        let del_container = DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(del.into_owned()));

        let reg_req = DelegateRequest::RegisterDelegate {
            delegate: del_container.clone(),
            cipher: [0x5A; 32],
            nonce: [0xA5; 24],
        };
        let reg_rendered = format!("{:?}", DelegateRequestSummary(&reg_req));
        assert_bounded("DelegateRequest::RegisterDelegate", &reg_rendered);
        assert!(reg_rendered.contains("<redacted>"));
        assert!(!reg_rendered.contains("90, 90, 90"), "cipher leaked");
        assert!(!reg_rendered.contains("5a5a"), "cipher hex leaked");
        assert!(!reg_rendered.contains("165, 165, 165"), "nonce leaked");
        assert!(!reg_rendered.contains("a5a5"), "nonce hex leaked");

        let app_req = DelegateRequest::ApplicationMessages {
            key: del_key.clone(),
            params: Parameters::from(big_bytes(0x32)),
            inbound: vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(big_bytes(0x33)),
            )],
        };
        assert_bounded(
            "DelegateRequest::ApplicationMessages",
            &format!("{:?}", DelegateRequestSummary(&app_req)),
        );
        let unreg_req = DelegateRequest::UnregisterDelegate(del_key.clone());
        assert_bounded(
            "DelegateRequest::UnregisterDelegate",
            &format!("{:?}", DelegateRequestSummary(&unreg_req)),
        );

        // ClientRequestSummary across Put, Update, DelegateOp, Authenticate, StreamChunk, NodeDiagnostics
        let big_keys: Vec<ContractKey> = (0..2_000u32)
            .map(|i| {
                let mut b = [0u8; 32];
                b[..4].copy_from_slice(&i.to_le_bytes());
                ContractKey::from_id_and_code(ContractInstanceId::new(b), CodeHash::new([2u8; 32]))
            })
            .collect();
        let client_reqs: Vec<ClientRequest<'static>> = vec![
            ClientRequest::ContractOp(ContractRequest::Put {
                contract: big_contract(),
                state: WrappedState::new(big_bytes(0x40)),
                related_contracts: big_related(),
                subscribe: false,
                blocking_subscribe: false,
            }),
            ClientRequest::ContractOp(ContractRequest::Update {
                key,
                data: UpdateData::State(State::from(big_bytes(0x41))),
            }),
            ClientRequest::DelegateOp(reg_req),
            ClientRequest::Authenticate {
                token: "super-secret-token-value".to_owned(),
            },
            ClientRequest::StreamChunk {
                stream_id: 1,
                index: 0,
                total: 1,
                data: big_bytes(0x42).into(),
            },
            ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics {
                config: NodeDiagnosticsConfig {
                    include_node_info: true,
                    include_network_info: true,
                    include_subscriptions: true,
                    contract_keys: big_keys,
                    include_system_metrics: true,
                    include_detailed_peer_info: true,
                    include_subscriber_peer_ids: true,
                },
            }),
        ];
        for req in &client_reqs {
            let rendered = format!("{:?}", ClientRequestSummary(req));
            assert_bounded("ClientRequestSummary", &rendered);
            assert!(
                !rendered.contains("super-secret-token-value"),
                "auth token leaked: {rendered}"
            );
            assert!(
                !rendered.contains("90, 90, 90"),
                "cipher leaked: {rendered}"
            );
            assert!(!rendered.contains("5a5a"), "cipher hex leaked: {rendered}");
            assert!(
                !rendered.contains("165, 165, 165"),
                "nonce leaked: {rendered}"
            );
            assert!(!rendered.contains("a5a5"), "nonce hex leaked: {rendered}");
        }

        // HostResultSummary across GetResponse, UpdateResponse, DelegateResponse, StreamChunk, and Err
        // including real SecretsId-carrying DelegateError variants.
        let secret_id = SecretsId::new(b"raw-secret-name-never-log".to_vec());
        let host_results: Vec<HostResult> = vec![
            Ok(HostResponse::ContractResponse(
                ContractResponse::GetResponse {
                    key,
                    contract: Some(big_contract()),
                    state: WrappedState::new(big_bytes(0x43)),
                },
            )),
            Ok(HostResponse::ContractResponse(
                ContractResponse::UpdateResponse {
                    key,
                    summary: StateSummary::from(big_bytes(0x44)),
                },
            )),
            Ok(HostResponse::DelegateResponse {
                key: del_key.clone(),
                values: vec![OutboundDelegateMsg::ApplicationMessage(
                    ApplicationMessage::new(big_bytes(0x45)),
                )],
            }),
            Ok(HostResponse::StreamChunk {
                stream_id: 1,
                index: 0,
                total: 1,
                data: big_bytes(0x46).into(),
            }),
            Err(ClientError::from(ErrorKind::Unhandled {
                cause: format!("err {}", "z".repeat(4096)).into(),
            })),
        ];
        for hr in &host_results {
            let rendered = format!("{:?}", HostResultSummary(hr));
            assert_bounded("HostResultSummary", &rendered);
        }

        // Actual SecretsId-carrying ClientError variants must format via base58 hash,
        // never raw SecretsId.key decimal bytes (`b"raw"` == 114, 97, 119).
        for secret_client_err in [
            ClientError::from(ErrorKind::RequestError(
                freenet_stdlib::client_api::RequestError::DelegateError(
                    freenet_stdlib::client_api::DelegateError::ForbiddenSecretAccess(
                        secret_id.clone(),
                    ),
                ),
            )),
            ClientError::from(ErrorKind::RequestError(
                freenet_stdlib::client_api::RequestError::DelegateError(
                    freenet_stdlib::client_api::DelegateError::MissingSecret {
                        key: del_key.clone(),
                        secret: secret_id.clone(),
                    },
                ),
            )),
        ] {
            let hr: HostResult = Err(secret_client_err);
            let rendered = format!("{:?}", HostResultSummary(&hr));
            assert_bounded("HostResultSummary SecretsId Err", &rendered);
            assert!(
                !rendered.contains("114, 97, 119"),
                "HostResultSummary leaked raw SecretsId.key bytes: {rendered}"
            );
            assert!(
                rendered.contains(&secret_id.encode()),
                "HostResultSummary should include base58 SecretsId hash: {rendered}"
            );
        }

        // SecretStoreError, DelegateExecError, ExecutorError, and ContractHandlerEvent::DelegateResponse
        // must never leak raw SecretsId.key bytes or unbounded error text.
        for store_err in [
            crate::wasm_runtime::SecretStoreError::MissingSecret(secret_id.clone()),
            crate::wasm_runtime::SecretStoreError::ExistingBlobUnauthenticated(secret_id.clone()),
            crate::wasm_runtime::SecretStoreError::SnapshotNotFound {
                key: secret_id.clone(),
                timestamp_ms: 42,
            },
        ] {
            let rendered_store_err = format!("{store_err:?}");
            assert!(
                !rendered_store_err.contains("114, 97, 119"),
                "SecretStoreError leaked raw SecretsId bytes: {rendered_store_err}"
            );
            assert!(rendered_store_err.contains(&secret_id.encode()));
        }
        let del_err = crate::wasm_runtime::DelegateExecError::UnauthorizedSecretAccess {
            secret: secret_id.clone(),
            delegate: DelegateKey::new([0x11; 32], CodeHash::new([0x22; 32])),
        };
        let rendered_del_err = format!("{del_err:?}");
        assert!(
            !rendered_del_err.contains("114, 97, 119"),
            "DelegateExecError leaked raw SecretsId bytes: {rendered_del_err}"
        );
        let big_del_err = crate::wasm_runtime::DelegateExecError::DelegateError(
            freenet_stdlib::prelude::DelegateError::Other("x".repeat(4096)),
        );
        assert_bounded(
            "DelegateExecError::DelegateError",
            &format!("{big_del_err:?}"),
        );

        let exec_err = crate::contract::ExecutorError::request(
            freenet_stdlib::client_api::DelegateError::MissingSecret {
                key: del_key.clone(),
                secret: secret_id.clone(),
            },
        );
        let rendered_exec = format!("{exec_err:?}");
        assert!(
            !rendered_exec.contains("114, 97, 119"),
            "ExecutorError leaked raw SecretsId bytes: {rendered_exec}"
        );
        assert!(rendered_exec.contains(&secret_id.encode()));
        assert!(
            rendered_exec.contains("DelegateError(MissingSecret"),
            "ExecutorError should preserve structured variant name: {rendered_exec}"
        );
        let del_resp_ev = crate::contract::ContractHandlerEvent::DelegateResponse(Err(exec_err));
        let rendered_del_resp = format!("{del_resp_ev:?}");
        assert!(
            !rendered_del_resp.contains("114, 97, 119"),
            "ContractHandlerEvent::DelegateResponse leaked raw SecretsId bytes: {rendered_del_resp}"
        );

        // ExecutorError::request preserves ContractError variant names & CodeHash while bounding cause.
        let missing_exec = crate::contract::ExecutorError::request(
            freenet_stdlib::client_api::ContractError::MissingContract { key: *key.id() },
        );
        let rendered_missing = format!("{missing_exec:?}");
        assert!(
            rendered_missing.contains("ContractError(MissingContract"),
            "missing_contract shape must be preserved: {rendered_missing}"
        );
        let upd_exec = crate::contract::ExecutorError::request(
            freenet_stdlib::client_api::ContractError::Update {
                key,
                cause: "U".repeat(4096).into(),
            },
        );
        let rendered_upd_exec = format!("{upd_exec:?}");
        assert_bounded("ExecutorError ContractError::Update", &rendered_upd_exec);
        assert!(
            rendered_upd_exec.contains(&format!("{:?}", key.code_hash())),
            "ContractKey CodeHash must be preserved in Debug: {rendered_upd_exec}"
        );

        // ExecutorError::other (Either::Right(anyhow::Error)) redacts SecretsId & bounds long causes.
        let other_secret_exec = crate::contract::ExecutorError::other(anyhow::Error::new(
            crate::wasm_runtime::SecretStoreError::MissingSecret(secret_id.clone()),
        ));
        let rendered_other_secret = format!("{other_secret_exec:?}");
        assert!(
            !rendered_other_secret.contains("114, 97, 119"),
            "ExecutorError::other leaked raw SecretsId bytes: {rendered_other_secret}"
        );
        assert!(rendered_other_secret.contains(&secret_id.encode()));
        let other_big_exec =
            crate::contract::ExecutorError::other(anyhow::anyhow!("x".repeat(4096)));
        assert_bounded("ExecutorError::other big", &format!("{other_big_exec:?}"));

        // client_events::Error::Debug bounds Registration & Node variants and redacts SecretsId.
        let reg_err = crate::client_events::Error::Registration(Box::new(RequestError::from(
            StdDelegateError::ForbiddenSecretAccess(secret_id.clone()),
        )));
        let rendered_reg_err = format!("{reg_err:?}");
        assert!(
            !rendered_reg_err.contains("114, 97, 119"),
            "client_events::Error::Registration leaked SecretsId: {rendered_reg_err}"
        );
        assert!(rendered_reg_err.contains(&secret_id.encode()));
        let node_err = crate::client_events::Error::Node("N".repeat(BIG_LEN));
        assert_bounded("client_events::Error::Node Debug", &format!("{node_err:?}"));

        // ContractHandlerEvent::RegisterSubscriberListenerResponse bounds RequestError & redacts SecretsId.
        let sub_resp_ev =
            crate::contract::ContractHandlerEvent::RegisterSubscriberListenerResponse {
                result: Err(Box::new(RequestError::from(StdContractError::Subscribe {
                    key,
                    cause: "S".repeat(4096).into(),
                }))),
            };
        assert_bounded(
            "ContractHandlerEvent::RegisterSubscriberListenerResponse Debug",
            &format!("{sub_resp_ev:?}"),
        );
        let sub_secret_ev =
            crate::contract::ContractHandlerEvent::RegisterSubscriberListenerResponse {
                result: Err(Box::new(RequestError::from(
                    StdDelegateError::ForbiddenSecretAccess(secret_id.clone()),
                ))),
            };
        let rendered_sub_secret = format!("{sub_secret_ev:?}");
        assert!(
            !rendered_sub_secret.contains("114, 97, 119"),
            "RegisterSubscriberListenerResponse leaked SecretsId: {rendered_sub_secret}"
        );
        assert!(rendered_sub_secret.contains(&secret_id.encode()));

        // OpenRequest::Display uses ClientRequestSummary so NodeDiagnostics with 2,000 keys stays bounded.
        let open_req = crate::client_events::OpenRequest::new(
            crate::client_events::ClientId::next(),
            Box::new(ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics {
                config: NodeDiagnosticsConfig {
                    include_node_info: true,
                    include_network_info: true,
                    include_subscriptions: true,
                    contract_keys: vec![key; 2_000],
                    include_system_metrics: true,
                    include_detailed_peer_info: true,
                    include_subscriber_peer_ids: true,
                },
            })),
        );
        assert_bounded(
            "OpenRequest::Display NodeDiagnostics",
            &format!("{open_req}"),
        );
    }

    #[test]
    fn net_message_and_node_event_debug_and_display_are_bounded() {
        use crate::message::{
            DeltaOrFullState, InterestMessage, NeighborHostingMessage, NetMessage, NetMessageV1,
            NetworkDebugInfo, NodeEvent, QueryResult, SummariesEmitter, SummaryEntry, Transaction,
        };
        use crate::operations::get::{GetMsg, GetMsgResult};
        use crate::operations::put::PutMsg;
        use crate::operations::update::UpdateMsg;
        use crate::ring::broadcast_coverage::CoveredPeers;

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

        let summary_entry = SummaryEntry {
            hash: 42,
            summary_bytes: Some(big_bytes(0x33)),
        };
        assert_bounded("SummaryEntry Debug", &format!("{summary_entry:?}"));
        let summaries = NetMessage::V1(NetMessageV1::InterestSync {
            message: InterestMessage::Summaries {
                entries: vec![summary_entry],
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

        let skip_list: std::collections::HashSet<std::net::SocketAddr> = (1000..1500u16)
            .map(|p| std::net::SocketAddr::from(([127, 0, 0, 1], p)))
            .collect();
        let put_req = NetMessage::V1(NetMessageV1::Put(PutMsg::Request {
            id: Transaction::new::<PutMsg>(),
            contract: big_contract(),
            related_contracts: big_related(),
            value: WrappedState::new(big_bytes(0x44)),
            htl: 5,
            skip_list,
        }));
        assert_bounded("NetMessage PutMsg::Request Debug", &format!("{put_req:?}"));
        assert_bounded("NetMessage PutMsg::Request Display", &format!("{put_req}"));

        let put_err = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: Transaction::new::<PutMsg>(),
            cause: "E".repeat(BIG_LEN),
        }));
        assert_bounded("NetMessage PutMsg::Error Debug", &format!("{put_err:?}"));
        assert_bounded("NetMessage PutMsg::Error Display", &format!("{put_err}"));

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
        assert_bounded(
            "NetMessage GetMsg::CodeResponse Display",
            &format!("{get_code}"),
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

        let covered: CoveredPeers =
            bincode::deserialize(&bincode::serialize(&vec![[0xAAu8; 8]; 200]).unwrap()).unwrap();
        let upd_bcast = NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
            id: Transaction::new::<UpdateMsg>(),
            key,
            payload: DeltaOrFullState::FullState(big_bytes(0x66)),
            sender_summary_bytes: big_bytes(0x67),
            covered,
        }));
        assert_bounded(
            "NetMessage UpdateMsg::BroadcastToV2 Debug",
            &format!("{upd_bcast:?}"),
        );
        assert_bounded(
            "NetMessage UpdateMsg::BroadcastToV2 Display",
            &format!("{upd_bcast}"),
        );

        // NodeEvent::BroadcastChangeInterests (2,000 hashes)
        let change_ev = NodeEvent::BroadcastChangeInterests {
            added: (0..2_000).collect(),
            removed: (2_000..4_000).collect(),
        };
        assert_bounded(
            "NodeEvent::BroadcastChangeInterests Debug",
            &format!("{change_ev:?}"),
        );
        assert_bounded(
            "NodeEvent::BroadcastChangeInterests Display",
            &format!("{change_ev}"),
        );
        let (diag_tx, _diag_rx) = tokio::sync::mpsc::channel(1);
        let diag_ev = NodeEvent::QueryNodeDiagnostics {
            config: NodeDiagnosticsConfig {
                include_node_info: true,
                include_network_info: true,
                include_subscriptions: true,
                contract_keys: vec![key; 2_000],
                include_system_metrics: true,
                include_detailed_peer_info: true,
                include_subscriber_peer_ids: true,
            },
            callback: diag_tx,
        };
        assert_bounded(
            "NodeEvent::QueryNodeDiagnostics Debug",
            &format!("{diag_ev:?}"),
        );
        let disc_ev = NodeEvent::Disconnect {
            cause: Some(Cow::Owned("D".repeat(4096))),
        };
        assert_bounded("NodeEvent::Disconnect Debug", &format!("{disc_ev:?}"));
        assert_bounded("NodeEvent::Disconnect Display", &format!("{disc_ev}"));

        // QueryResult::NodeDiagnostics and NetworkDebug
        let mut contract_states = std::collections::HashMap::new();
        for i in 0..500u32 {
            contract_states.insert(
                format!("contract-{i}"),
                freenet_stdlib::client_api::ContractState {
                    subscribers: i,
                    subscriber_peer_ids: vec![format!("peer-{i}")],
                    size_bytes: 0,
                },
            );
        }
        let diag_res =
            QueryResult::NodeDiagnostics(freenet_stdlib::client_api::NodeDiagnosticsResponse {
                node_info: None,
                network_info: None,
                subscriptions: Vec::new(),
                contract_states,
                system_metrics: None,
                connected_peers_detailed: Vec::new(),
            });
        assert_bounded(
            "QueryResult::NodeDiagnostics Debug",
            &format!("{diag_res:?}"),
        );
        let net_dbg = QueryResult::NetworkDebug(NetworkDebugInfo {
            application_subscriptions: Vec::new(),
            network_subscriptions: vec![(key, Vec::new()); 500],
            connected_peers: Vec::new(),
        });
        assert_bounded("QueryResult::NetworkDebug Debug", &format!("{net_dbg:?}"));
    }

    #[test]
    fn handler_and_server_types_debug_are_bounded() {
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use crate::wasm_runtime::secret_export::ImportReport;

        let key = test_key();

        let store_resp = StoreResponse {
            state: Some(WrappedState::new(big_bytes(0x71))),
            contract: Some(big_contract()),
        };
        assert_bounded("StoreResponse Debug", &format!("{store_resp:?}"));

        let upd_ev = ContractHandlerEvent::UpdateQuery {
            key,
            data: UpdateData::State(State::from(big_bytes(0x72))).into(),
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
        let rendered_export = format!("{export_ev:?}");
        assert_bounded(
            "ContractHandlerEvent::ExportUserSecretsResponse Debug",
            &rendered_export,
        );
        assert!(
            rendered_export.contains(&format!("<{BIG_LEN} bytes>")),
            "ExportUserSecretsResponse must show byte count: {rendered_export}"
        );
        assert!(
            !rendered_export.contains("0x") && !rendered_export.contains("7474"),
            "ExportUserSecretsResponse must not render hex preview: {rendered_export}"
        );

        let import_resp = ContractHandlerEvent::ImportSecretsResponse(Ok(ImportReport {
            imported: 1,
            skipped: (0..1_000)
                .map(|i| (format!("del-{i}"), format!("sec-{i}")))
                .collect(),
        }));
        assert_bounded(
            "ContractHandlerEvent::ImportSecretsResponse Debug",
            &format!("{import_resp:?}"),
        );

        #[cfg(feature = "websocket")]
        {
            use crate::client_events::ClientId;
            use crate::server::{ClientConnection, HostCallbackResult};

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
                auth_token: Some(crate::client_events::AuthToken::from(
                    "super-secret-bearer-token".to_owned(),
                )),
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                api_version: crate::server::ApiVersion::V1,
            };
            let rendered_conn = format!("{client_conn:?}");
            assert_bounded("ClientConnection::Request Debug", &rendered_conn);
            assert!(
                !rendered_conn.contains("super-secret-bearer-token"),
                "ClientConnection leaked auth_token: {rendered_conn}"
            );
        }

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
            !rendered_delegate.contains("90, 90, 90") && !rendered_delegate.contains("5a5a"),
            "cipher bytes leaked into Debug: {rendered_delegate}"
        );
        assert!(
            !rendered_delegate.contains("165, 165, 165") && !rendered_delegate.contains("a5a5"),
            "nonce bytes leaked into Debug: {rendered_delegate}"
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
