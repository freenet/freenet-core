//! Test seam that makes one node reply with a different contract key than
//! the one requested.
//!
//! A rule names the sender's address and the requested contract id. Every
//! reply that sender sends for that contract (`GET` Found and streaming
//! header, `SUBSCRIBE` Subscribed, `PUT` Response and probe response)
//! carries another key. The envelope instance id is unchanged, so the reply
//! is routed like any other.
//!
//! The rewrite runs through `apply_outbound_rewrite` in `p2p_protoc.rs`,
//! which covers `OutboundMessageWithTarget` (op-driver/bridge sends) and
//! direct on-loop sends (`try_send_to_connected_peer_inner`).
//!
//! Process-wide and keyed by contract: simulation tests run in parallel in
//! one process, so each test uses its own contract.

#[cfg(any(test, feature = "testing"))]
pub mod seam {
    use crate::message::{NetMessage, NetMessageV1};
    use crate::operations::get::{GetMsg, GetMsgResult};
    use crate::operations::put::PutMsg;
    use crate::operations::subscribe::{SubscribeMsg, SubscribeMsgResult};
    use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, OnceLock};

    /// True while any rule exists. Every outbound message of every node
    /// passes `rewrite`, and fdev builds with the `testing` feature, so the
    /// common case (no rule configured) must not touch the mutex.
    static ANY_RULE: AtomicBool = AtomicBool::new(false);

    #[derive(Default)]
    struct State {
        rules: HashMap<(SocketAddr, ContractInstanceId), ContractKey>,
        told: HashMap<ContractInstanceId, usize>,
        /// `told`, split by the message variant that was rewritten.
        told_by_variant: HashMap<(ContractInstanceId, &'static str), usize>,
        /// `told`, split by (requested, variant, sender, receiver).
        told_between: HashMap<(ContractInstanceId, &'static str, SocketAddr, SocketAddr), usize>,
        rejected: HashMap<ContractInstanceId, usize>,
        /// Refusals by the code site that acted on them (`SITE_*`).
        refused_at: HashMap<(ContractInstanceId, &'static str), usize>,
        forwarded: HashMap<ContractInstanceId, usize>,
    }

    fn state() -> std::sync::MutexGuard<'static, State> {
        static STATE: OnceLock<Mutex<State>> = OnceLock::new();
        STATE
            .get_or_init(|| Mutex::new(State::default()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Make `sender` answer requests for `requested` with `claimed`.
    pub fn answer_with_other_key(
        sender: SocketAddr,
        requested: ContractInstanceId,
        claimed: ContractKey,
    ) {
        let mut s = state();
        s.rules.insert((sender, requested), claimed);
        ANY_RULE.store(true, Ordering::Release);
    }

    /// Replies of one message variant rewritten for `requested`, by the names
    /// `GET_RESPONSE`, `GET_STREAMING`, `SUBSCRIBE_RESPONSE`, `PUT_RESPONSE`,
    /// `PUT_STREAMING` and `PUT_PROBE`.
    pub fn replies_rewritten_as(requested: &ContractInstanceId, variant: &str) -> usize {
        state()
            .told_by_variant
            .iter()
            .filter(|((id, v), _)| id == requested && *v == variant)
            .map(|(_, n)| *n)
            .sum()
    }

    /// Replies of one variant that `sender` put on the wire to `receiver`
    /// for `requested` carrying another key.
    pub fn replies_rewritten_between(
        requested: &ContractInstanceId,
        variant: &str,
        sender: SocketAddr,
        receiver: SocketAddr,
    ) -> usize {
        state()
            .told_between
            .iter()
            .filter(|((id, v, from, to), _)| {
                id == requested && *v == variant && *from == sender && *to == receiver
            })
            .map(|(_, n)| *n)
            .sum()
    }

    pub const GET_RESPONSE: &str = "GET_RESPONSE";
    pub const GET_STREAMING: &str = "GET_STREAMING";
    pub const SUBSCRIBE_RESPONSE: &str = "SUBSCRIBE_RESPONSE";
    pub const PUT_RESPONSE: &str = "PUT_RESPONSE";
    pub const PUT_STREAMING: &str = "PUT_STREAMING";
    pub const PUT_PROBE: &str = "PUT_PROBE";

    /// The streaming PUT relay's arm for a downstream reply with another key.
    pub const SITE_PUT_STREAMING_RELAY: &str = "PUT_STREAMING_RELAY";

    /// Count that the code at `site` acted on a refused reply for `requested`.
    /// Like [`note_refused`], only while a rule exists for `requested`.
    pub(crate) fn note_refused_at(requested: &ContractInstanceId, site: &'static str) {
        if !ANY_RULE.load(Ordering::Acquire) {
            return;
        }
        let mut s = state();
        if s.rules.keys().any(|(_, id)| id == requested) {
            *s.refused_at.entry((*requested, site)).or_insert(0) += 1;
        }
    }

    /// Refusals acted on at `site` for `requested` since it was last cleared.
    pub fn refused_at(requested: &ContractInstanceId, site: &str) -> usize {
        state()
            .refused_at
            .iter()
            .filter(|((id, s), _)| id == requested && *s == site)
            .map(|(_, n)| *n)
            .sum()
    }

    /// Replies rewritten for `requested` since it was last cleared.
    pub fn replies_rewritten(requested: &ContractInstanceId) -> usize {
        state().told.get(requested).copied().unwrap_or(0)
    }

    /// Replies a node refused because their key was not the requested one,
    /// counted at the shared comparison (`reply_key_matches_request`), for
    /// `requested` since it was last cleared. Counted only while a rule
    /// exists for `requested`.
    pub fn replies_refused(requested: &ContractInstanceId) -> usize {
        state().rejected.get(requested).copied().unwrap_or(0)
    }

    /// Replies sent on the wire carrying the substituted key for `requested`
    /// by a node that has no rule for it: a relay that passed a wrong-key
    /// reply upstream instead of refusing it.
    pub fn claimed_key_forwarded(requested: &ContractInstanceId) -> usize {
        state().forwarded.get(requested).copied().unwrap_or(0)
    }

    /// Count a refused reply, but only for a contract a test has configured a
    /// rule for: `testing` builds (fdev) must not grow this map from ordinary
    /// network traffic.
    pub(crate) fn note_refused(requested: &ContractInstanceId) {
        if !ANY_RULE.load(Ordering::Acquire) {
            return;
        }
        let mut s = state();
        if s.rules.keys().any(|(_, id)| id == requested) {
            *s.rejected.entry(*requested).or_insert(0) += 1;
        }
    }

    /// Forget the rules and the counts for `requested`.
    pub fn clear(requested: &ContractInstanceId) {
        let mut s = state();
        s.rules.retain(|(_, id), _| id != requested);
        s.told.remove(requested);
        s.told_by_variant.retain(|(id, _), _| id != requested);
        s.told_between.retain(|(id, ..), _| id != requested);
        if s.rules.is_empty() {
            ANY_RULE.store(false, Ordering::Release);
        }
        s.rejected.remove(requested);
        s.refused_at.retain(|(id, _), _| id != requested);
        s.forwarded.remove(requested);
    }

    /// Apply the rules to a message `sender` is about to send.
    pub(crate) fn rewrite(
        sender: Option<SocketAddr>,
        target: SocketAddr,
        msg: NetMessage,
    ) -> NetMessage {
        rewrite_counted(sender, target, msg, true)
    }

    /// Apply the rules to the serialized header a stream carries in its first
    /// fragment (`metadata`). The receiver dispatches that copy like the header
    /// message itself, and whichever arrives first is the one its operation
    /// acts on, so the copy must name the same key as the header. Counted
    /// once, on the header message: a reply is one reply however many copies
    /// of its header travel.
    pub(crate) fn rewrite_embedded(
        sender: Option<SocketAddr>,
        target: SocketAddr,
        metadata: bytes::Bytes,
    ) -> bytes::Bytes {
        if !ANY_RULE.load(Ordering::Acquire) {
            return metadata;
        }
        let Ok(msg) = bincode::deserialize::<NetMessage>(&metadata) else {
            return metadata;
        };
        let msg = rewrite_counted(sender, target, msg, false);
        bincode::serialize(&msg)
            .map(bytes::Bytes::from)
            .unwrap_or(metadata)
    }

    fn rewrite_counted(
        sender: Option<SocketAddr>,
        target: SocketAddr,
        msg: NetMessage,
        count: bool,
    ) -> NetMessage {
        if !ANY_RULE.load(Ordering::Acquire) {
            return msg;
        }
        let Some(sender) = sender else { return msg };
        let mut s = state();
        if s.rules.is_empty() {
            return msg;
        }
        let mut msg = msg;
        let slot: Option<(&mut ContractKey, &'static str)> = match &mut msg {
            NetMessage::V1(NetMessageV1::Get(GetMsg::Response {
                result: GetMsgResult::Found { key, .. },
                ..
            })) => Some((key, GET_RESPONSE)),
            NetMessage::V1(NetMessageV1::Get(GetMsg::ResponseStreaming { key, .. })) => {
                Some((key, GET_STREAMING))
            }
            NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                result: SubscribeMsgResult::Subscribed { key },
                ..
            })) => Some((key, SUBSCRIBE_RESPONSE)),
            NetMessage::V1(NetMessageV1::Put(PutMsg::Response { key, .. })) => {
                Some((key, PUT_RESPONSE))
            }
            NetMessage::V1(NetMessageV1::Put(PutMsg::ResponseStreaming { key, .. })) => {
                Some((key, PUT_STREAMING))
            }
            NetMessage::V1(NetMessageV1::Put(PutMsg::ProbeResponse { key, .. })) => {
                Some((key, PUT_PROBE))
            }
            _ => None,
        };
        if let Some((key, variant)) = slot {
            let requested = *key.id();
            if let Some(claimed) = s.rules.get(&(sender, requested)).copied() {
                *key = claimed;
                if !count {
                    return msg;
                }
                *s.told.entry(requested).or_insert(0) += 1;
                *s.told_by_variant.entry((requested, variant)).or_insert(0) += 1;
                *s.told_between
                    .entry((requested, variant, sender, target))
                    .or_insert(0) += 1;
            } else if count {
                // No rule for this sender and key. If the reply nevertheless
                // carries a substituted key, this node passed it along.
                let substituted_for = s
                    .rules
                    .iter()
                    .find(|((_, req), claimed)| {
                        claimed.id() == &requested && !s.rules.contains_key(&(sender, *req))
                    })
                    .map(|((_, req), _)| *req);
                if let Some(req) = substituted_for {
                    *s.forwarded.entry(req).or_insert(0) += 1;
                }
            }
        }
        msg
    }
}

/// The header copy a stream about to be sent by this node carries in its
/// first fragment, rewritten by the test seam like the header message
/// ([`outbound`]). Identity outside test builds.
#[inline]
pub(crate) fn outbound_embedded(
    op_manager: &crate::node::OpManager,
    target: std::net::SocketAddr,
    metadata: Option<bytes::Bytes>,
) -> Option<bytes::Bytes> {
    #[cfg(any(test, feature = "testing"))]
    {
        metadata.map(|m| {
            seam::rewrite_embedded(op_manager.ring.connection_manager.get_own_addr(), target, m)
        })
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        let _ = (op_manager, target);
        metadata
    }
}

/// The message about to be sent by this node, rewritten by the test seam.
/// Identity outside test builds.
#[inline]
pub(crate) fn outbound(
    op_manager: &crate::node::OpManager,
    target: std::net::SocketAddr,
    msg: crate::message::NetMessage,
) -> crate::message::NetMessage {
    #[cfg(any(test, feature = "testing"))]
    {
        seam::rewrite(
            op_manager.ring.connection_manager.get_own_addr(),
            target,
            msg,
        )
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        let _ = (op_manager, target);
        msg
    }
}

#[cfg(test)]
mod tests {
    //! Pins that the fault seam cannot exist in a build without the `testing`
    //! feature (a release build): every reference to it is behind
    //! `cfg(any(test, feature = "testing"))`, and `outbound` is the identity there.

    const GATE: &str = "#[cfg(any(test, feature = \"testing\"))]";

    fn lines_above<'a>(src: &'a str, needle: &str) -> Vec<(usize, Vec<&'a str>)> {
        let lines: Vec<&str> = src.lines().collect();
        lines
            .iter()
            .enumerate()
            .filter(|(_, l)| l.contains(needle) && !l.trim_start().starts_with("//"))
            .map(|(i, _)| (i, lines[i.saturating_sub(3)..i].to_vec()))
            .collect()
    }

    #[test]
    fn seam_module_and_every_outside_reference_are_cfg_gated() {
        let own = include_str!("reply_key_fault_injection.rs");
        // The `seam` module itself.
        let (_, above) = lines_above(own, "pub mod seam {")
            .into_iter()
            .next()
            .expect("seam module present");
        assert!(
            above.iter().any(|l| l.trim() == GATE),
            "seam module is ungated"
        );

        // The seam re-export for integration tests.
        let lib = include_str!("../lib.rs");
        let hits = lines_above(lib, "reply_key_fault_injection::seam");
        assert!(!hits.is_empty(), "lib.rs re-export moved: update this pin");
        for (_, above) in hits {
            assert!(
                above.iter().any(|l| l.trim() == GATE),
                "lib.rs re-export is ungated"
            );
        }

        // Reference from the shared comparison.
        let op_ctx = include_str!("op_ctx.rs");
        let hits = lines_above(op_ctx, "seam::note_refused");
        assert!(!hits.is_empty(), "op_ctx.rs call moved: update this pin");
        for (_, above) in hits {
            assert!(
                above
                    .iter()
                    .any(|l| l.contains("cfg(any(test, feature = \"testing\"))")),
                "op_ctx.rs seam call is ungated"
            );
        }

        // Any other file naming the seam (outside this file and the sims).
        let p2p = include_str!("../node/network_bridge/p2p_protoc.rs");
        let through_wrappers = p2p.matches("reply_key_fault_injection::outbound(").count()
            + p2p
                .matches("reply_key_fault_injection::outbound_embedded(")
                .count();
        assert_eq!(
            p2p.matches("reply_key_fault_injection").count(),
            through_wrappers,
            "p2p_protoc.rs must reach the seam only through `outbound` and `outbound_embedded`"
        );
        assert_eq!(
            p2p.matches("reply_key_fault_injection::outbound(").count(),
            1,
            "the header message is rewritten at the one send site"
        );
        // Both stream sends (StreamSend and PipeStream) rewrite the header
        // copy in the first fragment.
        assert_eq!(
            p2p.matches("reply_key_fault_injection::outbound_embedded(")
                .count(),
            2
        );
    }

    #[test]
    fn outbound_is_the_identity_without_the_testing_feature() {
        let own = include_str!("reply_key_fault_injection.rs");
        let body = own
            .split("pub(crate) fn outbound(")
            .nth(1)
            .expect("outbound present");
        let body = body.split("\n}\n").next().unwrap();
        let (gated, ungated) = body
            .split_once("#[cfg(not(any(test, feature = \"testing\")))]")
            .expect("outbound has a non-testing branch");
        assert!(
            gated.contains("seam::rewrite"),
            "testing branch must call the seam"
        );
        assert!(
            !ungated.contains("rewrite") && !ungated.contains("seam"),
            "the non-testing branch must not touch the seam: {ungated}"
        );
        assert!(
            ungated.contains("msg"),
            "the non-testing branch returns the message"
        );
    }

    #[test]
    fn outbound_embedded_is_the_identity_without_the_testing_feature() {
        let own = include_str!("reply_key_fault_injection.rs");
        let body = own
            .split("pub(crate) fn outbound_embedded(")
            .nth(1)
            .expect("outbound_embedded present");
        let body = body.split("\n}\n").next().unwrap();
        let (gated, ungated) = body
            .split_once("#[cfg(not(any(test, feature = \"testing\")))]")
            .expect("outbound_embedded has a non-testing branch");
        assert!(
            gated.contains("seam::rewrite_embedded"),
            "testing branch must call the seam"
        );
        assert!(
            !ungated.contains("rewrite") && !ungated.contains("seam"),
            "the non-testing branch must not touch the seam: {ungated}"
        );
        assert!(
            ungated.contains("metadata"),
            "the non-testing branch returns the metadata"
        );
    }
}
