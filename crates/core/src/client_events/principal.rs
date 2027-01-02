//! Who is calling the client API.
//!
//! [`ClientPeer`] says how a request reached the node; [`Principal`] says who
//! the node takes the caller to be. [`resolve_principal`] is the one place that
//! decides it, for the client API connection (`connection_info`) and for the
//! permission routes alike.

use super::client_peer::ClientPeer;
use super::websocket::{UserTokenDecision, decide_user_token, derive_user_context};
use crate::wasm_runtime::{UserId, UserSecretContext};

/// Who is calling.
///
/// On a single-user node, "the owner" and "a caller on this host" are the same
/// set of connections, so the owner is decided from the peer. A hosted node has
/// no owner on its client API: each caller is the user named by the token it
/// presents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Principal {
    /// The node's own user: a caller on this host, on a node that is not
    /// hosted. May see every permission prompt and use the owner-only routes
    /// (import, telemetry, bandwidth).
    Owner,
    /// A hosted node's user, named by a token the node honoured over a secure
    /// connection. Sees only their own prompts.
    User(UserId),
    /// A caller the node does not identify. On a node that is not hosted, a
    /// caller from another machine (a LAN client the source CIDR allow-list
    /// admits); it may use the web and WebSocket routes, never the owner-only
    /// ones. On a hosted node, a caller with no token; the shell and other
    /// HTTP routes serve it, and the client API and permission routes refuse
    /// it.
    Anonymous,
}

impl Principal {
    /// The principal of a caller that presented no token, or whose token the
    /// node ignores: the owner when the node is not hosted and the caller is
    /// on this host, anonymous otherwise. A missing peer is not on this host.
    pub(crate) fn without_token(hosted: bool, peer: Option<ClientPeer>) -> Self {
        if !hosted && peer.is_some_and(|p| p.is_same_host()) {
            Principal::Owner
        } else {
            Principal::Anonymous
        }
    }

    /// Whether this is the node's own user.
    pub(crate) fn is_node_owner(self) -> bool {
        self == Principal::Owner
    }

    /// Whether this principal may see, and answer, a permission prompt raised
    /// for `owner` (`None` for a prompt that belongs to no hosted user).
    pub(crate) fn may_see(self, owner: Option<UserId>) -> bool {
        match self {
            Principal::Owner => true,
            Principal::User(id) => owner == Some(id),
            Principal::Anonymous => false,
        }
    }
}

/// A resolved caller: who it is, and for a hosted user the secret namespace
/// its delegate operations run in.
#[derive(Debug)]
pub(crate) struct ResolvedCaller {
    pub(crate) principal: Principal,
    /// `Some` exactly when `principal` is [`Principal::User`].
    pub(crate) user_context: Option<UserSecretContext>,
}

/// Why a caller was refused before anyone could tell who it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrincipalRefusal {
    /// A hosted node was given a user token over a connection that is not
    /// demonstrably secure ([`decide_user_token`]). Refused rather than
    /// dropped, so the user does not silently land in the wrong namespace.
    InsecureToken,
}

/// Decide who is calling.
///
/// - Not hosted: [`Principal::without_token`]; any token is ignored, as it
///   always was there.
/// - Hosted, no token (or an empty one): [`Principal::Anonymous`]. Whether
///   that is refused is the route's decision: the shell needs no token, while
///   the client API (`websocket_commands`) and the permission routes require
///   one.
/// - Hosted, a token over a secure connection: [`Principal::User`], with the
///   user's secret context.
/// - Hosted, a token over an insecure connection:
///   [`PrincipalRefusal::InsecureToken`].
///
/// "Secure" is [`decide_user_token`]'s rule: a same-host peer carrying
/// `X-Forwarded-Proto: https`. The token is never logged.
pub(crate) fn resolve_principal(
    hosted: bool,
    peer: Option<ClientPeer>,
    token: Option<&str>,
    xfp_https: bool,
) -> Result<ResolvedCaller, PrincipalRefusal> {
    let has_token = token.is_some_and(|t| !t.is_empty());
    match decide_user_token(hosted, has_token, peer, xfp_https) {
        UserTokenDecision::Honor => {
            // `Honor` implies a hosted node and a non-empty token, for which
            // `derive_user_context` returns `Some`. If it ever did not, the
            // caller stays unidentified rather than being given a namespace.
            let user_context = derive_user_context(hosted, token);
            let principal = match &user_context {
                Some(ctx) => Principal::User(*ctx.user_id()),
                None => Principal::Anonymous,
            };
            Ok(ResolvedCaller {
                principal,
                user_context,
            })
        }
        UserTokenDecision::Local => Ok(ResolvedCaller {
            principal: Principal::without_token(hosted, peer),
            user_context: None,
        }),
        UserTokenDecision::RejectInsecure => Err(PrincipalRefusal::InsecureToken),
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;

    const TOKEN_A: &str = "token-a";
    const TOKEN_B: &str = "token-b";

    fn peer(addr: &str) -> Option<ClientPeer> {
        Some(ClientPeer::tcp(addr.parse::<SocketAddr>().unwrap()))
    }

    fn user(token: &str) -> Principal {
        Principal::User(*UserSecretContext::from_token(token.as_bytes()).user_id())
    }

    fn principal(
        hosted: bool,
        peer: Option<ClientPeer>,
        token: Option<&str>,
        xfp_https: bool,
    ) -> Result<Principal, PrincipalRefusal> {
        resolve_principal(hosted, peer, token, xfp_https).map(|r| {
            assert_eq!(
                r.user_context.is_some(),
                matches!(r.principal, Principal::User(_)),
                "a secret context goes with a hosted user and nothing else"
            );
            r.principal
        })
    }

    /// A node that is not hosted has one owner, the caller on this host, and
    /// ignores tokens. A caller from elsewhere, or with no peer, is anonymous:
    /// never refused here (LAN clients use the web routes), never the owner.
    ///
    /// FALSIFY: make `without_token` ignore `hosted` or the peer; the LAN,
    /// missing-peer or hosted rows below fail.
    #[test]
    fn a_node_that_is_not_hosted_owns_only_same_host_callers() {
        for token in [None, Some(""), Some(TOKEN_A)] {
            for xfp in [false, true] {
                for lo in ["127.0.0.1:1", "[::1]:1", "[::ffff:127.0.0.1]:1"] {
                    assert_eq!(principal(false, peer(lo), token, xfp), Ok(Principal::Owner));
                }
                for remote in ["192.168.1.20:1", "8.8.8.8:1", "[fe80::1]:1"] {
                    assert_eq!(
                        principal(false, peer(remote), token, xfp),
                        Ok(Principal::Anonymous),
                        "{remote}"
                    );
                }
                assert_eq!(principal(false, None, token, xfp), Ok(Principal::Anonymous));
            }
        }
    }

    /// A hosted node has no owner. A secure token names its user, no token
    /// leaves the caller anonymous, and a token over an insecure connection is
    /// refused.
    ///
    /// FALSIFY: return `Principal::Owner` for a same-host caller without a
    /// token on a hosted node, or derive the user without `decide_user_token`;
    /// the rows below fail.
    #[test]
    fn a_hosted_node_names_users_by_token_and_has_no_owner() {
        let lo = peer("127.0.0.1:1");
        assert_eq!(principal(true, lo, Some(TOKEN_A), true), Ok(user(TOKEN_A)));
        assert_eq!(principal(true, lo, Some(TOKEN_B), true), Ok(user(TOKEN_B)));
        assert_ne!(user(TOKEN_A), user(TOKEN_B));

        for p in [lo, peer("192.168.1.20:1"), None] {
            for token in [None, Some("")] {
                for xfp in [false, true] {
                    assert_eq!(principal(true, p, token, xfp), Ok(Principal::Anonymous));
                }
            }
        }

        let refused = Err(PrincipalRefusal::InsecureToken);
        assert_eq!(principal(true, lo, Some(TOKEN_A), false), refused);
        assert_eq!(
            principal(true, peer("192.168.1.20:1"), Some(TOKEN_A), true),
            refused
        );
        assert_eq!(principal(true, None, Some(TOKEN_A), true), refused);
    }

    /// The owner sees every prompt, a user only their own, and an anonymous
    /// caller none.
    #[test]
    fn prompts_are_visible_by_principal() {
        let (a, b) = (user(TOKEN_A), user(TOKEN_B));
        let (Principal::User(id_a), Principal::User(id_b)) = (a, b) else {
            unreachable!()
        };
        for owner in [None, Some(id_a), Some(id_b)] {
            assert!(Principal::Owner.may_see(owner));
            assert!(!Principal::Anonymous.may_see(owner));
        }
        assert!(a.may_see(Some(id_a)));
        assert!(!a.may_see(Some(id_b)));
        assert!(!a.may_see(None));
        assert!(Principal::Owner.is_node_owner());
        assert!(!a.is_node_owner());
        assert!(!Principal::Anonymous.is_node_owner());
    }
}
