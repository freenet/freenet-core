//! Registry mapping a delegate key to the client connections ("apps") that
//! talk to it, so notification-driven delegate invocations can route their
//! outbound [`ApplicationMessage`]s back to those apps.
//!
//! This is the mirror of [`crate::wasm_runtime::delegate_subscriptions`]:
//! that registry maps `contract -> delegates` (which delegates want
//! to hear about a contract's state changes); this registry maps
//! `delegate -> apps` (which client connections should receive the delegate's
//! resulting `ApplicationMessage`s).
//!
//! # Why it exists (issue #3275)
//!
//! When a delegate receives a `ContractNotification` (via the subscription
//! pipeline from #2830 / PR #3251) it may produce
//! [`OutboundDelegateMsg::ApplicationMessage`] responses intended for connected
//! apps. But a notification-driven invocation has no originating client request
//! to respond to — the delegate ran because a *contract* changed, not because a
//! client asked. Before this registry those messages were logged and dropped.
//!
//! An app establishes a routing path simply by talking to the delegate over its
//! WebSocket connection: any `DelegateRequest` that carries a notification
//! channel (`subscription_listener`) registers `(client, sender)` under the
//! delegate key. From then on, notification-driven `ApplicationMessage`s for
//! that delegate are pushed to the app's channel.
//!
//! # Bounded-collection invariants (`.claude/rules/code-style.md`)
//!
//! Both the number of apps per delegate ([`MAX_APPS_PER_DELEGATE`]) and the
//! number of delegates a single client may register with
//! ([`MAX_DELEGATES_PER_CLIENT`]) are capped, rejecting at insertion. Without
//! caps a client could open unbounded channels or a delegate could accrue
//! unbounded fan-out targets — an amplification vector.
//!
//! # Lifetime: a registration never outlives its connection
//!
//! A registration is removed when its connection goes away (or the delegate is
//! unregistered), never because it has been idle. Clean disconnects
//! ([`remove_client`], which every exit of the WebSocket connection task's main
//! loop triggers) and delegate unregistration ([`remove_delegate`]) purge
//! eagerly. The backstop for a connection that ended
//! without that event (a cancelled or panicked task) is the channel itself: the
//! receiving end lives in the connection task's listener map, so once the task
//! is gone the sender reports closed, and [`sweep_closed`] and [`route_to_apps_for`]
//! prune it. Two tests in `client_events::websocket` pin that the task drops
//! those receivers when the client goes away, with a close frame
//! (`client_disconnect_drops_listeners_and_notifies_the_node`) and without one
//! (`client_vanishing_without_close_frame_drops_listeners`).
//!
//! This is the lifecycle-event bound the AGENTS.md cleanup rule allows: the
//! bound is the connection's lifetime, not a TTL. What bounds that lifetime:
//!
//!  * A client that stops answering is cut off by the connection task, whether
//!    it vanished without closing or its TCP stack stays up but it no longer
//!    reads. The task pings every 30 s and closes the connection once a ping
//!    has gone unanswered for `WEBSOCKET_CLIENT_IDLE_DEADLINE` (5 minutes,
//!    #5922); a send into a full socket buffer times out sooner. This holds
//!    behind a reverse proxy too, since the client answers the pings.
//!  * A client that keeps answering pings keeps its connection for as long as
//!    it likes. Nothing in the node bounds that in time.
//!
//! That is acceptable because the registration is not what such a client holds
//! open. Its connection, task, socket buffers and contract subscriptions live
//! exactly as long, with or without this registry. A registration adds that
//! request's notification channel and its listener entry, within the caps
//! below. What the registry must never do is keep a registration usable past
//! its connection, and it does not: once the connection is gone the channel is
//! closed, so the registration can deliver nothing, and it is pruned by the
//! next new registration for its delegate, sweep, or delivery attempt.
//!
//! An earlier revision expired a registration 30 minutes after the app's last
//! `ApplicationMessages` request. That evicted exactly the legitimate case, an
//! app that registers once and then only listens, which silently stopped
//! receiving pushes while still connected. It bounded nothing an abuser cares
//! about either: re-sending one request restamped the TTL, so anyone could
//! already hold slots indefinitely. Registry state is bounded per delegate and
//! per connection by the caps below, not by age.
//!
//! One consequence is a real trade-off rather than a free win: a slot in
//! [`MAX_APPS_PER_DELEGATE`] or [`MAX_DELEGATES_PER_CLIENT`] is now held for
//! the life of the connection rather than for 30 minutes after its last
//! request, and both caps refuse newcomers. Behind a colocated reverse proxy
//! every client is `Local` (see `ConnectionScope::from_peer`), so
//! [`LOCAL_RESERVED_SLOTS`] does not help there, and the 129th concurrent
//! connection to one delegate is refused until one of the 128 disconnects. A
//! hosted node, where that proxy is the normal deployment, gets a higher cap
//! shared by its users ([`MAX_HOSTED_APPS_PER_DELEGATE`]). The refusal is
//! silent to the app: its direct replies still arrive, but it gets no pushes.
//! (On a hosted node it loses nothing today: the node starts no delegate run
//! of its own there, so there are no pushes to miss.) Registration also
//! happens before the executor checks that the delegate exists, so a request
//! to a key that is not installed holds a per-client slot for the connection's
//! life too. Under the TTL a newcomer got a slot only once an idle incumbent
//! had been silently cut off, which is the bug this replaced.
//!
//! This is a deliberate exception to the rule in `.claude/rules/code-style.md`
//! and `bug-prevention-patterns.md` that a cap over entries that do not age out
//! must evict rather than refuse. Evicting here means silently cutting off a
//! connected app, which is this bug. The cap is kept honest instead by never
//! counting a dead registration: [`register_app`] prunes closed channels for
//! the delegate before applying it.

use std::sync::LazyLock;

use dashmap::DashMap;
use freenet_stdlib::prelude::{ContractInstanceId, DelegateKey};
use tokio::sync::mpsc;

use crate::client_events::{ClientId, HostNotification, HostResult};
use crate::util::log_limiter::LogLimiter;
use crate::wasm_runtime::UserId;

/// Maximum number of distinct client connections that may register with a
/// single delegate. Caps notification fan-out cost per delegate.
///
/// On a hosted node this is what ONE user may hold; the delegate as a whole is
/// bounded by [`MAX_HOSTED_APPS_PER_DELEGATE`].
pub(crate) const MAX_APPS_PER_DELEGATE: usize = 128;

/// Maximum number of client connections, over all users, that may register
/// with a single delegate on a hosted node.
///
/// Every visitor of a hosted node uses the same few delegates (each River
/// visitor registers with River's), so the ordinary cap is a cap on visitors
/// there. try.freenet.org reached it on 2026-12-25, with its own cap set at
/// 200 active users; this leaves room for about twenty times that. (A contract
/// has its own limit on subscribed clients, `MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT`
/// on hosted nodes and `MAX_SUBSCRIBERS_PER_CONTRACT` otherwise.)
///
/// The cost it bounds: a registration is a small struct that keeps one
/// notification channel and its listener entry alive, and output goes to one
/// user's registrations only ([`Recipients::User`]), so a run costs one pass
/// over the list and at most [`MAX_APPS_PER_DELEGATE`] sends.
pub(crate) const MAX_HOSTED_APPS_PER_DELEGATE: usize = 4096;

/// Slots within [`MAX_APPS_PER_DELEGATE`] that only LOCAL registrations may
/// occupy.
///
/// Without this, a pre-existing denial of service is reachable purely off-host
/// and needs no unclean disconnect: an off-host caller simply HOLDS
/// `MAX_APPS_PER_DELEGATE` connections open, sends one `ApplicationMessages` on
/// each, and every slot is filled by live `Remote` registrations that
/// [`route_to_apps_for`] will never deliver to. The legitimate LOCAL app is then
/// refused at the cap indefinitely. The dead-channel prune does not help,
/// because nothing here is dead.
///
/// Capping `Remote` occupancy below the total leaves this many slots that only a
/// local client can take, so the local app can always register over off-host
/// clients (behind a colocated reverse proxy every client is local; see the
/// module docs). 32 is far above
/// the real local count (usually one app, occasionally a few) while still
/// leaving 96 for off-host clients, which register successfully and simply
/// receive no pushed output.
pub(crate) const LOCAL_RESERVED_SLOTS: usize = 32;

/// Maximum number of distinct delegates a single client may register with.
/// Prevents a resource-spreading attack where one client registers with many
/// delegates to hold many channels.
pub(crate) const MAX_DELEGATES_PER_CLIENT: usize = 256;

/// Who made a registration, from the perspective that decides whether it may
/// receive a delegate's notification output.
///
/// Registrations are a push channel for a delegate's output, and that output is
/// the delegate's app's data. Before GHSA-824h-7x5x-wfmf there was no such
/// distinction and [`route_to_apps_for`] fanned every notification to EVERY
/// registration, so any client that sent one `ApplicationMessages` request to a
/// delegate received its subsequent output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppIdentity {
    /// Registered over a connection the node proved is local. Eligible to
    /// receive the delegate's output.
    ///
    /// Deliberately carries NO contract id. An earlier revision kept the
    /// connection's attested app identity here "for diagnostics", but nothing
    /// read it — a field justified as diagnostic that nothing diagnoses is dead
    /// weight that also invites the next reader to gate on it, which is exactly
    /// what [`route_to_apps_for`] explains must not happen.
    Local,
    /// Not provably local. Recorded so the caps and pruning stay identical,
    /// but never a delivery target.
    Remote,
}

impl AppIdentity {
    fn may_receive(self) -> bool {
        matches!(self, Self::Local)
    }
}

/// Limit the refusal lines in [`register_app_for_user`]. A refused client is
/// refused again on every request it sends: 128 full slots wrote about 100
/// lines a minute on try.freenet.org. One limiter per reason, so a common
/// refusal does not hide a rare one. They are shared by all delegates, so the
/// `suppressed` count may include refusals from others than the one named.
static AT_CAP_LOG: LogLimiter = LogLimiter::once_a_minute();
static AT_USER_CAP_LOG: LogLimiter = LogLimiter::once_a_minute();
static AT_OFF_HOST_CAP_LOG: LogLimiter = LogLimiter::once_a_minute();
static AT_CLIENT_CAP_LOG: LogLimiter = LogLimiter::once_a_minute();

/// One app's registration with a delegate: where to push messages and who
/// registered it.
struct AppRegistration {
    client_id: ClientId,
    identity: AppIdentity,
    /// Whether this registration has already reported being withheld from
    /// delivery. Read and set ONLY through
    /// [`AppRegistration::latch_withhold_report`], so the report stays
    /// once-per-registration rather than once-per-notification. See
    /// [`route_to_apps_for`].
    withhold_logged: bool,
    /// Whether this registration has already reported a full channel since its
    /// last successful delivery. Set ONLY through
    /// [`AppRegistration::latch_full_report`] and cleared on delivery. See
    /// [`route_to_apps_for`].
    full_logged: bool,
    /// The hosted user whose connection registered, or `None` outside hosted
    /// mode (a hosted node's client API serves only connections with a user
    /// token). A hosted user's `UnregisterDelegate` removes only that user's
    /// registrations: those of the app that sent it
    /// ([`remove_user_app_registrations`]), or all of them if it came from no
    /// app ([`remove_user_registrations`]).
    ///
    /// Only the user's id, never the user's secret: routing needs to know whose
    /// registration this is, and nothing here runs a delegate.
    user: Option<UserId>,
    /// The web app the registering connection was attested as, recorded only
    /// for a LOCAL connection (`None` for a tokenless local client, the node
    /// owner's own tools, and for every `Remote` one). A registration with an
    /// app receives a delegate's output only when that app is one the output
    /// serves ([`Recipients`]); a tokenless local registration receives it as
    /// before.
    app: Option<ContractInstanceId>,
    sender: mpsc::Sender<HostNotification>,
}

impl AppRegistration {
    /// Claim the right to emit this registration's withheld-from-delivery
    /// report: `true` exactly once, `false` on every later call.
    ///
    /// A method rather than an inline `if` on purpose. The guard and the flag
    /// write belong together — inlined, deleting the `if` while keeping the
    /// assignment still sets the flag, so a test that inspects the flag passes
    /// while the line has silently become once-per-notification. Bundled here,
    /// that edit instead leaves this method uncalled, which is a `dead_code`
    /// error under the crate's `-D warnings` build, and the returned sequence is
    /// directly testable.
    fn latch_withhold_report(&mut self) -> bool {
        if self.withhold_logged {
            return false;
        }
        self.withhold_logged = true;
        true
    }

    /// Claim the right to report this registration's channel as full: `true`
    /// once, then `false` until a delivery succeeds and clears the flag. A
    /// method for the same reason as [`Self::latch_withhold_report`].
    fn latch_full_report(&mut self) -> bool {
        if self.full_logged {
            return false;
        }
        self.full_logged = true;
        true
    }
}

/// `delegate -> [app registrations]`.
///
/// A `Vec` (not a map keyed by `ClientId`) because the expected cardinality is
/// small (one app, occasionally a few) and we iterate the whole list on every
/// notification fan-out anyway. Bounded by [`MAX_APPS_PER_DELEGATE`], or by
/// [`MAX_HOSTED_APPS_PER_DELEGATE`] on a hosted node.
static DELEGATE_APPS: LazyLock<DashMap<DelegateKey, Vec<AppRegistration>>> =
    LazyLock::new(crate::util::compact_dashmap);

/// `client -> number of delegates it is registered with`, for O(1)
/// per-client cap enforcement without scanning [`DELEGATE_APPS`].
static CLIENT_REGISTRATION_COUNTS: LazyLock<DashMap<ClientId, usize>> =
    LazyLock::new(crate::util::compact_dashmap);

/// Register `client_id`'s notification channel with `delegate_key`, or replace
/// its channel if already registered.
///
/// Returns `false` (and does not register) when the per-key, per-user, off-host
/// or per-client cap would be exceeded, having logged it (at most once a minute
/// per reason). Re-registering an
/// existing `(delegate, client)` pair always succeeds and replaces the sender:
/// each request carries a fresh channel, and the one it replaces is dropped.
#[cfg(test)]
pub(crate) fn register_app(
    delegate_key: &DelegateKey,
    client_id: ClientId,
    identity: AppIdentity,
    sender: mpsc::Sender<HostNotification>,
) -> bool {
    register_app_for_user(delegate_key, client_id, identity, None, None, sender)
}

/// [`register_app`], recording the hosted user whose connection registered
/// and the app it was attested as (`app`, only for a local connection; it is
/// dropped for a `Remote` one).
pub(crate) fn register_app_for_user(
    delegate_key: &DelegateKey,
    client_id: ClientId,
    identity: AppIdentity,
    user: Option<UserId>,
    app: Option<ContractInstanceId>,
    sender: mpsc::Sender<HostNotification>,
) -> bool {
    // An app claim is only meaningful on a connection the node proved local.
    let app = if identity.may_receive() { app } else { None };
    let mut apps = DELEGATE_APPS.entry(delegate_key.clone()).or_default();

    // Refresh path: already registered → update sender, no cap change.
    if let Some(existing) = apps.iter_mut().find(|a| a.client_id == client_id) {
        existing.sender = sender;
        existing.identity = identity;
        existing.user = user;
        existing.app = app;
        // `full_logged` is left alone: the fresh channel has room (it holds at
        // most the request's own reply), so the next delivery succeeds and
        // clears it, and the next stall on the new channel is reported.
        // A refresh is the same connection, so do NOT re-arm the withhold log:
        // an app that talks to a delegate in a loop would otherwise defeat the
        // once-per-registration bound.
        return true;
    }

    // A slot held by a dead registration must not count against the caps
    // below. Without this, a connection that ended without a clean disconnect
    // keeps refusing newcomers until the next notification-path sweep, which
    // runs only when some delegate on the node is notified and so may never
    // come on a quiet node. Only this delegate's list is pruned. O(n) over a
    // list bounded by the per-key cap, on a path that already scans it.
    let mut closed: Vec<ClientId> = Vec::new();
    apps.retain(|a| {
        let keep = !a.sender.is_closed();
        if !keep {
            closed.push(a.client_id);
        }
        keep
    });
    for dead in closed {
        decrement_client_count(dead);
    }

    // New registration for this delegate: enforce per-key cap. Only a hosted
    // node's connections carry a user, so only they get the hosted cap.
    let cap = if user.is_some() {
        MAX_HOSTED_APPS_PER_DELEGATE
    } else {
        MAX_APPS_PER_DELEGATE
    };
    if apps.len() >= cap {
        if let Some(suppressed) = AT_CAP_LOG.permit() {
            tracing::warn!(
                delegate = %delegate_key,
                %client_id,
                cap,
                suppressed,
                "Rejecting app registration: delegate at max apps. The app gets \
                 replies but no pushes. Logged at most once a minute"
            );
        }
        return false;
    }

    // The hosted cap is shared by every user, so hold each one to what an
    // ordinary node allows. User tokens are free to mint, so this stops one
    // user's many tabs, not a determined client; the per-key cap bounds that.
    if user.is_some() && apps.iter().filter(|a| a.user == user).count() >= MAX_APPS_PER_DELEGATE {
        if let Some(suppressed) = AT_USER_CAP_LOG.permit() {
            tracing::warn!(
                delegate = %delegate_key,
                %client_id,
                cap = MAX_APPS_PER_DELEGATE,
                suppressed,
                "Rejecting app registration: hosted user at max apps for this \
                 delegate. Logged at most once a minute"
            );
        }
        return false;
    }

    // LOCAL SLOT RESERVATION (see `LOCAL_RESERVED_SLOTS`). Off-host
    // registrations are capped BELOW the total, so holding connections open can
    // never crowd the local app out of the registry. Counted over `Remote`
    // entries only, so a delegate legitimately used by many local clients is
    // unaffected. O(n) over a list bounded by the per-key cap, on a path
    // that already scans it for the refresh check above.
    if !identity.may_receive() {
        let remote_occupancy = apps.iter().filter(|a| !a.identity.may_receive()).count();
        if remote_occupancy >= MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS {
            if let Some(suppressed) = AT_OFF_HOST_CAP_LOG.permit() {
                tracing::warn!(
                    delegate = %delegate_key,
                    %client_id,
                    cap = MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS,
                    suppressed,
                    "Rejecting non-local app registration: at the off-host cap, which \
                     exists so a local app can always register (GHSA-824h-7x5x-wfmf). \
                     Logged at most once a minute"
                );
            }
            return false;
        }
    }

    // Enforce per-client cap.
    let mut count = CLIENT_REGISTRATION_COUNTS.entry(client_id).or_insert(0);
    if *count >= MAX_DELEGATES_PER_CLIENT {
        if let Some(suppressed) = AT_CLIENT_CAP_LOG.permit() {
            tracing::warn!(
                delegate = %delegate_key,
                %client_id,
                cap = MAX_DELEGATES_PER_CLIENT,
                suppressed,
                "Rejecting app registration: client at max delegate registrations. \
                 Logged at most once a minute"
            );
        }
        // Do not leave behind an empty entry for a delegate this client was
        // refused on (one `or_default` just created, or one the prune above
        // emptied): nothing else removes it until the next notification-path
        // sweep. `remove_if` re-checks emptiness under the shard lock, so a
        // concurrent registration that landed in between is kept.
        drop(count);
        let now_empty = apps.is_empty();
        drop(apps);
        if now_empty {
            DELEGATE_APPS.remove_if(delegate_key, |_, v| v.is_empty());
        }
        return false;
    }

    apps.push(AppRegistration {
        client_id,
        identity,
        withhold_logged: false,
        full_logged: false,
        user,
        app,
        sender,
    });
    *count += 1;
    true
}

/// Route a notification-driven `ApplicationMessage` (already wrapped in a
/// [`HostResult`]) to the LOCAL registrations for `delegate_key` that
/// `recipients` names: local ones on a node that is not hosted
/// ([`Recipients::Local`]), only the run's own user's on a hosted node
/// ([`Recipients::User`]), since there every delegate run belongs to a user.
/// Within those, a registration made by an attested app receives the message
/// only if that app is one the output serves; a tokenless local registration
/// receives it regardless. A registration that is not a recipient is skipped
/// after the same closed-channel prune every registration gets, so a filter
/// never leaves a dead registration holding a slot.
///
/// A registration from a connection the node could not prove is local is
/// skipped: before GHSA-824h-7x5x-wfmf, sending a delegate one
/// `ApplicationMessages` request subscribed you to its output, so any off-host
/// caller could harvest a local app's delegate traffic.
///
/// # Which app identity the app filter matches against
///
/// NOT the delegate's first-registration origin record. That record is
/// first-writer-wins and IMMUTABLE (`redb.rs`), so matching on it would let
/// anyone who registers a delegate first (its WASM and params are public, so
/// the key is derivable) cut the legitimate app off for good, and would break
/// an app that re-keys its UI container, whose contract id can never match the
/// frozen record. That rule was implemented once and reverted for exactly
/// those reasons.
///
/// The served set comes from records an app cannot write for itself (see
/// `contract::served_apps`): the apps whose runs made the delegate subscribe
/// to the notifying contract (the delegate's own code chose to act for them),
/// the apps the user granted background runs, and the app whose delegate
/// created this one. A local client with no app identity is not separated
/// from anything: it receives the output as it always has, because it is the
/// node owner's own tooling. "Local" means this HOST, not this USER.
///
/// Uses `try_send` (never `.await`) so it is safe to call from the
/// single-threaded contract-handling loop: a message to a full channel is
/// dropped (the registration is kept, and the stall is logged once per run of
/// full sends), never blocking the loop (see `.claude/rules/channel-safety.md`).
/// Returns the number of apps the message was delivered to. Closed channels are
/// pruned as a side effect (the client is gone).
pub(crate) fn route_to_apps_for(
    delegate_key: &DelegateKey,
    recipients: Recipients<'_>,
    message: HostResult,
) -> usize {
    let Some(mut apps) = DELEGATE_APPS.get_mut(delegate_key) else {
        return 0;
    };

    let shared_message = HostNotification::shared(message);
    let mut delivered = 0usize;
    let mut closed_clients: Vec<ClientId> = Vec::new();

    apps.retain_mut(|app| {
        if !app.identity.may_receive() {
            // PRUNE BEFORE SKIP (GHSA-824h-7x5x-wfmf).
            //
            // Before this fix the `try_send` below was what reaped
            // registrations whose client had vanished without a clean
            // disconnect. Skipping ahead of it would mean a non-local
            // registration is only reaped by the next `sweep_closed` or
            // registration for this delegate.
            // `is_closed()` gives the same liveness signal `try_send` gave,
            // without delivering anything.
            //
            // SCOPE OF THIS PRUNE, precisely: it reaps CLOSED senders only. It
            // does NOT close the slot-exhaustion DoS, because the cheaper attack
            // holds its connections OPEN and nothing here is dead.
            // `LOCAL_RESERVED_SLOTS` is what makes that attack a non-problem for
            // off-host connections (see its docs for the proxy caveat); the
            // two are complementary and neither substitutes for the other.
            if app.sender.is_closed() {
                closed_clients.push(app.client_id);
                return false;
            }
            // Report ONCE per registration, not once per message. This line
            // ships (`release_max_level_info`) and the fan-out runs per
            // contract-state change, so a per-message log would let an attacker
            // turn every room update into one line per parked connection. The
            // flag lives on the registration, so the off-host cap bounds the
            // total.
            if app.latch_withhold_report() {
                tracing::info!(
                    delegate = %delegate_key,
                    client_id = %app.client_id,
                    "Withholding delegate notifications from a non-local \
                     registration (GHSA-824h-7x5x-wfmf); the client is connected \
                     but off-host. Logged once per registration."
                );
            }
            return true;
        }
        if !recipients.includes(app.user.as_ref(), app.app.as_ref()) {
            // Another user's registration (or a user-less one when routing to a
            // user), or another app's. Same prune as above, then skip without
            // delivering.
            if app.sender.is_closed() {
                closed_clients.push(app.client_id);
                return false;
            }
            return true;
        }
        match app.sender.try_send(shared_message.clone()) {
            Ok(()) => {
                app.full_logged = false;
                delivered += 1;
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Once per run of full sends, not once per message. A
                // connection that is alive but not reading keeps its
                // registration for as long as it stays connected (module docs),
                // and this fan-out runs per contract-state change, so a
                // per-message line would repeat for that whole time.
                if app.latch_full_report() {
                    tracing::warn!(
                        delegate = %delegate_key,
                        client_id = %app.client_id,
                        "App notification channel full — delegate ApplicationMessages \
                         dropped until the app drains it. Logged once per run of \
                         full sends."
                    );
                }
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // Client disconnected without a clean event; drop the registration.
                closed_clients.push(app.client_id);
                false
            }
        }
    });

    let now_empty = apps.is_empty();
    drop(apps);

    for client_id in closed_clients {
        decrement_client_count(client_id);
    }
    if now_empty {
        DELEGATE_APPS.remove_if(delegate_key, |_, v| v.is_empty());
    }

    delivered
}

/// Which registrations a delegate's output may go to.
///
/// Both variants also carry `served`: the apps this output is for (the apps
/// the delegate subscribed to the notifying contract for, the apps granted
/// its background runs, the app whose delegate created it; see
/// `contract::served_apps`). A registration made by an attested app receives
/// the output only if that app is in `served`, so one local app does not
/// receive the output a delegate produces for another. A registration with no
/// app (a tokenless local client, the node owner's own tools) receives it as
/// it always has.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Recipients<'a> {
    /// Local registrations of the apps in `served`, plus tokenless local
    /// ones. The rule on a node that is not hosted, where no registration
    /// carries a user.
    Local { served: &'a [ContractInstanceId] },
    /// Only the local registrations of this hosted user, under the same app
    /// rule. The rule for a run on a hosted node: a run belongs to one user,
    /// and its output reaches only that user.
    User {
        user: &'a UserId,
        served: &'a [ContractInstanceId],
    },
}

impl Recipients<'_> {
    /// Whether a registration made by `user`, attested as `app`, is one of
    /// these recipients. Locality is checked separately, before this.
    fn includes(self, user: Option<&UserId>, app: Option<&ContractInstanceId>) -> bool {
        let (user_ok, served) = match self {
            Self::Local { served } => (true, served),
            Self::User {
                user: wanted,
                served,
            } => (user == Some(wanted), served),
        };
        user_ok && app.is_none_or(|app| served.contains(app))
    }
}

/// [`route_to_apps_for`] with [`Recipients::Local`] serving no app: reaches
/// only tokenless local registrations. Test-only: production routing always
/// names its recipients.
#[cfg(test)]
pub(crate) fn route_to_apps(delegate_key: &DelegateKey, message: HostResult) -> usize {
    route_to_apps_for(delegate_key, Recipients::Local { served: &[] }, message)
}

/// Remove every registration for `client_id` (clean disconnect).
pub(crate) fn remove_client(client_id: ClientId) {
    let mut removed_any = false;
    DELEGATE_APPS.retain(|_, apps| {
        let before = apps.len();
        apps.retain(|a| a.client_id != client_id);
        removed_any |= apps.len() != before;
        !apps.is_empty()
    });
    if removed_any {
        CLIENT_REGISTRATION_COUNTS.remove(&client_id);
    }
}

/// Remove all app registrations for `delegate_key` (delegate unregistered).
pub(crate) fn remove_delegate(delegate_key: &DelegateKey) {
    if let Some((_, apps)) = DELEGATE_APPS.remove(delegate_key) {
        for app in apps {
            decrement_client_count(app.client_id);
        }
    }
}

/// Remove `user`'s registrations for `delegate_key`, whatever their app,
/// leaving every other user's (a hosted user's connection with no app
/// unregistered the delegate).
pub(crate) fn remove_user_registrations(delegate_key: &DelegateKey, user: &UserId) {
    remove_registrations_where(delegate_key, |a| a.user.as_ref() == Some(user));
}

/// Remove the registrations `app` holds for `user` with `delegate_key`,
/// leaving the user's other apps' and every other user's (a hosted user's app
/// unregistered the delegate).
pub(crate) fn remove_user_app_registrations(
    delegate_key: &DelegateKey,
    user: &UserId,
    app: &ContractInstanceId,
) {
    remove_registrations_where(delegate_key, |a| {
        a.user.as_ref() == Some(user) && a.app.as_ref() == Some(app)
    });
}

/// Remove `app`'s registrations for `delegate_key`, leaving every other
/// app's (an app unregistered a delegate it does not own; see the
/// `UnregisterDelegate` arm in `executor/runtime/delegates.rs`).
pub(crate) fn remove_app_registrations(delegate_key: &DelegateKey, app: &ContractInstanceId) {
    remove_registrations_where(delegate_key, |a| a.app.as_ref() == Some(app));
}

/// Remove the registrations for `delegate_key` that `remove` selects, freeing
/// their clients' counts and dropping the delegate's entry if none is left.
fn remove_registrations_where(
    delegate_key: &DelegateKey,
    remove: impl Fn(&AppRegistration) -> bool,
) {
    let Some(mut apps) = DELEGATE_APPS.get_mut(delegate_key) else {
        return;
    };
    let mut removed: Vec<ClientId> = Vec::new();
    apps.retain(|a| {
        let keep = !remove(a);
        if !keep {
            removed.push(a.client_id);
        }
        keep
    });
    let now_empty = apps.is_empty();
    // `remove_if` locks the same shard, so the guard must go first.
    drop(apps);
    if now_empty {
        DELEGATE_APPS.remove_if(delegate_key, |_, v| v.is_empty());
    }
    for client in removed {
        decrement_client_count(client);
    }
}

/// Prune every registration whose channel is closed, across all delegates.
///
/// The backstop for connections that ended without a clean disconnect event.
/// [`route_to_apps_for`] prunes the same way, but only for the delegate it is
/// delivering for; this covers delegates that are not being routed to. An open
/// channel is never pruned, however long it has been idle: see the module docs.
pub(crate) fn sweep_closed() {
    let mut closed: Vec<ClientId> = Vec::new();
    DELEGATE_APPS.retain(|_, apps| {
        apps.retain(|a| {
            let keep = !a.sender.is_closed();
            if !keep {
                closed.push(a.client_id);
            }
            keep
        });
        !apps.is_empty()
    });
    for client_id in closed {
        decrement_client_count(client_id);
    }
}

/// Number of registrations for `delegate_key`, without pruning anything (unlike
/// [`route_to_apps_for`], which would reap a closed registration itself and so
/// cannot observe whether something else did).
#[cfg(test)]
pub(crate) fn registration_count(delegate_key: &DelegateKey) -> usize {
    DELEGATE_APPS.get(delegate_key).map_or(0, |apps| apps.len())
}

fn decrement_client_count(client_id: ClientId) {
    if let Some(mut count) = CLIENT_REGISTRATION_COUNTS.get_mut(&client_id) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            drop(count);
            CLIENT_REGISTRATION_COUNTS.remove_if(&client_id, |_, v| *v == 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wasm_runtime::UserSecretContext;
    use freenet_stdlib::prelude::CodeHash;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // The registry is a process-global (mirroring delegate_subscriptions), so
    // these unit tests run against SHARED state under plain `cargo test`'s
    // in-process parallelism. Each test therefore carves out its OWN key/id
    // namespace from a global counter instead of relying on clear_for_test()
    // for isolation (which would race with concurrently-running tests). Keys
    // and ClientIds from different tests never collide, so parallel execution
    // is safe without serialization.
    static NS: AtomicUsize = AtomicUsize::new(1);

    /// A block of 2^24 distinct delegate keys + client ids private to one test.
    struct Namespace(usize);
    impl Namespace {
        fn new() -> Self {
            Namespace(NS.fetch_add(1, Ordering::Relaxed))
        }
        fn key(&self, n: usize) -> DelegateKey {
            let mut bytes = [0u8; 32];
            bytes[0..8].copy_from_slice(&(self.0 as u64).to_le_bytes());
            bytes[8..16].copy_from_slice(&(n as u64).to_le_bytes());
            DelegateKey::new(bytes, CodeHash::new(bytes))
        }
        fn client(&self, n: usize) -> ClientId {
            // 24 low bits for the per-test index, rest for the namespace.
            ClientId((self.0 << 24) | (n & 0xFF_FFFF))
        }
    }

    fn host_msg() -> HostResult {
        use freenet_stdlib::client_api::HostResponse;
        use freenet_stdlib::prelude::{ApplicationMessage, OutboundDelegateMsg};
        Ok(HostResponse::DelegateResponse {
            key: DelegateKey::new([0u8; 32], CodeHash::new([0u8; 32])),
            values: vec![OutboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(vec![1]),
            )],
        })
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn register_and_route_delivers_to_app() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (tx, mut rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, tx));

        let delivered = route_to_apps(&dk, host_msg());
        assert_eq!(delivered, 1);
        assert!(rx.try_recv().is_ok(), "app must receive the message");
    }

    /// `remove_user_registrations` removes one user's registrations for a
    /// delegate and keeps every other one (another user's, and one with no
    /// user), frees the removed clients' per-client counts, and drops the
    /// delegate's entry once it is empty.
    ///
    /// FALSIFY by making `remove_user_registrations` keep or drop everything:
    /// one of the count assertions fails.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn remove_user_registrations_removes_only_that_users() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let ctx_a = UserSecretContext::from_token(b"registry-remove-user-a");
        let ctx_b = UserSecretContext::from_token(b"registry-remove-user-b");
        let (user_a, user_b) = (*ctx_a.user_id(), *ctx_b.user_id());
        let (tx_a, _rx_a) = mpsc::channel::<HostNotification>(4);
        let (tx_b, mut rx_b) = mpsc::channel::<HostNotification>(4);
        let (tx_none, mut rx_none) = mpsc::channel::<HostNotification>(4);
        assert!(register_app_for_user(
            &dk,
            ns.client(0),
            AppIdentity::Local,
            Some(*ctx_a.user_id()),
            None,
            tx_a
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(1),
            AppIdentity::Local,
            Some(*ctx_b.user_id()),
            None,
            tx_b
        ));
        assert!(register_app(&dk, ns.client(2), AppIdentity::Local, tx_none));
        assert_eq!(registration_count(&dk), 3);

        remove_user_registrations(&dk, &user_a);
        assert_eq!(
            registration_count(&dk),
            2,
            "only user A's registration goes"
        );
        assert!(
            CLIENT_REGISTRATION_COUNTS.get(&ns.client(0)).is_none(),
            "the removed client's per-client count is freed"
        );
        assert_eq!(route_to_apps(&dk, host_msg()), 2);
        assert!(rx_b.try_recv().is_ok(), "user B still receives pushes");
        assert!(rx_none.try_recv().is_ok(), "a user-less registration stays");

        assert_eq!(
            CLIENT_REGISTRATION_COUNTS.get(&ns.client(1)).map(|c| *c),
            Some(1),
            "user B's per-client count is untouched"
        );

        remove_user_registrations(&dk, &user_b);
        remove_client(ns.client(2));
        assert!(
            DELEGATE_APPS.get(&dk).is_none(),
            "an emptied delegate entry is dropped"
        );
    }

    /// A user's removal for one delegate takes every one of that user's
    /// registrations for it (one per connection), leaves the same user's
    /// registration with another delegate, and does not stop the user
    /// registering again.
    ///
    /// FALSIFY by removing only the first match, or by matching on the user
    /// alone across delegates: one of the count assertions fails.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn remove_user_registrations_takes_all_of_that_users_and_only_for_that_delegate() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let other = ns.key(1);
        let ctx = UserSecretContext::from_token(b"registry-remove-user-c");
        let user = *ctx.user_id();
        let (tx0, _rx0) = mpsc::channel::<HostNotification>(4);
        let (tx1, _rx1) = mpsc::channel::<HostNotification>(4);
        let (tx2, mut rx2) = mpsc::channel::<HostNotification>(4);
        assert!(register_app_for_user(
            &dk,
            ns.client(0),
            AppIdentity::Local,
            Some(*ctx.user_id()),
            None,
            tx0
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(1),
            AppIdentity::Local,
            Some(*ctx.user_id()),
            None,
            tx1
        ));
        assert!(register_app_for_user(
            &other,
            ns.client(2),
            AppIdentity::Local,
            Some(*ctx.user_id()),
            None,
            tx2
        ));

        remove_user_registrations(&dk, &user);
        assert_eq!(
            registration_count(&dk),
            0,
            "both of the user's connections go"
        );
        assert_eq!(registration_count(&other), 1, "the other delegate's stays");
        assert_eq!(route_to_apps(&other, host_msg()), 1);
        assert!(rx2.try_recv().is_ok());

        let (tx3, mut rx3) = mpsc::channel::<HostNotification>(4);
        assert!(
            register_app_for_user(
                &dk,
                ns.client(0),
                AppIdentity::Local,
                Some(*ctx.user_id()),
                None,
                tx3
            ),
            "the user can register again"
        );
        assert_eq!(route_to_apps(&dk, host_msg()), 1);
        assert!(rx3.try_recv().is_ok());

        remove_client(ns.client(0));
        remove_client(ns.client(2));
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn route_to_unknown_delegate_delivers_nothing() {
        let ns = Namespace::new();
        let delivered = route_to_apps(&ns.key(0), host_msg());
        assert_eq!(delivered, 0);
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn per_delegate_cap_rejects_excess_apps() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        // Receivers held for the whole test: a closed registration is fair game
        // for any concurrent test's `sweep_closed`, which would free a slot.
        let mut keepalive = Vec::new();
        for i in 0..MAX_APPS_PER_DELEGATE {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            keepalive.push(rx);
            assert!(register_app(&dk, ns.client(i), AppIdentity::Local, tx));
        }
        let (tx, _rx) = mpsc::channel::<HostNotification>(1);
        assert!(
            !register_app(
                &dk,
                ns.client(MAX_APPS_PER_DELEGATE),
                AppIdentity::Local,
                tx
            ),
            "registration past per-delegate cap must be rejected"
        );
    }

    /// Register `user`'s client `n` with `dk` over a fresh channel, the way a
    /// hosted connection does, returning the receiver when it is accepted.
    fn register_hosted(
        ns: &Namespace,
        dk: &DelegateKey,
        n: usize,
        user: &UserSecretContext,
    ) -> Option<mpsc::Receiver<HostNotification>> {
        let (tx, rx) = mpsc::channel::<HostNotification>(1);
        register_app_for_user(
            dk,
            ns.client(n),
            AppIdentity::Local,
            Some(*user.user_id()),
            None,
            tx,
        )
        .then_some(rx)
    }

    /// A hosted node serves many users of one delegate at once: visitors past
    /// the ordinary node's cap register too, and output for one of them still
    /// reaches only that one.
    ///
    /// FALSIFY by applying `MAX_APPS_PER_DELEGATE` to hosted registrations:
    /// user 128 is refused. FALSIFY the second half by making
    /// `Recipients::includes` ignore the user: every channel receives.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn hosted_users_past_the_ordinary_cap_register_and_output_stays_per_user() {
        const USERS: usize = MAX_APPS_PER_DELEGATE * 3;
        let ns = Namespace::new();
        let dk = ns.key(0);
        let users: Vec<_> = (0..USERS)
            .map(|n| UserSecretContext::from_token(format!("registry-many-{n}").as_bytes()))
            .collect();
        let mut receivers: Vec<_> = users
            .iter()
            .enumerate()
            .map(|(n, user)| {
                register_hosted(&ns, &dk, n, user)
                    .unwrap_or_else(|| panic!("hosted user {n} was refused"))
            })
            .collect();

        let last = USERS - 1;
        let delivered = route_to_apps_for(
            &dk,
            Recipients::User {
                user: users[last].user_id(),
                served: &[],
            },
            host_msg(),
        );
        assert_eq!(delivered, 1, "one user's output goes to one user");
        for (n, rx) in receivers.iter_mut().enumerate() {
            assert_eq!(rx.try_recv().is_ok(), n == last, "user {n}");
        }
        for n in 0..USERS {
            remove_client(ns.client(n));
        }
    }

    /// The higher hosted cap is shared by users, so one user is held to what an
    /// ordinary node allows and cannot take the slots of the rest.
    ///
    /// FALSIFY by dropping the per-user check: the refused registration below
    /// is accepted.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn one_hosted_user_is_held_to_the_ordinary_cap() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let greedy = UserSecretContext::from_token(b"registry-greedy");
        let other = UserSecretContext::from_token(b"registry-not-greedy");
        let mut held: Vec<_> = (0..MAX_APPS_PER_DELEGATE)
            .map(|n| register_hosted(&ns, &dk, n, &greedy).expect("below the per-user cap"))
            .collect();
        assert!(
            register_hosted(&ns, &dk, MAX_APPS_PER_DELEGATE, &greedy).is_none(),
            "one user must not register past the ordinary cap"
        );
        held.push(
            register_hosted(&ns, &dk, MAX_APPS_PER_DELEGATE + 1, &other)
                .expect("another user still registers"),
        );
        // Reconnecting frees the slot, so the refusal is not permanent.
        remove_client(ns.client(0));
        held.push(
            register_hosted(&ns, &dk, MAX_APPS_PER_DELEGATE, &greedy)
                .expect("a freed slot is usable again"),
        );
        for n in 0..=MAX_APPS_PER_DELEGATE + 1 {
            remove_client(ns.client(n));
        }
    }

    /// The hosted cap is a cap: the list, and so the cost of a pass over it,
    /// stays bounded however many users connect.
    ///
    /// FALSIFY by dropping the per-key check for hosted registrations: the
    /// last one is accepted.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn the_hosted_cap_refuses_users_past_it() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let user = |n: usize| UserSecretContext::from_token(format!("registry-cap-{n}").as_bytes());
        let held: Vec<_> = (0..MAX_HOSTED_APPS_PER_DELEGATE)
            .map(|n| register_hosted(&ns, &dk, n, &user(n)).expect("below the hosted cap"))
            .collect();
        let last = MAX_HOSTED_APPS_PER_DELEGATE;
        assert!(register_hosted(&ns, &dk, last, &user(last)).is_none());
        assert_eq!(registration_count(&dk), MAX_HOSTED_APPS_PER_DELEGATE);
        drop(held);
        remove_delegate(&dk);
    }

    /// A refused client is refused again on every request it sends, so no
    /// refusal may write a line each time, whichever limit it met.
    ///
    /// FALSIFY by logging every refusal of any one reason: 50 lines.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn repeated_refusals_do_not_repeat_the_log_line() {
        fn assert_one_line(limiter: &LogLimiter, text: &str, attempt: impl Fn() -> bool) {
            let (logs, _guard) = crate::util::test_log_capture::install();
            limiter.reset();
            for _ in 0..50 {
                assert!(!attempt(), "must be refused: {text}");
            }
            let lines = logs.lock().unwrap();
            let count = lines.iter().filter(|l| l.contains(text)).count();
            assert_eq!(count, 1, "50 refusals write one line: {text}");
        }

        let ns = Namespace::new();
        // Receivers stay alive in `held`, so no registration is pruned as dead.
        let mut held = Vec::new();
        let mut fill = |dk: &DelegateKey, client: usize, identity: AppIdentity| {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            held.push(rx);
            assert!(register_app(dk, ns.client(client), identity, tx));
        };
        let refused = |dk: &DelegateKey, client: usize, identity: AppIdentity| {
            let (tx, _rx) = mpsc::channel::<HostNotification>(1);
            register_app(dk, ns.client(client), identity, tx)
        };
        let newcomer = 1000;

        let full = ns.key(0);
        for n in 0..MAX_APPS_PER_DELEGATE {
            fill(&full, n, AppIdentity::Local);
        }
        assert_one_line(&AT_CAP_LOG, "delegate at max apps", || {
            refused(&full, newcomer, AppIdentity::Local)
        });

        let off_host = ns.key(1);
        for n in 0..MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS {
            fill(&off_host, n, AppIdentity::Remote);
        }
        assert_one_line(&AT_OFF_HOST_CAP_LOG, "at the off-host cap", || {
            refused(&off_host, newcomer, AppIdentity::Remote)
        });

        let busy_client = 2000;
        for n in 0..MAX_DELEGATES_PER_CLIENT {
            fill(&ns.key(10 + n), busy_client, AppIdentity::Local);
        }
        let one_more = ns.key(10 + MAX_DELEGATES_PER_CLIENT);
        assert_one_line(
            &AT_CLIENT_CAP_LOG,
            "client at max delegate registrations",
            || refused(&one_more, busy_client, AppIdentity::Local),
        );

        let hosted = ns.key(2);
        let user = UserSecretContext::from_token(b"registry-log-user");
        let _hosted_held: Vec<_> = (0..MAX_APPS_PER_DELEGATE)
            .map(|n| register_hosted(&ns, &hosted, n, &user).expect("below the per-user cap"))
            .collect();
        assert_one_line(&AT_USER_CAP_LOG, "hosted user at max apps", || {
            register_hosted(&ns, &hosted, newcomer, &user).is_some()
        });

        for n in (0..MAX_APPS_PER_DELEGATE).chain([busy_client]) {
            remove_client(ns.client(n));
        }
    }

    /// A dead registration does not hold a slot against a newcomer, even with
    /// no notification-path sweep in between. Slots are held for a
    /// connection's life, so a dead one left in place would refuse newcomers
    /// until some unrelated notification happened to sweep it.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn per_delegate_cap_does_not_count_dead_registrations() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let mut keepalive = Vec::new();
        for i in 0..MAX_APPS_PER_DELEGATE {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            keepalive.push(rx);
            assert!(register_app(&dk, ns.client(i), AppIdentity::Local, tx));
        }
        // One incumbent's connection ends without a clean disconnect.
        drop(keepalive.pop());

        let (tx, _rx) = mpsc::channel::<HostNotification>(1);
        assert!(
            register_app(
                &dk,
                ns.client(MAX_APPS_PER_DELEGATE),
                AppIdentity::Local,
                tx
            ),
            "a dead registration must not hold a slot against a newcomer"
        );
        assert_eq!(registration_count(&dk), MAX_APPS_PER_DELEGATE);
        assert!(
            CLIENT_REGISTRATION_COUNTS
                .get(&ns.client(MAX_APPS_PER_DELEGATE - 1))
                .is_none_or(|c| *c == 0),
            "the pruned client's registration count must be released"
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn per_client_cap_rejects_excess_delegates() {
        let ns = Namespace::new();
        let client = ns.client(0);
        // Held for the whole test, as in `per_delegate_cap_rejects_excess_apps`.
        let mut keepalive = Vec::new();
        for i in 0..MAX_DELEGATES_PER_CLIENT {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            keepalive.push(rx);
            assert!(register_app(&ns.key(i), client, AppIdentity::Local, tx));
        }
        let (tx, _rx) = mpsc::channel::<HostNotification>(1);
        assert!(
            !register_app(
                &ns.key(MAX_DELEGATES_PER_CLIENT),
                client,
                AppIdentity::Local,
                tx
            ),
            "registration past per-client cap must be rejected"
        );
        assert!(
            DELEGATE_APPS
                .get(&ns.key(MAX_DELEGATES_PER_CLIENT))
                .is_none(),
            "a refused registration must not leave an empty delegate entry behind"
        );

        // ...but the cleanup is for EMPTY entries only: refusing this client on
        // a delegate that holds another client's live registration must leave
        // that registration alone.
        let shared = ns.key(MAX_DELEGATES_PER_CLIENT + 1);
        let (other_tx, mut other_rx) = mpsc::channel::<HostNotification>(1);
        assert!(register_app(
            &shared,
            ns.client(1),
            AppIdentity::Local,
            other_tx
        ));
        let (tx, _rx2) = mpsc::channel::<HostNotification>(1);
        assert!(!register_app(&shared, client, AppIdentity::Local, tx));
        assert_eq!(registration_count(&shared), 1);
        assert_eq!(route_to_apps(&shared, host_msg()), 1);
        assert!(other_rx.try_recv().is_ok());
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn remove_client_frees_registrations() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let client = ns.client(0);
        let (tx, _rx) = mpsc::channel::<HostNotification>(1);
        assert!(register_app(&dk, client, AppIdentity::Local, tx));
        remove_client(client);
        assert_eq!(route_to_apps(&dk, host_msg()), 0);
        // Count freed, so client can register up to the cap again.
        for i in 0..MAX_DELEGATES_PER_CLIENT {
            let (tx, _rx) = mpsc::channel::<HostNotification>(1);
            assert!(register_app(&ns.key(i + 1), client, AppIdentity::Local, tx));
        }
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn closed_channel_is_pruned_on_route() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let client = ns.client(0);
        let (tx, rx) = mpsc::channel::<HostNotification>(1);
        assert!(register_app(&dk, client, AppIdentity::Local, tx));
        drop(rx); // client gone
        assert_eq!(route_to_apps(&dk, host_msg()), 0);
        // Registration pruned and client count freed: can fill cap again.
        for i in 0..MAX_DELEGATES_PER_CLIENT {
            let (t, _r) = mpsc::channel::<HostNotification>(1);
            assert!(register_app(&ns.key(i + 1), client, AppIdentity::Local, t));
        }
    }

    /// A registration whose connection ended without a clean disconnect is
    /// reaped by the sweep alone, and a live one beside it on the same delegate
    /// is untouched. Observed through `registration_count`, not `route_to_apps`,
    /// because routing prunes closed channels itself and would pass with the
    /// sweep deleted.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn sweep_prunes_closed_registration() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (dead_tx, dead_rx) = mpsc::channel::<HostNotification>(1);
        let (live_tx, mut live_rx) = mpsc::channel::<HostNotification>(1);
        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, dead_tx));
        assert!(register_app(&dk, ns.client(1), AppIdentity::Local, live_tx));
        drop(dead_rx);

        sweep_closed();
        assert_eq!(
            registration_count(&dk),
            1,
            "exactly the closed registration must be swept"
        );
        assert!(
            CLIENT_REGISTRATION_COUNTS
                .get(&ns.client(0))
                .is_none_or(|c| *c == 0),
            "sweeping must release the dead client's registration count"
        );
        assert_eq!(
            CLIENT_REGISTRATION_COUNTS.get(&ns.client(1)).map(|c| *c),
            Some(1),
            "the live client's count must be untouched"
        );
        assert_eq!(route_to_apps(&dk, host_msg()), 1);
        assert!(
            live_rx.try_recv().is_ok(),
            "the survivor must still deliver"
        );

        // Once the last registration goes, the delegate's entry goes with it,
        // or the map keeps one empty `Vec` per delegate ever registered.
        drop(live_rx);
        sweep_closed();
        assert!(
            DELEGATE_APPS.get(&dk).is_none(),
            "an emptied delegate entry must be removed"
        );
    }

    /// Regression (#5920): an app that registers once and then only listens
    /// must keep receiving pushes. A 30-minute TTL on the last
    /// `ApplicationMessages` request used to drop such an app while it was
    /// still connected. The day-long `advance` catches a TTL reintroduced on
    /// `tokio::time`; the assertion itself is that an open channel is never
    /// swept.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn idle_live_registration_still_receives_pushes() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (tx, mut rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, tx));
        // An off-host registration lives by the same rule: it is never a
        // delivery target, but it is not reaped while connected either.
        let (remote_tx, _remote_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(
            &dk,
            ns.client(1),
            AppIdentity::Remote,
            remote_tx
        ));

        // A day with no further `ApplicationMessages`: the apps only listen.
        tokio::time::advance(std::time::Duration::from_secs(24 * 60 * 60)).await;
        sweep_closed();
        assert_eq!(registration_count(&dk), 2);
        assert_eq!(
            route_to_apps(&dk, host_msg()),
            1,
            "a connected app must keep receiving pushes however long it has \
             been since it last talked to the delegate"
        );
        assert!(rx.try_recv().is_ok());
    }

    /// Re-registering replaces the channel. Liveness is judged on the CURRENT
    /// sender, so a refresh that kept the old one would get a live app reaped as
    /// soon as the old channel's receiver went away.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn reregister_replaces_channel() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let client = ns.client(0);
        let (old_tx, old_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(&dk, client, AppIdentity::Local, old_tx));
        let (new_tx, mut new_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(&dk, client, AppIdentity::Local, new_tx));
        drop(old_rx);

        sweep_closed();
        assert_eq!(
            route_to_apps(&dk, host_msg()),
            1,
            "the refreshed registration must survive and deliver"
        );
        assert!(
            new_rx.try_recv().is_ok(),
            "delivery must use the new channel"
        );
    }

    // -----------------------------------------------------------------------
    // GHSA-824h-7x5x-wfmf, gap 2 (delegate app registry).
    //
    // Registration is open to anyone — it is how a client asks to be pushed to
    // — and it happens BEFORE the request is dispatched, so it cannot be gated
    // on the delegate accepting the caller. The gate has to be on DELIVERY.
    //
    // Delivery keys on LOCALITY, not on the app's attested identity. An earlier
    // revision matched the registration's origin against the delegate's durable
    // first-registration record and was reverted: that record is
    // first-writer-wins and immutable, so matching on it created a permanent,
    // remotely-triggerable denial of service and broke apps that re-key. See
    // `route_to_apps`'s rustdoc.
    // -----------------------------------------------------------------------

    /// The core regression: an off-host client that talked to the delegate
    /// receives nothing, while local clients still do. Before the fix both were
    /// delivered to.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn route_skips_non_local_registrations() {
        let ns = Namespace::new();
        let dk = ns.key(0);

        let (app_tx, mut app_rx) = mpsc::channel::<HostNotification>(4);
        let (cli_tx, mut cli_rx) = mpsc::channel::<HostNotification>(4);
        let (remote_tx, mut remote_rx) = mpsc::channel::<HostNotification>(4);

        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, app_tx));
        assert!(register_app(&dk, ns.client(1), AppIdentity::Local, cli_tx));
        assert!(register_app(
            &dk,
            ns.client(2),
            AppIdentity::Remote,
            remote_tx
        ));

        let delivered = route_to_apps(&dk, host_msg());

        assert_eq!(delivered, 2, "both local registrations must receive it");
        assert!(
            app_rx.try_recv().is_ok(),
            "the local web app must receive it"
        );
        assert!(
            cli_rx.try_recv().is_ok(),
            "the local tokenless CLI must keep receiving it — riverctl, atlasctl \
             and fdev all register in this shape"
        );
        assert!(
            remote_rx.try_recv().is_err(),
            "an off-host registration must never receive a delegate's output"
        );
    }

    /// A skipped registration is retained, not evicted: the client is still live
    /// and may hold registrations with other delegates.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn skipped_remote_registration_is_retained_not_evicted() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (remote_tx, _remote_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(
            &dk,
            ns.client(0),
            AppIdentity::Remote,
            remote_tx
        ));

        assert_eq!(route_to_apps(&dk, host_msg()), 0);
        assert!(
            DELEGATE_APPS.get(&dk).is_some_and(|apps| apps.len() == 1),
            "the registration must survive a skipped delivery"
        );
    }

    /// J1 regression: a non-local registration whose client vanished must still
    /// be PRUNED, not parked.
    ///
    /// Skipping ahead of `try_send` removed the only reaper on this path. An
    /// off-host caller could then fill `MAX_APPS_PER_DELEGATE` with dead
    /// registrations and starve the legitimate local app until something else
    /// reaped them, renewably — the same remotely-triggerable denial of service
    /// that made the record-matching design unacceptable.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn dead_non_local_registration_is_pruned_not_parked() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (remote_tx, remote_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(
            &dk,
            ns.client(0),
            AppIdentity::Remote,
            remote_tx
        ));
        // The off-host client goes away WITHOUT a clean disconnect.
        drop(remote_rx);

        assert_eq!(
            route_to_apps(&dk, host_msg()),
            0,
            "a non-local registration is never a delivery target"
        );
        assert!(
            DELEGATE_APPS.get(&dk).is_none_or(|apps| apps.is_empty()),
            "a dead non-local registration must be reaped, or an off-host caller \
             can hold every slot with dead registrations and starve the local app"
        );
        // The per-client slot must be released too, or the cap leaks.
        assert!(
            CLIENT_REGISTRATION_COUNTS
                .get(&ns.client(0))
                .is_none_or(|c| *c == 0),
            "pruning must release the client's registration count"
        );
    }

    /// Dead off-host registrations do not count against the off-host cap
    /// either: an off-host caller that opens and drops connections must not
    /// fill `MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS` with corpses that
    /// refuse the next off-host client until a notification-path sweep.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn dead_remote_registrations_free_off_host_slots() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let off_host_cap = MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS;
        let mut keepalive = Vec::new();
        for i in 0..off_host_cap {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            keepalive.push(rx);
            assert!(register_app(&dk, ns.client(i), AppIdentity::Remote, tx));
        }
        // Counterfactual: at the off-host cap, a live set refuses the next one.
        let (tx, _rx) = mpsc::channel::<HostNotification>(1);
        assert!(
            !register_app(&dk, ns.client(off_host_cap), AppIdentity::Remote, tx),
            "the off-host cap must hold while every incumbent is live"
        );

        drop(keepalive.pop());
        let (tx, _rx2) = mpsc::channel::<HostNotification>(1);
        assert!(
            register_app(&dk, ns.client(off_host_cap), AppIdentity::Remote, tx),
            "a dead off-host registration must not hold an off-host slot"
        );
        assert_eq!(
            registration_count(&dk),
            off_host_cap,
            "only the dead registration may be pruned"
        );
        assert!(
            CLIENT_REGISTRATION_COUNTS
                .get(&ns.client(off_host_cap - 1))
                .is_none_or(|c| *c == 0),
            "the pruned client's registration count must be released"
        );
    }

    /// K1 regression: off-host registrations must never crowd a local app out of
    /// the registry.
    ///
    /// The dead-channel prune reaps only CLOSED senders, so it does nothing
    /// against the cheaper attack: hold the connections OPEN. Without a
    /// reservation an off-host caller fills all `MAX_APPS_PER_DELEGATE` slots
    /// with live registrations that are never delivery targets, and the
    /// legitimate local app is refused at the cap for as long as the attacker
    /// keeps its sockets open.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn open_remote_connections_cannot_crowd_out_a_local_app() {
        let ns = Namespace::new();
        let dk = ns.key(0);

        // Hold the channels alive: nothing here is closed, so the prune cannot
        // help and only the reservation can.
        let mut keepalive = Vec::new();
        let mut accepted = 0usize;
        for i in 0..MAX_APPS_PER_DELEGATE {
            let (tx, rx) = mpsc::channel::<HostNotification>(1);
            keepalive.push(rx);
            if register_app(&dk, ns.client(i), AppIdentity::Remote, tx) {
                accepted += 1;
            }
        }
        assert_eq!(
            accepted,
            MAX_APPS_PER_DELEGATE - LOCAL_RESERVED_SLOTS,
            "off-host registrations must stop at the reserved boundary"
        );

        // The local app must still get in, and must actually receive output.
        let (local_tx, mut local_rx) = mpsc::channel::<HostNotification>(4);
        assert!(
            register_app(
                &dk,
                ns.client(MAX_APPS_PER_DELEGATE + 1),
                AppIdentity::Local,
                local_tx
            ),
            "a local app must always be able to register, however many off-host \
             clients are parked on this delegate"
        );
        assert_eq!(route_to_apps(&dk, host_msg()), 1);
        assert!(local_rx.try_recv().is_ok());
        drop(keepalive);
    }

    /// The withheld report is once per REGISTRATION, not once per notification:
    /// this line ships at `release_max_level_info`, and the fan-out runs per
    /// contract-state change.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn withhold_is_reported_once_per_registration() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (remote_tx, _remote_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(
            &dk,
            ns.client(0),
            AppIdentity::Remote,
            remote_tx
        ));

        for _ in 0..5 {
            assert_eq!(route_to_apps(&dk, host_msg()), 0);
        }

        // Assert the LATCH, not the flag. After five withheld notifications the
        // right to report must already be spent, so a further claim returns
        // false — i.e. exactly one line was emitted, not five. Inspecting
        // `withhold_logged` instead would pass even if the guard were deleted
        // and the assignment kept.
        let spent = DELEGATE_APPS
            .get_mut(&dk)
            .map(|mut apps| apps.iter_mut().all(|a| !a.latch_withhold_report()))
            .unwrap_or(false);
        assert!(
            spent,
            "the report must be claimable only once per registration, or every \
             contract-state change emits a shipped log line per parked connection"
        );
    }

    /// A full channel is reported once per run of full sends, not once per
    /// notification, and the report re-arms after a successful delivery. A
    /// connection that is alive but not reading keeps its registration
    /// indefinitely, so a per-message line would repeat for as long as it stays
    /// connected.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn full_channel_is_reported_once_per_stall() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (tx, mut rx) = mpsc::channel::<HostNotification>(1);
        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, tx));

        assert_eq!(route_to_apps(&dk, host_msg()), 1, "fills the channel");
        for _ in 0..4 {
            assert_eq!(route_to_apps(&dk, host_msg()), 0, "channel full");
        }
        let claim = || {
            DELEGATE_APPS
                .get_mut(&dk)
                .map(|mut apps| apps.iter_mut().all(|a| a.latch_full_report()))
                .unwrap_or(false)
        };
        // Assert the LATCH, as `withhold_is_reported_once_per_registration`
        // does: after four full sends the right to report is already spent.
        assert!(
            !claim(),
            "a stalled channel must be reported once, not once per notification"
        );
        // Full is not dead: a stalled but connected app keeps its registration.
        sweep_closed();
        assert_eq!(registration_count(&dk), 1);

        assert!(rx.try_recv().is_ok());
        assert_eq!(route_to_apps(&dk, host_msg()), 1, "the app drained it");
        assert!(
            claim(),
            "a successful delivery must re-arm the report for the next stall"
        );
    }

    /// Delivery keys ONLY on locality: two distinct local clients both receive
    /// the output. This is the deliberate scope limit (locality, not per-app
    /// separation) and the reason the immutable-record matching was reverted —
    /// see `route_to_apps`. It is also the cross-app harvesting the PR's
    /// limitations call out, pinned so the retreat is explicit rather than
    /// accidental.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn delivery_keys_only_on_locality_not_on_app_identity() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let (a_tx, mut a_rx) = mpsc::channel::<HostNotification>(4);
        let (b_tx, mut b_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app(&dk, ns.client(0), AppIdentity::Local, a_tx));
        assert!(register_app(&dk, ns.client(1), AppIdentity::Local, b_tx));

        assert_eq!(route_to_apps(&dk, host_msg()), 2);
        assert!(a_rx.try_recv().is_ok());
        assert!(b_rx.try_recv().is_ok());
    }

    /// Payload of the single `ApplicationMessage` in a routed message.
    fn payload_of(msg: HostNotification) -> Vec<u8> {
        use freenet_stdlib::client_api::HostResponse;
        use freenet_stdlib::prelude::OutboundDelegateMsg;
        match msg.as_result() {
            Ok(HostResponse::DelegateResponse { values, .. }) => match values.as_slice() {
                [OutboundDelegateMsg::ApplicationMessage(m)] => m.payload.clone(),
                other => panic!("expected one ApplicationMessage, got {other:?}"),
            },
            other => panic!("expected a DelegateResponse, got {other:?}"),
        }
    }

    fn msg_with(payload: &[u8]) -> HostResult {
        use freenet_stdlib::client_api::HostResponse;
        use freenet_stdlib::prelude::{ApplicationMessage, OutboundDelegateMsg};
        Ok(HostResponse::DelegateResponse {
            key: DelegateKey::new([0u8; 32], CodeHash::new([0u8; 32])),
            values: vec![OutboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(payload.to_vec()),
            )],
        })
    }

    /// On a hosted node a run's output reaches only the registrations of the
    /// user the run belongs to: every one of that user's local connections,
    /// and no other user's, no user-less registration and no non-local one.
    ///
    /// FALSIFY by making `route_to_apps_for` ignore `Recipients::User` (route
    /// to every local registration): user B's and the user-less channels
    /// receive the message and their assertions fail.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn routing_to_a_user_reaches_only_that_users_local_registrations() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let a = UserSecretContext::from_token(b"registry-route-user-a");
        let b = UserSecretContext::from_token(b"registry-route-user-b");
        let (a1_tx, mut a1_rx) = mpsc::channel::<HostNotification>(4);
        let (a2_tx, mut a2_rx) = mpsc::channel::<HostNotification>(4);
        let (a_remote_tx, mut a_remote_rx) = mpsc::channel::<HostNotification>(4);
        let (b_tx, mut b_rx) = mpsc::channel::<HostNotification>(4);
        let (none_tx, mut none_rx) = mpsc::channel::<HostNotification>(4);
        for (n, identity, user, tx) in [
            (0, AppIdentity::Local, Some(*a.user_id()), a1_tx),
            (1, AppIdentity::Local, Some(*a.user_id()), a2_tx),
            (2, AppIdentity::Remote, Some(*a.user_id()), a_remote_tx),
            (3, AppIdentity::Local, Some(*b.user_id()), b_tx),
            (4, AppIdentity::Local, None, none_tx),
        ] {
            assert!(register_app_for_user(
                &dk,
                ns.client(n),
                identity,
                user,
                None,
                tx
            ));
        }

        let delivered = route_to_apps_for(
            &dk,
            Recipients::User {
                user: a.user_id(),
                served: &[],
            },
            msg_with(b"for-a"),
        );
        assert_eq!(delivered, 2, "both of A's local connections, nothing else");
        assert_eq!(
            payload_of(a1_rx.try_recv().expect("A's first tab")),
            b"for-a"
        );
        assert_eq!(
            payload_of(a2_rx.try_recv().expect("A's second tab")),
            b"for-a"
        );
        assert!(
            a_remote_rx.try_recv().is_err(),
            "a non-local registration never receives"
        );
        assert!(
            b_rx.try_recv().is_err(),
            "another user's registration must not receive"
        );
        assert!(
            none_rx.try_recv().is_err(),
            "a user-less registration must not receive"
        );

        // Control: the every-local route, the rule on a node that is not hosted,
        // reaches every local registration.
        assert_eq!(route_to_apps(&dk, msg_with(b"every-local")), 4);

        for n in 0..5 {
            remove_client(ns.client(n));
        }
    }

    /// Routing to a user still prunes a closed registration of ANOTHER user,
    /// as every-local routing does, so a user filter does not leave dead
    /// registrations holding slots.
    ///
    /// FALSIFY by skipping registrations of other users before the closed
    /// check: the count stays at 2.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn routing_to_a_user_prunes_closed_registrations_of_other_users() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let a = UserSecretContext::from_token(b"registry-prune-user-a");
        let b = UserSecretContext::from_token(b"registry-prune-user-b");
        let (a_tx, mut a_rx) = mpsc::channel::<HostNotification>(4);
        let (b_tx, b_rx) = mpsc::channel::<HostNotification>(4);
        assert!(register_app_for_user(
            &dk,
            ns.client(0),
            AppIdentity::Local,
            Some(*a.user_id()),
            None,
            a_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(1),
            AppIdentity::Local,
            Some(*b.user_id()),
            None,
            b_tx
        ));
        drop(b_rx);

        assert_eq!(
            route_to_apps_for(
                &dk,
                Recipients::User {
                    user: a.user_id(),
                    served: &[]
                },
                msg_with(b"x")
            ),
            1
        );
        assert!(a_rx.try_recv().is_ok());
        assert_eq!(
            registration_count(&dk),
            1,
            "B's closed registration is pruned"
        );
        assert!(
            CLIENT_REGISTRATION_COUNTS.get(&ns.client(1)).is_none(),
            "and its per-client count freed"
        );
        remove_client(ns.client(0));
    }

    /// A registration made by an attested app receives routed output only
    /// when the app is one the output serves; a tokenless local registration
    /// always does. Remote registrations never do. The app is dropped for a
    /// remote registration, so a remote caller's token cannot name an app.
    ///
    /// FALSIFY by ignoring `served` in `Recipients::includes`: app B receives.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn output_reaches_only_the_apps_it_serves_and_tokenless_clients() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let app_a = ContractInstanceId::new([0xA0; 32]);
        let app_b = ContractInstanceId::new([0xB0; 32]);
        let (a_tx, mut a_rx) = mpsc::channel(4);
        let (b_tx, mut b_rx) = mpsc::channel(4);
        let (t_tx, mut t_rx) = mpsc::channel(4);
        let (r_tx, mut r_rx) = mpsc::channel(4);
        assert!(register_app_for_user(
            &dk,
            ns.client(0),
            AppIdentity::Local,
            None,
            Some(app_a),
            a_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(1),
            AppIdentity::Local,
            None,
            Some(app_b),
            b_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(2),
            AppIdentity::Local,
            None,
            None,
            t_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(3),
            AppIdentity::Remote,
            None,
            Some(app_a),
            r_tx
        ));

        let delivered = route_to_apps_for(&dk, Recipients::Local { served: &[app_a] }, host_msg());
        assert_eq!(delivered, 2, "app A and the tokenless client");
        assert!(a_rx.try_recv().is_ok());
        assert!(t_rx.try_recv().is_ok());
        assert!(b_rx.try_recv().is_err(), "app B is not served");
        assert!(r_rx.try_recv().is_err(), "a remote registration never is");

        // Nothing served: only the tokenless client.
        assert_eq!(
            route_to_apps_for(&dk, Recipients::Local { served: &[] }, host_msg()),
            1
        );
        assert!(t_rx.try_recv().is_ok());
        assert!(a_rx.try_recv().is_err());
        for n in 0..4 {
            remove_client(ns.client(n));
        }
    }

    /// On a hosted node both filters apply to a registration: it must belong
    /// to the run's user AND, if it names an app, that app must be served.
    ///
    /// FALSIFY by ignoring `served` for `Recipients::User` (the same user's
    /// unserved app receives), or by ignoring the user when `served` matches
    /// (another user's served app receives).
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn a_user_route_applies_the_user_and_the_served_app_filters_together() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let u = UserSecretContext::from_token(b"registry-both-user-u");
        let v = UserSecretContext::from_token(b"registry-both-user-v");
        let app_a = ContractInstanceId::new([0xA2; 32]);
        let app_b = ContractInstanceId::new([0xB2; 32]);
        let (ua_tx, mut ua_rx) = mpsc::channel::<HostNotification>(4);
        let (ub_tx, mut ub_rx) = mpsc::channel::<HostNotification>(4);
        let (ut_tx, mut ut_rx) = mpsc::channel::<HostNotification>(4);
        let (va_tx, mut va_rx) = mpsc::channel::<HostNotification>(4);
        for (n, user, app, tx) in [
            (0, &u, Some(app_a), ua_tx),
            (1, &u, Some(app_b), ub_tx),
            (2, &u, None, ut_tx),
            (3, &v, Some(app_a), va_tx),
        ] {
            assert!(register_app_for_user(
                &dk,
                ns.client(n),
                AppIdentity::Local,
                Some(*user.user_id()),
                app,
                tx
            ));
        }

        let delivered = route_to_apps_for(
            &dk,
            Recipients::User {
                user: u.user_id(),
                served: &[app_a],
            },
            msg_with(b"x"),
        );
        assert_eq!(delivered, 2, "the user's served app and tokenless channel");
        assert!(ua_rx.try_recv().is_ok());
        assert!(ut_rx.try_recv().is_ok());
        assert!(ub_rx.try_recv().is_err(), "an app that is not served");
        assert!(va_rx.try_recv().is_err(), "another user, though served");
        for n in 0..4 {
            remove_client(ns.client(n));
        }
    }

    /// `remove_app_registrations` removes exactly that app's registrations and
    /// frees their per-client counts; other apps' and tokenless ones stay.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn removing_one_apps_registrations_leaves_the_others() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let app_a = ContractInstanceId::new([0xA1; 32]);
        let app_b = ContractInstanceId::new([0xB1; 32]);
        let (a_tx, _a_rx) = mpsc::channel(4);
        let (b_tx, _b_rx) = mpsc::channel(4);
        let (t_tx, _t_rx) = mpsc::channel(4);
        assert!(register_app_for_user(
            &dk,
            ns.client(0),
            AppIdentity::Local,
            None,
            Some(app_a),
            a_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(1),
            AppIdentity::Local,
            None,
            Some(app_b),
            b_tx
        ));
        assert!(register_app_for_user(
            &dk,
            ns.client(2),
            AppIdentity::Local,
            None,
            None,
            t_tx
        ));

        remove_app_registrations(&dk, &app_a);
        assert_eq!(registration_count(&dk), 2);
        assert!(CLIENT_REGISTRATION_COUNTS.get(&ns.client(0)).is_none());
        assert!(CLIENT_REGISTRATION_COUNTS.get(&ns.client(1)).is_some());
        for n in 0..3 {
            remove_client(ns.client(n));
        }
    }

    /// `remove_user_app_registrations` removes a registration only if both the
    /// user and the app match, and frees only that client's count.
    ///
    /// FALSIFY by matching on the user alone or on the app alone: the client
    /// list differs.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn removing_one_users_app_leaves_their_other_apps_and_other_users() {
        let ns = Namespace::new();
        let dk = ns.key(0);
        let ctx_u = UserSecretContext::from_token(b"registry-remove-user-app-u");
        let ctx_v = UserSecretContext::from_token(b"registry-remove-user-app-v");
        let (u, v) = (*ctx_u.user_id(), *ctx_v.user_id());
        let app_a = ContractInstanceId::new([0xA3; 32]);
        let app_b = ContractInstanceId::new([0xB3; 32]);
        let mut receivers = Vec::new();
        for (n, user, app) in [
            (0, Some(u), Some(app_a)),
            (1, Some(u), Some(app_b)),
            (2, Some(u), None),
            (3, Some(v), Some(app_a)),
            (4, None, Some(app_a)),
        ] {
            let (tx, rx) = mpsc::channel::<HostNotification>(4);
            receivers.push(rx);
            assert!(register_app_for_user(
                &dk,
                ns.client(n),
                AppIdentity::Local,
                user,
                app,
                tx
            ));
        }

        remove_user_app_registrations(&dk, &u, &app_a);
        let left: Vec<ClientId> = DELEGATE_APPS
            .get(&dk)
            .expect("registrations are left")
            .iter()
            .map(|a| a.client_id)
            .collect();
        assert_eq!(left, (1..5).map(|n| ns.client(n)).collect::<Vec<_>>());
        assert!(CLIENT_REGISTRATION_COUNTS.get(&ns.client(0)).is_none());
        for n in 1..5 {
            assert!(CLIENT_REGISTRATION_COUNTS.get(&ns.client(n)).is_some());
            remove_client(ns.client(n));
        }
    }
}
