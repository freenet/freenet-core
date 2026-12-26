use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::{ClientResponse, UserInputRequest};
use tokio::sync::{broadcast, oneshot};

use crate::wasm_runtime::UserId;

/// Timeout for user input prompts. After this duration, the request is auto-denied.
pub(crate) const USER_INPUT_TIMEOUT: Duration = Duration::from_secs(60);

/// Whole seconds remaining until [`USER_INPUT_TIMEOUT`] elapses from
/// `created_at`, rounded up so any prompt with positive time left reports at
/// least `1` and a fresh prompt starts at `60`. Uses `tokio::time::Instant`
/// directly (per `.claude/rules/code-style.md` for interactive delegate
/// permission timeouts) and shares the `created_at + USER_INPUT_TIMEOUT`
/// deadline with `show_and_wait`.
pub(crate) fn remaining_secs_from(created_at: tokio::time::Instant) -> u64 {
    let remaining = USER_INPUT_TIMEOUT.saturating_sub(created_at.elapsed());
    if remaining.is_zero() {
        0
    } else {
        remaining
            .as_secs()
            .saturating_add(u64::from(remaining.subsec_nanos() > 0))
            .min(USER_INPUT_TIMEOUT.as_secs())
    }
}

/// Minimum interval between browser-opens for no-tab prompts (#3820).
///
/// A burst of prompts arriving with no dashboard tab connected (e.g. a
/// background script firing many delegate ops) would otherwise open one browser
/// tab per prompt — up to `MAX_PENDING_PROMPTS` tabs at once. This caps it to
/// one tab per window. Prompts suppressed by the cooldown fall back to the
/// pre-existing behaviour (auto-deny after [`USER_INPUT_TIMEOUT`]), so the
/// cooldown never leaves a prompt worse off than before this feature existed.
const NO_TAB_OPEN_COOLDOWN: Duration = Duration::from_secs(5);

/// Maximum message length for display. Prevents abuse from untrusted delegates.
const MAX_MESSAGE_LEN: usize = 2048;
/// Maximum button label length. 64 chars fits comfortably in a button.
const MAX_LABEL_LEN: usize = 64;
/// Maximum number of response buttons. Keeps the UI usable.
const MAX_LABELS: usize = 10;
/// Maximum stored length of a runtime-attested identity hash.
///
/// Defense-in-depth: today both `delegate_key` and `CallerIdentity::WebApp`
/// hashes come from runtime context that is bounded at the source (BLAKE3
/// hex / base58 contract id, both well under this limit). Capping at the
/// insertion point keeps the prompt store from holding arbitrarily large
/// strings if a future caller passes something larger.
///
/// `permission_prompts.rs` re-uses this same cap at the JSON / HTML
/// rendering boundary, so the two layers cannot disagree about the
/// maximum.
pub(crate) const MAX_IDENTITY_HASH_CHARS: usize = 256;

/// Runtime-attested identity of the entity that triggered a permission prompt.
///
/// This is a display-layer representation: it lives only between the executor
/// (which knows the typed `ContractInstanceId` / future `DelegateKey`) and the
/// permission-prompt UI. Stringification happens at the boundary so the UI
/// doesn't depend on stdlib types and the stored prompt can be serialised to
/// the dashboard JSON without any further conversion.
///
/// Variants reflect what `MessageOrigin` in freenet-stdlib can carry today.
/// A `Delegate(String)` variant is reserved for #3860 (extending
/// `MessageOrigin` to attest delegate-to-delegate callers); the prompt UI is
/// already shaped to render it without further changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallerIdentity {
    /// No structured caller was recorded for this request. Today this covers
    /// both "no web app involved" and "delegate-to-delegate call" — those are
    /// not currently distinguishable at the API level (see #3860).
    None,
    /// The request came from a web app whose contract id was attested by
    /// `MessageOrigin::WebApp(..)`. The string is the `ContractInstanceId`
    /// in its canonical display form.
    WebApp(String),
}

/// Who wrote a prompt's message. Decides the card's authorship label, which is
/// the only thing on the card that tells delegate-authored text from the
/// node's own. It comes from the runtime path that raised the prompt, never
/// from anything a delegate sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum PromptAuthor {
    /// A delegate's `RequestUserInput` ("Delegate says:").
    #[default]
    Delegate,
    /// The node itself, asking for a node-enforced capability grant
    /// ("Freenet asks:"). The message text is the node's.
    Node,
}

impl PromptAuthor {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            PromptAuthor::Delegate => "delegate",
            PromptAuthor::Node => "node",
        }
    }
}

/// Abstracts user prompting for delegate `RequestUserInput` messages.
///
/// Implementations receive the runtime-attested identity of the calling
/// delegate and (when known) of the originating web app. These identities are
/// rendered in the permission prompt UI so the user can see *who* is asking
/// and *which* app triggered the request. The identities MUST come from the
/// runtime context, never from the delegate's own message payload — a rogue
/// delegate must not be able to spoof another delegate's or app's identity.
pub trait UserInputPrompter: Send + Sync {
    ///
    /// `owner` is the hosted user whose delegate run raised the prompt, taken
    /// from that run's user context. `None` on a node that is not hosted. On a
    /// hosted node every delegate run belongs to a user (a client request
    /// runs under its connection's user, a hop under the originating user, and
    /// the node runs no delegate on its own), so every prompt there has an
    /// owner. A hosted node shows a prompt
    /// only to its owner and refuses a prompt that has none.
    fn prompt(
        &self,
        request: &UserInputRequest<'static>,
        delegate_key: &str,
        caller: CallerIdentity,
        owner: Option<UserId>,
    ) -> impl std::future::Future<Output = Option<(usize, ClientResponse<'static>)>> + Send;

    /// Ask the user, in the node's own voice, whether an app may use a
    /// node-enforced capability. Returns the chosen label's index, or `None`
    /// if unanswered. The default answers `None` (no one to ask), which the
    /// caller treats as "ask again next time", never as a denial.
    fn prompt_capability(
        &self,
        _message: String,
        _labels: Vec<String>,
        _delegate_key: &str,
        _caller: CallerIdentity,
    ) -> impl std::future::Future<Output = Option<usize>> + Send {
        async { None }
    }
}

/// A pending permission request awaiting user response via the web dashboard.
pub(crate) struct PendingPrompt {
    pub author: PromptAuthor,
    pub message: String,
    pub labels: Vec<String>,
    pub delegate_key: String,
    pub caller: CallerIdentity,
    /// Monotonic instant when the prompt was admitted. Used to compute
    /// `remaining_secs` in `/permission/pending` and replayed events so late
    /// polled cards start their countdown from the real remaining window.
    pub created_at: tokio::time::Instant,
    /// The hosted user this prompt belongs to (see
    /// [`UserInputPrompter::prompt`]). Never serialized: the permission routes
    /// use it only to decide who may see and answer the prompt.
    pub owner: Option<UserId>,
    pub response_tx: oneshot::Sender<usize>,
}

/// Shared registry of pending permission prompts, keyed by 128-bit hex nonce.
pub(crate) type PendingPrompts = Arc<DashMap<String, PendingPrompt>>;

/// Global pending prompts registry, shared between the HTTP server (consumer)
/// and the DashboardPrompter (producer).
static PENDING_PROMPTS: std::sync::OnceLock<PendingPrompts> = std::sync::OnceLock::new();

/// Held across the cap checks and the insert in `show_and_wait`, so that
/// concurrent prompts cannot all pass the counts before any of them is
/// registered. Process-wide like [`PENDING_PROMPTS`], so every prompter
/// serialises its admissions against every other, whichever map it uses.
/// Never held across an `.await`.
static PROMPT_ADMISSION: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Get or initialize the global pending prompts registry.
pub(crate) fn pending_prompts() -> PendingPrompts {
    PENDING_PROMPTS
        .get_or_init(|| Arc::new(crate::util::compact_dashmap()))
        .clone()
}

/// Maximum concurrent pending prompts to prevent memory exhaustion.
const MAX_PENDING_PROMPTS: usize = 32;

/// Maximum pending prompts one hosted user token may hold at once. Applies
/// only on a hosted node. It bounds one token, not one person: tokens cost
/// nothing to mint, so prompts raised under several tokens can together reach
/// [`MAX_PENDING_PROMPTS`], which all users share.
const MAX_PENDING_PROMPTS_PER_USER: usize = 8;

/// Snapshot of a prompt's display fields, sufficient for the event handlers to
/// render an `Added` event without holding the DashMap entry. Cloned out of
/// the registry so the broadcast path doesn't pin the entry's lock.
#[derive(Clone, Debug)]
pub(crate) struct PromptSnapshot {
    pub nonce: String,
    pub author: PromptAuthor,
    pub message: String,
    pub labels: Vec<String>,
    pub delegate_key: String,
    pub caller: CallerIdentity,
    /// Copied from [`PendingPrompt::created_at`]; serialized as `remaining_secs`.
    pub created_at: tokio::time::Instant,
    /// Copied from [`PendingPrompt::owner`]; never serialized.
    pub owner: Option<UserId>,
}

/// Lifecycle event for a permission prompt. Consumed by the permission-event
/// endpoints (WebSocket, and the retained SSE route) to
/// push state changes to every open Freenet tab in real time. The polling
/// endpoint at `/permission/pending` is retained as a fallback and is not
/// driven by this stream.
#[derive(Clone, Debug)]
pub(crate) enum PromptEvent {
    /// Shared, because the broadcast clones the event for every subscriber, and
    /// a hosted node can have thousands.
    Added(Arc<PromptSnapshot>),
    /// `owner` lets an event route forward the removal only to the user the
    /// prompt belonged to.
    Removed {
        nonce: String,
        owner: Option<UserId>,
    },
}

impl PromptEvent {
    pub(crate) fn added(snapshot: PromptSnapshot) -> Self {
        Self::Added(Arc::new(snapshot))
    }
}

/// Broadcast capacity. Each lifecycle is two events (Added + Removed), and
/// MAX_PENDING_PROMPTS caps concurrent in-flight prompts at 32, so 128 leaves
/// healthy headroom even if a transient subscriber lags briefly. On
/// `RecvError::Lagged`, the handler emits `resync` and the client
/// re-bootstraps from `/permission/pending`.
const PROMPT_EVENT_CAPACITY: usize = 128;

/// Global lifecycle broadcast for permission prompts.
static PROMPT_EVENTS: std::sync::OnceLock<broadcast::Sender<PromptEvent>> =
    std::sync::OnceLock::new();

/// Get or initialize the global prompt-event broadcaster.
pub(crate) fn prompt_events() -> broadcast::Sender<PromptEvent> {
    PROMPT_EVENTS
        .get_or_init(|| broadcast::channel(PROMPT_EVENT_CAPACITY).0)
        .clone()
}

/// Fire a prompt lifecycle event. `Sender::send` returns `Err` when there
/// are no live subscribers; that's the common case when the shell page
/// isn't open yet, and the polling fallback covers it. Slow subscribers
/// see `Lagged` and resync from the DashMap.
///
/// Caps the nonce length on `Removed` so that even if an unusual code path
/// ever passes a client-supplied nonce here (today the only producers are
/// `DashboardPrompter` itself and the HTTP `respond` handler, which both
/// route through validated DashMap keys), the broadcast can't carry an
/// arbitrarily large string to every connected tab.
pub(crate) fn emit_prompt_event(event: PromptEvent) {
    let event = match event {
        PromptEvent::Removed { nonce, owner } => PromptEvent::Removed {
            nonce: cap_identity_chars(&nonce),
            owner,
        },
        other => other,
    };
    drop(prompt_events().send(event));
}

/// Action invoked to surface a permission prompt to the user when no dashboard
/// tab is connected to display it. Receives the standalone permission-page URL.
///
/// In production this opens the user's default browser (see
/// [`open_permission_page_in_browser`]); tests substitute a recording stub so
/// the decision logic can be exercised without spawning a real browser.
pub(crate) type NoTabNotifier = Arc<dyn Fn(&str) + Send + Sync>;

/// Opens the user's browser to the permission page on the local dashboard,
/// then waits for the user to click a button. The HTTP POST handler sends
/// the response back via a oneshot channel.
///
/// Works from systemd user services because the node serves HTTP (already
/// running) and the shell page's JS handles browser notification + opening.
///
/// When a prompt arrives and no dashboard tab is connected to display it, the
/// prompt would otherwise silently auto-deny after [`USER_INPUT_TIMEOUT`]; in
/// that case the prompter opens the standalone permission page directly in the
/// user's browser so background / API-triggered prompts stay actionable (#3820).
pub struct DashboardPrompter {
    pending: PendingPrompts,
    /// HTTP authority (`host:port`) of the local dashboard server, derived from
    /// the ws-api bind address (see [`dashboard_authority`]). Used to build the
    /// permission-page URL opened when no tab is connected (#3820).
    dashboard_authority: String,
    /// Invoked with the permission-page URL when a prompt has no connected tab.
    notify_no_tab: NoTabNotifier,
    /// Timestamp of the last no-tab browser-open, for the
    /// [`NO_TAB_OPEN_COOLDOWN`] rate limit. `None` until the first open.
    last_no_tab_open: std::sync::Mutex<Option<tokio::time::Instant>>,
    /// Whether this node runs in hosted mode (`ws_api.hosted_mode`). A hosted
    /// node refuses a prompt with no owner, caps each user's pending prompts
    /// at [`MAX_PENDING_PROMPTS_PER_USER`], and never opens a browser on the
    /// node's host.
    hosted_mode: bool,
    /// Test-only pause inside the admission section, which makes a missing
    /// lock observable: without it every concurrent prompt passes the counts
    /// during the pause.
    #[cfg(test)]
    admission_pause: Duration,
}

impl DashboardPrompter {
    /// Build a prompter that opens the user's browser when no dashboard tab is
    /// connected. `ws_api_addr` is the address the local HTTP/WS API dashboard
    /// is served on (`config.ws_api.address` + `config.ws_api.port`).
    /// `hosted_mode` is `config.ws_api.hosted_mode`.
    pub fn new(pending: PendingPrompts, ws_api_addr: SocketAddr, hosted_mode: bool) -> Self {
        Self {
            pending,
            dashboard_authority: dashboard_authority(ws_api_addr),
            notify_no_tab: Arc::new(open_permission_page_in_browser),
            last_no_tab_open: std::sync::Mutex::new(None),
            hosted_mode,
            #[cfg(test)]
            admission_pause: Duration::ZERO,
        }
    }

    /// Alert the user out-of-band when a freshly-created prompt has no dashboard
    /// tab to display it. `subscriber_count` is the number of live
    /// permission-event
    /// subscribers to the prompt-event broadcast
    /// ([`prompt_events()`]`.receiver_count()`); each connected gateway tab
    /// holds exactly one. Zero means every tab is closed, so the prompt would
    /// silently auto-deny after [`USER_INPUT_TIMEOUT`] unless we surface it.
    ///
    /// Rate-limited by [`NO_TAB_OPEN_COOLDOWN`] so a burst of no-tab prompts
    /// opens one tab per window rather than one per prompt.
    ///
    /// Never on a hosted node: its users are not at the node's host, and the
    /// standalone page is not served there.
    fn maybe_alert_no_tab(&self, nonce: &str, subscriber_count: usize) {
        if self.hosted_mode {
            return;
        }
        if subscriber_count != 0 || !self.no_tab_cooldown_elapsed() {
            return;
        }
        let url = format!("http://{}/permission/{nonce}", self.dashboard_authority);
        (self.notify_no_tab)(&url);
    }

    /// Returns `true` and records "now" when at least [`NO_TAB_OPEN_COOLDOWN`]
    /// has passed since the last no-tab browser-open (or there was none yet);
    /// returns `false` without updating when still inside the cooldown window.
    fn no_tab_cooldown_elapsed(&self) -> bool {
        let now = tokio::time::Instant::now();
        let mut last = self
            .last_no_tab_open
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match *last {
            Some(prev) if now.duration_since(prev) < NO_TAB_OPEN_COOLDOWN => false,
            _ => {
                *last = Some(now);
                true
            }
        }
    }
}

/// The node's prompter, built from its client-API config: the dashboard
/// address and the hosted-mode flag both come from `ws_api`, and it uses the
/// process-wide registry the permission routes read.
pub(crate) fn dashboard_prompter_for(
    ws_api: &crate::config::WebsocketApiConfig,
) -> DashboardPrompter {
    DashboardPrompter::new(
        pending_prompts(),
        SocketAddr::new(ws_api.address, ws_api.port),
        ws_api.hosted_mode,
    )
}

/// Build the HTTP authority (`host:port`) for the local dashboard URL from the
/// ws-api bind address (#3820).
///
/// The URL must target the *primary* listener, which is always bound (a primary
/// bind failure is fatal). The cross-family companion socket that
/// `server::serve_dual_stack` adds for wildcard / loopback binds is best-effort
/// — it may fail to bind (e.g. the other IP family is disabled) with the node
/// still serving on the primary — so the URL must never assume it exists.
///
/// Therefore a wildcard bind maps to the loopback of its *own* family (always
/// served by the primary), and a loopback or specific bind is used as-is. IPv6
/// literals are bracketed per the URL authority grammar.
fn dashboard_authority(bind: SocketAddr) -> String {
    let port = bind.port();
    // Enumerate both families explicitly (no `_` arm) so a future `IpAddr`
    // variant fails to compile here rather than silently taking a default
    // path — same discipline as `server::companion_bind_addr`.
    match bind.ip() {
        IpAddr::V4(v4) => {
            let host = if v4.is_unspecified() {
                Ipv4Addr::LOCALHOST
            } else {
                v4
            };
            format!("{host}:{port}")
        }
        IpAddr::V6(v6) => {
            let host = if v6.is_unspecified() {
                Ipv6Addr::LOCALHOST
            } else {
                v6
            };
            format!("[{host}]:{port}")
        }
    }
}

/// Open the standalone permission page in the user's default browser.
///
/// Used by [`DashboardPrompter`] when a permission prompt arrives with no
/// dashboard tab connected to display it (#3820). Mirrors the binary-side
/// `commands::open_url_in_browser`:
///
/// * On Windows it goes through `ShellExecuteW` (not `cmd /c start`) because the
///   service wrapper detaches the console via `FreeConsole()` at startup, after
///   which a spawned `cmd.exe` has no console and fails silently.
/// * On macOS/Linux it spawns `open` / `xdg-open` with all three standard
///   handles nulled. The node may run as a systemd / Windows service with no
///   valid inherited stdio; an un-nulled `Command::spawn()` then fails with
///   "The handle is invalid" (os error 6). See the `open_log_file` fix (#3933).
///
/// Best effort: when no browser can be opened (headless service, no
/// `DISPLAY`/`WAYLAND_DISPLAY`) the spawn fails harmlessly and the prompt's
/// existing [`USER_INPUT_TIMEOUT`] still governs.
fn open_permission_page_in_browser(url: &str) {
    #[cfg(target_os = "windows")]
    {
        use std::ffi::OsStr;
        use std::os::windows::ffi::OsStrExt;

        let operation: Vec<u16> = OsStr::new("open").encode_wide().chain(Some(0)).collect();
        let url_wide: Vec<u16> = OsStr::new(url).encode_wide().chain(Some(0)).collect();

        // SAFETY: both buffers are NUL-terminated UTF-16 strings that outlive
        // the call, and the remaining pointer arguments are null, which
        // ShellExecuteW accepts.
        unsafe {
            winapi::um::shellapi::ShellExecuteW(
                std::ptr::null_mut(),
                operation.as_ptr(),
                url_wide.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                winapi::um::winuser::SW_SHOWNORMAL,
            );
        }
    }
    #[cfg(not(target_os = "windows"))]
    {
        #[cfg(target_os = "macos")]
        let mut cmd = std::process::Command::new("open");
        #[cfg(not(target_os = "macos"))]
        let mut cmd = std::process::Command::new("xdg-open");
        cmd.arg(url)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        drop(cmd.spawn());
    }
}

#[cfg(test)]
impl DashboardPrompter {
    /// Construct a prompter with a custom no-tab notifier so tests can assert
    /// the decision logic without spawning a real browser.
    fn with_notifier(
        pending: PendingPrompts,
        ws_api_addr: SocketAddr,
        notify_no_tab: NoTabNotifier,
        hosted_mode: bool,
    ) -> Self {
        Self {
            pending,
            dashboard_authority: dashboard_authority(ws_api_addr),
            notify_no_tab,
            last_no_tab_open: std::sync::Mutex::new(None),
            hosted_mode,
            #[cfg(test)]
            admission_pause: Duration::ZERO,
        }
    }
}

impl UserInputPrompter for DashboardPrompter {
    async fn prompt(
        &self,
        request: &UserInputRequest<'static>,
        delegate_key: &str,
        caller: CallerIdentity,
        owner: Option<UserId>,
    ) -> Option<(usize, ClientResponse<'static>)> {
        if request.responses.is_empty() {
            tracing::warn!("RequestUserInput has no response options");
            return None;
        }

        let message = parse_message(request);
        let labels = parse_button_labels(request);
        let idx = self
            .show_and_wait(
                PromptAuthor::Delegate,
                message,
                labels,
                delegate_key,
                caller,
                request.request_id,
                owner,
            )
            .await?;
        if idx < request.responses.len() {
            Some((idx, request.responses[idx].clone().into_owned()))
        } else {
            tracing::warn!("Invalid response index from dashboard");
            None
        }
    }

    async fn prompt_capability(
        &self,
        message: String,
        labels: Vec<String>,
        delegate_key: &str,
        caller: CallerIdentity,
    ) -> Option<usize> {
        let count = labels.len();
        let idx = self
            // A capability prompt carries no owner. Capability grants are not
            // offered on a hosted node, and `show_and_wait` refuses an
            // ownerless prompt there.
            .show_and_wait(
                PromptAuthor::Node,
                message,
                labels,
                delegate_key,
                caller,
                0,
                None,
            )
            .await?;
        (idx < count).then_some(idx)
    }
}

impl DashboardPrompter {
    /// Register a prompt, surface it, and wait for the user's click. Shared by
    /// delegate-authored and node-authored prompts so the two cannot drift in
    /// how they are shown, capped, cancelled or timed out.
    #[allow(clippy::too_many_arguments)]
    async fn show_and_wait(
        &self,
        author: PromptAuthor,
        message: String,
        labels: Vec<String>,
        delegate_key: &str,
        caller: CallerIdentity,
        request_id: u32,
        owner: Option<UserId>,
    ) -> Option<usize> {
        if self.hosted_mode {
            // A hosted node shows a prompt only to the user it belongs to, so a
            // prompt with no owner has nobody to be shown to. Refused at once
            // rather than left to time out.
            if owner.is_none() {
                tracing::warn!(
                    request_id,
                    author = author.as_str(),
                    "Hosted node refused a permission prompt with no owning user"
                );
                return None;
            }
        }

        // Generate a 128-bit cryptographic nonce for the permission URL
        let nonce = generate_nonce();

        let (tx, rx) = oneshot::channel();

        // Cap stored identity hashes at MAX_IDENTITY_HASH_CHARS at the
        // insertion boundary (not just at the JSON/HTML layer). Defense-in-
        // depth: real-world delegate keys are BLAKE3 hex (~64 chars) and
        // contract ids are base58 (~44 chars), both well under the cap.
        let stored_delegate_key = cap_identity_chars(delegate_key);
        let stored_caller = match caller {
            CallerIdentity::None => CallerIdentity::None,
            CallerIdentity::WebApp(hash) => CallerIdentity::WebApp(cap_identity_chars(&hash)),
        };

        // Admission. The cap checks and the insert are one critical section
        // under the process-wide `PROMPT_ADMISSION`: counted separately,
        // concurrent prompts (parked runs prompt off the contract loop) could
        // all pass the counts before any of them is inserted. Only
        // `show_and_wait` inserts into a pending map, and removals only lower
        // the counts.
        let created_at = {
            let _admission = PROMPT_ADMISSION.lock().unwrap_or_else(|e| e.into_inner());
            if self.pending.len() >= MAX_PENDING_PROMPTS {
                tracing::warn!(
                    request_id,
                    author = author.as_str(),
                    max = MAX_PENDING_PROMPTS,
                    "Too many pending permission prompts, auto-denying"
                );
                return None;
            }
            if self.hosted_mode
                && let Some(user) = owner
            {
                let held = self
                    .pending
                    .iter()
                    .filter(|e| e.value().owner == Some(user))
                    .count();
                if held >= MAX_PENDING_PROMPTS_PER_USER {
                    tracing::warn!(
                        request_id,
                        max = MAX_PENDING_PROMPTS_PER_USER,
                        "Too many pending permission prompts for one hosted user token, auto-denying"
                    );
                    return None;
                }
            }
            #[cfg(test)]
            if !self.admission_pause.is_zero() {
                std::thread::sleep(self.admission_pause);
            }
            // Interactive delegate permission timeout: uses `tokio::time::Instant`
            // directly rather than `TimeSource` (allowed by `.claude/rules/code-style.md`
            // and deterministic under `tokio::time::pause()`).
            let created_at = tokio::time::Instant::now();
            self.pending.insert(
                nonce.clone(),
                PendingPrompt {
                    author,
                    message: message.clone(),
                    labels: labels.clone(),
                    delegate_key: stored_delegate_key.clone(),
                    caller: stored_caller.clone(),
                    created_at,
                    owner,
                    response_tx: tx,
                },
            );
            created_at
        };
        // CANCELLATION SAFETY (#5544 P1b). The removal below runs only if this
        // future is polled to completion. #5544 wraps a delegate's prompts in a
        // PARK_WORK_BUDGET timeout, so a second prompt can be DROPPED here —
        // after the insert, before the removal — and the entry then persists
        // forever, because nothing sweeps `pending`. Thirty-two of those fill
        // MAX_PENDING_PROMPTS, after which every later permission request on
        // this node is auto-denied, for every delegate, permanently.
        //
        // The guard removes on drop, so insert and removal are paired wherever
        // the future ends. The explicit cleanup below still runs on the normal
        // path; `PendingPrompts` is a DashMap and a second remove is a no-op.
        let _cancel_guard = PromptEntryGuard {
            pending: self.pending.clone(),
            nonce: nonce.clone(),
        };

        // Fire the broadcast Added event AFTER the DashMap insert so any
        // subscriber that wakes up on the event can immediately find the entry
        // if it falls back to a registry lookup.
        emit_prompt_event(PromptEvent::added(PromptSnapshot {
            nonce: nonce.clone(),
            author,
            message,
            labels,
            delegate_key: stored_delegate_key,
            caller: stored_caller,
            created_at,
            owner,
        }));

        // #3820: if no dashboard tab is connected to display this prompt, the
        // user would never see it and it would silently auto-deny after
        // USER_INPUT_TIMEOUT. A connected gateway tab subscribes to the
        // prompt-event broadcast (one receiver per WebSocket or legacy SSE
        // subscriber), so zero
        // receivers means every tab is closed -- open the standalone permission
        // page in the user's browser so the prompt stays actionable. On a
        // headless service (no DISPLAY/WAYLAND_DISPLAY) the browser-open is a
        // harmless no-op and the existing timeout still governs.
        self.maybe_alert_no_tab(&nonce, prompt_events().receiver_count());

        // Log at debug, not info -- nonce is the sole auth token for this prompt
        tracing::debug!(
            request_id,
            author = author.as_str(),
            "Permission prompt created, waiting for user response via dashboard"
        );

        // Wait for user response anchored to the same `created_at` deadline
        // reported via `remaining_secs` so countdown and server expiry stay aligned.
        let result = tokio::time::timeout_at(created_at + USER_INPUT_TIMEOUT, rx).await;

        // Clean up if still pending. The HTTP `respond` handler removes the
        // entry on a real user click; this remove is a no-op in that case
        // and otherwise covers the timeout / dropped-channel cleanup paths.
        // Always emit Removed so subscribers can hide their overlay
        // regardless of which path retired the prompt; a duplicate Removed
        // (when both the HTTP handler and this cleanup fire) is harmless,
        // because the shell client's hide is idempotent on nonce.
        if let Some((_, removed)) = self.pending.remove(&nonce) {
            emit_prompt_event(PromptEvent::Removed {
                nonce: nonce.clone(),
                owner: removed.owner,
            });
        }

        match result {
            Ok(Ok(idx)) => Some(idx),
            Ok(Err(_)) => {
                tracing::debug!(nonce = %nonce, "Permission prompt channel closed");
                None
            }
            Err(_) => {
                tracing::warn!(nonce = %nonce, "Permission prompt timed out after 60s");
                None
            }
        }
    }
}

/// Removes a pending-prompt registry entry if its prompt future is dropped
/// before it can clean up after itself (#5544 P1b).
///
/// Exists because a cancelled prompt is now reachable: #5544 bounds a parked
/// delegate's off-loop work with `PARK_WORK_BUDGET`, and prompts run
/// sequentially inside it, so a slow first prompt can leave a second one
/// cancelled mid-await. Without this, that entry is never removed and never
/// swept, and 32 of them disable permission prompting node-wide.
struct PromptEntryGuard {
    pending: PendingPrompts,
    nonce: String,
}

impl Drop for PromptEntryGuard {
    fn drop(&mut self) {
        if let Some((_, removed)) = self.pending.remove(&self.nonce) {
            // Only reachable on the cancelled path: the normal path removes the
            // entry before this guard drops, so a hit here means the future was
            // dropped mid-await.
            tracing::warn!(
                "Permission prompt was cancelled before it completed; removed its \
                 registry entry so it cannot accumulate toward MAX_PENDING_PROMPTS \
                 (#5544 P1b)"
            );
            emit_prompt_event(PromptEvent::Removed {
                nonce: self.nonce.clone(),
                owner: removed.owner,
            });
        }
    }
}

/// Truncate a runtime-attested identity hash to `MAX_IDENTITY_HASH_CHARS`
/// codepoints. Char-based so multi-byte content doesn't get split mid-grapheme.
fn cap_identity_chars(s: &str) -> String {
    s.chars().take(MAX_IDENTITY_HASH_CHARS).collect()
}

/// Generate a 128-bit cryptographic hex nonce.
fn generate_nonce() -> String {
    use crate::config::GlobalRng;
    let a = GlobalRng::random_u64();
    let b = GlobalRng::random_u64();
    format!("{a:016x}{b:016x}")
}

/// Extract a displayable message from `NotificationMessage` bytes.
pub(crate) fn parse_message(request: &UserInputRequest<'_>) -> String {
    let bytes = request.message.bytes();
    let raw = if let Ok(json_str) = serde_json::from_slice::<String>(bytes) {
        json_str
    } else {
        String::from_utf8(bytes.to_vec())
            .unwrap_or_else(|_| "A delegate is requesting permission.".to_string())
    };
    raw.chars()
        .take(MAX_MESSAGE_LEN)
        .filter(|c| !c.is_control() || *c == '\n')
        .collect()
}

/// Extract button labels from `ClientResponse` bytes as sanitized UTF-8 strings.
pub(crate) fn parse_button_labels(request: &UserInputRequest<'_>) -> Vec<String> {
    request
        .responses
        .iter()
        .take(MAX_LABELS)
        .enumerate()
        .map(|(i, r)| {
            let label =
                String::from_utf8((**r).to_vec()).unwrap_or_else(|_| format!("Option {}", i + 1));
            label
                .chars()
                .take(MAX_LABEL_LEN)
                .filter(|c| !c.is_control())
                .collect()
        })
        .collect()
}

/// Auto-approves by returning the first response. For testing only.
pub struct AutoApprovePrompter;

impl UserInputPrompter for AutoApprovePrompter {
    async fn prompt(
        &self,
        request: &UserInputRequest<'static>,
        _delegate_key: &str,
        _caller: CallerIdentity,
        _owner: Option<UserId>,
    ) -> Option<(usize, ClientResponse<'static>)> {
        request
            .responses
            .first()
            .map(|r| (0, r.clone().into_owned()))
    }

    async fn prompt_capability(
        &self,
        _message: String,
        labels: Vec<String>,
        _delegate_key: &str,
        _caller: CallerIdentity,
    ) -> Option<usize> {
        (!labels.is_empty()).then_some(0)
    }
}

/// Always denies (returns None). For headless environments where no display
/// is available (e.g., gateway servers, CI).
#[allow(dead_code)]
pub struct AutoDenyPrompter;

impl UserInputPrompter for AutoDenyPrompter {
    async fn prompt(
        &self,
        _request: &UserInputRequest<'static>,
        _delegate_key: &str,
        _caller: CallerIdentity,
        _owner: Option<UserId>,
    ) -> Option<(usize, ClientResponse<'static>)> {
        None
    }
}

#[cfg(test)]
pub(crate) fn make_test_request(message: &str, responses: Vec<&str>) -> UserInputRequest<'static> {
    use freenet_stdlib::prelude::NotificationMessage;

    let msg = NotificationMessage::try_from(&serde_json::Value::String(message.to_string()))
        .expect("valid JSON");
    UserInputRequest {
        request_id: 1,
        message: msg,
        responses: responses
            .into_iter()
            .map(|r| ClientResponse::new(r.as_bytes().to_vec()))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn webapp(s: &str) -> CallerIdentity {
        CallerIdentity::WebApp(s.to_string())
    }

    /// A prompter whose no-tab notifier is a no-op, so calling `prompt()` in a
    /// test never spawns a real browser (the global prompt-event broadcast is
    /// shared across tests, so `receiver_count()` can read zero here). Tests
    /// that exercise the no-tab decision itself use
    /// [`DashboardPrompter::with_notifier`] with a recording stub instead.
    fn noop_prompter(pending: PendingPrompts) -> DashboardPrompter {
        DashboardPrompter::with_notifier(pending, test_ws_addr(), Arc::new(|_| {}), false)
    }

    /// Default ws-api bind address used by the prompter tests (loopback:7509),
    /// which `dashboard_authority` maps to the `127.0.0.1:7509` URL authority.
    fn test_ws_addr() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509)
    }

    #[tokio::test]
    async fn test_auto_approve_returns_first_response() {
        let req = make_test_request("Allow this?", vec!["Allow", "Deny"]);
        let result = AutoApprovePrompter
            .prompt(&req, "dkey", webapp("cid"), None)
            .await;
        let (idx, response) = result.unwrap();
        assert_eq!(idx, 0);
        assert_eq!(&*response, b"Allow");
    }

    #[tokio::test]
    async fn test_auto_approve_empty_responses() {
        let req = make_test_request("Allow this?", vec![]);
        let result = AutoApprovePrompter
            .prompt(&req, "dkey", webapp("cid"), None)
            .await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_auto_deny_always_returns_none() {
        let req = make_test_request("Allow this?", vec!["Allow", "Deny"]);
        let result = AutoDenyPrompter
            .prompt(&req, "dkey", webapp("cid"), None)
            .await;
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_button_labels() {
        let req = make_test_request("msg", vec!["Allow Once", "Always Allow", "Deny"]);
        let labels = parse_button_labels(&req);
        assert_eq!(labels, vec!["Allow Once", "Always Allow", "Deny"]);
    }

    #[test]
    fn test_parse_message_json_encoded() {
        let req = make_test_request("Hello world", vec![]);
        let msg = parse_message(&req);
        assert_eq!(msg, "Hello world");
    }

    #[test]
    fn test_parse_message_json_with_quotes() {
        use freenet_stdlib::prelude::NotificationMessage;
        let json_val = serde_json::Value::String("Test with \"quotes\"".to_string());
        let msg = NotificationMessage::try_from(&json_val).unwrap();
        let req = UserInputRequest {
            request_id: 1,
            message: msg,
            responses: vec![],
        };
        let parsed = parse_message(&req);
        assert_eq!(parsed, "Test with \"quotes\"");
    }

    #[tokio::test]
    async fn test_dashboard_prompter_max_pending() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());

        for i in 0..MAX_PENDING_PROMPTS {
            let (tx, _rx) = oneshot::channel();
            pending.insert(
                format!("nonce_{i}"),
                PendingPrompt {
                    author: PromptAuthor::Delegate,
                    message: "test".to_string(),
                    labels: vec!["OK".to_string()],
                    delegate_key: String::new(),
                    caller: CallerIdentity::None,
                    created_at: tokio::time::Instant::now(),
                    owner: None,
                    response_tx: tx,
                },
            );
        }

        let req = make_test_request("Over limit", vec!["Allow"]);
        let result = prompter.prompt(&req, "dkey", webapp("cid"), None).await;
        assert!(result.is_none());
    }

    /// #5544 P1b: a prompt future dropped mid-await must not leave its registry
    /// entry behind.
    ///
    /// `PARK_WORK_BUDGET` bounds a parked delegate's whole off-loop body and its
    /// prompts run sequentially inside it, so a slow first prompt leaves the
    /// second cancelled while it waits for a human — after `pending.insert`,
    /// before the explicit `pending.remove`. Nothing sweeps `pending`, so each
    /// orphan is permanent, and `MAX_PENDING_PROMPTS` of them auto-deny every
    /// later permission request on the node, for every delegate, forever.
    /// `PromptEntryGuard` is the only thing standing between that and a user;
    /// this is the only test of it.
    ///
    /// Cancellation is driven by dropping the future between polls rather than
    /// by a timer: the entry is inserted on the first poll (the first await is
    /// the wait for the human), so the drop lands in exactly the window the
    /// budget cancels in, with no wall-clock dependence.
    ///
    /// FALSIFY by neutering the guard's body — `if false && self.pending.remove(
    /// &self.nonce).is_some()`, the mutation that survived the whole 5465-test
    /// suite before this test existed. Both assertions go red.
    #[tokio::test]
    #[serial_test::serial(prompt_events)]
    async fn a_prompt_cancelled_mid_await_removes_its_pending_entry() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow", "Deny"]);

        let mut prompting = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), None));
        assert!(
            futures::poll!(prompting.as_mut()).is_pending(),
            "the prompt must be waiting for a human, not resolved"
        );
        let nonce = pending
            .iter()
            .next()
            .expect("the prompt must have registered a pending entry")
            .key()
            .clone();

        // Subscribe before the drop: the guard must also retire the prompt in
        // the UI, or every tab keeps showing a dialog nothing can answer.
        let mut events = prompt_events().subscribe();
        drop(prompting);

        assert!(
            pending.is_empty(),
            "a cancelled prompt must not leave its entry behind: nothing sweeps \
             `pending`, so MAX_PENDING_PROMPTS orphans auto-deny every later \
             permission request on this node (#5544 P1b)"
        );
        // The broadcast is process-global and shared with other tests, so match
        // on OUR nonce rather than on the next event to arrive.
        //
        // TWO CHANGES, and the first is the one that actually closes it.
        // `PROMPT_EVENTS` is process-global with a capacity of
        // `PROMPT_EVENT_CAPACITY`, shared with every other test in this binary,
        // so this receiver could fall behind through no fault of the code under
        // test. The `#[serial(prompt_events)]` attribute on the three tests in
        // this module that touch that channel stops THEM publishing into each
        // other's window. It does not cover every publisher: tests in
        // `server::client_api::permission_prompts` also send on this channel
        // and are not in that group, so under `cargo test` they can still
        // publish between the subscribe above and this drain (nextest's
        // process-per-test isolation hides it).
        //
        // That is why handling `Lagged` matters, and saying so matters too:
        // `while let Ok(..)` BREAKS on that arm, so a lagged
        // receiver reported `removed == false` and failed with a message
        // accusing `PromptEntryGuard` of never emitting `Removed`. Now the
        // skipped count rides in the failure message, so a lag caused by
        // another publisher is reported as that rather than blamed on the
        // guard. Only `Empty`/`Closed` end the drain.
        let mut removed = false;
        let mut lagged = 0u64;
        loop {
            match events.try_recv() {
                Ok(event) => {
                    if matches!(&event, PromptEvent::Removed { nonce: n, .. } if *n == nonce) {
                        removed = true;
                        break;
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    lagged += skipped;
                }
                Err(_) => break,
            }
        }
        assert!(
            removed,
            "the guard must emit Removed for the cancelled prompt so open tabs \
             stop displaying a dialog that can no longer be answered. \
             (Receiver lagged by {lagged} events; if that is non-zero this \
             binary published more than PROMPT_EVENT_CAPACITY prompt events \
             between the subscribe above and this drain, and the failure is \
             the shared channel rather than the guard.)"
        );
    }

    // ----- Hosted nodes: each prompt belongs to the user whose run raised it -----

    fn hosted_prompter(pending: PendingPrompts) -> DashboardPrompter {
        DashboardPrompter::with_notifier(pending, test_ws_addr(), Arc::new(|_| {}), true)
    }

    fn user(tag: u8) -> UserId {
        UserId::new([tag; 32])
    }

    fn insert_owned(pending: &PendingPrompts, nonce: &str, owner: Option<UserId>) {
        let (tx, _rx) = oneshot::channel();
        pending.insert(
            nonce.to_string(),
            PendingPrompt {
                author: PromptAuthor::Delegate,
                message: "held".to_string(),
                labels: vec!["OK".to_string()],
                delegate_key: String::new(),
                caller: CallerIdentity::None,
                created_at: tokio::time::Instant::now(),
                owner,
                response_tx: tx,
            },
        );
    }

    /// The owner passed to `prompt` is stored on the pending entry and carried
    /// by the `Added` event, and the `Removed` event a cancelled prompt emits
    /// names the same owner. The permission routes decide who may see and
    /// answer a prompt from exactly these three places.
    ///
    /// FALSIFY: store `owner: None` in `show_and_wait`'s insert, its `Added`
    /// snapshot, or emit `owner: None` from `PromptEntryGuard::drop`; the
    /// matching assertion fails.
    #[tokio::test]
    #[serial_test::serial(prompt_events)]
    async fn a_prompt_records_its_owner_in_the_entry_and_its_events() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = hosted_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow", "Deny"]);
        let mut events = prompt_events().subscribe();

        let mut prompting =
            Box::pin(prompter.prompt(&req, "dkey-owner", webapp("cid"), Some(user(1))));
        assert!(
            futures::poll!(prompting.as_mut()).is_pending(),
            "a hosted prompt with an owner must be shown and wait for an answer"
        );
        let (nonce, entry_created_at) = {
            let entry = pending
                .iter()
                .next()
                .expect("the prompt must have registered a pending entry");
            assert_eq!(
                entry.value().owner,
                Some(user(1)),
                "the pending entry must record the run's user"
            );
            (entry.key().clone(), entry.value().created_at)
        };

        let mut added_owner = None;
        let mut added_created_at = None;
        let mut removed_owner = None;
        let mut lagged = 0u64;
        drop(prompting);
        loop {
            match events.try_recv() {
                Ok(PromptEvent::Added(snap)) if snap.nonce == nonce => {
                    added_owner = Some(snap.owner);
                    added_created_at = Some(snap.created_at);
                }
                Ok(PromptEvent::Removed { nonce: n, owner }) if n == nonce => {
                    removed_owner = Some(owner);
                    break;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(n)) => lagged += n,
                Err(_) => break,
            }
        }
        // The broadcast is process-global; a lag means another test published
        // more than its capacity meanwhile, and is reported as that.
        assert_eq!(
            lagged, 0,
            "the shared prompt-event channel lagged by {lagged}"
        );
        assert_eq!(
            added_owner,
            Some(Some(user(1))),
            "the Added event must carry the owner"
        );
        assert_eq!(
            added_created_at,
            Some(entry_created_at),
            "the Added snapshot must preserve the pending entry's created_at instant"
        );
        assert_eq!(
            removed_owner,
            Some(Some(user(1))),
            "the Removed event of a cancelled prompt must carry the owner"
        );
    }

    /// A prompt that times out emits `Removed` with its owner too: that is the
    /// path through `show_and_wait`'s own cleanup rather than the guard.
    ///
    /// FALSIFY: emit `owner: None` from the timeout cleanup in `show_and_wait`.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial(prompt_events)]
    async fn a_timed_out_prompt_names_its_owner_when_it_is_removed() {
        let mut events = prompt_events().subscribe();
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = hosted_prompter(pending.clone());
        let req = make_test_request("timeout?", vec!["Allow"]);
        let handle = tokio::spawn(async move {
            prompter
                .prompt(&req, "dkey-owner-timeout", webapp("cid"), Some(user(2)))
                .await
        });
        let mut nonce = None;
        for _ in 0..50 {
            tokio::task::yield_now().await;
            if let Some(entry) = pending.iter().next() {
                nonce = Some(entry.key().clone());
                break;
            }
        }
        let nonce = nonce.expect("the prompt must register");
        tokio::time::advance(USER_INPUT_TIMEOUT + Duration::from_secs(1)).await;
        assert!(
            handle.await.unwrap().is_none(),
            "a timed-out prompt answers None"
        );
        let mut removed_owner = None;
        let mut lagged = 0u64;
        loop {
            match events.try_recv() {
                Ok(PromptEvent::Removed { nonce: n, owner }) if n == nonce => {
                    removed_owner = Some(owner);
                    break;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(n)) => lagged += n,
                Err(_) => break,
            }
        }
        assert_eq!(
            lagged, 0,
            "the shared prompt-event channel lagged by {lagged}"
        );
        assert_eq!(removed_owner, Some(Some(user(2))));
    }

    /// A hosted node refuses a prompt with no owner at once: there is no user
    /// it could be shown to, and showing it to every user is what the hosted
    /// rule forbids. Nothing is registered and the caller gets `None` without
    /// waiting for the timeout. Capability prompts carry no owner, so they are
    /// refused the same way.
    ///
    /// FALSIFY: delete the hosted ownerless refusal at the top of
    /// `show_and_wait`; the prompt registers and stays pending.
    #[tokio::test]
    async fn a_hosted_node_refuses_a_prompt_with_no_owner() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = hosted_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow"]);

        let mut prompting = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), None));
        assert!(
            matches!(
                futures::poll!(prompting.as_mut()),
                std::task::Poll::Ready(None)
            ),
            "an ownerless prompt on a hosted node must be refused at once"
        );
        assert!(
            pending.is_empty(),
            "a refused prompt must not be registered"
        );

        let mut asking = Box::pin(prompter.prompt_capability(
            "Allow background?".to_string(),
            vec!["Allow".to_string()],
            "dkey",
            webapp("cid"),
        ));
        assert!(
            matches!(
                futures::poll!(asking.as_mut()),
                std::task::Poll::Ready(None)
            ),
            "a capability prompt has no owner, so a hosted node refuses it"
        );
        assert!(pending.is_empty());
    }

    /// On a node that is not hosted an ownerless prompt is shown as before.
    #[tokio::test]
    async fn a_node_that_is_not_hosted_shows_a_prompt_with_no_owner() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow"]);
        let mut prompting = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), None));
        assert!(futures::poll!(prompting.as_mut()).is_pending());
        assert_eq!(pending.len(), 1);
        assert_eq!(pending.iter().next().unwrap().value().owner, None);
    }

    /// A hosted node never opens a browser on the node's own host: the users
    /// are elsewhere, and the standalone page is not served on a hosted node.
    ///
    /// FALSIFY: delete the hosted early return in `maybe_alert_no_tab`.
    #[test]
    fn a_hosted_node_never_opens_a_browser_for_a_prompt() {
        use std::sync::Mutex;
        let opened: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder: NoTabNotifier = {
            let opened = opened.clone();
            Arc::new(move |url: &str| opened.lock().unwrap().push(url.to_string()))
        };
        let prompter = DashboardPrompter::with_notifier(
            Arc::new(DashMap::new()),
            test_ws_addr(),
            recorder,
            true,
        );
        prompter.maybe_alert_no_tab("nonce-hosted", 0);
        assert!(
            opened.lock().unwrap().is_empty(),
            "a hosted node must not open a browser for a prompt"
        );
    }

    /// One hosted user token holds at most `MAX_PENDING_PROMPTS_PER_USER`
    /// prompts, and a token at that cap does not stop a prompt under another
    /// token while the node-wide cap has room. The node-wide cap is shared:
    /// several tokens at their cap can fill it, and this test does not claim
    /// otherwise.
    ///
    /// FALSIFY: delete the per-user cap in `show_and_wait`; user A's prompt
    /// past the cap registers. Count every pending prompt instead of A's
    /// own; user B's prompt is refused.
    #[tokio::test]
    async fn one_hosted_user_at_the_prompt_cap_does_not_block_another_user() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = hosted_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow"]);

        // One below the cap: A's next prompt is still shown.
        for i in 0..MAX_PENDING_PROMPTS_PER_USER - 1 {
            insert_owned(&pending, &format!("a-{i}"), Some(user(0xA)));
        }
        let mut below = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), Some(user(0xA))));
        assert!(
            futures::poll!(below.as_mut()).is_pending(),
            "a user below the cap must get the prompt"
        );
        assert_eq!(pending.len(), MAX_PENDING_PROMPTS_PER_USER);

        // At the cap: A's next prompt is refused at once.
        let mut over = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), Some(user(0xA))));
        assert!(
            matches!(futures::poll!(over.as_mut()), std::task::Poll::Ready(None)),
            "a user at the cap must be refused"
        );
        assert_eq!(pending.len(), MAX_PENDING_PROMPTS_PER_USER);

        // Another user is not blocked by A.
        let mut other = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), Some(user(0xB))));
        assert!(
            futures::poll!(other.as_mut()).is_pending(),
            "a user at the cap must not block another user's prompt"
        );
        assert_eq!(
            pending
                .iter()
                .filter(|e| e.value().owner == Some(user(0xB)))
                .count(),
            1
        );
    }

    /// Concurrent prompts cannot together pass the caps: the counts and the
    /// insert are one critical section, shared by every prompter in the
    /// process. With a pause inside that section, every prompt would pass the
    /// counts during the pause if they were not. The prompts alternate between
    /// three prompters over one map. One user's 24 concurrent prompts leave at
    /// most `MAX_PENDING_PROMPTS_PER_USER` registered, and 64 users'
    /// concurrent prompts leave at most `MAX_PENDING_PROMPTS`.
    ///
    /// Serial with the other users of the shared prompt-event channel, which
    /// these prompts publish to. Every wait is bounded, so a panicking thread
    /// fails the test instead of hanging it.
    ///
    /// FALSIFY: in `show_and_wait`, drop the admission guard before the pause
    /// (`drop(_admission)`), or give each prompter its own lock; far more
    /// prompts than the caps register.
    #[test]
    #[serial_test::serial(prompt_events)]
    fn concurrent_hosted_prompts_cannot_pass_the_caps_together() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        const WAIT_LIMIT: Duration = Duration::from_secs(60);

        fn wait_until(what: &str, cond: impl Fn() -> bool) {
            let deadline = std::time::Instant::now() + WAIT_LIMIT;
            while !cond() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for {what}"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        fn registered_after_concurrent_prompts(owners: Vec<UserId>) -> PendingPrompts {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let pending: PendingPrompts = Arc::new(DashMap::new());
            // Three, not two: a lock per prompter would then admit in rounds of
            // three, which overshoots both caps (9 and 33) rather than landing
            // on them.
            let prompters: Vec<Arc<DashboardPrompter>> = (0..3)
                .map(|_| {
                    let mut p = hosted_prompter(pending.clone());
                    // Long enough that, without the lock, every thread released
                    // by the start gate reaches the counts inside one pause even
                    // on a loaded machine.
                    p.admission_pause = Duration::from_millis(100);
                    Arc::new(p)
                })
                .collect();
            let n = owners.len();
            let ready = Arc::new(AtomicUsize::new(0));
            let polled = Arc::new(AtomicUsize::new(0));
            let release = Arc::new(AtomicBool::new(false));
            let threads: Vec<_> = owners
                .into_iter()
                .enumerate()
                .map(|(i, owner)| {
                    let (prompter, handle) = (prompters[i % 3].clone(), rt.handle().clone());
                    let (ready, polled, release) = (ready.clone(), polled.clone(), release.clone());
                    std::thread::spawn(move || {
                        let req = make_test_request("Allow this?", vec!["Allow"]);
                        let mut fut = Box::pin(prompter.prompt(
                            &req,
                            "dkey",
                            CallerIdentity::None,
                            Some(owner),
                        ));
                        ready.fetch_add(1, Ordering::SeqCst);
                        wait_until("every thread to be ready", || {
                            ready.load(Ordering::SeqCst) == n
                        });
                        handle.block_on(async {
                            drop(futures::poll!(fut.as_mut()));
                        });
                        polled.fetch_add(1, Ordering::SeqCst);
                        wait_until("the release", || release.load(Ordering::SeqCst));
                        drop(fut);
                    })
                })
                .collect();
            wait_until("every prompt to be polled", || {
                polled.load(Ordering::SeqCst) == n
            });
            let snapshot: PendingPrompts = Arc::new(DashMap::new());
            for e in pending.iter() {
                insert_owned(&snapshot, e.key(), e.value().owner);
            }
            release.store(true, Ordering::SeqCst);
            for t in threads {
                t.join().unwrap();
            }
            snapshot
        }

        let one_user = registered_after_concurrent_prompts(vec![user(7); 24]);
        assert_eq!(
            one_user.len(),
            MAX_PENDING_PROMPTS_PER_USER,
            "one user token's concurrent prompts must stop at the per-user cap"
        );

        let many_users = registered_after_concurrent_prompts((0..64u8).map(user).collect());
        assert_eq!(
            many_users.len(),
            MAX_PENDING_PROMPTS,
            "concurrent prompts must stop at the node-wide cap"
        );
    }

    /// The node builds its prompter from its client-API config, hosted flag
    /// included.
    ///
    /// FALSIFY: pass `false` instead of `ws_api.hosted_mode` in
    /// `dashboard_prompter_for`.
    #[test]
    fn the_node_prompter_takes_the_hosted_flag_from_the_config() {
        let mut ws_api = crate::config::WebsocketApiConfig::from(test_ws_addr());
        ws_api.hosted_mode = true;
        let hosted = dashboard_prompter_for(&ws_api);
        assert!(
            hosted.hosted_mode,
            "a hosted config must build a hosted prompter"
        );
        assert_eq!(hosted.dashboard_authority, "127.0.0.1:7509");
        ws_api.hosted_mode = false;
        assert!(!dashboard_prompter_for(&ws_api).hosted_mode);
    }

    /// On a node that is not hosted the per-user cap does not apply; only the
    /// node-wide cap does, as before.
    #[tokio::test]
    async fn the_per_user_cap_applies_only_on_a_hosted_node() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());
        let req = make_test_request("Allow this?", vec!["Allow"]);
        for i in 0..MAX_PENDING_PROMPTS_PER_USER {
            insert_owned(&pending, &format!("n-{i}"), None);
        }
        let mut more = Box::pin(prompter.prompt(&req, "dkey", webapp("cid"), None));
        assert!(futures::poll!(more.as_mut()).is_pending());
    }

    #[test]
    fn test_nonce_is_32_hex_chars() {
        let nonce = generate_nonce();
        assert_eq!(nonce.len(), 32);
        assert!(nonce.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn test_parse_message_strips_control_chars() {
        use freenet_stdlib::prelude::NotificationMessage;
        let json_val = serde_json::Value::String("Hello\x00\x07world".to_string());
        let msg = NotificationMessage::try_from(&json_val).unwrap();
        let req = UserInputRequest {
            request_id: 1,
            message: msg,
            responses: vec![],
        };
        let parsed = parse_message(&req);
        assert_eq!(parsed, "Helloworld");
    }

    #[test]
    fn test_parse_button_labels_invalid_utf8() {
        use freenet_stdlib::prelude::NotificationMessage;
        let req = UserInputRequest {
            request_id: 1,
            message: NotificationMessage::try_from(&serde_json::Value::String("msg".to_string()))
                .unwrap(),
            responses: vec![
                ClientResponse::new(b"Valid".to_vec()),
                ClientResponse::new(vec![0xFF, 0xFE]),
            ],
        };
        let labels = parse_button_labels(&req);
        assert_eq!(labels, vec!["Valid", "Option 2"]);
    }

    // ----- Sanitization-cap boundary tests (issue #3821) -----
    //
    // `parse_message` / `parse_button_labels` enforce the producer-side
    // display caps MAX_MESSAGE_LEN (2048), MAX_LABEL_LEN (64) and
    // MAX_LABELS (10). The existing tests above cover control-char
    // stripping and invalid-UTF-8 fallback but never exercise the length
    // caps at their boundaries. These tests pin the exact at-limit /
    // over-limit behaviour so a future cap change (or a refactor that
    // moves the `.take()` before/after the `.filter()`) is caught.

    /// A message exactly at MAX_MESSAGE_LEN chars passes through untouched.
    #[test]
    fn test_parse_message_at_max_len_unchanged() {
        let msg = "a".repeat(MAX_MESSAGE_LEN);
        let req = make_test_request(&msg, vec![]);
        let parsed = parse_message(&req);
        assert_eq!(parsed.chars().count(), MAX_MESSAGE_LEN);
        assert_eq!(parsed, msg);
    }

    /// A message one char over MAX_MESSAGE_LEN is truncated to the cap.
    #[test]
    fn test_parse_message_over_max_len_truncated() {
        let msg = "a".repeat(MAX_MESSAGE_LEN + 1);
        let req = make_test_request(&msg, vec![]);
        let parsed = parse_message(&req);
        assert_eq!(parsed.chars().count(), MAX_MESSAGE_LEN);
    }

    /// Truncation counts by `char`, not byte: a multi-byte message over the
    /// cap must truncate at MAX_MESSAGE_LEN codepoints without splitting a
    /// grapheme (which would otherwise risk a panic on a byte boundary).
    #[test]
    fn test_parse_message_over_max_len_char_based() {
        let msg = "\u{1F525}".repeat(MAX_MESSAGE_LEN + 5);
        let req = make_test_request(&msg, vec![]);
        let parsed = parse_message(&req);
        assert_eq!(parsed.chars().count(), MAX_MESSAGE_LEN);
        assert!(parsed.chars().all(|c| c == '\u{1F525}'));
    }

    /// A button label exactly at MAX_LABEL_LEN chars passes through untouched.
    #[test]
    fn test_parse_button_labels_at_max_label_len_unchanged() {
        let label = "x".repeat(MAX_LABEL_LEN);
        let req = make_test_request("msg", vec![label.as_str()]);
        let labels = parse_button_labels(&req);
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].chars().count(), MAX_LABEL_LEN);
        assert_eq!(labels[0], label);
    }

    /// A button label one char over MAX_LABEL_LEN is truncated to the cap.
    #[test]
    fn test_parse_button_labels_over_max_label_len_truncated() {
        let label = "x".repeat(MAX_LABEL_LEN + 1);
        let req = make_test_request("msg", vec![label.as_str()]);
        let labels = parse_button_labels(&req);
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].chars().count(), MAX_LABEL_LEN);
    }

    /// Exactly MAX_LABELS responses are all kept.
    #[test]
    fn test_parse_button_labels_at_max_labels_kept() {
        let resp: Vec<String> = (0..MAX_LABELS).map(|i| format!("Option {i}")).collect();
        let resp_refs: Vec<&str> = resp.iter().map(String::as_str).collect();
        let req = make_test_request("msg", resp_refs);
        let labels = parse_button_labels(&req);
        assert_eq!(labels.len(), MAX_LABELS);
    }

    /// One response over MAX_LABELS drops the extra label(s): the rendered
    /// button grid is capped so a delegate can't force an arbitrary count.
    #[test]
    fn test_parse_button_labels_over_max_labels_capped() {
        let resp: Vec<String> = (0..MAX_LABELS + 1).map(|i| format!("Option {i}")).collect();
        let resp_refs: Vec<&str> = resp.iter().map(String::as_str).collect();
        let req = make_test_request("msg", resp_refs);
        let labels = parse_button_labels(&req);
        assert_eq!(labels.len(), MAX_LABELS);
    }

    #[test]
    fn test_parse_message_raw_utf8() {
        use freenet_stdlib::prelude::NotificationMessage;
        let raw_msg =
            NotificationMessage::try_from(&serde_json::Value::String("Raw message".to_string()))
                .unwrap();
        let req = UserInputRequest {
            request_id: 1,
            message: raw_msg,
            responses: vec![],
        };
        let msg = parse_message(&req);
        assert_eq!(msg, "Raw message");
    }

    #[tokio::test]
    async fn test_auto_approve_with_three_responses() {
        let req = make_test_request("Allow?", vec!["Allow Once", "Always Allow", "Deny"]);
        let result = AutoApprovePrompter
            .prompt(&req, "dkey", webapp("cid"), None)
            .await;
        let (idx, response) = result.unwrap();
        assert_eq!(idx, 0);
        assert_eq!(&*response, b"Allow Once");
    }

    #[tokio::test]
    async fn test_auto_deny_with_multiple_responses() {
        let req = make_test_request("Allow?", vec!["Allow Once", "Always Allow", "Deny"]);
        let result = AutoDenyPrompter
            .prompt(&req, "dkey", webapp("cid"), None)
            .await;
        assert!(result.is_none());
    }

    // Regression test for issue #3857: the dashboard prompter MUST populate
    // PendingPrompt's identity fields from the runtime-attested values passed
    // into prompt(), not hardcode them to "Unknown". Without this, the
    // permission overlay renders "Unknown" in the structured identity slots,
    // forcing the user to trust the delegate's self-authored message for
    // attribution, which a malicious delegate could spoof.
    #[tokio::test]
    async fn test_dashboard_prompter_populates_webapp_caller() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());

        let req = make_test_request("Approve?", vec!["Allow", "Deny"]);
        let pending_clone = pending.clone();
        let handle = tokio::spawn(async move {
            prompter
                .prompt(&req, "DLGKEY123", webapp("CONTRACT456"), None)
                .await
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let entry = pending_clone
            .iter()
            .next()
            .expect("prompt should be registered");
        assert_eq!(entry.value().delegate_key, "DLGKEY123");
        assert_eq!(
            entry.value().caller,
            CallerIdentity::WebApp("CONTRACT456".to_string())
        );

        let nonce = entry.key().clone();
        drop(entry);
        let (_, prompt) = pending_clone.remove(&nonce).unwrap();
        prompt.response_tx.send(1).unwrap();
        let _ = handle.await.unwrap();
    }

    // When no web-app caller is attested (delegate-to-delegate, local client,
    // or any other non-WebApp invocation path), the prompt should record
    // CallerIdentity::None — distinct from WebApp(""), so the UI can render a
    // dedicated "No app caller" line rather than a blank field.
    #[tokio::test]
    async fn test_dashboard_prompter_records_none_caller() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());

        let req = make_test_request("Approve?", vec!["Allow"]);
        let pending_clone = pending.clone();
        let handle = tokio::spawn(async move {
            prompter
                .prompt(&req, "DLGKEY", CallerIdentity::None, None)
                .await
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let entry = pending_clone
            .iter()
            .next()
            .expect("prompt should be registered");
        assert_eq!(entry.value().delegate_key, "DLGKEY");
        assert_eq!(entry.value().caller, CallerIdentity::None);

        let nonce = entry.key().clone();
        drop(entry);
        let (_, prompt) = pending_clone.remove(&nonce).unwrap();
        prompt.response_tx.send(0).unwrap();
        let _ = handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_dashboard_prompter_happy_path() {
        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());

        let req = make_test_request("Allow signing?", vec!["Allow", "Deny"]);

        // Spawn the prompt in a task
        let pending_clone = pending.clone();
        let handle =
            tokio::spawn(async move { prompter.prompt(&req, "dkey", webapp("cid"), None).await });

        // Wait briefly for the prompt to be inserted
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Find the nonce and respond
        let nonce = pending_clone
            .iter()
            .next()
            .expect("should have a pending prompt")
            .key()
            .clone();

        let (_, prompt) = pending_clone.remove(&nonce).unwrap();
        prompt.response_tx.send(0).unwrap();

        let result = handle.await.unwrap();
        let (idx, response) = result.unwrap();
        assert_eq!(idx, 0);
        assert_eq!(&*response, b"Allow");
    }

    /// `DashboardPrompter::prompt` fires `PromptEvent::Added` after inserting
    /// the entry. The cleanup `Removed` is only fired by the prompter when
    /// the entry was still present at cleanup time. When an external party
    /// (the HTTP `/respond` handler in production) already removed the
    /// entry, the prompter's cleanup is a no-op and the external remover is
    /// responsible for emitting `Removed`. This test exercises that
    /// double-emit-avoidance path; the timeout-driven `Removed` path is
    /// covered by `test_prompt_timeout_emits_removed`.
    #[tokio::test]
    #[serial_test::serial(prompt_events)]
    async fn test_prompt_added_emitted_and_external_remove_skips_cleanup_removed() {
        // Subscribe BEFORE spawning the prompter so we don't miss the
        // synchronous Added event.
        let mut rx = prompt_events().subscribe();

        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());
        let req = make_test_request("lifecycle?", vec!["Allow", "Deny"]);

        let pending_clone = pending.clone();
        let handle = tokio::spawn(async move {
            prompter
                .prompt(&req, "dkey-lc", webapp("cid-lc"), None)
                .await
        });

        // Drain events until we see our specific Added (other tests in the
        // same process may fire concurrently against the global broadcast).
        let mut added_nonce: Option<String> = None;
        for _ in 0..50 {
            match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await {
                Ok(Ok(PromptEvent::Added(snap))) if snap.delegate_key == "dkey-lc" => {
                    added_nonce = Some(snap.nonce.clone());
                    break;
                }
                Ok(_) => continue, // unrelated event from another test, keep draining
                Err(_) => break,   // timeout: no event in window
            }
        }
        let nonce = added_nonce.expect("PromptEvent::Added with our delegate_key");

        // Respond so the prompter exits its timeout wait and runs cleanup.
        let (_, prompt) = pending_clone.remove(&nonce).unwrap();
        prompt.response_tx.send(0).unwrap();
        let _ = handle.await.unwrap();

        // Expect a matching Removed for that nonce. May be interleaved with
        // unrelated events.
        let mut saw_removed = false;
        for _ in 0..50 {
            match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await {
                Ok(Ok(PromptEvent::Removed { nonce: n, .. })) if n == nonce => {
                    saw_removed = true;
                    break;
                }
                Ok(_) => continue,
                Err(_) => break,
            }
        }
        // Note: in this test the response handler ran inside the
        // pending_clone.remove path (we removed the entry ourselves via
        // pending_clone.remove). DashboardPrompter's cleanup remove
        // returned None (was_present=false) so it did NOT emit Removed.
        // That path is only fired when the prompter's own cleanup
        // actually removes the entry (timeout / channel-dropped paths).
        // The HTTP `/respond` handler fires Removed in the success
        // path; that's covered by the permission-endpoint integration tests
        // (WebSocket and legacy SSE).
        assert!(
            !saw_removed,
            "this test exercises the manual-remove path; \
             Removed should fire only from the prompter's own cleanup \
             (timeout) or the HTTP respond handler (covered elsewhere)"
        );
    }

    /// When the prompter's own timeout cleanup runs, it must emit Removed
    /// so subscribers on either transport dismiss the overlay.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial(prompt_events)]
    async fn test_prompt_timeout_emits_removed() {
        let mut rx = prompt_events().subscribe();

        let pending: PendingPrompts = Arc::new(DashMap::new());
        let prompter = noop_prompter(pending.clone());
        let req = make_test_request("timeout?", vec!["Allow"]);

        let handle = tokio::spawn(async move {
            prompter
                .prompt(&req, "dkey-timeout", webapp("cid-timeout"), None)
                .await
        });

        // Capture the nonce of our specific Added event.
        let mut our_nonce: Option<String> = None;
        for _ in 0..50 {
            tokio::task::yield_now().await;
            match rx.try_recv() {
                Ok(PromptEvent::Added(snap)) if snap.delegate_key == "dkey-timeout" => {
                    our_nonce = Some(snap.nonce.clone());
                    break;
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(_) => break,
            }
        }
        let nonce = our_nonce.expect("Added event for the timeout test");

        // Advance virtual time past the prompt timeout.
        tokio::time::advance(USER_INPUT_TIMEOUT + Duration::from_secs(1)).await;
        let _ = handle.await.unwrap();

        let mut saw_removed = false;
        for _ in 0..50 {
            match rx.try_recv() {
                Ok(PromptEvent::Removed { nonce: n, .. }) if n == nonce => {
                    saw_removed = true;
                    break;
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(_) => break,
            }
        }
        assert!(
            saw_removed,
            "prompter timeout must emit PromptEvent::Removed"
        );
    }

    // #3820: when a permission prompt is created and no dashboard tab is
    // connected to display it (zero permission subscribers), the prompter must open
    // the standalone permission page in the user's browser so the prompt stays
    // actionable instead of silently auto-denying after the timeout. When a tab
    // IS connected it receives the prompt over the permission channel and the
    // browser must NOT be
    // opened. We drive `maybe_alert_no_tab` directly with a recording notifier
    // because the prompt-event broadcast is a process-global shared across
    // tests, so its live `receiver_count()` isn't deterministic here.
    #[test]
    fn maybe_alert_no_tab_opens_browser_only_when_no_subscribers() {
        use std::sync::Mutex;

        let opened: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder: NoTabNotifier = {
            let opened = opened.clone();
            Arc::new(move |url: &str| opened.lock().unwrap().push(url.to_string()))
        };
        let prompter = DashboardPrompter::with_notifier(
            Arc::new(DashMap::new()),
            test_ws_addr(),
            recorder,
            false,
        );

        // A tab is connected (>= 1 subscriber): do not open the browser.
        prompter.maybe_alert_no_tab("nonce-with-tab", 1);
        assert!(
            opened.lock().unwrap().is_empty(),
            "browser must not open when a dashboard tab is connected"
        );

        // No tab connected (0 subscribers): open the standalone permission page.
        prompter.maybe_alert_no_tab("nonce-no-tab", 0);
        assert_eq!(
            opened.lock().unwrap().as_slice(),
            ["http://127.0.0.1:7509/permission/nonce-no-tab"],
            "browser must open exactly the standalone permission page for the prompt"
        );
    }

    // The permission-page URL must use the configured ws-api port, not a
    // hardcoded 7509 — a node on a custom port still opens the right dashboard.
    #[test]
    fn maybe_alert_no_tab_url_uses_configured_port() {
        use std::sync::Mutex;

        let opened: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder: NoTabNotifier = {
            let opened = opened.clone();
            Arc::new(move |url: &str| opened.lock().unwrap().push(url.to_string()))
        };
        let prompter = DashboardPrompter::with_notifier(
            Arc::new(DashMap::new()),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41234),
            recorder,
            false,
        );

        prompter.maybe_alert_no_tab("abc", 0);
        assert_eq!(
            opened.lock().unwrap().as_slice(),
            ["http://127.0.0.1:41234/permission/abc"]
        );
    }

    // A burst of no-tab prompts within NO_TAB_OPEN_COOLDOWN must open only one
    // browser tab, not one per prompt (which could reach MAX_PENDING_PROMPTS
    // tabs). Suppressed prompts fall back to the pre-existing auto-deny, so the
    // cooldown never makes a prompt worse off. After the window elapses, the
    // next no-tab prompt opens again.
    #[tokio::test(start_paused = true)]
    async fn maybe_alert_no_tab_cooldown_suppresses_burst() {
        use std::sync::Mutex;

        let opened: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder: NoTabNotifier = {
            let opened = opened.clone();
            Arc::new(move |url: &str| opened.lock().unwrap().push(url.to_string()))
        };
        let prompter = DashboardPrompter::with_notifier(
            Arc::new(DashMap::new()),
            test_ws_addr(),
            recorder,
            false,
        );

        // First no-tab prompt opens a tab; the burst that follows (no virtual
        // time elapsed) is suppressed.
        prompter.maybe_alert_no_tab("a", 0);
        prompter.maybe_alert_no_tab("b", 0);
        prompter.maybe_alert_no_tab("c", 0);
        assert_eq!(
            opened.lock().unwrap().len(),
            1,
            "a burst within the cooldown window must open only one tab"
        );

        // Once the cooldown elapses, the next no-tab prompt opens again.
        tokio::time::advance(NO_TAB_OPEN_COOLDOWN + Duration::from_millis(1)).await;
        prompter.maybe_alert_no_tab("d", 0);
        assert_eq!(
            opened.lock().unwrap().len(),
            2,
            "a no-tab prompt after the cooldown window must open a tab"
        );
    }

    // #3820 (codex review): the dashboard URL must target the always-bound
    // primary listener, never the best-effort cross-family companion. A
    // wildcard bind maps to the loopback of its OWN family; a loopback or
    // specific bind is used as-is, with IPv6 literals bracketed.
    #[test]
    fn dashboard_authority_maps_bind_address_to_reachable_url_host() {
        // IPv6 wildcard (`--ws-api-address ::`, or the auto-widened bind):
        // primary is IPv6, so use the IPv6 loopback rather than the
        // best-effort IPv4 companion.
        assert_eq!(
            dashboard_authority(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 7509)),
            "[::1]:7509"
        );
        // IPv4 wildcard: primary is IPv4.
        assert_eq!(
            dashboard_authority(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509)),
            "127.0.0.1:7509"
        );
        // Explicit loopback binds are served on exactly that address.
        assert_eq!(
            dashboard_authority(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509)),
            "127.0.0.1:7509"
        );
        assert_eq!(
            dashboard_authority(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 7509)),
            "[::1]:7509"
        );
        // A specific interface bind has no companion: target it.
        assert_eq!(
            dashboard_authority(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)),
                8000
            )),
            "192.168.1.5:8000"
        );
        // IPv6 literals must be bracketed in the URL authority.
        assert_eq!(
            dashboard_authority(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
                8000
            )),
            "[2001:db8::1]:8000"
        );
    }

    /// Source-level regression pin for the #3933 null-stdio rule applied to the
    /// #3820 browser-open helper.
    ///
    /// `open_permission_page_in_browser` is reachable from the contract
    /// executor task, which on Windows can run with no valid console (service /
    /// autostart) after `FreeConsole()`. The macOS/Linux `Command::spawn` for
    /// `open` / `xdg-open` MUST null all three standard handles or `spawn()`
    /// fails with "The handle is invalid" (os error 6) and the browser silently
    /// never opens. The failure is Windows-only and needs a detached console,
    /// so it can't be exercised portably; pin the source-level invariant
    /// instead. See #3933 / #3820.
    #[test]
    fn open_permission_page_spawn_must_null_all_three_standard_handles() {
        // The real definition appears earlier in the file than this test's
        // string literal of the same signature, so `split_once` anchors on it.
        let src = include_str!("user_input.rs");
        let (_, after_fn_start) = src
            .split_once("fn open_permission_page_in_browser(url: &str) {")
            .expect("open_permission_page_in_browser definition not found");
        // Restrict the search window to the function body, which ends at the
        // next top-level `#[cfg(test)]` item. This ASSUMES
        // `open_permission_page_in_browser` is immediately followed by the
        // `#[cfg(test)] impl DashboardPrompter` test constructor: if non-test
        // code is inserted between them, the window widens to include it and
        // this assertion would also scan that code. Keep them adjacent.
        let body = after_fn_start
            .split_once("\n#[cfg(test)]")
            .map(|(b, _)| b)
            .unwrap_or(after_fn_start);
        for handle in ["stdin", "stdout", "stderr"] {
            let pattern = format!(".{handle}(std::process::Stdio::null())");
            assert!(
                body.contains(&pattern),
                "open_permission_page_in_browser must call `{pattern}` — without \
                 it, a Windows service/autostart node fails `Command::spawn()` \
                 with os error 6 (handle invalid after FreeConsole) and the \
                 permission page silently never opens. See #3933 / #3820."
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn remaining_secs_from_tracks_elapsed_time_and_clamps_to_zero() {
        let created = tokio::time::Instant::now();
        assert_eq!(remaining_secs_from(created), 60);

        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(remaining_secs_from(created), 60);

        tokio::time::advance(Duration::from_millis(999)).await;
        assert_eq!(remaining_secs_from(created), 59);

        tokio::time::advance(Duration::from_millis(29_200)).await; // 30.2s elapsed
        assert_eq!(remaining_secs_from(created), 30);

        tokio::time::advance(Duration::from_millis(29_300)).await; // 59.5s elapsed
        assert_eq!(remaining_secs_from(created), 1);

        tokio::time::advance(Duration::from_millis(500)).await; // 60.0s elapsed
        assert_eq!(remaining_secs_from(created), 0);

        tokio::time::advance(Duration::from_secs(30)).await; // 90.0s elapsed
        assert_eq!(remaining_secs_from(created), 0);
    }
}
