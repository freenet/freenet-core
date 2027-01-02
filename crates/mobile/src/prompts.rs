//! Permission prompts for the host's own UI.
//!
//! A delegate, or the node itself, can ask the user a question. The web pages
//! a node serves show it themselves, but a bundled page or a native screen has
//! no such page around it, and an unanswered prompt expires after a minute.
//! While a listener is set, one task per node session subscribes to the node's
//! prompts over loopback and reports each one opening and closing.
//!
//! A prompt's id is all it takes to answer it, so ids are never logged.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::StreamExt;
use serde::Deserialize;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, header};

use crate::error::{ClientErrorKind, MobileError};
use crate::node::MobileNode;
use crate::runtime::notify;
use crate::settings::loopback_origin;

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Closed ids kept so that a late event cannot reopen one. Core holds at most
/// 32 prompts and queues at most 128 events, so nothing older can still come.
const CLOSED_IDS: usize = 256;

/// A question for the user. It has no `Debug`, so the id cannot reach a log.
#[derive(Clone, uniffi::Record)]
pub struct PermissionPrompt {
    /// Answers the prompt, so treat it as a secret.
    pub id: String,
    /// Whether the node wrote `message`. Otherwise a delegate did, and it can
    /// claim anything: say which one it was next to the text.
    pub from_node: bool,
    pub message: String,
    /// The answers, one button each, in this order: at most 8 of up to 64
    /// characters. A delegate chooses how many there are and what they say.
    pub labels: Vec<String>,
    pub delegate_key: String,
    /// The contract id of the web app that made the request, when the page
    /// came from the node.
    pub web_app: Option<String>,
    pub remaining_secs: u32,
}

/// Receives permission prompts on a runtime thread. Implementations hand them
/// to the platform's own executor.
///
/// Core keeps one set of prompts per process, so a listener receives every
/// prompt in the process, whichever node raised it. Apps run one node.
///
/// A page the node serves also shows prompts, including those of other apps.
/// Decide from what is on screen, not from `web_app`: while such a page is
/// visible leave the prompt to it, otherwise show it natively.
#[uniffi::export(with_foreign)]
pub trait PermissionPromptListener: Send + Sync {
    fn on_prompt(&self, prompt: PermissionPrompt);
    /// The prompt was answered here or elsewhere, it expired, the node
    /// stopped, or another listener took over.
    fn on_prompt_closed(&self, id: String);
}

/// A prompt as the node's `/permission` routes send it.
#[derive(Clone, Deserialize)]
struct WirePrompt {
    nonce: String,
    author: String,
    message: String,
    labels: Vec<String>,
    delegate_key: String,
    caller: WireCaller,
    remaining_secs: u32,
}

#[derive(Clone, Deserialize)]
struct WireCaller {
    kind: String,
    hash: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
enum PromptEvent {
    PromptAdded(WirePrompt),
    PromptRemoved {
        nonce: String,
    },
    /// The node dropped events because this end was slow.
    Resync {},
}

impl From<WirePrompt> for PermissionPrompt {
    fn from(prompt: WirePrompt) -> Self {
        Self {
            id: prompt.nonce,
            from_node: prompt.author == "node",
            message: prompt.message,
            labels: prompt.labels,
            delegate_key: prompt.delegate_key,
            web_app: prompt
                .caller
                .hash
                .filter(|_| prompt.caller.kind == "webapp"),
            remaining_secs: prompt.remaining_secs,
        }
    }
}

/// What one listener has been told. Each prompt opens once and closes once.
struct Reported {
    listener: Arc<dyn PermissionPromptListener>,
    open: HashSet<String>,
    closed: VecDeque<String>,
}

impl Reported {
    fn new(listener: Arc<dyn PermissionPromptListener>) -> Self {
        Self {
            listener,
            open: HashSet::new(),
            closed: VecDeque::new(),
        }
    }

    fn opened(&mut self, prompt: WirePrompt) {
        if !self.closed.contains(&prompt.nonce) && self.open.insert(prompt.nonce.clone()) {
            notify(|| self.listener.on_prompt(prompt.into()));
        }
    }

    fn closed(&mut self, id: String) {
        if self.closed.contains(&id) {
            return;
        }
        if self.closed.len() == CLOSED_IDS {
            self.closed.pop_front();
        }
        self.closed.push_back(id.clone());
        if self.open.remove(&id) {
            notify(|| self.listener.on_prompt_closed(id));
        }
    }

    /// Bring the listener in line with the node's full list.
    fn reconcile(&mut self, listed: Vec<WirePrompt>) {
        let gone: Vec<String> = self
            .open
            .iter()
            .filter(|id| !listed.iter().any(|prompt| prompt.nonce == **id))
            .cloned()
            .collect();
        for id in gone {
            self.closed(id);
        }
        for prompt in listed {
            self.opened(prompt);
        }
    }

    /// Report prompts until the connection ends.
    async fn follow(&mut self, port: u16) -> Result<(), MobileError> {
        let mut request = format!("ws://127.0.0.1:{port}/permission/events/ws")
            .into_client_request()
            .map_err(MobileError::internal)?;
        request.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::try_from(loopback_origin(port)).map_err(MobileError::internal)?,
        );
        let (mut events, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|e| MobileError::client(ClientErrorKind::Disconnected, e.to_string()))?;
        // The node subscribes this socket before it answers, so whatever
        // happens after the list is read follows as an event. Earlier events
        // repeat reported prompts, or briefly open one whose removal follows.
        self.reconcile(pending(port).await?);
        while let Some(Ok(message)) = events.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            match serde_json::from_str(text.as_str()) {
                Ok(PromptEvent::PromptAdded(prompt)) => self.opened(prompt),
                Ok(PromptEvent::PromptRemoved { nonce }) => self.closed(nonce),
                Ok(PromptEvent::Resync {}) => self.reconcile(pending(port).await?),
                // The error can quote the event, and with it the id.
                Err(_) => tracing::warn!("ignored a permission event this build cannot read"),
            }
        }
        Ok(())
    }
}

/// Runs also when the task is aborted, so no prompt outlives the node session
/// on the host's screen.
impl Drop for Reported {
    fn drop(&mut self) {
        for id in self.open.drain() {
            notify(|| self.listener.on_prompt_closed(id));
        }
    }
}

/// Report prompts to the node's current listener until the session ends. With
/// no listener there is no subscription.
pub(crate) async fn watch_prompts(node: Weak<MobileNode>, port: u16, session: u64) {
    let Some(mut listeners) = node.upgrade().map(|node| node.prompt_listeners()) else {
        return;
    };
    loop {
        let listener = listeners.borrow_and_update().clone();
        let changed = match listener {
            None => listeners.changed().await,
            Some(listener) => tokio::select! {
                changed = listeners.changed() => changed,
                () = report_prompts(&node, port, session, listener) => return,
            },
        };
        // The node was dropped.
        if changed.is_err() {
            return;
        }
    }
}

async fn report_prompts(
    node: &Weak<MobileNode>,
    port: u16,
    session: u64,
    listener: Arc<dyn PermissionPromptListener>,
) {
    let mut reported = Reported::new(listener);
    while node
        .upgrade()
        .is_some_and(|node| node.is_running_session(session))
    {
        if let Err(err) = reported.follow(port).await {
            tracing::debug!("the permission prompt connection failed: {err}");
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

/// Send one request to a permission route, as the node's own page would.
async fn send(
    port: u16,
    route: &str,
    answer: Option<serde_json::Value>,
) -> Result<reqwest::Response, MobileError> {
    // The path holds a prompt id, so no proxy may see it.
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(MobileError::internal)?;
    let origin = loopback_origin(port);
    let url = format!("{origin}/permission/{route}");
    let request = match answer {
        Some(answer) => client.post(url).json(&answer),
        None => client.get(url),
    };
    request
        .header(reqwest::header::ORIGIN, origin)
        .send()
        .await
        .map_err(disconnected)
}

/// The error's text without the URL, which can hold a prompt id.
fn disconnected(err: reqwest::Error) -> MobileError {
    MobileError::client(ClientErrorKind::Disconnected, err.without_url().to_string())
}

async fn pending(port: u16) -> Result<Vec<WirePrompt>, MobileError> {
    send(port, "pending", None)
        .await?
        .json()
        .await
        .map_err(disconnected)
}

pub(crate) async fn answer(port: u16, id: String, choice: u32) -> Result<(), MobileError> {
    // Ids are hex. Anything else is not a prompt and must not shape the URL.
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(MobileError::PromptClosed);
    }
    let answer = serde_json::json!({ "index": choice });
    let reply = send(port, &format!("{id}/respond"), Some(answer)).await?;
    match reply.status().as_u16() {
        200 => Ok(()),
        400 => Err(MobileError::InvalidPromptChoice),
        404 => Err(MobileError::PromptClosed),
        status => Err(MobileError::internal(format!(
            "the node refused the answer with status {status}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use futures::SinkExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    struct Recorder(mpsc::SyncSender<String>);

    impl PermissionPromptListener for Recorder {
        fn on_prompt(&self, prompt: PermissionPrompt) {
            self.0.send(format!("+{}", prompt.id)).ok();
        }
        fn on_prompt_closed(&self, id: String) {
            self.0.send(format!("-{id}")).ok();
        }
    }

    fn reported() -> (Reported, mpsc::Receiver<String>) {
        let (seen, events) = mpsc::sync_channel(1024);
        (Reported::new(Arc::new(Recorder(seen))), events)
    }

    fn seen(events: &mpsc::Receiver<String>) -> Vec<String> {
        events.try_iter().collect()
    }

    fn wire(id: &str) -> serde_json::Value {
        serde_json::json!({
            "nonce": id, "author": "delegate", "message": "?", "labels": ["Yes"],
            "delegate_key": "d", "caller": { "kind": "none", "hash": null },
            "remaining_secs": 60,
        })
    }

    fn prompt(id: &str) -> WirePrompt {
        serde_json::from_value(wire(id)).unwrap()
    }

    fn added(id: &str) -> String {
        serde_json::json!({ "event": "prompt_added", "data": wire(id) }).to_string()
    }

    fn removed(id: &str) -> String {
        serde_json::json!({ "event": "prompt_removed", "data": { "nonce": id } }).to_string()
    }

    #[test]
    fn a_closed_prompt_is_never_reported_again() {
        let (mut reported, events) = reported();
        // Core can announce a removal before the prompt it removes.
        reported.closed("early".into());
        reported.opened(prompt("early"));
        reported.opened(prompt("a"));
        reported.opened(prompt("a"));
        reported.closed("a".into());
        reported.closed("a".into());
        reported.opened(prompt("a"));
        reported.reconcile(vec![prompt("a")]);
        assert_eq!(seen(&events), ["+a", "-a"]);

        for id in 0..2 * CLOSED_IDS {
            reported.closed(id.to_string());
        }
        assert_eq!(reported.closed.len(), CLOSED_IDS);
    }

    #[test]
    fn prompts_still_open_at_the_end_are_closed() {
        let (mut reported, events) = reported();
        reported.opened(prompt("a"));
        drop(reported);
        assert_eq!(seen(&events), ["+a", "-a"]);
    }

    /// An exception in the app's listener arrives here as a panic. A second one
    /// while the first unwinds would abort the app.
    #[test]
    fn a_listener_that_throws_does_not_end_the_reports() {
        struct Throws;
        impl PermissionPromptListener for Throws {
            fn on_prompt(&self, _: PermissionPrompt) {
                panic!("the app threw");
            }
            fn on_prompt_closed(&self, _: String) {
                panic!("the app threw");
            }
        }
        let mut reported = Reported::new(Arc::new(Throws));
        reported.opened(prompt("a"));
        reported.opened(prompt("b"));
        reported.closed("a".into());
        assert_eq!(reported.open.len(), 1);
        drop(reported);
    }

    #[test]
    fn the_author_and_web_app_come_from_the_node() {
        let from = |author: &str, kind: &str| {
            let mut json = wire("a");
            json["author"] = author.into();
            json["caller"] = serde_json::json!({ "kind": kind, "hash": "h" });
            PermissionPrompt::from(serde_json::from_value::<WirePrompt>(json).unwrap())
        };
        assert!(from("node", "webapp").from_node);
        assert_eq!(from("node", "webapp").web_app.as_deref(), Some("h"));
        // Anything unknown counts as delegate-written, and as no web app.
        assert!(!from("someone", "webapp").from_node);
        assert_eq!(from("node", "someone").web_app, None);
    }

    /// Serve one connection of each kind: the prompt events, then the list for
    /// every time it is asked for.
    async fn session(server: &TcpListener, events: Vec<String>, lists: Vec<Vec<&str>>) {
        let (stream, _) = server.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        // All of it is waiting in the socket before the first list is read.
        for event in events {
            socket.send(Message::text(event)).await.unwrap();
        }
        for list in lists {
            let (mut stream, _) = server.accept().await.unwrap();
            let mut request = [0; 1024];
            let read = stream.read(&mut request).await.unwrap();
            assert!(request[..read].starts_with(b"GET /permission/pending "));
            let body = serde_json::Value::from_iter(list.into_iter().map(wire)).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        socket.close(None).await.unwrap();
    }

    /// Follow one stub session to its end. The limit turns a request the stub
    /// waits for in vain into a failure instead of a hang.
    async fn follow_session(
        reported: &mut Reported,
        server: &TcpListener,
        events: Vec<String>,
        lists: Vec<Vec<&str>>,
    ) {
        let port = server.local_addr().unwrap().port();
        let both = futures::future::join(session(server, events, lists), reported.follow(port));
        let (_, followed) = tokio::time::timeout(Duration::from_secs(10), both)
            .await
            .expect("the session did not end");
        followed.unwrap();
    }

    /// Against a stub, because a real node cannot be made to drop this socket
    /// or lag on demand.
    #[tokio::test]
    async fn a_reconnect_and_a_resync_reconcile_with_the_nodes_list() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut reported, events) = reported();

        // The replay repeats the list, and an unreadable event is skipped.
        let replay = vec![added("a"), "{}".into(), added("b")];
        follow_session(&mut reported, &server, replay, vec![vec!["a", "b"]]).await;
        assert_eq!(seen(&events), ["+a", "+b"]);

        // While the socket was down `a` closed and `c` opened. Then events
        // were lost: `b` closed and `d` opened, which only the list tells.
        let resync = r#"{"event":"resync","data":{}}"#.to_owned();
        let replay = vec![added("b"), added("c"), resync, removed("c"), added("c")];
        let lists = vec![vec!["b", "c"], vec!["c", "d"]];
        follow_session(&mut reported, &server, replay, lists).await;
        assert_eq!(seen(&events), ["-a", "+c", "-b", "+d", "-c"]);
    }
}
