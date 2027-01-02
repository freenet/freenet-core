//! The embedded node and its lifecycle.
//!
//! One coordinator runs every start and stop, so two never overlap. Start
//! binds a loopback port for the client API (the preferred port when it is
//! free), builds the node inside the process runtime and reports the resolved
//! port. Stop is explicit: it drains in-flight requests, shuts the node down
//! and waits for its tasks to release the port and store locks.

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use freenet::ShutdownHandle;
use freenet::local_node::NodeConfig;
use freenet_stdlib::client_api::{ClientRequest, HostResponse, NodeQuery, QueryResponse, WebApi};
use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::error::{ClientErrorKind, MobileError};
use crate::key_store::{self, SecretKeyStore};
use crate::prompts::{self, PermissionPromptListener};
use crate::runtime::{self, notify};
use crate::settings::{
    Layout, NodeMode, NodeSettings, WasmBackendChoice, bind_loopback, config_args, loopback_origin,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, uniffi::Enum)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Stopped,
    Starting,
    Running,
    Stopping,
    /// The last start failed, or the node exited without a stop call.
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, uniffi::Record)]
pub struct NodeStatus {
    pub state: NodeState,
    pub ws_port: Option<u16>,
    pub connected_peers: u32,
    /// Increases on every successful start. Callbacks from an older session
    /// belong to a node that has since stopped.
    pub session: u64,
    pub last_error: Option<String>,
}

/// Milliseconds spent in each start phase.
#[derive(Debug, Clone, PartialEq, Serialize, uniffi::Record)]
pub struct StartTimings {
    pub layout_ms: f64,
    pub config_ms: f64,
    pub client_api_ms: f64,
    pub node_build_ms: f64,
    pub api_ready_ms: f64,
    pub total_ms: f64,
    /// Start attempts, above 1 when a just-stopped node still held its store.
    pub attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, uniffi::Record)]
pub struct NodeInfo {
    pub ws_port: u16,
    /// `http://127.0.0.1:<port>`: web apps load from here.
    pub http_base: String,
    /// The client API WebSocket URL, with the native encoding selected.
    pub ws_url: String,
    pub mode: NodeMode,
    pub wasm_backend: WasmBackendChoice,
    pub session: u64,
    pub data_dir: String,
    /// A stale persisted config was removed before this start.
    pub discarded_config: bool,
    pub timings: StartTimings,
}

#[derive(Debug, Clone, PartialEq, uniffi::Enum)]
pub enum NodeEvent {
    StateChanged {
        status: NodeStatus,
    },
    PeersChanged {
        count: u32,
    },
    /// The node stopped without a stop call.
    Exited {
        reason: String,
    },
}

/// Receives node events on a runtime thread. Implementations hand them to the
/// platform's own executor.
#[uniffi::export(with_foreign)]
pub trait NodeEventListener: Send + Sync {
    fn on_event(&self, event: NodeEvent);
}

struct Running {
    info: NodeInfo,
    shutdown: ShutdownHandle,
    run_task: JoinHandle<()>,
    /// The peer monitor and the prompt watcher, which end with the session.
    watchers: Vec<JoinHandle<()>>,
}

#[derive(uniffi::Object)]
pub struct MobileNode {
    settings: NodeSettings,
    key_store: Option<Arc<dyn SecretKeyStore>>,
    coordinator: tokio::sync::Mutex<Option<Running>>,
    status: Mutex<NodeStatus>,
    info: Mutex<Option<NodeInfo>>,
    listener: Mutex<Option<Arc<dyn NodeEventListener>>>,
    prompt_listener: watch::Sender<Option<Arc<dyn PermissionPromptListener>>>,
    sessions: AtomicU64,
    /// A node that ended before its start was published, and why. Written and
    /// read around `status`, whose lock decides which of the two came first.
    early_exit: Mutex<Option<(u64, String)>>,
}

pub(crate) fn ws_url(port: u16) -> String {
    format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native")
}

fn elapsed_ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

/// Open a client API connection with the native (bincode) encoding.
pub(crate) async fn connect_native(port: u16) -> Result<WebApi, MobileError> {
    let (stream, _) = tokio_tungstenite::connect_async(ws_url(port))
        .await
        .map_err(|e| MobileError::client(ClientErrorKind::Disconnected, e.to_string()))?;
    Ok(WebApi::start(stream))
}

/// Ask the node how many peers it has open connections to.
pub(crate) async fn query_connected_peers(api: &mut WebApi) -> Result<u32, MobileError> {
    api.send(ClientRequest::NodeQueries(NodeQuery::ConnectedPeers))
        .await
        .map_err(|e| MobileError::client(ClientErrorKind::Disconnected, e.to_string()))?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, api.recv()).await {
            Ok(Ok(HostResponse::QueryResponse(QueryResponse::ConnectedPeers { peers }))) => {
                return Ok(peers.len() as u32);
            }
            Ok(Ok(_other)) => continue,
            Ok(Err(e)) => {
                let kind = crate::error::classify_client_error(&e);
                return Err(MobileError::client(kind, e.to_string()));
            }
            Err(_) => {
                return Err(MobileError::Timeout {
                    what: "the connected-peers query".into(),
                });
            }
        }
    }
}

/// Core returns an `anyhow` chain; a store still locked by a node that stopped
/// a moment ago shows up as redb's "already open" error.
fn is_store_locked(err: &anyhow::Error) -> bool {
    let text = format!("{err:#}").to_ascii_lowercase();
    text.contains("already open") || text.contains("databasealreadyopen")
}

enum LaunchError {
    StoreLocked(String),
    Fatal(MobileError),
}

impl From<MobileError> for LaunchError {
    fn from(err: MobileError) -> Self {
        Self::Fatal(err)
    }
}

fn start_failure(stage: &str, err: anyhow::Error) -> LaunchError {
    if is_store_locked(&err) {
        return LaunchError::StoreLocked(format!("{stage}: {err:#}"));
    }
    let text = format!("{err:#}");
    if text.contains("without gateways") {
        return LaunchError::Fatal(MobileError::NoGateways { reason: text });
    }
    if text.contains("KEK load failed") {
        return LaunchError::Fatal(MobileError::SecretsKey { reason: text });
    }
    LaunchError::Fatal(MobileError::StartFailed {
        reason: format!("{stage}: {text}"),
    })
}

impl MobileNode {
    fn create(
        settings: NodeSettings,
        key_store: Option<Arc<dyn SecretKeyStore>>,
    ) -> Result<Arc<Self>, MobileError> {
        settings.validate()?;
        crate::logging::install(
            std::path::Path::new(&settings.log_dir),
            settings.log_filter.as_deref(),
        );
        Ok(Arc::new(Self {
            settings,
            key_store,
            coordinator: tokio::sync::Mutex::new(None),
            status: Mutex::new(NodeStatus {
                state: NodeState::Stopped,
                ws_port: None,
                connected_peers: 0,
                session: 0,
                last_error: None,
            }),
            info: Mutex::new(None),
            listener: Mutex::new(None),
            prompt_listener: watch::Sender::new(None),
            sessions: AtomicU64::new(0),
            early_exit: Mutex::new(None),
        }))
    }

    fn emit(&self, event: NodeEvent) {
        let listener = self.listener.lock().clone();
        if let Some(listener) = listener {
            notify(|| listener.on_event(event));
        }
    }

    fn update_status(&self, change: impl FnOnce(&mut NodeStatus)) {
        let status = {
            let mut status = self.status.lock();
            change(&mut status);
            status.clone()
        };
        self.emit(NodeEvent::StateChanged { status });
    }

    async fn start_on_runtime(self: Arc<Self>) -> Result<NodeInfo, MobileError> {
        let mut slot = self.coordinator.lock().await;
        if let Some(running) = slot.as_ref()
            && !running.run_task.is_finished()
        {
            return Ok(running.info.clone());
        }
        for watcher in slot.take().into_iter().flat_map(|exited| exited.watchers) {
            watcher.abort();
        }
        self.update_status(|s| {
            s.state = NodeState::Starting;
            s.last_error = None;
        });
        match self.clone().launch().await {
            Ok(mut running) => {
                let info = running.info.clone();
                self.publish_running(&info);
                // After the status carries the new session, which the watchers
                // check to know they are still current.
                let (node, port) = (Arc::downgrade(&self), info.ws_port);
                running.watchers = vec![
                    tokio::spawn(monitor_peers(node.clone(), port, info.session)),
                    tokio::spawn(prompts::watch_prompts(node, port, info.session)),
                ];
                *slot = Some(running);
                tracing::info!(
                    port = info.ws_port,
                    session = info.session,
                    "freenet-mobile node running"
                );
                Ok(info)
            }
            Err(err) => {
                self.update_status(|s| {
                    s.state = NodeState::Failed;
                    s.ws_port = None;
                    s.last_error = Some(err.to_string());
                });
                Err(err)
            }
        }
    }

    /// Report the node as running. It can have ended since its client API
    /// answered, and then this reports the exit too.
    fn publish_running(&self, info: &NodeInfo) {
        *self.info.lock() = Some(info.clone());
        self.update_status(|s| {
            s.state = NodeState::Running;
            s.ws_port = Some(info.ws_port);
            s.session = info.session;
            s.connected_peers = 0;
        });
        let early_exit = self.early_exit.lock().take();
        if let Some((session, reason)) = early_exit
            && session == info.session
        {
            self.report_exit(reason);
        }
    }

    async fn launch(self: Arc<Self>) -> Result<Running, MobileError> {
        let started = Instant::now();
        let layout = Layout::prepare(&self.settings)?;
        let layout_ms = elapsed_ms(started);
        let mut attempts = 0;
        let mut backoff = Duration::from_millis(25);
        loop {
            attempts += 1;
            match self
                .clone()
                .try_launch(&layout, started, layout_ms, attempts)
                .await
            {
                Ok(running) => return Ok(running),
                // Core releases the store within seconds of a stop (#4401):
                // retry quickly at first, then every half second, for about
                // ten seconds in all.
                Err(LaunchError::StoreLocked(reason)) if attempts < 28 => {
                    tracing::info!(
                        attempts,
                        "store still locked by the previous node: {reason}"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                }
                Err(LaunchError::StoreLocked(reason)) => {
                    return Err(MobileError::StartFailed { reason });
                }
                Err(LaunchError::Fatal(err)) => return Err(err),
            }
        }
    }

    async fn try_launch(
        self: Arc<Self>,
        layout: &Layout,
        started: Instant,
        layout_ms: f64,
        attempts: u32,
    ) -> Result<Running, LaunchError> {
        let (listener, port) = bind_loopback(self.settings.preferred_ws_port).map_err(|e| {
            MobileError::StartFailed {
                reason: format!("cannot bind a loopback port for the client API: {e}"),
            }
        })?;

        let phase = Instant::now();
        let args = config_args(&self.settings, layout, port)?;
        let mut config = args
            .build()
            .await
            .map_err(|e| start_failure("configuration", e))?;
        // The resolved port, never a persisted one.
        config.ws_api.address = Ipv4Addr::LOCALHOST.into();
        config.ws_api.port = port;
        config.ws_api.webapp_cache_dir = layout.webapp_cache.clone();
        config.secrets.host_key_store = self
            .key_store
            .clone()
            .map(|store| key_store::handle(store, self.settings.mode));
        let config_ms = elapsed_ms(phase);

        let phase = Instant::now();
        let clients =
            freenet::server::serve_client_api_with_listener(config.ws_api.clone(), listener)
                .await
                .map_err(|e| MobileError::StartFailed {
                    reason: format!("client API: {e}"),
                })?;
        let client_api_ms = elapsed_ms(phase);

        let phase = Instant::now();
        let node = NodeConfig::new(config)
            .await
            .map_err(|e| start_failure("node configuration", e))?
            .build(clients)
            .await
            .map_err(|e| start_failure("node build", e))?;
        let node_build_ms = elapsed_ms(phase);

        let session = self.sessions.fetch_add(1, Ordering::SeqCst) + 1;
        let shutdown = node.shutdown_handle();
        let weak = Arc::downgrade(&self);
        let run_task = tokio::spawn(async move {
            let result = node.run().await;
            if let Some(this) = weak.upgrade() {
                this.on_node_exit(session, result.err());
            }
        });

        let phase = Instant::now();
        if let Err(err) = wait_for_client_api(port, &run_task).await {
            shutdown.shutdown().await;
            run_task.abort();
            return Err(LaunchError::Fatal(err));
        }
        let api_ready_ms = elapsed_ms(phase);

        let info = NodeInfo {
            ws_port: port,
            http_base: loopback_origin(port),
            ws_url: ws_url(port),
            mode: self.settings.mode,
            wasm_backend: self.settings.wasm_backend().into(),
            session,
            data_dir: layout.data.display().to_string(),
            discarded_config: layout.discarded_config,
            timings: StartTimings {
                layout_ms,
                config_ms,
                client_api_ms,
                node_build_ms,
                api_ready_ms,
                total_ms: elapsed_ms(started),
                attempts,
            },
        };
        Ok(Running {
            info,
            shutdown,
            run_task,
            watchers: Vec::new(),
        })
    }

    fn on_node_exit(&self, session: u64, error: Option<anyhow::Error>) {
        let graceful = error
            .as_ref()
            .is_some_and(freenet::listener_exit_is_graceful);
        let reason = error
            .map(|e| format!("{e:#}"))
            .unwrap_or_else(|| "the node exited".into());
        {
            let status = self.status.lock();
            if session > status.session {
                *self.early_exit.lock() = Some((session, reason));
                return;
            }
            if session < status.session || status.state == NodeState::Stopping {
                return;
            }
        }
        tracing::warn!(
            graceful,
            "freenet-mobile node exited without a stop call: {reason}"
        );
        self.report_exit(reason);
    }

    fn report_exit(&self, reason: String) {
        *self.info.lock() = None;
        self.update_status(|s| {
            s.state = NodeState::Failed;
            s.ws_port = None;
            s.connected_peers = 0;
            s.last_error = Some(reason.clone());
        });
        self.emit(NodeEvent::Exited { reason });
    }

    async fn stop_on_runtime(self: Arc<Self>) -> Result<(), MobileError> {
        let mut slot = self.coordinator.lock().await;
        let Some(running) = slot.take() else {
            self.update_status(|s| {
                if s.state != NodeState::Failed {
                    s.state = NodeState::Stopped;
                }
                s.ws_port = None;
            });
            return Ok(());
        };
        self.update_status(|s| s.state = NodeState::Stopping);
        shut_down(running).await;
        *self.info.lock() = None;
        self.update_status(|s| {
            s.state = NodeState::Stopped;
            s.ws_port = None;
            s.connected_peers = 0;
        });
        tracing::info!("freenet-mobile node stopped");
        Ok(())
    }

    fn running_port(&self) -> Result<u16, MobileError> {
        let status = self.status.lock();
        match (status.state, status.ws_port) {
            (NodeState::Running, Some(port)) => Ok(port),
            _ => Err(MobileError::NotRunning),
        }
    }

    pub(crate) fn is_running_session(&self, session: u64) -> bool {
        let status = self.status.lock();
        status.state == NodeState::Running && status.session == session
    }

    pub(crate) fn prompt_listeners(
        &self,
    ) -> watch::Receiver<Option<Arc<dyn PermissionPromptListener>>> {
        self.prompt_listener.subscribe()
    }

    pub(crate) fn current_info(&self) -> Option<NodeInfo> {
        self.info.lock().clone()
    }
}

#[uniffi::export]
impl MobileNode {
    /// A node that keeps the key to its secrets in a file in `data_dir`.
    #[uniffi::constructor]
    pub fn new(settings: NodeSettings) -> Result<Arc<Self>, MobileError> {
        Self::create(settings, None)
    }

    /// A node whose secrets key the app holds. An existing key file moves to
    /// `key_store` on the first start, and from then on the node only starts
    /// with it.
    #[uniffi::constructor]
    pub fn with_key_store(
        settings: NodeSettings,
        key_store: Arc<dyn SecretKeyStore>,
    ) -> Result<Arc<Self>, MobileError> {
        Self::create(settings, Some(key_store))
    }

    pub fn set_listener(&self, listener: Option<Arc<dyn NodeEventListener>>) {
        *self.listener.lock() = listener;
    }

    /// Receive permission prompts while the node runs, starting with those
    /// already open. Without a listener only the node's own pages show them.
    pub fn set_prompt_listener(&self, listener: Option<Arc<dyn PermissionPromptListener>>) {
        self.prompt_listener.send_replace(listener);
    }

    /// Answer a permission prompt with the index of one of its labels.
    pub async fn answer_prompt(
        self: Arc<Self>,
        id: String,
        choice: u32,
    ) -> Result<(), MobileError> {
        let port = self.running_port()?;
        runtime::run(prompts::answer(port, id, choice)).await
    }

    pub fn settings(&self) -> NodeSettings {
        self.settings.clone()
    }

    pub fn status(&self) -> NodeStatus {
        self.status.lock().clone()
    }

    /// The running node's details, or `None` when it is not running.
    pub fn info(&self) -> Option<NodeInfo> {
        self.current_info()
    }

    /// Start the node, or return the running node's details. Repeated calls
    /// while it runs return the same session.
    pub async fn start(self: Arc<Self>) -> Result<NodeInfo, MobileError> {
        runtime::run(self.start_on_runtime()).await
    }

    /// Stop the node. Stopping a stopped node does nothing.
    pub async fn stop(self: Arc<Self>) -> Result<(), MobileError> {
        runtime::run(self.stop_on_runtime()).await
    }

    /// The node's open peer connections, asked of the node now.
    pub async fn connected_peers(self: Arc<Self>) -> Result<u32, MobileError> {
        let port = self.running_port()?;
        runtime::run(async move {
            let mut api = connect_native(port).await?;
            query_connected_peers(&mut api).await
        })
        .await
    }

    /// Wait until the node has at least `min_peers` open peer connections.
    /// Network requests sent before the first connection fail with no peers.
    pub async fn wait_for_peers(
        self: Arc<Self>,
        min_peers: u32,
        timeout_ms: u64,
    ) -> Result<u32, MobileError> {
        let port = self.running_port()?;
        runtime::run(async move {
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            let mut api = connect_native(port).await?;
            loop {
                let peers = query_connected_peers(&mut api).await?;
                if peers >= min_peers {
                    return Ok(peers);
                }
                if Instant::now() >= deadline {
                    return Err(MobileError::Timeout {
                        what: format!("{min_peers} connected peer(s), have {peers}"),
                    });
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
    }

    /// Where the node serves the web app in website container `contract_id`.
    pub fn web_url(&self, contract_id: String) -> Result<String, MobileError> {
        let port = self.running_port()?;
        let origin = loopback_origin(port);
        Ok(format!("{origin}/v1/contract/web/{contract_id}/"))
    }
}

/// An app that drops a running node can no longer stop it, and the node would
/// keep its port and its store until the app ends.
impl Drop for MobileNode {
    fn drop(&mut self) {
        if let Some(running) = self.coordinator.get_mut().take() {
            tracing::warn!("a running node was dropped; stopping it");
            runtime::runtime().spawn(shut_down(running));
        }
    }
}

/// Stop a node and wait until its port and its store are free.
async fn shut_down(running: Running) {
    for watcher in running.watchers {
        watcher.abort();
    }
    running.shutdown.shutdown().await;
    let mut run_task = running.run_task;
    if tokio::time::timeout(Duration::from_secs(10), &mut run_task)
        .await
        .is_err()
    {
        tracing::warn!("the node did not exit within 10 s of shutdown; aborting it");
        run_task.abort();
        let _ = run_task.await;
    }
    // The client API's listener closes a moment after the node's tasks end.
    // Wait for the port, so the next start gets it back and web apps keep the
    // same origin.
    wait_for_port_release(running.info.ws_port).await;
}

/// Wait up to 3 s until `port` can be bound again.
async fn wait_for_port_release(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tracing::warn!(port, "the client API port was still in use 3 s after stop");
}

/// Wait until the client API accepts a WebSocket connection.
async fn wait_for_client_api(port: u16, run_task: &JoinHandle<()>) -> Result<(), MobileError> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if run_task.is_finished() {
            return Err(MobileError::StartFailed {
                reason: "the node exited while starting".into(),
            });
        }
        match connect_native(port).await {
            Ok(api) => {
                drop(api);
                return Ok(());
            }
            Err(err) if Instant::now() >= deadline => {
                return Err(MobileError::StartFailed {
                    reason: format!("the client API did not accept connections: {err}"),
                });
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

/// Track the peer count and report changes, until the node stops.
async fn monitor_peers(node: Weak<MobileNode>, port: u16, session: u64) {
    let mut api: Option<WebApi> = None;
    let mut last = None;
    loop {
        let interval = match node.upgrade() {
            None => return,
            Some(node) if !node.is_running_session(session) => return,
            Some(node) if node.settings.mode == NodeMode::Local => Duration::from_secs(5),
            Some(_) => Duration::from_secs(1),
        };
        if api.is_none() {
            api = connect_native(port).await.ok();
        }
        let count = match api.as_mut() {
            Some(conn) => match query_connected_peers(conn).await {
                Ok(count) => Some(count),
                Err(_) => {
                    api = None;
                    None
                }
            },
            None => None,
        };
        if let (Some(count), Some(node)) = (count, node.upgrade())
            && last != Some(count)
        {
            last = Some(count);
            node.update_status(|s| s.connected_peers = count);
            node.emit(NodeEvent::PeersChanged { count });
        }
        tokio::time::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::tests::settings;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    impl NodeEventListener for Recorder {
        fn on_event(&self, event: NodeEvent) {
            self.0.lock().push(match event {
                NodeEvent::StateChanged { status } => format!("{:?}", status.state),
                NodeEvent::PeersChanged { count } => format!("{count} peers"),
                NodeEvent::Exited { .. } => "Exited".into(),
            });
            // An app that throws on every event must not disturb the node.
            panic!("the app threw");
        }
    }

    fn info(session: u64) -> NodeInfo {
        NodeInfo {
            ws_port: 1,
            http_base: loopback_origin(1),
            ws_url: ws_url(1),
            mode: NodeMode::Local,
            wasm_backend: WasmBackendChoice::Pulley,
            session,
            data_dir: String::new(),
            discarded_config: false,
            timings: StartTimings {
                layout_ms: 0.0,
                config_ms: 0.0,
                client_api_ms: 0.0,
                node_build_ms: 0.0,
                api_ready_ms: 0.0,
                total_ms: 0.0,
                attempts: 1,
            },
        }
    }

    /// A node can end on its own just before or just after its start is
    /// published. Either way the app hears of it, once.
    #[test]
    fn an_exit_around_the_end_of_a_start_is_reported() {
        let root = tempfile::tempdir().unwrap();
        for exits_first in [true, false] {
            let settings = settings(root.path(), NodeMode::Local);
            let node = MobileNode::new(settings).unwrap();
            let events = Arc::new(Recorder::default());
            node.set_listener(Some(events.clone()));
            // One that belongs to an attempt that never became a session.
            node.on_node_exit(1, None);
            if exits_first {
                node.on_node_exit(2, None);
                assert_eq!(node.status().state, NodeState::Stopped);
                node.publish_running(&info(2));
            } else {
                node.publish_running(&info(2));
                assert!(node.info().is_some());
                node.on_node_exit(2, None);
            }
            assert_eq!(node.status().state, NodeState::Failed);
            assert_eq!(node.status().ws_port, None);
            assert_eq!(node.info(), None);
            assert_eq!(*events.0.lock(), ["Running", "Failed", "Exited"]);
        }
    }
}
