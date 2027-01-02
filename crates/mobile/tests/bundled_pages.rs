//! Web pages from a bundle on the node's loopback API: the bundle server's
//! origin, and the permission prompts such a page's delegates raise.

use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use freenet_mobile::bundle::{WebBundle, write_bundle_manifest};
use freenet_mobile::bundle_server::BundleServer;
use freenet_mobile::prompts::{PermissionPrompt, PermissionPromptListener};
use freenet_mobile::{MobileError, MobileNode, NodeMode, NodeSettings};
use freenet_stdlib::client_api::{ClientRequest, DelegateRequest, HostResponse, WebApi};
use freenet_stdlib::prelude::{
    ApplicationMessage, ClientResponse, Delegate, DelegateCode, DelegateContainer, DelegateError,
    DelegateWasmAPIVersion, InboundDelegateMsg, NotificationMessage, OutboundDelegateMsg,
    Parameters, UserInputRequest,
};
use futures::executor::block_on;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{self, http};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const INDEX: &[u8] = b"<html>hi</html>";

fn local_node(root: &Path) -> Arc<MobileNode> {
    MobileNode::new(NodeSettings {
        data_dir: root.join("data").display().to_string(),
        config_dir: root.join("config").display().to_string(),
        log_dir: root.join("logs").display().to_string(),
        cache_dir: None,
        mode: NodeMode::Local,
        preferred_ws_port: None,
        network_port: None,
        gateways: vec![],
        wasm_backend: None,
        log_filter: None,
        module_cache_budget_bytes: None,
        max_hosting_storage_bytes: None,
        max_hosting_disk_bytes: None,
    })
    .unwrap()
}

fn bundle(root: &Path) -> Arc<WebBundle> {
    let dir = root.join("bundle");
    std::fs::create_dir_all(dir.join("js")).unwrap();
    std::fs::write(dir.join("index.html"), INDEX).unwrap();
    std::fs::write(dir.join("js/app.js"), b"console.log(1)").unwrap();
    write_bundle_manifest(dir.display().to_string(), "test".into()).unwrap();
    std::fs::write(dir.join("secret.txt"), b"not in the manifest").unwrap();
    WebBundle::open(dir.display().to_string()).unwrap()
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Open a WebSocket the way a page on `origin` does, or return the status the
/// node refused it with.
async fn connect_from(origin: &str, url: &str) -> Result<Socket, http::StatusCode> {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert(
        http::header::ORIGIN,
        http::HeaderValue::from_str(origin).unwrap(),
    );
    match connect_async(request).await {
        Ok((socket, _)) => Ok(socket),
        Err(tungstenite::Error::Http(reply)) => Err(reply.status()),
        Err(other) => panic!("{origin}: {other}"),
    }
}

struct HttpReply {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl HttpReply {
    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }
}

/// One raw HTTP/1.1 exchange, so that `Host` and the bytes on the wire are
/// exactly what the test says.
fn http(port: u16, method: &str, path: &str, host: &str) -> HttpReply {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).unwrap();
    let split = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(reply[..split].to_vec()).unwrap();
    HttpReply {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        head,
        body: reply[split + 4..].to_vec(),
    }
}

/// Send a GET that leaves the connection open, without reading the reply.
fn request(port: u16, path: &str) -> std::net::TcpStream {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n"
    )
    .unwrap();
    stream
}

fn port_of(origin: &str) -> u16 {
    origin
        .strip_prefix("http://127.0.0.1:")
        .unwrap()
        .parse()
        .unwrap()
}

/// Why the bundle server exists: Core refuses a WebSocket from the origins an
/// app's own URL scheme or intercepted host gives a page.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_bundle_server_origin_reaches_the_node() {
    let root = tempfile::tempdir().unwrap();
    let node = local_node(root.path());
    let info = node.clone().start().await.unwrap();
    let server = BundleServer::new(bundle(root.path()), None);
    let origin = server.clone().start().await.unwrap();

    connect_from(&origin, &info.ws_url).await.unwrap();
    for refused in ["freenet-bundle://x", "http://app.bundle"] {
        let reply = connect_from(refused, &info.ws_url).await;
        assert_eq!(reply.err(), Some(http::StatusCode::FORBIDDEN), "{refused}");
    }

    server.stop().await.unwrap();
    node.stop().await.unwrap();
}

#[test]
fn serves_listed_files_to_loopback_hosts_only() {
    let root = tempfile::tempdir().unwrap();
    let server = BundleServer::new(bundle(root.path()), None);
    assert_eq!(server.origin(), None);
    let origin = block_on(server.clone().start()).unwrap();
    assert_eq!(server.origin().as_ref(), Some(&origin));
    assert_eq!(server.index_url(), Some(format!("{origin}/index.html")));
    let port = port_of(&origin);
    let host = format!("127.0.0.1:{port}");

    let index = http(port, "GET", "/", &host);
    assert_eq!(index.status, 200);
    assert_eq!(index.body, INDEX);
    assert_eq!(
        index.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(index.header("content-length"), Some("15"));
    assert_eq!(index.header("cache-control"), Some("no-store"));
    assert_eq!(index.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(index.header("x-frame-options"), Some("DENY"));
    let script = http(port, "GET", "/js/app.js?v=2", &host);
    assert_eq!(script.status, 200);
    assert_eq!(script.body, b"console.log(1)");

    let head = http(port, "HEAD", "/", &host);
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), Some("15"));
    assert!(head.body.is_empty());

    for missing in ["/secret.txt", "/manifest.json", "/../bundle/secret.txt"] {
        assert_eq!(http(port, "GET", missing, &host).status, 404, "{missing}");
    }
    let post = http(port, "POST", "/", &host);
    assert_eq!(post.status, 405);
    assert_eq!(post.header("allow"), Some("GET, HEAD"));
    // A page that rebinds its own name to 127.0.0.1 still sends that name.
    for other in [
        "evil.example".to_owned(),
        format!("evil.example:{port}"),
        "127.0.0.1".to_owned(),
        // Another origin than the one `start` returned.
        format!("localhost:{port}"),
        format!("127.0.0.1:{}", port.wrapping_add(1)),
    ] {
        assert_eq!(http(port, "GET", "/", &other).status, 421, "{other}");
    }
    block_on(server.stop()).unwrap();
}

#[test]
fn a_restart_keeps_the_port_and_a_stop_releases_it() {
    let refused = |port| std::net::TcpStream::connect(("127.0.0.1", port)).is_err();
    let root = tempfile::tempdir().unwrap();
    let server = BundleServer::new(bundle(root.path()), None);
    let origin = block_on(server.clone().start()).unwrap();
    assert_eq!(block_on(server.clone().start()).unwrap(), origin);

    // An idle keep-alive connection, as a WebView holds, does not delay a stop.
    let port = port_of(&origin);
    let mut idle = request(port, "/");
    let mut reply = vec![0; 4096];
    assert!(idle.read(&mut reply).unwrap() > 0);
    let stopping = Instant::now();
    block_on(server.clone().stop()).unwrap();
    assert!(stopping.elapsed() < Duration::from_secs(1));
    assert!(refused(port));
    assert_eq!(server.origin(), None);
    assert_eq!(server.index_url(), None);
    // Stopping a stopped server does nothing.
    block_on(server.clone().stop()).unwrap();

    assert_eq!(block_on(server.clone().start()).unwrap(), origin);
    block_on(server.clone().stop()).unwrap();

    // Another app has the port now: the server moves, and says so.
    let _taken = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let moved = block_on(server.clone().start()).unwrap();
    assert_ne!(moved, origin);
    assert_eq!(server.origin(), Some(moved.clone()));

    drop(server);
    let moved = port_of(&moved);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !refused(moved) {
        assert!(Instant::now() < deadline, "a dropped server still listens");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_client_that_stops_reading_does_not_hold_up_a_stop() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("big");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("index.html"), INDEX).unwrap();
    // More than the socket buffers of both ends hold.
    std::fs::write(dir.join("big.bin"), vec![0; 32 << 20]).unwrap();
    write_bundle_manifest(dir.display().to_string(), "test".into()).unwrap();
    let bundle = WebBundle::open(dir.display().to_string()).unwrap();
    let server = BundleServer::new(bundle, None);
    let port = port_of(&block_on(server.clone().start()).unwrap());

    let mut stalled = request(port, "/big.bin");
    // The response has begun.
    assert_eq!(stalled.read(&mut [0; 1]).unwrap(), 1);
    let stopping = Instant::now();
    block_on(server.stop()).unwrap();
    let took = stopping.elapsed();
    assert!(took >= Duration::from_secs(1), "nothing was stalled");
    assert!(took < Duration::from_secs(5), "{took:?}");
    assert!(std::net::TcpStream::connect(("127.0.0.1", port)).is_err());
}

/// A delegate that answers any application message by asking the user `message`
/// with `labels`, and the user's answer with the first byte of the chosen
/// label. Hand-written Wasm, because no test delegate raises a prompt and
/// this needs no Wasm toolchain.
fn prompting_delegate(message: &str, labels: &[&str]) -> DelegateContainer {
    const ASK: usize = 1024;
    const REPLY: usize = 4096;
    let ok = |msg| bincode::serialize(&Ok::<_, DelegateError>(vec![msg])).unwrap();
    let ask = ok(OutboundDelegateMsg::RequestUserInput(UserInputRequest {
        request_id: 7,
        message: NotificationMessage::try_from(&serde_json::json!(message)).unwrap(),
        responses: labels
            .iter()
            .map(|label| ClientResponse::new(label.as_bytes().to_vec()))
            .collect(),
    }));
    let reply = ok(OutboundDelegateMsg::ApplicationMessage(
        ApplicationMessage::new(vec![0]).processed(true),
    ));
    let escape = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("\\{b:02x}")).collect() };
    // What `process` returns: `{ ptr: i64, size: u32 }`, padded to 16 bytes.
    let descriptor = |at: usize, len: usize| {
        escape(&[(at as u64).to_le_bytes(), (len as u64).to_le_bytes()].concat())
    };
    let wat = format!(
        r#"(module
  (memory (export "memory") 8)
  (global $next (mut i32) (i32.const 65536))
  ;; A stdlib `BufferBuilder` at $b, its positions at +32 and +40, data at +48.
  (func (export "__frnt__initiate_buffer") (param $cap i32) (result i64) (local $b i32)
    (local.set $b (global.get $next))
    (i64.store (local.get $b) (i64.extend_i32_u (i32.add (local.get $b) (i32.const 48))))
    (i32.store offset=8 (local.get $b) (local.get $cap))
    (i64.store offset=16 (local.get $b) (i64.extend_i32_u (i32.add (local.get $b) (i32.const 32))))
    (i64.store offset=24 (local.get $b) (i64.extend_i32_u (i32.add (local.get $b) (i32.const 40))))
    (global.set $next
      (i32.and (i32.add (i32.add (local.get $b) (i32.const 55)) (local.get $cap)) (i32.const -8)))
    (i64.extend_i32_u (local.get $b)))
  (func (export "process") (param i64 i64 i64) (result i64) (local $msg i32)
    (local.set $msg (i32.wrap_i64 (i64.load (i32.wrap_i64 (local.get 2)))))
    ;; Bincode: variant 1 is `UserResponse`, whose answer starts at byte 16.
    (if (result i64) (i32.eq (i32.load (local.get $msg)) (i32.const 1))
      (then
        (i32.store8 (i32.const {payload}) (i32.load8_u offset=16 (local.get $msg)))
        (i64.const 32))
      (else (i64.const 16))))
  (data (i32.const 16) "{ask_descriptor}")
  (data (i32.const 32) "{reply_descriptor}")
  (data (i32.const {ASK}) "{ask}")
  (data (i32.const {REPLY}) "{reply}"))"#,
        // Result tag, message count, variant tag, payload length.
        payload = REPLY + 4 + 8 + 4 + 8,
        ask_descriptor = descriptor(ASK, ask.len()),
        reply_descriptor = descriptor(REPLY, reply.len()),
        ask = escape(&ask),
        reply = escape(&reply),
    );
    DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
        &DelegateCode::from(wat::parse_str(wat).unwrap()),
        &Parameters::from(vec![]),
    ))))
}

enum Seen {
    Prompt(PermissionPrompt),
    Closed(String),
}

struct Recorder(mpsc::SyncSender<Seen>);

impl PermissionPromptListener for Recorder {
    fn on_prompt(&self, prompt: PermissionPrompt) {
        self.0.send(Seen::Prompt(prompt)).ok();
    }
    fn on_prompt_closed(&self, id: String) {
        self.0.send(Seen::Closed(id)).ok();
    }
}

fn recorder() -> (Arc<Recorder>, mpsc::Receiver<Seen>) {
    let (seen, events) = mpsc::sync_channel(64);
    (Arc::new(Recorder(seen)), events)
}

fn next_prompt(events: &mpsc::Receiver<Seen>) -> PermissionPrompt {
    match events.recv_timeout(Duration::from_secs(20)).unwrap() {
        Seen::Prompt(prompt) => prompt,
        Seen::Closed(_) => panic!("a prompt closed when one should have opened"),
    }
}

fn next_closed(events: &mpsc::Receiver<Seen>) -> String {
    match events.recv_timeout(Duration::from_secs(20)).unwrap() {
        Seen::Closed(id) => id,
        Seen::Prompt(_) => panic!("a prompt opened when one should have closed"),
    }
}

/// One test for the whole flow, because every node in a process shares Core's
/// prompts: a second test would see this one's.
#[tokio::test(flavor = "multi_thread")]
async fn a_native_prompt_answers_a_bundled_pages_delegate() {
    let root = tempfile::tempdir().unwrap();
    let node = local_node(root.path());
    let (first, first_events) = recorder();
    node.set_prompt_listener(Some(first));
    let info = node.clone().start().await.unwrap();
    let server = BundleServer::new(bundle(root.path()), None);
    let origin = server.clone().start().await.unwrap();
    // Core opens a browser for a prompt nobody is subscribed to. This socket
    // makes sure of a subscriber before the listener's own one connects.
    let _subscriber = connect_from(
        &info.http_base,
        &format!("ws://127.0.0.1:{}/permission/events/ws", info.ws_port),
    )
    .await
    .unwrap();

    let mut page = WebApi::start(connect_from(&origin, &info.ws_url).await.unwrap());
    let delegate = prompting_delegate("May I?", &["No", "Yes", "Always"]);
    let key = delegate.key().clone();
    page.send(ClientRequest::DelegateOp(
        DelegateRequest::RegisterDelegate {
            delegate,
            cipher: [0; 32],
            nonce: [0; 24],
        },
    ))
    .await
    .unwrap();
    page.recv().await.unwrap();
    let ask = || {
        ClientRequest::DelegateOp(DelegateRequest::ApplicationMessages {
            key: key.clone(),
            params: Parameters::from(vec![]),
            inbound: vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(vec![]),
            )],
        })
    };
    page.send(ask()).await.unwrap();

    let prompt = next_prompt(&first_events);
    assert_eq!(prompt.message, "May I?");
    assert_eq!(prompt.labels, ["No", "Yes", "Always"]);
    assert_eq!(prompt.delegate_key, key.to_string());
    assert_eq!(prompt.web_app, None);
    assert!(!prompt.from_node);
    assert!((1..=60).contains(&prompt.remaining_secs));

    // A listener set while a prompt is open is told about it, once: the node
    // both lists it and replays it.
    let (second, events) = recorder();
    node.set_prompt_listener(Some(second));
    assert!(next_prompt(&events).id == prompt.id);
    assert!(next_closed(&first_events) == prompt.id);

    let out_of_range = node.clone().answer_prompt(prompt.id.clone(), 3).await;
    assert!(matches!(
        out_of_range,
        Err(MobileError::InvalidPromptChoice)
    ));
    for unknown in ["0123456789abcdef", "", "../grants"] {
        let reply = node.clone().answer_prompt(unknown.into(), 0).await;
        assert!(matches!(reply, Err(MobileError::PromptClosed)));
    }

    // The refused answers left the prompt open.
    node.clone()
        .answer_prompt(prompt.id.clone(), 1)
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(20), page.recv())
        .await
        .unwrap()
        .unwrap();
    let HostResponse::DelegateResponse { values, .. } = reply else {
        panic!("unexpected reply: {reply}");
    };
    let [OutboundDelegateMsg::ApplicationMessage(answer)] = values.as_slice() else {
        panic!("unexpected messages: {values:?}");
    };
    assert_eq!(answer.payload, b"Y");
    assert!(next_closed(&events) == prompt.id);
    let again = node.clone().answer_prompt(prompt.id, 1).await;
    assert!(matches!(again, Err(MobileError::PromptClosed)));

    // Without a listener the prompt is off the host's screen but still open.
    page.send(ask()).await.unwrap();
    let open = next_prompt(&events);
    node.set_prompt_listener(None);
    assert!(next_closed(&events) == open.id);
    let (third, events) = recorder();
    node.set_prompt_listener(Some(third));
    assert!(next_prompt(&events).id == open.id);

    // A prompt still open when the node stops is closed.
    node.clone().stop().await.unwrap();
    assert!(next_closed(&events) == open.id);
    let stopped = node.clone().answer_prompt(open.id, 0).await;
    assert!(matches!(stopped, Err(MobileError::NotRunning)));
    server.stop().await.unwrap();
}
