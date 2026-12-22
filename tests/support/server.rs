//! An in-process gateway server for repository tests.
//!
//! The server owns its [`TempDir`] for as long as it lives, so the data folder is never deleted
//! under a running server (and a stray `work/` folder is never re-created after the test).

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::guard::ServerGuard;
use async_trait::async_trait;
use gateway::adapters::fake::FakeAdapter;
use gateway::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use gateway::config::{Config, ConversationKeyMode, DefaultWorkspace, ProfileConfig, ServerConfig};
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

pub const TOKEN: &str = "test-token-0123456789abcdef0123456789";
pub const CONV_HEADER: &str = "x-conversation-id";

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A running server. Dropping it shuts the server down, then deletes the data folder.
pub struct TestServer {
    pub base_url: String,
    pub port: u16,
    pub fake: FakeAdapter,
    pub data_dir: PathBuf,
    _guard: ServerGuard,
}

impl TestServer {
    pub fn url(&self) -> String {
        format!("{}/v1/chat/completions", self.base_url)
    }

    /// POST a chat request for conversation `conv` (the `x-conversation-id` header).
    pub async fn post(&self, conv: &str, body: Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(self.url())
            .bearer_auth(TOKEN)
            .header(CONV_HEADER, conv)
            .json(&body)
            .send()
            .await
            .expect("request sent")
    }

    /// POST a request without a conversation header (for `conversation_key = "hash"` profiles).
    pub async fn post_plain(&self, body: Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(self.url())
            .bearer_auth(TOKEN)
            .json(&body)
            .send()
            .await
            .expect("request sent")
    }

    /// The content of a non-streaming response, or a description of what came back instead.
    pub async fn content_of(res: reqwest::Response) -> String {
        let status = res.status();
        let body: Value = res.json().await.unwrap_or(Value::Null);
        match body["choices"][0]["message"]["content"].as_str() {
            Some(s) if status.as_u16() == 200 => s.to_string(),
            _ => format!("<HTTP {} {}>", status.as_u16(), body),
        }
    }
}

pub fn profile() -> ProfileConfig {
    let mut aliases = BTreeMap::new();
    aliases.insert("claude-code-bridge".to_string(), "orion".to_string());
    ProfileConfig {
        token: Secret::new(TOKEN),
        allowed_agents: vec!["fake".to_string(), "claude".to_string()],
        default_agent: Some("fake".to_string()),
        aliases,
        keepalive_seconds: 20,
        keepalive_ms: None,
        stream_default: true,
        default_workspace: DefaultWorkspace::Empty,
        tool_policy: PolicyLevel::All,
        conversation_key: ConversationKeyMode::Header(CONV_HEADER.to_string()),
        ..ProfileConfig::default()
    }
}

/// Start a server over a [`FakeAdapter`]. `modify` edits the config before it is validated.
pub async fn start(modify: impl FnOnce(&mut Config)) -> TestServer {
    let fake = FakeAdapter::default();
    start_with(modify, Arc::new(fake.clone()), fake).await
}

/// Start a server over a custom adapter.
pub async fn start_with_adapter(modify: impl FnOnce(&mut Config), adapter: Arc<dyn Adapter>) -> TestServer {
    start_with(modify, adapter, FakeAdapter::default()).await
}

async fn start_with(
    modify: impl FnOnce(&mut Config),
    adapter: Arc<dyn Adapter>,
    fake: FakeAdapter,
) -> TestServer {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("local addr").port();

    let mut profiles = BTreeMap::new();
    profiles.insert("test".to_string(), profile());
    let mut agents = BTreeMap::new();
    agents.insert(
        "claude".to_string(),
        gateway::config::AgentConfig {
            command: "claude".to_string(),
            transport: "claude-stream-json".to_string(),
            ..gateway::config::AgentConfig::default()
        },
    );
    let mut config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            body_limit_mb: 32,
            ..ServerConfig::default()
        },
        agents,
        profiles,
        ..Config::default()
    };
    modify(&mut config);
    config.validate().expect("valid test config");

    let app = gateway::api::router_with_adapter_and_data_dir(config, adapter, data_dir.clone());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    TestServer {
        base_url: format!("http://127.0.0.1:{port}"),
        port,
        fake,
        data_dir,
        _guard: ServerGuard::new(shutdown_tx, temp),
    }
}

/// A chat body.
pub fn chat(messages: Vec<Value>, stream: bool) -> Value {
    json!({ "model": "orion", "messages": messages, "stream": stream })
}

pub fn user(text: &str) -> Value {
    json!({ "role": "user", "content": text })
}

pub fn assistant(text: &str) -> Value {
    json!({ "role": "assistant", "content": text })
}

pub fn system(text: &str) -> Value {
    json!({ "role": "system", "content": text })
}

/// The `data:` payloads of an SSE body, in order.
pub fn data_lines(body: &str) -> Vec<String> {
    body.split("\n\n")
        .filter_map(|ev| ev.strip_prefix("data: "))
        .map(|s| s.to_string())
        .collect()
}

/// Poll until `cond` holds, or panic after `timeout`.
pub async fn wait_until(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !cond() {
        if start.elapsed() > timeout {
            panic!("timed out waiting for: {what}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Read a streaming response until `needle` appears in the text read so far; returns that text.
pub async fn read_stream_until(res: &mut reqwest::Response, needle: &str, timeout: Duration) -> String {
    let mut text = String::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while !text.contains(needle) {
        let chunk = tokio::time::timeout_at(deadline, res.chunk())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {needle:?} in {text:?}"))
            .expect("read chunk");
        match chunk {
            Some(b) => text.push_str(&String::from_utf8_lossy(&b)),
            None => panic!("stream ended before {needle:?}; got {text:?}"),
        }
    }
    text
}

/// Read a streaming response to its end.
pub async fn read_stream_to_end(res: &mut reqwest::Response, timeout: Duration) -> String {
    let mut text = String::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let chunk = tokio::time::timeout_at(deadline, res.chunk())
            .await
            .unwrap_or_else(|_| panic!("timed out reading the stream to its end; got {text:?}"))
            .unwrap_or(None);
        match chunk {
            Some(b) => text.push_str(&String::from_utf8_lossy(&b)),
            None => return text,
        }
    }
}

/// Does `p` exist and hold entries? (`work/` folders)
pub fn dir_has_entries(p: &Path) -> bool {
    std::fs::read_dir(p)
        .map(|mut d| d.next().is_some())
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------------------------
// Custom adapters (each wraps a FakeAdapter and changes one behaviour)
// ---------------------------------------------------------------------------------------------

/// A prompt containing `#hold` sends `holding` and then ignores `cancel`, ending only after
/// [`GateAdapter::release`]. Everything else is the fake's.
#[derive(Clone, Default)]
pub struct GateAdapter {
    pub inner: FakeAdapter,
    released: Arc<AtomicBool>,
    pub holds_started: Arc<AtomicUsize>,
}

impl GateAdapter {
    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Adapter for GateAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Fake
    }
    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        self.inner.start(spec).await
    }
    async fn send(
        &self,
        s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, BoxError> {
        if turn.prompt.contains("#hold") {
            self.holds_started.fetch_add(1, Ordering::SeqCst);
            let _ = out.send(AgentEvent::TextDelta("holding\n".to_string())).await;
            while !self.released.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            return Ok(TurnOutcome {
                finish_reason: "stop".to_string(),
                tool_calls: Vec::new(),
                ..Default::default()
            });
        }
        self.inner.send(s, turn, out).await
    }
    async fn cancel(&self, s: &SessionHandle) -> Result<(), BoxError> {
        self.inner.cancel(s).await
    }
    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        self.inner.stop(s).await
    }
    async fn new_context(&self, s: &SessionHandle) -> Result<bool, BoxError> {
        self.inner.new_context(s).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    async fn health(&self) -> Health {
        self.inner.health().await
    }
}

/// `#big` emits 2.2 MB of text, then keeps the send open (up to 3 s, or until cancelled) while
/// counting concurrent sends. Everything else sends `ok`.
#[derive(Clone, Default)]
pub struct BigAdapter {
    pub inner: FakeAdapter,
    inflight: Arc<AtomicUsize>,
    pub max_inflight: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
    pub cancels: Arc<AtomicUsize>,
}

#[async_trait]
impl Adapter for BigAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Fake
    }
    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        self.inner.start(spec).await
    }
    async fn send(
        &self,
        _s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, BoxError> {
        let now = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_inflight.fetch_max(now, Ordering::SeqCst);
        self.cancelled.store(false, Ordering::SeqCst);
        if turn.prompt.contains("#big") {
            let _ = out.send(AgentEvent::TextDelta("x".repeat(2_200_000))).await;
            for _ in 0..300 {
                if self.cancelled.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        } else {
            let _ = out.send(AgentEvent::TextDelta("ok".to_string())).await;
        }
        self.inflight.fetch_sub(1, Ordering::SeqCst);
        Ok(TurnOutcome {
            finish_reason: "stop".to_string(),
            tool_calls: Vec::new(),
            ..Default::default()
        })
    }
    async fn cancel(&self, _s: &SessionHandle) -> Result<(), BoxError> {
        self.cancels.fetch_add(1, Ordering::SeqCst);
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        self.cancelled.store(true, Ordering::SeqCst);
        self.inner.stop(s).await
    }
    async fn new_context(&self, s: &SessionHandle) -> Result<bool, BoxError> {
        self.inner.new_context(s).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    async fn health(&self) -> Health {
        self.inner.health().await
    }
}

/// Turn 1 replies `{bad` (held, invalid, so a repair turn follows). The repair reply is one
/// `ToolActivity`, then `{"text":"` + 300 one-byte deltas + `"}`.
#[derive(Clone, Default)]
pub struct RepairAdapter {
    pub inner: FakeAdapter,
    pub turns: Arc<AtomicUsize>,
}

#[async_trait]
impl Adapter for RepairAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Fake
    }
    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        self.inner.start(spec).await
    }
    async fn send(
        &self,
        _s: &SessionHandle,
        _turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, BoxError> {
        let n = self.turns.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            let _ = out.send(AgentEvent::TextDelta("{bad".to_string())).await;
        } else {
            let _ = out.send(AgentEvent::ToolActivity("reading".to_string())).await;
            let _ = out.send(AgentEvent::TextDelta("{\"text\":\"".to_string())).await;
            for _ in 0..300 {
                if out.send(AgentEvent::TextDelta("a".to_string())).await.is_err() {
                    break;
                }
            }
            let _ = out.send(AgentEvent::TextDelta("\"}".to_string())).await;
        }
        Ok(TurnOutcome {
            finish_reason: "stop".to_string(),
            tool_calls: Vec::new(),
            ..Default::default()
        })
    }
    async fn cancel(&self, s: &SessionHandle) -> Result<(), BoxError> {
        self.inner.cancel(s).await
    }
    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        self.inner.stop(s).await
    }
    async fn new_context(&self, s: &SessionHandle) -> Result<bool, BoxError> {
        self.inner.new_context(s).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    async fn health(&self) -> Health {
        self.inner.health().await
    }
}
