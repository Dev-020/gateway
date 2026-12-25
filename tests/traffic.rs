//! Tests for #033 S1: client-side traffic capture, redaction, media placeholders,
//! storage, retention, fault tolerance, and `gateway traffic clear`.
//!
//! All tests use temp folders, mock servers, and ephemeral loopback ports (`127.0.0.1:0`).

mod support;

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use assert_cmd::Command;
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use futures::{StreamExt, stream};
use gateway::adapters::fake::FakeAdapter;
use gateway::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionSpec, TurnOutcome,
};
use gateway::config::{
    ChainConfig, Config, ConfigError, ConversationKeyMode, DashboardConfig, DefaultWorkspace, ProfileConfig,
    ServerConfig, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode, UpstreamConfig,
};
use gateway::keying;
use gateway::outcome::OutcomeLog;
use gateway::passthrough::PassthroughOptions;
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use gateway::serve_log::ServeLog;
use gateway::subscriptions::SubscriptionRegistry;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::antigravity::{AntigravityEndpoints, AntigravitySubscription};
use gateway::subscriptions::oauth::{FolderAccess, OAuthTokenState, TokenStore};
use gateway::traffic::{
    AttemptRecord, DEFAULT_QUEUE_MAX_BYTES, MAX_ATTEMPT_RECORD_BYTES, MAX_RECORD_BYTES, TrafficLine,
    TrafficLog, TrafficLogConfig, TrafficRecord, clear_traffic_dir, enforce_retention, read_attempt_records,
    read_traffic_lines, read_traffic_records,
};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use support::server::{GateAdapter, read_stream_until, wait_until};
use tokio::sync::oneshot;

const TOKEN: &str = "test-token-0123456789abcdef0123456789";
const TOKEN_OTHER: &str = "other-token-fedcba9876543210fedcba9876";
const WAIT: Duration = Duration::from_secs(10);
// 2026-12-17T12:00:00Z = 20804 * 86400 + 43200
const BASE_SECS: u64 = 20_804 * 86_400 + 43_200;

struct FailFolderAccess;

impl FolderAccess for FailFolderAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Err("simulated ACL failure".to_string())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

struct NoopFolderAccess;

impl FolderAccess for NoopFolderAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Ok(())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

fn fake_clock(secs: Arc<AtomicU64>) -> gateway::traffic::Clock {
    Arc::new(move || UNIX_EPOCH + Duration::from_secs(secs.load(Ordering::Relaxed)))
}

struct Srv {
    base: String,
    data: PathBuf,
    traffic: TrafficLog,
    _guard: ServerGuard,
}

impl Srv {
    fn traffic_dir(&self) -> PathBuf {
        self.data.join("traffic")
    }

    fn all_records(&self) -> Vec<TrafficRecord> {
        let mut files: Vec<PathBuf> = fs::read_dir(self.traffic_dir())
            .map(|d| {
                d.filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("jsonl"))
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        files
            .iter()
            .flat_map(|f| read_traffic_records(f).unwrap_or_default())
            .collect()
    }

    fn all_attempts(&self) -> Vec<AttemptRecord> {
        let mut files: Vec<PathBuf> = fs::read_dir(self.traffic_dir())
            .map(|d| {
                d.filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("jsonl"))
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        files
            .iter()
            .flat_map(|f| read_attempt_records(f).unwrap_or_default())
            .collect()
    }

    async fn wait_records(&self, n: usize) -> Vec<TrafficRecord> {
        wait_until(&format!("{n} traffic records"), WAIT, || {
            self.all_records().len() >= n
        })
        .await;
        self.all_records()
    }

    async fn wait_attempts(&self, n: usize) -> Vec<AttemptRecord> {
        wait_until(&format!("{n} attempt records"), WAIT, || {
            self.all_attempts().len() >= n
        })
        .await;
        self.all_attempts()
    }

    fn raw_traffic_bytes(&self) -> String {
        let mut out = String::new();
        if let Ok(entries) = fs::read_dir(self.traffic_dir()) {
            for e in entries.flatten() {
                if e.path().is_file() {
                    out.push_str(&fs::read_to_string(e.path()).unwrap_or_default());
                }
            }
        }
        out
    }

    async fn post_json(&self, path: &str, conv: &str, body: Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("{}{path}", self.base))
            .bearer_auth(TOKEN)
            .header("X-Conversation-Id", conv)
            .json(&body)
            .send()
            .await
            .expect("request sent")
    }
}

fn base_config(port: u16, capture: bool) -> Config {
    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TOKEN),
            allowed_agents: vec!["fake".to_string(), "claude".to_string()],
            default_agent: Some("fake".to_string()),
            keepalive_seconds: 20,
            stream_default: false,
            default_workspace: DefaultWorkspace::Empty,
            tool_policy: PolicyLevel::All,
            conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
            ..ProfileConfig::default()
        },
    );
    profiles.insert(
        "other".to_string(),
        ProfileConfig {
            token: Secret::new(TOKEN_OTHER),
            allowed_agents: vec!["fake".to_string()],
            ..ProfileConfig::default()
        },
    );
    let mut config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            max_resident_agents: 16,
            ..ServerConfig::default()
        },
        profiles,
        dashboard: DashboardConfig {
            enabled: false,
            capture,
            ..DashboardConfig::default()
        },
        ..Config::default()
    };
    config
        .agents
        .insert("claude".to_string(), gateway::config::AgentConfig::default());
    config
}

async fn spawn_agent_srv(
    adapter: Arc<dyn Adapter>,
    capture: bool,
    modify: impl FnOnce(&mut Config),
    traffic_override: Option<TrafficLog>,
) -> Srv {
    let temp = tempfile::tempdir().expect("temp dir");
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();

    let mut config = base_config(port, capture);
    modify(&mut config);
    config.validate().expect("valid config");

    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Fake, adapter.clone());
    adapters.insert(
        AgentKind::Claude,
        Arc::new(FakeAdapter::builder().kind(AgentKind::Claude).build()),
    );
    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(config.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(config.clone(), supervisor.clone(), data.clone());
    let traffic =
        traffic_override.unwrap_or_else(|| TrafficLog::start(&data.join("traffic"), &config.dashboard));
    let app = gateway::api::router_with_traffic(config, supervisor, conversations, adapter, traffic.clone());
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    Srv {
        base: format!("http://127.0.0.1:{port}"),
        data,
        traffic,
        _guard: ServerGuard::new(shutdown_tx, temp),
    }
}

async fn spawn_mock_server(router: Router) -> (String, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://127.0.0.1:{port}"), tx)
}

fn conv_hash(conv: &str) -> String {
    keying::sha256_hex(format!("header:{conv}").as_bytes())[..16].to_string()
}

// ---------------------------------------------------------------------------------------------
// Config and off-by-default invariants
// ---------------------------------------------------------------------------------------------

#[test]
fn dashboard_config_defaults_and_validation() {
    let cfg = Config::default();
    assert!(!cfg.dashboard.enabled);
    assert!(!cfg.dashboard.capture);
    assert!(cfg.dashboard.capture_upstream);
    assert_eq!(cfg.dashboard.keep_days, 3);
    assert_eq!(cfg.dashboard.max_mb, 200);

    let parsed: Config = toml::from_str("[dashboard]\nunknown_future_key = 42\n").unwrap();
    assert!(!parsed.dashboard.enabled);
    assert!(!parsed.dashboard.capture);
    assert!(parsed.dashboard.capture_upstream);

    let upstream_off: Config =
        toml::from_str("[dashboard]\ncapture = true\ncapture_upstream = false\n").unwrap();
    assert!(upstream_off.dashboard.capture);
    assert!(!upstream_off.dashboard.capture_upstream);

    for bad in ["[dashboard]\nkeep_days = 0\n", "[dashboard]\nmax_mb = 0\n"] {
        let res = Config::load_from_str(bad);
        assert!(matches!(res, Err(ConfigError::InvalidDashboard { .. })), "{bad}");
    }
}

#[tokio::test]
async fn nothing_captured_and_no_folder_made_when_off() {
    let s = spawn_agent_srv(Arc::new(FakeAdapter::default()), false, |_| {}, None).await;
    assert!(!s.traffic.is_enabled());
    assert!(
        !s.traffic_dir().exists(),
        "traffic folder must not exist when off"
    );

    let res = s
        .post_json(
            "/v1/chat/completions",
            "conv-off",
            json!({"model": "orion", "messages": [{"role": "user", "content": "hi"}], "stream": false}),
        )
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !s.traffic_dir().exists(),
        "traffic folder must remain absent after requests when capture = false"
    );
}

#[tokio::test]
async fn unauthenticated_requests_are_not_captured() {
    let s = spawn_agent_srv(Arc::new(FakeAdapter::default()), true, |_| {}, None).await;
    let res = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", s.base))
        .header("Authorization", "Bearer wrong-token-0123456789abcdef01234567")
        .json(&json!({"model": "orion", "messages": [{"role": "user", "content": "secret-prompt"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(s.all_records().is_empty());
}

// ---------------------------------------------------------------------------------------------
// Agent capture: non-streaming, streaming, tool calls, alias path, errors, disconnect
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn agent_non_streaming_and_alias_path_match_sent_and_received() {
    let s = spawn_agent_srv(Arc::new(FakeAdapter::default()), true, |_| {}, None).await;
    let req_body = json!({
        "model": "orion/fake",
        "messages": [{"role": "user", "content": "#tools [{\"name\": \"lookup\", \"arguments\": {\"q\": \"rust\"}}]"}],
        "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}],
        "stream": false
    });
    let res = s
        .post_json("/chat/completions", "conv-agent-1", req_body.clone())
        .await;
    assert_eq!(res.status(), 200);
    let reply_json: Value = res.json().await.unwrap();

    let recs = s.wait_records(1).await;
    assert_eq!(recs.len(), 1);
    let r = &recs[0];
    assert_eq!(r.profile, "test");
    assert_eq!(
        r.conversation.as_deref(),
        Some(conv_hash("conv-agent-1").as_str())
    );
    assert_eq!(r.model.as_deref(), Some("orion/fake"));
    assert_eq!(r.answered_by.as_deref(), Some("agent/fake"));
    assert_eq!(r.status, "ok");
    assert_eq!(r.http_status, Some(200));
    assert!(!r.stream);
    assert_eq!(r.finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(r.tool_calls.len(), 1);
    assert_eq!(r.tool_calls[0].name, "lookup");
    assert_eq!(r.tool_calls[0].args_hash.len(), 16);
    assert_eq!(r.request.as_ref(), Some(&req_body));
    assert_eq!(r.reply.as_ref(), Some(&reply_json));
    assert_eq!(r.error, None);
    assert!(!r.truncated);
}

#[tokio::test]
async fn agent_streaming_assembles_exact_reply_and_preserves_client_bytes() {
    let s = spawn_agent_srv(Arc::new(FakeAdapter::default()), true, |_| {}, None).await;
    let req_body = json!({
        "model": "orion/fake",
        "messages": [{"role": "user", "content": "stream hello world"}],
        "stream": true,
        "stream_options": {"include_usage": true}
    });
    let res = s
        .post_json("/v1/chat/completions", "conv-stream", req_body.clone())
        .await;
    assert_eq!(res.status(), 200);
    let sse_text = res.text().await.unwrap();

    // Verify client received valid SSE chunks unchanged.
    assert!(sse_text.contains("data: [DONE]"));
    let mut expected_text = String::new();
    for line in sse_text.lines() {
        if let Some(data) = line.strip_prefix("data: ")
            && data != "[DONE]"
            && let Ok(v) = serde_json::from_str::<Value>(data)
            && let Some(c) = v.pointer("/choices/0/delta/content").and_then(Value::as_str)
        {
            expected_text.push_str(c);
        }
    }
    assert!(!expected_text.is_empty());

    let recs = s.wait_records(1).await;
    let r = &recs[0];
    assert_eq!(r.status, "ok");
    assert!(r.stream);
    assert_eq!(r.answered_by.as_deref(), Some("agent/fake"));
    assert_eq!(r.finish_reason.as_deref(), Some("stop"));
    assert!(r.usage.is_some());
    let rep = r.reply.as_ref().expect("assembled reply");
    assert_eq!(rep["object"], "chat.completion");
    assert_eq!(rep["choices"][0]["message"]["content"], expected_text);
    assert_eq!(rep["choices"][0]["finish_reason"], "stop");
}

#[tokio::test]
async fn client_errors_and_streaming_disconnect_and_pre_header_disconnect_are_captured() {
    let gate = GateAdapter::default();
    let s = spawn_agent_srv(Arc::new(gate.clone()), true, |_| {}, None).await;

    // 1. Validation error (400)
    let bad = s
        .post_json(
            "/v1/chat/completions",
            "conv-err",
            json!({"model": "orion", "messages": []}),
        )
        .await;
    assert_eq!(bad.status(), 400);
    let err_json: Value = bad.json().await.unwrap();

    // 2. Unknown model (404)
    let nf = s
        .post_json(
            "/v1/chat/completions",
            "conv-err",
            json!({"model": "nope/x", "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(nf.status(), 404);

    // 3. Streaming disconnect after receiving partial text ("holding\n")
    let mut stream_res = s
        .post_json(
            "/v1/chat/completions",
            "conv-dc-stream",
            json!({"model": "orion/fake", "messages": [{"role": "user", "content": "#hold"}], "stream": true}),
        )
        .await;
    assert_eq!(stream_res.status(), 200);
    let seen = read_stream_until(&mut stream_res, "holding", WAIT).await;
    assert!(seen.contains("holding"));
    drop(stream_res);

    // 4. Pre-response disconnect on a non-streaming request
    let base = s.base.clone();
    let handle = tokio::spawn(async move {
        let _ = reqwest::Client::new()
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth(TOKEN)
            .header("X-Conversation-Id", "conv-dc-once")
            .json(&json!({"model": "orion/fake", "messages": [{"role": "user", "content": "#hold"}], "stream": false}))
            .send()
            .await;
    });
    wait_until("second hold starts", WAIT, || {
        gate.holds_started.load(Ordering::SeqCst) >= 2
    })
    .await;
    handle.abort();
    let _ = handle.await;
    gate.release();

    let recs = s.wait_records(4).await;
    assert_eq!(recs[0].status, "error");
    assert_eq!(recs[0].http_status, Some(400));
    assert_eq!(recs[0].error.as_ref(), Some(&err_json));

    assert_eq!(recs[1].status, "error");
    assert_eq!(recs[1].http_status, Some(404));

    let dc_stream = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("conv-dc-stream").as_str()))
        .expect("stream disconnect record");
    assert_eq!(dc_stream.status, "cancelled");
    assert!(dc_stream.stream);
    let partial = dc_stream.reply.as_ref().expect("partial reply");
    assert!(
        partial["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("")
            .contains("holding")
    );

    let dc_once = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("conv-dc-once").as_str()))
        .expect("non-stream disconnect record");
    assert_eq!(dc_once.status, "cancelled");
    assert_eq!(dc_once.http_status, None);
}

// ---------------------------------------------------------------------------------------------
// Passthrough, subscriptions, chains, and canary secret redaction
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn passthrough_subscription_chain_and_secret_redaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();
    let dotenv_path = dir.path().join("keys.env");
    let upstream_canary = "canary-upstream-key-999988887777";
    fs::write(&dotenv_path, format!("UP_KEY={upstream_canary}\n")).unwrap();

    let sub_access = "sub-access-canary-abcdef0123456789";
    let sub_refresh = "sub-refresh-canary-fedcba9876543210";
    let rotated_access = "sub-rotated-access-1122334455667788";

    let seen_up_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_up_auth_c = seen_up_auth.clone();
    let mock_upstream = Router::new()
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let seen_up_auth = seen_up_auth_c.clone();
                async move {
                    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                        seen_up_auth.lock().unwrap().push(auth.to_string());
                    }
                    let model = body["model"].as_str().unwrap_or("");
                    if model == "fail-model" {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            Json(json!({"error": {"message": format!("rate limited using {upstream_canary}")}})),
                        )
                            .into_response();
                    }
                    if body["stream"].as_bool() == Some(true) {
                        let chunks = vec![
                            Ok::<_, std::io::Error>(bytes::Bytes::from(
                                "data: {\"id\":\"up_1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"thinking...\"}}]}\n\n",
                            )),
                            Ok(bytes::Bytes::from(format!(
                                "data: {{\"id\":\"up_1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"echo {upstream_canary} sk-ant-canary123456\"}}}}]}}\n\n"
                            ))),
                            Ok(bytes::Bytes::from(
                                "data: {\"id\":\"up_1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3,\"total_tokens\":10}}\n\n",
                            )),
                            Ok(bytes::Bytes::from("data: [DONE]\n\n")),
                        ];
                        return (
                            StatusCode::OK,
                            [("content-type", "text/event-stream; charset=utf-8")],
                            Body::from_stream(stream::iter(chunks)),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "id": "up_2",
                            "object": "chat.completion",
                            "created": 1,
                            "model": model,
                            "choices": [{"index": 0, "message": {"role": "assistant", "content": "plain reply"}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
                        })),
                    )
                        .into_response()
                }
            }),
        );
    let (up_base, _up_stop) = spawn_mock_server(mock_upstream).await;

    let sub_calls = Arc::new(AtomicUsize::new(0));
    let sub_calls_c = sub_calls.clone();
    let mock_sub = Router::new()
        .route(
            "/v1/models",
            get(|| async { Json(json!({"data": [{"id": "claude-sonnet-5-5", "max_tokens": 64000}]})) }),
        )
        .route(
            "/v1/oauth/token",
            post(move || async move {
                Json(json!({
                    "access_token": rotated_access,
                    "refresh_token": "sub-rotated-refresh-9988776655443322",
                    "expires_in": 3600
                }))
            }),
        )
        .route(
            "/v1/messages",
            post(move || {
                let sub_calls = sub_calls_c.clone();
                async move {
                    let n = sub_calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": {"type": "authentication_error", "message": "expired"}})),
                        )
                            .into_response();
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "id": "msg_1",
                            "type": "message",
                            "role": "assistant",
                            "model": "claude-sonnet-5-5",
                            "content": [
                                {"type": "thinking", "thinking": "pondering"},
                                {"type": "text", "text": format!("sub ok {rotated_access}")}
                            ],
                            "stop_reason": "end_turn",
                            "usage": {"input_tokens": 4, "output_tokens": 3}
                        })),
                    )
                        .into_response()
                }
            }),
        );
    let (sub_base, _sub_stop) = spawn_mock_server(mock_sub).await;

    let store = TokenStore::new(&data, "anthropic").with_folder_access(Arc::new(NoopFolderAccess));
    store
        .save_login(OAuthTokenState {
            access: Secret::new(sub_access),
            refresh: Secret::new(sub_refresh),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();

    let endpoints = AnthropicEndpoints {
        token_url: format!("{sub_base}/v1/oauth/token"),
        messages_url: format!("{sub_base}/v1/messages"),
        models_url: format!("{sub_base}/v1/models"),
        ..AnthropicEndpoints::default()
    };
    let sub_provider = AnthropicSubscription::with_store_and_endpoints(store, endpoints)
        .with_thinking(ThinkingOutputMode::Expose);
    let mut subs = SubscriptionRegistry::new();
    subs.insert("anthropic", Arc::new(sub_provider));
    let subs = Arc::new(subs);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "mistral".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: vec![format!("dotenv:{}#UP_KEY", dotenv_path.display())],
            models: Some(vec!["ok-model".to_string(), "fail-model".to_string()]),
        },
    );
    cfg.subscriptions.insert(
        "anthropic".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    cfg.chains.insert(
        "free".to_string(),
        ChainConfig {
            models: vec!["mistral/fail-model".to_string(), "mistral/ok-model".to_string()],
            cooldown_seconds: 60,
        },
    );
    {
        let p = cfg.profiles.get_mut("test").unwrap();
        p.models = vec!["mistral/*".to_string(), "free".to_string()];
        p.subscriptions = vec!["anthropic/*".to_string()];
    }
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 128,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });

    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        subs,
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);

    // 1. Streaming passthrough via chain fallback (mistral/fail-model -> mistral/ok-model)
    let jwt_canary =
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";
    let pem_canary = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQ\n-----END PRIVATE KEY-----";
    let r1 = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "conv-chain")
        .json(&json!({
            "model": "free",
            "stream": true,
            "messages": [{
                "role": "user",
                "content": format!(
                    "my task-manager asked for tokens {TOKEN_OTHER} {sub_access} {sub_refresh} sk-test-123456 ya29.a0AfH6SMBxyz12 1//04abcdef12345 AIzaSyDummyKey12345 GOCSPX-DummySecret12345 Bearer unknown-long-bearer-token-9999 {jwt_canary} {pem_canary}"
                )
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let sse = r1.text().await.unwrap();
    // Client still received raw upstream response bytes unchanged.
    assert!(sse.contains(upstream_canary));

    // 2. Non-streaming subscription request (triggers 401 -> token refresh -> 200)
    let r2 = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "conv-sub")
        .json(&json!({
            "model": "anthropic/claude-sonnet-5-5",
            "stream": false,
            "messages": [{"role": "user", "content": "hello sub"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let sub_json: Value = r2.json().await.unwrap();
    assert_eq!(
        sub_json["choices"][0]["message"]["reasoning_content"],
        "pondering"
    );

    // Read captured files on disk.
    let traffic_dir = data.join("traffic");
    let mut records = Vec::new();
    wait_until("2 traffic records", WAIT, || {
        records.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    records.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        records.len() >= 2
    })
    .await;

    let chain_rec = records
        .iter()
        .find(|r| r.model.as_deref() == Some("free"))
        .expect("chain record");
    assert_eq!(chain_rec.answered_by.as_deref(), Some("mistral/ok-model"));
    assert_eq!(chain_rec.status, "ok");
    assert!(chain_rec.stream);
    let chain_reply = chain_rec.reply.as_ref().unwrap();
    assert_eq!(
        chain_reply["choices"][0]["message"]["reasoning_content"],
        "thinking..."
    );

    let sub_rec = records
        .iter()
        .find(|r| r.model.as_deref() == Some("anthropic/claude-sonnet-5-5"))
        .expect("sub record");
    assert_eq!(
        sub_rec.answered_by.as_deref(),
        Some("anthropic/claude-sonnet-5-5")
    );
    assert_eq!(sub_rec.status, "ok");
    assert!(!sub_rec.stream);
    assert_eq!(
        sub_rec.reply.as_ref().unwrap()["choices"][0]["message"]["reasoning_content"],
        "pondering"
    );

    // Every canary secret and key shape must NEVER appear anywhere on disk!
    let mut disk_all = String::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        disk_all.push_str(&fs::read_to_string(e.path()).unwrap());
    }
    for forbidden in [
        TOKEN,
        TOKEN_OTHER,
        upstream_canary,
        sub_access,
        sub_refresh,
        rotated_access,
        "sk-test-123456",
        "sk-ant-canary123456",
        "ya29.a0AfH6SMBxyz12",
        "1//04abcdef12345",
        "AIzaSyDummyKey12345",
        "GOCSPX-DummySecret12345",
        "unknown-long-bearer-token-9999",
        jwt_canary,
        "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQ",
    ] {
        assert!(
            !disk_all.contains(forbidden),
            "leaked secret {forbidden:?} in:\n{disk_all}"
        );
    }
    // Normal word containing `sk-` must NOT be redacted.
    assert!(
        disk_all.contains("task-manager"),
        "must not over-redact task-manager"
    );
    assert!(disk_all.contains("[redacted]"));
}

// ---------------------------------------------------------------------------------------------
// Media placeholders and 2 MB cap
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn media_payloads_become_placeholders_and_large_record_truncates() {
    let s = spawn_agent_srv(
        Arc::new(FakeAdapter::default()),
        true,
        |cfg| {
            cfg.profiles.get_mut("test").unwrap().allowed_agents = vec!["fake".to_string()];
        },
        None,
    )
    .await;

    let img_raw = b"fake-png-bytes-1234567890";
    let img_b64 = base64::engine::general_purpose::STANDARD.encode(img_raw);
    let img_sha = &keying::sha256_hex(img_raw)[..16];

    let aud_raw = b"fake-wav-audio-payload";
    let aud_b64 = base64::engine::general_purpose::STANDARD.encode(aud_raw);
    let aud_sha = &keying::sha256_hex(aud_raw)[..16];

    let pdf_raw = b"%PDF-1.4\nhello";
    let pdf_b64 = base64::engine::general_purpose::STANDARD.encode(pdf_raw);
    let pdf_sha = &keying::sha256_hex(pdf_raw)[..16];

    let res = s
        .post_json(
            "/v1/chat/completions",
            "conv-media",
            json!({
                "model": "orion",
                "stream": false,
                "messages": [{
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "check these"},
                        {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{img_b64}")}},
                        {"type": "input_audio", "input_audio": {"data": aud_b64, "format": "wav"}},
                        {"type": "file", "file": {"file_data": format!("data:application/pdf;base64,{pdf_b64}"), "filename": "doc.pdf"}}
                    ]
                }]
            }),
        )
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;

    // Also send a large request whose request + echoed reply exceed 2 MB to test truncation cap.
    let huge = "A".repeat(1_500_000);
    let res2 = s
        .post_json(
            "/v1/chat/completions",
            "conv-huge",
            json!({
                "model": "orion",
                "stream": false,
                "messages": [{"role": "user", "content": huge}]
            }),
        )
        .await;
    assert_eq!(res2.status(), 200);
    let _ = res2.text().await;

    let recs = s.wait_records(2).await;
    let raw = s.raw_traffic_bytes();
    assert!(!raw.contains(&img_b64));
    assert!(!raw.contains(&aud_b64));
    assert!(!raw.contains(&pdf_b64));

    let media_rec = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("conv-media").as_str()))
        .unwrap();
    let parts = media_rec.request.as_ref().unwrap()["messages"][0]["content"]
        .as_array()
        .unwrap();
    assert_eq!(parts[1]["image_url"]["url"]["media_type"], "image/png");
    assert_eq!(parts[1]["image_url"]["url"]["bytes"], img_raw.len());
    assert_eq!(parts[1]["image_url"]["url"]["sha256"], img_sha);

    assert_eq!(parts[2]["input_audio"]["data"]["media_type"], "audio/wav");
    assert_eq!(parts[2]["input_audio"]["data"]["bytes"], aud_raw.len());
    assert_eq!(parts[2]["input_audio"]["data"]["sha256"], aud_sha);

    assert_eq!(parts[3]["file"]["file_data"]["media_type"], "application/pdf");
    assert_eq!(parts[3]["file"]["file_data"]["bytes"], pdf_raw.len());
    assert_eq!(parts[3]["file"]["file_data"]["sha256"], pdf_sha);

    let huge_rec = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("conv-huge").as_str()))
        .unwrap();
    assert!(huge_rec.truncated);
    for line in raw.lines() {
        assert!(
            line.len() < MAX_RECORD_BYTES,
            "line exceeded 2 MB: {}",
            line.len()
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Retention, fault tolerance, folder ACL failure, content-free outcome/serve logs, CLI clear
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn retention_deletes_old_files_and_trims_current_day_without_touching_unrelated() {
    let dir = tempfile::tempdir().unwrap();
    let traffic_dir = dir.path().join("traffic");
    fs::create_dir_all(&traffic_dir).unwrap();

    // 2026-12-17 is BASE_SECS. keep_days = 3 -> <= 2026-12-13 (>3 days old) deleted by age.
    let too_old = traffic_dir.join("2026-12-13.jsonl");
    let boundary = traffic_dir.join("2026-12-14.jsonl");
    let yesterday = traffic_dir.join("2026-12-16.jsonl");
    let unrelated = traffic_dir.join("notes.txt");
    let near_bak = traffic_dir.join("2026-12-10.jsonl.bak");
    let bad_date = traffic_dir.join("2026-02-30.jsonl");

    let sample_rec = |id: &str, pad: usize| -> String {
        let rec = TrafficRecord {
            id: id.to_string(),
            ts: "2026-12-17T12:00:00.000Z".to_string(),
            profile: "test".to_string(),
            conversation: None,
            model: Some("orion".to_string()),
            answered_by: Some("agent/fake".to_string()),
            status: "ok".to_string(),
            http_status: Some(200),
            duration_ms: 1,
            stream: false,
            usage: None,
            finish_reason: Some("stop".to_string()),
            tool_calls: Vec::new(),
            request: Some(json!({"pad": "x".repeat(pad)})),
            reply: None,
            error: None,
            truncated: false,
        };
        format!("{}\n", serde_json::to_string(&rec).unwrap())
    };

    fs::write(&too_old, sample_rec("old", 10)).unwrap();
    fs::write(&boundary, sample_rec("b", 120)).unwrap();
    fs::write(&yesterday, sample_rec("y", 120)).unwrap();
    for p in [&unrelated, &near_bak, &bad_date] {
        fs::write(p, b"keep-me").unwrap();
    }

    let clock_secs = Arc::new(AtomicU64::new(BASE_SECS));
    let log = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        // Small byte limit: fits ~2 records of ~330 bytes, forces old files + oldest today records trimmed.
        max_bytes: 750,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: fake_clock(clock_secs),
        folder_access: Arc::new(NoopFolderAccess),
    });

    // Wait for startup retention to delete `too_old`.
    wait_until("too_old removed", WAIT, || !too_old.exists()).await;

    // Write 3 records on today (2026-12-17), ~330 bytes each (~990 total > 750 cap).
    for i in 1..=3 {
        let mut r: TrafficRecord = serde_json::from_str(sample_rec(&format!("t{i}"), 120).trim()).unwrap();
        r.id = format!("t{i}");
        log.record(r);
    }

    let today_file = traffic_dir.join("2026-12-17.jsonl");
    wait_until("size retention ran", WAIT, || {
        if boundary.exists() || yesterday.exists() {
            return false;
        }
        let Ok(bytes) = fs::read(&today_file) else {
            return false;
        };
        if bytes.len() > 750 {
            return false;
        }
        let mut t1_present = false;
        let mut t3_present = false;
        for line in String::from_utf8_lossy(&bytes).lines() {
            if let Ok(rec) = serde_json::from_str::<TrafficRecord>(line) {
                t1_present |= rec.id == "t1";
                t3_present |= rec.id == "t3";
            }
        }
        t3_present && !t1_present
    })
    .await;

    let kept = read_traffic_records(&today_file).unwrap();
    assert!(
        !kept.iter().any(|r| r.id == "t1"),
        "oldest record must be trimmed"
    );
    assert!(kept.iter().any(|r| r.id == "t3"), "newest record must remain");
    assert!(fs::metadata(&today_file).unwrap().len() <= 750);

    for p in [&unrelated, &near_bak, &bad_date] {
        assert!(p.exists(), "unrelated file {} must never be deleted", p.display());
    }
}

#[tokio::test]
async fn full_channel_and_acl_failure_never_slow_or_fail_requests() {
    // 1. Full channel drops records without blocking or failing requests.
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let full_log = TrafficLog::with_sender(tx);
    let s1 = spawn_agent_srv(
        Arc::new(FakeAdapter::default()),
        true,
        |_| {},
        Some(full_log.clone()),
    )
    .await;

    for i in 0..5 {
        let res = s1
            .post_json(
                "/v1/chat/completions",
                &format!("conv-full-{i}"),
                json!({"model": "orion", "messages": [{"role": "user", "content": "hi"}], "stream": false}),
            )
            .await;
        assert_eq!(res.status(), 200);
        let _ = res.text().await;
    }
    assert!(
        full_log.dropped() >= 4,
        "expected dropped >= 4, got {}",
        full_log.dropped()
    );

    // 2. Folder ACL failure keeps capture off and requests still succeed.
    let dir = tempfile::tempdir().unwrap();
    let acl_log = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: dir.path().join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 1024 * 1024,
        channel_capacity: 16,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(FailFolderAccess),
    });
    assert!(
        !acl_log.is_enabled(),
        "capture must stay off when restrict_dir fails"
    );
    let s2 = spawn_agent_srv(Arc::new(FakeAdapter::default()), true, |_| {}, Some(acl_log)).await;
    let res = s2
        .post_json(
            "/v1/chat/completions",
            "conv-acl",
            json!({"model": "orion", "messages": [{"role": "user", "content": "still works"}], "stream": false}),
        )
        .await;
    assert_eq!(res.status(), 200);
}

#[tokio::test]
async fn outcome_log_and_serve_log_stay_content_free() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let logs_dir = data.join("logs");

    let serve_log = ServeLog::start(logs_dir.clone());
    let outcome_log = OutcomeLog::start(&logs_dir, true);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let cfg = base_config(port, true);
    cfg.validate().unwrap();

    let fake = Arc::new(FakeAdapter::default());
    let supervisor = gateway::supervisor::Supervisor::new(cfg.server.clone(), fake.clone());
    let conversations = gateway::conversations::ConversationsManager::with_outcome_log(
        cfg.clone(),
        supervisor.clone(),
        data.clone(),
        outcome_log,
    );
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 1024 * 1024,
        channel_capacity: 32,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_traffic(cfg, supervisor, conversations, fake, traffic);
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let canary_prompt = "SUPER_SECRET_USER_PROMPT_CONTENT_12345";
    let res = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "conv-cf")
        .json(&json!({"model": "orion", "messages": [{"role": "user", "content": canary_prompt}], "stream": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let _ = res.text().await;

    wait_until("traffic and outcome files written", WAIT, || {
        fs::read_dir(data.join("traffic"))
            .map(|mut d| d.next().is_some())
            .unwrap_or(false)
            && fs::read_dir(&logs_dir)
                .map(|d| {
                    d.filter_map(|e| e.ok())
                        .any(|e| e.file_name().to_string_lossy().starts_with("outcomes-"))
                })
                .unwrap_or(false)
    })
    .await;
    serve_log.shutdown();

    for e in fs::read_dir(&logs_dir).unwrap().flatten() {
        let text = fs::read_to_string(e.path()).unwrap_or_default();
        assert!(
            !text.contains(canary_prompt),
            "logs file {} must stay content-free",
            e.path().display()
        );
    }
}

#[test]
fn cli_traffic_clear_deletes_only_traffic_files() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let traffic_dir = data.join("traffic");
    fs::create_dir_all(&traffic_dir).unwrap();

    let f1 = traffic_dir.join("2026-12-16.jsonl");
    let f2 = traffic_dir.join("2026-12-17.jsonl");
    let keep = traffic_dir.join("notes.txt");
    fs::write(&f1, b"{\"id\":\"1\"}\n").unwrap();
    fs::write(&f2, b"{\"id\":\"2\"}\n").unwrap();
    fs::write(&keep, b"keep").unwrap();

    let cfg_path = dir.path().join("gateway.toml");
    fs::write(
        &cfg_path,
        format!(
            "data_dir = \"{}\"\n[server]\nbind = \"127.0.0.1\"\n[profiles.test]\ntoken = \"{TOKEN}\"\n",
            data.display().to_string().replace('\\', "/")
        ),
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("gateway").expect("gateway bin");
    cmd.args(["traffic", "clear", "--config", cfg_path.to_str().unwrap()])
        .assert()
        .success();

    assert!(!f1.exists());
    assert!(!f2.exists());
    assert!(keep.exists());

    // Direct `--data-dir` mode without `--config`
    fs::write(&f1, b"{\"id\":\"3\"}\n").unwrap();
    let mut cmd2 = Command::cargo_bin("gateway").expect("gateway bin");
    cmd2.args(["traffic", "clear", "--data-dir", data.to_str().unwrap()])
        .assert()
        .success();
    assert!(!f1.exists());
    assert!(keep.exists());

    // Helper unit check: clearing nonexistent folder succeeds cleanly.
    let stats = clear_traffic_dir(&dir.path().join("nonexistent")).unwrap();
    assert_eq!(stats.deleted_files, 0);
}

#[tokio::test]
async fn replies_keep_framing_with_capture_on() {
    let off = spawn_agent_srv(Arc::new(FakeAdapter::default()), false, |_| {}, None).await;
    let on = spawn_agent_srv(Arc::new(FakeAdapter::default()), true, |_| {}, None).await;

    let cases = [
        (
            "ok-200",
            200u16,
            json!({"model": "orion/fake", "messages": [{"role": "user", "content": "hello"}], "stream": false}),
        ),
        (
            "err-404",
            404u16,
            json!({"model": "no-such-model", "messages": [{"role": "user", "content": "hello"}], "stream": false}),
        ),
        ("err-400", 400u16, json!({"model": "orion/fake", "messages": []})),
    ];

    for (label, expected_status, payload) in cases {
        let r_off = off
            .post_json("/v1/chat/completions", label, payload.clone())
            .await;
        let r_on = on.post_json("/v1/chat/completions", label, payload).await;

        assert_eq!(r_off.status().as_u16(), expected_status, "{label}");
        assert_eq!(r_on.status().as_u16(), expected_status, "{label}");
        assert_eq!(
            r_on.headers().get("content-type"),
            r_off.headers().get("content-type"),
            "{label}"
        );
        assert!(
            r_on.headers().get("transfer-encoding").is_none(),
            "{label}: capture on must not switch to chunked"
        );
        let len_off: usize = r_off.headers()["content-length"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let len_on: usize = r_on
            .headers()
            .get("content-length")
            .expect("capture on must keep content-length")
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let bytes_off = r_off.bytes().await.unwrap();
        let bytes_on = r_on.bytes().await.unwrap();
        assert_eq!(bytes_off.len(), len_off, "{label}");
        assert_eq!(bytes_on.len(), len_on, "{label}");
        if expected_status == 200 {
            let v_off: Value = serde_json::from_slice(&bytes_off).unwrap();
            let v_on: Value = serde_json::from_slice(&bytes_on).unwrap();
            assert_eq!(v_off["choices"], v_on["choices"], "{label}");
        } else {
            assert_eq!(bytes_off, bytes_on, "{label}");
        }
    }

    // Streaming remains unbuffered: first chunk arrives before the turn completes.
    let gate = GateAdapter::default();
    let stream_srv = spawn_agent_srv(Arc::new(gate.clone()), true, |_| {}, None).await;
    let mut res = stream_srv
        .post_json(
            "/v1/chat/completions",
            "stream-unbuffered",
            json!({"model": "orion/fake", "messages": [{"role": "user", "content": "#hold"}], "stream": true}),
        )
        .await;
    assert_eq!(res.status(), 200);
    assert!(res.headers().get("content-length").is_none());
    let seen = read_stream_until(&mut res, "holding", WAIT).await;
    assert!(seen.contains("holding"));
    gate.release();
    let tail = res.text().await.unwrap();
    assert!(tail.contains("data: [DONE]"));
}

#[tokio::test]
async fn retention_trims_to_ninety_percent_headroom() {
    let dir = tempfile::tempdir().unwrap();
    let traffic_dir = dir.path().join("traffic");
    fs::create_dir_all(&traffic_dir).unwrap();

    let make_rec = |id: &str| -> TrafficRecord {
        TrafficRecord {
            id: id.to_string(),
            ts: "2026-12-17T12:00:00.000Z".to_string(),
            profile: "test".to_string(),
            conversation: None,
            model: Some("orion".to_string()),
            answered_by: Some("agent/fake".to_string()),
            status: "ok".to_string(),
            http_status: Some(200),
            duration_ms: 1,
            stream: false,
            usage: None,
            finish_reason: Some("stop".to_string()),
            tool_calls: Vec::new(),
            request: Some(json!({"pad": "x".repeat(120)})),
            reply: None,
            error: None,
            truncated: false,
        }
    };
    let line_len = serde_json::to_vec(&make_rec("t0")).unwrap().len() as u64 + 1;
    // Set max_bytes so 5 records fit (< max_bytes), 6 exceed it, and 90% holds 4 records.
    let max_bytes = line_len * 5 + line_len / 2;
    let ninety_pct = max_bytes * 9 / 10;
    assert!(line_len * 4 <= ninety_pct && line_len * 5 > ninety_pct);

    let log = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: fake_clock(Arc::new(AtomicU64::new(BASE_SECS))),
        folder_access: Arc::new(NoopFolderAccess),
    });

    for i in 1..=6 {
        log.record(make_rec(&format!("t{i}")));
    }

    let today_file = traffic_dir.join("2026-12-17.jsonl");
    wait_until("initial trim to ~90%", WAIT, || {
        read_traffic_records(&today_file)
            .map(|v| v.iter().any(|r| r.id == "t6"))
            .unwrap_or(false)
            && fs::metadata(&today_file)
                .map(|m| m.len() <= ninety_pct)
                .unwrap_or(false)
    })
    .await;

    let after_trim = read_traffic_records(&today_file).unwrap();
    let oldest_kept = after_trim.first().unwrap().id.clone();
    assert_eq!(
        oldest_kept, "t3",
        "expected t1..=t2 trimmed to reach 90%: {after_trim:?}"
    );

    // Adding one more record fits under max_bytes without trimming `t3`.
    log.record(make_rec("t7"));
    wait_until("t7 appended without rewrite", WAIT, || {
        read_traffic_records(&today_file)
            .map(|v| v.iter().any(|r| r.id == "t7"))
            .unwrap_or(false)
    })
    .await;
    let after_append = read_traffic_records(&today_file).unwrap();
    assert_eq!(
        after_append.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["t3", "t4", "t5", "t6", "t7"]
    );
}

#[tokio::test]
async fn utf8_multibyte_requests_and_streams_capture_cleanly() {
    // Passthrough mock that splits multi-byte UTF-8 and "Bearer " across SSE chunks.
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(|Json(req): Json<Value>| async move {
            if req["stream"].as_bool() == Some(true) {
                let chunks = vec![
                    Ok::<_, std::io::Error>(bytes::Bytes::from(
                        "data: {\"id\":\"u1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"What’s \"}}]}\n\n",
                    )),
                    Ok(bytes::Bytes::from(
                        "data: {\"id\":\"u1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"é — 中文 🦀 Bearer \"}}]}\n\n",
                    )),
                    Ok(bytes::Bytes::from(
                        "data: {\"id\":\"u1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"tok_0123456789abcdef\"},\"finish_reason\":\"stop\"}]}\n\n",
                    )),
                    Ok(bytes::Bytes::from("data: [DONE]\n\n")),
                ];
                (
                    StatusCode::OK,
                    [("content-type", "text/event-stream; charset=utf-8")],
                    Body::from_stream(stream::iter(chunks)),
                )
                    .into_response()
            } else {
                Json(json!({
                    "id": "u2",
                    "object": "chat.completion",
                    "model": req["model"],
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "Don’t — café 中文 🦀"}, "finish_reason": "stop"}]
                }))
                .into_response()
            }
        }),
    );
    let (up_base, _stop) = spawn_mock_server(mock).await;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "mock".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: Vec::new(),
            models: None,
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["mock/*".to_string()];
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);
    let base = format!("http://127.0.0.1:{port}");

    for (i, text) in [
        "What’s up?",
        "Don’t panic",
        "1234é — 中文 🦀",
        "a’b é — 中 🦀 data:image",
    ]
    .into_iter()
    .enumerate()
    {
        let r = reqwest::Client::new()
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth(TOKEN)
            .header("X-Conversation-Id", format!("utf8-{i}"))
            .json(&json!({"model": "orion/fake", "stream": false, "messages": [{"role": "user", "content": text}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{text}");
        let body_txt = r.text().await.unwrap();
        assert!(body_txt.contains(text), "{body_txt}");
    }

    let r_up = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "utf8-up-ns")
        .json(&json!({"model": "mock/What’s-é-🦀", "stream": false, "messages": [{"role": "user", "content": "hié"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_up.status(), 200);
    assert!(r_up.text().await.unwrap().contains("Don’t — café 中文 🦀"));

    let r_sse = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "utf8-up-sse")
        .json(&json!({"model": "mock/stream-é", "stream": true, "messages": [{"role": "user", "content": "What’s streaming?"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_sse.status(), 200);
    let sse_txt = r_sse.text().await.unwrap();
    assert!(sse_txt.contains("What’s "));
    assert!(sse_txt.contains("中文 🦀"));

    let traffic_dir = data.join("traffic");
    let mut recs = Vec::new();
    wait_until("6 UTF-8 traffic records", WAIT, || {
        recs.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() >= 6
    })
    .await;
    let sse_rec = recs.iter().find(|r| r.stream).unwrap();
    let content = sse_rec.reply.as_ref().unwrap()["choices"][0]["message"]["content"]
        .as_str()
        .unwrap();
    assert!(content.contains("What’s é — 中文 🦀 [redacted]"), "{content}");
}

#[tokio::test]
async fn answered_by_redacts_secrets_and_caps_oversize_labels() {
    let mock = Router::new().route(
        "/v1/chat/completions",
        post(|Json(req): Json<Value>| async move {
            Json(json!({
                "id": "m1",
                "object": "chat.completion",
                "model": req["model"],
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
            }))
        }),
    );
    let (up_base, _stop) = spawn_mock_server(mock).await;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "mock".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: Vec::new(),
            models: None,
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["mock/*".to_string()];
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);
    let base = format!("http://127.0.0.1:{port}");

    let key_canary = "sk-ant-canary0123456789abcdefghij";
    let long_up_model = format!("mock/{}-{}", key_canary, "z".repeat(400));
    for (conv, model) in [
        ("c-key", format!("mock/{key_canary}")),
        ("c-prof", format!("mock/{TOKEN}")),
        ("c-huge-up", long_up_model),
        ("c-huge-unknown", "n".repeat(3 * 1024 * 1024)),
    ] {
        let r = reqwest::Client::new()
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth(TOKEN)
            .header("X-Conversation-Id", conv)
            .json(&json!({"model": model, "stream": false, "messages": [{"role": "user", "content": "hi"}]}))
            .send()
            .await
            .unwrap();
        let _ = r.text().await;
    }

    let traffic_dir = data.join("traffic");
    let mut raw = String::new();
    let mut recs = Vec::new();
    wait_until("4 label records", WAIT, || {
        raw.clear();
        recs.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    raw.push_str(&fs::read_to_string(e.path()).unwrap_or_default());
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() >= 4
    })
    .await;

    assert!(!raw.contains(key_canary), "key canary leaked:\n{raw}");
    assert!(!raw.contains(TOKEN), "profile token leaked:\n{raw}");
    for line in raw.lines() {
        assert!(
            line.len() < MAX_RECORD_BYTES,
            "line exceeded 2 MB: {}",
            line.len()
        );
    }
    let key_rec = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("c-key").as_str()))
        .unwrap();
    assert_eq!(key_rec.answered_by.as_deref(), Some("mock/[redacted]"));
    let huge_up = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("c-huge-up").as_str()))
        .unwrap();
    assert_eq!(huge_up.model.as_deref(), Some("(model name too long)"));
    assert_eq!(huge_up.answered_by.as_deref(), Some("(upstream name too long)"));
}

#[tokio::test]
async fn upstream_mid_reply_abort_records_error_while_client_disconnect_stays_cancelled() {
    use tokio::io::AsyncWriteExt;

    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        while let Ok((mut sock, _)) = up_listener.accept().await {
            tokio::spawn(async move {
                let mut req_buf = vec![0u8; 8192];
                let n = sock.read(&mut req_buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&req_buf[..n]);
                if text.contains("abort-sse") {
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n\
                              5c\r\ndata: {\"id\":\"s1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial-sse\"}}]}\n\n\r\n",
                        )
                        .await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                } else {
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"id\":\"part",
                        )
                        .await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                drop(sock);
            });
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "mock".to_string(),
        UpstreamConfig {
            base_url: format!("http://127.0.0.1:{up_port}/v1"),
            keys: Vec::new(),
            models: None,
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["mock/*".to_string()];
    cfg.validate().unwrap();

    let gate = GateAdapter::default();
    let supervisor = gateway::supervisor::Supervisor::new(cfg.server.clone(), Arc::new(gate.clone()));
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    // Use router_with_traffic? No, we need passthrough enabled; use router_with_data_dir on disk or build via Passthrough.
    // Wait: `router_with_passthrough_subscriptions_and_traffic` uses `FakeAdapter::default()`; test passthrough aborts there,
    // and client disconnect with `spawn_agent_srv` below.
    drop((supervisor, conversations));
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);
    let base = format!("http://127.0.0.1:{port}");

    let r_ns = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "abort-ns")
        .json(&json!({"model": "mock/abort-non-sse", "stream": false, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await;
    if let Ok(resp) = r_ns {
        let _ = resp.text().await;
    }

    let r_sse = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "abort-sse")
        .json(&json!({"model": "mock/abort-sse", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await;
    if let Ok(resp) = r_sse {
        let _ = resp.text().await;
    }

    let traffic_dir = data.join("traffic");
    let mut recs = Vec::new();
    wait_until("2 abort records", WAIT, || {
        recs.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() >= 2
    })
    .await;

    let ns_rec = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("abort-ns").as_str()))
        .unwrap();
    assert_eq!(ns_rec.status, "error", "non-SSE abort must be error: {ns_rec:?}");
    assert!(
        ns_rec.error.is_some(),
        "non-SSE abort must keep error: {ns_rec:?}"
    );

    let sse_rec = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(conv_hash("abort-sse").as_str()))
        .unwrap();
    assert_eq!(sse_rec.status, "error", "SSE abort must be error: {sse_rec:?}");
    assert!(sse_rec.error.is_some(), "SSE abort must keep error: {sse_rec:?}");
    assert_eq!(
        sse_rec.reply.as_ref().unwrap()["choices"][0]["message"]["content"],
        "partial-sse"
    );

    // Real client disconnect mid-stream stays `cancelled`.
    let agent_srv = spawn_agent_srv(Arc::new(gate.clone()), true, |_| {}, None).await;
    let mut stream_res = agent_srv
        .post_json(
            "/v1/chat/completions",
            "real-dc",
            json!({"model": "orion/fake", "messages": [{"role": "user", "content": "#hold"}], "stream": true}),
        )
        .await;
    let _ = read_stream_until(&mut stream_res, "holding", WAIT).await;
    drop(stream_res);
    gate.release();
    let dc_recs = agent_srv.wait_records(1).await;
    assert_eq!(dc_recs[0].status, "cancelled");
}

struct BlockingFolderAccess {
    calls: AtomicUsize,
    gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl FolderAccess for BlockingFolderAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n >= 1 {
            let (lock, cv) = &*self.gate;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        }
        Ok(())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn queue_byte_bound_drops_over_16mb_without_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let traffic_dir = dir.path().join("traffic");
    let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let access = Arc::new(BlockingFolderAccess {
        calls: AtomicUsize::new(0),
        gate: gate.clone(),
    });

    let log = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 1024,
        retention_interval: Duration::from_secs(3600),
        clock: fake_clock(Arc::new(AtomicU64::new(BASE_SECS))),
        folder_access: access,
    });

    // Each record is ~1.5 MB; 13 records = ~19.5 MB (> 16 MB default cap, << 1024 count cap).
    let payload = "x".repeat(1_500_000);
    for i in 0..13 {
        log.record(TrafficRecord {
            id: format!("tr_{i:024x}"),
            ts: "2026-12-17T12:00:00.000Z".to_string(),
            profile: "test".to_string(),
            conversation: None,
            model: Some("orion".to_string()),
            answered_by: None,
            status: "ok".to_string(),
            http_status: Some(200),
            duration_ms: 1,
            stream: false,
            usage: None,
            finish_reason: Some("stop".to_string()),
            tool_calls: Vec::new(),
            request: Some(json!({"pad": payload})),
            reply: None,
            error: None,
            truncated: false,
        });
    }

    assert!(log.queued_bytes() <= DEFAULT_QUEUE_MAX_BYTES);
    assert!(
        log.dropped() >= 2,
        "expected >= 2 drops when >16 MB queued, got {}",
        log.dropped()
    );

    // Release writer and confirm queued bytes drain cleanly to 0.
    {
        let (lock, cv) = &*gate;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    wait_until("queue drains to 0", WAIT, || log.queued_bytes() == 0).await;
    let today_file = traffic_dir.join("2026-12-17.jsonl");
    let kept = read_traffic_records(&today_file).unwrap();
    assert_eq!(kept.len() as u64 + log.dropped(), 13);
}

// ---------------------------------------------------------------------------------------------
// #036 S1: upstream agent attempts, placeholders, split-chunk redaction, takeover, 512 KB cap
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn capture_upstream_off_switches_control_attempt_records() {
    // 1. capture = false with capture_upstream = true writes nothing at all.
    let s_off = spawn_agent_srv(
        Arc::new(FakeAdapter::default()),
        false,
        |c| c.dashboard.capture_upstream = true,
        None,
    )
    .await;
    assert!(!s_off.traffic.is_enabled());
    assert!(!s_off.traffic.is_upstream_enabled());
    let r = s_off
        .post_json(
            "/v1/chat/completions",
            "up-off-1",
            json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(r.status(), 200);
    let _ = r.text().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!s_off.traffic_dir().exists());

    // 2. capture = true with capture_upstream = false writes client record only, zero attempts.
    let s_client_only = spawn_agent_srv(
        Arc::new(FakeAdapter::default()),
        true,
        |c| c.dashboard.capture_upstream = false,
        None,
    )
    .await;
    assert!(s_client_only.traffic.is_enabled());
    assert!(!s_client_only.traffic.is_upstream_enabled());
    let r2 = s_client_only
        .post_json(
            "/v1/chat/completions",
            "up-off-2",
            json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "hello"}]}),
        )
        .await;
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await;
    let recs = s_client_only.wait_records(1).await;
    assert_eq!(recs.len(), 1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        s_client_only.all_attempts().is_empty(),
        "expected no attempts when capture_upstream = false"
    );
}

#[derive(Clone)]
struct SplitReplyAdapter {
    kind: AgentKind,
    chunks: Vec<String>,
    tool_activity: Option<String>,
}

#[async_trait::async_trait]
impl Adapter for SplitReplyAdapter {
    fn kind(&self) -> AgentKind {
        self.kind.clone()
    }
    async fn start(
        &self,
        _spec: &SessionSpec,
    ) -> Result<gateway::adapters::SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
        Ok(gateway::adapters::SessionHandle {
            id: "split-session".to_string(),
        })
    }
    async fn send(
        &self,
        _s: &gateway::adapters::SessionHandle,
        _turn: AgentTurn,
        out: tokio::sync::mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(ref act) = self.tool_activity {
            let _ = out.send(AgentEvent::ToolActivity(act.clone())).await;
        }
        for c in &self.chunks {
            let _ = out.send(AgentEvent::TextDelta(c.clone())).await;
        }
        let _ = out
            .send(AgentEvent::Usage {
                prompt_tokens: 15,
                completion_tokens: 25,
            })
            .await;
        Ok(TurnOutcome {
            finish_reason: "stop".to_string(),
            tool_calls: Vec::new(),
            ..Default::default()
        })
    }
    async fn cancel(
        &self,
        _s: &gateway::adapters::SessionHandle,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn stop(
        &self,
        _s: gateway::adapters::SessionHandle,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn new_context(
        &self,
        _s: &gateway::adapters::SessionHandle,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        Ok(true)
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn health(&self) -> Health {
        Health {
            available: true,
            message: None,
        }
    }
}

#[tokio::test]
async fn agent_attempts_store_placeholders_and_redact_canary_secrets_across_chunks() {
    let env_dir = tempfile::tempdir().unwrap();
    let dotenv_path = env_dir.path().join(".env");
    let agent_canary = "canary-agent-env-key-9876543210fedcba";
    fs::write(&dotenv_path, format!("AGENT_CANARY={agent_canary}\n")).unwrap();

    let sys_secret = "SYSTEM_PROMPT_CANARY_DO_NOT_STORE_IN_ATTEMPT";
    let prompt_canary = "sk-ant-promptcanary0123456789abcd";
    let split_part1 = "answer has split sk-ant-";
    let split_part2 = "splitcanary0123456789abcd and ";
    let split_part3 = agent_canary;
    let tool_canary = "Read /secret/sk-canarytool0123456789abcd";

    let adapter = Arc::new(SplitReplyAdapter {
        kind: AgentKind::Fake,
        chunks: vec![
            split_part1.to_string(),
            split_part2.to_string(),
            split_part3.to_string(),
        ],
        tool_activity: Some(tool_canary.to_string()),
    });

    let s = spawn_agent_srv(
        adapter,
        true,
        |c| {
            c.profiles.get_mut("test").unwrap().allowed_agents = vec!["fake".to_string()];
            c.profiles.get_mut("test").unwrap().default_agent = Some("fake".to_string());
            c.agents.get_mut("claude").unwrap().key =
                Some(format!("dotenv:{}#AGENT_CANARY", dotenv_path.display()));
        },
        None,
    )
    .await;

    let img_b64 = base64::engine::general_purpose::STANDARD.encode(b"fake-png-bytes");
    let r1 = s
        .post_json(
            "/v1/chat/completions",
            "split-conv",
            json!({
                "model": "orion",
                "stream": false,
                "messages": [
                    {"role": "system", "content": sys_secret},
                    {"role": "user", "content": [
                        {"type": "text", "text": format!("hi {prompt_canary} {TOKEN}")},
                        {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{img_b64}")}}
                    ]}
                ]
            }),
        )
        .await;
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await;

    // Second turn on same conversation -> delta turn.
    let r2 = s
        .post_json(
            "/v1/chat/completions",
            "split-conv",
            json!({
                "model": "orion",
                "stream": true,
                "messages": [
                    {"role": "system", "content": sys_secret},
                    {"role": "user", "content": [
                        {"type": "text", "text": format!("hi {prompt_canary} {TOKEN}")},
                        {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{img_b64}")}}
                    ]},
                    {"role": "assistant", "content": "ok"},
                    {"role": "user", "content": "follow up"}
                ]
            }),
        )
        .await;
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await;

    let reqs = s.wait_records(2).await;
    let atts = s.wait_attempts(2).await;
    assert_eq!(atts.len(), 2);

    // Every canary secret must be absent from disk (except client-side TrafficRecord still keeps
    // the client's system prompt per decision 3, so check attempt records & raw bytes for key/token canaries).
    let raw = s.raw_traffic_bytes();
    assert!(!raw.contains(TOKEN), "profile token leaked:\n{raw}");
    assert!(!raw.contains(agent_canary), "agent dotenv key leaked:\n{raw}");
    assert!(!raw.contains(prompt_canary), "prompt canary leaked:\n{raw}");
    assert!(
        !raw.contains("splitcanary0123456789abcd"),
        "split reply canary leaked:\n{raw}"
    );
    assert!(
        !raw.contains("canarytool0123456789abcd"),
        "tool activity canary leaked:\n{raw}"
    );
    assert!(!raw.contains(&img_b64), "raw image base64 leaked:\n{raw}");

    let a1 = &atts[0];
    assert_eq!(a1.kind, "attempt");
    assert!(a1.id.starts_with("at_"));
    assert_eq!(a1.parent.as_deref(), Some(reqs[0].id.as_str()));
    assert_eq!(a1.n, 1);
    assert_eq!(a1.target.tier, "agent");
    assert_eq!(a1.target.name, "fake");
    assert_eq!(a1.status, "ok");
    assert_eq!(a1.took_over_by, None);
    assert_eq!(
        a1.usage,
        Some(gateway::traffic::TrafficUsage {
            prompt_tokens: 15,
            completion_tokens: 25,
            total_tokens: 40,
        })
    );

    let a1_json = serde_json::to_string(a1).unwrap();
    assert!(
        !a1_json.contains(sys_secret),
        "raw system prompt leaked into attempt record: {a1_json}"
    );
    let sent1 = a1.sent.as_ref().unwrap();
    assert_eq!(sent1["is_delta"], false);
    assert!(
        sent1["system_prompt"]
            .as_str()
            .unwrap()
            .starts_with("[system prompt, "),
        "{sent1}"
    );
    assert!(
        sent1["protocol_prompt"]
            .as_str()
            .unwrap()
            .starts_with("[protocol prompt, "),
        "{sent1}"
    );
    assert!(
        sent1["prompt"]
            .as_str()
            .unwrap()
            .contains("[Client system prompt]\n[system prompt, "),
        "{sent1}"
    );
    assert_eq!(sent1["images"][0]["placeholder"], true);
    assert_eq!(sent1["images"][0]["media_type"], "image/png");

    let recv1 = a1.received.as_ref().unwrap();
    let recv_text = recv1["text"].as_str().unwrap();
    assert_eq!(recv_text, "answer has split [redacted] and [redacted]");
    assert_eq!(recv1["tool_activity"][0], "Read /secret/[redacted]");

    let a2 = &atts[1];
    assert_eq!(a2.parent.as_deref(), Some(reqs[1].id.as_str()));
    assert_eq!(a2.sent.as_ref().unwrap()["is_delta"], true);
    assert!(!serde_json::to_string(a2).unwrap().contains(sys_secret));
}

#[tokio::test]
async fn agent_takeover_links_attempts_with_took_over_by_and_ordinal() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.profiles.get_mut("test").unwrap().allowed_agents = vec!["pi".to_string(), "claude".to_string()];
    cfg.profiles.get_mut("test").unwrap().default_agent = Some("pi".to_string());
    cfg.agents
        .insert("pi".to_string(), gateway::config::AgentConfig::default());
    cfg.validate().unwrap();

    let pi_fake = FakeAdapter::builder().kind(AgentKind::Pi).build();
    let claude_ok = SplitReplyAdapter {
        kind: AgentKind::Claude,
        chunks: vec!["took over ok".to_string()],
        tool_activity: None,
    };
    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(FakeAdapter::default()));
    adapters.insert(AgentKind::Pi, Arc::new(pi_fake));
    adapters.insert(AgentKind::Claude, Arc::new(claude_ok));

    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let traffic = TrafficLog::start(&data.join("traffic"), &cfg.dashboard);
    let app = gateway::api::router_with_traffic(
        cfg,
        supervisor,
        conversations,
        Arc::new(FakeAdapter::default()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let srv = Srv {
        base: format!("http://127.0.0.1:{port}"),
        data,
        traffic: TrafficLog::disabled(),
        _guard: ServerGuard::new(tx, temp),
    };

    // Fake `#fail` triggers pi error before content -> pi fails (n=1, took_over_by="claude")
    // and claude takes over (n=2, status="ok").
    let r = srv
        .post_json(
            "/v1/chat/completions",
            "takeover-conv",
            json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "#fail"}]}),
        )
        .await;
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "took over ok");

    let reqs = srv.wait_records(1).await;
    let atts = srv.wait_attempts(2).await;
    assert_eq!(atts.len(), 2);

    let a1 = &atts[0];
    let a2 = &atts[1];
    assert_eq!(a1.parent.as_deref(), Some(reqs[0].id.as_str()));
    assert_eq!(a2.parent.as_deref(), Some(reqs[0].id.as_str()));
    assert_eq!(a1.n, 1);
    assert_eq!(a1.target.name, "pi");
    assert_eq!(a1.status, "failed");
    assert_eq!(a1.took_over_by.as_deref(), Some("claude"));
    assert_eq!(a2.n, 2);
    assert_eq!(a2.target.name, "claude");
    assert_eq!(a2.status, "ok");
    assert_eq!(a2.took_over_by, None);
}

#[tokio::test]
async fn agent_start_failure_records_attempt_without_sent_or_received_and_redacts_message() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.profiles.get_mut("test").unwrap().allowed_agents = vec!["pi".to_string(), "claude".to_string()];
    cfg.profiles.get_mut("test").unwrap().default_agent = Some("pi".to_string());
    cfg.agents
        .insert("pi".to_string(), gateway::config::AgentConfig::default());
    cfg.validate().unwrap();

    let start_secret = "sk-ant-startfail0123456789abcdef";
    let pi_fake = FakeAdapter::builder()
        .kind(AgentKind::Pi)
        .start_failure_message(format!("401 unauthorized key {start_secret}"))
        .build();
    let claude_fake = FakeAdapter::builder().kind(AgentKind::Claude).build();
    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(FakeAdapter::default()));
    adapters.insert(AgentKind::Pi, Arc::new(pi_fake));
    adapters.insert(AgentKind::Claude, Arc::new(claude_fake));

    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let traffic = TrafficLog::start(&data.join("traffic"), &cfg.dashboard);
    let app = gateway::api::router_with_traffic(
        cfg,
        supervisor,
        conversations,
        Arc::new(FakeAdapter::default()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let srv = Srv {
        base: format!("http://127.0.0.1:{port}"),
        data,
        traffic: TrafficLog::disabled(),
        _guard: ServerGuard::new(tx, temp),
    };

    let r = srv
        .post_json(
            "/v1/chat/completions",
            "start-fail-conv",
            json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(r.status(), 200);
    let _ = r.text().await;

    let reqs = srv.wait_records(1).await;
    let atts = srv.wait_attempts(2).await;
    assert!(!srv.raw_traffic_bytes().contains(start_secret));

    let a1 = &atts[0];
    assert_eq!(a1.parent.as_deref(), Some(reqs[0].id.as_str()));
    assert_eq!(a1.n, 1);
    assert_eq!(a1.target.name, "pi");
    assert_eq!(a1.status, "failed");
    assert_eq!(a1.failure.as_deref(), Some("auth"));
    assert!(a1.message.as_deref().unwrap().contains("[redacted]"));
    assert!(a1.sent.is_none(), "start failure must have no sent");
    assert!(a1.received.is_none(), "start failure must have no received");
    assert_eq!(a1.took_over_by.as_deref(), Some("claude"));

    let a2 = &atts[1];
    assert_eq!(a2.n, 2);
    assert_eq!(a2.target.name, "claude");
    assert_eq!(a2.status, "ok");
}

#[tokio::test]
async fn agent_disconnect_records_cancelled_attempt_and_live_attempts_clears() {
    let gate = GateAdapter::default();
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.dashboard.enabled = true;
    cfg.validate().unwrap();

    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(gate.clone()));
    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let app = gateway::api::router_with_conversations(cfg, supervisor, conversations, Arc::new(gate.clone()));
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let srv = Srv {
        base: format!("http://127.0.0.1:{port}"),
        data,
        traffic: TrafficLog::disabled(),
        _guard: ServerGuard::new(tx, temp),
    };

    let mut resp = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", srv.base))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "cancel-attempt-conv")
        .json(&json!({"model": "orion", "stream": true, "messages": [{"role": "user", "content": "#hold"}]}))
        .send()
        .await
        .unwrap();

    let _ = read_stream_until(&mut resp, "holding", WAIT).await;
    drop(resp);
    gate.release();

    let reqs = srv.wait_records(1).await;
    let atts = srv.wait_attempts(1).await;
    assert_eq!(reqs[0].status, "cancelled");
    assert_eq!(atts[0].parent.as_deref(), Some(reqs[0].id.as_str()));
    assert_eq!(atts[0].status, "cancelled");
}

#[tokio::test]
async fn agent_attempt_caps_oversize_stream_at_512kb_without_half_cut_secrets() {
    // Emit >600 KB in chunks with a canary secret straddling the 512 KB stream buffer mark.
    let boundary_secret = "sk-ant-boundarycanary0123456789abcdef";
    let pad = "a".repeat(512 * 1024 - 16);
    let tail = "b".repeat(100 * 1024);
    let adapter = Arc::new(SplitReplyAdapter {
        kind: AgentKind::Fake,
        chunks: vec![pad, format!(" {boundary_secret} "), tail],
        tool_activity: None,
    });

    let s = spawn_agent_srv(
        adapter,
        true,
        |c| {
            c.profiles.get_mut("test").unwrap().allowed_agents = vec!["fake".to_string()];
            c.profiles.get_mut("test").unwrap().default_agent = Some("fake".to_string());
        },
        None,
    )
    .await;
    let r = s
        .post_json(
            "/v1/chat/completions",
            "cap-512k-conv",
            json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "big"}]}),
        )
        .await;
    assert_eq!(r.status(), 200);
    let _ = r.text().await;

    let atts = s.wait_attempts(1).await;
    let att = &atts[0];
    assert!(att.truncated, "expected truncated=true for >600 KB reply");
    let line_len = serde_json::to_vec(att).unwrap().len() + 1;
    assert!(
        line_len <= MAX_ATTEMPT_RECORD_BYTES,
        "attempt line exceeded 512 KB: {line_len}"
    );
    let _ = s.wait_records(1).await;
    let raw = s.raw_traffic_bytes();
    assert!(
        !raw.contains("boundarycanary"),
        "half-cut or unredacted boundary secret leaked"
    );
}

#[test]
fn mixed_jsonl_compatibility_retention_and_traffic_clear() {
    let dir = tempfile::tempdir().unwrap();
    let traffic_dir = dir.path().join("traffic");
    fs::create_dir_all(&traffic_dir).unwrap();

    let req1 = TrafficRecord {
        id: "tr_000000000000000000000001".to_string(),
        ts: "2026-12-17T12:00:00.000Z".to_string(),
        profile: "test".to_string(),
        conversation: None,
        model: Some("orion".to_string()),
        answered_by: Some("agent/fake".to_string()),
        status: "ok".to_string(),
        http_status: Some(200),
        duration_ms: 10,
        stream: false,
        usage: None,
        finish_reason: Some("stop".to_string()),
        tool_calls: Vec::new(),
        request: Some(json!({"msg": "a".repeat(500)})),
        reply: Some(json!({"ok": true})),
        error: None,
        truncated: false,
    };
    let att1 = AttemptRecord {
        kind: "attempt".to_string(),
        id: "at_000000000000000000000001".to_string(),
        parent: Some(req1.id.clone()),
        ts: "2026-12-17T12:00:00.000Z".to_string(),
        n: 1,
        target: gateway::traffic::AttemptTarget {
            tier: "agent".to_string(),
            name: "fake".to_string(),
            model: Some("orion".to_string()),
        },
        status: "ok".to_string(),
        failure: None,
        message: None,
        took_over_by: None,
        first_byte_ms: Some(1),
        duration_ms: 9,
        sent: None,
        received: None,
        usage: None,
        finish_reason: Some("stop".to_string()),
        truncated: false,
        refusal_line: false,
        effort: None,
        effort_from: None,
        effort_asked: None,
        effort_in_id: None,
    };
    let req2 = TrafficRecord {
        id: "tr_000000000000000000000002".to_string(),
        ..req1.clone()
    };

    let att1_line = serde_json::to_string(&att1).unwrap();
    // An older v0.14.x binary rejects an attempt line as a client record.
    assert!(
        serde_json::from_str::<TrafficRecord>(&att1_line).is_err(),
        "attempt line must not parse as TrafficRecord"
    );

    let day_file = traffic_dir.join("2026-12-17.jsonl");
    let content = format!(
        "{}\n{att1_line}\n{{\"kind\":\"future_v2\",\"id\":\"fu_1\"}}\n{}\n",
        serde_json::to_string(&req1).unwrap(),
        serde_json::to_string(&req2).unwrap(),
    );
    fs::write(&day_file, content).unwrap();

    assert_eq!(read_traffic_records(&day_file).unwrap().len(), 2);
    assert_eq!(read_attempt_records(&day_file).unwrap().len(), 1);
    let lines = read_traffic_lines(&day_file).unwrap();
    assert_eq!(lines.len(), 3);
    assert!(matches!(lines[0], TrafficLine::Request(_)));
    assert!(matches!(lines[1], TrafficLine::Attempt(_)));
    assert!(matches!(lines[2], TrafficLine::Request(_)));

    // Retention trims oldest lines across both kinds.
    let today = gateway::traffic::utc_days(UNIX_EPOCH + Duration::from_secs(BASE_SECS));
    let remaining = enforce_retention(&traffic_dir, today, 3, 1200);
    assert!(remaining <= 1200);
    assert_eq!(read_traffic_records(&day_file).unwrap().len(), 1);

    // `gateway traffic clear` removes the mixed file (including attempts).
    let cfg_path = dir.path().join("gateway.toml");
    fs::write(&cfg_path, "").unwrap();
    Command::cargo_bin("gateway")
        .unwrap()
        .args([
            "traffic",
            "clear",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            dir.path().to_str().unwrap(),
        ])
        .assert()
        .success();
    assert!(!day_file.exists());
    assert_eq!(clear_traffic_dir(&traffic_dir).unwrap().deleted_files, 0);
}

#[tokio::test]
async fn live_attempts_shows_running_agent_attempt_with_bytes_and_clears_on_finish() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let gate = GateAdapter::default();
    let cfg = base_config(0, true);
    let supervisor = gateway::supervisor::Supervisor::new(cfg.server.clone(), Arc::new(gate.clone()));
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor, data.clone());
    let traffic = TrafficLog::start(&data.join("traffic"), &cfg.dashboard);
    let live_attempts = Arc::new(gateway::dashboard::live::LiveAttempts::default());

    let req = gateway::conversations::TurnRequest {
        key: keying::ConversationKey {
            profile: "test".to_string(),
            key: "header:live-att-conv".to_string(),
        },
        profile_name: "test".to_string(),
        profile: Arc::new(cfg.profiles["test"].clone()),
        policy: PolicyLevel::All,
        model: "orion".to_string(),
        agent_override: None,
        raw_request: json!({"model": "orion", "messages": [{"role": "user", "content": "#hold"}]}),
        messages: vec![json!({"role": "user", "content": "#hold"})],
        stream: false,
        include_usage: false,
    };
    let capture = gateway::conversations::TurnCapture {
        agent_slot: None,
        traffic: traffic.clone(),
        secrets: gateway::secret::SecretVault::new(),
        parent_id: Some("tr_111122223333444455556666".to_string()),
        live_attempts: Some(live_attempts.clone()),
    };
    let (_cancel_tx, cancel_rx) = oneshot::channel();
    let handle = tokio::spawn({
        let conversations = conversations.clone();
        async move {
            conversations
                .submit_turn_with_capture(req, cancel_rx, capture)
                .await
        }
    });

    wait_until("live attempt streaming holding bytes", WAIT, || {
        live_attempts
            .snapshot()
            .first()
            .is_some_and(|a| a.streaming && a.bytes >= "holding".len() as u64)
    })
    .await;

    let snap = live_attempts.snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].parent.as_deref(), Some("tr_111122223333444455556666"));
    assert_eq!(snap[0].n, 1);
    assert_eq!(snap[0].tier, "agent");
    assert_eq!(snap[0].name, "fake");
    assert_eq!(snap[0].model.as_deref(), Some("orion"));

    gate.release();
    let res = handle.await.unwrap();
    assert!(res.is_ok());
    assert!(live_attempts.is_empty(), "live attempts must clear on completion");

    let traffic_dir = data.join("traffic");
    let mut atts = Vec::new();
    wait_until("attempt written after live completion", WAIT, || {
        atts.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    atts.extend(read_attempt_records(&e.path()).unwrap_or_default());
                }
            }
        }
        atts.len() == 1
    })
    .await;
    assert_eq!(atts[0].status, "ok");
    assert_eq!(atts[0].parent.as_deref(), Some("tr_111122223333444455556666"));
}

// ---------------------------------------------------------------------------------------------
// #036 S2: Passthrough, chain, subscription, and unhealthy-skip attempt capture
// ---------------------------------------------------------------------------------------------

async fn wait_for_attempts(traffic_dir: &Path, count: usize) -> Vec<AttemptRecord> {
    let mut atts = Vec::new();
    wait_until("attempt records written", WAIT, || {
        atts.clear();
        if let Ok(entries) = fs::read_dir(traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    atts.extend(read_attempt_records(&e.path()).unwrap_or_default());
                }
            }
        }
        atts.len() >= count
    })
    .await;
    atts
}

async fn wait_for_client_records(traffic_dir: &Path, count: usize) -> Vec<TrafficRecord> {
    let mut recs = Vec::new();
    wait_until("client records written", WAIT, || {
        recs.clear();
        if let Ok(entries) = fs::read_dir(traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() >= count
    })
    .await;
    recs
}

#[tokio::test]
async fn passthrough_chain_retries_cooldown_headers_query_and_truncation_capture() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();
    let dotenv_path = dir.path().join("keys.env");
    let key1_canary = "canary-pass-key-one-111122223333";
    let key2_canary = "canary-pass-key-two-444455556666";
    let query_canary = "query-secret-canary-777788889999";
    let split_secret_a = "sk-split";
    let split_secret_b = "canarytoken9876543210";
    let full_split_secret = format!("{split_secret_a}{split_secret_b}");
    fs::write(
        &dotenv_path,
        format!("KEY_ONE={key1_canary}\nKEY_TWO={key2_canary}\n"),
    )
    .unwrap();

    let hold_notify = Arc::new(tokio::sync::Notify::new());
    let hold_notify_c = hold_notify.clone();
    let rot_calls = Arc::new(AtomicUsize::new(0));
    let rot_calls_c = rot_calls.clone();

    let mock_upstream = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let rot_calls = rot_calls_c.clone();
            let hold_notify = hold_notify_c.clone();
            async move {
                let model = body["model"].as_str().unwrap_or("");
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if model == "rate-limited" {
                    return (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("x-upstream-secret", "header-secret-never-stored")],
                        Json(json!({"error": {"message": format!("rate limited key={key1_canary}")}})),
                    )
                        .into_response();
                }
                if model == "rot-model" {
                    let n = rot_calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 || auth.contains(key1_canary) {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": {"message": "bad key"}})),
                        )
                            .into_response();
                    }
                    return (
                        StatusCode::OK,
                        [("x-custom-resp", "resp-secret-never-stored")],
                        Json(json!({
                            "id": "up_rot_ok",
                            "object": "chat.completion",
                            "created": 1,
                            "model": "rot-model",
                            "choices": [{"index": 0, "message": {"role": "assistant", "content": format!("rotated ok {key2_canary}")}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
                        })),
                    )
                        .into_response();
                }
                if model == "disconnect-model" {
                    let first = Ok::<_, std::io::Error>(bytes::Bytes::from(
                        "data: {\"id\":\"dc1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"disconnect-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"partial \"}}]}\n\n",
                    ));
                    let s = stream::once(async move { first }).chain(stream::once(async move {
                        hold_notify.notified().await;
                        Ok::<_, std::io::Error>(bytes::Bytes::from("data: {\"choices\":[{\"delta\":{\"content\":\"tail\"}}]}\n\n"))
                    }));
                    return (
                        StatusCode::OK,
                        [("content-type", "text/event-stream; charset=utf-8")],
                        Body::from_stream(s),
                    )
                        .into_response();
                }
                if model == "huge-model" {
                    let big = "Z".repeat(600 * 1024);
                    let chunks = vec![
                        Ok::<_, std::io::Error>(bytes::Bytes::from(format!(
                            "data: {{\"id\":\"big1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"huge-model\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"content\":\"{big}\"}},\"finish_reason\":\"stop\"}}]}}\n\n"
                        ))),
                        Ok(bytes::Bytes::from("data: [DONE]\n\n")),
                    ];
                    return (
                        StatusCode::OK,
                        [("content-type", "text/event-stream; charset=utf-8")],
                        Body::from_stream(stream::iter(chunks)),
                    )
                        .into_response();
                }
                if body["stream"].as_bool() == Some(true) {
                    let chunks = vec![
                        Ok::<_, std::io::Error>(bytes::Bytes::from(format!(
                            "data: {{\"id\":\"sp1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"content\":\"tok {split_secret_a}\"}}}}]}}\n\n"
                        ))),
                        Ok(bytes::Bytes::from(format!(
                            "data: {{\"id\":\"sp1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{split_secret_b} end\"}}}}]}}\n\n"
                        ))),
                        Ok(bytes::Bytes::from(
                            "data: {\"id\":\"sp1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"ok-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2,\"total_tokens\":6}}\n\n",
                        )),
                        Ok(bytes::Bytes::from("data: [DONE]\n\n")),
                    ];
                    return (
                        StatusCode::OK,
                        [
                            ("content-type", "text/event-stream; charset=utf-8"),
                            ("x-secret-resp-hdr", "resp-header-secret-999"),
                        ],
                        Body::from_stream(stream::iter(chunks)),
                    )
                        .into_response();
                }
                (
                    StatusCode::OK,
                    [("x-fallback-hdr", "val-not-stored")],
                    Json(json!({
                        "id": "up_ok",
                        "object": "chat.completion",
                        "created": 1,
                        "model": model,
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "chain fallback ok"}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8}
                    })),
                )
                    .into_response()
            }
        }),
    );
    let (up_base, _up_stop) = spawn_mock_server(mock_upstream).await;

    // Failing Anthropic subscription for mixed chain test
    let mock_sub = Router::new()
        .route(
            "/v1/models",
            get(|| async { Json(json!({"data": [{"id": "claude-sonnet-5-5"}]})) }),
        )
        .route(
            "/v1/messages",
            post(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error": {"type": "api_error", "message": "sub busy"}})),
                )
                    .into_response()
            }),
        );
    let (sub_base, _sub_stop) = spawn_mock_server(mock_sub).await;
    let store = TokenStore::new(&data, "anth").with_folder_access(Arc::new(NoopFolderAccess));
    store
        .save_login(OAuthTokenState {
            access: Secret::new("sub-tok-canary-00112233"),
            refresh: Secret::new("sub-ref-canary-44556677"),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();
    let sub_provider = AnthropicSubscription::with_store_and_endpoints(
        store,
        AnthropicEndpoints {
            messages_url: format!("{sub_base}/v1/messages?beta=true"),
            models_url: format!("{sub_base}/v1/models"),
            token_url: format!("{sub_base}/v1/oauth/token"),
            ..AnthropicEndpoints::default()
        },
    );
    let mut subs = SubscriptionRegistry::new();
    subs.insert("anth", Arc::new(sub_provider));
    let subs = Arc::new(subs);

    let clock_now = Arc::new(Mutex::new(Instant::now()));
    let clock_c = clock_now.clone();
    let opts = PassthroughOptions {
        clock: Arc::new(move || *clock_c.lock().unwrap()),
        ..PassthroughOptions::default()
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "up1".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: vec![format!("dotenv:{}#KEY_ONE", dotenv_path.display())],
            models: Some(vec![
                "rate-limited".to_string(),
                "ok-model".to_string(),
                "disconnect-model".to_string(),
                "huge-model".to_string(),
            ]),
        },
    );
    cfg.models.insert(
        "up-rot".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: vec![
                format!("dotenv:{}#KEY_ONE", dotenv_path.display()),
                format!("dotenv:{}#KEY_TWO", dotenv_path.display()),
            ],
            models: Some(vec!["rot-model".to_string()]),
        },
    );
    cfg.models.insert(
        "up2".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: vec![format!("dotenv:{}#KEY_TWO", dotenv_path.display())],
            models: Some(vec!["ok-model".to_string()]),
        },
    );
    cfg.subscriptions.insert(
        "anth".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Omit,
        },
    );
    cfg.chains.insert(
        "mix".to_string(),
        ChainConfig {
            models: vec![
                "up1/rate-limited".to_string(),
                "anth/claude-sonnet-5-5".to_string(),
                "up2/ok-model".to_string(),
            ],
            cooldown_seconds: 60,
        },
    );
    {
        let p = cfg.profiles.get_mut("test").unwrap();
        p.models = vec![
            "up1/*".to_string(),
            "up-rot/*".to_string(),
            "up2/*".to_string(),
            "mix".to_string(),
        ];
        p.subscriptions = vec!["anth/*".to_string()];
    }
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 128,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        opts,
        subs,
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);
    let client = reqwest::Client::new();

    // A) Direct streaming passthrough with system + developer placeholders and split-chunk secret.
    let r_pass = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-pass")
        .json(&json!({
            "model": "up1/ok-model",
            "stream": true,
            "messages": [
                {"role": "system", "content": format!("top secret system prompt {query_canary}")},
                {"role": "developer", "content": "developer prompt hidden"},
                {"role": "user", "content": "say hi"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_pass.status(), 200);
    let _ = r_pass.text().await.unwrap();

    // B) Key rotation retry on 401 -> 200.
    let r_rot = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-rot")
        .json(&json!({
            "model": "up-rot/rot-model",
            "stream": false,
            "messages": [{"role": "user", "content": "rotate"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_rot.status(), 200);
    let _ = r_rot.text().await.unwrap();

    // C) Chain req 1: up1 (429 -> sets cooldown) -> anth (503) -> up2 (200 ok).
    let r_c1 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-chain-1")
        .json(&json!({
            "model": "mix",
            "stream": false,
            "messages": [{"role": "user", "content": "try chain 1"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_c1.status(), 200);
    let _ = r_c1.text().await.unwrap();

    // D) Chain req 2 within cooldown: up1 is skipped(cooldown), anth (503), up2 (200).
    let r_c2 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-chain-2")
        .json(&json!({
            "model": "mix",
            "stream": false,
            "messages": [{"role": "user", "content": "try chain 2"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_c2.status(), 200);
    let _ = r_c2.text().await.unwrap();

    // E) Large >512 KB streaming passthrough truncates attempt record cleanly.
    let r_huge = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-huge")
        .json(&json!({
            "model": "up1/huge-model",
            "stream": true,
            "messages": [{"role": "user", "content": "big"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_huge.status(), 200);
    let _ = r_huge.text().await.unwrap();

    // F) Client disconnect mid-stream on passthrough emits cancelled attempt.
    let mut r_dc = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-dc")
        .json(&json!({
            "model": "up1/disconnect-model",
            "stream": true,
            "messages": [{"role": "user", "content": "dc"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_dc.status(), 200);
    let first = r_dc.chunk().await.unwrap().unwrap();
    assert!(std::str::from_utf8(&first).unwrap().contains("partial"));
    drop(r_dc);
    hold_notify.notify_waiters();

    // Expect 1 + 2 + 3 + 3 + 1 + 1 = 11 attempt records and 6 client records.
    let traffic_dir = data.join("traffic");
    let atts = wait_for_attempts(&traffic_dir, 11).await;
    let client_recs = wait_for_client_records(&traffic_dir, 6).await;
    assert_eq!(client_recs.len(), 6);

    let parent_of = |conv: &str| {
        let h = keying::sha256_hex(format!("header:{conv}").as_bytes())[..16].to_string();
        client_recs
            .iter()
            .find(|r| r.conversation.as_deref() == Some(h.as_str()))
            .expect("client rec")
            .id
            .clone()
    };

    // Check A: direct passthrough.
    let pass_att = atts
        .iter()
        .find(|a| a.parent.as_deref() == Some(parent_of("s2-pass").as_str()))
        .expect("pass attempt");
    assert_eq!(pass_att.n, 1);
    assert_eq!(pass_att.target.tier, "passthrough");
    assert_eq!(pass_att.target.name, "up1");
    assert_eq!(pass_att.target.model.as_deref(), Some("ok-model"));
    assert_eq!(pass_att.status, "ok");
    let sent = pass_att.sent.as_ref().unwrap();
    assert!(!sent["url"].as_str().unwrap().contains('?'));
    let sent_hdrs: Vec<&str> = sent["headers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(sent_hdrs.contains(&"authorization"));
    let sys_msg = sent["body"]["messages"][0]["content"].as_str().unwrap();
    let dev_msg = sent["body"]["messages"][1]["content"].as_str().unwrap();
    assert!(sys_msg.starts_with("[system prompt,"));
    assert!(dev_msg.starts_with("[system prompt,"));
    assert!(!sys_msg.contains(query_canary));
    let recv = pass_att.received.as_ref().unwrap();
    assert_eq!(recv["http_status"], 200);
    assert_eq!(
        recv["content_type"].as_str().unwrap(),
        "text/event-stream; charset=utf-8"
    );
    let recv_hdrs: Vec<&str> = recv["headers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(recv_hdrs.contains(&"x-secret-resp-hdr"));

    // Check B: key rotation retry.
    let mut rot_atts: Vec<&AttemptRecord> = atts
        .iter()
        .filter(|a| a.parent.as_deref() == Some(parent_of("s2-rot").as_str()))
        .collect();
    rot_atts.sort_by_key(|a| a.n);
    assert_eq!(rot_atts.len(), 2);
    assert_eq!(rot_atts[0].n, 1);
    assert_eq!(rot_atts[0].status, "failed");
    assert_eq!(rot_atts[0].failure.as_deref(), Some("auth"));
    assert_eq!(rot_atts[0].took_over_by.as_deref(), Some("up-rot"));
    assert_eq!(rot_atts[1].n, 2);
    assert_eq!(rot_atts[1].status, "ok");

    // Check C: mixed chain fallback (passthrough -> subscription -> passthrough).
    let mut c1_atts: Vec<&AttemptRecord> = atts
        .iter()
        .filter(|a| a.parent.as_deref() == Some(parent_of("s2-chain-1").as_str()))
        .collect();
    c1_atts.sort_by_key(|a| a.n);
    assert_eq!(c1_atts.len(), 3);
    assert_eq!(c1_atts[0].n, 1);
    assert_eq!(c1_atts[0].target.name, "up1");
    assert_eq!(c1_atts[0].status, "failed");
    assert_eq!(c1_atts[0].failure.as_deref(), Some("rate_limit"));
    assert_eq!(c1_atts[0].took_over_by.as_deref(), Some("anth"));
    assert_eq!(c1_atts[1].n, 2);
    assert_eq!(c1_atts[1].target.tier, "subscription");
    assert_eq!(c1_atts[1].target.name, "anth");
    assert_eq!(c1_atts[1].status, "failed");
    assert_eq!(c1_atts[1].failure.as_deref(), Some("provider_error"));
    assert_eq!(c1_atts[1].took_over_by.as_deref(), Some("up2"));
    assert!(
        !c1_atts[1].sent.as_ref().unwrap()["url"]
            .as_str()
            .unwrap()
            .contains('?')
    );
    assert_eq!(c1_atts[2].n, 3);
    assert_eq!(c1_atts[2].target.name, "up2");
    assert_eq!(c1_atts[2].status, "ok");

    // Check D: cooldown skipped attempt.
    let mut c2_atts: Vec<&AttemptRecord> = atts
        .iter()
        .filter(|a| a.parent.as_deref() == Some(parent_of("s2-chain-2").as_str()))
        .collect();
    c2_atts.sort_by_key(|a| a.n);
    assert_eq!(c2_atts.len(), 3);
    assert_eq!(c2_atts[0].n, 1);
    assert_eq!(c2_atts[0].target.name, "up1");
    assert_eq!(c2_atts[0].status, "skipped");
    assert_eq!(c2_atts[0].failure.as_deref(), Some("cooldown"));
    assert!(c2_atts[0].sent.is_none());
    assert!(c2_atts[0].received.is_none());
    assert_eq!(c2_atts[1].n, 2);
    assert_eq!(c2_atts[2].n, 3);

    // Check E: 512 KB cap sets truncated = true and keeps line size well below MAX_ATTEMPT_RECORD_BYTES + header slack.
    let huge_att = atts
        .iter()
        .find(|a| a.parent.as_deref() == Some(parent_of("s2-huge").as_str()))
        .expect("huge attempt");
    assert!(huge_att.truncated);
    assert!(serde_json::to_string(huge_att).unwrap().len() <= MAX_ATTEMPT_RECORD_BYTES + 16 * 1024);

    // Check F: disconnect records cancelled.
    let dc_att = atts
        .iter()
        .find(|a| a.parent.as_deref() == Some(parent_of("s2-dc").as_str()))
        .expect("disconnect attempt");
    assert_eq!(dc_att.status, "cancelled");
    assert_eq!(dc_att.failure, None);
    assert_eq!(dc_att.message.as_deref(), Some("client disconnected"));

    // No keys or header secret values anywhere on disk; system prompt text never in attempt records.
    let mut disk_all = String::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        disk_all.push_str(&fs::read_to_string(e.path()).unwrap());
    }
    let atts_json = serde_json::to_string(&atts).unwrap();
    for forbidden in [
        key1_canary,
        key2_canary,
        full_split_secret.as_str(),
        "sub-tok-canary-00112233",
        "sub-ref-canary-44556677",
        "header-secret-never-stored",
        "resp-secret-never-stored",
        "resp-header-secret-999",
        "val-not-stored",
    ] {
        assert!(!disk_all.contains(forbidden), "leaked {forbidden:?} on disk");
    }
    for sys_secret in [
        query_canary,
        "top secret system prompt",
        "developer prompt hidden",
    ] {
        assert!(
            !atts_json.contains(sys_secret),
            "system prompt text leaked in attempts: {sys_secret:?}"
        );
    }
}

#[tokio::test]
async fn subscription_anthropic_and_antigravity_attempts_capture_system_placeholders_and_no_tokens() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();

    let anth_access = "ya29.anth-access-canary-0001";
    let anth_refresh = "1//anth-refresh-canary-0002";
    let anth_rotated = "ya29.anth-rotated-canary-0003";
    let ag_access = "ya29.ag-access-canary-0004";
    let ag_refresh = "1//ag-refresh-canary-0005";

    let anth_calls = Arc::new(AtomicUsize::new(0));
    let anth_calls_c = anth_calls.clone();
    let mock_anth = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"data": [{"id": "claude-sonnet-5-5", "max_tokens": 64000}]}))
            }),
        )
        .route(
            "/v1/oauth/token",
            post(move || async move {
                Json(json!({
                    "access_token": anth_rotated,
                    "refresh_token": "1//anth-new-refresh-0006",
                    "expires_in": 3600
                }))
            }),
        )
        .route(
            "/v1/messages",
            post(move || {
                let anth_calls = anth_calls_c.clone();
                async move {
                    let n = anth_calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": {"type": "authentication_error", "message": "expired"}})),
                        )
                            .into_response();
                    }
                    let events = [
                        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s2\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"usage\":{\"input_tokens\":8,\"output_tokens\":0}}}\n\n",
                        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"anth stream ok\"}}\n\n",
                        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":4}}\n\n",
                        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                    ];
                    let body = events.concat();
                    (
                        StatusCode::OK,
                        [
                            ("content-type", "text/event-stream; charset=utf-8"),
                            ("x-anth-secret", "anth-resp-val-hidden"),
                        ],
                        Body::from(body),
                    )
                        .into_response()
                }
            }),
        );
    let (anth_base, _anth_stop) = spawn_mock_server(mock_anth).await;

    let mock_ag = Router::new().route(
        "/v1internal:streamGenerateContent",
        post(|| async move {
            let ev = format!(
                "data: {}\n\n",
                json!({
                    "response": {
                        "candidates": [{
                            "content": {"role": "model", "parts": [{"text": "ag reply ok"}]},
                            "finishReason": "STOP"
                        }],
                        "usageMetadata": {"promptTokenCount": 6, "candidatesTokenCount": 3, "totalTokenCount": 9},
                        "modelVersion": "gemini-3-flash",
                        "responseId": "ag_1"
                    }
                })
            );
            (
                StatusCode::OK,
                [
                    ("content-type", "text/event-stream"),
                    ("x-ag-secret", "ag-resp-val-hidden"),
                ],
                Body::from(ev),
            )
                .into_response()
        }),
    );
    let (ag_base, _ag_stop) = spawn_mock_server(mock_ag).await;

    let anth_store = TokenStore::new(&data, "anth").with_folder_access(Arc::new(NoopFolderAccess));
    anth_store
        .save_login(OAuthTokenState {
            access: Secret::new(anth_access),
            refresh: Secret::new(anth_refresh),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();
    let anth_sub = AnthropicSubscription::with_store_and_endpoints(
        anth_store,
        AnthropicEndpoints {
            token_url: format!("{anth_base}/v1/oauth/token"),
            messages_url: format!("{anth_base}/v1/messages?api_key=leak-anth-query"),
            models_url: format!("{anth_base}/v1/models"),
            ..AnthropicEndpoints::default()
        },
    );

    let ag_store = TokenStore::new(&data, "ag").with_folder_access(Arc::new(NoopFolderAccess));
    ag_store
        .save_login(OAuthTokenState {
            access: Secret::new(ag_access),
            refresh: Secret::new(ag_refresh),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: Some("proj-ag-test".to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .unwrap();
    let ag_sub = AntigravitySubscription::with_store_and_endpoints(
        ag_store,
        AntigravityEndpoints {
            token_url: format!("{ag_base}/oauth/token"),
            base_urls: vec![ag_base.clone()],
            ..AntigravityEndpoints::default()
        },
    );

    let mut subs = SubscriptionRegistry::new();
    subs.insert("anth", Arc::new(anth_sub));
    subs.insert("ag", Arc::new(ag_sub));
    let subs = Arc::new(subs);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.subscriptions.insert(
        "anth".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Omit,
        },
    );
    cfg.subscriptions.insert(
        "ag".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: Some(vec!["gemini-3-flash".to_string()]),
            thinking: ThinkingOutputMode::Omit,
        },
    );
    cfg.profiles.get_mut("test").unwrap().subscriptions = vec!["anth/*".to_string(), "ag/*".to_string()];
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 128,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        subs,
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);
    let client = reqwest::Client::new();

    // 1) Anthropic streaming request (401 -> refresh -> 200).
    let r_anth = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-anth")
        .json(&json!({
            "model": "anth/claude-sonnet-5-5",
            "stream": true,
            "messages": [
                {"role": "system", "content": "secret anth sys prompt"},
                {"role": "user", "content": "hi anth"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_anth.status(), 200);
    let _ = r_anth.text().await.unwrap();

    // 2) Antigravity streaming and non-streaming requests.
    let r_ag_stream = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-ag-stream")
        .json(&json!({
            "model": "ag/gemini-3-flash",
            "stream": true,
            "messages": [
                {"role": "system", "content": "secret ag sys prompt 1"},
                {"role": "user", "content": "hi ag stream"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ag_stream.status(), 200);
    let _ = r_ag_stream.text().await.unwrap();

    let r_ag_once = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-ag-once")
        .json(&json!({
            "model": "ag/gemini-3-flash",
            "stream": false,
            "messages": [
                {"role": "developer", "content": "secret ag dev prompt 2"},
                {"role": "user", "content": "hi ag once"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ag_once.status(), 200);
    let _ = r_ag_once.text().await.unwrap();

    let traffic_dir = data.join("traffic");
    let atts = wait_for_attempts(&traffic_dir, 4).await;
    let _ = wait_for_client_records(&traffic_dir, 3).await;

    let mut anth_atts: Vec<&AttemptRecord> = atts.iter().filter(|a| a.target.name == "anth").collect();
    anth_atts.sort_by_key(|a| a.n);
    assert_eq!(anth_atts.len(), 2);
    assert_eq!(anth_atts[0].status, "failed");
    assert_eq!(anth_atts[0].failure.as_deref(), Some("auth"));
    assert_eq!(anth_atts[0].took_over_by.as_deref(), Some("anth"));
    assert_eq!(anth_atts[1].status, "ok");
    let anth_sent = anth_atts[1].sent.as_ref().unwrap();
    assert!(!anth_sent["url"].as_str().unwrap().contains('?'));
    let anth_sys = anth_sent["body"]["system"][0]["text"]
        .as_str()
        .or_else(|| anth_sent["body"]["system"].as_str())
        .expect("anth system placeholder");
    assert!(anth_sys.starts_with("[system prompt,"));
    assert!(!anth_sys.contains("secret anth sys prompt"));

    let ag_atts: Vec<&AttemptRecord> = atts.iter().filter(|a| a.target.name == "ag").collect();
    assert_eq!(ag_atts.len(), 2);
    for a in &ag_atts {
        assert_eq!(a.status, "ok");
        let sent = a.sent.as_ref().unwrap();
        let url = sent["url"].as_str().unwrap();
        assert!(url.ends_with("/v1internal:streamGenerateContent"));
        assert!(!url.contains("alt=sse"));
        let sys = sent["body"]["request"]["systemInstruction"]["parts"][0]["text"]
            .as_str()
            .or_else(|| sent["body"]["request"]["systemInstruction"].as_str())
            .expect("ag systemInstruction placeholder");
        assert!(sys.starts_with("[system prompt,"));
        assert!(!sys.contains("secret ag"));
        assert!(
            a.received.as_ref().unwrap()["body"]["choices"][0]["message"]["content"]
                .as_str()
                .unwrap()
                .contains("ag reply ok")
        );
    }

    let mut disk_all = String::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        disk_all.push_str(&fs::read_to_string(e.path()).unwrap());
    }
    let atts_json = serde_json::to_string(&atts).unwrap();
    for forbidden in [
        anth_access,
        anth_refresh,
        anth_rotated,
        "1//anth-new-refresh-0006",
        ag_access,
        ag_refresh,
        "leak-anth-query",
        "anth-resp-val-hidden",
        "ag-resp-val-hidden",
    ] {
        assert!(!disk_all.contains(forbidden), "leaked secret {forbidden:?}");
    }
    for sys_secret in [
        "secret anth sys prompt",
        "secret ag sys prompt 1",
        "secret ag dev prompt 2",
    ] {
        assert!(
            !atts_json.contains(sys_secret),
            "raw system prompt leaked into attempt record: {sys_secret:?}"
        );
    }
}

#[tokio::test]
async fn agent_health_cache_emits_skipped_unhealthy_attempt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.gateway.agent_cooldown = false;
    cfg.agents
        .insert("agy".to_string(), gateway::config::AgentConfig::default());
    {
        let p = cfg.profiles.get_mut("test").unwrap();
        p.allowed_agents = vec!["claude".to_string(), "agy".to_string()];
        p.default_agent = Some("claude".to_string());
    }
    cfg.validate().unwrap();

    // Claude fails start so Supervisor marks HealthCache::claude unhealthy -> escalates to agy.
    let claude = Arc::new(
        FakeAdapter::builder()
            .kind(AgentKind::Claude)
            .start_failure_message("claude down")
            .build(),
    );
    let agy = Arc::new(FakeAdapter::builder().kind(AgentKind::Agy).build());
    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Claude, claude);
    adapters.insert(AgentKind::Agy, agy);

    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let traffic = TrafficLog::start(&data.join("traffic"), &cfg.dashboard);
    let app = gateway::api::router_with_traffic(
        cfg,
        supervisor,
        conversations,
        Arc::new(FakeAdapter::default()),
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);
    let client = reqwest::Client::new();

    // Turn 1 triggers claude start failure -> marks HealthCache unhealthy -> escalates to agy.
    let r1 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-health-1")
        .json(&json!({
            "model": "orion",
            "stream": false,
            "messages": [{"role": "user", "content": "turn 1"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await.unwrap();

    // Turn 2 on a fresh conversation sees claude already unhealthy in HealthCache -> skips claude.
    let r2 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-health-2")
        .json(&json!({
            "model": "orion",
            "stream": false,
            "messages": [{"role": "user", "content": "turn 2"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await.unwrap();

    let traffic_dir = data.join("traffic");
    let atts = wait_for_attempts(&traffic_dir, 4).await;
    let recs = wait_for_client_records(&traffic_dir, 2).await;
    let c2_hash = keying::sha256_hex(b"header:s2-health-2")[..16].to_string();
    let p2 = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(c2_hash.as_str()))
        .expect("turn 2 client rec")
        .id
        .clone();

    let mut t2_atts: Vec<&AttemptRecord> = atts
        .iter()
        .filter(|a| a.parent.as_deref() == Some(p2.as_str()))
        .collect();
    t2_atts.sort_by_key(|a| a.n);
    assert_eq!(t2_atts.len(), 2);
    assert_eq!(t2_atts[0].n, 1);
    assert_eq!(t2_atts[0].target.tier, "agent");
    assert_eq!(t2_atts[0].target.name, "claude");
    assert_eq!(t2_atts[0].status, "skipped");
    assert_eq!(t2_atts[0].failure.as_deref(), Some("unhealthy"));
    assert!(t2_atts[0].sent.is_none());
    assert!(t2_atts[0].received.is_none());
    assert_eq!(t2_atts[1].n, 2);
    assert_eq!(t2_atts[1].target.name, "agy");
    assert_eq!(t2_atts[1].status, "ok");
}

#[tokio::test]
async fn agent_cooldown_emits_skipped_cooling_attempt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.agents
        .insert("agy".to_string(), gateway::config::AgentConfig::default());
    {
        let p = cfg.profiles.get_mut("test").unwrap();
        p.allowed_agents = vec!["claude".to_string(), "agy".to_string()];
        p.default_agent = Some("claude".to_string());
    }
    cfg.validate().unwrap();

    let claude = Arc::new(
        FakeAdapter::builder()
            .kind(AgentKind::Claude)
            .start_failure_message("claude down")
            .build(),
    );
    let agy = Arc::new(FakeAdapter::builder().kind(AgentKind::Agy).build());
    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Claude, claude);
    adapters.insert(AgentKind::Agy, agy);

    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let traffic = TrafficLog::start(&data.join("traffic"), &cfg.dashboard);
    let app = gateway::api::router_with_traffic(
        cfg,
        supervisor,
        conversations,
        Arc::new(FakeAdapter::default()),
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);
    let client = reqwest::Client::new();

    let r1 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s1-cooling-1")
        .json(&json!({
            "model": "orion",
            "stream": false,
            "messages": [{"role": "user", "content": "turn 1"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await.unwrap();

    let r2 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s1-cooling-2")
        .json(&json!({
            "model": "orion",
            "stream": false,
            "messages": [{"role": "user", "content": "turn 2"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await.unwrap();

    let traffic_dir = data.join("traffic");
    let atts = wait_for_attempts(&traffic_dir, 4).await;
    let recs = wait_for_client_records(&traffic_dir, 2).await;
    let c2_hash = keying::sha256_hex(b"header:s1-cooling-2")[..16].to_string();
    let p2 = recs
        .iter()
        .find(|r| r.conversation.as_deref() == Some(c2_hash.as_str()))
        .expect("turn 2 client rec")
        .id
        .clone();

    let mut t2_atts: Vec<&AttemptRecord> = atts
        .iter()
        .filter(|a| a.parent.as_deref() == Some(p2.as_str()))
        .collect();
    t2_atts.sort_by_key(|a| a.n);
    assert_eq!(t2_atts.len(), 2);
    assert_eq!(t2_atts[0].n, 1);
    assert_eq!(t2_atts[0].target.tier, "agent");
    assert_eq!(t2_atts[0].target.name, "claude");
    assert_eq!(t2_atts[0].status, "skipped");
    assert_eq!(t2_atts[0].failure.as_deref(), Some("cooling"));
    assert!(
        t2_atts[0]
            .message
            .as_deref()
            .is_some_and(|m| m.contains("start_failed")),
        "expected failure code in message: {:?}",
        t2_atts[0].message
    );
    assert!(t2_atts[0].sent.is_none());
    assert!(t2_atts[0].received.is_none());
    assert_eq!(t2_atts[1].n, 2);
    assert_eq!(t2_atts[1].target.name, "agy");
    assert_eq!(t2_atts[1].status, "ok");
}

#[tokio::test]
async fn capture_upstream_false_skips_passthrough_and_subscription_attempts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().to_path_buf();
    let mock_upstream = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            Json(json!({
                "id": "u1",
                "object": "chat.completion",
                "created": 1,
                "model": "ok",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}]
            }))
        }),
    );
    let (up_base, _up_stop) = spawn_mock_server(mock_upstream).await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "up".to_string(),
        UpstreamConfig {
            base_url: format!("{up_base}/v1"),
            keys: Vec::new(),
            models: Some(vec!["ok".to_string()]),
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["up/*".to_string()];
    cfg.validate().unwrap();

    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: data.join("traffic"),
        capture: true,
        capture_upstream: false,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 128,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data.clone(),
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);

    let r = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "s2-off")
        .json(&json!({
            "model": "up/ok",
            "stream": false,
            "messages": [{"role": "user", "content": "off"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    let traffic_dir = data.join("traffic");
    let mut recs = Vec::new();
    wait_until("client rec written", WAIT, || {
        recs.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() == 1
    })
    .await;

    let mut atts = Vec::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
            atts.extend(read_attempt_records(&e.path()).unwrap_or_default());
        }
    }
    assert!(atts.is_empty(), "capture_upstream=false must emit 0 attempts");
}

#[tokio::test]
async fn agy_refused_tool_with_empty_reply_records_refusal_line_attempt() {
    use gateway::adapters::agy_acp::AgyAdapter;
    use gateway::config::AgentConfig;
    use gateway::conversations::ConversationsManager;
    use gateway::supervisor::Supervisor;
    use gateway::workspace::{Existence, resolve};

    const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake-agent");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let ws = root.join("ws");
    let outside = root.join("outside");
    let profile = root.join("profile");
    for d in [&ws, &outside, &profile] {
        fs::create_dir_all(d).unwrap();
    }
    fs::write(ws.join("ok.txt"), "ok").unwrap();
    fs::write(outside.join("secret.txt"), "secret-canary").unwrap();
    let ws = resolve(&ws.to_string_lossy(), Existence::MustExist).unwrap();
    let outside = resolve(&outside.to_string_lossy(), Existence::MustExist).unwrap();

    let agy_cfg = AgentConfig {
        command: FAKE_BIN.to_string(),
        transport: "agy-acp".to_string(),
        profile_dir: Some(profile),
        recycle_after_turns: 20,
        ..AgentConfig::default()
    };
    let agy: Arc<dyn Adapter> = Arc::new(AgyAdapter::new(agy_cfg.clone(), &root.join("data"), 10));

    let mut cfg = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port: 0,
            max_resident_agents: 4,
            ..ServerConfig::default()
        },
        dashboard: DashboardConfig {
            enabled: false,
            capture: true,
            capture_upstream: true,
            ..DashboardConfig::default()
        },
        ..Config::default()
    };
    let supervisor = Supervisor::new(cfg.server.clone(), agy.clone());
    cfg.agents.insert("agy".to_string(), agy_cfg);
    cfg.profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TOKEN),
            allowed_agents: vec!["agy".to_string()],
            default_agent: Some("agy".to_string()),
            keepalive_seconds: 20,
            stream_default: false,
            workspace_dirs: vec![ws],
            default_workspace: DefaultWorkspace::Empty,
            tool_policy: PolicyLevel::ReadOnly,
            conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
            ..ProfileConfig::default()
        },
    );
    cfg.validate().unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let data = root.join("data");
    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 200 * 1024 * 1024,
        channel_capacity: 128,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let conversations = ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    let app = gateway::api::router_with_traffic(cfg, supervisor, conversations, agy, traffic);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(shutdown_tx, dir);

    let r = reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "agy-refusal-022")
        .json(&json!({
            "model": "orion/agy",
            "stream": false,
            "messages": [{
                "role": "user",
                "content": format!("#silent-reply #ask read {}", outside.join("secret.txt").display())
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "The agent asked to use a tool (read), and the tool policy for this client refused it."
    );

    let mut atts = Vec::new();
    wait_until("attempt with refusal_line written", WAIT, || {
        atts.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    atts.extend(read_attempt_records(&e.path()).unwrap_or_default());
                }
            }
        }
        atts.len() == 1
    })
    .await;
    assert_eq!(atts[0].status, "ok");
    assert_eq!(atts[0].finish_reason.as_deref(), Some("stop"));
    assert!(atts[0].refusal_line);
}

#[tokio::test]
async fn fix_036_b1_json_escaped_secret_redacted_in_client_and_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let esc_secret = "sk-ant-fixb1escaped0123456789abcd";
    let bearer_secret = "fixb1-bearer-tab-secret-0123456789";

    let mock = Router::new().route(
        "/v1/chat/completions",
        post(move || async move {
            let args = json!({
                "script": format!("echo start\n{esc_secret}\nBearer\t{bearer_secret}\necho end")
            })
            .to_string();
            Json(json!({
                "id": "b1",
                "object": "chat.completion",
                "created": 1,
                "model": "m-tool",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": null,
                        "tool_calls": [{
                            "id": "c1",
                            "type": "function",
                            "function": {"name": "sh", "arguments": args}
                        }]
                    },
                    "finish_reason": "tool_calls"
                }]
            }))
        }),
    );
    let listener_up = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_port = listener_up.local_addr().unwrap().port();
    let (up_tx, up_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener_up, mock)
            .with_graceful_shutdown(async {
                let _ = up_rx.await;
            })
            .await;
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "up".to_string(),
        UpstreamConfig {
            base_url: format!("http://127.0.0.1:{up_port}/v1"),
            keys: Vec::new(),
            models: Some(vec!["m-tool".to_string()]),
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["up/*".to_string()];
    cfg.validate().unwrap();

    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 50 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data,
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let r = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .json(&json!({"model": "up/m-tool", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    let atts = wait_for_attempts(&traffic_dir, 1).await;
    assert_eq!(atts.len(), 1);
    let _ = wait_for_client_records(&traffic_dir, 1).await;
    let mut raw = String::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        raw.push_str(&fs::read_to_string(e.path()).unwrap());
    }
    assert!(
        !raw.contains("fixb1escaped"),
        "client or attempt leaked esc_secret: {raw}"
    );
    assert!(
        !raw.contains("fixb1-bearer-tab-secret"),
        "client or attempt leaked bearer_secret: {raw}"
    );
    let _ = up_tx.send(());
}

#[tokio::test]
async fn fix_036_b2_b4_http_bytes_exact_fit_and_multibyte_utf8_at_512kb() {
    use gateway::secret::SecretVault;
    use gateway::traffic::http::{HttpAttemptGuard, UpstreamCapture};

    let dir = tempfile::tempdir().unwrap();
    let traffic_dir = dir.path().join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 50 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let vault = SecretVault::new();
    let exact_canary = "canary-http-exact-0123456789abcdef";
    vault.insert(exact_canary);
    let capture = UpstreamCapture::new(traffic, vault, Some("tr_fix_b2_b4".to_string()), None);

    let hdrs = HeaderMap::new();
    // 1. Exact fit in RecvMode::Bytes followed by trailing chunk.
    let half_a = "canary-http-exact-";
    let half_b = "0123456789abcdef";
    let prefix = "hello ";
    let pad = "P".repeat(MAX_ATTEMPT_RECORD_BYTES - prefix.len() - half_a.len());
    let mut g1 = HttpAttemptGuard::start(&capture, "passthrough", "up1", Some("m1"));
    g1.set_response_meta(200, &hdrs);
    g1.push_chunk(format!("{pad}{prefix}{half_a}").as_bytes());
    g1.push_chunk(half_b.as_bytes());
    g1.mark_ok();
    g1.finish();

    // 2. Multi-byte UTF-8 straddling 512 KB in RecvMode::Bytes preserves body instead of Null.
    let mut utf8_payload = "A".repeat(MAX_ATTEMPT_RECORD_BYTES - 2);
    utf8_payload.push('🦀');
    utf8_payload.push_str("trailing");
    let mut g2 = HttpAttemptGuard::start(&capture, "passthrough", "up1", Some("m2"));
    g2.set_response_meta(200, &hdrs);
    g2.push_chunk(utf8_payload.as_bytes());
    g2.mark_ok();
    g2.finish();

    let atts = wait_for_attempts(&traffic_dir, 2).await;
    let a1 = atts
        .iter()
        .find(|a| a.target.model.as_deref() == Some("m1"))
        .unwrap();
    let a2 = atts
        .iter()
        .find(|a| a.target.model.as_deref() == Some("m2"))
        .unwrap();
    let s1 = serde_json::to_string(a1).unwrap();
    assert!(
        !s1.contains(half_a),
        "exact-fit RecvMode::Bytes leaked half secret: {s1}"
    );
    let body2 = a2.received.as_ref().unwrap()["body"]
        .as_str()
        .expect("body must remain non-null string");
    assert!(body2.len() > 1000, "unexpectedly small body: {}", body2.len());
}

#[tokio::test]
async fn fix_036_b5_content_length_passthrough_records_ok_and_error_not_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();

    let mock = Router::new().route(
        "/v1/chat/completions",
        post(|Json(b): Json<Value>| async move {
            match b["model"].as_str().unwrap_or("") {
                "cl-500" => {
                    let payload = br#"{"error":{"message":"boom"}}"#.to_vec();
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [
                            ("content-type", "application/json"),
                            ("content-length", payload.len().to_string().as_str()),
                        ],
                        Body::from(payload),
                    )
                        .into_response()
                }
                _ => {
                    let payload = serde_json::to_vec(&json!({
                        "id": "cl1",
                        "object": "chat.completion",
                        "created": 1,
                        "model": "cl-200",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
                    }))
                    .unwrap();
                    (
                        StatusCode::OK,
                        [
                            ("content-type", "application/json"),
                            ("content-length", payload.len().to_string().as_str()),
                        ],
                        Body::from(payload),
                    )
                        .into_response()
                }
            }
        }),
    );
    let listener_up = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_port = listener_up.local_addr().unwrap().port();
    let (up_tx, up_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener_up, mock)
            .with_graceful_shutdown(async {
                let _ = up_rx.await;
            })
            .await;
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.models.insert(
        "up".to_string(),
        UpstreamConfig {
            base_url: format!("http://127.0.0.1:{up_port}/v1"),
            keys: Vec::new(),
            models: Some(vec!["cl-200".into(), "cl-500".into()]),
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec!["up/*".into()];
    cfg.validate().unwrap();

    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 50 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data,
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let client = reqwest::Client::new();
    for m in ["up/cl-200", "up/cl-500"] {
        let r = client
            .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
            .bearer_auth(TOKEN)
            .json(&json!({"model": m, "messages": [{"role": "user", "content": "hi"}]}))
            .send()
            .await
            .unwrap();
        let _ = r.bytes().await.unwrap();
    }

    let atts = wait_for_attempts(&traffic_dir, 2).await;
    assert_eq!(atts.len(), 2);
    let mut recs = Vec::new();
    wait_until("2 client records", WAIT, || {
        recs.clear();
        if let Ok(entries) = fs::read_dir(&traffic_dir) {
            for e in entries.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
                    recs.extend(read_traffic_records(&e.path()).unwrap_or_default());
                }
            }
        }
        recs.len() == 2
    })
    .await;

    let r200 = recs.iter().find(|r| r.http_status == Some(200)).unwrap();
    let r500 = recs.iter().find(|r| r.http_status == Some(500)).unwrap();
    assert_eq!(r200.status, "ok");
    assert_eq!(r500.status, "error");
    let _ = up_tx.send(());
}

#[tokio::test]
async fn fix_036_sf1_n3_skipped_unhealthy_only_when_passed_over_and_after_validation() {
    // Part A: healthy default agent (`claude`) + unhealthy unrelated agent (`pi`) -> no skipped attempt.
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut cfg = base_config(port, true);
    cfg.agents
        .insert("agy".into(), gateway::config::AgentConfig::default());
    cfg.agents
        .insert("pi".into(), gateway::config::AgentConfig::default());
    {
        let p = cfg.profiles.get_mut("test").unwrap();
        p.allowed_agents = vec!["claude".into(), "agy".into(), "pi".into()];
        p.default_agent = Some("claude".into());
    }
    cfg.validate().unwrap();

    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(
        AgentKind::Claude,
        Arc::new(FakeAdapter::builder().kind(AgentKind::Claude).build()),
    );
    adapters.insert(
        AgentKind::Agy,
        Arc::new(FakeAdapter::builder().kind(AgentKind::Agy).build()),
    );
    adapters.insert(
        AgentKind::Pi,
        Arc::new(FakeAdapter::builder().kind(AgentKind::Pi).build()),
    );

    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(cfg.server.clone(), adapters);
    let conversations =
        gateway::conversations::ConversationsManager::new(cfg.clone(), supervisor.clone(), data.clone());
    conversations.health_cache().set(&AgentKind::Claude, true);
    conversations.health_cache().set(&AgentKind::Agy, true);
    conversations.health_cache().mark_unhealthy(&AgentKind::Pi);

    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start(&traffic_dir, &cfg.dashboard);
    let app = gateway::api::router_with_traffic(
        cfg,
        supervisor,
        conversations.clone(),
        Arc::new(FakeAdapter::default()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let _guard = ServerGuard::new(tx, dir);
    let client = reqwest::Client::new();

    let r1 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "sf1-healthy-default")
        .json(&json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await.unwrap();

    // Part B (N3): 400 invalid image data URL when `claude` is unhealthy must NOT emit a skipped attempt.
    conversations.health_cache().mark_unhealthy(&AgentKind::Claude);
    let r_bad = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "n3-invalid-image")
        .json(&json!({
            "model": "orion",
            "stream": false,
            "messages": [{"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "https://example.com/nope.png"}}
            ]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_bad.status(), 400);
    let _ = r_bad.text().await.unwrap();

    // Part C: now `claude` (default) IS unhealthy and `agy` is healthy, `pi` is unhealthy after `agy` ->
    // only `claude` was passed over (n=1 skipped), `agy` runs as n=2, and `pi` is NOT skipped!
    let r2 = client
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .header("X-Conversation-Id", "sf1-passed-over")
        .json(&json!({"model": "orion", "stream": false, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await.unwrap();

    let atts = wait_for_attempts(&traffic_dir, 3).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut final_atts = Vec::new();
    for e in fs::read_dir(&traffic_dir).unwrap().flatten() {
        if e.path().extension().and_then(|x| x.to_str()) == Some("jsonl") {
            final_atts.extend(read_attempt_records(&e.path()).unwrap_or_default());
        }
    }
    assert_eq!(final_atts.len(), 3, "unexpected attempts: {final_atts:#?}");
    assert!(atts.len() <= 3);
    assert_eq!(final_atts[0].target.name, "claude");
    assert_eq!(final_atts[0].n, 1);
    assert_eq!(final_atts[0].status, "ok");
    assert_eq!(final_atts[1].target.name, "claude");
    assert_eq!(final_atts[1].n, 1);
    assert_eq!(final_atts[1].status, "skipped");
    assert_eq!(final_atts[2].target.name, "agy");
    assert_eq!(final_atts[2].n, 2);
    assert_eq!(final_atts[2].status, "ok");
}

#[tokio::test]
async fn fix_036_sf2_chain_fallback_drains_error_body_without_blocking() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();

    let mock_up = Router::new().route(
        "/v1/chat/completions",
        post(|Json(b): Json<Value>| async move {
            if b["model"].as_str().unwrap_or("").starts_with("stall") {
                let s = stream::once(async {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"{\"error\":\"late\"}"))
                });
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [("content-type", "application/json")],
                    Body::from_stream(s),
                )
                    .into_response();
            }
            Json(json!({
                "id": "ok1",
                "object": "chat.completion",
                "created": 1,
                "model": "ok",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "fast"}, "finish_reason": "stop"}]
            }))
            .into_response()
        }),
    );
    let listener_up = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_port = listener_up.local_addr().unwrap().port();
    let (up_tx, up_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener_up, mock_up)
            .with_graceful_shutdown(async {
                let _ = up_rx.await;
            })
            .await;
    });
    let up_base = format!("http://127.0.0.1:{up_port}");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    for name in ["s1", "s2", "s3", "good"] {
        cfg.models.insert(
            name.to_string(),
            UpstreamConfig {
                base_url: format!("{up_base}/v1"),
                keys: Vec::new(),
                models: Some(vec![if name == "good" {
                    "ok".into()
                } else {
                    format!("stall-{name}")
                }]),
            },
        );
    }
    cfg.chains.insert(
        "c".to_string(),
        ChainConfig {
            models: vec![
                "s1/stall-s1".into(),
                "s2/stall-s2".into(),
                "s3/stall-s3".into(),
                "good/ok".into(),
            ],
            cooldown_seconds: 60,
        },
    );
    cfg.profiles.get_mut("test").unwrap().models = vec![
        "s1/*".into(),
        "s2/*".into(),
        "s3/*".into(),
        "good/*".into(),
        "c".into(),
    ];
    cfg.validate().unwrap();

    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 50 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data,
        PassthroughOptions::default(),
        Arc::new(SubscriptionRegistry::new()),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let t0 = Instant::now();
    let resp = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .json(&json!({"model": "c", "messages": [{"role": "user", "content": "go"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(120),
        "chain fallback was delayed by error-body drain: {elapsed:?}"
    );

    let mut atts = wait_for_attempts(&traffic_dir, 4).await;
    atts.sort_by_key(|a| a.n);
    assert_eq!(atts.len(), 4);
    assert_eq!(atts[0].took_over_by.as_deref(), Some("s2"));
    assert_eq!(atts[1].took_over_by.as_deref(), Some("s3"));
    assert_eq!(atts[2].took_over_by.as_deref(), Some("good"));
    assert_eq!(atts[3].status, "ok");
    let _ = up_tx.send(());
}

#[tokio::test]
async fn fix_036_n1_subscription_midstream_network_error_strips_url() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();

    // Return valid SSE headers + first chunk, then drop the TCP connection mid-stream (triggers
    // reqwest mid-stream Read error containing the upstream URL in err.to_string()).
    let listener_mock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = listener_mock.local_addr().unwrap().port();
    let (mock_tx, mut mock_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        loop {
            tokio::select! {
                _ = &mut mock_rx => break,
                res = listener_mock.accept() => {
                    if let Ok((mut sock, _)) = res {
                        tokio::spawn(async move {
                            let mut buf = [0u8; 4096];
                            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
                            let _ = sock.write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n\
                                  58\r\nevent: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"claude-sonnet-4-5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n\r\n\
                                  10\r\ngarbage-unclosed"
                            ).await;
                            let _ = sock.shutdown().await;
                            drop(sock);
                        });
                    }
                }
            }
        }
    });

    let now_unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let anth_store = TokenStore::new(&data, "anth")
        .with_folder_access(Arc::new(NoopFolderAccess))
        .with_clock(Arc::new(move || now_unix));
    anth_store
        .save_login(OAuthTokenState {
            access: Secret::new("sk-ant-oat01-n1-test-0123456789"),
            refresh: Secret::new("sk-ant-ort01-n1-test-0123456789"),
            expires_at_unix: now_unix + 3600,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();

    let mut sub_reg = SubscriptionRegistry::new();
    let secret_path = format!("http://127.0.0.1:{mock_port}/v1/messages");
    sub_reg.insert(
        "anth",
        Arc::new(
            AnthropicSubscription::with_store_and_endpoints(
                anth_store,
                AnthropicEndpoints {
                    messages_url: secret_path.clone(),
                    models_url: format!("http://127.0.0.1:{mock_port}/v1/models"),
                    token_url: format!("http://127.0.0.1:{mock_port}/v1/token"),
                    ..AnthropicEndpoints::default()
                },
            )
            .with_thinking(ThinkingOutputMode::default())
            .with_configured_models(Some(vec!["claude-sonnet-4-5".into()])),
        ),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = base_config(port, true);
    cfg.subscriptions.insert(
        "anth".into(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            thinking: ThinkingOutputMode::default(),
            models: Some(vec!["claude-sonnet-4-5".into()]),
        },
    );
    cfg.profiles.get_mut("test").unwrap().subscriptions = vec!["anth/*".into()];
    cfg.validate().unwrap();

    let traffic_dir = data.join("traffic");
    let traffic = TrafficLog::start_with(TrafficLogConfig {
        traffic_dir: traffic_dir.clone(),
        capture: true,
        capture_upstream: true,
        keep_days: 3,
        max_bytes: 50 * 1024 * 1024,
        channel_capacity: 64,
        retention_interval: Duration::from_secs(3600),
        clock: Arc::new(SystemTime::now),
        folder_access: Arc::new(NoopFolderAccess),
    });
    let app = gateway::api::router_with_passthrough_subscriptions_and_traffic(
        cfg,
        data,
        PassthroughOptions::default(),
        Arc::new(sub_reg),
        traffic,
    );
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let r = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .bearer_auth(TOKEN)
        .json(&json!({"model": "anth/claude-sonnet-4-5", "stream": true, "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    let _ = r.text().await;

    let atts = wait_for_attempts(&traffic_dir, 1).await;
    assert_eq!(atts[0].status, "failed");
    assert_eq!(atts[0].failure.as_deref(), Some("network"));
    let msg = atts[0].message.as_deref().unwrap_or("");
    assert!(
        !msg.contains(&secret_path),
        "mid-stream network error leaked URL: {msg}"
    );
    let _ = mock_tx.send(());
}
