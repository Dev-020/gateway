//! Phase S2b tests: Anthropic subscription HTTP client, model cache, error mapping,
//! header capture, warning logs, /v1/models filtering, client disconnect, and API wiring.

mod support;

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use gateway::config::{Config, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode};
use gateway::secret::Secret;
use gateway::subscriptions::oauth::{FolderAccess, OAuthTokenState, SystemFolderAccess, TokenStore};
use gateway::subscriptions::{
    CLAUDE_CLI_USER_AGENT, SubscriptionProvider, SubscriptionRegistry, SubscriptionRequest,
    anthropic::{ANTHROPIC_API_VERSION, ANTHROPIC_BETA_HEADER, AnthropicEndpoints, AnthropicSubscription},
};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use tokio::sync::oneshot;
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

const GATEWAY_TOKEN: &str = "test-gw-token-0123456789abcdef0123456789";
const INITIAL_ACCESS: &str = "sk-ant-oat01-INITIAL-ACCESS-SECRET-111";
const INITIAL_REFRESH: &str = "sk-ant-ort01-INITIAL-REFRESH-SECRET-222";
const ROTATED_ACCESS: &str = "sk-ant-oat01-ROTATED-ACCESS-SECRET-333";
const ROTATED_REFRESH: &str = "sk-ant-ort01-ROTATED-REFRESH-SECRET-444";

#[derive(Clone, Debug)]
struct Rec {
    method: String,
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

struct MockServer {
    base: String,
    recs: Arc<Mutex<Vec<Rec>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    fn recs(&self) -> Vec<Rec> {
        self.recs.lock().unwrap().clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn spawn_mock<F, Fut>(f: F) -> MockServer
where
    F: Fn(Rec) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let recs = Arc::new(Mutex::new(Vec::new()));
    let recs_c = recs.clone();
    let f = Arc::new(f);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let recs = recs_c.clone();
        let f = f.clone();
        async move {
            let (parts, body) = req.into_parts();
            let body = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
            let rec = Rec {
                method: parts.method.to_string(),
                path: parts.uri.path().to_string(),
                headers: parts.headers,
                body,
            };
            recs.lock().unwrap().push(rec.clone());
            f(rec).await
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockServer {
        base: format!("http://127.0.0.1:{port}"),
        recs,
        task,
    }
}

fn json_resp(status: u16, body: Value) -> Response {
    let mut r = Response::new(Body::from(body.to_string()));
    *r.status_mut() = StatusCode::from_u16(status).unwrap();
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    r
}

fn models_payload() -> Value {
    json!({
        "data": [
            {
                "id": "claude-sonnet-5-5",
                "max_tokens": 128000,
                "capabilities": {
                    "thinking": {
                        "types": {
                            "adaptive": {"supported": true},
                            "between_tools": {"supported": true}
                        }
                    }
                }
            },
            {
                "id": "claude-sonnet-4-5-20250929",
                "max_tokens": 64000,
                "capabilities": {
                    "thinking": {
                        "types": {
                            "adaptive": {"supported": false},
                            "between_tools": {"supported": false}
                        }
                    }
                }
            },
            {
                "id": "claude-haiku-5-5",
                "max_tokens": 128000,
                "capabilities": {
                    "thinking": {
                        "types": {
                            "adaptive": {"supported": true},
                            "between_tools": {"supported": false}
                        }
                    }
                }
            }
        ]
    })
}

fn endpoints_for(base: &str) -> AnthropicEndpoints {
    AnthropicEndpoints {
        authorize_url: format!("{base}/oauth/authorize"),
        token_url: format!("{base}/v1/oauth/token"),
        usage_url: format!("{base}/api/oauth/usage"),
        messages_url: format!("{base}/v1/messages"),
        models_url: format!("{base}/v1/models"),
        ..AnthropicEndpoints::default()
    }
}

#[derive(Clone, Default)]
struct NoopFolderAccess;
impl FolderAccess for NoopFolderAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Ok(())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl LogBuffer {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogWriter;
    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(Arc::clone(&self.0))
    }
}

static GLOBAL_LOGS: OnceLock<LogBuffer> = OnceLock::new();

fn ensure_global_logs() -> &'static LogBuffer {
    GLOBAL_LOGS.get_or_init(|| {
        let buf = LogBuffer::default();
        let sub = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(buf.clone())
                .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
        );
        let _ = tracing::subscriber::set_global_default(sub);
        buf
    })
}

struct TestGateway {
    base: String,
    logs: &'static LogBuffer,
    _guard: ServerGuard,
    dir_path: PathBuf,
}

impl TestGateway {
    fn logs_string(&self) -> String {
        self.logs.text()
    }
}

async fn spawn_sub_gateway(
    profile_toml_extra: &str,
    sub_cfg: SubscriptionConfig,
    mock_base: Option<&str>,
    seed_login: bool,
    folder_access: Arc<dyn FolderAccess>,
) -> TestGateway {
    let dir = tempfile::tempdir().unwrap();
    let toml = format!(
        r#"
[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
{profile_toml_extra}
"#
    );
    let mut config: Config = toml::from_str(&toml).unwrap();
    config
        .subscriptions
        .insert("anthropic".to_string(), sub_cfg.clone());

    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(folder_access)
        .with_clock(Arc::new(|| 1_000_000));

    if seed_login {
        store
            .save_login(OAuthTokenState {
                access: Secret::new(INITIAL_ACCESS),
                refresh: Secret::new(INITIAL_REFRESH),
                expires_at_unix: 1_003_600,
                account_label: None,
                project_id: None,
                eligibility: None,
            })
            .await
            .unwrap();
    }

    let endpoints = mock_base.map(endpoints_for).unwrap_or_default();
    let provider = AnthropicSubscription::with_store_and_endpoints(store, endpoints)
        .with_thinking(sub_cfg.thinking)
        .with_configured_models(sub_cfg.models);

    let mut reg = SubscriptionRegistry::new();
    reg.insert("anthropic", Arc::new(provider));

    let logs = ensure_global_logs();

    let app = gateway::api::router_with_subscriptions(config, dir.path().to_path_buf(), Arc::new(reg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let dir_path = dir.path().to_path_buf();
    TestGateway {
        base: format!("http://127.0.0.1:{port}"),
        logs,
        _guard: ServerGuard::new(tx, dir),
        dir_path,
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

async fn post_chat(gw: &TestGateway, body: Value) -> reqwest::Response {
    client()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn drops_temperature_and_top_p_warns_once_and_captures_rate_headers() {
    let mock = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            return json_resp(200, models_payload());
        }
        assert_eq!(rec.path, "/v1/messages");
        // Verify required Anthropic headers and zero gateway token leak.
        assert_eq!(
            rec.headers.get("authorization").unwrap().to_str().unwrap(),
            format!("Bearer {INITIAL_ACCESS}")
        );
        assert_eq!(
            rec.headers.get("anthropic-version").unwrap().to_str().unwrap(),
            ANTHROPIC_API_VERSION
        );
        assert_eq!(
            rec.headers.get("anthropic-beta").unwrap().to_str().unwrap(),
            ANTHROPIC_BETA_HEADER
        );
        assert_eq!(rec.headers.get("x-app").unwrap().to_str().unwrap(), "cli");
        assert_eq!(
            rec.headers
                .get("anthropic-dangerous-direct-browser-access")
                .unwrap()
                .to_str()
                .unwrap(),
            "true"
        );
        assert_eq!(
            rec.headers.get("user-agent").unwrap().to_str().unwrap(),
            CLAUDE_CLI_USER_AGENT
        );

        let sent: Value = serde_json::from_slice(&rec.body).unwrap();
        assert!(
            sent.get("temperature").is_none(),
            "temperature must not reach mock"
        );
        assert!(sent.get("top_p").is_none(), "top_p must not reach mock");
        assert_eq!(
            sent["thinking"],
            json!({"type": "adaptive", "display": "summarized"})
        );

        let mut resp = json_resp(
            200,
            json!({
                "id": "msg_ok",
                "type": "message",
                "role": "assistant",
                "model": "claude-sonnet-5-5",
                "content": [
                    {"type": "thinking", "thinking": "hmm", "signature": "sig"},
                    {"type": "text", "text": "PONG"}
                ],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 10, "output_tokens": 4}
            }),
        );
        let h = resp.headers_mut();
        h.insert(
            "anthropic-ratelimit-unified-5h-utilization",
            HeaderValue::from_static("0.25"),
        );
        h.insert(
            "anthropic-ratelimit-unified-5h-status",
            HeaderValue::from_static("allowed"),
        );
        h.insert(
            "anthropic-ratelimit-unified-5h-reset",
            HeaderValue::from_static("1794920400"),
        );
        h.insert(
            "anthropic-ratelimit-unified-7d-utilization",
            HeaderValue::from_static("0.88"),
        );
        h.insert(
            "anthropic-ratelimit-unified-7d-status",
            HeaderValue::from_static("allowed_warning"),
        );
        h.insert(
            "anthropic-ratelimit-unified-7d-reset",
            HeaderValue::from_static("1794999600"),
        );
        h.insert(
            "anthropic-ratelimit-unified-status",
            HeaderValue::from_static("allowed_warning"),
        );
        h.insert(
            "anthropic-ratelimit-unified-reset",
            HeaderValue::from_static("1794999600"),
        );
        resp
    })
    .await;

    let gw = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/*"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let log_offset = gw.logs_string().len();

    // 1. Request carrying both temperature and top_p logs ONE warning naming them, profile, and model.
    let resp = client()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .header("x-gateway-tool-policy", "none")
        .header("content-type", "application/json")
        .json(&json!({
            "model": "anthropic/claude-sonnet-5-5",
            "temperature": 0.42,
            "top_p": 0.91,
            "messages": [{"role": "user", "content": "SECRET_PROMPT_TEXT"}]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    assert!(resp.headers().get("x-gateway-tool-policy").is_none());

    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "PONG");
    assert_eq!(body["choices"][0]["message"]["reasoning_content"], "hmm");

    let logs1 = gw.logs_string()[log_offset..].to_string();
    let warn_lines: Vec<&str> = logs1
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("subscription model ignores unsupported settings"))
        .collect();
    assert_eq!(warn_lines.len(), 1, "expected 1 warn line, got: {logs1}");
    assert!(warn_lines[0].contains("temperature"));
    assert!(warn_lines[0].contains("top_p"));
    assert!(warn_lines[0].contains("cli"));
    assert!(warn_lines[0].contains("anthropic/claude-sonnet-5-5"));
    assert!(!logs1.contains("0.42"));
    assert!(!logs1.contains("0.91"));
    assert!(!logs1.contains("SECRET_PROMPT_TEXT"));
    assert!(!logs1.contains(INITIAL_ACCESS));

    // Verify usage headers went ONLY to <name>.usage.json and NEVER to <name>.json.
    let usage_raw = fs::read_to_string(gw.dir_path.join("subscriptions/anthropic.usage.json"))
        .expect("usage file written");
    let usage_json: Value = serde_json::from_str(&usage_raw).unwrap();
    assert_eq!(usage_json["five_hour"]["used_percent"], 25.0);
    assert_eq!(usage_json["seven_day"]["used_percent"], 88.0);
    assert_eq!(usage_json["status"], "allowed_warning");

    let token_raw =
        fs::read_to_string(gw.dir_path.join("subscriptions/anthropic.json")).expect("token file exists");
    let token_json: Value = serde_json::from_str(&token_raw).unwrap();
    assert!(token_json.get("five_hour").is_none());
    assert!(token_json.get("seven_day").is_none());

    // 2. Request carrying neither writes NO additional warning.
    let resp2 = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "temperature": null,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(resp2.status(), 200);
    let logs2 = gw.logs_string()[log_offset..].to_string();
    let warn_lines2: Vec<&str> = logs2
        .lines()
        .filter(|l| l.contains("WARN") && l.contains("subscription model ignores unsupported settings"))
        .collect();
    assert_eq!(warn_lines2.len(), 1, "expected no second warn line: {logs2}");
}

#[tokio::test]
async fn refreshes_once_on_401_and_never_on_403() {
    let msg_calls = Arc::new(AtomicUsize::new(0));
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(Mutex::new("401_then_200"));

    let msg_calls_c = msg_calls.clone();
    let refresh_calls_c = refresh_calls.clone();
    let mode_c = mode.clone();

    let mock = spawn_mock(move |rec| {
        let msg_calls = msg_calls_c.clone();
        let refresh_calls = refresh_calls_c.clone();
        let mode = mode_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            if rec.path == "/v1/oauth/token" {
                refresh_calls.fetch_add(1, Ordering::SeqCst);
                return json_resp(
                    200,
                    json!({
                        "token_type": "Bearer",
                        "access_token": ROTATED_ACCESS,
                        "refresh_token": ROTATED_REFRESH,
                        "expires_in": 3600
                    }),
                );
            }
            assert_eq!(rec.path, "/v1/messages");
            let n = msg_calls.fetch_add(1, Ordering::SeqCst);
            let auth = rec.headers.get("authorization").unwrap().to_str().unwrap();
            let cur_mode = *mode.lock().unwrap();
            match cur_mode {
                "401_then_200" => {
                    if n == 0 {
                        assert_eq!(auth, format!("Bearer {INITIAL_ACCESS}"));
                        json_resp(
                            401,
                            json!({"error": {"type": "authentication_error", "message": "expired"}}),
                        )
                    } else {
                        assert_eq!(auth, format!("Bearer {ROTATED_ACCESS}"));
                        json_resp(
                            200,
                            json!({
                                "id": "msg_retry_ok",
                                "model": "claude-sonnet-5-5",
                                "content": [{"type": "text", "text": "after refresh"}],
                                "stop_reason": "end_turn",
                                "usage": {"input_tokens": 5, "output_tokens": 2}
                            }),
                        )
                    }
                }
                "401_always" => json_resp(
                    401,
                    json!({"error": {"type": "authentication_error", "message": "bad"}}),
                ),
                "403_always" => json_resp(
                    403,
                    json!({"error": {"type": "permission_error", "message": "forbidden"}}),
                ),
                _ => unreachable!(),
            }
        }
    })
    .await;

    let gw = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/*"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    // 401 -> 1 refresh -> 200
    let r1 = post_chat(
        &gw,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r1.status(), 200);
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(msg_calls.load(Ordering::SeqCst), 2);
    let body1: Value = r1.json().await.unwrap();
    assert_eq!(body1["choices"][0]["message"]["content"], "after refresh");

    // 403 -> ZERO refresh calls -> 502 upstream_auth
    *mode.lock().unwrap() = "403_always";
    let r2 = post_chat(
        &gw,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r2.status(), 502);
    assert_eq!(
        r2.headers().get("x-gateway-upstream").unwrap().to_str().unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let err2: Value = r2.json().await.unwrap();
    assert_eq!(err2["error"]["code"], "upstream_auth");
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);

    // Persistent 401 -> at most 1 refresh -> 502 upstream_auth
    *mode.lock().unwrap() = "401_always";
    let r3 = post_chat(
        &gw,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r3.status(), 502);
    let err3: Value = r3.json().await.unwrap();
    assert_eq!(err3["error"]["code"], "upstream_auth");
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 2);
    assert_eq!(msg_calls.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn error_mapping_allowlist_aliases_and_no_thinking_on_cold_cache_failure() {
    // 1. Not logged in -> 502 subscription_not_logged_in naming `gateway sub login anthropic`,
    //    and disallowed subscription -> 404 without touching mock.
    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1/models" {
            return json_resp(500, json!({"error": {"type": "api_error", "message": "down"}}));
        }
        json_resp(429, json!({}))
    })
    .await;

    let gw_unlogged = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/claude-sonnet-5-5"]
aliases = { "sonnet" = "anthropic/claude-sonnet-5-5" }"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        false,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let disallowed = post_chat(
        &gw_unlogged,
        json!({"model": "anthropic/claude-haiku-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(disallowed.status(), 404);
    assert_eq!(mock.recs().len(), 0);

    let not_logged = post_chat(
        &gw_unlogged,
        json!({"model": "sonnet", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(not_logged.status(), 502);
    assert_eq!(
        not_logged
            .headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let err: Value = not_logged.json().await.unwrap();
    assert_eq!(err["error"]["code"], "subscription_not_logged_in");
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("gateway sub login anthropic")
    );

    // 2. Logged in: cold /v1/models fails -> sends NO `thinking` field;
    //    upstream 429 keeps retry-after; upstream 529 keeps 529; unreachable host -> 502 upstream_unavailable.
    let status_to_return = Arc::new(AtomicUsize::new(429));
    let status_c = status_to_return.clone();
    let mock2 = spawn_mock(move |rec| {
        let status_c = status_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(503, json!({"error": {"type": "overloaded_error"}}));
            }
            let sent: Value = serde_json::from_slice(&rec.body).unwrap();
            assert!(
                sent.get("thinking").is_none(),
                "must not send thinking when cold model cache fails: {sent}"
            );
            let st = status_c.load(Ordering::SeqCst);
            if st == 429 {
                let mut r = json_resp(
                    429,
                    json!({"error": {"type": "rate_limit_error", "message": "slow down"}}),
                );
                r.headers_mut()
                    .insert("retry-after", HeaderValue::from_static("17"));
                r
            } else {
                json_resp(
                    529,
                    json!({"error": {"type": "overloaded_error", "message": "overloaded"}}),
                )
            }
        }
    })
    .await;

    let gw2 = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/*"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock2.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let r429 = post_chat(
        &gw2,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r429.status(), 429);
    assert_eq!(r429.headers().get("retry-after").unwrap().to_str().unwrap(), "17");
    assert_eq!(
        r429.headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let b429: Value = r429.json().await.unwrap();
    assert_eq!(b429["error"]["code"], "rate_limit_exceeded");

    status_to_return.store(529, Ordering::SeqCst);
    let r529 = post_chat(
        &gw2,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r529.status(), 529);
    let b529: Value = r529.json().await.unwrap();
    assert_eq!(b529["error"]["code"], "overloaded_error");

    // Stop mock2 to test network unreachable -> 502 upstream_unavailable.
    drop(mock2);
    let r_unavail = post_chat(
        &gw2,
        json!({"model": "anthropic/claude-sonnet-5-5", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r_unavail.status(), 502);
    let b_unavail: Value = r_unavail.json().await.unwrap();
    assert_eq!(b_unavail["error"]["code"], "upstream_unavailable");
}

#[tokio::test]
async fn models_endpoint_filters_by_config_and_profile_and_shares_cold_fetch() {
    let models_hits = Arc::new(AtomicUsize::new(0));
    let models_hits_c = models_hits.clone();
    let mock = spawn_mock(move |rec| {
        let models_hits = models_hits_c.clone();
        async move {
            if rec.path == "/v1/models" {
                models_hits.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                return json_resp(200, models_payload());
            }
            let sent: Value = serde_json::from_slice(&rec.body).unwrap();
            // Non-adaptive model must never get `thinking` field!
            assert!(sent.get("thinking").is_none());
            json_resp(
                200,
                json!({
                    "id": "msg_45",
                    "model": "claude-sonnet-4-5-20250929",
                    "content": [{"type": "text", "text": "ok"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 3, "output_tokens": 1}
                }),
            )
        }
    })
    .await;

    let gw = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/claude-sonnet-5-5", "anthropic/claude-sonnet-4-5-20250929"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            // Config lists 5-5 and haiku, profile allows 5-5 and 4-5 -> intersection is only 5-5!
            models: Some(vec![
                "claude-sonnet-5-5".to_string(),
                "claude-haiku-5-5".to_string(),
            ]),
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    // Concurrent GET /v1/models calls share one upstream fetch.
    let (r1, r2) = tokio::join!(
        client()
            .get(format!("{}/v1/models", gw.base))
            .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
            .send(),
        client()
            .get(format!("{}/v1/models", gw.base))
            .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
            .send(),
    );
    assert_eq!(models_hits.load(Ordering::SeqCst), 1);

    let list1: Value = r1.unwrap().json().await.unwrap();
    let list2: Value = r2.unwrap().json().await.unwrap();
    assert_eq!(list1, list2);
    let ids: Vec<&str> = list1["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(ids.contains(&"anthropic/claude-sonnet-5-5"), "{ids:?}");
    assert!(!ids.contains(&"anthropic/claude-haiku-5-5"), "{ids:?}");
    assert!(!ids.contains(&"anthropic/claude-sonnet-4-5-20250929"), "{ids:?}");

    // Chat on 4-5 uses cached capabilities (adaptive: false) without hitting /v1/models again.
    let chat_r = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-4-5-20250929",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(chat_r.status(), 200);
    assert_eq!(models_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn streaming_end_to_end_and_client_disconnect_aborts_upstream() {
    let fixture = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/subscriptions/stream_thinking_tool.sse"),
    )
    .unwrap();

    // 1. End-to-end streaming with recorded S0c trace + tool name mapping.
    let fixture_c = fixture.clone();
    let mock = spawn_mock(move |rec| {
        let fixture = fixture_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            let sent: Value = serde_json::from_slice(&rec.body).unwrap();
            assert_eq!(sent["stream"], true);
            assert_eq!(sent["tools"][0]["name"], "Read");
            let mut r = Response::new(Body::from(fixture));
            *r.status_mut() = StatusCode::OK;
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/event-stream"));
            r
        }
    })
    .await;

    let gw = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/*"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let resp = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "stream": true,
            "stream_options": {"include_usage": true},
            "tools": [{"type": "function", "function": {"name": "read", "parameters": {"type": "object"}}}],
            "messages": [{"role": "user", "content": "Count and read"}]
        }),
    )
    .await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let sse_text = resp.text().await.unwrap();
    assert!(sse_text.contains("\"reasoning_content\":"));
    assert!(sse_text.contains("\"name\":\"read\""));
    assert!(sse_text.contains("\"finish_reason\":\"tool_calls\""));
    assert!(sse_text.contains("\"prompt_tokens\":462"));
    assert!(sse_text.contains("data: [DONE]\n\n"));

    // 2. Client disconnect aborts upstream SSE stream.
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let dropped_c = dropped.clone();
    let stall_mock = spawn_mock(move |rec| {
        let dropped_c = dropped_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            let flag = DropFlag(dropped_c);
            let stream = futures::stream::unfold((flag, 0u8), |(flag, step)| async move {
                if step == 0 {
                    let first = concat!(
                        "event: message_start\n",
                        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_d\",\"model\":\"claude-sonnet-5-5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
                        "event: content_block_start\n",
                        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n"
                    );
                    Some((Ok::<Bytes, std::io::Error>(Bytes::from(first)), (flag, 1)))
                } else {
                    std::future::pending::<()>().await;
                    None
                }
            });
            let mut r = Response::new(Body::from_stream(stream));
            *r.status_mut() = StatusCode::OK;
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/event-stream"));
            r
        }
    })
    .await;

    let gw_disc = spawn_sub_gateway(
        r#"subscriptions = ["anthropic/*"]"#,
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&stall_mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let mut disc_resp = post_chat(
        &gw_disc,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(disc_resp.status(), 200);
    let first_chunk = disc_resp.chunk().await.unwrap();
    assert!(first_chunk.is_some());
    assert!(!dropped.load(Ordering::SeqCst));
    drop(disc_resp);

    let wait_until = tokio::time::Instant::now() + Duration::from_secs(5);
    while !dropped.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < wait_until,
            "upstream mock never observed disconnect"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn failing_usage_write_does_not_fail_request_and_real_acl_works() {
    struct FailUsageAcl;
    impl FolderAccess for FailUsageAcl {
        fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
            Err("simulated ACL denial".to_string())
        }
        fn restrict_file(&self, _file: &Path) -> Result<(), String> {
            Ok(())
        }
    }

    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1/models" {
            return json_resp(200, models_payload());
        }
        let mut r = json_resp(
            200,
            json!({
                "id": "msg_acl",
                "model": "claude-sonnet-5-5",
                "content": [{"type": "text", "text": "still succeeds"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 2, "output_tokens": 2}
            }),
        );
        r.headers_mut().insert(
            "anthropic-ratelimit-unified-5h-utilization",
            HeaderValue::from_static("0.5"),
        );
        r
    })
    .await;

    // Seed login with SystemFolderAccess first, then run gateway with failing FolderAccess on usage write.
    let dir = tempfile::tempdir().unwrap();
    let config: Config = toml::from_str(&format!(
        r#"
[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
subscriptions = ["anthropic/*"]
"#
    ))
    .unwrap();
    let seed_store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(SystemFolderAccess));
    seed_store
        .save_login(OAuthTokenState {
            access: Secret::new(INITIAL_ACCESS),
            refresh: Secret::new(INITIAL_REFRESH),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();

    let runtime_store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(FailUsageAcl));
    let provider = AnthropicSubscription::with_store_and_endpoints(runtime_store, endpoints_for(&mock.base));
    let mut reg = SubscriptionRegistry::new();
    reg.insert("anthropic", Arc::new(provider));

    let dir_path = dir.path().to_path_buf();
    let app = gateway::api::router_with_subscriptions(config, dir_path.clone(), Arc::new(reg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    let resp = client()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .json(&json!({
            "model": "anthropic/claude-sonnet-5-5",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "still succeeds");
    assert!(!dir_path.join("subscriptions/anthropic.usage.json").exists());
}

#[tokio::test]
async fn thinking_omit_mid_stream_error_and_deadline_bounds() {
    let mode = Arc::new(Mutex::new("omit_ok"));
    let mode_c = mode.clone();
    let mock = spawn_mock(move |rec| {
        let mode = mode_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            let sent: Value = serde_json::from_slice(&rec.body).unwrap();
            assert_eq!(
                sent["thinking"],
                json!({"type": "adaptive", "display": "omitted"})
            );
            let cur = *mode.lock().unwrap();
            match cur {
                "omit_ok" => json_resp(
                    200,
                    json!({
                        "id": "msg_omit",
                        "model": "claude-sonnet-5-5",
                        "content": [
                            {"type": "thinking", "thinking": "hidden", "signature": "s"},
                            {"type": "redacted_thinking", "data": "x"},
                            {"type": "text", "text": "visible"}
                        ],
                        "stop_reason": "end_turn",
                        "usage": {"input_tokens": 5, "output_tokens": 3}
                    }),
                ),
                "mid_stream_error" => {
                    let sse = concat!(
                        "event: message_start\n",
                        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_e\",\"model\":\"claude-sonnet-5-5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
                        "event: error\n",
                        "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n"
                    );
                    let mut r = Response::new(Body::from(sse));
                    *r.status_mut() = StatusCode::OK;
                    r.headers_mut()
                        .insert("content-type", HeaderValue::from_static("text/event-stream"));
                    r
                }
                "stall_headers" => {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    json_resp(200, json!({}))
                }
                _ => unreachable!(),
            }
        }
    })
    .await;

    let gw = spawn_sub_gateway(
        "subscriptions = [\"anthropic/*\"]\ndeadline_seconds = 1",
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Omit,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    // 1. thinking = "omit" omits reasoning_content.
    let r1 = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["choices"][0]["message"]["content"], "visible");
    assert!(b1["choices"][0]["message"].get("reasoning_content").is_none());

    // 2. Mid-stream event: error becomes OpenAI error event + [DONE].
    *mode.lock().unwrap() = "mid_stream_error";
    let r2 = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(r2.status(), 200);
    let sse = r2.text().await.unwrap();
    assert!(sse.contains("overloaded_error"));
    assert!(sse.contains("data: [DONE]\n\n"));

    // 3. Stalled upstream hits profile deadline_seconds -> 502 upstream_unavailable.
    *mode.lock().unwrap() = "stall_headers";
    let r3 = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(r3.status(), 502);
    let b3: Value = r3.json().await.unwrap();
    assert_eq!(b3["error"]["code"], "upstream_unavailable");
}

#[tokio::test]
async fn stream_closes_immediately_after_message_stop_when_upstream_stays_open() {
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let upstream_dropped = Arc::new(AtomicBool::new(false));
    let upstream_dropped_c = upstream_dropped.clone();
    let mock = spawn_mock(move |rec| {
        let dropped_c = upstream_dropped_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            let flag = DropFlag(dropped_c);
            let stream = futures::stream::unfold((flag, 0u8), |(flag, step)| async move {
                if step == 0 {
                    let payload = concat!(
                        "event: message_start\n",
                        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_end\",\"model\":\"claude-sonnet-5-5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
                        "event: content_block_start\n",
                        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"done\"}}\n\n",
                        "event: content_block_stop\n",
                        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                        "event: message_delta\n",
                        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
                        "event: message_stop\n",
                        "data: {\"type\":\"message_stop\"}\n\n"
                    );
                    Some((Ok::<Bytes, std::io::Error>(Bytes::from(payload)), (flag, 1)))
                } else {
                    std::future::pending::<()>().await;
                    None
                }
            });
            let mut r = Response::new(Body::from_stream(stream));
            *r.status_mut() = StatusCode::OK;
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/event-stream"));
            r
        }
    })
    .await;

    let gw = spawn_sub_gateway(
        "subscriptions = [\"anthropic/*\"]\ndeadline_seconds = 10",
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
        Some(&mock.base),
        true,
        Arc::new(NoopFolderAccess),
    )
    .await;

    let started = std::time::Instant::now();
    let resp = post_chat(
        &gw,
        json!({
            "model": "anthropic/claude-sonnet-5-5",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("data: [DONE]\n\n"));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "stream hung after message_stop: {:?}",
        started.elapsed()
    );

    let wait_until = tokio::time::Instant::now() + Duration::from_secs(2);
    while !upstream_dropped.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < wait_until,
            "upstream response was not dropped after message_stop"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn models_hides_disallowed_subscription_aliases_and_orion_never_routes_to_sub() {
    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1/models" {
            return json_resp(200, models_payload());
        }
        panic!("subscription upstream must not be called for disallowed alias or orion");
    })
    .await;

    // Construct Config directly (bypassing Config::load_from_str) to test runtime defence-in-depth
    // when an alias named `orion` points to a subscription, plus disallowed subscription aliases.
    let dir = tempfile::tempdir().unwrap();
    let mut config: Config = toml::from_str(&format!(
        r#"
[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
allowed_agents = ["fake"]
subscriptions = ["anthropic/claude-sonnet-5-5"]

[profiles.cli.aliases]
orion = "anthropic/claude-sonnet-5-5"
opus = "anthropic/claude-opus-5-5"
sonnet = "anthropic/claude-sonnet-5-5"
"#
    ))
    .unwrap();
    config.subscriptions.insert(
        "anthropic".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );

    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopFolderAccess));
    let provider = AnthropicSubscription::with_store_and_endpoints(store, endpoints_for(&mock.base));
    let mut reg = SubscriptionRegistry::new();
    reg.insert("anthropic", Arc::new(provider));

    let app = gateway::api::router_with_subscriptions(config, dir.path().to_path_buf(), Arc::new(reg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    let _guard = ServerGuard::new(tx, dir);

    // 1. `orion` goes to FakeAdapter (not subscription).
    let orion_resp = client()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .json(&json!({"model": "orion", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(orion_resp.status(), 200);
    assert!(orion_resp.headers().get("x-gateway-upstream").is_none());

    // 2. Disallowed subscription alias returns 404 on chat and is omitted from /v1/models.
    let opus_resp = client()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .json(&json!({"model": "opus", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(opus_resp.status(), 404);

    let models_resp = client()
        .get(format!("http://127.0.0.1:{port}/v1/models"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .send()
        .await
        .unwrap();
    assert_eq!(models_resp.status(), 200);
    let models_json: Value = models_resp.json().await.unwrap();
    let ids: Vec<&str> = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(!ids.contains(&"opus"), "disallowed alias listed: {ids:?}");
    assert!(ids.contains(&"sonnet"), "allowed alias missing: {ids:?}");
}

#[tokio::test]
async fn usage_cache_write_is_bounded_by_deadline_and_one_second_cap() {
    let dir = tempfile::tempdir().unwrap();
    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopFolderAccess))
        .with_clock(Arc::new(|| 1_000_000));
    store
        .save_login(OAuthTokenState {
            access: Secret::new(INITIAL_ACCESS),
            refresh: Secret::new(INITIAL_REFRESH),
            expires_at_unix: 2_000_000,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();

    let lock_path = dir.path().join("subscriptions").join("anthropic.lock");
    let lock_path_c = lock_path.clone();

    let mock = spawn_mock(move |rec| {
        let lock_path = lock_path_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, json!({"data": []}));
            }
            let held = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)
                .unwrap();
            held.lock().unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                drop(held);
            });
            let mut r = json_resp(
                200,
                json!({
                    "id": "msg_lock",
                    "model": "claude-sonnet-5-5",
                    "content": [{"type": "text", "text": "ok"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 1, "output_tokens": 1}
                }),
            );
            r.headers_mut().insert(
                "anthropic-ratelimit-unified-5h-utilization",
                HeaderValue::from_static("0.5"),
            );
            r
        }
    })
    .await;

    let provider = AnthropicSubscription::with_store_and_endpoints(store, endpoints_for(&mock.base));
    let _ = provider.model_ids().await;

    let body = json!({
        "model": "anthropic/claude-sonnet-5-5",
        "messages": [{"role": "user", "content": "hi"}]
    })
    .to_string();

    // 1. Short request deadline (400 ms) bounds usage write when lock is held 3 s.
    let started = std::time::Instant::now();
    let _ = provider
        .attempt(
            "claude-sonnet-5-5",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: body.as_bytes(),
                deadline: Duration::from_millis(400),
            },
        )
        .await;
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "usage write exceeded 400ms deadline: {:?}",
        started.elapsed()
    );

    // 2. Wait for lock release, then test the 1 s cap with a longer 5 s deadline (lock held 3 s).
    tokio::time::sleep(Duration::from_secs(3)).await;
    let started2 = std::time::Instant::now();
    let attempt2 = provider
        .attempt(
            "claude-sonnet-5-5",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: body.as_bytes(),
                deadline: Duration::from_secs(5),
            },
        )
        .await;
    assert_eq!(attempt2.status(), 200);
    assert!(
        started2.elapsed() < Duration::from_millis(1600),
        "usage write exceeded 1s cap: {:?}",
        started2.elapsed()
    );
}
