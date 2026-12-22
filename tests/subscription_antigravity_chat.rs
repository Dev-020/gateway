//! Step B2 tests: Antigravity chat completions, error mapping, /v1/models,
//! cold catalog, endpoint memory, deadline, disconnect, socket hang guard,
//! `orion` alias refusal, and mixed chains with reset-time cooldown.

mod support;

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures::StreamExt;
use gateway::config::{Config, ThinkingOutputMode};
use gateway::passthrough::PassthroughOptions;
use gateway::secret::Secret;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::antigravity::{
    ANTIGRAVITY_CLI_USER_AGENT, AntigravityEndpoints, AntigravitySubscription,
};
use gateway::subscriptions::oauth::{FolderAccess, OAuthTokenState, TokenStore};
use gateway::subscriptions::{SubscriptionProvider, SubscriptionRegistry, SubscriptionRequest};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use tokio::sync::{Notify, oneshot};
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

const GATEWAY_TOKEN: &str = "test-ag-b2-token-0123456789abcdef01234567";
const INITIAL_ACCESS: &str = "ya29.CANARY-AG-B2-ACCESS-111";
const INITIAL_REFRESH: &str = "1//CANARY-AG-B2-REFRESH-222";
const REFRESHED_ACCESS: &str = "ya29.CANARY-AG-B2-REFRESHED-333";
const CANARY_PROJECT: &str = "proj-canary-antigravity-9999";

#[derive(Clone, Debug)]
struct Rec {
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
}

struct Mock {
    base: String,
    recs: Arc<Mutex<Vec<Rec>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Mock {
    fn recs(&self) -> Vec<Rec> {
        self.recs.lock().unwrap().clone()
    }

    fn count_path(&self, path: &str) -> usize {
        self.recs().iter().filter(|r| r.path == path).count()
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn spawn_mock<F, Fut>(f: F) -> Mock
where
    F: Fn(Rec) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let recs = Arc::new(Mutex::new(Vec::new()));
    let recs_c = Arc::clone(&recs);
    let f = Arc::new(f);
    let app = Router::new().fallback(move |req: axum::extract::Request| {
        let recs = Arc::clone(&recs_c);
        let f = Arc::clone(&f);
        async move {
            let (parts, body) = req.into_parts();
            let body = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
            let rec = Rec {
                path: parts.uri.path().to_string(),
                query: parts.uri.query().map(str::to_string),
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
    Mock {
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

fn sse_resp(events: Vec<String>) -> Response {
    let payload = events.join("");
    let mut r = Response::new(Body::from(payload));
    *r.status_mut() = StatusCode::OK;
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("text/event-stream"));
    r
}

fn ag_sse_text(model: &str, text: &str, thought: Option<&str>) -> Vec<String> {
    let mut parts = Vec::new();
    if let Some(th) = thought {
        parts.push(json!({ "thought": true, "text": th }));
    }
    parts.push(json!({ "text": text }));
    vec![format!(
        "data: {}\n\n",
        json!({
            "response": {
                "candidates": [{
                    "content": { "role": "model", "parts": parts },
                    "finishReason": "STOP"
                }],
                "usageMetadata": {
                    "promptTokenCount": 10,
                    "candidatesTokenCount": 5,
                    "thoughtsTokenCount": if thought.is_some() { 3 } else { 0 },
                    "totalTokenCount": if thought.is_some() { 18 } else { 15 }
                },
                "modelVersion": model,
                "responseId": "resp_ag_plain"
            }
        })
    )]
}

fn sample_catalog() -> Value {
    json!({
        "models": {
            "tab_autocomplete": { "displayName": "Tab" },
            "gemini-3-flash-image": { "displayName": "Image" },
            "claude-opus-5-5-disabled": { "displayName": "Disabled" },
            "gemini-3-flash": {
                "displayName": "Gemini 3 Flash",
                "supportsThinking": false,
                "supportsImages": true
            },
            "gemini-4-hydrogen-low": {
                "displayName": "Gemini 4 Hydrogen Low",
                "supportsThinking": true,
                "supportsImages": true
            },
            "claude-sonnet-5-5-low": {
                "displayName": "Claude Sonnet 5.5 Low",
                "supportsThinking": true,
                "supportsImages": true
            }
        }
    })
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
                .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
        );
        let _ = tracing::subscriber::set_global_default(sub);
        buf
    })
}

struct TestGw {
    base: String,
    logs: &'static LogBuffer,
    _guard: ServerGuard,
}

fn ag_endpoints(base: &str) -> AntigravityEndpoints {
    AntigravityEndpoints {
        authorize_url: format!("{base}/oauth/auth"),
        token_url: format!("{base}/oauth/token"),
        base_urls: vec![base.to_string()],
        headless_redirect_url: "http://localhost:51121/oauth-callback".to_string(),
        loopback_port: 51121,
        client_id: "test-client-id".to_string(),
        client_secret: "GOCSPX-CANARY-CLIENT-SECRET".to_string(),
        scopes: "scope".to_string(),
    }
}

async fn seed_ag_state(
    dir: &Path,
    name: &str,
    now_unix: u64,
    expires_at: u64,
    project_id: Option<&str>,
    eligibility: Option<&str>,
) -> TokenStore {
    let store = TokenStore::new_with_isolated_in_process_lock(dir, name)
        .with_folder_access(Arc::new(NoopFolderAccess))
        .with_clock(Arc::new(move || now_unix));
    store
        .save_login(OAuthTokenState {
            access: Secret::new(INITIAL_ACCESS),
            refresh: Secret::new(INITIAL_REFRESH),
            expires_at_unix: expires_at,
            account_label: None,
            project_id: project_id.map(str::to_string),
            eligibility: eligibility.map(str::to_string),
        })
        .await
        .unwrap();
    store
}

async fn spawn_ag_gw(
    toml_body: &str,
    entries: Vec<(&str, AntigravitySubscription)>,
    anthropic_entry: Option<(&str, AnthropicSubscription)>,
    clock: Option<Arc<dyn Fn() -> Instant + Send + Sync>>,
) -> TestGw {
    let dir = tempfile::tempdir().unwrap();
    let config: Config = Config::load_from_str(toml_body).expect("valid config");
    let mut reg = SubscriptionRegistry::new();
    for (name, sub) in entries {
        reg.insert(name, Arc::new(sub));
    }
    if let Some((name, sub)) = anthropic_entry {
        reg.insert(name, Arc::new(sub));
    }
    let options = PassthroughOptions {
        model_cache_ttl: Duration::from_secs(300),
        clock: clock.unwrap_or_else(|| Arc::new(Instant::now)),
    };
    let logs = ensure_global_logs();
    let app = gateway::api::router_with_passthrough_and_subscriptions(
        config,
        dir.path().to_path_buf(),
        options,
        Arc::new(reg),
    );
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
    TestGw {
        base: format!("http://127.0.0.1:{port}"),
        logs,
        _guard: ServerGuard::new(tx, dir),
    }
}

async fn post_chat(base: &str, body: Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await
        .unwrap()
}

fn assert_no_canary_leaks(text: &str) {
    for leak in [
        INITIAL_ACCESS,
        INITIAL_REFRESH,
        REFRESHED_ACCESS,
        CANARY_PROJECT,
        "GOCSPX-CANARY-CLIENT-SECRET",
        "https://accounts.google.com/verify-canary",
        "secret-user@example.com",
    ] {
        assert!(!text.contains(leak), "leaked sensitive value '{leak}' in: {text}");
    }
}

#[tokio::test]
async fn plain_streaming_and_non_streaming_and_two_round_tool_conversation_and_headers() {
    let dir = tempfile::tempdir().unwrap();
    let round = Arc::new(AtomicUsize::new(0));
    let round_c = Arc::clone(&round);
    let sig = "EqsBCqgBAVjVB3u3LGmlWY5fjf33jIi7VjTUz06YFY2KFKaAyVkr4bcUZsAT04Us+dLBqqVx/8hmKBBO+qo/mOm32oB9xpjijPmg+as3KbJ8BbQIHIWl8l5VK4gCXRb0jafkiRM/de7wpXQeZs3oSD58ErJYJwR09OpDLI3Rf+9IKhiIh/5HW+mUea59D34QnGn2mJ5GuRkb0n5HM8hwkiRTNH3CLNQIxqACMNI+";

    let mock = spawn_mock(move |rec| {
        let round_c = Arc::clone(&round_c);
        async move {
            assert_eq!(rec.path, "/v1internal:streamGenerateContent");
            assert_eq!(rec.query.as_deref(), Some("alt=sse"));
            assert_eq!(
                rec.headers.get("authorization").and_then(|v| v.to_str().ok()),
                Some(format!("Bearer {INITIAL_ACCESS}").as_str())
            );
            assert_eq!(
                rec.headers.get("user-agent").and_then(|v| v.to_str().ok()),
                Some(ANTIGRAVITY_CLI_USER_AGENT)
            );
            let req_json: Value = serde_json::from_slice(&rec.body).unwrap();
            assert_eq!(req_json["project"], CANARY_PROJECT);
            assert!(req_json.get("requestType").is_none());

            let step = round_c.fetch_add(1, Ordering::SeqCst);
            match step {
                // 1. Plain streaming
                0 => sse_resp(ag_sse_text("gemini-4-hydrogen-low", "Hello!", Some("ponder"))),
                // 2. Plain non-streaming
                1 => sse_resp(ag_sse_text("gemini-4-hydrogen-low", "NonStream!", None)),
                // 3. Tool round 1 -> returns functionCall with 232-char thoughtSignature
                2 => sse_resp(vec![format!(
                    "data: {}\n\n",
                    json!({
                        "response": {
                            "candidates": [{
                                "content": {
                                    "role": "model",
                                    "parts": [{
                                        "thoughtSignature": sig,
                                        "functionCall": {
                                            "name": "get_weather",
                                            "args": { "city": "Tokyo" },
                                            "id": "call_14736953947565713651"
                                        }
                                    }]
                                },
                                "finishReason": "STOP"
                            }],
                            "usageMetadata": { "promptTokenCount": 50, "candidatesTokenCount": 16, "totalTokenCount": 66 },
                            "modelVersion": "gemini-3-flash",
                            "responseId": "resp_t1"
                        }
                    })
                )]),
                // 4. Tool round 2 -> verify mock received exact thoughtSignature on functionCall part and stripped id on functionResponse
                _ => {
                    let contents = req_json["request"]["contents"].as_array().unwrap();
                    assert_eq!(contents.len(), 3);
                    let model_part = &contents[1]["parts"][0];
                    assert_eq!(model_part["functionCall"]["id"], "call_14736953947565713651");
                    assert_eq!(model_part["thoughtSignature"], sig);
                    let fr = &contents[2]["parts"][0]["functionResponse"];
                    assert_eq!(fr["name"], "get_weather");
                    assert_eq!(fr["id"], "call_14736953947565713651");
                    assert_eq!(fr["response"], json!({ "temp": "22C" }));
                    sse_resp(ag_sse_text("gemini-3-flash", "22C in Tokyo.", None))
                }
            }
        }
    })
    .await;

    let store = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let sub = AntigravitySubscription::with_store_and_endpoints(store, ag_endpoints(&mock.base));
    let toml = format!(
        r#"
[subscriptions.antigravity]
type = "antigravity"

[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
subscriptions = ["antigravity/*"]
"#
    );
    let gw = spawn_ag_gw(&toml, vec![("antigravity", sub)], None, None).await;

    // 1. Plain streaming
    let r_stream = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-4-hydrogen-low",
            "messages": [{"role": "user", "content": "Hi"}],
            "stream": true,
            "stream_options": {"include_usage": true}
        }),
    )
    .await;
    assert_eq!(r_stream.status(), 200);
    assert_eq!(
        r_stream
            .headers()
            .get("x-gateway-upstream")
            .and_then(|v| v.to_str().ok()),
        Some("antigravity/gemini-4-hydrogen-low")
    );
    assert!(r_stream.headers().get("x-gateway-tool-policy").is_none());
    let stream_text = r_stream.text().await.unwrap();
    assert!(stream_text.contains("\"reasoning_content\":\"ponder\""));
    assert!(stream_text.contains("\"content\":\"Hello!\""));
    assert!(stream_text.contains("\"total_tokens\":18"));
    assert!(stream_text.contains("data: [DONE]"));

    // 2. Plain non-streaming
    let r_plain = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-4-hydrogen-low",
            "messages": [{"role": "user", "content": "Hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(r_plain.status(), 200);
    assert_eq!(
        r_plain
            .headers()
            .get("x-gateway-upstream")
            .and_then(|v| v.to_str().ok()),
        Some("antigravity/gemini-4-hydrogen-low")
    );
    assert!(r_plain.headers().get("x-gateway-tool-policy").is_none());
    let plain_json: Value = r_plain.json().await.unwrap();
    assert_eq!(plain_json["choices"][0]["message"]["content"], "NonStream!");

    // 3. Two-round tool conversation (no catalog call happened — cold catalog works!)
    let r1 = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-3-flash",
            "messages": [{"role": "user", "content": "Weather in Tokyo?"}],
            "tools": [{"type": "function", "function": {"name": "get_weather", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}]
        }),
    )
    .await;
    assert_eq!(r1.status(), 200);
    let r1_json: Value = r1.json().await.unwrap();
    let msg1 = &r1_json["choices"][0]["message"];
    let encoded_id = msg1["tool_calls"][0]["id"].as_str().unwrap().to_string();
    assert!(encoded_id.starts_with("call_14736953947565713651~"));

    let r2 = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-3-flash",
            "messages": [
                {"role": "user", "content": "Weather in Tokyo?"},
                msg1,
                {"role": "tool", "tool_call_id": encoded_id, "content": "{\"temp\":\"22C\"}"}
            ],
            "tools": [{"type": "function", "function": {"name": "get_weather", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}]
        }),
    )
    .await;
    assert_eq!(r2.status(), 200);
    let r2_json: Value = r2.json().await.unwrap();
    assert_eq!(r2_json["choices"][0]["message"]["content"], "22C in Tokyo.");

    assert_no_canary_leaks(&gw.logs.text());
}

#[tokio::test]
async fn not_eligible_account_never_calls_network_and_returns_502() {
    let dir = tempfile::tempdir().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_c = Arc::clone(&hits);
    let mock = spawn_mock(move |_rec| {
        let hits_c = Arc::clone(&hits_c);
        async move {
            hits_c.fetch_add(1, Ordering::SeqCst);
            json_resp(StatusCode::OK.as_u16(), json!({}))
        }
    })
    .await;

    // Case A: missing project_id
    let store_no_proj = seed_ag_state(
        dir.path(),
        "antigravity-noproj",
        1_000_000,
        u64::MAX / 2,
        None,
        Some("validation_required"),
    )
    .await;
    let sub_no_proj =
        AntigravitySubscription::with_store_and_endpoints(store_no_proj, ag_endpoints(&mock.base));

    // Case B: project_id present but eligibility != "ok"
    let store_bad_elig = seed_ag_state(
        dir.path(),
        "antigravity-badelig",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ineligible"),
    )
    .await;
    let sub_bad_elig =
        AntigravitySubscription::with_store_and_endpoints(store_bad_elig, ag_endpoints(&mock.base));

    let req_body = br#"{"model":"antigravity/gemini-3-flash","messages":[{"role":"user","content":"hi"}]}"#;
    for (name, sub) in [
        ("antigravity-noproj", sub_no_proj),
        ("antigravity-badelig", sub_bad_elig),
    ] {
        let att = sub
            .attempt(
                "gemini-3-flash",
                SubscriptionRequest {
                    profile_name: "cli",
                    raw_body: req_body,
                    deadline: Duration::from_secs(5),
                },
            )
            .await;
        assert_eq!(att.status(), 502);
        assert!(att.falls_back());
        assert_eq!(att.retry_after(), None);
        let resp = att.into_response();
        assert_eq!(
            resp.headers()
                .get("x-gateway-upstream")
                .and_then(|v| v.to_str().ok()),
            Some(format!("{name}/gemini-3-flash").as_str())
        );
        assert!(resp.headers().get("x-gateway-tool-policy").is_none());
        let bytes = axum::body::to_bytes(resp.into_body(), 16 * 1024).await.unwrap();
        let err: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(err["error"]["code"], "subscription_not_eligible");
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("gateway sub login {name}"))
        );
        assert_no_canary_leaks(&String::from_utf8_lossy(&bytes));
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0, "must never call network");
}

#[tokio::test]
async fn error_mappings_401_once_no_403_refresh_404_429_400_5xx_and_invalid_grant() {
    let dir = tempfile::tempdir().unwrap();
    let mode = Arc::new(Mutex::new("sub_req_403"));
    let mode_c = Arc::clone(&mode);
    let token_hits = Arc::new(AtomicUsize::new(0));
    let token_hits_c = Arc::clone(&token_hits);
    let api_hits = Arc::new(AtomicUsize::new(0));
    let api_hits_c = Arc::clone(&api_hits);

    let mock = spawn_mock(move |rec| {
        let mode_c = Arc::clone(&mode_c);
        let token_hits_c = Arc::clone(&token_hits_c);
        let api_hits_c = Arc::clone(&api_hits_c);
        async move {
            if rec.path == "/oauth/token" {
                token_hits_c.fetch_add(1, Ordering::SeqCst);
                if *mode_c.lock().unwrap() == "invalid_grant" {
                    return json_resp(
                        400,
                        json!({ "error": "invalid_grant", "error_description": "revoked for secret-user@example.com" }),
                    );
                }
                return json_resp(
                    200,
                    json!({ "access_token": REFRESHED_ACCESS, "expires_in": 3599, "token_type": "Bearer" }),
                );
            }

            let call_num = api_hits_c.fetch_add(1, Ordering::SeqCst);
            let cur = *mode_c.lock().unwrap();
            match cur {
                "sub_req_403" => json_resp(
                    403,
                    json!({
                        "error": {
                            "code": 403,
                            "message": "Verify https://accounts.google.com/verify-canary",
                            "status": "PERMISSION_DENIED",
                            "details": [{ "reason": "SUBSCRIPTION_REQUIRED" }]
                        }
                    }),
                ),
                "other_403" => json_resp(403, json!({ "error": { "code": 403, "message": "Forbidden" } })),
                "401_then_ok" => {
                    if call_num == 0 {
                        json_resp(401, json!({ "error": { "code": 401 } }))
                    } else {
                        assert_eq!(
                            rec.headers.get("authorization").and_then(|v| v.to_str().ok()),
                            Some(format!("Bearer {REFRESHED_ACCESS}").as_str())
                        );
                        sse_resp(ag_sse_text("gemini-3-flash", "Recovered", None))
                    }
                }
                "401_twice" => json_resp(401, json!({ "error": { "code": 401 } })),
                "404" => json_resp(
                    404,
                    json!({ "error": { "code": 404, "message": "Requested entity was not found." } }),
                ),
                "429_delay" => json_resp(
                    429,
                    json!({
                        "error": {
                            "code": 429,
                            "message": "Quota exhausted",
                            "details": [{ "retryDelay": "12.5s" }]
                        }
                    }),
                ),
                "429_num" => json_resp(
                    429,
                    json!({
                        "error": {
                            "code": 429,
                            "details": [{ "retryDelay": 30 }]
                        }
                    }),
                ),
                "429_header" => {
                    let mut r = json_resp(429, json!({ "error": { "code": 429 } }));
                    r.headers_mut()
                        .insert("retry-after", HeaderValue::from_static("45"));
                    r
                }
                "429_reset_time" => json_resp(
                    429,
                    json!({
                        "error": {
                            "code": 429,
                            "details": [{ "metadata": { "resetTime": "2026-12-13T00:05:00Z" } }]
                        }
                    }),
                ),
                "400_secret" => json_resp(
                    400,
                    json!({
                        "error": {
                            "code": 400,
                            "message": format!("LEAKY_UPSTREAM_TEXT {CANARY_PROJECT} secret-user@example.com")
                        }
                    }),
                ),
                "503" => json_resp(503, json!({ "error": { "code": 503, "message": "Overloaded" } })),
                _ => json_resp(500, json!({})),
            }
        }
    })
    .await;

    // 2026-12-13T00:00:00Z = 1_797_120_000? Let's just use `now_unix` matching `2026-12-13T00:00:00Z`:
    // Use `parse_rfc3339` indirectly via exact known epoch or compute:
    // Actually we can check exact epoch by computing days from 1970-01-01 or testing relative delta via resetTime!
    // Let's compute exact epoch for 2026-12-13T00:00:00Z:
    // Days from 1970-01-01 to 2026-12-13: 20800 days * 86400 = 1_797_120_000 (let's verify: 56 years = 56*365 + 14 leap days (1972..2024) = 20440+14 = 20454 to 2026-01-01, + 346 days to Dec 13 = 20800! 20800*86400 = 1_797_120_000).
    let now_unix = 1_797_120_000_u64;
    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "antigravity")
        .with_folder_access(Arc::new(NoopFolderAccess))
        .with_clock(Arc::new(move || now_unix));
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ag_endpoints(&mock.base));
    let req_bytes =
        br#"{"model":"antigravity/unknown-model-99","messages":[{"role":"user","content":"hi"}]}"#;
    let make_req = || SubscriptionRequest {
        profile_name: "cli",
        raw_body: req_bytes,
        deadline: Duration::from_secs(5),
    };

    // 0. Not logged in -> 502 subscription_not_logged_in
    let att_unlogged = sub.attempt("unknown-model-99", make_req()).await;
    assert_eq!(att_unlogged.status(), 502);
    assert!(att_unlogged.falls_back());
    let b = axum::body::to_bytes(att_unlogged.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "subscription_not_logged_in"
    );

    // Save logged-in + eligible state
    store
        .save_login(OAuthTokenState {
            access: Secret::new(INITIAL_ACCESS),
            refresh: Secret::new(INITIAL_REFRESH),
            expires_at_unix: now_unix + 3600,
            account_label: None,
            project_id: Some(CANARY_PROJECT.to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .unwrap();

    // 1. 403 SUBSCRIPTION_REQUIRED -> 502 subscription_not_eligible, 0 refreshes
    *mode.lock().unwrap() = "sub_req_403";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 502);
    assert_eq!(token_hits.load(Ordering::SeqCst), 0);
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "subscription_not_eligible"
    );
    assert_no_canary_leaks(&String::from_utf8_lossy(&b));

    // 2. Other 403 -> 502 upstream_auth, 0 refreshes
    *mode.lock().unwrap() = "other_403";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 502);
    assert_eq!(token_hits.load(Ordering::SeqCst), 0);
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "upstream_auth"
    );

    // 3. 401 -> refreshes ONCE and succeeds
    *mode.lock().unwrap() = "401_then_ok";
    api_hits.store(0, Ordering::SeqCst);
    token_hits.store(0, Ordering::SeqCst);
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 200);
    assert_eq!(token_hits.load(Ordering::SeqCst), 1);
    assert_eq!(api_hits.load(Ordering::SeqCst), 2);

    // 4. 401 twice -> refreshes ONCE, returns 502 upstream_auth
    *mode.lock().unwrap() = "401_twice";
    api_hits.store(0, Ordering::SeqCst);
    token_hits.store(0, Ordering::SeqCst);
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 502);
    assert_eq!(token_hits.load(Ordering::SeqCst), 1);
    assert_eq!(api_hits.load(Ordering::SeqCst), 2);
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "upstream_auth"
    );

    // 5. 404 -> 404 model_not_found (unknown model NOT rejected locally!)
    *mode.lock().unwrap() = "404";
    api_hits.store(0, Ordering::SeqCst);
    let att = sub.attempt("unknown-model-99", make_req()).await;
    assert_eq!(api_hits.load(Ordering::SeqCst), 1, "must hit upstream for 404");
    assert_eq!(att.status(), 404);
    assert!(att.falls_back());
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "model_not_found"
    );

    // 6. 429 retryDelay "12.5s" and numeric 30 -> 429 with Retry-After and retry_after
    *mode.lock().unwrap() = "429_delay";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 429);
    assert_eq!(att.retry_after(), Some(Duration::from_secs_f64(12.5)));
    let resp = att.into_response();
    assert_eq!(
        resp.headers().get("retry-after").and_then(|v| v.to_str().ok()),
        Some("13")
    );

    *mode.lock().unwrap() = "429_num";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 429);
    assert_eq!(att.retry_after(), Some(Duration::from_secs(30)));
    let resp = att.into_response();
    assert_eq!(
        resp.headers().get("retry-after").and_then(|v| v.to_str().ok()),
        Some("30")
    );

    // 7. 429 Retry-After header -> preserved
    *mode.lock().unwrap() = "429_header";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 429);
    assert_eq!(att.retry_after(), Some(Duration::from_secs(45)));
    let resp = att.into_response();
    assert_eq!(
        resp.headers().get("retry-after").and_then(|v| v.to_str().ok()),
        Some("45")
    );

    // 8. 429 resetTime RFC 3339 -> 300s
    *mode.lock().unwrap() = "429_reset_time";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 429);
    assert_eq!(att.retry_after(), Some(Duration::from_secs(300)));
    let resp = att.into_response();
    assert_eq!(
        resp.headers().get("retry-after").and_then(|v| v.to_str().ok()),
        Some("300")
    );

    // 9. 400 -> 400 upstream_bad_request, upstream text NOT echoed
    *mode.lock().unwrap() = "400_secret";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 400);
    assert!(!att.falls_back());
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    let s = String::from_utf8_lossy(&b);
    assert!(!s.contains("LEAKY_UPSTREAM_TEXT"), "{s}");
    assert_no_canary_leaks(&s);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "upstream_bad_request"
    );

    // 10. 503 -> keeps 503 status
    *mode.lock().unwrap() = "503";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 503);
    assert!(att.falls_back());

    // 11. invalid_grant on expired token refresh -> 502 subscription_not_logged_in
    store
        .save_login(OAuthTokenState {
            access: Secret::new(INITIAL_ACCESS),
            refresh: Secret::new(INITIAL_REFRESH),
            expires_at_unix: now_unix - 10,
            account_label: None,
            project_id: Some(CANARY_PROJECT.to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .unwrap();
    *mode.lock().unwrap() = "invalid_grant";
    let att = sub.attempt("gemini-3-flash", make_req()).await;
    assert_eq!(att.status(), 502);
    let b = axum::body::to_bytes(att.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    let s = String::from_utf8_lossy(&b);
    assert_no_canary_leaks(&s);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "subscription_not_logged_in"
    );
}

#[tokio::test]
async fn endpoint_fallback_memory_one_deadline_and_network_failure() {
    let dir = tempfile::tempdir().unwrap();
    let bad_hits = Arc::new(AtomicUsize::new(0));
    let bad_hits_c = Arc::clone(&bad_hits);
    let bad_mock = spawn_mock(move |_rec| {
        let bad_hits_c = Arc::clone(&bad_hits_c);
        async move {
            bad_hits_c.fetch_add(1, Ordering::SeqCst);
            let mut r = Response::new(Body::from("<html>UberProxy 403</html>"));
            *r.status_mut() = StatusCode::FORBIDDEN;
            r.headers_mut()
                .insert("content-type", HeaderValue::from_static("text/html"));
            r
        }
    })
    .await;

    let good_hits = Arc::new(AtomicUsize::new(0));
    let good_hits_c = Arc::clone(&good_hits);
    let good_mock = spawn_mock(move |rec| {
        let good_hits_c = Arc::clone(&good_hits_c);
        async move {
            if rec.path == "/oauth/token" {
                tokio::time::sleep(Duration::from_millis(180)).await;
                return json_resp(
                    200,
                    json!({ "access_token": REFRESHED_ACCESS, "expires_in": 3599 }),
                );
            }
            let n = good_hits_c.fetch_add(1, Ordering::SeqCst);
            if n >= 2 {
                // Slow 401 -> refresh -> slow retry exceeds single 300ms deadline
                tokio::time::sleep(Duration::from_millis(180)).await;
                if n == 2 {
                    return json_resp(401, json!({ "error": { "code": 401 } }));
                }
            }
            sse_resp(ag_sse_text("gemini-3-flash", "OK", None))
        }
    })
    .await;

    let store = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let mut ep = ag_endpoints(&good_mock.base);
    ep.base_urls = vec![bad_mock.base.clone(), good_mock.base.clone()];
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep);
    let req_bytes = br#"{"model":"antigravity/gemini-3-flash","messages":[{"role":"user","content":"hi"}]}"#;

    // 1. Endpoint 0 HTML 403 -> falls back to endpoint 1 and remembers it
    let a1 = sub
        .attempt(
            "gemini-3-flash",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: req_bytes,
                deadline: Duration::from_secs(5),
            },
        )
        .await;
    assert_eq!(a1.status(), 200);
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1);
    assert_eq!(good_hits.load(Ordering::SeqCst), 1);
    assert_eq!(sub.active_base_url(), Some(good_mock.base.as_str()));

    // 2. Second request goes straight to endpoint 1
    let a2 = sub
        .attempt(
            "gemini-3-flash",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: req_bytes,
                deadline: Duration::from_secs(5),
            },
        )
        .await;
    assert_eq!(a2.status(), 200);
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1);
    assert_eq!(good_hits.load(Ordering::SeqCst), 2);

    // 3. 401 + refresh + retry shares one 300ms deadline (180 + 180 > 300) -> 502 upstream_unavailable
    let t0 = Instant::now();
    let a3 = sub
        .attempt(
            "gemini-3-flash",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: req_bytes,
                deadline: Duration::from_millis(300),
            },
        )
        .await;
    let elapsed = t0.elapsed();
    assert_eq!(a3.status(), 502);
    assert!(elapsed < Duration::from_millis(550), "elapsed={elapsed:?}");
    let b = axum::body::to_bytes(a3.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["error"]["code"],
        "upstream_unavailable"
    );

    // 4. Dead endpoint (network error) -> 502 upstream_unavailable
    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = closed_listener.local_addr().unwrap().port();
    drop(closed_listener);
    let dead_ep = ag_endpoints(&format!("http://127.0.0.1:{dead_port}"));
    let sub_dead = AntigravitySubscription::with_store_and_endpoints(store, dead_ep);
    let a4 = sub_dead
        .attempt(
            "gemini-3-flash",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: req_bytes,
                deadline: Duration::from_secs(2),
            },
        )
        .await;
    assert_eq!(a4.status(), 502);
    let b4 = axum::body::to_bytes(a4.into_response().into_body(), 16 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&b4).unwrap()["error"]["code"],
        "upstream_unavailable"
    );
}

#[tokio::test]
async fn stream_ends_when_translator_finishes_and_client_disconnect_drops_upstream() {
    let dir = tempfile::tempdir().unwrap();
    let upstream_dropped = Arc::new(AtomicBool::new(false));
    let upstream_dropped_c = Arc::clone(&upstream_dropped);
    let disconnect_notify = Arc::new(Notify::new());
    let disconnect_notify_c = Arc::clone(&disconnect_notify);
    let first_chunk_sent = Arc::new(Notify::new());
    let first_chunk_sent_c = Arc::clone(&first_chunk_sent);
    let mode = Arc::new(Mutex::new("keep_open_after_stop"));
    let mode_c = Arc::clone(&mode);

    let mock = spawn_mock(move |_rec| {
        let upstream_dropped = Arc::clone(&upstream_dropped_c);
        let disconnect_notify = Arc::clone(&disconnect_notify_c);
        let first_chunk_sent = Arc::clone(&first_chunk_sent_c);
        let mode = *mode_c.lock().unwrap();
        async move {
            struct DropGuard(Arc<AtomicBool>, Arc<Notify>);
            impl Drop for DropGuard {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                    self.1.notify_waiters();
                }
            }
            let stream = futures::stream::unfold((0usize, Some(DropGuard(upstream_dropped, disconnect_notify))), move |(step, guard)| {
                let first_chunk_sent = Arc::clone(&first_chunk_sent);
                async move {
                    let _g = guard;
                    match (mode, step) {
                        ("keep_open_after_stop", 0) => {
                            let frame = ag_sse_text("gemini-3-flash", "DoneNow", None).pop().unwrap();
                            Some((Ok::<Bytes, std::io::Error>(Bytes::from(frame)), (1, _g)))
                        }
                        ("keep_open_after_stop", _) => {
                            // Keep HTTP socket open indefinitely after finishReason: "STOP"
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            None
                        }
                        (_, 0) => {
                            let frame = format!(
                                "data: {}\n\n",
                                json!({
                                    "response": {
                                        "candidates": [{ "content": { "role": "model", "parts": [{ "text": "part1" }] } }]
                                    }
                                })
                            );
                            first_chunk_sent.notify_waiters();
                            Some((Ok::<Bytes, std::io::Error>(Bytes::from(frame)), (1, _g)))
                        }
                        _ => {
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            None
                        }
                    }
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

    let store = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let sub = AntigravitySubscription::with_store_and_endpoints(store, ag_endpoints(&mock.base));
    let toml = format!(
        r#"
[subscriptions.antigravity]
type = "antigravity"

[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
deadline_seconds = 30
subscriptions = ["antigravity/*"]
"#
    );
    let gw = spawn_ag_gw(&toml, vec![("antigravity", sub)], None, None).await;

    // 1. Streaming closes immediately when finishReason arrives even though mock keeps socket open
    let t0 = Instant::now();
    let resp = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-3-flash",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true
        }),
    )
    .await;
    assert_eq!(resp.status(), 200);
    let body = tokio::time::timeout(Duration::from_secs(2), resp.text())
        .await
        .expect("stream must finish promptly without waiting for upstream EOF")
        .unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(body.contains("DoneNow"));
    assert!(body.contains("data: [DONE]"));

    // 2. Non-streaming ALSO closes immediately when finishReason arrives even though mock keeps socket open
    let t1 = Instant::now();
    let resp_ns = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-3-flash",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": false
        }),
    )
    .await;
    assert_eq!(resp_ns.status(), 200);
    let ns_json: Value = tokio::time::timeout(Duration::from_secs(2), resp_ns.json())
        .await
        .expect("non-streaming must finish promptly")
        .unwrap();
    assert!(t1.elapsed() < Duration::from_secs(2));
    assert_eq!(ns_json["choices"][0]["message"]["content"], "DoneNow");

    // 3. Client disconnect drops the upstream request promptly
    *mode.lock().unwrap() = "hang_mid_stream";
    upstream_dropped.store(false, Ordering::SeqCst);
    let resp_disc = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/gemini-3-flash",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": true
        }),
    )
    .await;
    assert_eq!(resp_disc.status(), 200);
    let mut byte_stream = resp_disc.bytes_stream();
    let _first = tokio::time::timeout(Duration::from_secs(2), byte_stream.next())
        .await
        .unwrap();
    drop(byte_stream);
    tokio::time::timeout(Duration::from_secs(2), disconnect_notify.notified())
        .await
        .expect("upstream stream must drop on client disconnect");
    assert!(upstream_dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn models_listing_filtering_allowlist_and_orion_alias_refusal() {
    // 1. Config rejects `orion` alias pointing to antigravity or an antigravity chain
    let bad_direct_toml = format!(
        r#"
[subscriptions.antigravity]
type = "antigravity"

[profiles.cli]
token = "{GATEWAY_TOKEN}"
subscriptions = ["antigravity/*"]
aliases = {{ orion = "antigravity/gemini-3-flash" }}
"#
    );
    let err1 = Config::load_from_str(&bad_direct_toml).unwrap_err();
    assert!(err1.to_string().contains("orion"), "{err1}");

    let bad_chain_toml = format!(
        r#"
[subscriptions.antigravity]
type = "antigravity"

[chains.gem]
models = ["antigravity/gemini-3-flash"]

[profiles.cli]
token = "{GATEWAY_TOKEN}"
models = ["gem"]
subscriptions = ["antigravity/*"]
aliases = {{ "orion/gemini" = "gem" }}
"#
    );
    let err2 = Config::load_from_str(&bad_chain_toml).unwrap_err();
    assert!(err2.to_string().contains("orion"), "{err2}");

    // 2. /v1/models listing, configured `models = [...]` filter, profile allowlist, disallowed alias hidden,
    //    and cold/failing catalog never blocks chat
    let dir = tempfile::tempdir().unwrap();
    let fail_catalog = Arc::new(AtomicBool::new(false));
    let fail_catalog_c = Arc::clone(&fail_catalog);
    let mock = spawn_mock(move |rec| {
        let fail_catalog_c = Arc::clone(&fail_catalog_c);
        async move {
            if rec.path == "/v1internal:fetchAvailableModels" {
                if fail_catalog_c.load(Ordering::SeqCst) {
                    return json_resp(500, json!({}));
                }
                return json_resp(200, sample_catalog());
            }
            sse_resp(ag_sse_text("gemini-3-flash", "Hi", None))
        }
    })
    .await;

    // Cold/failed catalog check on a fresh provider instance: chat still hits upstream and succeeds
    let cold_store = seed_ag_state(
        dir.path(),
        "antigravity-cold",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    fail_catalog.store(true, Ordering::SeqCst);
    let cold_sub = AntigravitySubscription::with_store_and_endpoints(cold_store, ag_endpoints(&mock.base));
    assert!(cold_sub.model_ids().await.is_empty());
    let cold_att = cold_sub
        .attempt(
            "gemini-3-flash",
            SubscriptionRequest {
                profile_name: "cli",
                raw_body:
                    br#"{"model":"antigravity/gemini-3-flash","messages":[{"role":"user","content":"hi"}]}"#,
                deadline: Duration::from_secs(5),
            },
        )
        .await;
    assert_eq!(cold_att.status(), 200);
    fail_catalog.store(false, Ordering::SeqCst);

    let store = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let sub = AntigravitySubscription::with_store_and_endpoints(store, ag_endpoints(&mock.base))
        .with_configured_models(Some(vec![
            "gemini-3-flash".to_string(),
            "claude-sonnet-5-5-low".to_string(),
        ]));

    let toml = format!(
        r#"
[subscriptions.antigravity]
type = "antigravity"
models = ["gemini-3-flash", "claude-sonnet-5-5-low"]

[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
subscriptions = ["antigravity/gemini-3-flash"]
aliases = {{ fast = "antigravity/gemini-3-flash", hidden_claude = "antigravity/claude-sonnet-5-5-low" }}
"#
    );
    let gw = spawn_ag_gw(&toml, vec![("antigravity", sub)], None, None).await;

    let models_resp = reqwest::Client::new()
        .get(format!("{}/v1/models", gw.base))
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
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"antigravity/gemini-3-flash"), "{ids:?}");
    assert!(ids.contains(&"fast"), "{ids:?}");
    assert!(!ids.contains(&"antigravity/gemini-4-hydrogen-low"), "{ids:?}");
    assert!(!ids.contains(&"antigravity/claude-sonnet-5-5-low"), "{ids:?}");
    assert!(!ids.contains(&"hidden_claude"), "{ids:?}");
    assert!(!ids.contains(&"antigravity/tab_autocomplete"), "{ids:?}");
    assert!(!ids.contains(&"antigravity/gemini-3-flash-image"), "{ids:?}");
    assert!(!ids.contains(&"antigravity/claude-opus-5-5-disabled"), "{ids:?}");

    // Chat with disallowed model -> 404 model_not_found
    let disallowed = post_chat(
        &gw.base,
        json!({
            "model": "antigravity/claude-sonnet-5-5-low",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(disallowed.status(), 404);
    let err: Value = disallowed.json().await.unwrap();
    assert_eq!(err["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn mixed_chain_antigravity_anthropic_passthrough_cooldown_cap_and_not_eligible_no_cooldown() {
    let dir = tempfile::tempdir().unwrap();
    let ag1_mode = Arc::new(Mutex::new("429_300s"));
    let ag1_mode_c = Arc::clone(&ag1_mode);
    let ag1_mock = spawn_mock(move |_rec| {
        let mode = *ag1_mode_c.lock().unwrap();
        async move {
            match mode {
                "429_300s" => json_resp(
                    429,
                    json!({ "error": { "code": 429, "details": [{ "retryDelay": "300s" }] } }),
                ),
                "429_2h" => json_resp(
                    429,
                    json!({ "error": { "code": 429, "details": [{ "retryDelay": "7200s" }] } }),
                ),
                "403_sub_req" => json_resp(
                    403,
                    json!({
                        "error": {
                            "code": 403,
                            "status": "PERMISSION_DENIED",
                            "details": [{ "reason": "SUBSCRIPTION_REQUIRED" }]
                        }
                    }),
                ),
                _ => sse_resp(ag_sse_text("gemini-3-flash", "from-ag1", None)),
            }
        }
    })
    .await;

    let ag2_mode = Arc::new(Mutex::new("ok"));
    let ag2_mode_c = Arc::clone(&ag2_mode);
    let ag2_mock = spawn_mock(move |_rec| {
        let mode = *ag2_mode_c.lock().unwrap();
        async move {
            match mode {
                "429" => json_resp(429, json!({ "error": { "code": 429 } })),
                _ => sse_resp(ag_sse_text("gemini-3-flash", "from-ag2", None)),
            }
        }
    })
    .await;

    let ant_mode = Arc::new(Mutex::new("429"));
    let ant_mode_c = Arc::clone(&ant_mode);
    let ant_mock = spawn_mock(move |_rec| {
        let mode = *ant_mode_c.lock().unwrap();
        async move {
            match mode {
                "429" => json_resp(
                    429,
                    json!({ "error": { "type": "rate_limit_error", "message": "busy" } }),
                ),
                _ => json_resp(
                    200,
                    json!({
                        "id": "msg_ant",
                        "model": "claude-sonnet-5-5",
                        "content": [{"type": "text", "text": "from-anthropic"}],
                        "stop_reason": "end_turn",
                        "usage": {"input_tokens": 1, "output_tokens": 1}
                    }),
                ),
            }
        }
    })
    .await;

    let pt_mock = spawn_mock(|_rec| async move {
        json_resp(
            200,
            json!({
                "id": "chatcmpl-pt",
                "object": "chat.completion",
                "created": 1,
                "model": "pt-model",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "from-passthrough"},
                    "finish_reason": "stop"
                }]
            }),
        )
    })
    .await;

    let s_ag1 = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let s_ag2 = seed_ag_state(
        dir.path(),
        "antigravity-free",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let s_ant = seed_ag_state(dir.path(), "anthropic", 1_000_000, u64::MAX / 2, None, None).await;

    let sub_ag1 = AntigravitySubscription::with_store_and_endpoints(s_ag1, ag_endpoints(&ag1_mock.base));
    let sub_ag2 = AntigravitySubscription::with_store_and_endpoints(s_ag2, ag_endpoints(&ag2_mock.base));
    let sub_ant = AnthropicSubscription::with_store_and_endpoints(
        s_ant,
        AnthropicEndpoints {
            messages_url: format!("{}/v1/messages", ant_mock.base),
            models_url: format!("{}/v1/models", ant_mock.base),
            ..AnthropicEndpoints::default()
        },
    );

    let toml = format!(
        r#"
[models.openai]
base_url = "{pt_base}"
models = ["pt-model"]

[subscriptions.antigravity]
type = "antigravity"

[subscriptions.antigravity-free]
type = "antigravity"

[subscriptions.anthropic]
type = "anthropic"

[chains.mixed]
models = [
  "antigravity/gemini-3-flash",
  "antigravity-free/gemini-3-flash",
  "anthropic/claude-sonnet-5-5",
  "openai/pt-model"
]
cooldown_seconds = 60

[chains.cap-test]
models = [
  "antigravity/gemini-3-flash",
  "openai/pt-model"
]
cooldown_seconds = 60

[chains.inelig-test]
models = [
  "antigravity/gemini-3-flash",
  "openai/pt-model"
]
cooldown_seconds = 60

[profiles.cli]
token = "{GATEWAY_TOKEN}"
tool_policy = "none"
models = ["mixed", "cap-test", "inelig-test", "openai/*"]
subscriptions = ["antigravity/*", "antigravity-free/*", "anthropic/*"]
"#,
        pt_base = pt_mock.base
    );

    let clock_secs = Arc::new(AtomicU64::new(0));
    let clock_c = Arc::clone(&clock_secs);
    let origin = Instant::now();
    let clock: gateway::passthrough::Clock =
        Arc::new(move || origin + Duration::from_secs(clock_c.load(Ordering::SeqCst)));

    let gw = spawn_ag_gw(
        &toml,
        vec![("antigravity", sub_ag1), ("antigravity-free", sub_ag2)],
        Some(("anthropic", sub_ant)),
        Some(clock),
    )
    .await;

    // 1. Mixed chain: ag1 429 (300s) -> ag2 429 (60s) -> anthropic 429 (60s) -> passthrough 200
    *ag2_mode.lock().unwrap() = "429";
    let r1 = post_chat(
        &gw.base,
        json!({ "model": "mixed", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-passthrough"
    );
    assert_eq!(ag1_mock.count_path("/v1internal:streamGenerateContent"), 1);
    assert_eq!(ag2_mock.count_path("/v1internal:streamGenerateContent"), 1);
    assert_eq!(ant_mock.count_path("/v1/messages"), 1);
    assert_eq!(pt_mock.count_path("/chat/completions"), 1);

    // 2. At +120s: ag2 (60s cooldown) and anthropic (60s cooldown) are ready, while ag1 (300s reset-time cooldown) is STILL skipped!
    clock_secs.store(120, Ordering::SeqCst);
    *ag1_mode.lock().unwrap() = "ok";
    *ag2_mode.lock().unwrap() = "ok";
    let r2 = post_chat(
        &gw.base,
        json!({ "model": "mixed", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-ag2"
    );
    assert_eq!(
        ag1_mock.count_path("/v1internal:streamGenerateContent"),
        1,
        "ag1 must remain skipped before 300s"
    );
    assert_eq!(ag2_mock.count_path("/v1internal:streamGenerateContent"), 2);

    // 3. At +300s: ag1 is ready again and answers
    clock_secs.store(300, Ordering::SeqCst);
    let r3 = post_chat(
        &gw.base,
        json!({ "model": "mixed", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r3.status(), 200);
    assert_eq!(
        r3.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-ag1"
    );

    // 4. 1-hour cap on cap-test: ag1 returns retryDelay=7200s (2h), cooldown is capped at 3600s
    *ag1_mode.lock().unwrap() = "429_2h";
    let r_cap1 = post_chat(
        &gw.base,
        json!({ "model": "cap-test", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r_cap1.status(), 200);
    assert_eq!(
        r_cap1.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-passthrough"
    );
    let ag1_hits_before = ag1_mock.count_path("/v1internal:streamGenerateContent");

    // At +3599s from 300s (= 3899s): still cooling down
    clock_secs.store(3899, Ordering::SeqCst);
    *ag1_mode.lock().unwrap() = "ok";
    let r_cap2 = post_chat(
        &gw.base,
        json!({ "model": "cap-test", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r_cap2.status(), 200);
    assert_eq!(
        r_cap2.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-passthrough"
    );
    assert_eq!(
        ag1_mock.count_path("/v1internal:streamGenerateContent"),
        ag1_hits_before
    );

    // At +3600s (= 3900s): cap expired, ag1 is tried again and succeeds
    clock_secs.store(3900, Ordering::SeqCst);
    let r_cap3 = post_chat(
        &gw.base,
        json!({ "model": "cap-test", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r_cap3.status(), 200);
    assert_eq!(
        r_cap3.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-ag1"
    );

    // 5. `subscription_not_eligible` falls through WITHOUT starting a cooldown
    *ag1_mode.lock().unwrap() = "403_sub_req";
    let hits_before_inelig = ag1_mock.count_path("/v1internal:streamGenerateContent");
    let r_in1 = post_chat(
        &gw.base,
        json!({ "model": "inelig-test", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r_in1.status(), 200);
    assert_eq!(
        r_in1.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-passthrough"
    );
    assert_eq!(
        ag1_mock.count_path("/v1internal:streamGenerateContent"),
        hits_before_inelig + 1
    );

    // Immediately (0s later), next call STILL tries ag1 because 502 subscription_not_eligible starts no cooldown
    *ag1_mode.lock().unwrap() = "ok";
    let r_in2 = post_chat(
        &gw.base,
        json!({ "model": "inelig-test", "messages": [{"role": "user", "content": "hi"}] }),
    )
    .await;
    assert_eq!(r_in2.status(), 200);
    assert_eq!(
        r_in2.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "from-ag1"
    );

    assert_no_canary_leaks(&gw.logs.text());
}

#[tokio::test]
async fn review_b_fixes_b1_s1_s2_and_n1_provider_invariants() {
    let dir = tempfile::tempdir().unwrap();
    let mode = Arc::new(Mutex::new("mid_stream_canary"));
    let mode_c = Arc::clone(&mode);
    let seen_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen_bodies_c = Arc::clone(&seen_bodies);

    let mock = spawn_mock(move |rec| {
        let mode = *mode_c.lock().unwrap();
        let seen_bodies_c = Arc::clone(&seen_bodies_c);
        async move {
            if let Ok(v) = serde_json::from_slice::<Value>(&rec.body) {
                seen_bodies_c.lock().unwrap().push(v);
            }
            match mode {
                "mid_stream_canary" => sse_resp(vec![format!(
                    "data: {}\n\n",
                    json!({
                        "error": {
                            "code": 403,
                            "status": "PERMISSION_DENIED",
                            "message": format!("Project {CANARY_PROJECT} for secret-user@example.com verify https://accounts.google.com/verify-canary")
                        }
                    })
                )]),
                "event_error_flat_open_socket" => {
                    let stream = futures::stream::unfold(0u8, |step| async move {
                        if step == 0 {
                            let frame = "event: error\ndata: {\"code\":500,\"status\":\"INTERNAL\",\"message\":\"boom secret-user@example.com\"}\n\n";
                            Some((Ok::<Bytes, std::io::Error>(Bytes::from(frame)), 1))
                        } else {
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            None
                        }
                    });
                    let mut r = Response::new(Body::from_stream(stream));
                    *r.status_mut() = StatusCode::OK;
                    r.headers_mut()
                        .insert("content-type", HeaderValue::from_static("text/event-stream"));
                    r
                }
                "429_1e20_hdr" => {
                    let mut r = json_resp(429, json!({"error": {"code": 429}}));
                    r.headers_mut()
                        .insert("retry-after", HeaderValue::from_static("1e20"));
                    r
                }
                "429_1e20s" => json_resp(429, json!({"error": {"code": 429, "details": [{"retryDelay": "1e20s"}]}})),
                "429_1e30_num" => json_resp(429, json!({"error": {"code": 429, "details": [{"retryDelay": 1e30}]}})),
                "429_1e18h" => json_resp(429, json!({"error": {"code": 429, "details": [{"quotaResetDelay": "1e18h"}]}})),
                "429_extreme_year" => json_resp(429, json!({"error": {"code": 429, "details": [{"resetTime": "999999999999999999-01-01T00:00:00Z"}]}})),
                _ => sse_resp(ag_sse_text("gemini-3-flash", "final answer", Some("internal reasoning"))),
            }
        }
    })
    .await;

    let store = seed_ag_state(
        dir.path(),
        "antigravity",
        1_000_000,
        u64::MAX / 2,
        Some(CANARY_PROJECT),
        Some("ok"),
    )
    .await;
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ag_endpoints(&mock.base));

    // B1: mid-stream error in both stream and non-stream never leaks project id, email, or link
    *mode.lock().unwrap() = "mid_stream_canary";
    for stream in [false, true] {
        let req = json!({
            "model": "antigravity/gemini-3-flash",
            "stream": stream,
            "messages": [{"role": "user", "content": "hi"}]
        })
        .to_string();
        let att = sub
            .attempt(
                "gemini-3-flash",
                SubscriptionRequest {
                    profile_name: "cli",
                    raw_body: req.as_bytes(),
                    deadline: Duration::from_secs(5),
                },
            )
            .await;
        let bytes = axum::body::to_bytes(att.into_response().into_body(), 64 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("upstream stream error"), "{text}");
        assert_no_canary_leaks(&text);
    }

    // S1: extreme Retry-After / retryDelay / quotaResetDelay / resetTime never panic and return 429 with no retry-after
    let plain_req = br#"{"model":"antigravity/gemini-3-flash","messages":[{"role":"user","content":"hi"}]}"#;
    for case in [
        "429_1e20_hdr",
        "429_1e20s",
        "429_1e30_num",
        "429_1e18h",
        "429_extreme_year",
    ] {
        *mode.lock().unwrap() = case;
        let att = sub
            .attempt(
                "gemini-3-flash",
                SubscriptionRequest {
                    profile_name: "cli",
                    raw_body: plain_req,
                    deadline: Duration::from_secs(5),
                },
            )
            .await;
        assert_eq!(att.status(), 429, "{case}");
        assert_eq!(att.retry_after(), None, "{case}");
        let resp = att.into_response();
        if case != "429_1e20_hdr" {
            assert!(resp.headers().get("retry-after").is_none(), "{case}");
        }
    }

    // S2: `event: error` with flat JSON terminates promptly without hanging on open socket
    *mode.lock().unwrap() = "event_error_flat_open_socket";
    for stream in [true, false] {
        let req = json!({
            "model": "antigravity/gemini-3-flash",
            "stream": stream,
            "messages": [{"role": "user", "content": "hi"}]
        })
        .to_string();
        let started = Instant::now();
        let att = sub
            .attempt(
                "gemini-3-flash",
                SubscriptionRequest {
                    profile_name: "cli",
                    raw_body: req.as_bytes(),
                    deadline: Duration::from_secs(5),
                },
            )
            .await;
        let bytes = tokio::time::timeout(
            Duration::from_secs(2),
            axum::body::to_bytes(att.into_response().into_body(), 64 * 1024),
        )
        .await
        .expect("must not hang on open socket after event: error")
        .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("upstream stream error"), "{text}");
        assert_no_canary_leaks(&text);
    }

    // N1: `thinking = "omit"` sends no `thinkingConfig` and emits no `reasoning_content` in stream or non-stream
    *mode.lock().unwrap() = "thinking";
    seen_bodies.lock().unwrap().clear();
    let sub_omit = AntigravitySubscription::with_store_and_endpoints(store, ag_endpoints(&mock.base))
        .with_thinking(ThinkingOutputMode::Omit);
    for stream in [false, true] {
        let req = json!({
            "model": "antigravity/gemini-3-flash",
            "stream": stream,
            "messages": [{"role": "user", "content": "hi"}]
        })
        .to_string();
        let att = sub_omit
            .attempt(
                "gemini-3-flash",
                SubscriptionRequest {
                    profile_name: "cli",
                    raw_body: req.as_bytes(),
                    deadline: Duration::from_secs(5),
                },
            )
            .await;
        assert_eq!(att.status(), 200);
        let bytes = axum::body::to_bytes(att.into_response().into_body(), 64 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("reasoning_content"), "{text}");
        assert!(!text.contains("internal reasoning"), "{text}");
        assert!(text.contains("final answer"), "{text}");
    }
    let upstream_reqs = seen_bodies.lock().unwrap();
    assert_eq!(upstream_reqs.len(), 2);
    for body in upstream_reqs.iter() {
        assert!(
            body["request"]
                .get("generationConfig")
                .and_then(|g| g.get("thinkingConfig"))
                .is_none(),
            "thinking=omit must not send thinkingConfig: {body}"
        );
    }
}
