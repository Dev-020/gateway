//! Phase S3 tests: mixed chains (`[models.*]` + `[subscriptions.*]`), subscription-only chains
//! with no `[models.*]`, cooldowns, not-logged-in fallthrough, aliases, `/v1/models`, and
//! dropped-settings warning on passthrough -> subscription fallback.

mod support;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use gateway::config::{Config, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode};
use gateway::passthrough::PassthroughOptions;
use gateway::secret::Secret;
use gateway::subscriptions::SubscriptionRegistry;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::oauth::{FolderAccess, OAuthTokenState, TokenStore};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use tokio::sync::oneshot;
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;

const GATEWAY_TOKEN: &str = "test-s3-token-0123456789abcdef0123456789";
const ACCESS: &str = "sk-ant-oat01-S3-ACCESS-SECRET-111";
const REFRESH: &str = "sk-ant-ort01-S3-REFRESH-SECRET-222";

#[derive(Clone, Debug)]
struct Rec {
    path: String,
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
    let recs_c = recs.clone();
    let f = Arc::new(f);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let recs = recs_c.clone();
        let f = f.clone();
        async move {
            let (parts, body) = req.into_parts();
            let body = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
            let rec = Rec {
                path: parts.uri.path().to_string(),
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

fn models_payload() -> Value {
    json!({
        "data": [{
            "id": "claude-sonnet-5-5",
            "max_tokens": 128000,
            "capabilities": {
                "thinking": {"types": {"adaptive": {"supported": true}}}
            }
        }]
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
                .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
        );
        let _ = tracing::subscriber::set_global_default(sub);
        buf
    })
}

struct Gw {
    base: String,
    logs: &'static LogBuffer,
    _guard: ServerGuard,
    _dir_path: PathBuf,
}

async fn spawn_chain_gw(
    toml_body: &str,
    sub_mock_base: Option<&str>,
    seed_login: bool,
    clock_offset_secs: Arc<AtomicUsize>,
) -> Gw {
    let dir = tempfile::tempdir().unwrap();
    let config: Config = Config::load_from_str(toml_body).expect("valid config");

    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopFolderAccess))
        .with_clock(Arc::new(|| 1_000_000));
    if seed_login {
        store
            .save_login(OAuthTokenState {
                access: Secret::new(ACCESS),
                refresh: Secret::new(REFRESH),
                expires_at_unix: u64::MAX / 2,
                account_label: None,
                project_id: None,
                eligibility: None,
            })
            .await
            .unwrap();
    }

    let endpoints = match sub_mock_base {
        Some(base) => AnthropicEndpoints {
            authorize_url: format!("{base}/oauth/authorize"),
            token_url: format!("{base}/v1/oauth/token"),
            usage_url: format!("{base}/api/oauth/usage"),
            messages_url: format!("{base}/v1/messages"),
            models_url: format!("{base}/v1/models"),
            ..AnthropicEndpoints::default()
        },
        None => AnthropicEndpoints::default(),
    };
    let sub_cfg = config
        .subscriptions
        .get("anthropic")
        .cloned()
        .unwrap_or(SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        });
    let provider = AnthropicSubscription::with_store_and_endpoints(store, endpoints)
        .with_thinking(sub_cfg.thinking)
        .with_configured_models(sub_cfg.models);

    let mut reg = SubscriptionRegistry::new();
    if config.subscriptions.contains_key("anthropic") {
        reg.insert("anthropic", Arc::new(provider));
    }

    let origin = Instant::now();
    let offset_c = clock_offset_secs.clone();
    let options = PassthroughOptions {
        model_cache_ttl: Duration::from_secs(300),
        clock: Arc::new(move || origin + Duration::from_secs(offset_c.load(Ordering::SeqCst) as u64)),
    };

    let logs = ensure_global_logs();
    let dir_path = dir.path().to_path_buf();
    let app = gateway::api::router_with_passthrough_and_subscriptions(
        config,
        dir_path.clone(),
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
    Gw {
        base: format!("http://127.0.0.1:{port}"),
        logs,
        _guard: ServerGuard::new(tx, dir),
        _dir_path: dir_path,
    }
}

async fn post_chat(gw: &Gw, body: Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn mixed_chain_429_fallback_cooldown_and_no_mid_stream_fallback() {
    let sub_mode = Arc::new(Mutex::new("429"));
    let sub_mode_c = sub_mode.clone();
    let sub_mock = spawn_mock(move |rec| {
        let sub_mode = sub_mode_c.clone();
        async move {
            if rec.path == "/v1/models" {
                return json_resp(200, models_payload());
            }
            match *sub_mode.lock().unwrap() {
                "429" => json_resp(
                    429,
                    json!({"error": {"type": "rate_limit_error", "message": "busy"}}),
                ),
                "200" => json_resp(
                    200,
                    json!({
                        "id": "msg_sub",
                        "model": "claude-sonnet-5-5",
                        "content": [{"type": "text", "text": "from sub"}],
                        "stop_reason": "end_turn",
                        "usage": {"input_tokens": 2, "output_tokens": 2}
                    }),
                ),
                "mid_stream_error" => {
                    let sse = concat!(
                        "event: message_start\n",
                        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s\",\"model\":\"claude-sonnet-5-5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
                        "event: error\n",
                        "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"boom\"}}\n\n"
                    );
                    let mut r = Response::new(Body::from(sse));
                    *r.status_mut() = StatusCode::OK;
                    r.headers_mut()
                        .insert("content-type", HeaderValue::from_static("text/event-stream"));
                    r
                }
                _ => unreachable!(),
            }
        }
    })
    .await;

    let openrouter_mock = spawn_mock(|_rec| async move {
        json_resp(
            200,
            json!({
                "id": "chatcmpl-or",
                "object": "chat.completion",
                "created": 1,
                "model": "openrouter/free",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "from openrouter"},
                    "finish_reason": "stop"
                }]
            }),
        )
    })
    .await;

    let toml = format!(
        r#"
[models.openrouter]
base_url = "{}/v1"

[subscriptions.anthropic]
type = "anthropic"

[chains.mix]
models = ["anthropic/claude-sonnet-5-5", "openrouter/openrouter/free"]
cooldown_seconds = 60

[profiles.cli]
token = "{GATEWAY_TOKEN}"
models = ["mix", "openrouter/*"]
subscriptions = ["anthropic/*"]
"#,
        openrouter_mock.base
    );

    let clock = Arc::new(AtomicUsize::new(0));
    let gw = spawn_chain_gw(&toml, Some(&sub_mock.base), true, clock.clone()).await;

    // 1. Sub returns 429 before headers -> chain falls back to openrouter and cools down anthropic.
    let r1 = post_chat(
        &gw,
        json!({"model": "mix", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.headers().get("x-gateway-upstream").unwrap().to_str().unwrap(),
        "openrouter/openrouter/free"
    );
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["choices"][0]["message"]["content"], "from openrouter");
    assert_eq!(sub_mock.count_path("/v1/messages"), 1);
    assert_eq!(openrouter_mock.count_path("/v1/chat/completions"), 1);

    // 2. Inside cooldown (even if sub would now return 200), sub is skipped!
    *sub_mode.lock().unwrap() = "200";
    clock.store(30, Ordering::SeqCst);
    let r2 = post_chat(
        &gw,
        json!({"model": "mix", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers().get("x-gateway-upstream").unwrap().to_str().unwrap(),
        "openrouter/openrouter/free"
    );
    assert_eq!(sub_mock.count_path("/v1/messages"), 1, "cooldown must skip sub");
    assert_eq!(openrouter_mock.count_path("/v1/chat/completions"), 2);

    // 3. Past cooldown (61s) -> sub is tried again and answers 200!
    clock.store(61, Ordering::SeqCst);
    let r3 = post_chat(
        &gw,
        json!({"model": "mix", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r3.status(), 200);
    assert_eq!(
        r3.headers().get("x-gateway-upstream").unwrap().to_str().unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let b3: Value = r3.json().await.unwrap();
    assert_eq!(b3["choices"][0]["message"]["content"], "from sub");
    assert_eq!(sub_mock.count_path("/v1/messages"), 2);
    assert_eq!(openrouter_mock.count_path("/v1/chat/completions"), 2);

    // 4. Streaming: once headers (200 SSE) start, mid-stream error does NOT fall back to openrouter.
    *sub_mode.lock().unwrap() = "mid_stream_error";
    let r4 = post_chat(
        &gw,
        json!({"model": "mix", "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r4.status(), 200);
    let sse = r4.text().await.unwrap();
    assert!(sse.contains("overloaded_error"));
    assert!(sse.contains("data: [DONE]\n\n"));
    assert_eq!(openrouter_mock.count_path("/v1/chat/completions"), 2);
}

#[tokio::test]
async fn passthrough_then_subscription_chain_preserves_settings_on_passthrough_and_warns_only_on_sub() {
    let pt_status = Arc::new(AtomicUsize::new(200));
    let pt_status_c = pt_status.clone();
    let openrouter_mock = spawn_mock(move |rec| {
        let pt_status = pt_status_c.clone();
        async move {
            let sent: Value = serde_json::from_slice(&rec.body).unwrap();
            assert_eq!(sent["temperature"], 0.35);
            assert_eq!(sent["top_p"], 0.85);
            if pt_status.load(Ordering::SeqCst) == 200 {
                json_resp(
                    200,
                    json!({
                        "id": "chatcmpl-pt",
                        "object": "chat.completion",
                        "created": 1,
                        "model": "openrouter/free",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "pt ok"}, "finish_reason": "stop"}]
                    }),
                )
            } else {
                json_resp(429, json!({"error": {"message": "limit"}}))
            }
        }
    })
    .await;

    let sub_mock = spawn_mock(|rec| async move {
        if rec.path == "/v1/models" {
            return json_resp(200, models_payload());
        }
        let sent: Value = serde_json::from_slice(&rec.body).unwrap();
        assert!(sent.get("temperature").is_none());
        assert!(sent.get("top_p").is_none());
        json_resp(
            200,
            json!({
                "id": "msg_sub2",
                "model": "claude-sonnet-5-5",
                "content": [{"type": "text", "text": "sub fallback ok"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 3, "output_tokens": 3}
            }),
        )
    })
    .await;

    let toml = format!(
        r#"
[models.openrouter]
base_url = "{}/v1"

[subscriptions.anthropic]
type = "anthropic"

[chains.pt-then-sub]
models = ["openrouter/openrouter/free", "anthropic/claude-sonnet-5-5"]
cooldown_seconds = 60

[profiles.cli_chain_warn]
token = "{GATEWAY_TOKEN}"
models = ["pt-then-sub", "openrouter/*"]
subscriptions = ["anthropic/*"]
"#,
        openrouter_mock.base
    );

    let gw = spawn_chain_gw(&toml, Some(&sub_mock.base), true, Arc::new(AtomicUsize::new(0))).await;
    let log_offset = gw.logs.text().len();

    // 1. Passthrough answers 200 -> receives temperature & top_p, sub untouched, NO warning logged!
    let r1 = post_chat(
        &gw,
        json!({
            "model": "pt-then-sub",
            "temperature": 0.35,
            "top_p": 0.85,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(r1.status(), 200);
    assert_eq!(sub_mock.count_path("/v1/messages"), 0);
    let logs1 = gw.logs.text()[log_offset..].to_string();
    assert!(
        !logs1.contains("cli_chain_warn"),
        "passthrough success must emit no dropped-settings warning: {logs1}"
    );

    // 2. Passthrough returns 429 (still receiving temperature & top_p) -> falls back to sub ->
    //    sub strips both and logs ONE warning naming temperature, top_p, profile, and anthropic/claude-sonnet-5-5!
    pt_status.store(429, Ordering::SeqCst);
    let r2 = post_chat(
        &gw,
        json!({
            "model": "pt-then-sub",
            "temperature": 0.35,
            "top_p": 0.85,
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers().get("x-gateway-upstream").unwrap().to_str().unwrap(),
        "anthropic/claude-sonnet-5-5"
    );
    let logs2 = gw.logs.text()[log_offset..].to_string();
    let warn_lines: Vec<&str> = logs2
        .lines()
        .filter(|l| {
            l.contains("WARN")
                && l.contains("cli_chain_warn")
                && l.contains("subscription model ignores unsupported settings")
        })
        .collect();
    assert_eq!(warn_lines.len(), 1, "expected 1 warn line, got: {logs2}");
    assert!(warn_lines[0].contains("temperature"));
    assert!(warn_lines[0].contains("top_p"));
    assert!(warn_lines[0].contains("anthropic/claude-sonnet-5-5"));
}

#[tokio::test]
async fn subscription_only_chain_without_models_supports_aliases_models_list_and_unlogged_fallthrough() {
    // 1. Chain with only subscription entries and NO [models.*], plus alias and /v1/models.
    let sub_mock = spawn_mock(|rec| async move {
        if rec.path == "/v1/models" {
            return json_resp(200, models_payload());
        }
        json_resp(
            200,
            json!({
                "id": "msg_only",
                "model": "claude-sonnet-5-5",
                "content": [{"type": "text", "text": "sub-only ok"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 2, "output_tokens": 2}
            }),
        )
    })
    .await;

    let toml_sub_only = format!(
        r#"
[subscriptions.anthropic]
type = "anthropic"

[chains.subchain]
models = ["anthropic/claude-sonnet-5-5"]

[profiles.cli]
token = "{GATEWAY_TOKEN}"
models = ["subchain"]
subscriptions = ["anthropic/*"]
aliases = {{ "smart" = "subchain" }}

[profiles.blocked]
token = "blocked-token-0123456789abcdef01234567"
subscriptions = ["anthropic/*"]
"#
    );

    let gw = spawn_chain_gw(
        &toml_sub_only,
        Some(&sub_mock.base),
        true,
        Arc::new(AtomicUsize::new(0)),
    )
    .await;

    // Works via alias even though [models.*] is completely empty!
    let r_alias = post_chat(
        &gw,
        json!({"model": "smart", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r_alias.status(), 200);
    assert_eq!(
        r_alias
            .headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "anthropic/claude-sonnet-5-5"
    );

    // GET /v1/models lists both chain name and alias.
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
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(ids.contains(&"subchain"), "{ids:?}");
    assert!(ids.contains(&"smart"), "{ids:?}");

    // Profile without `subchain` in `models` gets 404.
    let r_denied = reqwest::Client::new()
        .post(format!("{}/v1/chat/completions", gw.base))
        .header("authorization", "Bearer blocked-token-0123456789abcdef01234567")
        .json(&json!({"model": "subchain", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_denied.status(), 404);

    // 2. Not-logged-in subscription in a mixed chain falls through to passthrough!
    let openrouter_mock = spawn_mock(|_rec| async move {
        json_resp(
            200,
            json!({
                "id": "chatcmpl-fallback",
                "object": "chat.completion",
                "created": 1,
                "model": "openrouter/free",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "fell through"}, "finish_reason": "stop"}]
            }),
        )
    })
    .await;

    let toml_unlogged = format!(
        r#"
[models.openrouter]
base_url = "{}/v1"

[subscriptions.anthropic]
type = "anthropic"

[chains.mix]
models = ["anthropic/claude-sonnet-5-5", "openrouter/openrouter/free"]

[profiles.cli]
token = "{GATEWAY_TOKEN}"
models = ["mix", "openrouter/*"]
subscriptions = ["anthropic/*"]
"#,
        openrouter_mock.base
    );

    let gw_unlogged = spawn_chain_gw(
        &toml_unlogged,
        Some(&sub_mock.base),
        false, // NOT logged in!
        Arc::new(AtomicUsize::new(0)),
    )
    .await;
    let r_fall = post_chat(
        &gw_unlogged,
        json!({"model": "mix", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(r_fall.status(), 200);
    assert_eq!(
        r_fall
            .headers()
            .get("x-gateway-upstream")
            .unwrap()
            .to_str()
            .unwrap(),
        "openrouter/openrouter/free"
    );
    let b_fall: Value = r_fall.json().await.unwrap();
    assert_eq!(b_fall["choices"][0]["message"]["content"], "fell through");
}

#[tokio::test]
async fn orion_alias_to_sub_chain_never_routes_to_sub_and_disallowed_chain_alias_hidden_in_models() {
    let dir = tempfile::tempdir().unwrap();
    let mut config: Config = toml::from_str(&format!(
        r#"
[profiles.cli]
token = "{GATEWAY_TOKEN}"
allowed_agents = ["fake"]
subscriptions = ["anthropic/*"]

[profiles.cli.aliases]
orion = "subchain"
hidden_chain = "subchain"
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
    config.chains.insert(
        "subchain".to_string(),
        gateway::config::ChainConfig {
            models: vec!["anthropic/claude-sonnet-5-5".to_string()],
            cooldown_seconds: 60,
        },
    );

    let store = TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopFolderAccess));
    let provider = AnthropicSubscription::with_store_and_endpoints(store, AnthropicEndpoints::default());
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

    // `orion` aliased to a subscription chain still routes to the agent (defence in depth).
    let orion_resp = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .json(&json!({"model": "orion", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(orion_resp.status(), 200);
    assert!(orion_resp.headers().get("x-gateway-upstream").is_none());

    // `hidden_chain` alias to disallowed subscription chain is absent from /v1/models and 404 on chat.
    let models_resp = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}/v1/models"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .send()
        .await
        .unwrap();
    let models_json: Value = models_resp.json().await.unwrap();
    let ids: Vec<&str> = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(!ids.contains(&"hidden_chain"), "{ids:?}");

    let hidden_resp = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("authorization", format!("Bearer {GATEWAY_TOKEN}"))
        .json(&json!({"model": "hidden_chain", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(hidden_resp.status(), 404);
}
