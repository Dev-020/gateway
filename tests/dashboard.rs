//! Tests for #033 S2: the dashboard token and access rules, live-state snapshots and the
//! `/dashboard/api/` JSON.
//!
//! All tests use temp folders, mock servers and ephemeral loopback ports (`127.0.0.1:0`).

mod support;

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use gateway::adapters::Adapter;
use gateway::adapters::fake::FakeAdapter;
use gateway::config::{
    AgentConfig, ChainConfig, Config, ConversationKeyMode, DashboardConfig, DefaultWorkspace, ProfileConfig,
    ServerConfig, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode, UpstreamConfig,
};
use gateway::dashboard::{Dashboard, DashboardOutcome, browser_url, open_dashboard, read_token, token_path};
use gateway::passthrough::PassthroughOptions;
use gateway::policy::PolicyLevel;
use gateway::secret::{Secret, SecretVault};
use gateway::subscriptions::SubscriptionRegistry;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::oauth::{
    BrowserOpener, FolderAccess, OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore,
};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use support::server::{GateAdapter, read_stream_until, wait_until};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, oneshot};

const TOKEN: &str = "test-token-0123456789abcdef0123456789";
const TOKEN_OTHER: &str = "other-token-fedcba9876543210fedcba9876";
const WAIT: Duration = Duration::from_secs(10);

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

/// Two profiles keyed by the `x-conversation-id` header, the dashboard on.
fn base_config(port: u16) -> Config {
    let profile = |token: &str| ProfileConfig {
        token: Secret::new(token),
        allowed_agents: vec!["fake".to_string()],
        default_agent: Some("fake".to_string()),
        keepalive_seconds: 20,
        stream_default: false,
        default_workspace: DefaultWorkspace::Empty,
        tool_policy: PolicyLevel::All,
        conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
        ..ProfileConfig::default()
    };
    let mut profiles = BTreeMap::new();
    profiles.insert("test".to_string(), profile(TOKEN));
    profiles.insert("other".to_string(), profile(TOKEN_OTHER));
    Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            max_resident_agents: 16,
            ..ServerConfig::default()
        },
        profiles,
        dashboard: DashboardConfig {
            enabled: true,
            capture: false,
            ..DashboardConfig::default()
        },
        ..Config::default()
    }
}

struct Srv {
    base: String,
    port: u16,
    data: PathBuf,
    _guard: ServerGuard,
}

struct Raw {
    status: u16,
    headers: String,
    body: String,
}

impl Srv {
    fn token(&self) -> String {
        read_token(&self.data)
            .expect("a dashboard token")
            .expose_secret()
            .to_string()
    }

    /// `GET /dashboard/api/<path>` with the dashboard token.
    async fn get(&self, path: &str) -> (u16, String) {
        let res = reqwest::Client::new()
            .get(format!("{}/dashboard/api/{path}", self.base))
            .bearer_auth(self.token())
            .send()
            .await
            .expect("request sent");
        let status = res.status().as_u16();
        (status, res.text().await.expect("body"))
    }

    async fn json(&self, path: &str) -> Value {
        let (status, body) = self.get(path).await;
        assert_eq!(status, 200, "{path}: {body}");
        serde_json::from_str(&body).expect("json")
    }

    /// Poll `now` until `cond` holds.
    async fn now_when(&self, what: &str, cond: impl Fn(&Value) -> bool) -> Value {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let now = self.json("now").await;
            if cond(&now) {
                return now;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}: {now}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn chat(&self, token: &str, conv: &str, body: Value) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("{}/v1/chat/completions", self.base))
            .bearer_auth(token)
            .header("X-Conversation-Id", conv)
            .json(&body)
            .send()
            .await
            .expect("request sent")
    }

    /// Send exactly these bytes and read the reply to the end.
    async fn raw(&self, request: &str) -> Raw {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .expect("connect");
        stream.write_all(request.as_bytes()).await.expect("write");
        let mut buf = Vec::new();
        tokio::time::timeout(WAIT, stream.read_to_end(&mut buf))
            .await
            .expect("reply in time")
            .expect("read");
        let text = String::from_utf8_lossy(&buf).into_owned();
        let (head, body) = text.split_once("\r\n\r\n").expect("a reply");
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        Raw {
            status,
            headers: head.to_ascii_lowercase(),
            body: body.to_string(),
        }
    }

    /// `method path` with a `Host` and optionally a bearer token.
    async fn call(&self, method: &str, path: &str, host: Option<&str>, token: Option<&str>) -> Raw {
        let host = host.map_or(String::new(), |h| format!("Host: {h}\r\n"));
        let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
        self.raw(&format!(
            "{method} {path} HTTP/1.1\r\n{host}{auth}Connection: close\r\nContent-Length: 0\r\n\r\n"
        ))
        .await
    }
}

async fn serve(build: impl FnOnce(u16, PathBuf) -> Router) -> Srv {
    let temp = tempfile::tempdir().expect("temp dir");
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let app = build(port, data.clone());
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
        port,
        data,
        _guard: ServerGuard::new(shutdown_tx, temp),
    }
}

async fn start_with(adapter: Arc<dyn Adapter>, modify: impl FnOnce(&mut Config)) -> Srv {
    serve(|port, data| {
        let mut config = base_config(port);
        modify(&mut config);
        config.validate().expect("valid config");
        gateway::api::router_with_adapter_and_data_dir(config, adapter, data)
    })
    .await
}

async fn start(modify: impl FnOnce(&mut Config)) -> Srv {
    start_with(Arc::new(FakeAdapter::default()), modify).await
}

async fn spawn_mock(router: Router) -> (String, oneshot::Sender<()>) {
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

/// An upstream whose behaviour is the model id: `slow` waits for `release`, `fail` answers 500,
/// `limited` answers 429.
async fn mock_upstream(release: Arc<Notify>) -> (String, oneshot::Sender<()>) {
    spawn_mock(Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| {
            let release = release.clone();
            async move {
                let model = body["model"].as_str().unwrap_or("").to_string();
                if model.starts_with("slow") {
                    release.notified().await;
                }
                if model == "fail" || model == "limited" {
                    let status = if model == "fail" {
                        StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        StatusCode::TOO_MANY_REQUESTS
                    };
                    return (status, Json(json!({"error": {"code": "boom", "message": "no"}})))
                        .into_response();
                }
                Json(json!({
                    "id": "up-1", "object": "chat.completion", "model": model,
                    "choices": [{"index": 0, "finish_reason": "stop",
                                 "message": {"role": "assistant", "content": "from upstream"}}]
                }))
                .into_response()
            }
        }),
    ))
    .await
}

fn upstream(base: &str, keys: Vec<String>) -> UpstreamConfig {
    UpstreamConfig {
        base_url: format!("{base}/v1"),
        keys,
        models: None,
    }
}

fn user(text: &str) -> Value {
    json!({"role": "user", "content": text})
}

fn body(model: &str, messages: Vec<Value>, stream: bool) -> Value {
    json!({"model": model, "messages": messages, "stream": stream})
}

fn len_of(v: &Value, key: &str) -> usize {
    v[key].as_array().map_or(0, Vec::len)
}

// ---------------------------------------------------------------------------------------------
// When the routes exist, and who may call them
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn disabled_or_not_loopback_answers_like_an_unknown_path_and_makes_no_token() {
    let disabled = start(|c| c.dashboard.enabled = false).await;
    // A config the loader would refuse: the dashboard still checks for itself.
    let exposed = serve(|port, data| {
        let mut config = base_config(port);
        config.server.bind = "0.0.0.0".to_string();
        gateway::api::router_with_adapter_and_data_dir(config, Arc::new(FakeAdapter::default()), data)
    })
    .await;

    for s in [&disabled, &exposed] {
        assert!(!token_path(&s.data).exists());
        assert!(!s.data.join("dashboard").exists());
        let host = format!("127.0.0.1:{}", s.port);
        for token in [None, Some(TOKEN)] {
            let unknown = s.call("GET", "/no/such/path", Some(&host), token).await;
            for path in [
                "/dashboard",
                "/dashboard/api/now",
                "/dashboard/api/health",
                "/dashboard/api/traffic",
                "/dashboard/api/traffic/tr_000000000000000000000000",
            ] {
                let got = s.call("GET", path, Some(&host), token).await;
                assert_eq!((got.status, &got.body), (unknown.status, &unknown.body), "{path}");
                assert!(!got.headers.contains("cache-control"), "{path}");
            }
        }
    }
}

#[tokio::test]
async fn only_the_dashboard_token_opens_the_api_and_it_opens_nothing_else() {
    let s = start(|c| c.dashboard.capture = true).await;
    let token = s.token();
    assert_eq!(token.len(), 64);
    let host = format!("127.0.0.1:{}", s.port);
    let paths = [
        "/dashboard/api/now",
        "/dashboard/api/health",
        "/dashboard/api/traffic",
    ];

    let refused = |r: &Raw, status: u16, what: &str| {
        assert_eq!(r.status, status, "{what}");
        assert_eq!(r.body, "", "{what}: a refusal carries no detail");
        assert!(r.headers.contains("cache-control: no-store"), "{what}");
        assert!(!r.headers.contains("access-control-"), "{what}");
    };

    for path in paths {
        for (what, bad) in [
            ("no token", None),
            ("wrong token", Some("0".repeat(64))),
            ("profile token", Some(TOKEN.to_string())),
            ("other profile token", Some(TOKEN_OTHER.to_string())),
        ] {
            let r = s.call("GET", path, Some(&host), bad.as_deref()).await;
            refused(&r, 401, what);
        }
        let in_query = s
            .call("GET", &format!("{path}?token={token}"), Some(&host), None)
            .await;
        refused(&in_query, 401, "token in the query string");

        for foreign in [
            "evil.example".to_string(),
            format!("evil.example:{}", s.port),
            format!("127.0.0.1.evil.example:{}", s.port),
            "127.0.0.1:1".to_string(),
        ] {
            let r = s.call("GET", path, Some(&foreign), Some(&token)).await;
            refused(&r, 403, &foreign);
        }
        refused(
            &s.call("GET", path, None, Some(&token)).await,
            403,
            "no Host header",
        );
        let absolute = s
            .call(
                "GET",
                &format!("http://evil.example{path}"),
                Some(&host),
                Some(&token),
            )
            .await;
        refused(&absolute, 403, "foreign absolute-form target");

        for method in ["POST", "PUT", "DELETE", "OPTIONS", "PATCH"] {
            refused(
                &s.call(method, path, Some(&host), Some(&token)).await,
                405,
                method,
            );
        }
        assert_eq!(s.call("HEAD", path, Some(&host), Some(&token)).await.status, 405);

        for good in [
            host.clone(),
            format!("localhost:{}", s.port),
            format!("[::1]:{}", s.port),
            "127.0.0.1".to_string(),
            "localhost".to_string(),
        ] {
            let r = s.call("GET", path, Some(&good), Some(&token)).await;
            assert_eq!(r.status, 200, "{good}");
            assert!(r.headers.contains("cache-control: no-store"));
            assert!(r.headers.contains("content-type: application/json"));
            assert!(!r.headers.contains("access-control-"));
        }
    }

    // The dashboard token opens no /v1 route.
    for path in ["/v1/models", "/models"] {
        assert_eq!(
            s.call("GET", path, Some(&host), Some(&token)).await.status,
            401,
            "{path}"
        );
    }
    let chat = s.chat(&token, "c", body("orion", vec![user("hi")], false)).await;
    assert_eq!(chat.status(), 401);
}

#[test]
fn the_token_is_kept_private_reused_and_off_when_that_fails() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let config = base_config(8790);
    let secrets = SecretVault::new();

    assert!(Dashboard::start_with(&config, data, &secrets, &FailFolderAccess).is_none());
    assert!(!token_path(data).exists(), "nothing written into an open folder");
    assert!(secrets.snapshot().is_empty());

    assert!(Dashboard::start_with(&config, data, &secrets, &NoopFolderAccess).is_some());
    let first = read_token(data).unwrap();
    assert_eq!(secrets.snapshot(), vec![first.expose_secret().to_string()]);
    assert!(Dashboard::start_with(&config, data, &secrets, &NoopFolderAccess).is_some());
    assert_eq!(read_token(data).unwrap(), first, "kept across restarts");

    std::fs::write(token_path(data), "not a token").unwrap();
    assert!(Dashboard::start_with(&config, data, &secrets, &NoopFolderAccess).is_some());
    let second = read_token(data).unwrap();
    assert_ne!(second, first);
    let left: HashSet<String> = std::fs::read_dir(data.join("dashboard"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(left, HashSet::from(["token".to_string()]));

    // Off, with capture on: the token from before is still redacted.
    let mut off = base_config(8790);
    off.dashboard.enabled = false;
    off.dashboard.capture = true;
    let secrets = SecretVault::new();
    assert!(Dashboard::start_with(&off, data, &secrets, &NoopFolderAccess).is_none());
    assert_eq!(secrets.snapshot(), vec![second.expose_secret().to_string()]);

    let url = browser_url("127.0.0.1", 8790, &second);
    let (request, fragment) = url.split_once('#').unwrap();
    assert_eq!(request, "http://127.0.0.1:8790/dashboard");
    assert_eq!(fragment, format!("token={}", second.expose_secret()));
}

#[tokio::test]
async fn replies_keep_their_framing_with_the_dashboard_on() {
    let s = start(|_| {}).await;
    for (model, status) in [("orion", 200), ("no-such-model", 404)] {
        let res = s.chat(TOKEN, "c", body(model, vec![user("hi")], false)).await;
        assert_eq!(res.status().as_u16(), status);
        let length: usize = res.headers()["content-length"].to_str().unwrap().parse().unwrap();
        assert!(res.headers().get("transfer-encoding").is_none());
        assert_eq!(res.bytes().await.unwrap().len(), length);
    }
    let res = s.chat(TOKEN, "c2", body("orion", vec![user("hi")], true)).await;
    let text = res.text().await.unwrap();
    assert!(text.ends_with("data: [DONE]\n\n"), "{text}");
}

// ---------------------------------------------------------------------------------------------
// Live state
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn now_follows_a_held_turn_its_queue_and_disconnects() {
    let gate = GateAdapter::default();
    let s = start_with(Arc::new(gate.clone()), |_| {}).await;

    let mut first = s
        .chat(TOKEN, "conv-q", body("orion", vec![user("#hold one")], true))
        .await;
    read_stream_until(&mut first, "holding", WAIT).await;
    let now = s
        .now_when("the held turn", |n| n["requests"][0]["state"] == "streaming")
        .await;
    let r = &now["requests"][0];
    assert_eq!(r["profile"], "test");
    assert_eq!(r["model"], "orion");
    assert_eq!(r["route"], "agent/fake");
    assert_eq!(r["stream"], true);
    assert!(r["age_ms"].is_u64());
    assert_eq!(len_of(&now, "sessions"), 1);
    let session = &now["sessions"][0];
    assert_eq!(session["agent"], "fake");
    assert_eq!(session["profile"], "test");
    assert_eq!(session["state"], "busy");
    assert_eq!(session["idle_seconds"], Value::Null);
    assert_eq!(session["conversation"].as_str().unwrap().len(), 16);
    assert_eq!(len_of(&now, "queues"), 0);

    // The history extended: it waits behind the running turn.
    let next = vec![
        user("#hold one"),
        json!({"role": "assistant", "content": "holding"}),
        user("two"),
    ];
    let second = s.chat(TOKEN, "conv-q", body("orion", next, true)).await;
    let now = s
        .now_when("the queued turn", |n| {
            len_of(n, "queues") == 1 && len_of(n, "requests") == 2
        })
        .await;
    assert_eq!(now["queues"][0]["waiting"], 1);
    assert_eq!(now["queues"][0]["profile"], "test");
    assert_eq!(now["queues"][0]["conversation"], session["conversation"]);
    assert!(now["queues"][0]["oldest_age_ms"].is_u64());
    assert_eq!(now["requests"][1]["state"], "waiting");

    // Clients that go away are no longer counted; the running turn is stopped and drains.
    drop(second);
    s.now_when("the second client gone", |n| len_of(n, "requests") == 1)
        .await;
    drop(first);
    s.now_when("the first client gone", |n| len_of(n, "requests") == 0)
        .await;
    gate.release();
    let now = s
        .now_when("an idle session and no queue", |n| {
            len_of(n, "queues") == 0 && n["sessions"][0]["state"] == "idle"
        })
        .await;
    assert!(now["sessions"][0]["idle_seconds"].is_u64());
    assert!(now["sessions"][0]["turns"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn a_non_streaming_client_that_leaves_while_waiting_is_released() {
    let gate = GateAdapter::default();
    let s = start_with(Arc::new(gate.clone()), |_| {}).await;
    let url = format!("{}/v1/chat/completions", s.base);
    let request = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .bearer_auth(TOKEN)
            .json(&body("orion", vec![user("#hold")], false))
            .send()
            .await
    });
    let now = s
        .now_when("the waiting request", |n| {
            n["requests"][0]["route"] == "agent/fake"
        })
        .await;
    assert_eq!(now["requests"][0]["state"], "waiting");
    assert_eq!(now["requests"][0]["stream"], false);
    request.abort();
    s.now_when("the request released", |n| len_of(n, "requests") == 0)
        .await;
    gate.release();
}

#[tokio::test]
async fn every_way_out_releases_the_request_and_failures_are_counted_by_code() {
    let s = start(|c| c.server.body_limit_mb = 1).await;
    let ok = s.chat(TOKEN, "a", body("orion", vec![user("hi")], false)).await;
    assert_eq!(ok.status(), 200);
    let _ = ok.text().await;
    let ok = s.chat(TOKEN, "b", body("orion", vec![user("hi")], true)).await;
    let _ = ok.text().await;
    let bad = s.chat(TOKEN, "c", json!({"model": "orion"})).await;
    assert_eq!(bad.status(), 400);
    let _ = bad.text().await;
    for _ in 0..2 {
        let missing = s.chat(TOKEN, "d", body("nope", vec![user("hi")], false)).await;
        assert_eq!(missing.status(), 404);
        let _ = missing.text().await;
    }
    let big = s
        .chat(
            TOKEN,
            "e",
            body("orion", vec![user(&"x".repeat(2 * 1024 * 1024))], false),
        )
        .await;
    assert_eq!(big.status(), 413);
    drop(big);
    let failed = s
        .chat(TOKEN, "f", body("orion", vec![user("#error")], true))
        .await;
    assert_eq!(failed.status(), 200);
    let text = failed.text().await.unwrap();
    assert!(text.contains("agent_error"), "{text}");

    s.now_when("nothing in flight", |n| len_of(n, "requests") == 0)
        .await;
    let health = s.json("health").await;
    let failures: BTreeMap<String, u64> = health["recent_failures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            assert!(f["last_ts"].as_str().unwrap().ends_with('Z'));
            (
                f["code"].as_str().unwrap().to_string(),
                f["count"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(failures.get("payload_too_large"), Some(&1), "{failures:?}");
    assert_eq!(failures.get("agent_error"), Some(&1), "{failures:?}");
    assert_eq!(failures.values().sum::<u64>(), 5, "{failures:?}");
}

#[tokio::test]
async fn passthrough_requests_chain_cooldowns_and_upstream_keys() {
    let release = Arc::new(Notify::new());
    let (up, _up_stop) = mock_upstream(release.clone()).await;
    let keys = tempfile::tempdir().unwrap();
    let env_file = keys.path().join("keys.env");
    std::fs::write(&env_file, "UP_KEY=upstream-key-value-1234\n").unwrap();
    let dotenv = format!("dotenv:{}#UP_KEY", env_file.display());

    let s = start(|c| {
        c.models.insert("up".to_string(), upstream(&up, vec![dotenv]));
        c.models.insert(
            "other".to_string(),
            upstream(
                &up,
                vec![
                    "!gateway-test-no-such-command".to_string(),
                    "env:GATEWAY_TEST_UNSET_KEY".to_string(),
                ],
            ),
        );
        c.chains.insert(
            "free".to_string(),
            ChainConfig {
                models: vec!["up/limited".to_string(), "up/ok".to_string()],
                cooldown_seconds: 60,
            },
        );
        c.profiles.get_mut("test").unwrap().models =
            vec!["up/*".to_string(), "other/*".to_string(), "free".to_string()];
    })
    .await;

    let key_states = |health: &Value, name: &str| -> Vec<(String, String)> {
        health["upstreams"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["name"] == name)
            .unwrap()["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|k| {
                (
                    k["kind"].as_str().unwrap().to_string(),
                    k["state"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    };
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    let health = s.json("health").await;
    assert_eq!(health["upstreams"][0]["host"], "127.0.0.1");
    assert_eq!(key_states(&health, "up"), [pair("dotenv", "ok")]);
    assert_eq!(
        key_states(&health, "other"),
        [pair("command", "not_checked"), pair("env", "missing")]
    );

    // A slow upstream: the request is in flight and waiting.
    let url = format!("{}/v1/chat/completions", s.base);
    let slow = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .bearer_auth(TOKEN)
            .json(&body("up/slow", vec![user("hi")], false))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    });
    let now = s
        .now_when("the slow request", |n| n["requests"][0]["route"] == "upstream/up")
        .await;
    assert_eq!(now["requests"][0]["model"], "up/slow");
    assert_eq!(now["requests"][0]["state"], "waiting");
    assert_eq!(len_of(&now, "sessions"), 0);
    release.notify_one();
    assert!(slow.await.unwrap().contains("from upstream"));
    s.now_when("released", |n| len_of(n, "requests") == 0).await;

    let chained = s.chat(TOKEN, "c", body("free", vec![user("hi")], false)).await;
    assert_eq!(chained.status(), 200);
    assert_eq!(chained.headers()["x-gateway-upstream"], "up/ok");
    let _ = chained.text().await;
    let now = s.json("now").await;
    assert_eq!(len_of(&now, "requests"), 0);
    assert_eq!(len_of(&now, "cooldowns"), 1, "{now}");
    let cooling = &now["cooldowns"][0];
    assert_eq!(cooling["kind"], "chain");
    assert_eq!(cooling["chain"], "free");
    assert_eq!(cooling["entry"], 0);
    assert_eq!(cooling["model"], "up/limited");
    let left = cooling["remaining_seconds"].as_u64().unwrap();
    assert!((1..=60).contains(&left), "{left}");

    let relayed = s.chat(TOKEN, "d", body("up/fail", vec![user("hi")], false)).await;
    assert_eq!(relayed.status(), 500);
    let _ = relayed.text().await;
    let unresolved = s.chat(TOKEN, "e", body("other/x", vec![user("hi")], false)).await;
    assert_eq!(unresolved.status(), 502);
    let _ = unresolved.text().await;
    s.now_when("released", |n| len_of(n, "requests") == 0).await;
    let health = s.json("health").await;
    assert_eq!(key_states(&health, "other")[0], pair("command", "failed"));
    let codes: Vec<&str> = health["recent_failures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["code"].as_str().unwrap())
        .collect();
    assert!(codes.contains(&"http_500"), "{codes:?}");
}

#[tokio::test]
async fn agent_cooldown_in_now_and_recent_failures_group_by_agent() {
    let s = serve(|port, data| {
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let ends_at = now_secs + 600;
        std::fs::write(
            data.join(gateway::router::COOLDOWNS_FILENAME),
            format!(r#"{{"pi":{{"code":"quota","count":2,"ends_at":{ends_at}}}}}"#),
        )
        .unwrap();
        let config = base_config(port);
        config.validate().expect("valid config");
        gateway::api::router_with_adapter_and_data_dir(config, Arc::new(FakeAdapter::default()), data)
    })
    .await;

    let now = s.json("now").await;
    let agent_cd = now["cooldowns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["kind"] == "agent" && c["agent"] == "pi")
        .expect("agent cooldown in now");
    assert_eq!(agent_cd["code"], "quota");
    assert_eq!(agent_cd["count"], 2);
    assert_eq!(agent_cd["trial_in_flight"], false);
    assert!(agent_cd["remaining_seconds"].as_u64().unwrap() > 0);

    // Trigger an agent error and confirm `health.recent_failures` carries the agent field.
    let failed = s
        .chat(TOKEN, "ag-err", body("orion", vec![user("#error")], true))
        .await;
    assert_eq!(failed.status(), 200);
    let _ = failed.text().await.unwrap();
    s.now_when("nothing in flight", |n| len_of(n, "requests") == 0)
        .await;
    let health = s.json("health").await;
    let err_row = health["recent_failures"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["code"] == "agent_error")
        .expect("agent_error row");
    assert_eq!(err_row["agent"], "agent/fake", "{err_row}");

    // Recent failures group separately per (agent, code).
    let live = gateway::dashboard::live::LiveRequests::default();
    live.note_failure_for(Some("agent/pi".to_string()), "quota");
    live.note_failure_for(Some("agent/pi".to_string()), "quota");
    live.note_failure_for(Some("agent/claude".to_string()), "quota");
    let grouped = live.failures();
    assert_eq!(grouped.len(), 2, "{grouped:?}");
    let pi_q = grouped
        .iter()
        .find(|f| f.agent.as_deref() == Some("agent/pi") && f.code == "quota")
        .expect("pi quota row");
    let claude_q = grouped
        .iter()
        .find(|f| f.agent.as_deref() == Some("agent/claude") && f.code == "quota")
        .expect("claude quota row");
    assert_eq!(pi_q.count, 2);
    assert_eq!(claude_q.count, 1);
}

#[tokio::test]
async fn a_subscription_request_is_in_flight_until_answered() {
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let (provider, _stop) = spawn_mock(Router::new().route(
        "/v1/messages",
        post(move || {
            let gate = gate.clone();
            async move {
                gate.notified().await;
                Json(json!({
                    "id": "msg_1", "type": "message", "role": "assistant", "model": "m",
                    "content": [{"type": "text", "text": "sub reply"}],
                    "stop_reason": "end_turn", "usage": {"input_tokens": 1, "output_tokens": 1}
                }))
            }
        }),
    ))
    .await;
    let s = serve(|port, data| {
        let endpoints = AnthropicEndpoints {
            token_url: format!("{provider}/v1/oauth/token"),
            messages_url: format!("{provider}/v1/messages"),
            models_url: format!("{provider}/v1/models"),
            ..AnthropicEndpoints::default()
        };
        let store = TokenStore::new(&data, "anthropic").with_folder_access(Arc::new(NoopFolderAccess));
        save_login(store.clone(), None);
        let mut subs = SubscriptionRegistry::new();
        subs.insert(
            "anthropic",
            Arc::new(AnthropicSubscription::with_store_and_endpoints(store, endpoints)),
        );
        let mut config = base_config(port);
        config.subscriptions.insert(
            "anthropic".to_string(),
            SubscriptionConfig {
                kind: SubscriptionKind::Anthropic,
                models: None,
                thinking: ThinkingOutputMode::Expose,
            },
        );
        config.profiles.get_mut("test").unwrap().subscriptions = vec!["anthropic/*".to_string()];
        config.validate().unwrap();
        gateway::api::router_with_passthrough_and_subscriptions(
            config,
            data,
            PassthroughOptions::default(),
            Arc::new(subs),
        )
    })
    .await;

    let url = format!("{}/v1/chat/completions", s.base);
    let request = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .bearer_auth(TOKEN)
            .json(&body("anthropic/claude-x", vec![user("hi")], false))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    });
    let now = s
        .now_when("the subscription request", |n| {
            n["requests"][0]["route"] == "subscription/anthropic"
        })
        .await;
    assert_eq!(now["requests"][0]["state"], "waiting");
    assert_eq!(now["requests"][0]["model"], "anthropic/claude-x");
    release.notify_one();
    assert!(request.await.unwrap().contains("sub reply"));
    s.now_when("released", |n| len_of(n, "requests") == 0).await;
}

/// Store a login, as `gateway sub login` would have, from a runtime of its own: the test's is
/// busy building the server.
fn save_login(store: TokenStore, usage: Option<RateLimitSnapshot>) {
    save_login_expiring(store, usage, u64::MAX / 2);
}

fn save_login_expiring(store: TokenStore, usage: Option<RateLimitSnapshot>, expires_at_unix: u64) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            store
                .save_login(OAuthTokenState {
                    access: Secret::new("sub-access-canary-000111222"),
                    refresh: Secret::new("sub-refresh-canary-333444555"),
                    expires_at_unix,
                    account_label: Some("someone@example.com".to_string()),
                    project_id: Some("private-project".to_string()),
                    eligibility: None,
                })
                .await
                .unwrap();
            if let Some(usage) = usage {
                store.write_usage_cache(usage).await.unwrap();
            }
        });
    })
    .join()
    .unwrap();
}

#[tokio::test]
async fn health_reads_the_process_the_folders_and_subscription_state_from_disk() {
    let s = serve(|port, data| {
        let store = TokenStore::new(&data, "claude-sub").with_folder_access(Arc::new(NoopFolderAccess));
        save_login(
            store,
            Some(RateLimitSnapshot {
                captured_at_unix: 1_797_422_400,
                five_hour: Some(RateLimitWindowSnapshot {
                    used_percent: 40.0,
                    status: None,
                    reset_at_unix: None,
                }),
                seven_day: None,
                status: None,
                reset_at_unix: None,
                windows: Vec::new(),
            }),
        );

        let mut config = base_config(port);
        for name in ["claude-sub", "empty-sub"] {
            config.subscriptions.insert(
                name.to_string(),
                SubscriptionConfig {
                    kind: SubscriptionKind::Anthropic,
                    models: None,
                    thinking: ThinkingOutputMode::Expose,
                },
            );
        }
        config.agents.insert("claude".to_string(), AgentConfig::default());
        config.validate().unwrap();
        gateway::api::router_with_adapter_and_data_dir(config, Arc::new(FakeAdapter::default()), data)
    })
    .await;

    let res = s.chat(TOKEN, "a", body("orion", vec![user("hi")], false)).await;
    let _ = res.text().await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (status, text) = s.get("health").await;
    assert_eq!(status, 200);
    for private in [
        "someone@example.com",
        "private-project",
        "sub-access-canary",
        "sub-refresh-canary",
    ] {
        assert!(!text.contains(private), "{private} in {text}");
    }
    let health: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(health["port"], s.port);
    assert_eq!(health["profiles"], 2);
    assert!(health["uptime_seconds"].is_u64());
    assert!(health["config_loaded_at"].as_str().unwrap().ends_with('Z'));

    let agents = health["agents"].as_array().unwrap();
    let agent = |name: &str| agents.iter().find(|a| a["agent"] == name).unwrap();
    assert_eq!(agent("fake")["registered"], true);
    assert_eq!(agent("fake")["healthy"], true);
    assert_eq!(agent("fake")["recently_failed"], false);
    assert_eq!(agent("claude")["registered"], false);
    assert_eq!(agent("claude")["healthy"], false);

    let subs = health["subscriptions"].as_array().unwrap();
    assert_eq!(subs[0]["name"], "claude-sub");
    assert_eq!(subs[0]["type"], "anthropic");
    assert_eq!(subs[0]["login"], "logged_in");
    assert!(subs[0]["expires_in_seconds"].as_u64().unwrap() > 0);
    assert_eq!(subs[0]["quota"]["windows"][0]["label"], "5h");
    assert_eq!(subs[0]["quota"]["windows"][0]["used_percent"], 40.0);
    assert!(subs[0]["quota"]["captured_at"].is_string());
    assert_eq!(subs[1]["login"], "not_logged_in");
    assert_eq!(subs[1]["quota"], Value::Null);

    assert_eq!(health["traffic"]["capture"], false);
    assert_eq!(health["traffic"]["dropped_records"], 0);
    assert_eq!(health["traffic"]["size_bytes"], 0);
    assert!(health["logs"]["size_bytes"].as_u64().unwrap() > 0);
    if cfg!(windows) {
        assert!(health["memory"]["gateway_private_bytes"].as_u64().unwrap() > 1024 * 1024);
    }
}

#[tokio::test]
async fn health_marks_a_cooling_agent() {
    let s = serve(|port, data| {
        let ends_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 600;
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(
            data.join("agent-cooldowns.json"),
            format!(r#"{{"claude":{{"code":"auth","count":1,"ends_at":{ends_at}}}}}"#),
        )
        .unwrap();
        let mut config = base_config(port);
        config.agents.insert("claude".to_string(), AgentConfig::default());
        config.validate().unwrap();
        gateway::api::router_with_adapter_and_data_dir(config, Arc::new(FakeAdapter::default()), data)
    })
    .await;

    let (status, text) = s.get("health").await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&text).unwrap();
    let agents = health["agents"].as_array().unwrap();
    let agent = |name: &str| agents.iter().find(|a| a["agent"] == name).unwrap();
    assert_eq!(agent("claude")["cooling"]["code"], "auth");
    assert_eq!(agent("claude")["cooling"]["trial_in_flight"], false);
    assert_eq!(agent("fake")["cooling"], Value::Null);
}

/// A login whose access token ran out is reported as `expired_refreshable` (the next request
/// refreshes it), and a quota window carries the reset time the page compares with the clock.
#[tokio::test]
async fn health_reports_an_idle_expired_token_and_a_passed_window_for_the_page_to_soften() {
    const CAPTURED: u64 = 1_797_422_400;
    const RESET: u64 = 1_797_426_000;
    let s = serve(|port, data| {
        let store = TokenStore::new(&data, "idle-sub").with_folder_access(Arc::new(NoopFolderAccess));
        save_login_expiring(
            store,
            Some(RateLimitSnapshot {
                captured_at_unix: CAPTURED,
                five_hour: Some(RateLimitWindowSnapshot {
                    used_percent: 19.0,
                    status: None,
                    reset_at_unix: Some(RESET),
                }),
                seven_day: None,
                status: None,
                reset_at_unix: None,
                windows: Vec::new(),
            }),
            1_000,
        );
        let mut config = base_config(port);
        config.subscriptions.insert(
            "idle-sub".to_string(),
            SubscriptionConfig {
                kind: SubscriptionKind::Anthropic,
                models: None,
                thinking: ThinkingOutputMode::Expose,
            },
        );
        config.validate().unwrap();
        gateway::api::router_with_adapter_and_data_dir(config, Arc::new(FakeAdapter::default()), data)
    })
    .await;

    let (status, text) = s.get("health").await;
    assert_eq!(status, 200);
    for private in ["sub-access-canary", "sub-refresh-canary", "someone@example.com"] {
        assert!(!text.contains(private), "{private} in {text}");
    }
    let health: Value = serde_json::from_str(&text).unwrap();
    let sub = &health["subscriptions"][0];
    assert_eq!(sub["login"], "expired_refreshable");
    assert_eq!(sub["expires_in_seconds"], Value::Null);
    assert_eq!(
        sub["quota"]["captured_at"],
        gateway::subscriptions::format_unix_rfc3339(CAPTURED)
    );
    assert_eq!(
        sub["quota"]["windows"][0]["reset_at"],
        gateway::subscriptions::format_unix_rfc3339(RESET)
    );
}

/// The memory of the processes in the gateway's job, as `serve` sets it up.
#[cfg(windows)]
#[test]
fn child_process_memory_is_read_from_the_job() {
    use gateway::supervisor::job;

    job::ensure_process_job_object();
    let mut child = std::process::Command::new("cmd")
        .args(["/d", "/c", "ping -n 30 127.0.0.1 > NUL"])
        .spawn()
        .expect("spawn");
    let alone = job::process_private_bytes(child.id());
    let all = job::child_processes_memory();
    let _ = child.kill();
    let _ = child.wait();

    assert!(alone.expect("a child's memory") > 0);
    let (processes, bytes) = all.expect("a job of our own");
    assert!(processes >= 1);
    assert!(bytes > 0);
    assert!(job::own_private_bytes().unwrap() > 0);
}

// ---------------------------------------------------------------------------------------------
// Traffic
// ---------------------------------------------------------------------------------------------

async fn traffic_when(s: &Srv, records: usize) -> Value {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let t = s.json("traffic").await;
        if len_of(&t, "records") >= records {
            return t;
        }
        assert!(tokio::time::Instant::now() < deadline, "{t}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn tool_request(query: &str) -> Value {
    json!({
        "model": "orion/fake",
        "messages": [user(&format!("#tools [{{\"name\": \"lookup\", \"arguments\": {{\"q\": \"{query}\"}}}}]"))],
        "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}],
        "stream": false
    })
}

#[tokio::test]
async fn traffic_is_listed_filtered_grouped_marked_and_opened() {
    let s = start(|c| c.dashboard.capture = true).await;
    let empty = s.json("traffic").await;
    assert_eq!(empty["capture"], true);
    assert_eq!(empty["keep_days"], 3);
    assert_eq!(empty["max_mb"], 200);
    assert_eq!(empty["size_bytes"], 0);
    assert_eq!(empty["records"], json!([]));

    // Loop: the same call twice in one conversation. Once elsewhere: no mark.
    let sends: [(&str, &str, Value); 5] = [
        (TOKEN, "loop", tool_request("same")),
        (TOKEN, "loop", tool_request("same")),
        (TOKEN, "single", tool_request("same")),
        (TOKEN_OTHER, "loop", body("orion", vec![user("plain")], false)),
        (TOKEN, "loop", body("nope", vec![user("x")], false)),
    ];
    for (i, (token, conv, request)) in sends.into_iter().enumerate() {
        let res = s.chat(token, conv, request).await;
        let _ = res.text().await;
        traffic_when(&s, i + 1).await;
        // Distinct millisecond timestamps.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let all = s.json("traffic").await;
    assert_eq!(all["matched"], 5);
    assert_eq!(all["indexed"], 5);
    assert_eq!(all["older_not_indexed"], false);
    assert!(all["size_bytes"].as_u64().unwrap() > 0);
    let records = all["records"].as_array().unwrap();
    let stamps: Vec<&str> = records.iter().map(|r| r["ts"].as_str().unwrap()).collect();
    let mut newest_first = stamps.clone();
    newest_first.sort_by(|a, b| b.cmp(a));
    assert_eq!(stamps, newest_first);
    assert_eq!(records[0]["model"], "nope");
    assert_eq!(records[0]["status"], "error");
    for r in records {
        for body_key in ["request", "reply", "error"] {
            assert!(r.get(body_key).is_none(), "{body_key} in a list item");
        }
    }
    let repeated: Vec<bool> = records.iter().map(|r| r["repeated"].as_bool().unwrap()).collect();
    assert_eq!(repeated, [false, false, false, true, true], "{all}");
    assert_eq!(records[4]["tool_calls"][0]["name"], "lookup");
    assert_eq!(records[4]["tool_calls"][0]["repeated"], true);
    assert_eq!(records[2]["tool_calls"][0]["repeated"], false);

    let groups = all["conversations"].as_array().unwrap();
    assert_eq!(groups.len(), 3, "test/loop, test/single and other/loop: {all}");
    let looping = groups.iter().find(|g| g["repeated"] == true).unwrap();
    assert_eq!(looping["profile"], "test");
    assert_eq!(looping["requests"], 3);
    assert_eq!(looping["conversation"], records[4]["conversation"]);
    assert!(looping["first_ts"].as_str() < looping["last_ts"].as_str());

    let count = |t: &Value| (len_of(t, "records"), t["matched"].as_u64().unwrap());
    assert_eq!(count(&s.json("traffic?profile=other").await), (1, 1));
    assert_eq!(count(&s.json("traffic?model=orion%2Ffake").await), (3, 3));
    assert_eq!(count(&s.json("traffic?status=error").await), (1, 1));
    assert_eq!(count(&s.json("traffic?status=ok&profile=test").await), (3, 3));
    assert_eq!(count(&s.json("traffic?limit=2").await), (2, 5));
    assert_eq!(count(&s.json("traffic?limit=0").await), (1, 5));
    assert_eq!(count(&s.json("traffic?limit=999999").await), (5, 5));
    assert_eq!(count(&s.json("traffic?profile=&status=").await), (5, 5));
    let oldest = records[4]["ts"].as_str().unwrap();
    let newest = records[0]["ts"].as_str().unwrap();
    assert_eq!(count(&s.json(&format!("traffic?since={newest}")).await), (1, 1));
    assert_eq!(count(&s.json(&format!("traffic?until={oldest}")).await), (1, 1));
    assert_eq!(
        count(&s.json("traffic?since=2000-01-01&until=2000-01-02").await),
        (0, 0)
    );
    for bad in [
        "traffic?status=maybe",
        "traffic?limit=-1",
        "traffic?limit=ten",
        "traffic?since=yesterday",
        "traffic?until=2026-99-99",
    ] {
        let (status, text) = s.get(bad).await;
        assert_eq!((status, text.as_str()), (400, ""), "{bad}");
    }

    let id = records[4]["id"].as_str().unwrap();
    let full = s.json(&format!("traffic/{id}")).await;
    assert_eq!(full["id"], id);
    assert_eq!(full["answered_by"], "agent/fake");
    assert_eq!(full["request"]["model"], "orion/fake");
    assert_eq!(
        full["reply"]["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "lookup"
    );

    // Another file beside the records must stay out of reach.
    std::fs::write(s.data.join("secret.txt"), "not for the api").unwrap();
    for hostile in [
        "tr_000000000000000000000000",
        "nope",
        "..%2Fsecret.txt",
        "..%5Csecret.txt",
        "tr_..%2F..%2Fsecret.txt",
        "%ff%fe",
        "2026-12-17.jsonl",
        &"a".repeat(3000),
    ] {
        let (status, text) = s.get(&format!("traffic/{hostile}")).await;
        assert_eq!((status, text.as_str()), (404, ""), "{hostile}");
    }

    // `gateway traffic clear` while the server runs.
    gateway::traffic::clear_traffic_dir(&s.data.join("traffic")).unwrap();
    let cleared = s.json("traffic").await;
    assert_eq!(cleared["records"], json!([]));
    assert_eq!(s.get(&format!("traffic/{id}")).await.0, 404);
}

#[tokio::test]
async fn canary_secrets_are_in_no_api_answer() {
    let release = Arc::new(Notify::new());
    let (up, _up_stop) = mock_upstream(release.clone()).await;
    let keys = tempfile::tempdir().unwrap();
    let env_file = keys.path().join("keys.env");
    let upstream_key = "upstream-canary-key-998877665544";
    std::fs::write(&env_file, format!("UP_KEY={upstream_key}\n")).unwrap();
    let dotenv = format!("dotenv:{}#UP_KEY", env_file.display());

    let s = start(|c| {
        c.dashboard.capture = true;
        c.models.insert("up".to_string(), upstream(&up, vec![dotenv]));
        c.profiles.get_mut("test").unwrap().models = vec!["up/*".to_string()];
    })
    .await;
    let dash = s.token();
    let shapes = [
        "sk-ant-canary0123456789abcdefghij",
        "AIzaSyCanary0123456789abcdefghijklmn",
    ];
    let mut canaries: Vec<String> = vec![
        TOKEN.to_string(),
        TOKEN_OTHER.to_string(),
        upstream_key.to_string(),
        dash.clone(),
    ];
    canaries.extend(shapes.iter().map(|s| s.to_string()));
    let all = canaries.join(" ");

    for (conv, model) in [
        (all.as_str(), "orion".to_string()),
        ("m", format!("nope-{dash}-{TOKEN_OTHER}")),
        ("u", format!("up/ok-{upstream_key}")),
    ] {
        let res = s.chat(TOKEN, conv, body(&model, vec![user(&all)], false)).await;
        let _ = res.text().await;
    }
    let res = s
        .chat(TOKEN, "t", tool_request(&format!("{dash} {upstream_key}")))
        .await;
    let _ = res.text().await;

    // A request in flight whose model holds secrets.
    let url = format!("{}/v1/chat/completions", s.base);
    let slow_model = format!("up/slow-{dash}-{upstream_key}");
    let slow = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .bearer_auth(TOKEN)
            .json(&body(&slow_model, vec![user("hi")], false))
            .send()
            .await
    });
    s.now_when("the slow request", |n| len_of(n, "requests") == 1)
        .await;

    let traffic = traffic_when(&s, 4).await;
    let mut answers = vec![
        s.get("now").await.1,
        s.get("health").await.1,
        s.get("traffic").await.1,
    ];
    for r in traffic["records"].as_array().unwrap() {
        answers.push(s.get(&format!("traffic/{}", r["id"].as_str().unwrap())).await.1);
    }
    assert!(answers.iter().any(|a| a.contains("redacted")));
    for answer in &answers {
        for canary in &canaries {
            assert!(!answer.contains(canary.as_str()), "{canary} in {answer}");
        }
    }
    release.notify_one();
    let _ = slow.await;
    wait_until("the data folder", WAIT, || s.data.join("traffic").is_dir()).await;
}

/// With the real folder restriction: one access entry, the current user's, inherited by the file.
#[cfg(windows)]
#[test]
fn the_token_file_is_readable_by_the_current_user_only() {
    let dir = tempfile::tempdir().unwrap();
    assert!(Dashboard::start(&base_config(8790), dir.path(), &SecretVault::new()).is_some());
    let icacls = PathBuf::from(std::env::var_os("SystemRoot").unwrap())
        .join("System32")
        .join("icacls.exe");
    for path in [dir.path().join("dashboard"), token_path(dir.path())] {
        let out = std::process::Command::new(&icacls).arg(&path).output().unwrap();
        assert!(out.status.success());
        let text = String::from_utf8_lossy(&out.stdout);
        let entries: Vec<&str> = text.lines().filter(|l| l.contains(":(")).collect();
        assert_eq!(entries.len(), 1, "{text}");
        let user = std::env::var("USERNAME").unwrap().to_lowercase();
        assert!(entries[0].to_lowercase().contains(&user), "{text}");
    }
}

// ---------------------------------------------------------------------------------------------
// #033 S3: GET /dashboard page, strict headers/CSP, and `gateway dashboard` CLI
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn dashboard_page_checks_host_and_method_without_token_and_sends_strict_headers() {
    let s = start(|c| c.dashboard.capture = true).await;
    let host = format!("127.0.0.1:{}", s.port);

    let refused = |r: &Raw, status: u16, what: &str| {
        assert_eq!(r.status, status, "{what}");
        assert_eq!(r.body, "", "{what}: a refusal carries no detail");
        assert!(r.headers.contains("cache-control: no-store"), "{what}");
        assert!(!r.headers.contains("access-control-"), "{what}");
    };

    for foreign in [
        "evil.example".to_string(),
        format!("evil.example:{}", s.port),
        format!("127.0.0.1.evil.example:{}", s.port),
        "127.0.0.1:1".to_string(),
    ] {
        refused(
            &s.call("GET", "/dashboard", Some(&foreign), None).await,
            403,
            &foreign,
        );
    }
    refused(&s.call("GET", "/dashboard", None, None).await, 403, "no Host");
    refused(
        &s.call("GET", "http://evil.example/dashboard", Some(&host), None)
            .await,
        403,
        "foreign absolute-form target",
    );

    for method in ["POST", "PUT", "DELETE", "OPTIONS", "PATCH", "HEAD"] {
        refused(
            &s.call(method, "/dashboard", Some(&host), None).await,
            405,
            method,
        );
    }

    for good in [
        host.clone(),
        format!("localhost:{}", s.port),
        format!("[::1]:{}", s.port),
        "127.0.0.1".to_string(),
    ] {
        let r = s.call("GET", "/dashboard", Some(&good), None).await;
        assert_eq!(r.status, 200, "{good}");
        assert!(r.headers.contains("cache-control: no-store"), "{good}");
        assert!(r.headers.contains("x-content-type-options: nosniff"), "{good}");
        assert!(r.headers.contains("x-frame-options: deny"), "{good}");
        assert!(r.headers.contains("referrer-policy: no-referrer"), "{good}");
        assert!(r.headers.contains("content-type: text/html"), "{good}");
        assert!(!r.headers.contains("access-control-"), "{good}");

        let csp_line = r
            .headers
            .lines()
            .find(|l| l.starts_with("content-security-policy:"))
            .expect("CSP header");
        assert!(csp_line.contains("default-src 'none'"), "{csp_line}");
        assert!(csp_line.contains("connect-src 'self'"), "{csp_line}");
        assert!(csp_line.contains("frame-ancestors 'none'"), "{csp_line}");
        assert!(csp_line.contains("script-src 'sha256-"), "{csp_line}");
        assert!(csp_line.contains("style-src 'sha256-"), "{csp_line}");
        assert!(!csp_line.contains("unsafe-inline"), "{csp_line}");
        assert!(!r.body.contains(&s.token()), "page must never embed the token");
        assert!(r.body.contains("open with gateway dashboard"));
    }
}

#[tokio::test]
async fn replies_keep_their_framing_with_dashboard_and_capture_both_on() {
    let s = start(|c| c.dashboard.capture = true).await;
    for (model, status) in [("orion", 200), ("no-such-model", 404)] {
        let res = s.chat(TOKEN, "c", body(model, vec![user("hi")], false)).await;
        assert_eq!(res.status().as_u16(), status);
        let length: usize = res.headers()["content-length"].to_str().unwrap().parse().unwrap();
        assert!(res.headers().get("transfer-encoding").is_none());
        assert_eq!(res.bytes().await.unwrap().len(), length);
    }
}

#[derive(Default)]
struct RecordingOpener {
    urls: std::sync::Mutex<Vec<String>>,
}

impl BrowserOpener for RecordingOpener {
    fn open(&self, url: &str) -> Result<(), String> {
        self.urls.lock().unwrap().push(url.to_string());
        Ok(())
    }
}

#[tokio::test]
async fn dashboard_command_checks_state_opens_fragment_url_and_hides_token() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("gateway.toml");
    let opener = RecordingOpener::default();

    // 1. Dashboard off in config -> clear error.
    let mut cfg = base_config(8799);
    cfg.dashboard.enabled = false;
    assert!(
        open_dashboard(&cfg_path, &cfg, dir.path(), None, false, &opener)
            .await
            .unwrap_err()
            .contains("dashboard is off")
    );

    // 2. Dashboard on in config, but gateway is not running -> clear error.
    let probe_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unused_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);
    cfg.dashboard.enabled = true;
    cfg.server.port = unused_port;
    assert!(
        open_dashboard(&cfg_path, &cfg, dir.path(), None, false, &opener)
            .await
            .unwrap_err()
            .contains("not running")
    );

    // 3. Gateway running with dashboard off -> clear error.
    let off_srv = start(|c| c.dashboard.enabled = false).await;
    cfg.server.port = off_srv.port;
    assert!(
        open_dashboard(&cfg_path, &cfg, &off_srv.data, None, false, &opener)
            .await
            .unwrap_err()
            .contains("dashboard is off")
    );

    // 4. Gateway running with dashboard on -> opens browser with #token=... and hides token from output.
    let on_srv = start(|_| {}).await;
    let tok = on_srv.token();
    cfg.server.port = on_srv.port;
    let outcome = open_dashboard(&cfg_path, &cfg, &on_srv.data, None, false, &opener)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        DashboardOutcome::Opened(format!("http://127.0.0.1:{}/dashboard", on_srv.port))
    );
    let opened = opener.urls.lock().unwrap().clone();
    assert_eq!(
        opened,
        vec![format!("http://127.0.0.1:{}/dashboard#token={tok}", on_srv.port)]
    );

    // 5. `--show` prints the signed-in URL without calling the browser opener.
    let show_outcome = open_dashboard(&cfg_path, &cfg, &on_srv.data, None, true, &opener)
        .await
        .unwrap();
    assert_eq!(
        show_outcome,
        DashboardOutcome::Url(format!("http://127.0.0.1:{}/dashboard#token={tok}", on_srv.port))
    );
    assert_eq!(opener.urls.lock().unwrap().len(), 1);

    // 6. Real `gateway dashboard` CLI binary checks.
    let write_cfg = |enabled: bool, port: u16| {
        std::fs::write(
            &cfg_path,
            format!(
                "[server]\nbind = \"127.0.0.1\"\nport = {port}\n\
                 [dashboard]\nenabled = {enabled}\n\
                 [profiles.test]\ntoken = \"{TOKEN}\"\n"
            ),
        )
        .unwrap();
    };
    write_cfg(false, unused_port);
    let out_off = tokio::process::Command::new(env!("CARGO_BIN_EXE_gateway"))
        .args([
            "dashboard",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            on_srv.data.to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(!out_off.status.success());
    assert!(
        String::from_utf8_lossy(&out_off.stderr).contains("dashboard is off"),
        "{}",
        String::from_utf8_lossy(&out_off.stderr)
    );

    write_cfg(true, unused_port);
    let out_down = tokio::process::Command::new(env!("CARGO_BIN_EXE_gateway"))
        .args([
            "dashboard",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            on_srv.data.to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(!out_down.status.success());
    assert!(
        String::from_utf8_lossy(&out_down.stderr).contains("not running"),
        "{}",
        String::from_utf8_lossy(&out_down.stderr)
    );

    write_cfg(true, on_srv.port);
    let out_show = tokio::process::Command::new(env!("CARGO_BIN_EXE_gateway"))
        .env("NO_PROXY", "127.0.0.1,localhost")
        .args([
            "dashboard",
            "--show",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            on_srv.data.to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(
        out_show.status.success(),
        "{}",
        String::from_utf8_lossy(&out_show.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out_show.stdout).trim(),
        format!("http://127.0.0.1:{}/dashboard#token={tok}", on_srv.port)
    );
}

#[tokio::test]
async fn utf8_multibyte_and_answered_by_redaction_in_dashboard_api() {
    let release = Arc::new(Notify::new());
    let (up, _up_stop) = mock_upstream(release.clone()).await;
    let s = start(|c| {
        c.dashboard.capture = true;
        c.models.insert("up".to_string(), upstream(&up, Vec::new()));
        c.profiles.get_mut("test").unwrap().models = vec!["up/*".to_string()];
    })
    .await;
    let dash = s.token();

    // 1. UTF-8 multibyte text + dashboard token in upstream model (`answered_by`) + oversize model.
    for (conv, model, prompt) in [
        (
            "u1",
            "orion/fake".to_string(),
            "What’s up? Don’t panic — café 中文 🦀",
        ),
        ("u2", format!("up/{dash}"), "helloé"),
        ("u3", format!("up/{}", "a".repeat(300)), "oversize upstream"),
    ] {
        let res = s.chat(TOKEN, conv, body(&model, vec![user(prompt)], false)).await;
        assert_eq!(res.status(), 200, "{conv}");
        let _ = res.text().await;
    }

    // 2. Slow UTF-8 model in flight on `/dashboard/api/now`.
    let base = s.base.clone();
    let slow_model = "up/slow-é-🦀-What’s";
    let slow = tokio::spawn(async move {
        reqwest::Client::new()
            .post(format!("{base}/v1/chat/completions"))
            .bearer_auth(TOKEN)
            .json(&body(slow_model, vec![user("é")], false))
            .send()
            .await
    });
    s.now_when("slow utf8 request", |n| len_of(n, "requests") == 1)
        .await;
    let now_txt = s.get("now").await.1;
    assert!(now_txt.contains("What’s"), "{now_txt}");
    release.notify_one();
    let _ = slow.await;

    let traffic = traffic_when(&s, 4).await;
    let list_txt = serde_json::to_string(&traffic).unwrap();
    assert!(
        !list_txt.contains(&dash),
        "dashboard token leaked in traffic list: {list_txt}"
    );

    for r in traffic["records"].as_array().unwrap() {
        let id = r["id"].as_str().unwrap();
        let detail_txt = s.get(&format!("traffic/{id}")).await.1;
        assert!(
            !detail_txt.contains(&dash),
            "dashboard token leaked in traffic/{id}: {detail_txt}"
        );
    }
    let u2 = traffic["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["answered_by"] == "up/[redacted]");
    assert!(u2.is_some(), "expected redacted answered_by: {traffic}");
    let u3 = traffic["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["answered_by"] == "(upstream name too long)");
    assert!(u3.is_some(), "expected capped answered_by: {traffic}");
}

// ---------------------------------------------------------------------------------------------
// #036 S3: Traffic detail attempts, live attempts in /api/now, and clear coverage
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn now_returns_live_attempts_and_traffic_detail_returns_ordered_attempts_and_clears() {
    // 1. Live attempt appears in `/dashboard/api/now` (`attempts` + matching parent `id`) while streaming.
    let gate = GateAdapter::default();
    let s_live = start_with(Arc::new(gate.clone()), |c| {
        c.dashboard.capture = true;
        c.dashboard.capture_upstream = true;
    })
    .await;

    let mut stream_res = s_live
        .chat(
            TOKEN,
            "conv-s3-live",
            body("orion", vec![user("#hold live")], true),
        )
        .await;
    read_stream_until(&mut stream_res, "holding", WAIT).await;

    let now = s_live
        .now_when("live attempt in /api/now", |n| len_of(n, "attempts") == 1)
        .await;
    assert_eq!(len_of(&now, "requests"), 1);
    let req_id = now["requests"][0]["id"].as_str().expect("live request id");
    assert!(req_id.starts_with("tr_"), "{req_id}");
    let la = &now["attempts"][0];
    assert_eq!(la["parent"].as_str(), Some(req_id));
    assert_eq!(la["n"], 1);
    assert_eq!(la["tier"], "agent");
    assert_eq!(la["name"], "fake");
    assert_eq!(la["model"], "orion");
    assert!(la["bytes"].as_u64().unwrap() >= "holding".len() as u64);
    assert_eq!(la["streaming"], true);
    assert!(la["age_ms"].is_u64());

    gate.release();
    let _ = stream_res.text().await;
    s_live
        .now_when("live attempt cleared on finish", |n| len_of(n, "attempts") == 0)
        .await;

    let live_traffic = traffic_when(&s_live, 1).await;
    let finished_id = live_traffic["records"][0]["id"].as_str().unwrap();
    assert_eq!(finished_id, req_id);
    let live_detail = s_live.json(&format!("traffic/{finished_id}")).await;
    let live_atts = live_detail["attempts"].as_array().expect("attempts array");
    assert_eq!(live_atts.len(), 1);
    assert_eq!(live_atts[0]["n"], 1);
    assert_eq!(live_atts[0]["status"], "ok");

    // 2. Passthrough chain (rate-limit -> fallback) + cooldown skip + XSS payload + secret redaction + clear.
    let key1_canary = "canary-s3-chain-key-one-112233";
    let key2_canary = "canary-s3-chain-key-two-445566";
    let xss = "<script>alert(1)</script><img src=x onerror=alert(2)>";
    let up_app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(b): Json<Value>| async move {
            if b["model"] == "fail-model" {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({"error": {"message": format!("429 {key1_canary} {xss}")}})),
                )
                    .into_response();
            }
            (
                StatusCode::OK,
                Json(json!({
                    "id": "up_ok",
                    "object": "chat.completion",
                    "created": 1,
                    "model": "ok-model",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": format!("ok {key2_canary} {xss}")}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8}
                })),
            )
                .into_response()
        }),
    );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    let (up_tx, up_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(up_listener, up_app)
            .with_graceful_shutdown(async {
                let _ = up_rx.await;
            })
            .await;
    });
    let up_url = format!("http://127.0.0.1:{up_port}/v1");

    let keys = tempfile::tempdir().unwrap();
    let env_file = keys.path().join("keys.env");
    std::fs::write(&env_file, format!("K1={key1_canary}\nK2={key2_canary}\n")).unwrap();

    let s = start(|c| {
        c.dashboard.capture = true;
        c.dashboard.capture_upstream = true;
        c.models.insert(
            "up1".to_string(),
            UpstreamConfig {
                base_url: up_url.clone(),
                keys: vec![format!("dotenv:{}#K1", env_file.display())],
                models: Some(vec!["fail-model".to_string()]),
            },
        );
        c.models.insert(
            "up2".to_string(),
            UpstreamConfig {
                base_url: up_url.clone(),
                keys: vec![format!("dotenv:{}#K2", env_file.display())],
                models: Some(vec!["ok-model".to_string()]),
            },
        );
        c.chains.insert(
            "mix".to_string(),
            ChainConfig {
                models: vec!["up1/fail-model".to_string(), "up2/ok-model".to_string()],
                cooldown_seconds: 60,
            },
        );
        c.profiles.get_mut("test").unwrap().models =
            vec!["up1/*".to_string(), "up2/*".to_string(), "mix".to_string()];
    })
    .await;

    // Request A: fails on up1(429) -> takes over to up2(200).
    let r1 = s
        .chat(
            TOKEN,
            "s3-c1",
            body("mix", vec![user(&format!("hi {xss}"))], false),
        )
        .await;
    assert_eq!(r1.status(), 200);
    let _ = r1.text().await;

    // Request B (inside cooldown): skips up1(cooldown) -> ok on up2(200).
    let r2 = s
        .chat(TOKEN, "s3-c2", body("mix", vec![user("second")], false))
        .await;
    assert_eq!(r2.status(), 200);
    let _ = r2.text().await;

    let traffic = traffic_when(&s, 2).await;
    let recs = traffic["records"].as_array().unwrap();
    let newest_id = recs[0]["id"].as_str().unwrap();
    let oldest_id = recs[1]["id"].as_str().unwrap();

    let d1 = s.json(&format!("traffic/{oldest_id}")).await;
    let a1 = d1["attempts"].as_array().expect("d1 attempts");
    assert_eq!(a1.len(), 2);
    assert_eq!(a1[0]["n"], 1);
    assert_eq!(a1[0]["target"]["name"], "up1");
    assert_eq!(a1[0]["status"], "failed");
    assert_eq!(a1[0]["failure"], "rate_limit");
    assert_eq!(a1[0]["took_over_by"], "up2");
    assert_eq!(a1[1]["n"], 2);
    assert_eq!(a1[1]["target"]["name"], "up2");
    assert_eq!(a1[1]["status"], "ok");

    let d2 = s.json(&format!("traffic/{newest_id}")).await;
    let a2 = d2["attempts"].as_array().expect("d2 attempts");
    assert_eq!(a2.len(), 2);
    assert_eq!(a2[0]["n"], 1);
    assert_eq!(a2[0]["target"]["name"], "up1");
    assert_eq!(a2[0]["status"], "skipped");
    assert_eq!(a2[0]["failure"], "cooldown");
    assert_eq!(a2[1]["n"], 2);
    assert_eq!(a2[1]["target"]["name"], "up2");
    assert_eq!(a2[1]["status"], "ok");

    // Secrets redacted in attempt API output too.
    let d1_txt = s.get(&format!("traffic/{oldest_id}")).await.1;
    assert!(!d1_txt.contains(key1_canary));
    assert!(!d1_txt.contains(key2_canary));
    assert!(d1_txt.contains("[redacted]"));

    // `gateway traffic clear` covers both requests and attempts.
    gateway::traffic::clear_traffic_dir(&s.data.join("traffic")).unwrap();
    assert_eq!(s.json("traffic").await["records"], json!([]));
    assert_eq!(s.get(&format!("traffic/{oldest_id}")).await.0, 404);
    assert_eq!(s.get(&format!("traffic/{newest_id}")).await.0, 404);

    let _ = up_tx.send(());
}

#[tokio::test]
async fn dashboard_accepts_configured_loopback_bind_127_0_0_2_and_refuses_others() {
    let s = start(|c| c.server.bind = "127.0.0.2".to_string()).await;
    let tok = s.token();
    let bind_host = format!("127.0.0.2:{}", s.port);

    let page = s.call("GET", "/dashboard", Some(&bind_host), None).await;
    assert_eq!(page.status, 200);
    let page_no_port = s.call("GET", "/dashboard", Some("127.0.0.2"), None).await;
    assert_eq!(page_no_port.status, 200);
    let api = s
        .call("GET", "/dashboard/api/health", Some(&bind_host), Some(&tok))
        .await;
    assert_eq!(api.status, 200);

    for bad in [
        format!("127.0.0.3:{}", s.port),
        "127.0.0.2:1".to_string(),
        format!("evil.example:{}", s.port),
    ] {
        let r = s.call("GET", "/dashboard", Some(&bad), None).await;
        assert_eq!(r.status, 403, "{bad}");
        let api_r = s
            .call("GET", "/dashboard/api/health", Some(&bad), Some(&tok))
            .await;
        assert_eq!(api_r.status, 403, "{bad}");
    }
}
