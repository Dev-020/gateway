//! Integration tests for #039 P4a: `POST /dashboard/api/usage/refresh`.
//!
//! Hard rule: every test builds its `SubscriptionRegistry` by hand with local mocks or fakes and
//! uses `router_with_passthrough_and_subscriptions`. No test reaches a real provider.

mod support;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use gateway::config::{
    Config, ConversationKeyMode, DashboardConfig, DefaultWorkspace, ProfileConfig, ServerConfig,
    SubscriptionConfig, SubscriptionKind, ThinkingOutputMode,
};
use gateway::dashboard::read_token;
use gateway::passthrough::PassthroughOptions;
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::oauth::{
    FolderAccess, OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore,
};
use gateway::subscriptions::{
    SubscriptionAttempt, SubscriptionProvider, SubscriptionRegistry, SubscriptionRequest, UsageReport,
    UsageWindow,
};
use serde_json::{Value, json};
use support::guard::ServerGuard;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, oneshot};

const PROFILE_TOKEN: &str = "profile-token-canary-9876543210abcdef";
const ACCESS_TOKEN: &str = "sk-ant-oat01-ACCESS-CANARY-112233";
const REFRESH_TOKEN: &str = "sk-ant-ort01-REFRESH-CANARY-445566";
const WAIT: Duration = Duration::from_secs(10);

struct NoopFolderAccess;

impl FolderAccess for NoopFolderAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Ok(())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

fn base_config(port: u16) -> Config {
    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(PROFILE_TOKEN),
            allowed_agents: vec!["fake".to_string()],
            default_agent: Some("fake".to_string()),
            keepalive_seconds: 20,
            stream_default: false,
            default_workspace: DefaultWorkspace::Empty,
            tool_policy: PolicyLevel::All,
            conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
            ..ProfileConfig::default()
        },
    );
    Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            max_resident_agents: 8,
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
            .expect("dashboard token")
            .expose_secret()
            .to_string()
    }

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
        let (head, body) = text.split_once("\r\n\r\n").expect("http reply");
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        Raw {
            status,
            headers: head.to_ascii_lowercase(),
            body: body.to_string(),
        }
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        host: Option<&str>,
        token: Option<&str>,
        origins: &[&str],
        body: &str,
    ) -> Raw {
        let host = host.map_or(String::new(), |h| format!("Host: {h}\r\n"));
        let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
        let origin_hdrs: String = origins.iter().map(|o| format!("Origin: {o}\r\n")).collect();
        self.raw(&format!(
            "{method} {path} HTTP/1.1\r\n{host}{auth}{origin_hdrs}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ))
        .await
    }

    async fn get_health(&self) -> Value {
        let res = reqwest::Client::new()
            .get(format!("{}/dashboard/api/health", self.base))
            .bearer_auth(self.token())
            .send()
            .await
            .expect("health request");
        assert_eq!(res.status(), 200);
        res.json().await.expect("health json")
    }
}

async fn serve(build: impl FnOnce(u16, PathBuf) -> (Config, SubscriptionRegistry)) -> Srv {
    let temp = tempfile::tempdir().expect("temp dir");
    let data = temp.path().to_path_buf();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (config, subs) = build(port, data.clone());
    config.validate().expect("valid config");
    let app = gateway::api::router_with_passthrough_and_subscriptions(
        config,
        data.clone(),
        PassthroughOptions::default(),
        Arc::new(subs),
    );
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

fn save_login_sync(store: TokenStore, usage: Option<RateLimitSnapshot>) {
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            store
                .save_login(OAuthTokenState {
                    access: Secret::new(ACCESS_TOKEN),
                    refresh: Secret::new(REFRESH_TOKEN),
                    expires_at_unix: u64::MAX / 2,
                    account_label: Some("user@example.com".to_string()),
                    project_id: Some("secret-proj".to_string()),
                    eligibility: Some("ok".to_string()),
                })
                .await
                .unwrap();
            if let Some(snap) = usage {
                store.write_usage_cache(snap).await.unwrap();
            }
        });
    })
    .join()
    .unwrap();
}

fn sub_cfg(kind: SubscriptionKind) -> SubscriptionConfig {
    SubscriptionConfig {
        kind,
        models: None,
        thinking: ThinkingOutputMode::Expose,
    }
}

fn initial_snapshot(captured_at: u64, used: f64) -> RateLimitSnapshot {
    RateLimitSnapshot {
        captured_at_unix: captured_at,
        five_hour: Some(RateLimitWindowSnapshot {
            used_percent: used,
            status: None,
            reset_at_unix: None,
        }),
        seven_day: None,
        status: None,
        reset_at_unix: None,
        windows: vec![UsageWindow {
            label: "5h".to_string(),
            used_percent: used,
            remaining_percent: 100.0 - used,
            reset_at: None,
        }],
    }
}

async fn spawn_mock_usage<F, Fut>(handler: F) -> (String, oneshot::Sender<()>)
where
    F: Fn() -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = axum::response::Response> + Send,
{
    let app = Router::new().route(
        "/api/oauth/usage",
        get(move || {
            let h = handler.clone();
            async move { h().await }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), tx)
}

fn local_anthropic(store: TokenStore, mock_base: &str) -> AnthropicSubscription {
    AnthropicSubscription::with_store_and_endpoints(
        store,
        AnthropicEndpoints {
            authorize_url: format!("{mock_base}/unused/auth"),
            token_url: format!("{mock_base}/v1/oauth/token"),
            usage_url: format!("{mock_base}/api/oauth/usage"),
            messages_url: format!("{mock_base}/v1/messages"),
            models_url: format!("{mock_base}/v1/models"),
            headless_redirect_url: format!("{mock_base}/unused/cb"),
            loopback_port: 0,
            ..AnthropicEndpoints::default()
        },
    )
}

struct EchoLeakProvider {
    name: String,
    store: TokenStore,
    leak_text: Arc<std::sync::Mutex<String>>,
}

#[async_trait]
impl SubscriptionProvider for EchoLeakProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn model_ids(&self) -> Vec<String> {
        Vec::new()
    }

    async fn attempt(&self, _model_id: &str, _req: SubscriptionRequest<'_>) -> SubscriptionAttempt {
        unreachable!("not used")
    }

    async fn usage(&self) -> UsageReport {
        // Save a brand-new rotated login during the run (as a token refresh does) so the reply
        // must read the secret vault after the run finishes to redact these tokens.
        let _ = self
            .store
            .save_login(OAuthTokenState {
                access: Secret::new("rotated-access-canary-opaque-5555-zzzz"),
                refresh: Secret::new("rotated-refresh-canary-opaque-6666-yyyy"),
                expires_at_unix: 99_999_999_999,
                account_label: Some("leaky@example.test".to_string()),
                project_id: None,
                eligibility: None,
            })
            .await;
        let leak = self.leak_text.lock().unwrap().clone();
        UsageReport {
            name: self.name.clone(),
            windows: Vec::new(),
            source: None,
            note: Some(format!("provider echoed {leak}")),
        }
    }

    fn attach_secret_vault(&self, vault: gateway::secret::SecretVault) {
        self.store.attach_secret_vault(vault);
    }
}

#[tokio::test]
async fn access_rules_for_refresh_and_existing_get_routes() {
    let s = serve(|port, _data| {
        let cfg = base_config(port);
        (cfg, SubscriptionRegistry::new())
    })
    .await;
    let tok = s.token();
    let host = format!("127.0.0.1:{}", s.port);
    let path = "/dashboard/api/usage/refresh";

    let refused = |r: &Raw, expected: u16, what: &str| {
        assert_eq!(r.status, expected, "{what}: {}", r.body);
        assert_eq!(r.body, "", "{what}: bare refusal expected");
        assert!(r.headers.contains("cache-control: no-store"), "{what}");
        assert!(r.headers.contains("x-content-type-options: nosniff"), "{what}");
        assert!(!r.headers.contains("access-control-"), "{what}");
    };

    // Token checks
    refused(
        &s.call("POST", path, Some(&host), None, &[], "").await,
        401,
        "missing token",
    );
    refused(
        &s.call("POST", path, Some(&host), Some(&"0".repeat(64)), &[], "")
            .await,
        401,
        "wrong token",
    );
    refused(
        &s.call("POST", path, Some(&host), Some(PROFILE_TOKEN), &[], "")
            .await,
        401,
        "profile token",
    );

    // Host checks
    refused(
        &s.call("POST", path, Some("evil.example"), Some(&tok), &[], "")
            .await,
        403,
        "wrong Host",
    );
    refused(
        &s.call("POST", path, None, Some(&tok), &[], "").await,
        403,
        "missing Host",
    );
    refused(
        &s.call(
            "POST",
            &format!("http://evil.example{path}"),
            Some(&host),
            Some(&tok),
            &[],
            "",
        )
        .await,
        403,
        "foreign absolute URI",
    );

    // Origin checks
    refused(
        &s.call(
            "POST",
            path,
            Some(&host),
            Some(&tok),
            &["http://evil.example"],
            "",
        )
        .await,
        403,
        "foreign Origin",
    );
    refused(
        &s.call("POST", path, Some(&host), Some(&tok), &["null"], "").await,
        403,
        "Origin: null",
    );
    let own_origin = format!("http://{host}");
    refused(
        &s.call(
            "POST",
            path,
            Some(&host),
            Some(&tok),
            &[&own_origin, &own_origin],
            "",
        )
        .await,
        403,
        "duplicate Origin",
    );

    // Methods
    refused(
        &s.call("GET", path, Some(&host), Some(&tok), &[], "").await,
        405,
        "GET on refresh",
    );
    for other in ["/dashboard/api/health", "/dashboard/api/traffic"] {
        refused(
            &s.call("POST", other, Some(&host), Some(&tok), &[], "").await,
            405,
            other,
        );
    }

    // Own Origin (ASCII case-insensitive) succeeds with 200 and ignores any request body.
    let ok = s
        .call(
            "POST",
            path,
            Some(&host),
            Some(&tok),
            &[&format!("HTTP://{host}")],
            r#"{"ignored":true}"#,
        )
        .await;
    assert_eq!(ok.status, 200, "{}", ok.body);
    assert!(ok.headers.contains("cache-control: no-store"));
    assert!(ok.headers.contains("x-content-type-options: nosniff"));
    assert!(!ok.headers.contains("access-control-"));
    let body: Value = serde_json::from_str(&ok.body).expect("json");
    assert_eq!(body["subscriptions"], json!([]));
    assert!((1..=60).contains(&body["retry_after_seconds"].as_u64().unwrap()));

    // Wait-free check: a second server verifies no Origin header also gets 200.
    let s2 = serve(|port, _data| (base_config(port), SubscriptionRegistry::new())).await;
    let host2 = format!("127.0.0.1:{}", s2.port);
    let ok2 = s2
        .call("POST", path, Some(&host2), Some(&s2.token()), &[], "")
        .await;
    assert_eq!(ok2.status, 200, "{}", ok2.body);
}

#[tokio::test]
async fn concurrency_409_cooldown_429_skipped_failed_and_cached_results() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let unlogged_calls = Arc::new(AtomicUsize::new(0));

    let entered_c = Arc::clone(&entered);
    let release_c = Arc::clone(&release);
    let (slow_base, _stop_slow) = spawn_mock_usage(move || {
        let entered_c = Arc::clone(&entered_c);
        let release_c = Arc::clone(&release_c);
        async move {
            entered_c.notify_one();
            release_c.notified().await;
            (
                StatusCode::OK,
                Json(json!({ "five_hour": { "utilization": 55.0 } })),
            )
                .into_response()
        }
    })
    .await;

    let ul_c = Arc::clone(&unlogged_calls);
    let (unlogged_base, _stop_ul) = spawn_mock_usage(move || {
        let ul_c = Arc::clone(&ul_c);
        async move {
            ul_c.fetch_add(1, Ordering::SeqCst);
            (StatusCode::OK, Json(json!({}))).into_response()
        }
    })
    .await;

    let (fail_base, _stop_fail) = spawn_mock_usage(|| async {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "boom" })),
        )
            .into_response()
    })
    .await;

    let (limit_base, _stop_lim) = spawn_mock_usage(|| async {
        (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "slow down" })),
        )
            .into_response()
    })
    .await;

    let s = serve(|port, data| {
        let mut cfg = base_config(port);
        let mut subs = SubscriptionRegistry::new();

        for (name, base, logged, snap) in [
            (
                "alpha-slow",
                slow_base.as_str(),
                true,
                Some(initial_snapshot(1_000, 10.0)),
            ),
            ("beta-unlogged", unlogged_base.as_str(), false, None),
            (
                "gamma-fail",
                fail_base.as_str(),
                true,
                Some(initial_snapshot(2_000, 30.0)),
            ),
            (
                "delta-429",
                limit_base.as_str(),
                true,
                Some(initial_snapshot(3_000, 44.0)),
            ),
        ] {
            let store = TokenStore::new(&data, name).with_folder_access(Arc::new(NoopFolderAccess));
            if logged {
                save_login_sync(store.clone(), snap);
            }
            cfg.subscriptions
                .insert(name.to_string(), sub_cfg(SubscriptionKind::Anthropic));
            subs.insert(name, Arc::new(local_anthropic(store, base)));
        }
        (cfg, subs)
    })
    .await;

    let url = format!("{}/dashboard/api/usage/refresh", s.base);
    let tok = s.token();
    let tok_c = tok.clone();
    let url_c = url.clone();

    let first = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url_c)
            .bearer_auth(tok_c)
            .send()
            .await
            .expect("first refresh")
    });

    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("slow mock entered");

    // Second concurrent press gets 409 while the first is still running.
    let busy = reqwest::Client::new()
        .post(&url)
        .bearer_auth(&tok)
        .send()
        .await
        .expect("busy refresh");
    assert_eq!(busy.status(), 409);
    let busy_json: Value = busy.json().await.unwrap();
    assert_eq!(busy_json, json!({ "error": "a refresh is already running" }));

    release.notify_waiters();
    let first_resp = first.await.unwrap();
    assert_eq!(first_resp.status(), 200);
    let done: Value = first_resp.json().await.unwrap();

    // Order matches configured (BTreeMap) subscription order.
    let entries = done["subscriptions"].as_array().unwrap();
    let by_name: BTreeMap<&str, &Value> = entries.iter().map(|e| (e["name"].as_str().unwrap(), e)).collect();
    assert_eq!(
        entries
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["alpha-slow", "beta-unlogged", "delta-429", "gamma-fail"]
    );
    assert_eq!(by_name["alpha-slow"]["result"], "updated");
    assert_eq!(by_name["alpha-slow"]["note"], Value::Null);
    assert_eq!(by_name["beta-unlogged"]["result"], "skipped");
    assert_eq!(by_name["beta-unlogged"]["note"], "not logged in");
    assert_eq!(unlogged_calls.load(Ordering::SeqCst), 0);
    assert_eq!(by_name["delta-429"]["result"], "cached");
    assert!(by_name["delta-429"]["note"].as_str().unwrap().contains("429"));
    assert_eq!(by_name["gamma-fail"]["result"], "failed");
    assert!(by_name["gamma-fail"]["note"].as_str().unwrap().contains("500"));

    // Earlier figures for the failing subscription are preserved in health.
    let health = s.get_health().await;
    let h_subs: BTreeMap<&str, &Value> = health["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["name"].as_str().unwrap(), e))
        .collect();
    assert_eq!(h_subs["gamma-fail"]["quota"]["windows"][0]["used_percent"], 30.0);
    assert_eq!(h_subs["alpha-slow"]["quota"]["windows"][0]["used_percent"], 55.0);

    // Immediate press after completion gets 429 with Retry-After in 1..=60.
    let too_soon = reqwest::Client::new()
        .post(&url)
        .bearer_auth(&tok)
        .send()
        .await
        .expect("too soon refresh");
    assert_eq!(too_soon.status(), 429);
    let ra: u64 = too_soon
        .headers()
        .get("retry-after")
        .expect("Retry-After header")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=60).contains(&ra), "Retry-After={ra}");
    let too_soon_json: Value = too_soon.json().await.unwrap();
    assert_eq!(too_soon_json["error"], "refreshed too recently");
    assert_eq!(too_soon_json["retry_after_seconds"], ra);
}

#[tokio::test]
async fn claude_refresh_updates_health_and_empty_reply_keeps_earlier_figures() {
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let (mock_base, _stop) = spawn_mock_usage(move || {
        let mode_c = Arc::clone(&mode_c);
        async move {
            if mode_c.load(Ordering::SeqCst) == 0 {
                (
                    StatusCode::OK,
                    Json(json!({
                        "five_hour": { "utilization": 77.0, "resets_at": "2026-12-25T12:00:00Z" },
                        "seven_day": { "utilization": 40.0, "resets_at": "2026-12-30T00:00:00Z" }
                    })),
                )
                    .into_response()
            } else {
                (StatusCode::OK, Json(json!({}))).into_response()
            }
        }
    })
    .await;

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let s1 = serve(|port, data| {
        let mut cfg = base_config(port);
        let store = TokenStore::new(&data, "claude").with_folder_access(Arc::new(NoopFolderAccess));
        save_login_sync(store.clone(), Some(initial_snapshot(now_secs - 1_000, 12.0)));
        cfg.subscriptions
            .insert("claude".to_string(), sub_cfg(SubscriptionKind::Anthropic));
        let mut subs = SubscriptionRegistry::new();
        subs.insert("claude", Arc::new(local_anthropic(store, &mock_base)));
        (cfg, subs)
    })
    .await;

    let before = s1.get_health().await;
    let before_ts = before["subscriptions"][0]["quota"]["captured_at"]
        .as_str()
        .unwrap()
        .to_string();

    let resp = reqwest::Client::new()
        .post(format!("{}/dashboard/api/usage/refresh", s1.base))
        .bearer_auth(s1.token())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["subscriptions"][0]["result"], "updated", "{body}");

    let after = s1.get_health().await;
    let after_ts = after["subscriptions"][0]["quota"]["captured_at"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(after_ts > before_ts, "{after_ts} <= {before_ts}");
    assert_eq!(
        after["subscriptions"][0]["quota"]["windows"][0]["used_percent"],
        77.0
    );
    assert_eq!(
        after["subscriptions"][0]["quota"]["windows"][1]["used_percent"],
        40.0
    );

    // Empty reply on a fresh server preserves earlier saved figures and reports failed.
    mode.store(1, Ordering::SeqCst);
    let s2 = serve(|port, data| {
        let mut cfg = base_config(port);
        let store = TokenStore::new(&data, "claude").with_folder_access(Arc::new(NoopFolderAccess));
        save_login_sync(store.clone(), Some(initial_snapshot(1_797_999_500, 21.0)));
        cfg.subscriptions
            .insert("claude".to_string(), sub_cfg(SubscriptionKind::Anthropic));
        let mut subs = SubscriptionRegistry::new();
        subs.insert("claude", Arc::new(local_anthropic(store, &mock_base)));
        (cfg, subs)
    })
    .await;

    let resp2 = reqwest::Client::new()
        .post(format!("{}/dashboard/api/usage/refresh", s2.base))
        .bearer_auth(s2.token())
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 200);
    let body2: Value = resp2.json().await.unwrap();
    assert_eq!(body2["subscriptions"][0]["result"], "failed");
    assert_eq!(body2["subscriptions"][0]["note"], "no quota figures returned");
    let health2 = s2.get_health().await;
    assert_eq!(
        health2["subscriptions"][0]["quota"]["windows"][0]["used_percent"],
        21.0
    );
}

#[tokio::test]
async fn client_disconnect_mid_run_still_saves_figures() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_c = Arc::clone(&entered);
    let release_c = Arc::clone(&release);
    let (mock_base, _stop) = spawn_mock_usage(move || {
        let entered_c = Arc::clone(&entered_c);
        let release_c = Arc::clone(&release_c);
        async move {
            entered_c.notify_one();
            release_c.notified().await;
            (
                StatusCode::OK,
                Json(json!({ "five_hour": { "utilization": 63.0 } })),
            )
                .into_response()
        }
    })
    .await;

    let s = serve(|port, data| {
        let mut cfg = base_config(port);
        let store = TokenStore::new(&data, "claude").with_folder_access(Arc::new(NoopFolderAccess));
        save_login_sync(store.clone(), Some(initial_snapshot(1_000, 11.0)));
        cfg.subscriptions
            .insert("claude".to_string(), sub_cfg(SubscriptionKind::Anthropic));
        let mut subs = SubscriptionRegistry::new();
        subs.insert("claude", Arc::new(local_anthropic(store, &mock_base)));
        (cfg, subs)
    })
    .await;

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", s.port))
        .await
        .unwrap();
    let req = format!(
        "POST /dashboard/api/usage/refresh HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        s.port,
        s.token()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("slow mock entered");
    drop(stream);

    tokio::time::sleep(Duration::from_millis(50)).await;
    release.notify_waiters();

    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let health = s.get_health().await;
        if health["subscriptions"][0]["quota"]["windows"][0]["used_percent"] == 63.0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "detached refresh never saved figures: {health}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn no_token_appears_in_any_reply_including_provider_echo() {
    const ROTATED_ACCESS_TOKEN: &str = "rotated-access-canary-opaque-5555-zzzz";
    const ROTATED_REFRESH_TOKEN: &str = "rotated-refresh-canary-opaque-6666-yyyy";

    let leak_holder = Arc::new(std::sync::Mutex::new(String::new()));
    let leak_c = Arc::clone(&leak_holder);

    let s = serve(|port, data| {
        let mut cfg = base_config(port);
        let store = TokenStore::new(&data, "leaky").with_folder_access(Arc::new(NoopFolderAccess));
        save_login_sync(store.clone(), None);
        cfg.subscriptions
            .insert("leaky".to_string(), sub_cfg(SubscriptionKind::Anthropic));
        let mut subs = SubscriptionRegistry::new();
        subs.insert(
            "leaky",
            Arc::new(EchoLeakProvider {
                name: "leaky".to_string(),
                store,
                leak_text: leak_c,
            }),
        );
        (cfg, subs)
    })
    .await;

    let dash_tok = s.token();
    *leak_holder.lock().unwrap() = format!(
        "{ACCESS_TOKEN} {REFRESH_TOKEN} {ROTATED_ACCESS_TOKEN} {ROTATED_REFRESH_TOKEN} {dash_tok} {PROFILE_TOKEN}"
    );

    let resp = reqwest::Client::new()
        .post(format!("{}/dashboard/api/usage/refresh", s.base))
        .bearer_auth(&dash_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();
    for secret in [
        ACCESS_TOKEN,
        REFRESH_TOKEN,
        ROTATED_ACCESS_TOKEN,
        ROTATED_REFRESH_TOKEN,
        dash_tok.as_str(),
        PROFILE_TOKEN,
    ] {
        assert!(!text.contains(secret), "secret leaked in refresh reply: {text}");
    }
    assert!(text.contains("[redacted]"), "expected redaction marker: {text}");
}
