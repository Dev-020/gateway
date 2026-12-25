//! Step 3 (#031 P2) tests: Antigravity level ids follow the app's `reasoning_effort`,
//! obeying both the provider catalog and the profile's allowlist (direct and chain).

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use gateway::config::{
    ChainConfig, Config, ProfileConfig, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode,
};
use gateway::secret::Secret;
use gateway::subscriptions::antigravity::{AntigravityEndpoints, AntigravitySubscription};
use gateway::subscriptions::oauth::{OAuthTokenState, TokenStore};
use gateway::subscriptions::{SubscriptionProvider, SubscriptionRegistry};
use gateway::traffic::http::UpstreamCapture;
use gateway::traffic::{AttemptRecord, TrafficLog};
use serde_json::{Value, json};
use tokio::sync::mpsc;

const ACCESS: &str = "ya29.AG-EFFORT-TEST-ACCESS-111";
const REFRESH: &str = "1//AG-EFFORT-TEST-REFRESH-222";
const PROJECT: &str = "proj-effort-test";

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
    fn last_stream_model(&self) -> Option<String> {
        self.recs
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|r| r.path == "/v1internal:streamGenerateContent")
            .and_then(|r| serde_json::from_slice::<Value>(&r.body).ok())
            .and_then(|v| v.get("model").and_then(Value::as_str).map(str::to_string))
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

fn sse_ok() -> Response {
    let chunk = json!({
        "response": {
            "candidates": [{
                "content": { "parts": [{ "text": "ok" }], "role": "model" },
                "finishReason": "STOP"
            }],
            "usageMetadata": { "promptTokenCount": 3, "candidatesTokenCount": 1, "totalTokenCount": 4 }
        }
    });
    let body = format!("data: {}\n\n", serde_json::to_string(&chunk).unwrap());
    let mut r = Response::new(Body::from(body));
    *r.status_mut() = StatusCode::OK;
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("text/event-stream"));
    r
}

fn json_resp(status: StatusCode, body: Value) -> Response {
    let bytes = serde_json::to_vec(&body).unwrap();
    let mut r = Response::new(Body::from(bytes));
    *r.status_mut() = status;
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    r
}

fn catalog_payload(ids: &[&str]) -> Value {
    let mut models = serde_json::Map::new();
    for id in ids {
        models.insert(
            (*id).to_string(),
            json!({
                "displayName": id,
                "supportsThinking": true,
                "maxTokens": 100000,
                "maxOutputTokens": 8192
            }),
        );
    }
    json!({ "models": models })
}

async fn make_ag(tmp: &tempfile::TempDir, base: &str) -> AntigravitySubscription {
    let store = TokenStore::new(tmp.path(), "antigravity");
    store
        .save_login(OAuthTokenState {
            access: Secret::new(ACCESS.to_string()),
            refresh: Secret::new(REFRESH.to_string()),
            expires_at_unix: store.now_unix() + 3600,
            account_label: None,
            project_id: Some(PROJECT.to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .unwrap();
    let endpoints = AntigravityEndpoints {
        base_urls: vec![base.to_string()],
        token_url: format!("{base}/token"),
        authorize_url: format!("{base}/auth"),
        ..AntigravityEndpoints::default()
    };
    AntigravitySubscription::with_store_and_endpoints(store, endpoints)
}

async fn post_chat(app: Router, body: Value) -> (StatusCode, Value, Option<String>) {
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer tok")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    let status = resp.status();
    let upstream = resp
        .headers()
        .get("x-gateway-upstream")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val, upstream)
}

fn capture() -> (UpstreamCapture, mpsc::Receiver<AttemptRecord>) {
    let (tx, rx) = mpsc::channel(16);
    let log = TrafficLog::with_attempt_sender(tx);
    (
        UpstreamCapture::new(log, gateway::secret::SecretVault::new(), None, None),
        rx,
    )
}

#[tokio::test]
async fn antigravity_switches_sibling_both_directions_none_and_respects_allowlist() {
    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1internal:fetchAvailableModels" {
            json_resp(
                StatusCode::OK,
                catalog_payload(&[
                    "gemini-4-neon-low",
                    "gemini-4-neon-medium",
                    "gemini-4-neon-high",
                    "gemini-2.5-pro",
                    "gemini-up-medium",
                    "gemini-up-high",
                ]),
            )
        } else {
            sse_ok()
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let ag = make_ag(&tmp, &mock.base).await;

    let mut cfg = Config::default();
    cfg.subscriptions.insert(
        "antigravity".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    let profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        subscriptions: vec!["antigravity/*".to_string()],
        ..ProfileConfig::default()
    };
    cfg.profiles.insert("cli".to_string(), profile.clone());

    let mut subs = SubscriptionRegistry::new();
    subs.insert("antigravity", Arc::new(ag.clone()));
    let app = gateway::api::router_with_subscriptions(cfg, tmp.path().to_path_buf(), Arc::new(subs));

    // 1. Switch low -> high.
    let (status, _, upstream) = post_chat(
        app.clone(),
        json!({
            "model": "antigravity/gemini-4-neon-low",
            "reasoning_effort": "high",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-high"));
    assert_eq!(mock.last_stream_model().as_deref(), Some("gemini-4-neon-high"));

    // 2. Step down: max -> high.
    let (status, _, upstream) = post_chat(
        app.clone(),
        json!({
            "model": "antigravity/gemini-4-neon-low",
            "reasoning_effort": "max",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-high"));

    // 3. Step up: low when only medium/high exist -> medium.
    let (status, _, upstream) = post_chat(
        app.clone(),
        json!({
            "model": "antigravity/gemini-up-high",
            "reasoning_effort": "low",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-up-medium"));

    // 4. none -> low.
    let (status, _, upstream) = post_chat(
        app.clone(),
        json!({
            "model": "antigravity/gemini-4-neon-high",
            "reasoning_effort": "none",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-low"));

    // 5. Id without a level ignores reasoning_effort with no validation.
    let (status, _, upstream) = post_chat(
        app.clone(),
        json!({
            "model": "antigravity/gemini-2.5-pro",
            "reasoning_effort": "bogus-ignored",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-2.5-pro"));

    // 6. Disallowed sibling: profile allows ONLY low -> must NEVER reach high!
    let mut restricted_cfg = Config::default();
    restricted_cfg.subscriptions.insert(
        "antigravity".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    let restricted_profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        subscriptions: vec!["antigravity/gemini-4-neon-low".to_string()],
        ..ProfileConfig::default()
    };
    restricted_cfg
        .profiles
        .insert("cli".to_string(), restricted_profile.clone());
    let mut restricted_subs = SubscriptionRegistry::new();
    restricted_subs.insert("antigravity", Arc::new(ag.clone()));
    let restricted_app = gateway::api::router_with_subscriptions(
        restricted_cfg,
        tmp.path().to_path_buf(),
        Arc::new(restricted_subs),
    );

    let (status, _, upstream) = post_chat(
        restricted_app,
        json!({
            "model": "antigravity/gemini-4-neon-low",
            "reasoning_effort": "high",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-low"));

    // 7. Traffic record: no reasoning_effort on a level id records effort + effort_from "model id".
    let (cap, mut rx) = capture();
    let body = serde_json::to_vec(&json!({
        "model": "gemini-4-neon-high",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let _ = ag
        .attempt_with_capture(
            "gemini-4-neon-high",
            gateway::subscriptions::SubscriptionRequest {
                profile_name: "cli",
                raw_body: &body,
                deadline: Duration::from_secs(5),
            },
            cap,
        )
        .await;
    let rec = rx.try_recv().unwrap();
    assert_eq!(rec.target.model.as_deref(), Some("gemini-4-neon-high"));
    assert_eq!(rec.effort.as_deref(), Some("high"));
    assert_eq!(rec.effort_from.as_deref(), Some("model id"));
    assert_eq!(rec.effort_asked, None);
    assert_eq!(rec.effort_in_id, None);
}

#[tokio::test]
async fn antigravity_chain_obeys_profile_allowlist_and_unavailable_catalog_keeps_named_id() {
    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1internal:fetchAvailableModels" {
            json_resp(
                StatusCode::OK,
                catalog_payload(&["gemini-4-neon-low", "gemini-4-neon-high"]),
            )
        } else {
            sse_ok()
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let ag = make_ag(&tmp, &mock.base).await;

    let mut cfg = Config::default();
    cfg.subscriptions.insert(
        "antigravity".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    cfg.chains.insert(
        "neon-chain".to_string(),
        ChainConfig {
            models: vec!["antigravity/gemini-4-neon-low".to_string()],
            cooldown_seconds: 60,
        },
    );
    let profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        models: vec!["neon-chain".to_string()],
        subscriptions: vec!["antigravity/gemini-4-neon-low".to_string()],
        ..ProfileConfig::default()
    };
    cfg.profiles.insert("cli".to_string(), profile);

    let mut subs = SubscriptionRegistry::new();
    subs.insert("antigravity", Arc::new(ag));
    let app = gateway::api::router_with_subscriptions(cfg, tmp.path().to_path_buf(), Arc::new(subs));

    // Chain must NOT escalate to gemini-4-neon-high because profile only allows -low!
    let (status, _, upstream) = post_chat(
        app,
        json!({
            "model": "neon-chain",
            "reasoning_effort": "high",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-low"));

    // Unavailable catalog keeps the named id.
    let down_mock = spawn_mock(|rec| async move {
        if rec.path == "/v1internal:fetchAvailableModels" {
            json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "down"}))
        } else {
            sse_ok()
        }
    })
    .await;
    let tmp2 = tempfile::tempdir().unwrap();
    let ag2 = make_ag(&tmp2, &down_mock.base).await;
    let mut cfg2 = Config::default();
    cfg2.subscriptions.insert(
        "antigravity".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    cfg2.profiles.insert(
        "cli".to_string(),
        ProfileConfig {
            token: Secret::new("tok".to_string()),
            subscriptions: vec!["antigravity/*".to_string()],
            ..ProfileConfig::default()
        },
    );
    let mut subs2 = SubscriptionRegistry::new();
    subs2.insert("antigravity", Arc::new(ag2));
    let app2 = gateway::api::router_with_subscriptions(cfg2, tmp2.path().to_path_buf(), Arc::new(subs2));

    let (status, _, upstream) = post_chat(
        app2,
        json!({
            "model": "antigravity/gemini-4-neon-low",
            "reasoning_effort": "high",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.as_deref(), Some("antigravity/gemini-4-neon-low"));
}

#[tokio::test]
async fn antigravity_cannot_switch_omits_effort_in_id_when_sent_matches_id() {
    let mock = spawn_mock(|rec| async move {
        if rec.path == "/v1internal:fetchAvailableModels" {
            json_resp(
                StatusCode::OK,
                catalog_payload(&["gemini-4-neon-low", "gemini-4-neon-high"]),
            )
        } else {
            sse_ok()
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let ag = make_ag(&tmp, &mock.base).await;
    let profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        subscriptions: vec!["antigravity/gemini-4-neon-low".to_string()],
        ..ProfileConfig::default()
    };
    let (cap, mut rx) = capture();
    let body = serde_json::to_vec(&json!({
        "model": "antigravity/gemini-4-neon-low",
        "reasoning_effort": "high",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let attempt = ag
        .attempt_with_profile(
            "gemini-4-neon-low",
            gateway::subscriptions::SubscriptionRequest {
                profile_name: "cli",
                raw_body: &body,
                deadline: Duration::from_secs(5),
            },
            &profile,
            cap,
        )
        .await;
    assert_eq!(attempt.status(), 200);
    let rec = rx.try_recv().unwrap();
    assert_eq!(rec.target.model.as_deref(), Some("gemini-4-neon-low"));
    assert_eq!(rec.effort.as_deref(), Some("low"));
    assert_eq!(rec.effort_from.as_deref(), Some("app"));
    assert_eq!(rec.effort_asked.as_deref(), Some("high"));
    assert_eq!(
        rec.effort_in_id, None,
        "effort_in_id must be omitted when sent level equals the id level"
    );
}

#[tokio::test]
async fn antigravity_failover_preserves_effort_fields() {
    let bad_mock = spawn_mock(|rec| async move {
        if rec.path == "/v1internal:fetchAvailableModels" {
            json_resp(
                StatusCode::OK,
                catalog_payload(&["gemini-4-neon-low", "gemini-4-neon-high"]),
            )
        } else {
            json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "boom"}))
        }
    })
    .await;
    let good_mock = spawn_mock(|_rec| async move { sse_ok() }).await;

    let tmp = tempfile::tempdir().unwrap();
    let store = TokenStore::new(tmp.path(), "antigravity");
    store
        .save_login(OAuthTokenState {
            access: Secret::new(ACCESS.to_string()),
            refresh: Secret::new(REFRESH.to_string()),
            expires_at_unix: store.now_unix() + 3600,
            account_label: None,
            project_id: Some(PROJECT.to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .unwrap();
    let endpoints = AntigravityEndpoints {
        base_urls: vec![bad_mock.base.clone(), good_mock.base.clone()],
        token_url: format!("{}/token", good_mock.base),
        authorize_url: format!("{}/auth", good_mock.base),
        ..AntigravityEndpoints::default()
    };
    let ag = AntigravitySubscription::with_store_and_endpoints(store, endpoints);
    let profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        subscriptions: vec!["antigravity/*".to_string()],
        ..ProfileConfig::default()
    };

    let (cap, mut rx) = capture();
    let body = serde_json::to_vec(&json!({
        "model": "antigravity/gemini-4-neon-low",
        "reasoning_effort": "high",
        "messages": [{"role": "user", "content": "hi"}]
    }))
    .unwrap();
    let attempt = ag
        .attempt_with_profile(
            "gemini-4-neon-low",
            gateway::subscriptions::SubscriptionRequest {
                profile_name: "cli",
                raw_body: &body,
                deadline: Duration::from_secs(5),
            },
            &profile,
            cap,
        )
        .await;
    assert_eq!(attempt.status(), 200);

    let mut recs = Vec::new();
    while let Ok(r) = rx.try_recv() {
        recs.push(r);
    }
    assert_eq!(recs.len(), 2);
    let ok_rec = recs.iter().find(|r| r.status == "ok").expect("ok attempt");
    assert_eq!(ok_rec.effort.as_deref(), Some("high"));
    assert_eq!(ok_rec.effort_from.as_deref(), Some("app"));
    assert_eq!(ok_rec.effort_in_id.as_deref(), Some("low"));
}
