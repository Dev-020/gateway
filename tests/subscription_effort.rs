//! Step 2 (#031 P1) tests: reasoning effort on Claude subscription models,
//! level ids, step-down, model list unavailable, `/v1/models` listing order,
//! allow check, and traffic log record fields.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use gateway::config::{Config, ProfileConfig, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode};
use gateway::secret::Secret;
use gateway::subscriptions::anthropic::translate::{
    ModelInfo, translate_request, translate_request_with_effort,
};
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::effort::EffortLevel;
use gateway::subscriptions::oauth::{OAuthTokenState, TokenStore};
use gateway::subscriptions::{SubscriptionProvider, SubscriptionRegistry, SubscriptionRequest};
use gateway::traffic::http::UpstreamCapture;
use gateway::traffic::{AttemptRecord, TrafficLog};
use serde_json::{Value, json};
use tokio::sync::mpsc;

const ACCESS: &str = "sk-ant-oat01-EFFORT-TEST-ACCESS-111";
const REFRESH: &str = "sk-ant-ort01-EFFORT-TEST-REFRESH-222";

#[derive(Clone, Debug)]
struct Rec {
    method: String,
    path: String,
}

struct MockServer {
    base: String,
    task: tokio::task::JoinHandle<()>,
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
    let f = Arc::new(f);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let f = f.clone();
        async move {
            let (parts, _body) = req.into_parts();
            let rec = Rec {
                method: parts.method.to_string(),
                path: parts.uri.path().to_string(),
            };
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
        task,
    }
}

fn json_resp(status: StatusCode, body: Value) -> Response {
    let bytes = serde_json::to_vec(&body).unwrap();
    let mut r = Response::new(Body::from(bytes));
    *r.status_mut() = status;
    r.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    r
}

fn models_payload() -> Value {
    json!({
        "data": [
            {
                "id": "claude-opus-5-5",
                "max_tokens": 16384,
                "capabilities": {
                    "thinking": { "types": { "adaptive": { "supported": true } } },
                    "effort": {
                        "low": { "supported": true },
                        "medium": { "supported": true },
                        "high": { "supported": true },
                        "xhigh": { "supported": true },
                        "max": { "supported": true }
                    }
                }
            },
            {
                "id": "claude-opus-4-6",
                "max_tokens": 16384,
                "capabilities": {
                    "effort": {
                        "low": { "supported": true },
                        "medium": { "supported": true },
                        "high": { "supported": true },
                        "xhigh": { "supported": false },
                        "max": { "supported": true }
                    }
                }
            },
            {
                "id": "claude-opus-4-5",
                "max_tokens": 8192,
                "capabilities": {
                    "effort": {
                        "low": { "supported": true },
                        "medium": { "supported": true },
                        "high": { "supported": true },
                        "xhigh": { "supported": false },
                        "max": { "supported": false }
                    }
                }
            },
            {
                "id": "claude-haiku-4-5",
                "max_tokens": 8192,
                "capabilities": {
                    "effort": {}
                }
            },
            {
                "id": "claude-special-low",
                "max_tokens": 8192,
                "capabilities": {
                    "effort": {
                        "low": { "supported": true },
                        "high": { "supported": true }
                    }
                }
            },
            {
                "id": "claude-special-max",
                "max_tokens": 8192,
                "capabilities": {
                    "effort": {
                        "low": { "supported": true },
                        "max": { "supported": true }
                    }
                }
            }
        ]
    })
}

fn messages_reply() -> Value {
    json!({
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-opus-5-5",
        "content": [{ "type": "text", "text": "ok" }],
        "stop_reason": "end_turn",
        "usage": { "input_tokens": 5, "output_tokens": 2 }
    })
}

async fn make_sub(
    tmp: &tempfile::TempDir,
    base: &str,
    models_filter: Option<Vec<String>>,
) -> AnthropicSubscription {
    let store = TokenStore::new(tmp.path(), "anthropic");
    store
        .save_login(OAuthTokenState {
            access: Secret::new(ACCESS.to_string()),
            refresh: Secret::new(REFRESH.to_string()),
            expires_at_unix: store.now_unix() + 3600,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .unwrap();
    let endpoints = AnthropicEndpoints {
        messages_url: format!("{base}/v1/messages"),
        models_url: format!("{base}/v1/models"),
        token_url: format!("{base}/v1/oauth/token"),
        usage_url: format!("{base}/api/oauth/usage"),
        ..AnthropicEndpoints::default()
    };
    AnthropicSubscription::with_store_and_endpoints(store, endpoints).with_configured_models(models_filter)
}

fn capture_attempts() -> (UpstreamCapture, mpsc::Receiver<AttemptRecord>) {
    let (tx, rx) = mpsc::channel(16);
    let log = TrafficLog::with_attempt_sender(tx);
    let cap = UpstreamCapture::new(log, gateway::secret::SecretVault::new(), None, None);
    (cap, rx)
}

async fn call_sub(
    sub: &AnthropicSubscription,
    model: &str,
    body: Value,
) -> (u16, bool, Value, Option<Value>, Option<AttemptRecord>) {
    let raw = serde_json::to_vec(&body).unwrap();
    let (cap, mut rx) = capture_attempts();
    let attempt = sub
        .attempt_with_capture(
            model,
            SubscriptionRequest {
                profile_name: "cli",
                raw_body: &raw,
                deadline: Duration::from_secs(5),
            },
            cap,
        )
        .await;
    let status = attempt.status();
    let falls_back = attempt.falls_back();
    let resp = attempt.into_response();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let resp_json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let rec = rx.try_recv().ok();
    let sent_body = rec
        .as_ref()
        .and_then(|r| r.sent.as_ref())
        .and_then(|s| s.get("body"))
        .cloned();
    (status, falls_back, resp_json, sent_body, rec)
}

#[test]
fn translate_without_effort_is_byte_for_byte_identical() {
    let req = json!({
        "model": "claude-opus-5-5",
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let info = ModelInfo {
        id: "claude-opus-5-5".to_string(),
        max_tokens: Some(16384),
        adaptive: true,
        between_tools: false,
        effort_levels: vec![EffortLevel::Low, EffortLevel::Medium, EffortLevel::High],
    };
    let a = translate_request(&req, &info, ThinkingOutputMode::Expose).unwrap();
    let b = translate_request_with_effort(&req, &info, ThinkingOutputMode::Expose, None).unwrap();
    assert_eq!(
        serde_json::to_vec(&a.body).unwrap(),
        serde_json::to_vec(&b.body).unwrap()
    );
    assert!(a.body.get("output_config").is_none());
}

#[tokio::test]
async fn anthropic_effort_from_app_and_invalid_values() {
    let server = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            json_resp(StatusCode::OK, models_payload())
        } else {
            json_resp(StatusCode::OK, messages_reply())
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &server.base, None).await;

    // Absent / null / "" -> no output_config, no effort record fields.
    for extra in [
        json!({}),
        json!({"reasoning_effort": null}),
        json!({"reasoning_effort": ""}),
    ] {
        let mut req = json!({"model": "claude-opus-5-5", "messages": [{"role": "user", "content": "hi"}]});
        for (k, v) in extra.as_object().unwrap() {
            req.as_object_mut().unwrap().insert(k.clone(), v.clone());
        }
        let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-5-5", req).await;
        assert_eq!(status, 200);
        assert!(sent.unwrap().get("output_config").is_none());
        let att = rec.unwrap();
        assert_eq!(att.effort, None);
        assert_eq!(att.effort_from, None);
        assert_eq!(att.effort_asked, None);
        assert_eq!(att.effort_in_id, None);
    }

    // Accepted words including none/minimal/off -> low.
    for (word, expected_sent, expected_asked) in [
        ("low", "low", None),
        ("medium", "medium", None),
        ("high", "high", None),
        ("xhigh", "xhigh", None),
        ("max", "max", None),
        ("none", "low", Some("none")),
        ("minimal", "low", Some("minimal")),
        ("off", "low", Some("off")),
    ] {
        let req = json!({
            "model": "claude-opus-5-5",
            "reasoning_effort": word,
            "messages": [{"role": "user", "content": "hi"}]
        });
        let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-5-5", req).await;
        assert_eq!(status, 200, "word {word}");
        assert_eq!(
            sent.unwrap()
                .pointer("/output_config/effort")
                .and_then(Value::as_str),
            Some(expected_sent),
            "word {word}"
        );
        let att = rec.unwrap();
        assert_eq!(att.effort.as_deref(), Some(expected_sent));
        assert_eq!(att.effort_from.as_deref(), Some("app"));
        assert_eq!(att.effort_asked.as_deref(), expected_asked);
        assert_eq!(att.effort_in_id, None);
    }

    // Invalid values return 400 naming all accepted words, whatever the model (even haiku with no effort).
    for bad in [json!("HIGH"), json!("ultra"), json!(42), json!(true)] {
        let req = json!({
            "model": "claude-haiku-4-5",
            "reasoning_effort": bad,
            "messages": [{"role": "user", "content": "hi"}]
        });
        let (status, falls_back, body, _, _) = call_sub(&sub, "claude-haiku-4-5", req).await;
        assert_eq!(status, 400);
        assert!(!falls_back);
        let err = &body["error"];
        assert_eq!(err["type"], "invalid_request_error");
        let msg = err["message"].as_str().unwrap();
        for word in ["low", "medium", "high", "xhigh", "max", "none", "minimal", "off"] {
            assert!(msg.contains(word), "missing {word} in {msg}");
        }
    }
}

#[tokio::test]
async fn anthropic_level_ids_precedence_step_down_and_real_names_win() {
    let server = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            json_resp(StatusCode::OK, models_payload())
        } else {
            json_resp(StatusCode::OK, messages_reply())
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &server.base, None).await;

    // 1. Level id alone: claude-opus-5-5-high -> sends model claude-opus-5-5, effort high, from "model id".
    let req = json!({"model": "claude-opus-5-5-high", "messages": [{"role": "user", "content": "hi"}]});
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-5-5-high", req).await;
    assert_eq!(status, 200);
    let sent = sent.unwrap();
    assert_eq!(sent["model"], "claude-opus-5-5");
    assert_eq!(sent["output_config"]["effort"], "high");
    let att = rec.unwrap();
    assert_eq!(att.target.model.as_deref(), Some("claude-opus-5-5-high"));
    assert_eq!(att.effort.as_deref(), Some("high"));
    assert_eq!(att.effort_from.as_deref(), Some("model id"));
    assert_eq!(att.effort_asked, None);
    assert_eq!(att.effort_in_id, None);

    // 2. App overrides level id: claude-opus-5-5-high + medium -> sends medium, effort_in_id "high".
    let req = json!({
        "model": "claude-opus-5-5-high",
        "reasoning_effort": "medium",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-5-5-high", req).await;
    assert_eq!(status, 200);
    assert_eq!(sent.unwrap()["output_config"]["effort"], "medium");
    let att = rec.unwrap();
    assert_eq!(att.effort.as_deref(), Some("medium"));
    assert_eq!(att.effort_from.as_deref(), Some("app"));
    assert_eq!(att.effort_asked, None);
    assert_eq!(att.effort_in_id.as_deref(), Some("high"));

    // 3. Step down on level id: claude-opus-4-6-xhigh -> sends high, effort_asked "xhigh".
    let req = json!({"model": "claude-opus-4-6-xhigh", "messages": [{"role": "user", "content": "hi"}]});
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-4-6-xhigh", req).await;
    assert_eq!(status, 200);
    let sent = sent.unwrap();
    assert_eq!(sent["model"], "claude-opus-4-6");
    assert_eq!(sent["output_config"]["effort"], "high");
    let att = rec.unwrap();
    assert_eq!(att.effort.as_deref(), Some("high"));
    assert_eq!(att.effort_from.as_deref(), Some("model id"));
    assert_eq!(att.effort_asked.as_deref(), Some("xhigh"));

    // 4. Step down on app effort: opus 4.5 + max -> sends high, effort_asked "max".
    let req = json!({
        "model": "claude-opus-4-5",
        "reasoning_effort": "max",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-4-5", req).await;
    assert_eq!(status, 200);
    assert_eq!(sent.unwrap()["output_config"]["effort"], "high");
    let att = rec.unwrap();
    assert_eq!(att.effort.as_deref(), Some("high"));
    assert_eq!(att.effort_from.as_deref(), Some("app"));
    assert_eq!(att.effort_asked.as_deref(), Some("max"));

    // 5. Model with no effort ignores reasoning_effort.
    let req = json!({
        "model": "claude-haiku-4-5",
        "reasoning_effort": "high",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-haiku-4-5", req).await;
    assert_eq!(status, 200);
    assert!(sent.unwrap().get("output_config").is_none());
    let att = rec.unwrap();
    assert_eq!(att.effort, None);
    assert_eq!(att.effort_from.as_deref(), Some("app"));
    assert_eq!(att.effort_asked.as_deref(), Some("high"));

    // 6. Level id on model with no effort -> 404 model_not_found.
    let req = json!({"model": "claude-haiku-4-5-low", "messages": [{"role": "user", "content": "hi"}]});
    let (status, falls_back, body, _, _) = call_sub(&sub, "claude-haiku-4-5-low", req).await;
    assert_eq!(status, 404);
    assert!(falls_back);
    assert_eq!(body["error"]["code"], "model_not_found");

    // 7. Real model ids ending in -low and -max ALWAYS win (no split, no output_config).
    for real_id in ["claude-special-low", "claude-special-max"] {
        let req = json!({"model": real_id, "messages": [{"role": "user", "content": "hi"}]});
        let (status, _, _, sent, rec) = call_sub(&sub, real_id, req).await;
        assert_eq!(status, 200);
        let sent = sent.unwrap();
        assert_eq!(sent["model"], real_id);
        assert!(sent.get("output_config").is_none());
        let att = rec.unwrap();
        assert_eq!(att.effort, None);
        assert_eq!(att.effort_from, None);
    }
}

#[tokio::test]
async fn anthropic_model_list_unavailable_behaviour() {
    let server = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "down"}))
        } else {
            json_resp(StatusCode::OK, messages_reply())
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &server.base, None).await;

    // Level id gets unavailable (502, falls_back: true).
    let req = json!({"model": "claude-opus-5-5-high", "messages": [{"role": "user", "content": "hi"}]});
    let (status, falls_back, body, _, _) = call_sub(&sub, "claude-opus-5-5-high", req).await;
    assert_eq!(status, 502);
    assert!(falls_back);
    assert_eq!(body["error"]["code"], "upstream_unavailable");

    // Plain id with reasoning_effort is sent without output_config and records not sent.
    let req = json!({
        "model": "claude-opus-5-5",
        "reasoning_effort": "high",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-5-5", req).await;
    assert_eq!(status, 200);
    assert!(sent.unwrap().get("output_config").is_none());
    let att = rec.unwrap();
    assert_eq!(att.effort, None);
    assert_eq!(att.effort_from.as_deref(), Some("app"));
    assert_eq!(att.effort_asked.as_deref(), Some("high"));
}

#[tokio::test]
async fn models_endpoint_lists_exact_level_ids_after_plain_ids_and_respects_filters() {
    let server = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            json_resp(StatusCode::OK, models_payload())
        } else {
            json_resp(StatusCode::OK, messages_reply())
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(
        &tmp,
        &server.base,
        Some(vec![
            "claude-opus-5-5".to_string(),
            "claude-opus-4-6".to_string(),
            "claude-haiku-4-5".to_string(),
        ]),
    )
    .await;

    let mut cfg = Config::default();
    cfg.subscriptions.insert(
        "anthropic".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: Some(vec![
                "claude-opus-5-5".to_string(),
                "claude-opus-4-6".to_string(),
                "claude-haiku-4-5".to_string(),
            ]),
            thinking: ThinkingOutputMode::Expose,
        },
    );
    let mut profile = ProfileConfig {
        token: Secret::new("tok".to_string()),
        subscriptions: vec![
            "anthropic/*".to_string(),
            "anthropic/claude-opus-5-5-max".to_string(),
            "anthropic/claude-opus-5-5-low".to_string(),
            "anthropic/claude-haiku-4-5-low".to_string(), // no effort -> not listed
            "anthropic/claude-opus-4-5-high".to_string(), // filtered out by subscription models -> not listed
        ],
        ..ProfileConfig::default()
    };
    profile.aliases.insert(
        "opus-hi".to_string(),
        "anthropic/claude-opus-5-5-high".to_string(),
    );
    // Wait: alias to a level id must also be allowed by the profile to be listed.
    profile
        .subscriptions
        .push("anthropic/claude-opus-5-5-high".to_string());
    cfg.profiles.insert("cli".to_string(), profile.clone());

    let mut subs = SubscriptionRegistry::new();
    subs.insert("anthropic", Arc::new(sub));
    let app = gateway::api::router_with_subscriptions(cfg, tmp.path().to_path_buf(), Arc::new(subs));
    let req = axum::http::Request::builder()
        .uri("/v1/models")
        .header("authorization", "Bearer tok")
        .body(Body::empty())
        .unwrap();
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let val: Value = serde_json::from_slice(&bytes).unwrap();
    let data = val["data"].as_array().unwrap();
    let ids: Vec<&str> = data.iter().map(|c| c["id"].as_str().unwrap()).collect();

    // Alias is present.
    assert!(ids.contains(&"opus-hi"), "alias missing: {ids:?}");
    // Plain subscription ids come first, then exact level ids in profile order.
    let sub_ids: Vec<&str> = ids
        .iter()
        .copied()
        .filter(|id| id.starts_with("anthropic/"))
        .collect();
    assert_eq!(
        sub_ids,
        vec![
            "anthropic/claude-opus-5-5",
            "anthropic/claude-opus-4-6",
            "anthropic/claude-haiku-4-5",
            "anthropic/claude-opus-5-5-max",
            "anthropic/claude-opus-5-5-low",
            "anthropic/claude-opus-5-5-high",
        ]
    );
    // No extra fields on ModelCard.
    for card in data {
        let obj = card.as_object().unwrap();
        assert_eq!(obj.len(), 4, "unexpected fields on model card: {obj:?}");
    }
}

#[test]
fn old_attempt_record_without_effort_parses_and_omits_empty_fields() {
    let old = json!({
        "kind": "attempt",
        "id": "at_1",
        "parent": "tr_1",
        "ts": "2026-12-18T00:00:00.000Z",
        "n": 1,
        "target": { "tier": "subscription", "name": "anthropic", "model": "claude-opus-5-5" },
        "status": "ok",
        "failure": null,
        "message": null,
        "took_over_by": null,
        "first_byte_ms": 10,
        "duration_ms": 50,
        "sent": null,
        "received": null,
        "usage": null,
        "finish_reason": "stop",
        "truncated": false
    });
    let parsed: AttemptRecord = serde_json::from_value(old).unwrap();
    assert_eq!(parsed.effort, None);
    let reencoded = serde_json::to_value(&parsed).unwrap();
    assert!(reencoded.get("effort").is_none());
    assert!(reencoded.get("effort_from").is_none());
    assert!(reencoded.get("effort_asked").is_none());
    assert!(reencoded.get("effort_in_id").is_none());
}

#[tokio::test]
async fn claude_step_down_to_id_level_omits_effort_in_id() {
    let server = spawn_mock(|rec| async move {
        if rec.method == "GET" && rec.path == "/v1/models" {
            json_resp(StatusCode::OK, models_payload())
        } else {
            json_resp(StatusCode::OK, messages_reply())
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &server.base, None).await;

    // claude-opus-4-5 stops at high; app asks max on -high id -> sends high (same as id).
    let req = json!({
        "model": "claude-opus-4-5-high",
        "reasoning_effort": "max",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, rec) = call_sub(&sub, "claude-opus-4-5-high", req).await;
    assert_eq!(status, 200);
    assert_eq!(sent.unwrap()["output_config"]["effort"], "high");
    let att = rec.unwrap();
    assert_eq!(att.effort.as_deref(), Some("high"));
    assert_eq!(att.effort_from.as_deref(), Some("app"));
    assert_eq!(att.effort_asked.as_deref(), Some("max"));
    assert_eq!(
        att.effort_in_id, None,
        "effort_in_id must be omitted when sent level equals the id level"
    );
}

#[tokio::test]
async fn anthropic_level_id_fetches_model_list_only_once_with_zero_ttl() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let models_hits = Arc::new(AtomicUsize::new(0));
    let mh = Arc::clone(&models_hits);
    let server = spawn_mock(move |rec| {
        let mh = Arc::clone(&mh);
        async move {
            if rec.method == "GET" && rec.path == "/v1/models" {
                mh.fetch_add(1, Ordering::SeqCst);
                json_resp(StatusCode::OK, models_payload())
            } else {
                json_resp(StatusCode::OK, messages_reply())
            }
        }
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &server.base, None)
        .await
        .with_model_cache_ttl(Duration::ZERO);
    let req = json!({
        "model": "claude-opus-5-5-high",
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, _, sent, _) = call_sub(&sub, "claude-opus-5-5-high", req).await;
    assert_eq!(status, 200);
    assert_eq!(sent.unwrap()["output_config"]["effort"], "high");
    assert_eq!(
        models_hits.load(Ordering::SeqCst),
        1,
        "resolve_model_and_effort must read /v1/models only once per request"
    );
}

#[tokio::test]
async fn chat_completions_allow_check_and_chain_with_claude_level_id() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let msg_hits = Arc::new(AtomicUsize::new(0));
    let last_sent = Arc::new(Mutex::new(None::<Value>));
    let mh = Arc::clone(&msg_hits);
    let ls = Arc::clone(&last_sent);

    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let mh = Arc::clone(&mh);
        let ls = Arc::clone(&ls);
        async move {
            let path = req.uri().path().to_string();
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap_or_default();
            if path == "/v1/models" {
                json_resp(StatusCode::OK, models_payload())
            } else {
                mh.fetch_add(1, Ordering::SeqCst);
                *ls.lock().unwrap() = serde_json::from_slice(&body).ok();
                json_resp(StatusCode::OK, messages_reply())
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let base = format!("http://127.0.0.1:{port}");
    let tmp = tempfile::tempdir().unwrap();
    let sub = make_sub(&tmp, &base, None).await;

    let mut cfg = Config::default();
    cfg.subscriptions.insert(
        "anthropic".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Anthropic,
            models: None,
            thinking: ThinkingOutputMode::Expose,
        },
    );
    cfg.chains.insert(
        "opus-hi-chain".to_string(),
        gateway::config::ChainConfig {
            models: vec!["anthropic/claude-opus-5-5-high".to_string()],
            cooldown_seconds: 60,
        },
    );
    cfg.profiles.insert(
        "cli".to_string(),
        ProfileConfig {
            token: Secret::new("tok".to_string()),
            models: vec!["opus-hi-chain".to_string()],
            subscriptions: vec!["anthropic/claude-opus-5-5-high".to_string()],
            ..ProfileConfig::default()
        },
    );
    let mut subs = SubscriptionRegistry::new();
    subs.insert("anthropic", Arc::new(sub));
    let router = gateway::api::router_with_subscriptions(cfg, tmp.path().to_path_buf(), Arc::new(subs));

    // 1. Disallowed level id -> 404 model_not_found, nothing sent upstream.
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer tok")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "model": "anthropic/claude-opus-5-5-low",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .unwrap(),
        ))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(router.clone(), req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        msg_hits.load(Ordering::SeqCst),
        0,
        "nothing sent upstream for disallowed id"
    );

    // 2. Allowed level id -> 200 and sends output_config.effort = "high".
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer tok")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "model": "anthropic/claude-opus-5-5-high",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .unwrap(),
        ))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(router.clone(), req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(msg_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        last_sent
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|v| v.pointer("/output_config/effort"))
            .and_then(Value::as_str),
        Some("high")
    );

    // 3. Chain whose entry is a Claude level id sends the effort.
    *last_sent.lock().unwrap() = None;
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer tok")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "model": "opus-hi-chain",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .unwrap(),
        ))
        .unwrap();
    let resp = tower::ServiceExt::oneshot(router, req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(msg_hits.load(Ordering::SeqCst), 2);
    assert_eq!(
        last_sent
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|v| v.pointer("/output_config/effort"))
            .and_then(Value::as_str),
        Some("high")
    );

    task.abort();
}
