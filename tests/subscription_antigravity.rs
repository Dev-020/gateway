//! #032 Group A Step A2: Antigravity Google login, project discovery, usage, catalog, and canary isolation.

use std::collections::HashMap;
use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use gateway::config::{Config, SubscriptionConfig, SubscriptionKind, ThinkingOutputMode};
use gateway::secret::Secret;
use gateway::subscriptions::antigravity::{
    ANTIGRAVITY_CLI_USER_AGENT, ANTIGRAVITY_CLIENT_ID, ANTIGRAVITY_CLIENT_SECRET, AntigravityEndpoints,
    AntigravityModelFamily, AntigravitySubscription,
};
use gateway::subscriptions::oauth::{BrowserOpener, FolderAccess, OAuthTokenState, TokenStore};
use gateway::subscriptions::{
    SubscriptionError, SubscriptionProvider, SubscriptionRegistry, UsageSource, describe_subscription_status,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

#[derive(Default)]
struct NoopAccess;

impl FolderAccess for NoopAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Ok(())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone)]
struct TokenRec {
    headers: HeaderMap,
    form: HashMap<String, String>,
}

#[derive(Clone)]
struct ApiRec {
    path: String,
    headers: HeaderMap,
    body: Value,
}

fn parse_form_body(bytes: &[u8]) -> HashMap<String, String> {
    let raw = std::str::from_utf8(bytes).expect("utf8 form body");
    let url = reqwest::Url::parse(&format!("http://localhost/?{raw}")).expect("parse form query");
    url.query_pairs().into_owned().collect()
}

async fn start_mock_antigravity<FTok, FutTok, FApi, FutApi>(
    on_token: FTok,
    on_api: FApi,
) -> (AntigravityEndpoints, oneshot::Sender<()>)
where
    FTok: Fn(TokenRec) -> FutTok + Send + Sync + Clone + 'static,
    FutTok: std::future::Future<Output = (StatusCode, Value)> + Send,
    FApi: Fn(ApiRec) -> FutApi + Send + Sync + Clone + 'static,
    FutApi: std::future::Future<Output = axum::response::Response> + Send,
{
    #[derive(Clone)]
    struct AppSt<FTok, FApi> {
        on_token: FTok,
        on_api: FApi,
    }

    let st = AppSt { on_token, on_api };
    let app = Router::new()
        .route(
            "/token",
            post(
                |State(st): State<AppSt<FTok, FApi>>, headers: HeaderMap, body: Bytes| async move {
                    let rec = TokenRec {
                        headers,
                        form: parse_form_body(&body),
                    };
                    let (status, resp) = (st.on_token)(rec).await;
                    (status, Json(resp)).into_response()
                },
            ),
        )
        .route(
            "/{*rest}",
            post(
                |State(st): State<AppSt<FTok, FApi>>,
                 AxumPath(rest): AxumPath<String>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let rec = ApiRec {
                        path: format!("/{rest}"),
                        headers,
                        body,
                    };
                    (st.on_api)(rec).await
                },
            ),
        )
        .with_state(st);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock");
    let addr = listener.local_addr().expect("addr");
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });

    let ep = AntigravityEndpoints {
        authorize_url: "https://accounts.google.com/o/oauth2/v2/auth".to_string(),
        token_url: format!("http://{addr}/token"),
        base_urls: vec![format!("http://{addr}")],
        headless_redirect_url: "http://localhost:51121/oauth-callback".to_string(),
        loopback_port: 0,
        client_id: "test-google-client-id".to_string(),
        client_secret: "GOCSPX-test-google-client-secret".to_string(),
        scopes: "https://www.googleapis.com/auth/aicode https://www.googleapis.com/auth/cloud-platform"
            .to_string(),
    };
    (ep, tx)
}

fn json_resp(status: StatusCode, body: Value) -> axum::response::Response {
    (status, Json(body)).into_response()
}

struct MockGoogleBrowser {
    captured_url: Arc<Mutex<Option<String>>>,
    tamper_state: bool,
}

impl BrowserOpener for MockGoogleBrowser {
    fn open(&self, url: &str) -> Result<(), String> {
        *self.captured_url.lock().unwrap() = Some(url.to_string());
        let parsed = reqwest::Url::parse(url).expect("valid auth url");
        let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
        let redirect_uri = params["redirect_uri"].clone();
        let state = if self.tamper_state {
            "tampered-wrong-state".to_string()
        } else {
            params["state"].clone()
        };
        let cb = format!("{redirect_uri}?code=4%2F0A-google-auth-code-123&state={state}");
        tokio::spawn(async move {
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let _ = client.get(cb).send().await;
        });
        Ok(())
    }
}

fn canary_project_id() -> &'static str {
    "aico-secret-project-998877"
}

fn canary_validation_url() -> &'static str {
    "https://accounts.google.com/signin/continue?sarp=1&canary=one-time-verification-token-XYZ"
}

fn load_code_assist_ok() -> Value {
    json!({
        "currentTier": { "id": "free-tier", "name": "Antigravity" },
        "cloudaicompanionProject": canary_project_id(),
        "paidTier": { "id": "g1-pro-tier", "name": "Google AI Pro" }
    })
}

fn load_code_assist_validation_required() -> Value {
    json!({
        "allowedTiers": [{ "id": "standard-tier", "name": "Antigravity", "isDefault": true }],
        "ineligibleTiers": [{
            "reasonCode": "VALIDATION_REQUIRED",
            "reasonMessage": "Your current account is not eligible for Antigravity. Verify your account to continue.",
            "tierId": "free-tier",
            "validationUrlLinkText": "Verify your account",
            "validationUrl": canary_validation_url()
        }]
    })
}

fn sample_quota_summary() -> Value {
    json!({
        "groups": [
            {
                "displayName": "Gemini Models",
                "buckets": [
                    {
                        "bucketId": "gemini-weekly",
                        "window": "weekly",
                        "resetTime": "2026-12-13T15:46:24Z",
                        "remainingFraction": 0.30
                    },
                    {
                        "bucketId": "gemini-5h",
                        "window": "5h",
                        "resetTime": "2026-12-13T04:57:20Z",
                        "remainingFraction": 0.95
                    }
                ]
            },
            {
                "displayName": "Claude and GPT models",
                "buckets": [
                    {
                        "bucketId": "3p-weekly",
                        "window": "weekly",
                        "resetTime": "2026-12-14T00:00:00Z",
                        "remainingFraction": 1.0
                    },
                    {
                        "bucketId": "3p-5h",
                        "window": "5h",
                        "remainingFraction": 0.80
                    }
                ]
            }
        ]
    })
}

fn sample_catalog_response() -> Value {
    json!({
        "models": {
            "tab_flash_lite_preview": {
                "displayName": "Tab Flash",
                "quotaInfo": { "remainingFraction": 0.1, "resetTime": "2026-12-13T05:00:00Z" }
            },
            "gemini-3.1-flash-image": {
                "displayName": "Image Gen",
                "quotaInfo": { "remainingFraction": 0.1, "resetTime": "2026-12-13T05:00:00Z" }
            },
            "claude-sonnet-5-5-disabled": {
                "displayName": "Claude Disabled"
            },
            "gemini-3-flash": {
                "displayName": "Gemini 3 Flash",
                "supportsThinking": false,
                "supportsImages": true,
                "maxTokens": 1048576,
                "maxOutputTokens": 65535,
                "quotaInfo": { "remainingFraction": 0.75, "resetTime": "2026-12-13T05:10:01Z" }
            },
            "gemini-4-hydrogen-low": {
                "displayName": "Gemini 4 Hydrogen (Low)",
                "supportsThinking": true,
                "supportsImages": true,
                "maxTokens": 1048576,
                "maxOutputTokens": 65535,
                "quotaInfo": { "remainingFraction": 0.50, "resetTime": "2026-12-13T05:10:01Z" }
            },
            "claude-sonnet-5-5-low": {
                "displayName": "Claude Sonnet 5.5 (Low)",
                "supportsThinking": true,
                "supportsImages": true,
                "maxTokens": 1000000,
                "maxOutputTokens": 128000,
                "quotaInfo": { "remainingFraction": 0.90, "resetTime": "2026-12-13T06:00:00Z" }
            }
        }
    })
}

fn subscription_required_403() -> axum::response::Response {
    json_resp(
        StatusCode::FORBIDDEN,
        json!({
            "error": {
                "code": 403,
                "message": "You do not have a valid license of this product. (#3501)",
                "status": "PERMISSION_DENIED",
                "details": [{
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": "SUBSCRIPTION_REQUIRED",
                    "domain": "cloudaicompanion.googleapis.com"
                }]
            }
        }),
    )
}

#[tokio::test]
async fn loopback_login_busy_port_pkce_project_discovery_and_canary_redaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blocker");
    let busy_port = blocker.local_addr().expect("addr").port();

    let seen_token = Arc::new(Mutex::new(None::<TokenRec>));
    let seen_api = Arc::new(Mutex::new(Vec::<ApiRec>::new()));
    let seen_token_c = Arc::clone(&seen_token);
    let seen_api_c = Arc::clone(&seen_api);

    let (mut ep, _stop) = start_mock_antigravity(
        move |rec| {
            let seen_token_c = Arc::clone(&seen_token_c);
            async move {
                *seen_token_c.lock().unwrap() = Some(rec);
                (
                    StatusCode::OK,
                    json!({
                        "access_token": "ya29.CANARY-AG-LOOPBACK-ACCESS",
                        "refresh_token": "1//CANARY-AG-LOOPBACK-REFRESH",
                        "expires_in": 3599,
                        "token_type": "Bearer"
                    }),
                )
            }
        },
        move |rec| {
            let seen_api_c = Arc::clone(&seen_api_c);
            async move {
                let path = rec.path.clone();
                seen_api_c.lock().unwrap().push(rec);
                assert_eq!(path, "/v1internal:loadCodeAssist");
                json_resp(StatusCode::OK, load_code_assist_ok())
            }
        },
    )
    .await;
    ep.loopback_port = busy_port;

    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep.clone())
        .with_login_timeout(Duration::from_secs(5));

    // Debug on endpoints and provider must not leak client_id or client_secret.
    let ep_dbg = format!("{ep:?}");
    let sub_dbg = format!("{sub:?}");
    for secret in ["test-google-client-id", "GOCSPX-test-google-client-secret"] {
        assert!(!ep_dbg.contains(secret), "endpoints debug leaked {secret}");
        assert!(!sub_dbg.contains(secret), "provider debug leaked {secret}");
    }

    let captured_url = Arc::new(Mutex::new(None));
    let browser = MockGoogleBrowser {
        captured_url: Arc::clone(&captured_url),
        tamper_state: false,
    };
    let mut out = Vec::new();
    let saved = sub.login(&browser, &mut out).await.expect("loopback login");

    assert_eq!(saved.access.expose_secret(), "ya29.CANARY-AG-LOOPBACK-ACCESS");
    assert_eq!(saved.refresh.expose_secret(), "1//CANARY-AG-LOOPBACK-REFRESH");
    assert_eq!(saved.project_id.as_deref(), Some(canary_project_id()));
    assert_eq!(saved.eligibility.as_deref(), Some("ok"));

    // Verify OAuth authorize URL params and busy-port fallback on `/oauth-callback`.
    let auth_url = captured_url.lock().unwrap().clone().expect("auth url");
    let parsed_auth = reqwest::Url::parse(&auth_url).expect("url");
    let q: HashMap<String, String> = parsed_auth.query_pairs().into_owned().collect();
    assert_eq!(q.get("access_type").map(String::as_str), Some("offline"));
    assert_eq!(q.get("prompt").map(String::as_str), Some("consent"));
    assert_eq!(q.get("code_challenge_method").map(String::as_str), Some("S256"));
    assert!(q.contains_key("code_challenge"));
    assert!(q["redirect_uri"].ends_with("/oauth-callback"));
    assert_ne!(
        q["redirect_uri"],
        format!("http://localhost:{busy_port}/oauth-callback"),
        "busy port must fall back to ephemeral port"
    );

    // Verify form-encoded token exchange with PKCE verifier and client_secret.
    let tok_req = seen_token.lock().unwrap().clone().expect("token req");
    assert_eq!(
        tok_req.headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(
        tok_req.headers.get("user-agent").and_then(|v| v.to_str().ok()),
        Some(ANTIGRAVITY_CLI_USER_AGENT)
    );
    assert_eq!(
        tok_req.form.get("grant_type").map(String::as_str),
        Some("authorization_code")
    );
    assert_eq!(
        tok_req.form.get("client_id").map(String::as_str),
        Some("test-google-client-id")
    );
    assert_eq!(
        tok_req.form.get("client_secret").map(String::as_str),
        Some("GOCSPX-test-google-client-secret")
    );
    assert_eq!(
        tok_req.form.get("code").map(String::as_str),
        Some("4/0A-google-auth-code-123")
    );
    assert!(tok_req.form.contains_key("code_verifier"));

    // Verify loadCodeAssist headers & body.
    let api_reqs = seen_api.lock().unwrap().clone();
    assert_eq!(api_reqs.len(), 1);
    assert_eq!(
        api_reqs[0]
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer ya29.CANARY-AG-LOOPBACK-ACCESS")
    );
    assert_eq!(
        api_reqs[0]
            .headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok()),
        Some(ANTIGRAVITY_CLI_USER_AGENT)
    );
    assert_eq!(api_reqs[0].body["metadata"]["ideType"], "ANTIGRAVITY");
    assert_eq!(api_reqs[0].body["metadata"]["pluginType"], "GEMINI");

    // Status line shows `logged in (expires in ...)` without network calls or leaking project_id.
    let status = describe_subscription_status(&store).await;
    assert!(status.starts_with("logged in (expires in "), "{status}");
    assert!(!status.contains("not eligible"), "{status}");
    assert!(!status.contains(canary_project_id()), "{status}");

    // Terminal output and Debug must not leak secrets or project_id.
    let printed = String::from_utf8(out).expect("utf8");
    let saved_dbg = format!("{saved:?}");
    for leak in [
        "ya29.CANARY-AG-LOOPBACK-ACCESS",
        "1//CANARY-AG-LOOPBACK-REFRESH",
        "GOCSPX-test-google-client-secret",
        canary_project_id(),
    ] {
        assert!(!printed.contains(leak), "terminal output leaked {leak}");
        assert!(!saved_dbg.contains(leak), "state debug leaked {leak}");
    }
    drop(blocker);
}

#[tokio::test]
async fn loopback_state_mismatch_refused_and_writes_no_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (ep, _stop) = start_mock_antigravity(
        |_rec| async move { panic!("token endpoint must not be called on state mismatch") },
        |_rec| async move { panic!("loadCodeAssist must not be called on state mismatch") },
    )
    .await;

    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep)
        .with_login_timeout(Duration::from_secs(5));

    let browser = MockGoogleBrowser {
        captured_url: Arc::new(Mutex::new(None)),
        tamper_state: true,
    };
    let mut out = Vec::new();
    let err = sub
        .login(&browser, &mut out)
        .await
        .expect_err("wrong state must fail");
    assert!(matches!(err, SubscriptionError::StateMismatch), "{err:?}");
    assert!(!store.token_path().exists());
}

#[tokio::test]
async fn headless_paste_redirected_url_and_bare_code_and_ineligible_validation_required() {
    let dir = tempfile::tempdir().expect("tempdir");
    let exchanges = Arc::new(AtomicUsize::new(0));
    let ex_c = Arc::clone(&exchanges);
    let load_mode = Arc::new(AtomicUsize::new(0));
    let lm_c = Arc::clone(&load_mode);

    let (ep, _stop) = start_mock_antigravity(
        move |rec| {
            let ex_c = Arc::clone(&ex_c);
            async move {
                let n = ex_c.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(
                    rec.form.get("redirect_uri").map(String::as_str),
                    Some("http://localhost:51121/oauth-callback")
                );
                (
                    StatusCode::OK,
                    json!({
                        "access_token": format!("ya29.CANARY-HEADLESS-{n}"),
                        "refresh_token": format!("1//CANARY-HEADLESS-REF-{n}"),
                        "expires_in": 3599
                    }),
                )
            }
        },
        move |_rec| {
            let lm_c = Arc::clone(&lm_c);
            async move {
                if lm_c.load(Ordering::SeqCst) == 0 {
                    json_resp(StatusCode::OK, load_code_assist_validation_required())
                } else {
                    json_resp(StatusCode::OK, load_code_assist_ok())
                }
            }
        },
    )
    .await;

    struct AutoUrlPasteReader {
        printed: Arc<Mutex<Vec<u8>>>,
        mode: PasteKind,
        done: bool,
    }
    enum PasteKind {
        RedirectUrl,
        BareCode,
        WrongStateUrl,
    }
    impl std::io::Read for AutoUrlPasteReader {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Ok(0)
        }
    }
    impl std::io::BufRead for AutoUrlPasteReader {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            Ok(&[])
        }
        fn consume(&mut self, _amt: usize) {}
        fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
            if self.done {
                return Ok(0);
            }
            self.done = true;
            let out_str = String::from_utf8_lossy(&self.printed.lock().unwrap()).into_owned();
            let url_line = out_str
                .lines()
                .find(|l| l.starts_with("https://"))
                .expect("authorize url printed");
            let parsed = reqwest::Url::parse(url_line).expect("url");
            let state = parsed
                .query_pairs()
                .find(|(k, _)| k == "state")
                .map(|(_, v)| v.into_owned())
                .expect("state");
            let line = match self.mode {
                PasteKind::RedirectUrl => {
                    format!(
                        "http://localhost:51121/oauth-callback?state={state}&code=4%2F0A-url-code-1&scope=openid\n"
                    )
                }
                PasteKind::BareCode => "4/0A-bare-code-2\n".to_string(),
                PasteKind::WrongStateUrl => {
                    "http://localhost:51121/oauth-callback?state=bad-state&code=4%2F0A-bad\n".to_string()
                }
            };
            buf.push_str(&line);
            Ok(line.len())
        }
    }

    #[derive(Clone)]
    struct SharedWriter(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for SharedWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let store = TokenStore::new(dir.path(), "antigravity-free").with_folder_access(Arc::new(NoopAccess));
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep);

    // 1. Headless paste of redirected URL on a not-eligible account:
    //    stores `validation_required`, keeps login, prints link ONLY to terminal writer.
    let buf1 = Arc::new(Mutex::new(Vec::new()));
    let mut r1 = AutoUrlPasteReader {
        printed: Arc::clone(&buf1),
        mode: PasteKind::RedirectUrl,
        done: false,
    };
    let mut w1 = SharedWriter(Arc::clone(&buf1));
    let st1 = sub.login_headless(&mut r1, &mut w1).await.expect("redirect url");
    assert_eq!(st1.access.expose_secret(), "ya29.CANARY-HEADLESS-1");
    assert!(st1.project_id.is_none());
    assert_eq!(st1.eligibility.as_deref(), Some("validation_required"));

    let out1 = String::from_utf8(buf1.lock().unwrap().clone()).expect("utf8");
    assert!(out1.contains("Verify your account"), "{out1}");
    assert!(out1.contains(canary_validation_url()), "{out1}");
    assert!(
        out1.contains("after verifying with Google, run `gateway sub login antigravity-free` again"),
        "{out1}"
    );

    // Link must NEVER be stored on disk or appear in status/Debug!
    let disk_raw = fs::read_to_string(store.token_path()).expect("read token file");
    assert!(!disk_raw.contains(canary_validation_url()), "{disk_raw}");
    assert!(
        !disk_raw.contains("one-time-verification-token-XYZ"),
        "{disk_raw}"
    );
    let status = describe_subscription_status(&store).await;
    assert!(
        status.contains(", not eligible: verification required"),
        "unexpected status: {status}"
    );
    assert!(!status.contains(canary_validation_url()), "{status}");

    // 2. Headless paste of bare code after verification succeeds (`ok`).
    load_mode.store(1, Ordering::SeqCst);
    let buf2 = Arc::new(Mutex::new(Vec::new()));
    let mut r2 = AutoUrlPasteReader {
        printed: Arc::clone(&buf2),
        mode: PasteKind::BareCode,
        done: false,
    };
    let mut w2 = SharedWriter(Arc::clone(&buf2));
    let st2 = sub.login_headless(&mut r2, &mut w2).await.expect("bare code");
    assert_eq!(st2.access.expose_secret(), "ya29.CANARY-HEADLESS-2");
    assert_eq!(st2.project_id.as_deref(), Some(canary_project_id()));
    assert_eq!(st2.eligibility.as_deref(), Some("ok"));

    // 3. Wrong state in pasted URL refused.
    let buf3 = Arc::new(Mutex::new(Vec::new()));
    let mut r3 = AutoUrlPasteReader {
        printed: Arc::clone(&buf3),
        mode: PasteKind::WrongStateUrl,
        done: false,
    };
    let mut w3 = SharedWriter(buf3);
    let err = sub
        .login_headless(&mut r3, &mut w3)
        .await
        .expect_err("wrong state URL must fail");
    assert!(matches!(err, SubscriptionError::StateMismatch), "{err:?}");

    // 4. Empty paste refused.
    let mut empty_in = Cursor::new(b"\n");
    let mut empty_out = Vec::new();
    let err = sub
        .login_headless(&mut empty_in, &mut empty_out)
        .await
        .expect_err("empty paste");
    assert!(matches!(err, SubscriptionError::MissingCode), "{err:?}");
}

#[tokio::test]
async fn usage_quota_summary_429_cache_403_catalog_fallback_and_401_vs_403_refresh_rules() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(10_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "antigravity")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let mode = Arc::new(AtomicUsize::new(0));
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let quota_calls = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let refresh_c = Arc::clone(&refresh_calls);
    let quota_c = Arc::clone(&quota_calls);

    let (ep, _stop) = start_mock_antigravity(
        move |rec| {
            let refresh_c = Arc::clone(&refresh_c);
            async move {
                let n = refresh_c.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(
                    rec.form.get("grant_type").map(String::as_str),
                    Some("refresh_token")
                );
                if rec.form.get("refresh_token").map(String::as_str) == Some("1//INVALID-REFRESH") {
                    return (
                        StatusCode::BAD_REQUEST,
                        json!({ "error": "invalid_grant", "error_description": "Bad Request" }),
                    );
                }
                (
                    StatusCode::OK,
                    json!({
                        "access_token": format!("ya29.CANARY-REFRESHED-{n}"),
                        "expires_in": 3599,
                        "token_type": "Bearer"
                    }),
                )
            }
        },
        move |rec| {
            let mode_c = Arc::clone(&mode_c);
            let quota_c = Arc::clone(&quota_c);
            async move {
                let m = mode_c.load(Ordering::SeqCst);
                if rec.path == "/v1internal:retrieveUserQuotaSummary" {
                    let qn = quota_c.fetch_add(1, Ordering::SeqCst);
                    match m {
                        0 => json_resp(StatusCode::OK, sample_quota_summary()),
                        1 => json_resp(StatusCode::TOO_MANY_REQUESTS, json!({ "error": { "code": 429 } })),
                        2 | 3 => subscription_required_403(),
                        4 => {
                            if qn == 0 {
                                json_resp(StatusCode::UNAUTHORIZED, json!({ "error": { "code": 401 } }))
                            } else {
                                assert_eq!(
                                    rec.headers.get("authorization").and_then(|v| v.to_str().ok()),
                                    Some("Bearer ya29.CANARY-REFRESHED-1")
                                );
                                json_resp(StatusCode::OK, sample_quota_summary())
                            }
                        }
                        _ => json_resp(StatusCode::INTERNAL_SERVER_ERROR, json!({})),
                    }
                } else if rec.path == "/v1internal:fetchAvailableModels" {
                    match m {
                        2 => json_resp(StatusCode::OK, sample_catalog_response()),
                        3 => subscription_required_403(),
                        _ => json_resp(StatusCode::OK, sample_catalog_response()),
                    }
                } else {
                    json_resp(StatusCode::NOT_FOUND, json!({}))
                }
            }
        },
    )
    .await;

    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep);

    // 1. Not logged in -> note asks user to log in.
    let rep = sub.usage().await;
    assert!(rep.windows.is_empty());
    assert!(
        rep.note
            .as_deref()
            .unwrap_or("")
            .contains("gateway sub login antigravity"),
        "{rep:?}"
    );

    // 2. Logged in and eligible -> 200 quota summary returns 4 windows & writes <name>.usage.json.
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-USAGE-INIT"),
            refresh: Secret::new("1//CANARY-USAGE-REFRESH"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: Some(canary_project_id().to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save");

    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert_eq!(rep.note, None);
    assert_eq!(rep.windows.len(), 4);
    assert_eq!(rep.windows[0].label, "gemini-weekly");
    assert!((rep.windows[0].remaining_percent - 30.0).abs() < 1e-6);
    assert!((rep.windows[0].used_percent - 70.0).abs() < 1e-6);
    assert_eq!(rep.windows[0].reset_at.as_deref(), Some("2026-12-13T15:46:24Z"));
    assert_eq!(rep.windows[1].label, "gemini-5h");
    assert_eq!(rep.windows[2].label, "3p-weekly");
    assert_eq!(rep.windows[3].label, "3p-5h");
    assert!(
        store.usage_path().exists(),
        "usage() must persist <name>.usage.json"
    );

    // 3. 429 falls back to <name>.usage.json with all 4 windows and age.
    now.store(10_125, Ordering::SeqCst);
    mode.store(1, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::CachedAt(10_000)));
    assert_eq!(rep.windows.len(), 4);
    assert!(rep.note.as_deref().unwrap_or("").contains("2m ago"), "{rep:?}");

    // 4. 403 on retrieveUserQuotaSummary never refreshes and falls back to fetchAvailableModels summary.
    //    Also test ineligible account puts eligibility note FIRST.
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-USAGE-FREE"),
            refresh: Secret::new("1//CANARY-USAGE-REFRESH"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: None,
            eligibility: Some("validation_required".to_string()),
        })
        .await
        .expect("save free");
    mode.store(2, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        0,
        "403 must never trigger refresh"
    );
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert!(
        rep.note
            .as_deref()
            .unwrap_or("")
            .starts_with("not eligible: verification required"),
        "{rep:?}"
    );
    // Catalog summary per family: gemini min remaining = 0.50 (50%), claude min remaining = 0.90 (90%).
    assert_eq!(rep.windows.len(), 2);
    assert_eq!(rep.windows[0].label, "gemini");
    assert!((rep.windows[0].remaining_percent - 50.0).abs() < 1e-6);
    assert_eq!(rep.windows[1].label, "claude");
    assert!((rep.windows[1].remaining_percent - 90.0).abs() < 1e-6);

    // 5. 403 SUBSCRIPTION_REQUIRED on BOTH quota and catalog -> "no quota data" with subscription_not_eligible.
    mode.store(3, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        0,
        "403 must still never refresh"
    );
    assert_eq!(rep.source, None);
    assert!(rep.windows.is_empty());
    let note = rep.note.as_deref().unwrap_or("");
    assert!(note.starts_with("not eligible: verification required"), "{note}");
    assert!(note.contains("no quota data"), "{note}");
    assert!(note.contains("subscription_not_eligible"), "{note}");

    // 6. 401 on quota summary forces ONE refresh (non-rotating keeps stored refresh token) and retries.
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-STALE"),
            refresh: Secret::new("1//CANARY-USAGE-REFRESH"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: Some(canary_project_id().to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save ok");
    quota_calls.store(0, Ordering::SeqCst);
    mode.store(4, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert_eq!(rep.windows.len(), 4);
    let saved_after = store.status().await.expect("status").expect("some");
    assert_eq!(saved_after.refresh.expose_secret(), "1//CANARY-USAGE-REFRESH");

    // 7. invalid_grant on refresh -> reports logged out, leaves token file.
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-EXPIRED"),
            refresh: Secret::new("1//INVALID-REFRESH"),
            expires_at_unix: 5_000,
            account_label: None,
            project_id: None,
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save expired");
    let rep = sub.usage().await;
    assert!(rep.windows.is_empty());
    assert!(
        rep.note
            .as_deref()
            .unwrap_or("")
            .contains("logged out: run `gateway sub login antigravity`"),
        "{rep:?}"
    );
    assert!(store.token_path().exists());
}

#[tokio::test]
async fn catalog_filter_cache_ttl_single_flight_attempt_and_model_ids_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));

    let catalog_calls = Arc::new(AtomicUsize::new(0));
    let cat_c = Arc::clone(&catalog_calls);
    let hit = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hit_c = Arc::clone(&hit);
    let rel_c = Arc::clone(&release);
    let block_first = Arc::new(AtomicUsize::new(1));
    let bf_c = Arc::clone(&block_first);

    let (ep, _stop) = start_mock_antigravity(
        |_rec| async move { (StatusCode::BAD_REQUEST, json!({ "error": "invalid_grant" })) },
        move |rec| {
            let cat_c = Arc::clone(&cat_c);
            let hit_c = Arc::clone(&hit_c);
            let rel_c = Arc::clone(&rel_c);
            let bf_c = Arc::clone(&bf_c);
            async move {
                assert_eq!(rec.path, "/v1internal:fetchAvailableModels");
                assert_eq!(
                    rec.headers.get("user-agent").and_then(|v| v.to_str().ok()),
                    Some(ANTIGRAVITY_CLI_USER_AGENT)
                );
                cat_c.fetch_add(1, Ordering::SeqCst);
                if bf_c.swap(0, Ordering::SeqCst) == 1 {
                    hit_c.notify_one();
                    rel_c.notified().await;
                }
                json_resp(StatusCode::OK, sample_catalog_response())
            }
        },
    )
    .await;

    let now = Arc::new(Mutex::new(Instant::now()));
    let now_c = Arc::clone(&now);
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep)
        .with_model_cache_ttl(Duration::from_secs(300))
        .with_clock(Arc::new(move || *now_c.lock().unwrap()));

    // Not logged in does not poison the 30s failure backoff.
    assert!(sub.fetch_catalog().await.is_empty());

    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-CAT"),
            refresh: Secret::new("1//CANARY-CAT-REF"),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: Some(canary_project_id().to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save");

    // Concurrent cold fetch shares one HTTP call.
    let s1 = sub.clone();
    let s2 = sub.clone();
    let h1 = tokio::spawn(async move { s1.fetch_catalog().await });
    hit.notified().await;
    let h2 = tokio::spawn(async move { s2.fetch_catalog().await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    release.notify_waiters();
    let (c1, c2) = tokio::join!(h1, h2);
    let c1 = c1.expect("join1");
    let c2 = c2.expect("join2");
    assert_eq!(c1, c2);
    assert_eq!(catalog_calls.load(Ordering::SeqCst), 1);

    // Verify filter dropped `tab_*`, `*-disabled`, and `*image*`, keeping the 3 chat models.
    let ids: Vec<&str> = c1.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["claude-sonnet-5-5-low", "gemini-3-flash", "gemini-4-hydrogen-low"]
    );
    assert_eq!(c1[0].family, AntigravityModelFamily::Claude);
    assert_eq!(c1[1].family, AntigravityModelFamily::Gemini);
    assert_eq!(c1[2].family, AntigravityModelFamily::Gemini);

    // Within 5-minute TTL -> cached, no HTTP call.
    *now.lock().unwrap() += Duration::from_secs(299);
    let _ = sub.fetch_catalog().await;
    assert_eq!(catalog_calls.load(Ordering::SeqCst), 1);

    // Past 5-minute TTL -> refreshes once.
    *now.lock().unwrap() += Duration::from_secs(2);
    let _ = sub.fetch_catalog().await;
    assert_eq!(catalog_calls.load(Ordering::SeqCst), 2);

    // Group B: `model_ids()` exposes the filtered catalog and respects `configured_models`.
    assert_eq!(
        sub.model_ids().await,
        vec![
            "claude-sonnet-5-5-low".to_string(),
            "gemini-3-flash".to_string(),
            "gemini-4-hydrogen-low".to_string(),
        ]
    );
    let sub_filtered = sub
        .clone()
        .with_configured_models(Some(vec!["gemini-3-flash".to_string()]));
    assert_eq!(sub_filtered.model_ids().await, vec!["gemini-3-flash".to_string()]);
}

#[tokio::test]
async fn endpoint_fallback_remembers_working_base_url_in_memory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-EP"),
            refresh: Secret::new("1//CANARY-EP-REF"),
            expires_at_unix: u64::MAX / 2,
            account_label: None,
            project_id: Some(canary_project_id().to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save");

    let bad_hits = Arc::new(AtomicUsize::new(0));
    let bad_hits_c = Arc::clone(&bad_hits);
    let bad_app = Router::new().route(
        "/{*rest}",
        post(move || {
            let bad_hits_c = Arc::clone(&bad_hits_c);
            async move {
                bad_hits_c.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::FORBIDDEN,
                    [("content-type", "text/html; charset=utf-8")],
                    "<!DOCTYPE html><html><body>UberProxy 403</body></html>",
                )
            }
        }),
    );
    let bad_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = bad_listener.local_addr().unwrap();
    let (_stop_bad, rx_bad) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(bad_listener, bad_app)
            .with_graceful_shutdown(async {
                let _ = rx_bad.await;
            })
            .await;
    });

    let good_hits = Arc::new(AtomicUsize::new(0));
    let good_hits_c = Arc::clone(&good_hits);
    let (mut ep, _stop_good) = start_mock_antigravity(
        |_rec| async move { (StatusCode::BAD_REQUEST, json!({})) },
        move |_rec| {
            let good_hits_c = Arc::clone(&good_hits_c);
            async move {
                good_hits_c.fetch_add(1, Ordering::SeqCst);
                json_resp(StatusCode::OK, sample_quota_summary())
            }
        },
    )
    .await;

    let good_url = ep.base_urls.pop().unwrap();
    let bad_url = format!("http://{bad_addr}");
    ep.base_urls = vec![bad_url.clone(), good_url.clone()];

    let sub = AntigravitySubscription::with_store_and_endpoints(store, ep);
    assert_eq!(sub.active_base_url(), Some(bad_url.as_str()));

    // First call hits bad_url -> falls back to good_url and remembers it.
    let rep1 = sub.usage().await;
    assert_eq!(rep1.source, Some(UsageSource::Live));
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1);
    assert_eq!(good_hits.load(Ordering::SeqCst), 1);
    assert_eq!(sub.active_base_url(), Some(good_url.as_str()));

    // Second call goes straight to good_url without touching bad_url.
    let rep2 = sub.usage().await;
    assert_eq!(rep2.source, Some(UsageSource::Live));
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1);
    assert_eq!(good_hits.load(Ordering::SeqCst), 2);
}

#[test]
fn registry_wires_antigravity_and_public_constants_never_leak_in_debug() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = Config::default();
    cfg.subscriptions.insert(
        "antigravity".to_string(),
        SubscriptionConfig {
            kind: SubscriptionKind::Antigravity,
            models: Some(vec!["gemini-3-flash".to_string()]),
            thinking: ThinkingOutputMode::Omit,
        },
    );

    let reg = SubscriptionRegistry::from_config(&cfg, dir.path());
    assert!(reg.get("antigravity").is_some());

    let default_ep = format!("{:?}", AntigravityEndpoints::default());
    assert!(!default_ep.contains(ANTIGRAVITY_CLIENT_ID), "{default_ep}");
    assert!(!default_ep.contains(ANTIGRAVITY_CLIENT_SECRET), "{default_ep}");
}

#[tokio::test]
async fn discover_project_401_retry_shares_deadline_and_preserves_refreshed_expiry() {
    // Part A: 180 ms + 160 ms + 200 ms = 540 ms > 300 ms single deadline -> times out before retry completes.
    let slow_token_calls = Arc::new(AtomicUsize::new(0));
    let slow_tc = Arc::clone(&slow_token_calls);
    let slow_load_calls = Arc::new(AtomicUsize::new(0));
    let slow_lc = Arc::clone(&slow_load_calls);

    let (slow_ep, _stop_slow) = start_mock_antigravity(
        move |_rec| {
            let slow_tc = Arc::clone(&slow_tc);
            async move {
                let n = slow_tc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    (
                        StatusCode::OK,
                        json!({
                            "access_token": "ya29.INIT-SLOW",
                            "refresh_token": "1//REF-SLOW",
                            "expires_in": 100
                        }),
                    )
                } else {
                    tokio::time::sleep(Duration::from_millis(160)).await;
                    (
                        StatusCode::OK,
                        json!({
                            "access_token": "ya29.REFRESHED-SLOW",
                            "expires_in": 3599
                        }),
                    )
                }
            }
        },
        move |_rec| {
            let slow_lc = Arc::clone(&slow_lc);
            async move {
                let n = slow_lc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    tokio::time::sleep(Duration::from_millis(180)).await;
                    json_resp(StatusCode::UNAUTHORIZED, json!({ "error": { "code": 401 } }))
                } else {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    json_resp(StatusCode::OK, load_code_assist_ok())
                }
            }
        },
    )
    .await;

    let dir_slow = tempfile::tempdir().expect("tempdir");
    let store_slow = TokenStore::new(dir_slow.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let sub_slow = AntigravitySubscription::with_store_and_endpoints(store_slow, slow_ep)
        .with_api_http_timeout(Duration::from_millis(300));
    let mut in_slow = Cursor::new(b"4/0A-code-slow\n".to_vec());
    let mut out_slow = Vec::new();
    let t0 = Instant::now();
    let saved_slow = sub_slow
        .login_headless(&mut in_slow, &mut out_slow)
        .await
        .expect("login");
    let elapsed = t0.elapsed();
    assert!(
        saved_slow.project_id.is_none() && elapsed < Duration::from_millis(450),
        "single deadline exceeded: elapsed={elapsed:?}, project_id={:?}",
        saved_slow.project_id
    );

    // Part B: fast 401 retry updates `expires_at_unix` from the refreshed response instead of saving stale expiry.
    let fast_token_calls = Arc::new(AtomicUsize::new(0));
    let fast_tc = Arc::clone(&fast_token_calls);
    let fast_load_calls = Arc::new(AtomicUsize::new(0));
    let fast_lc = Arc::clone(&fast_load_calls);

    let (fast_ep, _stop_fast) = start_mock_antigravity(
        move |_rec| {
            let fast_tc = Arc::clone(&fast_tc);
            async move {
                let n = fast_tc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    (
                        StatusCode::OK,
                        json!({
                            "access_token": "ya29.INIT-FAST",
                            "refresh_token": "1//REF-FAST",
                            "expires_in": 100
                        }),
                    )
                } else {
                    (
                        StatusCode::OK,
                        json!({
                            "access_token": "ya29.REFRESHED-FAST",
                            "expires_in": 7200
                        }),
                    )
                }
            }
        },
        move |rec| {
            let fast_lc = Arc::clone(&fast_lc);
            async move {
                let n = fast_lc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_resp(StatusCode::UNAUTHORIZED, json!({ "error": { "code": 401 } }))
                } else {
                    assert_eq!(
                        rec.headers.get("authorization").and_then(|v| v.to_str().ok()),
                        Some("Bearer ya29.REFRESHED-FAST")
                    );
                    json_resp(StatusCode::OK, load_code_assist_ok())
                }
            }
        },
    )
    .await;

    let dir_fast = tempfile::tempdir().expect("tempdir");
    let clock_now = Arc::new(AtomicU64::new(50_000));
    let clock_c = Arc::clone(&clock_now);
    let store_fast = TokenStore::new(dir_fast.path(), "antigravity")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || clock_c.load(Ordering::SeqCst)));
    let sub_fast = AntigravitySubscription::with_store_and_endpoints(store_fast.clone(), fast_ep);
    let mut in_fast = Cursor::new(b"4/0A-code-fast\n".to_vec());
    let mut out_fast = Vec::new();
    let saved_fast = sub_fast
        .login_headless(&mut in_fast, &mut out_fast)
        .await
        .expect("login");

    assert_eq!(saved_fast.access.expose_secret(), "ya29.REFRESHED-FAST");
    assert_eq!(saved_fast.expires_at_unix, 50_000 + 7200);
    assert_eq!(saved_fast.project_id.as_deref(), Some(canary_project_id()));
    assert_eq!(saved_fast.eligibility.as_deref(), Some("ok"));
    let on_disk = store_fast.status().await.expect("status").expect("some");
    assert_eq!(on_disk, saved_fast);
}

#[tokio::test]
async fn missing_or_empty_reason_code_stores_ineligible_without_verification_wording() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);

    let (ep, _stop) = start_mock_antigravity(
        |_rec| async move {
            (
                StatusCode::OK,
                json!({
                    "access_token": "ya29.INELIG-ACCESS",
                    "refresh_token": "1//INELIG-REF",
                    "expires_in": 3599
                }),
            )
        },
        move |_rec| {
            let mode_c = Arc::clone(&mode_c);
            async move {
                if mode_c.load(Ordering::SeqCst) == 0 {
                    json_resp(
                        StatusCode::OK,
                        json!({
                            "ineligibleTiers": [{
                                "reasonMessage": "Antigravity is not available in your region."
                            }]
                        }),
                    )
                } else {
                    json_resp(
                        StatusCode::OK,
                        json!({
                            "ineligibleTiers": [{
                                "reasonCode": "   ",
                                "reasonMessage": "Account tier unsupported."
                            }]
                        }),
                    )
                }
            }
        },
    )
    .await;

    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep);

    for (idx, expected_msg) in [
        (0, "Antigravity is not available in your region."),
        (1, "Account tier unsupported."),
    ] {
        mode.store(idx, Ordering::SeqCst);
        let mut input = Cursor::new(b"4/0A-code-inelig\n".to_vec());
        let mut out = Vec::new();
        let saved = sub.login_headless(&mut input, &mut out).await.expect("login");
        assert_eq!(saved.eligibility.as_deref(), Some("ineligible"));
        assert!(saved.project_id.is_none());

        let printed = String::from_utf8(out).expect("utf8");
        assert!(printed.contains(expected_msg), "{printed}");
        assert!(!printed.contains("after verifying with Google"), "{printed}");

        let status = describe_subscription_status(&store).await;
        assert!(status.contains("not eligible: ineligible"), "{status}");
        assert!(!status.contains("verification required"), "{status}");
    }
}

#[tokio::test]
async fn usage_empty_response_does_not_overwrite_saved_cache() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(10_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "antigravity")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let mode = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let (ep, _stop) = start_mock_antigravity(
        |_rec| async move { (StatusCode::BAD_REQUEST, json!({})) },
        move |rec| {
            let mode_c = Arc::clone(&mode_c);
            async move {
                assert_eq!(rec.path, "/v1internal:retrieveUserQuotaSummary");
                match mode_c.load(Ordering::SeqCst) {
                    0 => json_resp(StatusCode::OK, sample_quota_summary()),
                    _ => json_resp(StatusCode::OK, json!({ "groups": [] })),
                }
            }
        },
    )
    .await;

    let sub = AntigravitySubscription::with_store_and_endpoints(store.clone(), ep);
    store
        .save_login(OAuthTokenState {
            access: Secret::new("ya29.CANARY-EMPTY"),
            refresh: Secret::new("1//CANARY-EMPTY-REF"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: Some(canary_project_id().to_string()),
            eligibility: Some("ok".to_string()),
        })
        .await
        .expect("save login");

    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert_eq!(rep.windows.len(), 4);
    let saved = store
        .read_usage_cache()
        .await
        .expect("read cache")
        .expect("saved cache");
    assert_eq!(saved.captured_at_unix, 10_000);
    assert_eq!(saved.windows.len(), 4);

    // An empty live reply must NOT overwrite or blank the saved cache.
    now.store(10_500, Ordering::SeqCst);
    mode.store(1, Ordering::SeqCst);
    let rep_empty = sub.usage().await;
    assert_eq!(rep_empty.source, Some(UsageSource::Live));
    assert!(rep_empty.windows.is_empty());

    let after_empty = store
        .read_usage_cache()
        .await
        .expect("read cache after empty")
        .expect("previous cache must remain");
    assert_eq!(after_empty, saved);
}
