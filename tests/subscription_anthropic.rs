//! #028 S1 Step 2: Anthropic PKCE login (loopback + headless) and usage reader against local mocks.

use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use gateway::secret::Secret;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::oauth::{
    BrowserOpener, FolderAccess, OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore,
};
use gateway::subscriptions::{CLAUDE_CLI_USER_AGENT, SubscriptionError, SubscriptionProvider, UsageSource};
use tokio::sync::oneshot;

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
struct MockRec {
    headers: HeaderMap,
    body: serde_json::Value,
}

async fn start_mock_anthropic<FTok, FutTok, FUse, FutUse>(
    on_token: FTok,
    on_usage: FUse,
) -> (AnthropicEndpoints, oneshot::Sender<()>)
where
    FTok: Fn(MockRec) -> FutTok + Send + Sync + Clone + 'static,
    FutTok: std::future::Future<Output = (StatusCode, serde_json::Value)> + Send,
    FUse: Fn(HeaderMap) -> FutUse + Send + Sync + Clone + 'static,
    FutUse: std::future::Future<Output = (StatusCode, serde_json::Value)> + Send,
{
    #[derive(Clone)]
    struct AppSt<FTok, FUse> {
        on_token: FTok,
        on_usage: FUse,
    }

    let st = AppSt { on_token, on_usage };
    let app = Router::new()
        .route(
            "/v1/oauth/token",
            post(
                |State(st): State<AppSt<FTok, FUse>>,
                 headers: HeaderMap,
                 Json(body): Json<serde_json::Value>| async move {
                    let (status, resp) = (st.on_token)(MockRec { headers, body }).await;
                    (status, Json(resp)).into_response()
                },
            ),
        )
        .route(
            "/api/oauth/usage",
            get(
                |State(st): State<AppSt<FTok, FUse>>, headers: HeaderMap| async move {
                    let (status, resp) = (st.on_usage)(headers).await;
                    (status, Json(resp)).into_response()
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

    let ep = AnthropicEndpoints {
        authorize_url: "https://claude.ai/oauth/authorize".to_string(),
        token_url: format!("http://{addr}/v1/oauth/token"),
        usage_url: format!("http://{addr}/api/oauth/usage"),
        headless_redirect_url: "https://platform.claude.com/oauth/code/callback".to_string(),
        loopback_port: 0,
        client_id: "test-client-id".to_string(),
        scopes: "org:create_api_key user:profile".to_string(),
        ..AnthropicEndpoints::default()
    };
    (ep, tx)
}

struct MockBrowser {
    captured_url: Arc<Mutex<Option<String>>>,
    tamper_state: bool,
}

impl BrowserOpener for MockBrowser {
    fn open(&self, url: &str) -> Result<(), String> {
        *self.captured_url.lock().unwrap() = Some(url.to_string());
        let parsed = reqwest::Url::parse(url).expect("valid auth url");
        let params: std::collections::HashMap<String, String> = parsed.query_pairs().into_owned().collect();
        let redirect_uri = params["redirect_uri"].clone();
        let state = if self.tamper_state {
            "tampered-wrong-state".to_string()
        } else {
            params["state"].clone()
        };
        let cb = format!("{redirect_uri}?code=auth-code-123&state={state}");
        tokio::spawn(async move {
            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let _ = client.get(cb).send().await;
        });
        Ok(())
    }
}

#[tokio::test]
async fn loopback_login_succeeds_and_busy_port_falls_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Occupy a port to force fallback from preferred loopback_port.
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blocker");
    let busy_port = blocker.local_addr().expect("addr").port();

    let seen_exchange = Arc::new(Mutex::new(None::<MockRec>));
    let seen_c = Arc::clone(&seen_exchange);
    let (mut ep, _stop) = start_mock_anthropic(
        move |rec| {
            let seen_c = Arc::clone(&seen_c);
            async move {
                *seen_c.lock().unwrap() = Some(rec);
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "access_token": "sk-ant-oat01-LOOPBACK-CANARY",
                        "refresh_token": "sk-ant-ort01-LOOPBACK-REF",
                        "expires_in": 3600
                    }),
                )
            }
        },
        |_h| async move { (StatusCode::OK, serde_json::json!({})) },
    )
    .await;
    ep.loopback_port = busy_port;

    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    let sub = AnthropicSubscription::with_store_and_endpoints(store.clone(), ep)
        .with_login_timeout(Duration::from_secs(5));

    let captured_url = Arc::new(Mutex::new(None));
    let browser = MockBrowser {
        captured_url: Arc::clone(&captured_url),
        tamper_state: false,
    };
    let mut out = Vec::new();
    let saved = sub.login(&browser, &mut out).await.expect("loopback login");
    assert_eq!(saved.access.expose_secret(), "sk-ant-oat01-LOOPBACK-CANARY");
    assert_eq!(saved.refresh.expose_secret(), "sk-ant-ort01-LOOPBACK-REF");

    let auth_url = captured_url.lock().unwrap().clone().expect("auth url");
    let parsed = reqwest::Url::parse(&auth_url).expect("url");
    let q: std::collections::HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    assert_eq!(q.get("code").map(String::as_str), Some("true"));
    assert_eq!(q.get("code_challenge_method").map(String::as_str), Some("S256"));
    assert_ne!(
        q["redirect_uri"],
        format!("http://localhost:{busy_port}/callback"),
        "busy port must fall back to ephemeral port"
    );

    let exchange = seen_exchange.lock().unwrap().clone().expect("exchange");
    assert_eq!(exchange.body["grant_type"], "authorization_code");
    assert_eq!(exchange.body["code"], "auth-code-123");
    assert_eq!(exchange.body["state"], q["state"]);
    assert_ne!(
        exchange.body["code_verifier"].as_str().unwrap(),
        q["state"],
        "state must be independent of verifier"
    );
    assert_eq!(
        exchange.headers.get("user-agent").and_then(|v| v.to_str().ok()),
        Some(CLAUDE_CLI_USER_AGENT)
    );

    let printed = String::from_utf8(out).expect("utf8");
    assert!(printed.contains(&auth_url));
    assert!(!printed.contains("sk-ant-oat01-LOOPBACK-CANARY"));
    drop(blocker);
}

#[tokio::test]
async fn loopback_wrong_state_is_refused_and_writes_no_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (ep, _stop) = start_mock_anthropic(
        |_rec| async move { panic!("token endpoint must not be called on state mismatch") },
        |_h| async move { (StatusCode::OK, serde_json::json!({})) },
    )
    .await;

    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    let sub = AnthropicSubscription::with_store_and_endpoints(store.clone(), ep)
        .with_login_timeout(Duration::from_secs(5));

    let browser = MockBrowser {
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
async fn headless_paste_code_hash_state_and_bare_code_and_bad_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let exchanges = Arc::new(AtomicUsize::new(0));
    let ex_c = Arc::clone(&exchanges);
    let (ep, _stop) = start_mock_anthropic(
        move |rec| {
            let ex_c = Arc::clone(&ex_c);
            async move {
                let n = ex_c.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(
                    rec.body["redirect_uri"],
                    "https://platform.claude.com/oauth/code/callback"
                );
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "access_token": format!("sk-ant-oat01-HEADLESS-{n}"),
                        "refresh_token": format!("sk-ant-ort01-HEADLESS-{n}"),
                        "expires_in": 3600
                    }),
                )
            }
        },
        |_h| async move { (StatusCode::OK, serde_json::json!({})) },
    )
    .await;

    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    let sub = AnthropicSubscription::with_store_and_endpoints(store.clone(), ep);

    // Custom BufRead that extracts `state` from the URL printed to stdout and feeds `code#state`!
    struct AutoPasteReader {
        printed: Arc<Mutex<Vec<u8>>>,
        mode: PasteMode,
        done: bool,
    }
    enum PasteMode {
        CodeHashState,
        BareCode,
        WrongState,
    }
    impl std::io::Read for AutoPasteReader {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Ok(0)
        }
    }
    impl std::io::BufRead for AutoPasteReader {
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
                PasteMode::CodeHashState => format!("pasted-code-1#{state}\n"),
                PasteMode::BareCode => "bare-code-2\n".to_string(),
                PasteMode::WrongState => "pasted-code-3#wrong-state\n".to_string(),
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

    // 1. code#state accepted
    let buf1 = Arc::new(Mutex::new(Vec::new()));
    let mut r1 = AutoPasteReader {
        printed: Arc::clone(&buf1),
        mode: PasteMode::CodeHashState,
        done: false,
    };
    let mut w1 = SharedWriter(buf1);
    let st1 = sub.login_headless(&mut r1, &mut w1).await.expect("code#state");
    assert_eq!(st1.access.expose_secret(), "sk-ant-oat01-HEADLESS-1");

    // 2. bare code accepted
    let buf2 = Arc::new(Mutex::new(Vec::new()));
    let mut r2 = AutoPasteReader {
        printed: Arc::clone(&buf2),
        mode: PasteMode::BareCode,
        done: false,
    };
    let mut w2 = SharedWriter(buf2);
    let st2 = sub.login_headless(&mut r2, &mut w2).await.expect("bare code");
    assert_eq!(st2.access.expose_secret(), "sk-ant-oat01-HEADLESS-2");

    // 3. code#wrong-state refused
    let buf3 = Arc::new(Mutex::new(Vec::new()));
    let mut r3 = AutoPasteReader {
        printed: Arc::clone(&buf3),
        mode: PasteMode::WrongState,
        done: false,
    };
    let mut w3 = SharedWriter(buf3);
    let err = sub
        .login_headless(&mut r3, &mut w3)
        .await
        .expect_err("wrong pasted state must fail");
    assert!(matches!(err, SubscriptionError::StateMismatch));

    // Also test empty paste directly.
    let mut empty_in = Cursor::new(b"\n");
    let mut out = Vec::new();
    let err = sub
        .login_headless(&mut empty_in, &mut out)
        .await
        .expect_err("empty paste");
    assert!(matches!(err, SubscriptionError::MissingCode));
}

#[tokio::test]
async fn usage_200_429_with_and_without_cache_and_invalid_grant() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(10_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let mode = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let (ep, _stop) = start_mock_anthropic(
        move |_rec| async move {
            (
                StatusCode::BAD_REQUEST,
                serde_json::json!({
                    "error": "invalid_grant",
                    "error_description": "Refresh token not found or invalid"
                }),
            )
        },
        move |headers| {
            let mode_c = Arc::clone(&mode_c);
            async move {
                assert_eq!(
                    headers.get("anthropic-beta").and_then(|v| v.to_str().ok()),
                    Some("oauth-2025-04-20")
                );
                assert_eq!(
                    headers.get("user-agent").and_then(|v| v.to_str().ok()),
                    Some(CLAUDE_CLI_USER_AGENT)
                );
                assert_eq!(headers.get("x-app").and_then(|v| v.to_str().ok()), Some("cli"));
                assert_eq!(
                    headers.get("authorization").and_then(|v| v.to_str().ok()),
                    Some("Bearer sk-ant-oat01-USAGE")
                );

                match mode_c.load(Ordering::SeqCst) {
                    0 => (
                        StatusCode::OK,
                        serde_json::json!({
                            "five_hour": { "utilization": 15.0, "resets_at": "2026-12-12T06:00:00Z" },
                            "seven_day": { "utilization": 89.0, "resets_at": "2026-12-18T11:00:00Z" },
                            "seven_day_sonnet": null
                        }),
                    ),
                    _ => (
                        StatusCode::TOO_MANY_REQUESTS,
                        serde_json::json!({ "error": { "type": "rate_limit_error" } }),
                    ),
                }
            }
        },
    )
    .await;

    let sub = AnthropicSubscription::with_store_and_endpoints(store.clone(), ep);

    // Not logged in -> note explains how to log in.
    let rep = sub.usage().await;
    assert!(rep.windows.is_empty());
    assert!(
        rep.note
            .as_deref()
            .unwrap_or("")
            .contains("gateway sub login anthropic"),
        "{rep:?}"
    );

    // Save valid login -> usage 200 returns live windows.
    store
        .save_login(OAuthTokenState {
            access: Secret::new("sk-ant-oat01-USAGE"),
            refresh: Secret::new("sk-ant-ort01-USAGE"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save");

    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert_eq!(rep.windows.len(), 2);
    assert_eq!(rep.windows[0].label, "5h");
    assert_eq!(rep.windows[0].used_percent, 15.0);
    assert_eq!(rep.windows[0].remaining_percent, 85.0);
    assert_eq!(rep.windows[1].label, "7d");
    assert_eq!(rep.windows[1].used_percent, 89.0);
    assert_eq!(rep.windows[1].remaining_percent, 11.0);

    // Usage 429 with no cached file -> says no cached usage data.
    store.delete_usage_cache().await.expect("clear usage cache");
    mode.store(1, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert_eq!(rep.source, None);
    assert!(rep.windows.is_empty());
    assert!(
        rep.note.as_deref().unwrap_or("").contains("no cached usage data"),
        "{rep:?}"
    );

    // Seed <name>.usage.json (captured 125 seconds ago -> 2m ago) -> usage 429 falls back to cache!
    let snap = RateLimitSnapshot {
        captured_at_unix: 10_000 - 125,
        five_hour: Some(RateLimitWindowSnapshot {
            used_percent: 22.5,
            status: Some("allowed".to_string()),
            reset_at_unix: Some(1794920400),
        }),
        seven_day: Some(RateLimitWindowSnapshot {
            used_percent: 88.0,
            status: Some("allowed_warning".to_string()),
            reset_at_unix: Some(1794999600),
        }),
        status: Some("allowed_warning".to_string()),
        reset_at_unix: Some(1794999600),
        windows: Vec::new(),
    };
    fs::write(store.usage_path(), serde_json::to_vec(&snap).expect("json")).expect("seed usage.json");

    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::CachedAt(10_000 - 125)));
    assert_eq!(rep.windows.len(), 2);
    assert_eq!(rep.windows[0].used_percent, 22.5);
    assert_eq!(rep.windows[1].used_percent, 88.0);
    assert!(rep.note.as_deref().unwrap_or("").contains("2m ago"), "{rep:?}");

    // Expired token whose refresh fails with invalid_grant -> usage reports logged out.
    now.store(20_500, Ordering::SeqCst);
    let rep = sub.usage().await;
    assert!(rep.windows.is_empty());
    assert!(
        rep.note
            .as_deref()
            .unwrap_or("")
            .contains("logged out: run `gateway sub login anthropic`"),
        "{rep:?}"
    );
}

#[tokio::test]
async fn loopback_login_bounds_server_shutdown_when_extra_tcp_socket_stays_open() {
    use std::io::Write as _;
    use std::net::TcpStream;

    struct PreconnectBrowser {
        held_socket: Arc<Mutex<Option<TcpStream>>>,
    }
    impl BrowserOpener for PreconnectBrowser {
        fn open(&self, url: &str) -> Result<(), String> {
            let parsed = reqwest::Url::parse(url).expect("url");
            let params: std::collections::HashMap<String, String> =
                parsed.query_pairs().into_owned().collect();
            let redirect_uri = params["redirect_uri"].clone();
            let state = params["state"].clone();
            let port = reqwest::Url::parse(&redirect_uri)
                .expect("redir")
                .port()
                .expect("port");

            let mut sock = TcpStream::connect(("127.0.0.1", port)).expect("connect loopback");
            let _ = sock.write_all(b"GET / HTTP/1.1\r\n");
            let _ = sock.flush();
            *self.held_socket.lock().unwrap() = Some(sock);

            let cb = format!("{redirect_uri}?code=valid-code-123&state={state}");
            tokio::spawn(async move {
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                let _ = client.get(cb).send().await;
            });
            Ok(())
        }
    }

    let (ep, _stop) = start_mock_anthropic(
        |_rec| async move {
            (
                StatusCode::OK,
                serde_json::json!({
                    "access_token": "sk-ant-oat01-PRECONNECT",
                    "refresh_token": "sk-ant-ort01-PRECONNECT",
                    "expires_in": 3600
                }),
            )
        },
        |_h| async move { (StatusCode::OK, serde_json::json!({})) },
    )
    .await;

    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    let sub =
        AnthropicSubscription::with_store_and_endpoints(store, ep).with_login_timeout(Duration::from_secs(5));

    let held = Arc::new(Mutex::new(None));
    let browser = PreconnectBrowser {
        held_socket: Arc::clone(&held),
    };
    let mut out = Vec::new();
    let res = tokio::time::timeout(Duration::from_secs(4), sub.login(&browser, &mut out)).await;
    drop(held.lock().unwrap().take());

    let saved = res
        .expect("loopback login must not hang on open extra TCP socket")
        .expect("login ok");
    assert_eq!(saved.access.expose_secret(), "sk-ant-oat01-PRECONNECT");
}

#[tokio::test]
async fn usage_http_timeout_bounds_headers_and_body_together() {
    let app = Router::new().route(
        "/api/oauth/usage",
        get(|| async {
            tokio::time::sleep(Duration::from_millis(140)).await;
            let stream = futures::stream::once(async move {
                tokio::time::sleep(Duration::from_millis(140)).await;
                Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from_static(
                    br#"{"five_hour":{"utilization":10.0}}"#,
                ))
            });
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(axum::body::Body::from_stream(stream))
                .unwrap()
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_stop, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(10_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));
    store
        .save_login(OAuthTokenState {
            access: Secret::new("sk-ant-oat01-SLOWUSE"),
            refresh: Secret::new("sk-ant-ort01-SLOWUSE"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save");

    let ep = AnthropicEndpoints {
        usage_url: format!("http://{addr}/api/oauth/usage"),
        ..AnthropicEndpoints::default()
    };
    let sub = AnthropicSubscription::with_store_and_endpoints(store, ep)
        .with_usage_http_timeout(Duration::from_millis(200));

    let rep = sub.usage().await;
    assert!(rep.windows.is_empty());
    assert!(rep.note.as_deref().unwrap_or("").contains("timed out"), "{rep:?}");
}

#[tokio::test]
async fn usage_saves_live_windows_and_never_overwrites_cache_with_empty_list() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(10_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let mode = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let (ep, _stop) = start_mock_anthropic(
        |_rec| async move { (StatusCode::BAD_REQUEST, serde_json::json!({})) },
        move |_headers| {
            let mode_c = Arc::clone(&mode_c);
            async move {
                match mode_c.load(Ordering::SeqCst) {
                    0 => (
                        StatusCode::OK,
                        serde_json::json!({
                            "five_hour": { "utilization": 15.0, "resets_at": "2026-12-12T06:00:00Z" },
                            "seven_day": { "utilization": 89.0, "resets_at": "2026-12-18T11:00:00Z" },
                            "seven_day_sonnet": { "utilization": 42.0, "resets_at": "2026-12-19T00:00:00Z" }
                        }),
                    ),
                    _ => (StatusCode::OK, serde_json::json!({})),
                }
            }
        },
    )
    .await;

    let sub = AnthropicSubscription::with_store_and_endpoints(store.clone(), ep);
    store
        .save_login(OAuthTokenState {
            access: Secret::new("sk-ant-oat01-SAVE"),
            refresh: Secret::new("sk-ant-ort01-SAVE"),
            expires_at_unix: 20_000,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save login");

    let rep = sub.usage().await;
    assert_eq!(rep.source, Some(UsageSource::Live));
    assert_eq!(rep.windows.len(), 3);

    let saved = store
        .read_usage_cache()
        .await
        .expect("read cache")
        .expect("usage cache must be saved on live Anthropic usage()");
    assert_eq!(saved.captured_at_unix, 10_000);
    assert_eq!(saved.windows.len(), 3);
    assert_eq!(
        saved.windows.iter().map(|w| w.label.as_str()).collect::<Vec<_>>(),
        vec!["5h", "7d", "7d_sonnet"]
    );
    let five = saved.five_hour.as_ref().expect("five_hour saved");
    assert_eq!(five.used_percent, 15.0);
    assert_eq!(
        five.reset_at_unix
            .map(gateway::subscriptions::format_unix_rfc3339),
        Some("2026-12-12T06:00:00Z".to_string())
    );
    let seven = saved.seven_day.as_ref().expect("seven_day saved");
    assert_eq!(seven.used_percent, 89.0);
    assert_eq!(
        seven
            .reset_at_unix
            .map(gateway::subscriptions::format_unix_rfc3339),
        Some("2026-12-18T11:00:00Z".to_string())
    );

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
