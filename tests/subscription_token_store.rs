//! #028 S1: `TokenStore`, cross-process file locking, single-flight refresh, and folder access.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use gateway::secret::Secret;
use gateway::subscriptions::SubscriptionError;
use gateway::subscriptions::oauth::{
    BrowserOpener, FolderAccess, MAX_HEADLESS_PASTE_BYTES, OAuthBodyStyle, OAuthLoginConfig,
    OAuthRefreshConfig, OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, SystemFolderAccess,
    TokenStore, parse_headless_paste, run_headless_login, run_loopback_login,
};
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

struct FailingAccess;

impl FolderAccess for FailingAccess {
    fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
        Err("simulated icacls failure".to_string())
    }
    fn restrict_file(&self, _file: &Path) -> Result<(), String> {
        Err("simulated file acl failure".to_string())
    }
}

async fn start_mock_token_server<F, Fut>(handler: F) -> (String, oneshot::Sender<()>)
where
    F: Fn(serde_json::Value) -> Fut + Send + Sync + Clone + 'static,
    Fut: std::future::Future<Output = (StatusCode, serde_json::Value)> + Send,
{
    let app = Router::new()
        .route(
            "/v1/oauth/token",
            post(
                |State(h): State<F>, Json(body): Json<serde_json::Value>| async move {
                    let (status, resp) = h(body).await;
                    (status, Json(resp)).into_response()
                },
            ),
        )
        .with_state(handler);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock");
    let addr = listener.local_addr().expect("local addr");
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}/v1/oauth/token"), tx)
}

fn sample_state(access: &str, refresh: &str, expires_at_unix: u64) -> OAuthTokenState {
    OAuthTokenState {
        access: Secret::new(access),
        refresh: Secret::new(refresh),
        expires_at_unix,
        account_label: Some("canary-user@example.com".to_string()),
        project_id: None,
        eligibility: None,
    }
}

fn claude_refresh_cfg(token_url: String) -> OAuthRefreshConfig {
    OAuthRefreshConfig {
        token_url,
        client_id: "test-client".to_string(),
        client_secret: None,
        body_style: OAuthBodyStyle::Json,
        user_agent: Some("claude-cli/2.1.280".to_string()),
        rotating_refresh: true,
    }
}

#[tokio::test]
async fn atomic_save_load_usage_cleanup_and_tmp_sweep() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));

    assert!(store.status().await.expect("status").is_none());

    // Seed a leftover temp file and a usage cache file.
    fs::create_dir_all(store.subscriptions_dir()).expect("mkdir");
    let leftover = store.subscriptions_dir().join("anthropic.deadbeef.tmp");
    fs::write(&leftover, b"partial").expect("write tmp");
    let usage = RateLimitSnapshot {
        captured_at_unix: 1000,
        five_hour: Some(RateLimitWindowSnapshot {
            used_percent: 12.0,
            status: Some("allowed".to_string()),
            reset_at_unix: Some(2000),
        }),
        seven_day: None,
        status: None,
        reset_at_unix: None,
        windows: Vec::new(),
    };
    fs::write(
        store.usage_path(),
        serde_json::to_vec(&usage).expect("serialize usage"),
    )
    .expect("write usage");
    assert!(store.read_usage_cache().await.expect("read usage").is_some());

    // save_login writes token, sweeps leftover *.tmp, and deletes <name>.usage.json.
    let st = sample_state("sk-ant-oat01-INITIAL", "sk-ant-ort01-INITREF", 10_000);
    store.save_login(st.clone()).await.expect("save_login");
    assert!(!leftover.exists(), "leftover tmp should be swept");
    assert!(!store.usage_path().exists(), "login removes usage cache");
    assert_eq!(store.status().await.expect("status"), Some(st));

    // Re-seed usage cache and logout -> removes both token and usage files.
    fs::write(
        store.usage_path(),
        serde_json::to_vec(&usage).expect("serialize usage"),
    )
    .expect("write usage");
    assert!(store.logout().await.expect("logout"));
    assert!(!store.token_path().exists());
    assert!(!store.usage_path().exists());
    assert!(!store.logout().await.expect("second logout"));
}

#[tokio::test]
async fn expiry_threshold_refresh_and_missing_refresh_token_keeps_old_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(1_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let (token_url, _stop) = start_mock_token_server(move |body| {
        let calls_c = Arc::clone(&calls_c);
        async move {
            let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(body["grant_type"], "refresh_token");
            if n == 1 {
                // Omit refresh_token on first refresh -> keeps old refresh token.
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "access_token": "sk-ant-oat01-ROT1",
                        "expires_in": 3600
                    }),
                )
            } else {
                // Verify old refresh token was preserved!
                assert_eq!(body["refresh_token"], "sk-ant-ort01-ORIG");
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "access_token": "sk-ant-oat01-ROT2",
                        "refresh_token": "sk-ant-ort01-NEWREF",
                        "expires_in": 3600
                    }),
                )
            }
        }
    })
    .await;

    let cfg = claude_refresh_cfg(token_url);

    // Outside 5-minute threshold (now=1000, expires=1301 -> 301s left): no refresh.
    store
        .save_login(sample_state("sk-ant-oat01-ORIG", "sk-ant-ort01-ORIG", 1301))
        .await
        .expect("save");
    let tok = store.get_valid_access_token(&cfg).await.expect("valid");
    assert_eq!(tok.expose_secret(), "sk-ant-oat01-ORIG");
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // At 5-minute threshold (now=1001, expires=1301 -> 300s left): refreshes!
    now.store(1001, Ordering::SeqCst);
    let tok = store.get_valid_access_token(&cfg).await.expect("refresh 1");
    assert_eq!(tok.expose_secret(), "sk-ant-oat01-ROT1");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let saved = store.status().await.expect("status").expect("some");
    assert_eq!(saved.refresh.expose_secret(), "sk-ant-ort01-ORIG");

    // Advance past expiry -> refreshes again and rotates refresh_token.
    now.store(5000, Ordering::SeqCst);
    let tok = store.get_valid_access_token(&cfg).await.expect("refresh 2");
    assert_eq!(tok.expose_secret(), "sk-ant-oat01-ROT2");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let saved = store.status().await.expect("status").expect("some");
    assert_eq!(saved.refresh.expose_secret(), "sk-ant-ort01-NEWREF");
}

#[tokio::test]
async fn single_flight_two_stores_and_n_parallel_callers_give_one_refresh() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(2_000));
    let now_c = Arc::clone(&now);
    let make_store = || {
        let now_c = Arc::clone(&now_c);
        TokenStore::new_with_isolated_in_process_lock(dir.path(), "anthropic")
            .with_folder_access(Arc::new(NoopAccess))
            .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)))
    };

    let store_a = make_store();
    let store_b = make_store();
    store_a
        .save_login(sample_state("sk-ant-oat01-OLD", "sk-ant-ort01-OLD", 2_100))
        .await
        .expect("save");

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let (token_url, _stop) = start_mock_token_server(move |_body| {
        let calls_c = Arc::clone(&calls_c);
        async move {
            calls_c.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(80)).await;
            (
                StatusCode::OK,
                serde_json::json!({
                    "access_token": "sk-ant-oat01-FRESH",
                    "refresh_token": "sk-ant-ort01-FRESH",
                    "expires_in": 3600
                }),
            )
        }
    })
    .await;

    let cfg = claude_refresh_cfg(token_url);

    let mut handles = Vec::new();
    for i in 0..8 {
        let st = if i % 2 == 0 {
            store_a.clone()
        } else {
            store_b.clone()
        };
        let cfg = cfg.clone();
        handles.push(tokio::spawn(async move { st.get_valid_access_token(&cfg).await }));
    }

    for h in handles {
        let tok = h.await.expect("join").expect("token");
        assert_eq!(tok.expose_secret(), "sk-ant-oat01-FRESH");
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "only one refresh HTTP call must run"
    );

    // Also verify refresh_after_401 deduplicates concurrent 401 callers.
    let calls2 = Arc::new(AtomicUsize::new(0));
    let calls2_c = Arc::clone(&calls2);
    let (token_url2, _stop2) = start_mock_token_server(move |_body| {
        let calls2_c = Arc::clone(&calls2_c);
        async move {
            calls2_c.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            (
                StatusCode::OK,
                serde_json::json!({
                    "access_token": "sk-ant-oat01-FRESH2",
                    "refresh_token": "sk-ant-ort01-FRESH2",
                    "expires_in": 3600
                }),
            )
        }
    })
    .await;
    let cfg2 = claude_refresh_cfg(token_url2);
    let rejected = Secret::new("sk-ant-oat01-FRESH");
    let (r1, r2) = tokio::join!(
        store_a.refresh_after_401(&rejected, &cfg2),
        store_b.refresh_after_401(&rejected, &cfg2)
    );
    assert_eq!(r1.expect("r1").expose_secret(), "sk-ant-oat01-FRESH2");
    assert_eq!(r2.expect("r2").expose_secret(), "sk-ant-oat01-FRESH2");
    assert_eq!(calls2.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dropped_caller_still_persists_rotated_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(5_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    store
        .save_login(sample_state("sk-ant-oat01-OLD", "sk-ant-ort01-OLD", 5_100))
        .await
        .expect("save");

    let hit = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hit_c = Arc::clone(&hit);
    let release_c = Arc::clone(&release);

    let (token_url, _stop) = start_mock_token_server(move |_body| {
        let hit_c = Arc::clone(&hit_c);
        let release_c = Arc::clone(&release_c);
        async move {
            hit_c.notify_one();
            release_c.notified().await;
            (
                StatusCode::OK,
                serde_json::json!({
                    "access_token": "sk-ant-oat01-SURVIVED",
                    "refresh_token": "sk-ant-ort01-SURVIVED",
                    "expires_in": 3600
                }),
            )
        }
    })
    .await;

    let cfg = claude_refresh_cfg(token_url);

    {
        let fut = store.get_valid_access_token(&cfg);
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("should not finish before release"),
            _ = hit.notified() => {}
        }
        // Dropping `fut` here simulates client disconnect / deadline cancellation.
    }

    release.notify_one();

    // Waiting on the store now acquires the lock after the spawned refresh completes.
    let tok = store
        .get_valid_access_token(&cfg)
        .await
        .expect("token persisted after dropped caller");
    assert_eq!(tok.expose_secret(), "sk-ant-oat01-SURVIVED");
    let disk = store.status().await.expect("status").expect("present");
    assert_eq!(disk.refresh.expose_secret(), "sk-ant-ort01-SURVIVED");
}

#[tokio::test]
async fn logout_during_refresh_leaves_no_token_file_and_new_login_is_picked_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(5_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    store
        .save_login(sample_state("sk-ant-oat01-OLD", "sk-ant-ort01-OLD", 5_100))
        .await
        .expect("save");

    let hit = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hit_c = Arc::clone(&hit);
    let release_c = Arc::clone(&release);

    let (token_url, _stop) = start_mock_token_server(move |_body| {
        let hit_c = Arc::clone(&hit_c);
        let release_c = Arc::clone(&release_c);
        async move {
            hit_c.notify_one();
            release_c.notified().await;
            (
                StatusCode::OK,
                serde_json::json!({
                    "access_token": "sk-ant-oat01-SHOULD_BE_DELETED",
                    "refresh_token": "sk-ant-ort01-SHOULD_BE_DELETED",
                    "expires_in": 3600
                }),
            )
        }
    })
    .await;

    let cfg = claude_refresh_cfg(token_url);

    let refresh_task = tokio::spawn({
        let store = store.clone();
        let cfg = cfg.clone();
        async move { store.get_valid_access_token(&cfg).await }
    });

    hit.notified().await;
    let logout_task = tokio::spawn({
        let store = store.clone();
        async move { store.logout().await }
    });

    // Give logout_task a moment to queue on the lock, then let refresh complete.
    tokio::time::sleep(Duration::from_millis(30)).await;
    release.notify_one();

    let _ = refresh_task.await.expect("refresh join");
    let existed = logout_task.await.expect("logout join").expect("logout ok");
    assert!(existed);
    assert!(
        !store.token_path().exists(),
        "logout during refresh must leave no token file"
    );

    // Subsequent get_valid_access_token returns NotLoggedIn, and a new login is picked up immediately.
    let err = store.get_valid_access_token(&cfg).await.expect_err("logged out");
    assert!(matches!(err, SubscriptionError::NotLoggedIn { .. }));

    store
        .save_login(sample_state(
            "sk-ant-oat01-NEWLOGIN",
            "sk-ant-ort01-NEWLOGIN",
            9_000,
        ))
        .await
        .expect("new login");
    let tok = store.get_valid_access_token(&cfg).await.expect("new token");
    assert_eq!(tok.expose_secret(), "sk-ant-oat01-NEWLOGIN");
}

#[tokio::test]
async fn held_lock_gives_bounded_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_lock_timeout(Duration::from_millis(120));

    fs::create_dir_all(store.subscriptions_dir()).expect("mkdir");
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(store.lock_path())
        .expect("open lock");
    lock_file.try_lock().expect("hold external OS lock");

    let started = std::time::Instant::now();
    let err = store
        .save_login(sample_state("sk-ant-oat01-X", "sk-ant-ort01-Y", 9_000))
        .await
        .expect_err("must time out on held lock");
    let elapsed = started.elapsed();

    assert!(matches!(err, SubscriptionError::LockTimeout { .. }), "{err:?}");
    assert!(elapsed >= Duration::from_millis(100), "elapsed={elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(2),
        "must be bounded, elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn failing_folder_access_writes_no_token() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(FailingAccess));

    let err = store
        .save_login(sample_state("sk-ant-oat01-CANARY", "sk-ant-ort01-CANARY", 9_000))
        .await
        .expect_err("must fail closed");
    assert!(matches!(err, SubscriptionError::FolderAccess(_)));
    assert!(
        !store.token_path().exists(),
        "no token file may be written when icacls/chmod fails"
    );
}

#[tokio::test]
async fn system_folder_access_works_on_temp_dir() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(SystemFolderAccess));
    store
        .save_login(sample_state(
            "sk-ant-oat01-REALACL",
            "sk-ant-ort01-REALACL",
            9_000,
        ))
        .await
        .expect("real folder access check succeeds");
    assert!(store.token_path().exists());
}

#[tokio::test]
async fn invalid_grant_leaves_file_and_no_canary_leaks_in_debug_display_or_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let now = Arc::new(AtomicU64::new(5_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let canary_access = "sk-ant-oat01-CANARYACCESSSECRET999";
    let canary_refresh = "sk-ant-ort01-CANARYREFRESHSECRET888";
    let state = sample_state(canary_access, canary_refresh, 5_100);
    let debug_state = format!("{state:?}");
    assert!(!debug_state.contains(canary_access), "{debug_state}");
    assert!(!debug_state.contains(canary_refresh), "{debug_state}");
    assert!(!debug_state.contains("canary-user@example.com"), "{debug_state}");

    store.save_login(state).await.expect("save");

    let (token_url, _stop) = start_mock_token_server(move |_body| async move {
        (
            StatusCode::BAD_REQUEST,
            serde_json::json!({
                "error": "invalid_grant",
                "error_description": "Refresh token not found or invalid"
            }),
        )
    })
    .await;

    let cfg = claude_refresh_cfg(token_url);

    let err = store
        .get_valid_access_token(&cfg)
        .await
        .expect_err("invalid_grant must fail");
    let msg = format!("{err}");
    let dbg = format!("{err:?}");
    assert!(msg.contains("gateway sub login anthropic"), "{msg}");
    assert!(!msg.contains(canary_access) && !msg.contains(canary_refresh));
    assert!(!dbg.contains(canary_access) && !dbg.contains(canary_refresh));
    assert!(
        store.token_path().exists(),
        "invalid_grant leaves token file for logout to remove"
    );
}

#[tokio::test]
async fn cancelled_save_login_keeps_locks_until_blocking_work_ends() {
    struct BarrierAccess {
        entered: Arc<Notify>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl FolderAccess for BarrierAccess {
        fn restrict_dir(&self, _dir: &Path) -> Result<(), String> {
            self.entered.notify_one();
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            Ok(())
        }
        fn restrict_file(&self, _file: &Path) -> Result<(), String> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let entered = Arc::new(Notify::new());
    let (rel_tx, rel_rx) = std::sync::mpsc::channel();
    let access = Arc::new(BarrierAccess {
        entered: Arc::clone(&entered),
        release: std::sync::Mutex::new(Some(rel_rx)),
    });
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(access);

    {
        let fut = store.save_login(sample_state(
            "sk-ant-oat01-RESURRECT",
            "sk-ant-ort01-RESURRECT",
            9_000,
        ));
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("save_login finished before barrier released"),
            _ = entered.notified() => {}
        }
    }

    let logout_store = store.clone();
    let logout_handle = tokio::spawn(async move { logout_store.logout().await });

    tokio::time::sleep(Duration::from_millis(120)).await;
    let finished_early = logout_handle.is_finished();

    let _ = rel_tx.send(());
    let existed = logout_handle.await.expect("logout join").expect("logout ok");
    tokio::time::sleep(Duration::from_millis(80)).await;

    assert!(
        !finished_early,
        "logout acquired the lock before cancelled save_login finished writing"
    );
    assert!(
        existed,
        "save_login should have completed its write before logout ran"
    );
    assert!(
        !store.token_path().exists(),
        "cancelled save_login must not resurrect token after logout"
    );
}

#[tokio::test]
async fn refresh_http_timeout_bounds_headers_and_body_together() {
    let app = Router::new().route(
        "/v1/oauth/token",
        post(|| async {
            tokio::time::sleep(Duration::from_millis(140)).await;
            let stream = futures::stream::once(async move {
                tokio::time::sleep(Duration::from_millis(140)).await;
                Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from_static(
                    br#"{"access_token":"sk-ant-oat01-SLOW","refresh_token":"sk-ant-ort01-SLOW","expires_in":3600}"#,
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
    let now = Arc::new(AtomicU64::new(5_000));
    let now_c = Arc::clone(&now);
    let store = TokenStore::new(dir.path(), "anthropic")
        .with_folder_access(Arc::new(NoopAccess))
        .with_refresh_http_timeout(Duration::from_millis(200))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    store
        .save_login(sample_state("sk-ant-oat01-OLD", "sk-ant-ort01-OLD", 5_100))
        .await
        .expect("save");

    let cfg = claude_refresh_cfg(format!("http://{addr}/v1/oauth/token"));

    let err = store
        .get_valid_access_token(&cfg)
        .await
        .expect_err("combined headers+body time exceeds 200ms budget");
    assert!(matches!(err, SubscriptionError::Http { .. }), "{err:?}");
}

fn parse_form_body(bytes: &[u8]) -> HashMap<String, String> {
    let raw = std::str::from_utf8(bytes).expect("utf8 form body");
    let url = reqwest::Url::parse(&format!("http://localhost/?{raw}")).expect("parse form query");
    url.query_pairs().into_owned().collect()
}

#[tokio::test]
async fn form_body_refresh_with_client_secret_and_non_rotating_refresh_keeps_stored_token() {
    #[derive(Clone)]
    struct RecordedReq {
        content_type: Option<String>,
        accept: Option<String>,
        user_agent: Option<String>,
        form: HashMap<String, String>,
    }

    let seen = Arc::new(Mutex::new(Vec::<RecordedReq>::new()));
    let seen_c = Arc::clone(&seen);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);

    let app = Router::new().route(
        "/token",
        post(move |headers: HeaderMap, body: Bytes| {
            let seen_c = Arc::clone(&seen_c);
            let calls_c = Arc::clone(&calls_c);
            async move {
                let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
                let rec = RecordedReq {
                    content_type: headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string),
                    accept: headers
                        .get("accept")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string),
                    user_agent: headers
                        .get("user-agent")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string),
                    form: parse_form_body(&body),
                };
                seen_c.lock().unwrap().push(rec);

                if n == 1 {
                    (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "access_token": "ya29.CANARY-FORM-ACCESS-1",
                            "expires_in": 3599,
                            "token_type": "Bearer"
                        })),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "access_token": "ya29.CANARY-FORM-ACCESS-2",
                            "refresh_token": "1//SHOULD-NOT-OVERWRITE",
                            "expires_in": 3599,
                            "token_type": "Bearer"
                        })),
                    )
                }
            }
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
    let store = TokenStore::new(dir.path(), "antigravity")
        .with_folder_access(Arc::new(NoopAccess))
        .with_clock(Arc::new(move || now_c.load(Ordering::SeqCst)));

    let initial = OAuthTokenState {
        access: Secret::new("ya29.CANARY-INITIAL-ACCESS"),
        refresh: Secret::new("1//CANARY-STORED-REFRESH"),
        expires_at_unix: 10_100,
        account_label: Some("canary-user@example.com".to_string()),
        project_id: Some("aico-canary-project-9999".to_string()),
        eligibility: Some("ok".to_string()),
    };
    store.save_login(initial).await.expect("save");

    let mut cfg = OAuthRefreshConfig {
        token_url: format!("http://{addr}/token"),
        client_id: "canary-google-client-id".to_string(),
        client_secret: Some(Secret::new("GOCSPX-canary-client-secret")),
        body_style: OAuthBodyStyle::Form,
        user_agent: Some("antigravity/cli/1.4.0-test".to_string()),
        rotating_refresh: false,
    };

    // Debug output must redact client_id and client_secret.
    let cfg_dbg = format!("{cfg:?}");
    assert!(!cfg_dbg.contains("canary-google-client-id"), "{cfg_dbg}");
    assert!(!cfg_dbg.contains("GOCSPX-canary-client-secret"), "{cfg_dbg}");

    // 1. Refresh with no refresh_token in response -> keeps stored refresh token and optional fields.
    let tok1 = store.get_valid_access_token(&cfg).await.expect("refresh 1");
    assert_eq!(tok1.expose_secret(), "ya29.CANARY-FORM-ACCESS-1");
    let saved1 = store.status().await.expect("status").expect("present");
    assert_eq!(saved1.refresh.expose_secret(), "1//CANARY-STORED-REFRESH");
    assert_eq!(saved1.project_id.as_deref(), Some("aico-canary-project-9999"));
    assert_eq!(saved1.eligibility.as_deref(), Some("ok"));

    // 2. Second refresh with user_agent: None and rotating_refresh: false -> keeps stored refresh token even if response includes one.
    now.store(20_000, Ordering::SeqCst);
    cfg.user_agent = None;
    let tok2 = store.get_valid_access_token(&cfg).await.expect("refresh 2");
    assert_eq!(tok2.expose_secret(), "ya29.CANARY-FORM-ACCESS-2");
    let saved2 = store.status().await.expect("status").expect("present");
    assert_eq!(saved2.refresh.expose_secret(), "1//CANARY-STORED-REFRESH");

    let recorded = seen.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0].content_type.as_deref(),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(recorded[0].accept.as_deref(), Some("application/json"));
    assert_eq!(
        recorded[0].user_agent.as_deref(),
        Some("antigravity/cli/1.4.0-test")
    );
    assert_eq!(
        recorded[0].form.get("grant_type").map(String::as_str),
        Some("refresh_token")
    );
    assert_eq!(
        recorded[0].form.get("client_id").map(String::as_str),
        Some("canary-google-client-id")
    );
    assert_eq!(
        recorded[0].form.get("client_secret").map(String::as_str),
        Some("GOCSPX-canary-client-secret")
    );
    assert_eq!(
        recorded[0].form.get("refresh_token").map(String::as_str),
        Some("1//CANARY-STORED-REFRESH")
    );
    assert!(
        recorded[1].user_agent.is_none(),
        "user_agent: None must omit User-Agent header: {:?}",
        recorded[1].user_agent
    );
}

#[tokio::test]
async fn form_body_exchange_and_custom_callback_path_with_client_secret() {
    #[derive(Clone)]
    struct ExchangeRec {
        content_type: Option<String>,
        user_agent: Option<String>,
        form: HashMap<String, String>,
    }

    let seen = Arc::new(Mutex::new(None::<ExchangeRec>));
    let seen_c = Arc::clone(&seen);
    let app = Router::new().route(
        "/token",
        post(move |headers: HeaderMap, body: Bytes| {
            let seen_c = Arc::clone(&seen_c);
            async move {
                *seen_c.lock().unwrap() = Some(ExchangeRec {
                    content_type: headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string),
                    user_agent: headers
                        .get("user-agent")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string),
                    form: parse_form_body(&body),
                });
                (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "access_token": "ya29.CANARY-EXCHANGE-ACCESS",
                        "refresh_token": "1//CANARY-EXCHANGE-REFRESH",
                        "expires_in": 3599
                    })),
                )
            }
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

    struct CustomCallbackBrowser {
        captured_url: Arc<Mutex<Option<String>>>,
        wrong_path_status: Arc<Mutex<Option<u16>>>,
    }
    impl BrowserOpener for CustomCallbackBrowser {
        fn open(&self, url: &str) -> Result<(), String> {
            *self.captured_url.lock().unwrap() = Some(url.to_string());
            let parsed = reqwest::Url::parse(url).expect("auth url");
            let q: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
            let redirect_uri = q["redirect_uri"].clone();
            let state = q["state"].clone();
            let redir_parsed = reqwest::Url::parse(&redirect_uri).expect("redirect_uri");
            let port = redir_parsed.port().expect("port");
            let wrong_status = Arc::clone(&self.wrong_path_status);
            tokio::spawn(async move {
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                // Verify `/callback` is not served when `callback_path` is `/oauth-callback`.
                let wrong_resp = client
                    .get(format!("http://localhost:{port}/callback?code=x&state={state}"))
                    .send()
                    .await
                    .expect("wrong path request");
                *wrong_status.lock().unwrap() = Some(wrong_resp.status().as_u16());

                let ok_resp = client
                    .get(format!("{redirect_uri}?code=canary-auth-code-xyz&state={state}"))
                    .send()
                    .await
                    .expect("callback request");
                assert_eq!(ok_resp.status(), StatusCode::OK);
            });
            Ok(())
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let login_cfg = OAuthLoginConfig {
        authorize_url: "https://accounts.google.com/o/oauth2/v2/auth".to_string(),
        token_url: format!("http://{addr}/token"),
        client_id: "canary-google-client-id".to_string(),
        client_secret: Some(Secret::new("GOCSPX-canary-client-secret")),
        scopes: "openid email".to_string(),
        preferred_port: 0,
        callback_path: "/oauth-callback".to_string(),
        headless_redirect_url: "http://localhost:51121/oauth-callback".to_string(),
        login_timeout: Duration::from_secs(5),
        body_style: OAuthBodyStyle::Form,
        user_agent: Some("custom-oauth-ua/1.0".to_string()),
        extra_auth_params: vec![
            ("access_type".to_string(), "offline".to_string()),
            ("prompt".to_string(), "consent".to_string()),
        ],
    };

    let cfg_dbg = format!("{login_cfg:?}");
    assert!(!cfg_dbg.contains("canary-google-client-id"), "{cfg_dbg}");
    assert!(!cfg_dbg.contains("GOCSPX-canary-client-secret"), "{cfg_dbg}");

    let captured_url = Arc::new(Mutex::new(None));
    let wrong_path_status = Arc::new(Mutex::new(None));
    let browser = CustomCallbackBrowser {
        captured_url: Arc::clone(&captured_url),
        wrong_path_status: Arc::clone(&wrong_path_status),
    };
    let mut out = Vec::new();
    let saved = run_loopback_login(&store, &login_cfg, &browser, &mut out)
        .await
        .expect("loopback login");

    assert_eq!(*wrong_path_status.lock().unwrap(), Some(404));
    assert_eq!(saved.access.expose_secret(), "ya29.CANARY-EXCHANGE-ACCESS");
    assert_eq!(saved.refresh.expose_secret(), "1//CANARY-EXCHANGE-REFRESH");
    assert!(saved.project_id.is_none());
    assert!(saved.eligibility.is_none());

    let auth_url = captured_url.lock().unwrap().clone().expect("auth url");
    let parsed_auth = reqwest::Url::parse(&auth_url).expect("url");
    let q: HashMap<String, String> = parsed_auth.query_pairs().into_owned().collect();
    assert!(
        q["redirect_uri"].ends_with("/oauth-callback"),
        "redirect_uri={}",
        q["redirect_uri"]
    );
    assert_eq!(q.get("access_type").map(String::as_str), Some("offline"));
    assert_eq!(q.get("prompt").map(String::as_str), Some("consent"));
    assert_eq!(q.get("code_challenge_method").map(String::as_str), Some("S256"));
    assert!(
        !q.contains_key("code"),
        "Google authorize URL must not include code=true"
    );

    let rec = seen.lock().unwrap().clone().expect("exchange");
    assert_eq!(
        rec.content_type.as_deref(),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(rec.user_agent.as_deref(), Some("custom-oauth-ua/1.0"));
    assert_eq!(
        rec.form.get("grant_type").map(String::as_str),
        Some("authorization_code")
    );
    assert_eq!(
        rec.form.get("client_id").map(String::as_str),
        Some("canary-google-client-id")
    );
    assert_eq!(
        rec.form.get("client_secret").map(String::as_str),
        Some("GOCSPX-canary-client-secret")
    );
    assert_eq!(
        rec.form.get("code").map(String::as_str),
        Some("canary-auth-code-xyz")
    );
    assert_eq!(
        rec.form.get("redirect_uri").map(String::as_str),
        Some(q["redirect_uri"].as_str())
    );
    assert!(rec.form.contains_key("code_verifier"));
    assert!(
        !rec.form.contains_key("state"),
        "form token exchange must omit state: {:?}",
        rec.form
    );

    let printed = String::from_utf8(out).expect("utf8");
    let verifier = &rec.form["code_verifier"];
    for leak in [
        "GOCSPX-canary-client-secret",
        "ya29.CANARY-EXCHANGE-ACCESS",
        "1//CANARY-EXCHANGE-REFRESH",
        "canary-auth-code-xyz",
        verifier.as_str(),
    ] {
        assert!(!printed.contains(leak), "terminal output leaked {leak}");
    }
}

#[tokio::test]
async fn old_token_file_loads_and_new_fields_are_optional_and_redacted_in_debug() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    fs::create_dir_all(store.subscriptions_dir()).expect("mkdir");

    // Pre-#032 token JSON without `account_label`, `project_id`, or `eligibility`.
    fs::write(
        store.token_path(),
        br#"{
  "access": "sk-ant-oat01-OLD-FILE-ACCESS",
  "refresh": "sk-ant-ort01-OLD-FILE-REFRESH",
  "expires_at_unix": 12345678
}"#,
    )
    .expect("write old token file");

    let loaded_old = store.status().await.expect("status").expect("some");
    assert_eq!(loaded_old.access.expose_secret(), "sk-ant-oat01-OLD-FILE-ACCESS");
    assert_eq!(
        loaded_old.refresh.expose_secret(),
        "sk-ant-ort01-OLD-FILE-REFRESH"
    );
    assert_eq!(loaded_old.expires_at_unix, 12_345_678);
    assert!(loaded_old.account_label.is_none());
    assert!(loaded_old.project_id.is_none());
    assert!(loaded_old.eligibility.is_none());

    // Saving a Claude state with None fields omits `project_id` and `eligibility` from disk.
    store.save_login(loaded_old.clone()).await.expect("save");
    let raw_claude = fs::read_to_string(store.token_path()).expect("read raw");
    assert!(!raw_claude.contains("project_id"), "{raw_claude}");
    assert!(!raw_claude.contains("eligibility"), "{raw_claude}");

    // Saving with project_id + eligibility persists and redacts both in Debug.
    let with_meta = OAuthTokenState {
        access: Secret::new("ya29.CANARY-META-ACCESS"),
        refresh: Secret::new("1//CANARY-META-REFRESH"),
        expires_at_unix: 99_999,
        account_label: Some("meta-user@example.com".to_string()),
        project_id: Some("proj-CANARY-987654321".to_string()),
        eligibility: Some("validation_required".to_string()),
    };
    store.save_login(with_meta.clone()).await.expect("save meta");
    let reloaded = store.status().await.expect("status").expect("some");
    assert_eq!(reloaded, with_meta);

    let dbg = format!("{reloaded:?}");
    for canary in [
        "ya29.CANARY-META-ACCESS",
        "1//CANARY-META-REFRESH",
        "meta-user@example.com",
        "proj-CANARY-987654321",
        "validation_required",
    ] {
        assert!(
            !dbg.contains(canary),
            "OAuthTokenState Debug leaked {canary}: {dbg}"
        );
    }
}

#[test]
fn headless_paste_query_shapes_enforce_state_and_error() {
    let expected = Secret::new("EXPECTED-CSRF-STATE-12345");

    // Accepted forms: schemeless URL, uppercase scheme, code= before state=, bare query string.
    let ok_cases = [
        "localhost:51121/oauth-callback?state=EXPECTED-CSRF-STATE-12345&code=4%2F0A-ok-1",
        "HTTP://localhost:51121/oauth-callback?state=EXPECTED-CSRF-STATE-12345&code=4%2F0A-ok-2",
        "localhost:51121/oauth-callback?code=4%2F0A-ok-3&state=EXPECTED-CSRF-STATE-12345",
        "code=4%2F0A-ok-4&state=EXPECTED-CSRF-STATE-12345",
        "?code=4%2F0A-ok-5&state=EXPECTED-CSRF-STATE-12345",
    ];
    for (idx, raw) in ok_cases.iter().enumerate() {
        let (code, st) = parse_headless_paste(raw, &expected).unwrap_or_else(|e| panic!("{raw}: {e}"));
        assert_eq!(code.expose_secret(), format!("4/0A-ok-{}", idx + 1));
        assert_eq!(st, expected);
    }

    // Mismatched state in every form must return StateMismatch.
    let bad_state_cases = [
        "localhost:51121/oauth-callback?state=WRONG&code=4%2F0A-valid",
        "HTTP://localhost:51121/oauth-callback?state=WRONG&code=4%2F0A-valid",
        "HTTPS://LOCALHOST:51121/oauth-callback?state=WRONG&code=4%2F0A-valid",
        "localhost:51121/oauth-callback?code=4%2F0A-valid&state=WRONG",
        "HTTP://localhost:51121/oauth-callback?code=4%2F0A-valid&state=WRONG",
        "code=4%2F0A-valid&state=WRONG",
        "?code=4%2F0A-valid&state=WRONG",
        "state=WRONG&code=4%2F0A-valid",
        "4/0A-valid#WRONG",
    ];
    for raw in bad_state_cases {
        let err = parse_headless_paste(raw, &expected).expect_err("wrong state must fail");
        assert!(
            matches!(err, SubscriptionError::StateMismatch),
            "expected StateMismatch for {raw:?}, got {err:?}"
        );
    }

    // `error=` redirect is checked first even when state/code are present.
    for raw in [
        "localhost:51121/oauth-callback?error=access_denied&state=EXPECTED-CSRF-STATE-12345",
        "HTTP://localhost:51121/oauth-callback?code=abc&state=WRONG&error=access_denied",
        "error=consent_required",
    ] {
        let err = parse_headless_paste(raw, &expected).expect_err("error= must fail");
        assert!(
            matches!(
                err,
                SubscriptionError::OAuthStatus { status: 400, ref code, .. }
                    if code == "access_denied" || code == "consent_required"
            ),
            "expected OAuthStatus for {raw:?}, got {err:?}"
        );
    }
}

#[tokio::test]
async fn headless_paste_rejects_input_over_16kib_without_calling_token_endpoint() {
    let expected = Secret::new("EXPECTED-STATE");
    let at_limit = "A".repeat(MAX_HEADLESS_PASTE_BYTES);
    let over_limit = "A".repeat(MAX_HEADLESS_PASTE_BYTES + 1);

    assert!(parse_headless_paste(&at_limit, &expected).is_ok());
    let err = parse_headless_paste(&over_limit, &expected).expect_err("16 KiB + 1 byte must fail");
    assert!(
        matches!(err, SubscriptionError::PasteTooLarge { max_bytes } if max_bytes == MAX_HEADLESS_PASTE_BYTES),
        "{err:?}"
    );
    let msg = err.to_string();
    let dbg = format!("{err:?}");
    assert!(!msg.contains("AAAA"), "{msg}");
    assert!(!dbg.contains("AAAA"), "{dbg}");

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_c = Arc::clone(&hits);
    let app = Router::new().route(
        "/token",
        post(move || {
            let hits_c = Arc::clone(&hits_c);
            async move {
                hits_c.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": "bad" })),
                )
            }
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
    let store = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    let cfg = OAuthLoginConfig {
        authorize_url: "https://accounts.google.com/o/oauth2/v2/auth".to_string(),
        token_url: format!("http://{addr}/token"),
        client_id: "test-client".to_string(),
        client_secret: None,
        scopes: "openid".to_string(),
        preferred_port: 0,
        callback_path: "/oauth-callback".to_string(),
        headless_redirect_url: "http://localhost:51121/oauth-callback".to_string(),
        login_timeout: Duration::from_secs(5),
        body_style: OAuthBodyStyle::Form,
        user_agent: None,
        extra_auth_params: Vec::new(),
    };

    let mut input = std::io::Cursor::new(format!("{over_limit}\n").into_bytes());
    let mut out = Vec::new();
    let err = run_headless_login(&store, &cfg, &mut input, &mut out)
        .await
        .expect_err("oversized paste must fail");
    assert!(matches!(err, SubscriptionError::PasteTooLarge { .. }), "{err:?}");
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Unbounded stream without newline is also bounded at 16 KiB + 1 byte and rejected.
    let mut infinite = std::io::BufReader::new(std::io::repeat(b'A'));
    let mut out2 = Vec::new();
    let err2 = run_headless_login(&store, &cfg, &mut infinite, &mut out2)
        .await
        .expect_err("unbounded input must fail");
    assert!(
        matches!(err2, SubscriptionError::PasteTooLarge { .. }),
        "{err2:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}
