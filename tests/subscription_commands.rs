//! #028 S1 Step 3: `gateway sub`, `gateway usage`, and `gateway check` CLI tests.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use assert_cmd::Command;
use axum::extract::Path as AxumPath;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use gateway::secret::Secret;
use gateway::subscriptions::anthropic::{AnthropicEndpoints, AnthropicSubscription};
use gateway::subscriptions::antigravity::{AntigravityEndpoints, AntigravitySubscription};
use gateway::subscriptions::oauth::{
    FolderAccess, OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore,
};
use gateway::subscriptions::{
    SubscriptionRegistry, UsageReport, UsageSource, UsageWindow, format_usage_reports,
};
use serde_json::json;
use tokio::sync::oneshot;

const PROFILE_TOKEN: &str = "0123456789abcdef0123456789abcdef";
const CANARY_ACCESS: &str = "sk-ant-oat01-CANARY-CLI-ACCESS-SECRET-999";
const CANARY_REFRESH: &str = "sk-ant-ort01-CANARY-CLI-REFRESH-SECRET-888";
const CANARY_EMAIL: &str = "canary-cli-user@example.com";
const CANARY_PROJECT: &str = "aico-canary-cli-project-777";
const CANARY_SECRET: &str = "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";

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

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn write_config(path: &Path, extra: &str) {
    fs::write(
        path,
        format!("{extra}\n[profiles.test]\ntoken = \"{PROFILE_TOKEN}\"\n"),
    )
    .expect("write config");
}

#[test]
fn cli_help_parses_sub_and_usage_commands() {
    for args in [
        &["sub", "--help"][..],
        &["sub", "login", "--help"][..],
        &["sub", "status", "--help"][..],
        &["sub", "logout", "--help"][..],
        &["usage", "--help"][..],
    ] {
        Command::cargo_bin("gateway")
            .expect("bin")
            .args(args)
            .assert()
            .success();
    }
}

#[tokio::test]
async fn check_and_sub_status_report_each_state_and_leak_no_canary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");

    write_config(
        &cfg_path,
        r#"
[subscriptions.alpha]
type = "anthropic"

[subscriptions.beta]
type = "anthropic"
thinking = "omit"

[subscriptions.gamma]
type = "anthropic"
"#,
    );

    let now = now_unix();
    // alpha: logged in (expires in ~2h)
    TokenStore::new(&data_dir, "alpha")
        .with_folder_access(Arc::new(NoopAccess))
        .save_login(OAuthTokenState {
            access: Secret::new(CANARY_ACCESS),
            refresh: Secret::new(CANARY_REFRESH),
            expires_at_unix: now + 7200,
            account_label: Some(CANARY_EMAIL.to_string()),
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save alpha");

    // beta: expired (refreshable)
    TokenStore::new(&data_dir, "beta")
        .with_folder_access(Arc::new(NoopAccess))
        .save_login(OAuthTokenState {
            access: Secret::new(CANARY_ACCESS),
            refresh: Secret::new(CANARY_REFRESH),
            expires_at_unix: now.saturating_sub(60),
            account_label: Some(CANARY_EMAIL.to_string()),
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save beta");

    // gamma: not logged in

    // 1. gateway check
    let out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "check",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(out.get_output().stderr.clone()).expect("utf8");

    for canary in [CANARY_ACCESS, CANARY_REFRESH, CANARY_EMAIL] {
        assert!(!stdout.contains(canary), "check stdout leaked {canary}");
        assert!(!stderr.contains(canary), "check stderr leaked {canary}");
    }
    assert!(
        stdout.contains("subscription 'alpha': type anthropic, thinking expose, logged in (expires in "),
        "{stdout}"
    );
    assert!(
        stdout.contains("subscription 'beta': type anthropic, thinking omit, expired (refreshable)"),
        "{stdout}"
    );
    assert!(
        stdout.contains("subscription 'gamma': type anthropic, thinking expose, not logged in"),
        "{stdout}"
    );

    // 2. gateway sub status (both flag placements)
    for args in [
        [
            "sub",
            "status",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ],
        [
            "sub",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
            "status",
        ],
    ] {
        let out = Command::cargo_bin("gateway")
            .expect("bin")
            .args(args)
            .assert()
            .success();
        let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
        let stderr = String::from_utf8(out.get_output().stderr.clone()).expect("utf8");
        for canary in [CANARY_ACCESS, CANARY_REFRESH, CANARY_EMAIL] {
            assert!(!stdout.contains(canary));
            assert!(!stderr.contains(canary));
        }
        assert!(
            stdout.contains("alpha (anthropic): logged in (expires in "),
            "{stdout}"
        );
        assert!(
            stdout.contains("beta (anthropic): expired (refreshable)"),
            "{stdout}"
        );
        assert!(stdout.contains("gamma (anthropic): not logged in"), "{stdout}");
    }
}

#[tokio::test]
async fn logout_removes_token_and_usage_files_and_handles_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");

    write_config(&cfg_path, "[subscriptions.anthropic]\ntype = \"anthropic\"\n");

    let store = TokenStore::new(&data_dir, "anthropic").with_folder_access(Arc::new(NoopAccess));
    store
        .save_login(OAuthTokenState {
            access: Secret::new(CANARY_ACCESS),
            refresh: Secret::new(CANARY_REFRESH),
            expires_at_unix: now_unix() + 3600,
            account_label: None,
            project_id: None,
            eligibility: None,
        })
        .await
        .expect("save");

    let snap = RateLimitSnapshot {
        captured_at_unix: now_unix(),
        five_hour: Some(RateLimitWindowSnapshot {
            used_percent: 10.0,
            status: Some("allowed".to_string()),
            reset_at_unix: None,
        }),
        seven_day: None,
        status: None,
        reset_at_unix: None,
        windows: Vec::new(),
    };
    fs::write(store.usage_path(), serde_json::to_vec(&snap).unwrap()).expect("seed usage");
    assert!(store.token_path().exists());
    assert!(store.usage_path().exists());

    // Logout removes both token and usage files.
    let out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "sub",
            "logout",
            "anthropic",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
    assert!(
        stdout.contains("Logged out of subscription 'anthropic'."),
        "{stdout}"
    );
    assert!(!store.token_path().exists());
    assert!(!store.usage_path().exists());

    // Second logout succeeds cleanly with message.
    let out2 = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "sub",
            "logout",
            "anthropic",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let stdout2 = String::from_utf8(out2.get_output().stdout.clone()).expect("utf8");
    assert!(stdout2.contains("was not logged in"), "{stdout2}");

    // Unknown subscription name fails for both login and logout.
    for subcmd in ["login", "logout"] {
        Command::cargo_bin("gateway")
            .expect("bin")
            .args([
                "sub",
                subcmd,
                "missing",
                "--config",
                cfg_path.to_str().unwrap(),
                "--data-dir",
                data_dir.to_str().unwrap(),
            ])
            .assert()
            .failure();
    }
}

#[test]
fn usage_cli_and_formatter_handle_empty_and_states() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");

    // 1. No subscriptions configured
    write_config(&cfg_path, "");
    let out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    assert_eq!(
        String::from_utf8(out.get_output().stdout.clone()).unwrap().trim(),
        "No subscriptions configured."
    );

    let out_json = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--json",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let parsed: Vec<UsageReport> = serde_json::from_slice(&out_json.get_output().stdout).expect("valid json");
    assert!(parsed.is_empty());

    // 2. Configured subscription not logged in -> both text and --json report it cleanly
    write_config(&cfg_path, "[subscriptions.anthropic]\ntype = \"anthropic\"\n");
    let out_text = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let txt = String::from_utf8(out_text.get_output().stdout.clone()).unwrap();
    assert!(txt.contains("anthropic (unavailable):"), "{txt}");
    assert!(txt.contains("gateway sub login anthropic"), "{txt}");

    let out_json2 = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--json",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let parsed2: Vec<UsageReport> =
        serde_json::from_slice(&out_json2.get_output().stdout).expect("valid json");
    assert_eq!(parsed2.len(), 1);
    assert_eq!(parsed2[0].name, "anthropic");
    assert!(parsed2[0].windows.is_empty());

    // 3. Unit check for format_usage_reports across Live and CachedAt
    let formatted = format_usage_reports(&[
        UsageReport {
            name: "alpha".to_string(),
            windows: vec![UsageWindow {
                label: "5h".to_string(),
                used_percent: 20.0,
                remaining_percent: 80.0,
                reset_at: Some("2026-12-12T06:00:00Z".to_string()),
            }],
            source: Some(UsageSource::Live),
            note: None,
        },
        UsageReport {
            name: "beta".to_string(),
            windows: vec![UsageWindow {
                label: "7d".to_string(),
                used_percent: 88.0,
                remaining_percent: 12.0,
                reset_at: None,
            }],
            source: Some(UsageSource::CachedAt(1_000)),
            note: Some("rate limited (429); cached 2m ago".to_string()),
        },
    ]);
    assert!(formatted.contains("alpha (live):"), "{formatted}");
    assert!(
        formatted.contains("5h: 20% used (80% remaining)  resets 2026-12-12T06:00:00Z"),
        "{formatted}"
    );
    assert!(formatted.contains("beta (cached):"), "{formatted}");
    assert!(formatted.contains("7d: 88% used (12% remaining)"), "{formatted}");
    assert!(
        formatted.contains("note: rate limited (429); cached 2m ago"),
        "{formatted}"
    );
}

#[tokio::test]
async fn four_entries_of_two_types_isolated_files_status_check_usage_and_selective_logout() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_path = dir.path().join("gateway.toml");
    let data_dir = dir.path().join("data");

    write_config(
        &cfg_path,
        r#"
[subscriptions.anthropic]
type = "anthropic"

[subscriptions.anthropic-2]
type = "anthropic"
thinking = "omit"

[subscriptions.antigravity]
type = "antigravity"

[subscriptions.antigravity-free]
type = "antigravity"
models = ["gemini-3-flash"]
thinking = "omit"
"#,
    );

    let names = ["anthropic", "anthropic-2", "antigravity", "antigravity-free"];
    let stores: Vec<TokenStore> = names
        .iter()
        .map(|n| TokenStore::new(&data_dir, *n).with_folder_access(Arc::new(NoopAccess)))
        .collect();

    // Every entry owns distinct token, lock, and usage file paths.
    let token_paths: HashSet<_> = stores.iter().map(|s| s.token_path().to_path_buf()).collect();
    let lock_paths: HashSet<_> = stores.iter().map(|s| s.lock_path().to_path_buf()).collect();
    let usage_paths: HashSet<_> = stores.iter().map(|s| s.usage_path().to_path_buf()).collect();
    assert_eq!(token_paths.len(), 4);
    assert_eq!(lock_paths.len(), 4);
    assert_eq!(usage_paths.len(), 4);

    let now = now_unix();
    let seed = [
        (now + 7200, None, None),
        (now.saturating_sub(60), None, None),
        (
            now + 3600,
            Some(CANARY_PROJECT.to_string()),
            Some("ok".to_string()),
        ),
        (now + 3600, None, Some("validation_required".to_string())),
    ];
    for (store, (exp, project_id, eligibility)) in stores.iter().zip(seed) {
        store
            .save_login(OAuthTokenState {
                access: Secret::new(CANARY_ACCESS),
                refresh: Secret::new(CANARY_REFRESH),
                expires_at_unix: exp,
                account_label: Some(CANARY_EMAIL.to_string()),
                project_id,
                eligibility,
            })
            .await
            .expect("save token");

        let snap = RateLimitSnapshot {
            captured_at_unix: now,
            five_hour: Some(RateLimitWindowSnapshot {
                used_percent: 15.0,
                status: Some("allowed".to_string()),
                reset_at_unix: None,
            }),
            seven_day: None,
            status: None,
            reset_at_unix: None,
            windows: Vec::new(),
        };
        store.write_usage_cache(snap).await.expect("seed usage");
        assert!(store.token_path().exists());
        assert!(store.usage_path().exists());
    }

    // 1. `gateway check` lists all four entries of both types with exact states and no canary leaks.
    let out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "check",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(out.get_output().stderr.clone()).expect("utf8");
    for canary in [CANARY_ACCESS, CANARY_REFRESH, CANARY_EMAIL, CANARY_PROJECT] {
        assert!(!stdout.contains(canary), "check stdout leaked {canary}");
        assert!(!stderr.contains(canary), "check stderr leaked {canary}");
    }
    assert!(
        stdout.contains("subscription 'anthropic': type anthropic, thinking expose, logged in (expires in "),
        "{stdout}"
    );
    assert!(
        stdout.contains("subscription 'anthropic-2': type anthropic, thinking omit, expired (refreshable)"),
        "{stdout}"
    );
    assert!(
        stdout.contains(
            "subscription 'antigravity': type antigravity, thinking expose, logged in (expires in "
        ),
        "{stdout}"
    );
    assert!(
        stdout.contains(
            "subscription 'antigravity-free': type antigravity, thinking omit, logged in (expires in "
        ) && stdout.contains("), not eligible: verification required"),
        "{stdout}"
    );

    // 2. `gateway sub status` lists all four entries (both flag placements).
    for args in [
        [
            "sub",
            "status",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ],
        [
            "sub",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
            "status",
        ],
    ] {
        let out = Command::cargo_bin("gateway")
            .expect("bin")
            .args(args)
            .assert()
            .success();
        let stdout = String::from_utf8(out.get_output().stdout.clone()).expect("utf8");
        for canary in [CANARY_ACCESS, CANARY_REFRESH, CANARY_EMAIL, CANARY_PROJECT] {
            assert!(!stdout.contains(canary));
        }
        assert!(
            stdout.contains("anthropic (anthropic): logged in (expires in "),
            "{stdout}"
        );
        assert!(
            stdout.contains("anthropic-2 (anthropic): expired (refreshable)"),
            "{stdout}"
        );
        assert!(
            stdout.contains("antigravity (antigravity): logged in (expires in "),
            "{stdout}"
        );
        assert!(
            stdout.contains("antigravity-free (antigravity): logged in (expires in ")
                && stdout.contains("not eligible: verification required"),
            "{stdout}"
        );
    }

    // 3. Logging out of `antigravity` removes ONLY its token + usage files, leaving the other three untouched.
    Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "sub",
            "logout",
            "antigravity",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    assert!(!stores[2].token_path().exists());
    assert!(!stores[2].usage_path().exists());
    for i in [0, 1, 3] {
        assert!(stores[i].token_path().exists(), "{} token must remain", names[i]);
        assert!(stores[i].usage_path().exists(), "{} usage must remain", names[i]);
    }

    // `sub status` now shows `antigravity` as `not logged in` while the other three stay unchanged.
    let status_after = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "sub",
            "status",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let stdout_after = String::from_utf8(status_after.get_output().stdout.clone()).expect("utf8");
    assert!(
        stdout_after.contains("antigravity (antigravity): not logged in"),
        "{stdout_after}"
    );
    assert!(
        stdout_after.contains("anthropic (anthropic): logged in (expires in "),
        "{stdout_after}"
    );
    assert!(
        stdout_after.contains("anthropic-2 (anthropic): expired (refreshable)"),
        "{stdout_after}"
    );
    assert!(
        stdout_after.contains("antigravity-free (antigravity): logged in (expires in ")
            && stdout_after.contains("not eligible: verification required"),
        "{stdout_after}"
    );

    // 4. Logging out of the remaining three and running `gateway usage` / `gateway usage --json` lists all four offline.
    for n in ["anthropic", "anthropic-2", "antigravity-free"] {
        Command::cargo_bin("gateway")
            .expect("bin")
            .args([
                "sub",
                "logout",
                n,
                "--config",
                cfg_path.to_str().unwrap(),
                "--data-dir",
                data_dir.to_str().unwrap(),
            ])
            .assert()
            .success();
    }
    let usage_out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let usage_txt = String::from_utf8(usage_out.get_output().stdout.clone()).expect("utf8");
    for n in names {
        assert!(usage_txt.contains(&format!("{n} (unavailable):")), "{usage_txt}");
        assert!(
            usage_txt.contains(&format!("gateway sub login {n}")),
            "{usage_txt}"
        );
    }

    let usage_json_out = Command::cargo_bin("gateway")
        .expect("bin")
        .args([
            "usage",
            "--json",
            "--config",
            cfg_path.to_str().unwrap(),
            "--data-dir",
            data_dir.to_str().unwrap(),
        ])
        .assert()
        .success();
    let parsed: Vec<UsageReport> =
        serde_json::from_slice(&usage_json_out.get_output().stdout).expect("valid json");
    let got_names: Vec<&str> = parsed.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(got_names, names);
}

#[tokio::test]
async fn four_entries_registry_usage_covers_every_state_with_canary_redaction() {
    let app = Router::new()
        .route(
            "/v1/oauth/token",
            post(|| async {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "invalid_grant", "error_description": "expired" })),
                )
            }),
        )
        .route(
            "/api/oauth/usage",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "five_hour": { "utilization": 12.0, "resets_at": "2026-12-13T05:00:00Z" },
                        "seven_day": { "utilization": 40.0, "resets_at": "2026-12-19T00:00:00Z" }
                    })),
                )
            }),
        )
        .route(
            "/token",
            post(|| async { (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid_grant" }))) }),
        )
        .route(
            "/{*rest}",
            post(
                |AxumPath(rest): AxumPath<String>, headers: axum::http::HeaderMap| async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if rest == "v1internal:retrieveUserQuotaSummary" {
                        if auth.contains("FREE-NOT-ELIGIBLE") {
                            return (
                                StatusCode::FORBIDDEN,
                                Json(json!({
                                    "error": {
                                        "code": 403,
                                        "status": "PERMISSION_DENIED",
                                        "details": [{ "reason": "SUBSCRIPTION_REQUIRED" }]
                                    }
                                })),
                            )
                                .into_response();
                        }
                        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "down" })))
                            .into_response();
                    }
                    if rest == "v1internal:fetchAvailableModels" {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({
                                "error": {
                                    "code": 403,
                                    "status": "PERMISSION_DENIED",
                                    "details": [{ "reason": "SUBSCRIPTION_REQUIRED" }]
                                }
                            })),
                        )
                            .into_response();
                    }
                    (StatusCode::NOT_FOUND, Json(json!({}))).into_response()
                },
            ),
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
    let now = now_unix();

    let ant_ep = AnthropicEndpoints {
        authorize_url: "https://claude.ai/oauth/authorize".to_string(),
        token_url: format!("http://{addr}/v1/oauth/token"),
        usage_url: format!("http://{addr}/api/oauth/usage"),
        ..AnthropicEndpoints::default()
    };
    let ag_ep = AntigravityEndpoints {
        authorize_url: "https://accounts.google.com/o/oauth2/v2/auth".to_string(),
        token_url: format!("http://{addr}/token"),
        base_urls: vec![format!("http://{addr}")],
        client_id: "canary-client-id-111".to_string(),
        client_secret: CANARY_SECRET.to_string(),
        ..AntigravityEndpoints::default()
    };

    // 1. anthropic: logged in -> live usage windows
    let s1 = TokenStore::new(dir.path(), "anthropic").with_folder_access(Arc::new(NoopAccess));
    s1.save_login(OAuthTokenState {
        access: Secret::new(CANARY_ACCESS),
        refresh: Secret::new(CANARY_REFRESH),
        expires_at_unix: now + 7200,
        account_label: Some(CANARY_EMAIL.to_string()),
        project_id: None,
        eligibility: None,
    })
    .await
    .unwrap();

    // 2. anthropic-2: expired -> refresh fails invalid_grant -> logged out note
    let s2 = TokenStore::new(dir.path(), "anthropic-2").with_folder_access(Arc::new(NoopAccess));
    s2.save_login(OAuthTokenState {
        access: Secret::new(CANARY_ACCESS),
        refresh: Secret::new(CANARY_REFRESH),
        expires_at_unix: now.saturating_sub(60),
        account_label: Some(CANARY_EMAIL.to_string()),
        project_id: None,
        eligibility: None,
    })
    .await
    .unwrap();

    // 3. antigravity: logged in + ok, but quota endpoint 503 -> quota unavailable
    let s3 = TokenStore::new(dir.path(), "antigravity").with_folder_access(Arc::new(NoopAccess));
    s3.save_login(OAuthTokenState {
        access: Secret::new(CANARY_ACCESS),
        refresh: Secret::new(CANARY_REFRESH),
        expires_at_unix: now + 3600,
        account_label: Some(CANARY_EMAIL.to_string()),
        project_id: Some(CANARY_PROJECT.to_string()),
        eligibility: Some("ok".to_string()),
    })
    .await
    .unwrap();

    // 4. antigravity-free: not eligible (validation_required) + 403 -> eligibility note + no quota data
    let s4 = TokenStore::new(dir.path(), "antigravity-free").with_folder_access(Arc::new(NoopAccess));
    s4.save_login(OAuthTokenState {
        access: Secret::new(format!("ya29.FREE-NOT-ELIGIBLE-{CANARY_ACCESS}")),
        refresh: Secret::new(CANARY_REFRESH),
        expires_at_unix: now + 3600,
        account_label: Some(CANARY_EMAIL.to_string()),
        project_id: None,
        eligibility: Some("validation_required".to_string()),
    })
    .await
    .unwrap();

    // 5. antigravity-unlogged: not logged in
    let s5 = TokenStore::new(dir.path(), "antigravity-unlogged").with_folder_access(Arc::new(NoopAccess));

    let mut reg = SubscriptionRegistry::new();
    reg.insert(
        "anthropic",
        Arc::new(AnthropicSubscription::with_store_and_endpoints(
            s1,
            ant_ep.clone(),
        )),
    );
    reg.insert(
        "anthropic-2",
        Arc::new(AnthropicSubscription::with_store_and_endpoints(s2, ant_ep)),
    );
    reg.insert(
        "antigravity",
        Arc::new(AntigravitySubscription::with_store_and_endpoints(
            s3,
            ag_ep.clone(),
        )),
    );
    reg.insert(
        "antigravity-free",
        Arc::new(AntigravitySubscription::with_store_and_endpoints(
            s4,
            ag_ep.clone(),
        )),
    );
    reg.insert(
        "antigravity-unlogged",
        Arc::new(AntigravitySubscription::with_store_and_endpoints(s5, ag_ep)),
    );

    let reports = reg.all_usage().await;
    let formatted = format_usage_reports(&reports);
    let json_text = serde_json::to_string_pretty(&reports).expect("json");

    for canary in [
        CANARY_ACCESS,
        CANARY_REFRESH,
        CANARY_EMAIL,
        CANARY_PROJECT,
        CANARY_SECRET,
        "canary-client-id-111",
    ] {
        assert!(!formatted.contains(canary), "formatted usage leaked {canary}");
        assert!(!json_text.contains(canary), "json usage leaked {canary}");
    }

    assert!(formatted.contains("anthropic (live):"), "{formatted}");
    assert!(formatted.contains("anthropic-2 (unavailable):"), "{formatted}");
    assert!(
        formatted.contains("logged out: run `gateway sub login anthropic-2`"),
        "{formatted}"
    );
    assert!(formatted.contains("antigravity (unavailable):"), "{formatted}");
    assert!(formatted.contains("no quota data"), "{formatted}");
    assert!(
        formatted.contains("antigravity-free (unavailable):"),
        "{formatted}"
    );
    assert!(
        formatted.contains("not eligible: verification required; no quota data"),
        "{formatted}"
    );
    assert!(
        formatted.contains("antigravity-unlogged (unavailable):"),
        "{formatted}"
    );
    assert!(
        formatted.contains("gateway sub login antigravity-unlogged"),
        "{formatted}"
    );
}
