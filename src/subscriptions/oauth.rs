//! OAuth token store with cross-process file locking, single-flight refresh, and folder ACLs.

use std::collections::HashMap;
use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{BufRead, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OwnedMutexGuard, oneshot};

use super::SubscriptionError;
use crate::secret::{Secret, SecretVault};

/// Default maximum wait to acquire the per-subscription in-process + OS file locks.
pub const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Default HTTP timeout for token refresh requests.
pub const DEFAULT_REFRESH_HTTP_TIMEOUT: Duration = Duration::from_secs(20);

/// Refresh tokens when fewer than this many seconds remain before `expires_at_unix`.
pub const DEFAULT_REFRESH_LEEWAY_SECS: u64 = 300;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Persisted OAuth token state stored in `<data_dir>/subscriptions/<name>.json`.
///
/// Nothing else goes in `<name>.json`. `Debug` redacts `access`, `refresh`, `account_label`,
/// `project_id`, and `eligibility`.
#[derive(Clone, Serialize, Deserialize)]
pub struct OAuthTokenState {
    pub access: Secret,
    pub refresh: Secret,
    pub expires_at_unix: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligibility: Option<String>,
}

impl PartialEq for OAuthTokenState {
    fn eq(&self, other: &Self) -> bool {
        self.access == other.access
            && self.refresh == other.refresh
            && self.expires_at_unix == other.expires_at_unix
            && self.account_label == other.account_label
            && self.project_id == other.project_id
            && self.eligibility == other.eligibility
    }
}

impl Eq for OAuthTokenState {}

impl fmt::Debug for OAuthTokenState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthTokenState")
            .field("access", &"<redacted>")
            .field("refresh", &"<redacted>")
            .field("expires_at_unix", &self.expires_at_unix)
            .field(
                "account_label",
                &self.account_label.as_ref().map(|_| "<redacted>"),
            )
            .field("project_id", &self.project_id.as_ref().map(|_| "<redacted>"))
            .field("eligibility", &self.eligibility.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// One window inside `<name>.usage.json` (captured from `/v1/messages` rate-limit headers).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateLimitWindowSnapshot {
    pub used_percent: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at_unix: Option<u64>,
}

/// Cached rate-limit snapshot stored in `<data_dir>/subscriptions/<name>.usage.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateLimitSnapshot {
    pub captured_at_unix: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub five_hour: Option<RateLimitWindowSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seven_day: Option<RateLimitWindowSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub windows: Vec<super::UsageWindow>,
}

/// Restricts the `subscriptions/` folder and token files to the current OS user.
pub trait FolderAccess: Send + Sync {
    fn restrict_dir(&self, dir: &Path) -> Result<(), String>;
    fn restrict_file(&self, file: &Path) -> Result<(), String>;
}

/// Production [`FolderAccess`] implementation (`icacls` + `whoami /user` on Windows; `0700`/`0600` elsewhere).
#[derive(Debug, Default)]
pub struct SystemFolderAccess;

impl FolderAccess for SystemFolderAccess {
    fn restrict_dir(&self, dir: &Path) -> Result<(), String> {
        #[cfg(windows)]
        {
            restrict_windows_dir(dir)
        }
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o700);
            std::fs::set_permissions(dir, perms)
                .map_err(|e| format!("failed to set 0700 permissions on '{}': {e}", dir.display()))
        }
    }

    fn restrict_file(&self, file: &Path) -> Result<(), String> {
        #[cfg(windows)]
        {
            let _ = file;
            Ok(())
        }
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(file, perms)
                .map_err(|e| format!("failed to set 0600 permissions on '{}': {e}", file.display()))
        }
    }
}

#[cfg(windows)]
fn restrict_windows_dir(dir: &Path) -> Result<(), String> {
    use std::process::Command;

    let system_root = std::env::var_os("SystemRoot")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "SystemRoot environment variable is not set".to_string())?;
    let system32 = PathBuf::from(system_root).join("System32");
    let whoami = system32.join("whoami.exe");
    let icacls = system32.join("icacls.exe");

    let whoami_out = Command::new(&whoami)
        .arg("/user")
        .output()
        .map_err(|e| format!("failed to run '{}': {e}", whoami.display()))?;
    if !whoami_out.status.success() {
        return Err(format!(
            "'{} /user' failed with status {}",
            whoami.display(),
            whoami_out.status
        ));
    }
    let stdout = String::from_utf8_lossy(&whoami_out.stdout);
    let sid = parse_windows_sid(&stdout)
        .ok_or_else(|| format!("could not parse user SID from '{}' output", whoami.display()))?;

    let grant = format!("*{sid}:(OI)(CI)F");
    let icacls_out = Command::new(&icacls)
        .arg(dir)
        .args(["/inheritance:r", "/grant:r", &grant])
        .output()
        .map_err(|e| format!("failed to run '{}': {e}", icacls.display()))?;
    if !icacls_out.status.success() {
        let stderr = String::from_utf8_lossy(&icacls_out.stderr);
        let detail = stderr.trim();
        return Err(if detail.is_empty() {
            format!("'{}' failed with status {}", icacls.display(), icacls_out.status)
        } else {
            format!(
                "'{}' failed with status {}: {detail}",
                icacls.display(),
                icacls_out.status
            )
        });
    }
    Ok(())
}

#[cfg(windows)]
fn parse_windows_sid(output: &str) -> Option<&str> {
    output.split_whitespace().find(|tok| {
        tok.starts_with("S-1-") && tok.len() > 4 && tok[4..].bytes().all(|b| b.is_ascii_digit() || b == b'-')
    })
}

/// Wire encoding for OAuth token exchange and refresh request bodies.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OAuthBodyStyle {
    #[default]
    Json,
    Form,
}

/// Endpoints and provider flavour needed to refresh a token.
#[derive(Clone)]
pub struct OAuthRefreshConfig {
    pub token_url: String,
    pub client_id: String,
    pub client_secret: Option<Secret>,
    pub body_style: OAuthBodyStyle,
    pub user_agent: Option<String>,
    pub rotating_refresh: bool,
}

impl fmt::Debug for OAuthRefreshConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthRefreshConfig")
            .field("token_url", &self.token_url)
            .field("client_id", &"<redacted>")
            .field(
                "client_secret",
                &self.client_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("body_style", &self.body_style)
            .field("user_agent", &self.user_agent)
            .field("rotating_refresh", &self.rotating_refresh)
            .finish()
    }
}

/// Time source returning current Unix seconds.
pub type UnixClock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub fn system_unix_clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn in_process_mutex_for(lock_path: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<std::sync::Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>> = OnceLock::new();
    let key = std::path::absolute(lock_path).unwrap_or_else(|_| lock_path.to_path_buf());
    let map_lock = LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut map = map_lock.lock().unwrap_or_else(|e| e.into_inner());
    map.retain(|_, v| v.strong_count() > 0);
    if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
        return existing;
    }
    let created = Arc::new(Mutex::new(()));
    map.insert(key, Arc::downgrade(&created));
    created
}

struct FileLockGuard {
    file: File,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Concurrent, cross-process OAuth token and usage-cache store for one subscription.
#[derive(Clone)]
pub struct TokenStore {
    name: String,
    subscriptions_dir: PathBuf,
    token_path: PathBuf,
    lock_path: PathBuf,
    usage_path: PathBuf,
    in_process_lock: Arc<Mutex<()>>,
    folder_access: Arc<dyn FolderAccess>,
    lock_timeout: Duration,
    refresh_http_timeout: Duration,
    refresh_leeway_secs: u64,
    clock: UnixClock,
    http: reqwest::Client,
    secret_vault: Arc<std::sync::Mutex<Option<SecretVault>>>,
}

impl fmt::Debug for TokenStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenStore")
            .field("name", &self.name)
            .field("subscriptions_dir", &self.subscriptions_dir)
            .finish()
    }
}

impl TokenStore {
    /// Create a token store rooted at `<data_dir>/subscriptions/` for subscription `name`.
    pub fn new(data_dir: &Path, name: impl Into<String>) -> Self {
        let name = name.into();
        let lock_path = data_dir.join("subscriptions").join(format!("{name}.lock"));
        Self::build(data_dir, name, in_process_mutex_for(&lock_path))
    }

    /// Create a token store with its own isolated in-process mutex so multiple stores in one
    /// process serialize strictly via `<name>.lock`.
    #[doc(hidden)]
    pub fn new_with_isolated_in_process_lock(data_dir: &Path, name: impl Into<String>) -> Self {
        Self::build(data_dir, name.into(), Arc::new(Mutex::new(())))
    }

    fn build(data_dir: &Path, name: String, in_process_lock: Arc<Mutex<()>>) -> Self {
        let subscriptions_dir = data_dir.join("subscriptions");
        let token_path = subscriptions_dir.join(format!("{name}.json"));
        let lock_path = subscriptions_dir.join(format!("{name}.lock"));
        let usage_path = subscriptions_dir.join(format!("{name}.usage.json"));
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Self {
            name,
            subscriptions_dir,
            token_path,
            lock_path,
            usage_path,
            in_process_lock,
            folder_access: Arc::new(SystemFolderAccess),
            lock_timeout: DEFAULT_LOCK_TIMEOUT,
            refresh_http_timeout: DEFAULT_REFRESH_HTTP_TIMEOUT,
            refresh_leeway_secs: DEFAULT_REFRESH_LEEWAY_SECS,
            clock: Arc::new(system_unix_clock),
            http,
            secret_vault: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Attach a [`SecretVault`] and seed it with any stored access/refresh tokens on disk.
    pub fn attach_secret_vault(&self, vault: SecretVault) {
        if let Ok(Some(state)) = read_token_file(&self.name, &self.token_path) {
            vault.insert(state.access.expose_secret());
            vault.insert(state.refresh.expose_secret());
        }
        *self.secret_vault.lock().unwrap_or_else(|e| e.into_inner()) = Some(vault);
    }

    fn record_secrets(&self, state: &OAuthTokenState) {
        if let Some(vault) = self
            .secret_vault
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            vault.insert(state.access.expose_secret());
            vault.insert(state.refresh.expose_secret());
        }
    }

    pub fn with_folder_access(mut self, access: Arc<dyn FolderAccess>) -> Self {
        self.folder_access = access;
        self
    }

    pub fn with_lock_timeout(mut self, timeout: Duration) -> Self {
        self.lock_timeout = timeout;
        self
    }

    pub fn with_refresh_http_timeout(mut self, timeout: Duration) -> Self {
        self.refresh_http_timeout = timeout;
        self
    }

    pub fn with_refresh_leeway_secs(mut self, leeway_secs: u64) -> Self {
        self.refresh_leeway_secs = leeway_secs;
        self
    }

    pub fn with_clock(mut self, clock: UnixClock) -> Self {
        self.clock = clock;
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn subscriptions_dir(&self) -> &Path {
        &self.subscriptions_dir
    }

    pub fn token_path(&self) -> &Path {
        &self.token_path
    }

    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }

    pub fn usage_path(&self) -> &Path {
        &self.usage_path
    }

    pub fn now_unix(&self) -> u64 {
        (self.clock)()
    }

    /// Read the current token state without modifying anything (`None` if not logged in).
    pub async fn status(&self) -> Result<Option<OAuthTokenState>, SubscriptionError> {
        let path = self.token_path.clone();
        let name = self.name.clone();
        tokio::task::spawn_blocking(move || read_token_file(&name, &path))
            .await
            .map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("status task failed: {e}"),
            })?
    }

    /// Read the cached usage snapshot (`<name>.usage.json`), if present.
    pub async fn read_usage_cache(&self) -> Result<Option<RateLimitSnapshot>, SubscriptionError> {
        let path = self.usage_path.clone();
        let name = self.name.clone();
        tokio::task::spawn_blocking(move || match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<RateLimitSnapshot>(&bytes)
                .map(Some)
                .map_err(|_| SubscriptionError::Json {
                    name,
                    message: "usage cache file is not valid JSON".to_string(),
                }),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(SubscriptionError::Io {
                name,
                message: format!("cannot read '{}': {e}", path.display()),
            }),
        })
        .await
        .map_err(|e| SubscriptionError::Io {
            name: self.name.clone(),
            message: format!("usage cache read task failed: {e}"),
        })?
    }

    /// Run blocking filesystem work in a detached task that owns both locks until completion.
    async fn run_locked_blocking<T, F>(&self, op_name: &'static str, work: F) -> Result<T, SubscriptionError>
    where
        T: Send + 'static,
        F: FnOnce(&TokenStore) -> Result<T, SubscriptionError> + Send + 'static,
    {
        let (in_proc_guard, file_guard) = self.acquire_locks().await?;
        let store = self.clone();
        let name = self.name.clone();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let join_res = tokio::task::spawn_blocking(move || {
                let res = work(&store);
                drop(file_guard);
                drop(in_proc_guard);
                res
            })
            .await;
            let outcome = match join_res {
                Ok(r) => r,
                Err(e) => Err(SubscriptionError::Io {
                    name,
                    message: format!("{op_name} task failed: {e}"),
                }),
            };
            let _ = tx.send(outcome);
        });

        match rx.await {
            Ok(res) => res,
            Err(_) => Err(SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("{op_name} task terminated unexpectedly"),
            }),
        }
    }

    /// Write `<name>.usage.json` atomically under locks, restricting folder ACLs first.
    pub async fn write_usage_cache(&self, snap: RateLimitSnapshot) -> Result<(), SubscriptionError> {
        self.run_locked_blocking("usage cache write", move |store| store.write_usage_locked(&snap))
            .await
    }

    /// Delete `<name>.usage.json` if it exists (under the subscription lock).
    pub async fn delete_usage_cache(&self) -> Result<(), SubscriptionError> {
        self.run_locked_blocking("usage cache delete", |store| {
            remove_if_exists(&store.name, &store.usage_path).map(|_| ())
        })
        .await
    }

    /// Save a fresh login atomically under locks, restricting folder ACLs first and clearing `<name>.usage.json`.
    pub async fn save_login(&self, state: OAuthTokenState) -> Result<(), SubscriptionError> {
        self.record_secrets(&state);
        self.run_locked_blocking("save login", move |store| {
            store.write_token_locked(&state)?;
            remove_if_exists(&store.name, &store.usage_path)?;
            Ok(())
        })
        .await
    }

    /// Remove `<name>.json` and `<name>.usage.json` under the locks. Returns `true` if a token file existed.
    pub async fn logout(&self) -> Result<bool, SubscriptionError> {
        self.run_locked_blocking("logout", |store| {
            sweep_temp_files(&store.subscriptions_dir, &store.name);
            let existed = remove_if_exists(&store.name, &store.token_path)?;
            remove_if_exists(&store.name, &store.usage_path)?;
            Ok(existed)
        })
        .await
    }

    /// Return a valid access token, refreshing if within `refresh_leeway_secs` of expiry.
    pub async fn get_valid_access_token(
        &self,
        refresh_cfg: &OAuthRefreshConfig,
    ) -> Result<Secret, SubscriptionError> {
        self.ensure_valid_token(refresh_cfg, None).await
    }

    /// Refresh after an upstream `401` if the stored token still matches `rejected_access` (or is near expiry).
    pub async fn refresh_after_401(
        &self,
        rejected_access: &Secret,
        refresh_cfg: &OAuthRefreshConfig,
    ) -> Result<Secret, SubscriptionError> {
        self.ensure_valid_token(refresh_cfg, Some(rejected_access)).await
    }

    async fn ensure_valid_token(
        &self,
        refresh_cfg: &OAuthRefreshConfig,
        rejected_access: Option<&Secret>,
    ) -> Result<Secret, SubscriptionError> {
        let (in_proc_guard, file_guard) = self.acquire_locks().await?;

        let name = self.name.clone();
        let token_path = self.token_path.clone();
        let state = tokio::task::spawn_blocking(move || read_token_file(&name, &token_path))
            .await
            .map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("read token task failed: {e}"),
            })??;

        let Some(state) = state else {
            return Err(SubscriptionError::NotLoggedIn {
                name: self.name.clone(),
            });
        };
        self.record_secrets(&state);

        let now = (self.clock)();
        let expiring_soon = now.saturating_add(self.refresh_leeway_secs) >= state.expires_at_unix;
        let matches_rejected = rejected_access.is_some_and(|rej| state.access == *rej);
        if !expiring_soon && !matches_rejected {
            return Ok(state.access);
        }

        // Run the HTTP refresh + atomic replacement in a detached task that owns both locks,
        // so dropping the caller cannot cancel a refresh-token rotation mid-flight.
        let store = self.clone();
        let cfg = refresh_cfg.clone();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let res = store.refresh_and_persist_locked(state, cfg).await;
            drop(file_guard);
            drop(in_proc_guard);
            let _ = tx.send(res);
        });

        match rx.await {
            Ok(res) => res,
            Err(_) => Err(SubscriptionError::Http {
                name: self.name.clone(),
                message: "refresh task terminated unexpectedly".to_string(),
            }),
        }
    }

    async fn post_oauth_token_request(
        &self,
        token_url: &str,
        body_style: OAuthBodyStyle,
        user_agent: Option<&str>,
        op_label: &str,
        params: &[(&str, &str)],
    ) -> Result<(StatusCode, bytes::Bytes), SubscriptionError> {
        let (body_bytes, content_type) = encode_token_request_body(&self.name, op_label, body_style, params)?;

        let deadline = tokio::time::Instant::now() + self.refresh_http_timeout;
        let mut req = self
            .http
            .post(token_url)
            .header("Content-Type", content_type)
            .header("Accept", "application/json");
        if let Some(ua) = user_agent.filter(|s| !s.is_empty()) {
            req = req.header("User-Agent", ua);
        }

        let resp = tokio::time::timeout_at(deadline, req.body(body_bytes).send())
            .await
            .map_err(|_| SubscriptionError::Http {
                name: self.name.clone(),
                message: format!(
                    "{op_label} timed out after {} s",
                    self.refresh_http_timeout.as_secs()
                ),
            })?
            .map_err(|e| SubscriptionError::Http {
                name: self.name.clone(),
                message: e.without_url().to_string(),
            })?;

        let status = resp.status();
        let bytes = tokio::time::timeout_at(deadline, resp.bytes())
            .await
            .map_err(|_| SubscriptionError::Http {
                name: self.name.clone(),
                message: format!("{op_label} body timed out"),
            })?
            .map_err(|e| SubscriptionError::Http {
                name: self.name.clone(),
                message: e.without_url().to_string(),
            })?;

        Ok((status, bytes))
    }

    async fn refresh_and_persist_locked(
        &self,
        current: OAuthTokenState,
        cfg: OAuthRefreshConfig,
    ) -> Result<Secret, SubscriptionError> {
        let mut params: Vec<(&str, &str)> = vec![
            ("grant_type", "refresh_token"),
            ("client_id", &cfg.client_id),
            ("refresh_token", current.refresh.expose_secret()),
        ];
        if let Some(secret) = &cfg.client_secret {
            params.push(("client_secret", secret.expose_secret()));
        }

        let (status, bytes) = self
            .post_oauth_token_request(
                &cfg.token_url,
                cfg.body_style,
                cfg.user_agent.as_deref(),
                "token refresh",
                &params,
            )
            .await?;

        if !status.is_success() {
            let code = extract_oauth_error_code(&bytes);
            if code == "invalid_grant" {
                // Leave the token file on disk for `logout` to remove (Decision 3).
                return Err(SubscriptionError::LoggedOut {
                    name: self.name.clone(),
                });
            }
            return Err(SubscriptionError::OAuthStatus {
                name: self.name.clone(),
                status: status.as_u16(),
                code,
            });
        }

        let parsed: RefreshTokenResponse =
            serde_json::from_slice(&bytes).map_err(|_| SubscriptionError::Json {
                name: self.name.clone(),
                message: "token refresh response is not valid JSON".to_string(),
            })?;
        if parsed.access_token.trim().is_empty() {
            return Err(SubscriptionError::Json {
                name: self.name.clone(),
                message: "token refresh response carried an empty access_token".to_string(),
            });
        }

        let next_refresh = if cfg.rotating_refresh {
            parsed
                .refresh_token
                .filter(|s| !s.trim().is_empty())
                .map(Secret::new)
                .unwrap_or(current.refresh)
        } else {
            current.refresh
        };

        let next_state = OAuthTokenState {
            access: Secret::new(parsed.access_token),
            refresh: next_refresh,
            expires_at_unix: (self.clock)().saturating_add(parsed.expires_in),
            account_label: current.account_label,
            project_id: current.project_id,
            eligibility: current.eligibility,
        };

        let store = self.clone();
        self.record_secrets(&next_state);
        let access_ret = next_state.access.clone();
        tokio::task::spawn_blocking(move || store.write_token_locked(&next_state))
            .await
            .map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("write token task failed: {e}"),
            })??;

        Ok(access_ret)
    }

    async fn acquire_locks(&self) -> Result<(OwnedMutexGuard<()>, FileLockGuard), SubscriptionError> {
        let deadline = tokio::time::Instant::now() + self.lock_timeout;
        let in_proc_guard = tokio::time::timeout_at(deadline, Arc::clone(&self.in_process_lock).lock_owned())
            .await
            .map_err(|_| SubscriptionError::LockTimeout {
                name: self.name.clone(),
            })?;

        let dir = self.subscriptions_dir.clone();
        let lock_path = self.lock_path.clone();
        let name = self.name.clone();
        let mut backoff = Duration::from_millis(10);

        loop {
            let dir_c = dir.clone();
            let lock_c = lock_path.clone();
            let name_c = name.clone();
            let attempt =
                tokio::task::spawn_blocking(move || try_acquire_file_lock(&name_c, &dir_c, &lock_c))
                    .await
                    .map_err(|e| SubscriptionError::Io {
                        name: name.clone(),
                        message: format!("lock task failed: {e}"),
                    })??;

            if let Some(guard) = attempt {
                return Ok((in_proc_guard, guard));
            }

            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(SubscriptionError::LockTimeout { name });
            }
            let wait = backoff.min(deadline.saturating_duration_since(now));
            tokio::time::sleep(wait).await;
            backoff = (backoff * 2).min(Duration::from_millis(200));
        }
    }

    fn write_token_locked(&self, state: &OAuthTokenState) -> Result<(), SubscriptionError> {
        let bytes = serde_json::to_vec_pretty(state).map_err(|e| SubscriptionError::Json {
            name: self.name.clone(),
            message: format!("cannot serialize token state: {e}"),
        })?;
        self.write_atomic_file_locked(&self.token_path, &bytes)
    }

    fn write_usage_locked(&self, snap: &RateLimitSnapshot) -> Result<(), SubscriptionError> {
        let bytes = serde_json::to_vec_pretty(snap).map_err(|e| SubscriptionError::Json {
            name: self.name.clone(),
            message: format!("cannot serialize usage snapshot: {e}"),
        })?;
        self.write_atomic_file_locked(&self.usage_path, &bytes)
    }

    fn write_atomic_file_locked(&self, dst: &Path, bytes: &[u8]) -> Result<(), SubscriptionError> {
        std::fs::create_dir_all(&self.subscriptions_dir).map_err(|e| SubscriptionError::Io {
            name: self.name.clone(),
            message: format!("cannot create '{}': {e}", self.subscriptions_dir.display()),
        })?;

        // Restrict folder access BEFORE any temp file is created (Decision 6).
        self.folder_access
            .restrict_dir(&self.subscriptions_dir)
            .map_err(SubscriptionError::FolderAccess)?;

        sweep_temp_files(&self.subscriptions_dir, &self.name);

        let suffix: [u8; 8] = rand::random();
        let hex: String = suffix.iter().map(|b| format!("{b:02x}")).collect();
        let tmp_path = self.subscriptions_dir.join(format!("{}.{hex}.tmp", self.name));

        let write_res = (|| -> Result<(), SubscriptionError> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
                .map_err(|e| SubscriptionError::Io {
                    name: self.name.clone(),
                    message: format!("cannot create '{}': {e}", tmp_path.display()),
                })?;
            file.write_all(bytes).map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("cannot write '{}': {e}", tmp_path.display()),
            })?;
            file.flush().map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("cannot flush '{}': {e}", tmp_path.display()),
            })?;
            file.sync_all().map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("cannot sync '{}': {e}", tmp_path.display()),
            })?;
            drop(file);

            self.folder_access
                .restrict_file(&tmp_path)
                .map_err(SubscriptionError::FolderAccess)?;

            rename_with_retry(&tmp_path, dst).map_err(|e| SubscriptionError::Io {
                name: self.name.clone(),
                message: format!("cannot replace '{}': {e}", dst.display()),
            })?;
            Ok(())
        })();

        if write_res.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_res
    }
}

fn encode_token_request_body(
    name: &str,
    op_label: &str,
    style: OAuthBodyStyle,
    params: &[(&str, &str)],
) -> Result<(Vec<u8>, &'static str), SubscriptionError> {
    match style {
        OAuthBodyStyle::Json => {
            let mut map = serde_json::Map::with_capacity(params.len());
            for (k, v) in params {
                map.insert((*k).to_string(), serde_json::Value::String((*v).to_string()));
            }
            let bytes =
                serde_json::to_vec(&serde_json::Value::Object(map)).map_err(|e| SubscriptionError::Json {
                    name: name.to_string(),
                    message: format!("cannot serialize {op_label} request: {e}"),
                })?;
            Ok((bytes, "application/json"))
        }
        OAuthBodyStyle::Form => {
            let mut url = reqwest::Url::parse("http://localhost").map_err(|e| SubscriptionError::Http {
                name: name.to_string(),
                message: format!("cannot encode {op_label} request: {e}"),
            })?;
            {
                let mut qp = url.query_pairs_mut();
                for (k, v) in params {
                    qp.append_pair(k, v);
                }
            }
            Ok((
                url.query().unwrap_or("").as_bytes().to_vec(),
                "application/x-www-form-urlencoded",
            ))
        }
    }
}

#[derive(Deserialize)]
struct RefreshTokenResponse {
    access_token: String,
    expires_in: u64,
    #[serde(default)]
    refresh_token: Option<String>,
}

/// Extract a short OAuth error code from an error JSON body without echoing raw secrets.
pub(crate) fn extract_oauth_error_code(bytes: &[u8]) -> String {
    #[derive(Deserialize)]
    struct FlatErr {
        error: Option<serde_json::Value>,
    }
    if let Ok(parsed) = serde_json::from_slice::<FlatErr>(bytes)
        && let Some(err) = parsed.error
    {
        if let Some(s) = err.as_str() {
            return sanitize_error_code(s);
        }
        if let Some(t) = err.get("type").and_then(|v| v.as_str()) {
            return sanitize_error_code(t);
        }
    }
    "oauth_error".to_string()
}

fn sanitize_error_code(s: &str) -> String {
    let clean: String = s
        .chars()
        .take(48)
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect();
    if clean.is_empty() {
        "oauth_error".to_string()
    } else {
        clean
    }
}

fn try_acquire_file_lock(
    name: &str,
    dir: &Path,
    lock_path: &Path,
) -> Result<Option<FileLockGuard>, SubscriptionError> {
    std::fs::create_dir_all(dir).map_err(|e| SubscriptionError::Io {
        name: name.to_string(),
        message: format!("cannot create '{}': {e}", dir.display()),
    })?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| SubscriptionError::Io {
            name: name.to_string(),
            message: format!("cannot open lock file '{}': {e}", lock_path.display()),
        })?;
    match file.try_lock() {
        Ok(()) => Ok(Some(FileLockGuard { file })),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(SubscriptionError::Io {
            name: name.to_string(),
            message: format!("cannot lock '{}': {e}", lock_path.display()),
        }),
    }
}

fn read_token_file(name: &str, path: &Path) -> Result<Option<OAuthTokenState>, SubscriptionError> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice::<OAuthTokenState>(&bytes)
            .map(Some)
            .map_err(|_| SubscriptionError::Json {
                name: name.to_string(),
                message: "token file is not valid JSON".to_string(),
            }),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(SubscriptionError::Io {
            name: name.to_string(),
            message: format!("cannot read '{}': {e}", path.display()),
        }),
    }
}

fn remove_if_exists(name: &str, path: &Path) -> Result<bool, SubscriptionError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(SubscriptionError::Io {
            name: name.to_string(),
            message: format!("cannot remove '{}': {e}", path.display()),
        }),
    }
}

fn sweep_temp_files(dir: &Path, name: &str) {
    let prefix = format!("{name}.");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let s = file_name.to_string_lossy();
        if s.starts_with(&prefix) && s.ends_with(".tmp") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

pub(crate) fn rename_with_retry(src: &Path, dst: &Path) -> std::io::Result<()> {
    let mut attempt = 0;
    loop {
        match std::fs::rename(src, dst) {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 10 && is_transient_rename_error(&e) => {
                attempt += 1;
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(e) => return Err(e),
        }
    }
}

fn is_transient_rename_error(err: &std::io::Error) -> bool {
    if err.kind() == ErrorKind::PermissionDenied {
        return true;
    }
    #[cfg(windows)]
    {
        matches!(err.raw_os_error(), Some(5 | 32 | 33))
    }
    #[cfg(not(windows))]
    {
        false
    }
}

// ---------------------------------------------------------------------------
// PKCE OAuth 2.0 login (loopback + headless paste + code exchange)
// ---------------------------------------------------------------------------

/// Default timeout while waiting for the browser callback during loopback login.
pub const DEFAULT_LOGIN_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum byte length accepted for headless authorization code/URL paste input (16 KiB).
pub const MAX_HEADLESS_PASTE_BYTES: usize = 16 * 1024;

/// Generated PKCE verifier/challenge and independent CSRF `state`.
///
/// `Debug` redacts `verifier` and `state`.
#[derive(Clone)]
pub struct PkcePair {
    pub verifier: Secret,
    pub challenge: String,
    pub state: Secret,
}

impl fmt::Debug for PkcePair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PkcePair")
            .field("verifier", &"<redacted>")
            .field("challenge", &self.challenge)
            .field("state", &"<redacted>")
            .finish()
    }
}

impl PkcePair {
    /// Generate a 32-byte random verifier, its S256 challenge, and a distinct 32-byte random state.
    pub fn generate() -> Self {
        let verifier_bytes: [u8; 32] = rand::random();
        let verifier = Secret::new(URL_SAFE_NO_PAD.encode(verifier_bytes));
        let digest = Sha256::digest(verifier.as_bytes());
        let challenge = URL_SAFE_NO_PAD.encode(digest);
        let mut state = loop {
            let state_bytes: [u8; 32] = rand::random();
            let candidate = URL_SAFE_NO_PAD.encode(state_bytes);
            if !verifier.constant_time_eq(&candidate) {
                break Secret::new(candidate);
            }
        };
        let _ = &mut state;
        Self {
            verifier,
            challenge,
            state,
        }
    }
}

/// Launches the user's browser for interactive OAuth login (mockable in tests).
pub trait BrowserOpener: Send + Sync {
    fn open(&self, url: &str) -> Result<(), String>;
}

/// Production [`BrowserOpener`] (`rundll32.exe url.dll,FileProtocolHandler` on Windows, no shell).
#[derive(Debug, Default)]
pub struct SystemBrowserOpener;

impl BrowserOpener for SystemBrowserOpener {
    fn open(&self, url: &str) -> Result<(), String> {
        #[cfg(windows)]
        {
            let system_root = std::env::var_os("SystemRoot")
                .filter(|v| !v.is_empty())
                .ok_or_else(|| "SystemRoot environment variable is not set".to_string())?;
            let rundll32 = PathBuf::from(system_root).join("System32").join("rundll32.exe");
            std::process::Command::new(&rundll32)
                .arg("url.dll,FileProtocolHandler")
                .arg(url)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .map(|_| ())
                .map_err(|e| format!("failed to launch '{}': {e}", rundll32.display()))
        }
        #[cfg(target_os = "macos")]
        {
            std::process::Command::new("open")
                .arg(url)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .map(|_| ())
                .map_err(|e| format!("failed to launch 'open': {e}"))
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            std::process::Command::new("xdg-open")
                .arg(url)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .map(|_| ())
                .map_err(|e| format!("failed to launch 'xdg-open': {e}"))
        }
    }
}

/// Static OAuth login parameters and provider flavour for a provider.
#[derive(Clone)]
pub struct OAuthLoginConfig {
    pub authorize_url: String,
    pub token_url: String,
    pub client_id: String,
    pub client_secret: Option<Secret>,
    pub scopes: String,
    pub preferred_port: u16,
    pub callback_path: String,
    pub headless_redirect_url: String,
    pub login_timeout: Duration,
    pub body_style: OAuthBodyStyle,
    pub user_agent: Option<String>,
    pub extra_auth_params: Vec<(String, String)>,
}

impl fmt::Debug for OAuthLoginConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthLoginConfig")
            .field("authorize_url", &self.authorize_url)
            .field("token_url", &self.token_url)
            .field("client_id", &"<redacted>")
            .field(
                "client_secret",
                &self.client_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("scopes", &self.scopes)
            .field("preferred_port", &self.preferred_port)
            .field("callback_path", &self.callback_path)
            .field("headless_redirect_url", &self.headless_redirect_url)
            .field("login_timeout", &self.login_timeout)
            .field("body_style", &self.body_style)
            .field("user_agent", &self.user_agent)
            .field("extra_auth_params", &self.extra_auth_params)
            .finish()
    }
}

/// Build the OAuth authorize URL with PKCE S256 parameters.
pub fn build_authorize_url(
    cfg: &OAuthLoginConfig,
    redirect_uri: &str,
    pkce: &PkcePair,
) -> Result<String, SubscriptionError> {
    let mut url = reqwest::Url::parse(&cfg.authorize_url).map_err(|e| SubscriptionError::Http {
        name: "oauth".to_string(),
        message: format!("invalid authorize URL: {e}"),
    })?;
    {
        let mut qp = url.query_pairs_mut();
        for (k, v) in &cfg.extra_auth_params {
            qp.append_pair(k, v);
        }
        qp.append_pair("client_id", &cfg.client_id)
            .append_pair("response_type", "code")
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("scope", &cfg.scopes)
            .append_pair("code_challenge", &pkce.challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", pkce.state.expose_secret());
    }
    Ok(url.into())
}

/// Parse a headless paste (URL, query string, `code#state`, or bare `code`)
/// and check `state` when present. Rejects inputs larger than 16 KiB.
pub fn parse_headless_paste(
    raw: &str,
    expected_state: &Secret,
) -> Result<(Secret, Secret), SubscriptionError> {
    if raw.len() > MAX_HEADLESS_PASTE_BYTES {
        return Err(SubscriptionError::PasteTooLarge {
            max_bytes: MAX_HEADLESS_PASTE_BYTES,
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SubscriptionError::MissingCode);
    }

    if let Some(query) = extract_query_string(trimmed) {
        let parsed = reqwest::Url::parse(&format!("http://localhost/oauth-callback?{query}"))
            .map_err(|_| SubscriptionError::MissingCode)?;
        let mut error: Option<String> = None;
        let mut code: Option<String> = None;
        let mut pasted_state: Option<String> = None;
        for (k, v) in parsed.query_pairs() {
            match k.as_ref() {
                "error" if !v.is_empty() => error = Some(v.into_owned()),
                "code" => code = Some(v.into_owned()),
                "state" => pasted_state = Some(v.into_owned()),
                _ => {}
            }
        }
        if let Some(err) = error {
            return Err(SubscriptionError::OAuthStatus {
                name: "oauth".to_string(),
                status: 400,
                code: sanitize_error_code(&err),
            });
        }
        if let Some(st) = pasted_state
            && !expected_state.constant_time_eq(&st)
        {
            return Err(SubscriptionError::StateMismatch);
        }
        let code = code
            .filter(|c| !c.is_empty())
            .ok_or(SubscriptionError::MissingCode)?;
        return Ok((Secret::new(code), expected_state.clone()));
    }

    if let Some((code, pasted_state)) = trimmed.split_once('#') {
        if code.is_empty() {
            return Err(SubscriptionError::MissingCode);
        }
        if !expected_state.constant_time_eq(pasted_state) {
            return Err(SubscriptionError::StateMismatch);
        }
        Ok((Secret::new(code), expected_state.clone()))
    } else {
        Ok((Secret::new(trimmed), expected_state.clone()))
    }
}

fn extract_query_string(trimmed: &str) -> Option<&str> {
    if let Some((_, after_q)) = trimmed.split_once('?') {
        return Some(after_q);
    }
    if trimmed
        .split('&')
        .any(|part| part.starts_with("code=") || part.starts_with("state=") || part.starts_with("error="))
    {
        return Some(trimmed);
    }
    None
}

fn normalize_callback_path(callback_path: &str) -> String {
    if callback_path.is_empty() {
        "/callback".to_string()
    } else if callback_path.starts_with('/') {
        callback_path.to_string()
    } else {
        format!("/{callback_path}")
    }
}

/// Bind `127.0.0.1:<preferred_port>`, falling back to an ephemeral port `127.0.0.1:0` if busy.
pub async fn bind_loopback_listener(
    name: &str,
    preferred_port: u16,
    callback_path: &str,
) -> Result<(tokio::net::TcpListener, String), SubscriptionError> {
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", preferred_port)).await {
        Ok(l) => l,
        Err(_) if preferred_port != 0 => {
            tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .map_err(|e| SubscriptionError::Io {
                    name: name.to_string(),
                    message: format!("cannot bind loopback OAuth listener: {e}"),
                })?
        }
        Err(e) => {
            return Err(SubscriptionError::Io {
                name: name.to_string(),
                message: format!("cannot bind loopback OAuth listener: {e}"),
            });
        }
    };
    let port = listener
        .local_addr()
        .map_err(|e| SubscriptionError::Io {
            name: name.to_string(),
            message: format!("cannot read loopback listener address: {e}"),
        })?
        .port();
    let path = normalize_callback_path(callback_path);
    Ok((listener, format!("http://localhost:{port}{path}")))
}

#[derive(Deserialize)]
struct ExchangeTokenResponse {
    access_token: String,
    refresh_token: String,
    expires_in: u64,
}

/// Exchange an authorization code for OAuth tokens and save them in `store`.
pub async fn exchange_and_save(
    store: &TokenStore,
    cfg: &OAuthLoginConfig,
    code: &Secret,
    state: &Secret,
    verifier: &Secret,
    redirect_uri: &str,
) -> Result<OAuthTokenState, SubscriptionError> {
    let mut params: Vec<(&str, &str)> = vec![
        ("grant_type", "authorization_code"),
        ("client_id", &cfg.client_id),
        ("code", code.expose_secret()),
        ("redirect_uri", redirect_uri),
        ("code_verifier", verifier.expose_secret()),
    ];
    // Claude's JSON token endpoint requires `state`; standard form-encoded OAuth2 endpoints omit it.
    if cfg.body_style == OAuthBodyStyle::Json {
        params.push(("state", state.expose_secret()));
    }
    if let Some(secret) = &cfg.client_secret {
        params.push(("client_secret", secret.expose_secret()));
    }

    let (status, bytes) = store
        .post_oauth_token_request(
            &cfg.token_url,
            cfg.body_style,
            cfg.user_agent.as_deref(),
            "token exchange",
            &params,
        )
        .await?;

    if !status.is_success() {
        let code = extract_oauth_error_code(&bytes);
        return Err(SubscriptionError::OAuthStatus {
            name: store.name.clone(),
            status: status.as_u16(),
            code,
        });
    }

    let parsed: ExchangeTokenResponse =
        serde_json::from_slice(&bytes).map_err(|_| SubscriptionError::Json {
            name: store.name.clone(),
            message: "token exchange response is not valid JSON".to_string(),
        })?;
    if parsed.access_token.trim().is_empty() || parsed.refresh_token.trim().is_empty() {
        return Err(SubscriptionError::Json {
            name: store.name.clone(),
            message: "token exchange response carried an empty token".to_string(),
        });
    }

    let token_state = OAuthTokenState {
        access: Secret::new(parsed.access_token),
        refresh: Secret::new(parsed.refresh_token),
        expires_at_unix: (store.clock)().saturating_add(parsed.expires_in),
        account_label: None,
        project_id: None,
        eligibility: None,
    };
    store.save_login(token_state.clone()).await?;
    Ok(token_state)
}

type CallbackTx = Arc<std::sync::Mutex<Option<oneshot::Sender<Result<Secret, SubscriptionError>>>>>;

#[derive(Clone)]
struct CallbackState {
    expected_state: Secret,
    tx: CallbackTx,
}

/// Interactive loopback PKCE login: prints URL, opens browser, awaits callback, exchanges code, saves token.
pub async fn run_loopback_login(
    store: &TokenStore,
    cfg: &OAuthLoginConfig,
    browser: &dyn BrowserOpener,
    out: &mut (dyn Write + Send),
) -> Result<OAuthTokenState, SubscriptionError> {
    let pkce = PkcePair::generate();
    let callback_path = normalize_callback_path(&cfg.callback_path);
    let (listener, redirect_uri) =
        bind_loopback_listener(&store.name, cfg.preferred_port, &callback_path).await?;
    let auth_url = build_authorize_url(cfg, &redirect_uri, &pkce)?;

    let (result_tx, result_rx) = oneshot::channel();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let cb_state = CallbackState {
        expected_state: pkce.state.clone(),
        tx: Arc::new(std::sync::Mutex::new(Some(result_tx))),
    };

    let app = Router::new()
        .route(
            &callback_path,
            get(
                |State(st): State<CallbackState>, Query(params): Query<HashMap<String, String>>| async move {
                    let has_error = params.get("error").is_some_and(|e| !e.is_empty());
                    let code = params.get("code").filter(|c| !c.is_empty());
                    let state_ok = params
                        .get("state")
                        .is_some_and(|s| st.expected_state.constant_time_eq(s));

                    if has_error || code.is_none() || !state_ok {
                        let err = if has_error {
                            SubscriptionError::OAuthStatus {
                                name: "oauth".to_string(),
                                status: 400,
                                code: params
                                    .get("error")
                                    .map(|s| sanitize_error_code(s))
                                    .unwrap_or_else(|| "oauth_error".to_string()),
                            }
                        } else if code.is_none() {
                            SubscriptionError::MissingCode
                        } else {
                            SubscriptionError::StateMismatch
                        };
                        if let Some(tx) = st.tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
                            let _ = tx.send(Err(err));
                        }
                        return (StatusCode::BAD_REQUEST, "OAuth failed or state mismatch.").into_response();
                    }

                    let code = Secret::new(code.expect("checked above").clone());
                    if let Some(tx) = st.tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        let _ = tx.send(Ok(code));
                    }
                    (
                        StatusCode::OK,
                        Html("<h1>Login complete</h1><p>You can close this tab and return to the terminal.</p>"),
                    )
                        .into_response()
                },
            ),
        )
        .fallback(|| async { (StatusCode::NOT_FOUND, "Not found") })
        .with_state(cb_state);

    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let _ = writeln!(out, "Open this URL to log in:\n{auth_url}\n");
    let _ = out.flush();
    if let Err(err) = browser.open(&auth_url) {
        let _ = writeln!(
            out,
            "Could not open browser automatically ({err}). Open the URL above manually."
        );
        let _ = out.flush();
    }

    let code = match tokio::time::timeout(cfg.login_timeout, result_rx).await {
        Ok(Ok(Ok(code))) => code,
        Ok(Ok(Err(e))) => {
            shutdown_loopback_server(shutdown_tx, server_handle).await;
            return Err(e);
        }
        Ok(Err(_)) | Err(_) => {
            shutdown_loopback_server(shutdown_tx, server_handle).await;
            return Err(SubscriptionError::LoginTimeout);
        }
    };

    shutdown_loopback_server(shutdown_tx, server_handle).await;

    exchange_and_save(store, cfg, &code, &pkce.state, &pkce.verifier, &redirect_uri).await
}

async fn shutdown_loopback_server(
    shutdown_tx: oneshot::Sender<()>,
    mut server_handle: tokio::task::JoinHandle<()>,
) {
    let _ = shutdown_tx.send(());
    if tokio::time::timeout(Duration::from_secs(2), &mut server_handle)
        .await
        .is_err()
    {
        server_handle.abort();
        let _ = server_handle.await;
    }
}

/// Headless PKCE login: prints URL, reads `code#state` or bare `code` from `input`, exchanges code, saves token.
pub async fn run_headless_login(
    store: &TokenStore,
    cfg: &OAuthLoginConfig,
    input: &mut (dyn BufRead + Send),
    out: &mut (dyn Write + Send),
) -> Result<OAuthTokenState, SubscriptionError> {
    let pkce = PkcePair::generate();
    let redirect_uri = &cfg.headless_redirect_url;
    let auth_url = build_authorize_url(cfg, redirect_uri, &pkce)?;

    let _ = writeln!(out, "Open this URL in any browser to log in:\n{auth_url}\n");
    let _ = write!(
        out,
        "Paste the authorization code or redirected URL and press Enter: "
    );
    let _ = out.flush();

    let mut raw_bytes = Vec::new();
    let limit = (MAX_HEADLESS_PASTE_BYTES + 1) as u64;
    std::io::Read::take(&mut *input, limit)
        .read_until(b'\n', &mut raw_bytes)
        .map_err(|e| SubscriptionError::Io {
            name: store.name.clone(),
            message: format!("cannot read pasted authorization code: {e}"),
        })?;
    if raw_bytes.len() > MAX_HEADLESS_PASTE_BYTES {
        return Err(SubscriptionError::PasteTooLarge {
            max_bytes: MAX_HEADLESS_PASTE_BYTES,
        });
    }
    let line = if raw_bytes.is_empty() {
        // Fallback for custom `BufRead` mocks (e.g. Claude's test reader) that only override `read_line`.
        let mut fallback = String::new();
        input
            .read_line(&mut fallback)
            .map_err(|e| SubscriptionError::Io {
                name: store.name.clone(),
                message: format!("cannot read pasted authorization code: {e}"),
            })?;
        fallback
    } else {
        String::from_utf8(raw_bytes).map_err(|_| SubscriptionError::Io {
            name: store.name.clone(),
            message: "pasted authorization input is not valid UTF-8".to_string(),
        })?
    };

    let (code, state) = parse_headless_paste(&line, &pkce.state)?;
    exchange_and_save(store, cfg, &code, &state, &pkce.verifier, redirect_uri).await
}
