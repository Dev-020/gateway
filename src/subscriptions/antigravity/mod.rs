//! Antigravity (Google Cloud Code Assist) subscription OAuth login, project discovery, usage reader, and catalog.

pub mod translate;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use serde::Deserialize;
use serde_json::{Value, json};

use super::effort::{self, EffortLevel, EffortRecord};
use super::oauth::{
    BrowserOpener, DEFAULT_LOGIN_TIMEOUT, OAuthBodyStyle, OAuthLoginConfig, OAuthRefreshConfig,
    OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore, run_headless_login,
    run_loopback_login,
};
use super::{
    SubscriptionAttempt, SubscriptionError, SubscriptionProvider, SubscriptionRequest, UsageReport,
    UsageSource, UsageWindow, fallback_cached_usage, format_eligibility_status, parse_rfc3339_unix,
    set_upstream_header,
};
use crate::api::errors::OpenAiErrorResponse;
use crate::api::sse::{current_epoch_seconds, format_sse_error};
use crate::config::{ProfileConfig, SubscriptionConfig, ThinkingOutputMode};
use crate::passthrough::{Clock, DEFAULT_MODEL_CACHE_TTL};
use crate::secret::{Secret, SecretVault};
use crate::traffic::http::{HttpAttemptGuard, UpstreamCapture, http_failure_code};
use translate::{ResponseAggregator, SseFrameDecoder, StreamTranslator};

pub const ANTIGRAVITY_AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
pub const ANTIGRAVITY_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
pub const ANTIGRAVITY_BASE_URLS: [&str; 2] = [
    "https://daily-cloudcode-pa.googleapis.com",
    "https://cloudcode-pa.googleapis.com",
];
pub const ANTIGRAVITY_LOOPBACK_PORT: u16 = 51121;
pub const ANTIGRAVITY_CALLBACK_PATH: &str = "/oauth-callback";
pub const ANTIGRAVITY_HEADLESS_REDIRECT_URL: &str = "http://localhost:51121/oauth-callback";

/// Public Antigravity desktop OAuth client constants shipped by Google's own client
/// (copied from `pi-antigravity/src/auth/oauth.ts`). Never logged, returned in errors, or shown in `Debug`.
pub const ANTIGRAVITY_CLIENT_ID: &str =
    "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
/// Companion public desktop OAuth client constant from `pi-antigravity/src/auth/oauth.ts`.
/// Never logged, returned in errors, or shown in `Debug`.
pub const ANTIGRAVITY_CLIENT_SECRET: &str = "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";

pub const ANTIGRAVITY_SCOPES: &str = "https://www.googleapis.com/auth/aicode \
https://www.googleapis.com/auth/cloud-platform \
https://www.googleapis.com/auth/userinfo.email \
https://www.googleapis.com/auth/userinfo.profile \
https://www.googleapis.com/auth/cclog \
https://www.googleapis.com/auth/experimentsandconfigs";

/// CLI User-Agent sent to Cloud Code Assist endpoints.
///
/// The CLI version in this string gates which models `fetchAvailableModels` returns
/// (probe A0 confirmed `1.4.0` exposes 31 models including `gemini-4-*`, while `1.2.4` hides them).
pub const ANTIGRAVITY_CLI_USER_AGENT: &str =
    "antigravity/cli/1.4.0 (aidev_client; os_type=linux; arch=amd64; cl=982146307; auth_method=consumer)";

const API_HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const MODELS_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const MODELS_FAILURE_BACKOFF: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

const LOAD_CODE_ASSIST_PATH: &str = "/v1internal:loadCodeAssist";
const FETCH_AVAILABLE_MODELS_PATH: &str = "/v1internal:fetchAvailableModels";
const RETRIEVE_USER_QUOTA_SUMMARY_PATH: &str = "/v1internal:retrieveUserQuotaSummary";
const STREAM_GENERATE_CONTENT_PATH: &str = "/v1internal:streamGenerateContent?alt=sse";

/// Endpoints and OAuth client settings for Antigravity subscriptions.
///
/// Production always uses the built-in constants; tests inject mock URLs via this struct.
/// `Debug` redacts `client_id` and `client_secret`.
#[derive(Clone)]
pub struct AntigravityEndpoints {
    pub authorize_url: String,
    pub token_url: String,
    pub base_urls: Vec<String>,
    pub headless_redirect_url: String,
    pub loopback_port: u16,
    pub client_id: String,
    pub client_secret: String,
    pub scopes: String,
}

impl fmt::Debug for AntigravityEndpoints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravityEndpoints")
            .field("authorize_url", &self.authorize_url)
            .field("token_url", &self.token_url)
            .field("base_urls", &self.base_urls)
            .field("headless_redirect_url", &self.headless_redirect_url)
            .field("loopback_port", &self.loopback_port)
            .field("client_id", &"<redacted>")
            .field("client_secret", &"<redacted>")
            .field("scopes", &self.scopes)
            .finish()
    }
}

impl Default for AntigravityEndpoints {
    fn default() -> Self {
        Self {
            authorize_url: ANTIGRAVITY_AUTHORIZE_URL.to_string(),
            token_url: ANTIGRAVITY_TOKEN_URL.to_string(),
            base_urls: ANTIGRAVITY_BASE_URLS.iter().map(|s| (*s).to_string()).collect(),
            headless_redirect_url: ANTIGRAVITY_HEADLESS_REDIRECT_URL.to_string(),
            loopback_port: ANTIGRAVITY_LOOPBACK_PORT,
            client_id: ANTIGRAVITY_CLIENT_ID.to_string(),
            client_secret: ANTIGRAVITY_CLIENT_SECRET.to_string(),
            scopes: ANTIGRAVITY_SCOPES.to_string(),
        }
    }
}

/// Model family derived from the Antigravity catalog model ID prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AntigravityModelFamily {
    Gemini,
    Claude,
    Other,
}

impl AntigravityModelFamily {
    pub fn from_model_id(id: &str) -> Self {
        if id.starts_with("gemini-") {
            Self::Gemini
        } else if id.starts_with("claude-") {
            Self::Claude
        } else {
            Self::Other
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Gemini => "gemini",
            Self::Claude => "claude",
            Self::Other => "other",
        }
    }
}

/// Filtered chat model entry returned by `fetchAvailableModels`.
#[derive(Debug, Clone, PartialEq)]
pub struct AntigravityModelInfo {
    pub id: String,
    pub family: AntigravityModelFamily,
    pub display_name: Option<String>,
    pub supports_thinking: bool,
    pub supports_images: bool,
    pub max_tokens: Option<usize>,
    pub max_output_tokens: Option<usize>,
    pub quota_remaining_fraction: Option<f64>,
    pub quota_reset_time: Option<String>,
}

impl AntigravityModelInfo {
    /// Construct metadata for a model whose capabilities are unknown (e.g. cold-cache fallback).
    pub fn unknown(id: impl Into<String>) -> Self {
        let id = id.into();
        let family = AntigravityModelFamily::from_model_id(&id);
        Self {
            id,
            family,
            display_name: None,
            supports_thinking: false,
            supports_images: false,
            max_tokens: None,
            max_output_tokens: None,
            quota_remaining_fraction: None,
            quota_reset_time: None,
        }
    }
}

struct CachedCatalog {
    at: Instant,
    models: Vec<AntigravityModelInfo>,
}

type CatalogFlight = Shared<BoxFuture<'static, Vec<AntigravityModelInfo>>>;

#[derive(Default)]
struct CatalogState {
    good: Option<CachedCatalog>,
    failed_at: Option<Instant>,
    inflight: Option<CatalogFlight>,
}

/// Antigravity subscription backend (Google OAuth login, project discovery, usage reader, and catalog cache).
#[derive(Clone)]
pub struct AntigravitySubscription {
    store: TokenStore,
    endpoints: AntigravityEndpoints,
    configured_models: Option<Vec<String>>,
    thinking: ThinkingOutputMode,
    login_timeout: Duration,
    api_http_timeout: Duration,
    model_cache_ttl: Duration,
    clock: Clock,
    catalog_state: Arc<Mutex<CatalogState>>,
    warned_catalog: Arc<AtomicBool>,
    active_base_idx: Arc<AtomicUsize>,
    http: reqwest::Client,
}

impl fmt::Debug for AntigravitySubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravitySubscription")
            .field("name", &self.store.name())
            .field("thinking", &self.thinking)
            .field("configured_models", &self.configured_models)
            .finish()
    }
}

impl AntigravitySubscription {
    pub fn new(name: impl Into<String>, data_dir: &Path) -> Self {
        Self::with_store_and_endpoints(TokenStore::new(data_dir, name), AntigravityEndpoints::default())
    }

    pub fn with_config(name: impl Into<String>, data_dir: &Path, cfg: &SubscriptionConfig) -> Self {
        Self::new(name, data_dir)
            .with_thinking(cfg.thinking)
            .with_configured_models(cfg.models.clone())
    }

    pub fn with_store_and_endpoints(store: TokenStore, endpoints: AntigravityEndpoints) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            store,
            endpoints,
            configured_models: None,
            thinking: ThinkingOutputMode::Expose,
            login_timeout: DEFAULT_LOGIN_TIMEOUT,
            api_http_timeout: API_HTTP_TIMEOUT,
            model_cache_ttl: DEFAULT_MODEL_CACHE_TTL,
            clock: Arc::new(Instant::now),
            catalog_state: Arc::new(Mutex::new(CatalogState::default())),
            warned_catalog: Arc::new(AtomicBool::new(false)),
            active_base_idx: Arc::new(AtomicUsize::new(0)),
            http,
        }
    }

    pub fn with_thinking(mut self, thinking: ThinkingOutputMode) -> Self {
        self.thinking = thinking;
        self
    }

    pub fn with_configured_models(mut self, models: Option<Vec<String>>) -> Self {
        self.configured_models = models;
        self
    }

    pub fn with_login_timeout(mut self, timeout: Duration) -> Self {
        self.login_timeout = timeout;
        self
    }

    pub fn with_api_http_timeout(mut self, timeout: Duration) -> Self {
        self.api_http_timeout = timeout;
        self
    }

    pub fn with_model_cache_ttl(mut self, ttl: Duration) -> Self {
        self.model_cache_ttl = ttl;
        self
    }

    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    pub fn store(&self) -> &TokenStore {
        &self.store
    }

    pub fn active_base_url(&self) -> Option<&str> {
        let len = self.endpoints.base_urls.len();
        if len == 0 {
            return None;
        }
        let idx = self.active_base_idx.load(Ordering::Relaxed) % len;
        self.endpoints.base_urls.get(idx).map(String::as_str)
    }

    pub fn refresh_config(&self) -> OAuthRefreshConfig {
        OAuthRefreshConfig {
            token_url: self.endpoints.token_url.clone(),
            client_id: self.endpoints.client_id.clone(),
            client_secret: Some(Secret::new(self.endpoints.client_secret.clone())),
            body_style: OAuthBodyStyle::Form,
            user_agent: Some(ANTIGRAVITY_CLI_USER_AGENT.to_string()),
            rotating_refresh: false,
        }
    }

    pub fn login_config(&self) -> OAuthLoginConfig {
        OAuthLoginConfig {
            authorize_url: self.endpoints.authorize_url.clone(),
            token_url: self.endpoints.token_url.clone(),
            client_id: self.endpoints.client_id.clone(),
            client_secret: Some(Secret::new(self.endpoints.client_secret.clone())),
            scopes: self.endpoints.scopes.clone(),
            preferred_port: self.endpoints.loopback_port,
            callback_path: ANTIGRAVITY_CALLBACK_PATH.to_string(),
            headless_redirect_url: self.endpoints.headless_redirect_url.clone(),
            login_timeout: self.login_timeout,
            body_style: OAuthBodyStyle::Form,
            user_agent: Some(ANTIGRAVITY_CLI_USER_AGENT.to_string()),
            extra_auth_params: vec![
                ("access_type".to_string(), "offline".to_string()),
                ("prompt".to_string(), "consent".to_string()),
            ],
        }
    }

    pub async fn login(
        &self,
        browser: &dyn BrowserOpener,
        out: &mut (dyn Write + Send),
    ) -> Result<OAuthTokenState, SubscriptionError> {
        let state = run_loopback_login(&self.store, &self.login_config(), browser, out).await?;
        self.discover_project_and_save(state, out).await
    }

    pub async fn login_headless(
        &self,
        input: &mut (dyn BufRead + Send),
        out: &mut (dyn Write + Send),
    ) -> Result<OAuthTokenState, SubscriptionError> {
        let state = run_headless_login(&self.store, &self.login_config(), input, out).await?;
        self.discover_project_and_save(state, out).await
    }

    pub async fn logout(&self) -> Result<bool, SubscriptionError> {
        self.store.logout().await
    }

    /// Fetch and cache the filtered chat model catalog (5-minute TTL, 5s fetch timeout,
    /// 30s failure backoff, one concurrent fetch at a time).
    pub async fn fetch_catalog(&self) -> Vec<AntigravityModelInfo> {
        let flight = {
            let now = (self.clock)();
            let mut m = self.catalog_state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = &m.good
                && now.saturating_duration_since(c.at) < self.model_cache_ttl
            {
                return c.models.clone();
            }
            if let Some(failed) = m.failed_at
                && now.saturating_duration_since(failed) < MODELS_FAILURE_BACKOFF
            {
                return m.good.as_ref().map(|c| c.models.clone()).unwrap_or_default();
            }
            match &m.inflight {
                Some(f) => f.clone(),
                None => {
                    let f = self.spawn_catalog_refresh();
                    m.inflight = Some(f.clone());
                    f
                }
            }
        };
        flight.await
    }

    fn spawn_catalog_refresh(&self) -> CatalogFlight {
        let this = self.clone();
        let handle = tokio::spawn(async move {
            let fetched = this.fetch_catalog_uncached().await;
            let mut m = this.catalog_state.lock().unwrap_or_else(|e| e.into_inner());
            m.inflight = None;
            match fetched {
                Ok(models) => {
                    m.good = Some(CachedCatalog {
                        at: (this.clock)(),
                        models: models.clone(),
                    });
                    m.failed_at = None;
                    models
                }
                Err(CatalogFetchFailure::NotLoggedIn) => {
                    m.good.as_ref().map(|c| c.models.clone()).unwrap_or_default()
                }
                Err(CatalogFetchFailure::Failed) => {
                    m.failed_at = Some((this.clock)());
                    if !this.warned_catalog.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            subscription = this.name(),
                            "cannot fetch antigravity model catalog"
                        );
                    }
                    m.good.as_ref().map(|c| c.models.clone()).unwrap_or_default()
                }
            }
        });
        async move { handle.await.unwrap_or_default() }.boxed().shared()
    }

    async fn fetch_catalog_uncached(&self) -> Result<Vec<AntigravityModelInfo>, CatalogFetchFailure> {
        let deadline = tokio::time::Instant::now() + MODELS_FETCH_TIMEOUT;
        let refresh_cfg = self.refresh_config();
        let access =
            match tokio::time::timeout_at(deadline, self.store.get_valid_access_token(&refresh_cfg)).await {
                Ok(Ok(tok)) => tok,
                Ok(Err(SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. })) => {
                    return Err(CatalogFetchFailure::NotLoggedIn);
                }
                _ => return Err(CatalogFetchFailure::Failed),
            };

        let project_id = self
            .store
            .status()
            .await
            .ok()
            .flatten()
            .and_then(|s| s.project_id);
        let body = catalog_request_body(project_id.as_deref());

        let (mut status, mut bytes) = self
            .post_cloudcode_json(FETCH_AVAILABLE_MODELS_PATH, &access, &body, deadline)
            .await
            .map_err(|_| CatalogFetchFailure::Failed)?;

        if status == StatusCode::UNAUTHORIZED {
            let new_access =
                match tokio::time::timeout_at(deadline, self.store.refresh_after_401(&access, &refresh_cfg))
                    .await
                {
                    Ok(Ok(tok)) => tok,
                    Ok(Err(SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. })) => {
                        return Err(CatalogFetchFailure::NotLoggedIn);
                    }
                    _ => return Err(CatalogFetchFailure::Failed),
                };
            (status, bytes) = self
                .post_cloudcode_json(FETCH_AVAILABLE_MODELS_PATH, &new_access, &body, deadline)
                .await
                .map_err(|_| CatalogFetchFailure::Failed)?;
        }

        if !status.is_success() {
            return Err(CatalogFetchFailure::Failed);
        }
        let val: Value = serde_json::from_slice(&bytes).map_err(|_| CatalogFetchFailure::Failed)?;
        Ok(parse_available_models(&val))
    }

    async fn discover_project_and_save(
        &self,
        state: OAuthTokenState,
        out: &mut (dyn Write + Send),
    ) -> Result<OAuthTokenState, SubscriptionError> {
        let body = json!({
            "metadata": {
                "ideType": "ANTIGRAVITY",
                "platform": "PLATFORM_UNSPECIFIED",
                "pluginType": "GEMINI"
            }
        });
        let mut access = state.access.clone();
        let resp = self
            .post_cloudcode_with_401_retry(LOAD_CODE_ASSIST_PATH, &mut access, &body)
            .await;

        let current_state = self.store.status().await.ok().flatten().unwrap_or(state);

        let (status, bytes) = match resp {
            Ok(r) => r,
            Err(msg) => {
                let _ = writeln!(
                    out,
                    "Warning: could not check Antigravity project eligibility ({msg})."
                );
                let _ = out.flush();
                return Ok(current_state);
            }
        };

        if !status.is_success() {
            let reason = if is_subscription_required_403(status, &bytes) {
                "subscription_not_eligible".to_string()
            } else {
                format!("HTTP {}", status.as_u16())
            };
            let _ = writeln!(
                out,
                "Warning: could not check Antigravity project eligibility ({reason})."
            );
            let _ = out.flush();
            return Ok(current_state);
        }

        let Ok(parsed) = serde_json::from_slice::<LoadCodeAssistResponse>(&bytes) else {
            let _ = writeln!(
                out,
                "Warning: Antigravity project response was not valid JSON; keeping login."
            );
            let _ = out.flush();
            return Ok(current_state);
        };

        if let Some(pid) = parsed.project_id() {
            let mut updated = self.store.status().await?.unwrap_or(current_state);
            updated.project_id = Some(pid);
            updated.eligibility = Some("ok".to_string());
            self.store.save_login(updated.clone()).await?;
            return Ok(updated);
        }

        if let Some(tier) = parsed.ineligible_tiers.first() {
            let code = normalize_eligibility_code(tier.reason_code.as_deref());
            let is_validation = code == "validation_required";
            let mut updated = self.store.status().await?.unwrap_or(current_state);
            updated.project_id = None;
            updated.eligibility = Some(code);
            self.store.save_login(updated.clone()).await?;

            // Print reason and one-time verification link ONLY to the terminal writer at login.
            if let Some(msg) = tier
                .reason_message
                .as_deref()
                .or(tier.validation_error_message.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let _ = writeln!(out, "\n{msg}");
            }
            let mut printed_link = false;
            if let Some(url) = tier
                .validation_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let link_text = tier
                    .validation_url_link_text
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Verify your account");
                let _ = writeln!(out, "{link_text}: {url}");
                printed_link = true;
            }
            if is_validation || printed_link {
                let _ = writeln!(
                    out,
                    "after verifying with Google, run `gateway sub login {}` again",
                    self.name()
                );
            }
            let _ = out.flush();
            return Ok(updated);
        }

        let _ = writeln!(
            out,
            "Warning: Antigravity returned no project id; run `gateway sub login {}` again if needed.",
            self.name()
        );
        let _ = out.flush();
        Ok(current_state)
    }

    async fn post_cloudcode_with_401_retry(
        &self,
        api_path: &str,
        access: &mut Secret,
        body: &Value,
    ) -> Result<(StatusCode, Bytes), String> {
        let deadline = tokio::time::Instant::now() + self.api_http_timeout;
        let (mut status, mut bytes) = self.post_cloudcode_json(api_path, access, body, deadline).await?;
        if status == StatusCode::UNAUTHORIZED {
            let refresh_cfg = self.refresh_config();
            match tokio::time::timeout_at(deadline, self.store.refresh_after_401(access, &refresh_cfg)).await
            {
                Ok(Ok(new_access)) => {
                    *access = new_access;
                    (status, bytes) = self.post_cloudcode_json(api_path, access, body, deadline).await?;
                }
                Ok(Err(e)) => return Err(e.to_string()),
                Err(_) => return Err("token refresh timed out".to_string()),
            }
        }
        Ok((status, bytes))
    }

    async fn post_cloudcode_json(
        &self,
        api_path: &str,
        access: &Secret,
        body: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<(StatusCode, Bytes), String> {
        let len = self.endpoints.base_urls.len();
        if len == 0 {
            return Err("no Antigravity base URLs configured".to_string());
        }
        let body_bytes =
            Bytes::from(serde_json::to_vec(body).map_err(|e| format!("cannot serialize request: {e}"))?);
        let start = self.active_base_idx.load(Ordering::Relaxed) % len;
        let mut last_err = String::from("no Antigravity endpoint answered");

        for offset in 0..len {
            if tokio::time::Instant::now() >= deadline {
                return Err("request timed out".to_string());
            }
            let idx = (start + offset) % len;
            let base = self.endpoints.base_urls[idx].trim_end_matches('/');
            let url = format!("{base}{api_path}");

            let mut auth_val = HeaderValue::from_str(&format!("Bearer {}", access.expose_secret()))
                .unwrap_or_else(|_| HeaderValue::from_static(""));
            auth_val.set_sensitive(true);

            let req = self
                .http
                .post(&url)
                .header(header::AUTHORIZATION, auth_val)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/json")
                .header(header::USER_AGENT, ANTIGRAVITY_CLI_USER_AGENT)
                .body(body_bytes.clone());

            let resp = match tokio::time::timeout_at(deadline, req.send()).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    last_err = e.without_url().to_string();
                    continue;
                }
                Err(_) => return Err("request timed out".to_string()),
            };

            let status = resp.status();
            let is_html_ctype = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"));

            let bytes = match tokio::time::timeout_at(deadline, resp.bytes()).await {
                Ok(Ok(b)) => b,
                Ok(Err(e)) => {
                    last_err = e.without_url().to_string();
                    continue;
                }
                Err(_) => return Err("response body timed out".to_string()),
            };

            if status.is_server_error()
                || (!status.is_success() && (is_html_ctype || looks_like_html(&bytes)))
            {
                last_err = format!("endpoint returned status {}", status.as_u16());
                continue;
            }

            self.active_base_idx.store(idx, Ordering::Relaxed);
            return Ok((status, bytes));
        }

        Err(last_err)
    }

    #[allow(clippy::too_many_arguments)]
    async fn post_cloudcode_stream(
        &self,
        api_path: &str,
        model_id: &str,
        access: &Secret,
        body_bytes: &Bytes,
        deadline: tokio::time::Instant,
        capture: &UpstreamCapture,
        mut guard: HttpAttemptGuard,
        effort_rec: &EffortRecord,
    ) -> Result<(reqwest::Response, HttpAttemptGuard), Box<(StreamSendError, HttpAttemptGuard)>> {
        let len = self.endpoints.base_urls.len();
        if len == 0 {
            guard.mark_failed("network", "no antigravity base URL configured");
            return Err(Box::new((StreamSendError::Unavailable, guard)));
        }
        let start = self.active_base_idx.load(Ordering::Relaxed) % len;
        let mut last_server_error: Option<StatusCode> = None;

        for offset in 0..len {
            if tokio::time::Instant::now() >= deadline {
                guard.mark_failed("network", "antigravity request timed out");
                return Err(Box::new((StreamSendError::Unavailable, guard)));
            }
            let idx = (start + offset) % len;
            let base = self.endpoints.base_urls[idx].trim_end_matches('/');
            let url = format!("{base}{api_path}");

            let mut auth_val = HeaderValue::from_str(&format!("Bearer {}", access.expose_secret()))
                .unwrap_or_else(|_| HeaderValue::from_static(""));
            auth_val.set_sensitive(true);

            let req = self
                .http
                .post(&url)
                .header(header::AUTHORIZATION, auth_val)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .header(header::USER_AGENT, ANTIGRAVITY_CLI_USER_AGENT)
                .body(body_bytes.clone());

            let built = match req.build() {
                Ok(b) => b,
                Err(_) => {
                    guard.mark_failed("network", "failed to build upstream request");
                    if offset + 1 < len {
                        guard.set_took_over_by(self.name());
                        guard.finish();
                        guard = HttpAttemptGuard::start(capture, "subscription", self.name(), Some(model_id));
                        guard.set_effort(effort_rec.clone());
                        continue;
                    }
                    return Err(Box::new((StreamSendError::Unavailable, guard)));
                }
            };
            guard.set_sent(built.url().as_str(), built.headers(), Some(body_bytes.as_ref()));

            let resp = match tokio::time::timeout_at(deadline, self.http.execute(built)).await {
                Ok(Ok(r)) => r,
                Ok(Err(err)) => {
                    guard.mark_failed("network", &err.without_url().to_string());
                    if offset + 1 < len {
                        guard.set_took_over_by(self.name());
                        guard.finish();
                        guard = HttpAttemptGuard::start(capture, "subscription", self.name(), Some(model_id));
                        guard.set_effort(effort_rec.clone());
                        continue;
                    }
                    return Err(Box::new((StreamSendError::Unavailable, guard)));
                }
                Err(_) => {
                    guard.mark_failed("network", "antigravity request timed out");
                    return Err(Box::new((StreamSendError::Unavailable, guard)));
                }
            };

            let status = resp.status();
            let status_u16 = status.as_u16();
            let is_html_ctype = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"));

            if status.is_server_error() {
                guard.set_response_meta(status_u16, resp.headers());
                guard.mark_failed(http_failure_code(status_u16), &format!("HTTP {status_u16}"));
                last_server_error = Some(status);
                drop(resp);
                if offset + 1 < len {
                    guard.set_took_over_by(self.name());
                    guard.finish();
                    guard = HttpAttemptGuard::start(capture, "subscription", self.name(), Some(model_id));
                    guard.set_effort(effort_rec.clone());
                    continue;
                }
                return Err(Box::new((StreamSendError::ServerError(status), guard)));
            }
            if !status.is_success() && is_html_ctype {
                guard.set_response_meta(status_u16, resp.headers());
                guard.mark_failed(http_failure_code(status_u16), &format!("HTTP {status_u16}"));
                drop(resp);
                if offset + 1 < len {
                    guard.set_took_over_by(self.name());
                    guard.finish();
                    guard = HttpAttemptGuard::start(capture, "subscription", self.name(), Some(model_id));
                    guard.set_effort(effort_rec.clone());
                    continue;
                }
                return Err(Box::new((
                    last_server_error.map_or(StreamSendError::Unavailable, StreamSendError::ServerError),
                    guard,
                )));
            }

            self.active_base_idx.store(idx, Ordering::Relaxed);
            return Ok((resp, guard));
        }

        Err(Box::new((
            last_server_error.map_or(StreamSendError::Unavailable, StreamSendError::ServerError),
            guard,
        )))
    }

    async fn fallback_catalog_usage(
        &self,
        access: &mut Secret,
        project_id: Option<&str>,
        elig_note: Option<String>,
    ) -> UsageReport {
        let name = self.store.name().to_string();
        let body = catalog_request_body(project_id);
        let (status, bytes) = match self
            .post_cloudcode_with_401_retry(FETCH_AVAILABLE_MODELS_PATH, access, &body)
            .await
        {
            Ok(r) => r,
            Err(msg) => {
                return UsageReport {
                    name,
                    windows: Vec::new(),
                    source: None,
                    note: combine_notes(
                        elig_note,
                        Some(format!(
                            "no quota data (quota summary 403; catalog failed: {msg})"
                        )),
                    ),
                };
            }
        };

        if !status.is_success() {
            let reason = if is_subscription_required_403(status, &bytes) {
                "subscription_not_eligible (403)".to_string()
            } else {
                format!("catalog returned status {}", status.as_u16())
            };
            return UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: combine_notes(
                    elig_note,
                    Some(format!("no quota data (quota summary 403; {reason})")),
                ),
            };
        }

        let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
            return UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: combine_notes(
                    elig_note,
                    Some("no quota data (quota summary 403; catalog response is not valid JSON)".to_string()),
                ),
            };
        };

        let models = parse_available_models(&val);
        let windows = summarize_catalog_quota_by_family(&models);
        if windows.is_empty() {
            return UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: combine_notes(
                    elig_note,
                    Some("no quota data (quota summary 403; catalog had no quotaInfo)".to_string()),
                ),
            };
        }

        self.persist_usage_windows(&windows).await;
        UsageReport {
            name,
            windows,
            source: Some(UsageSource::Live),
            note: combine_notes(
                elig_note,
                Some("quota summary returned 403; summarized per family from catalog".to_string()),
            ),
        }
    }

    async fn persist_usage_windows(&self, windows: &[UsageWindow]) {
        if windows.is_empty() {
            return;
        }
        let find_window = |suffix: &str| -> Option<RateLimitWindowSnapshot> {
            let preferred = windows.iter().find(|w| w.label == format!("gemini-{suffix}"));
            let matched = preferred.or_else(|| windows.iter().find(|w| w.label.ends_with(suffix)));
            matched.map(|w| RateLimitWindowSnapshot {
                used_percent: w.used_percent,
                status: None,
                reset_at_unix: w.reset_at.as_deref().and_then(parse_rfc3339_unix),
            })
        };
        let snap = RateLimitSnapshot {
            captured_at_unix: self.store.now_unix(),
            five_hour: find_window("5h"),
            seven_day: find_window("weekly"),
            status: None,
            reset_at_unix: None,
            windows: windows.to_vec(),
        };
        if let Err(e) = self.store.write_usage_cache(snap).await {
            tracing::debug!(
                subscription = self.name(),
                error = %e,
                "failed to persist antigravity usage cache"
            );
        }
    }
    async fn resolve_antigravity_effort(
        &self,
        model_id: &str,
        req_json: &Value,
        profile: Option<&ProfileConfig>,
        request_deadline: tokio::time::Instant,
    ) -> Result<(String, EffortRecord), String> {
        let Some((stem, id_level)) = effort::split_level_id(model_id) else {
            return Ok((model_id.to_string(), EffortRecord::default()));
        };
        let app_effort = effort::parse_app_effort(req_json.get("reasoning_effort"))?;
        let Some((desired, raw_word)) = app_effort else {
            return Ok((
                model_id.to_string(),
                EffortRecord {
                    effort: Some(id_level.as_str().to_string()),
                    effort_from: Some("model id".to_string()),
                    effort_asked: None,
                    effort_in_id: None,
                },
            ));
        };
        let (effective_model, sent_level) = if let Some(profile) = profile {
            let catalog = tokio::time::timeout_at(request_deadline, self.fetch_catalog())
                .await
                .unwrap_or_default();
            let candidates: Vec<EffortLevel> = EffortLevel::ALL
                .iter()
                .copied()
                .filter(|lvl| {
                    let cand = format!("{stem}-{}", lvl.as_str());
                    if !catalog.iter().any(|m| m.id == cand) {
                        return false;
                    }
                    if let Some(allowed) = &self.configured_models
                        && !allowed.iter().any(|a| a == &cand)
                    {
                        return false;
                    }
                    let full = format!("{}/{cand}", self.name());
                    profile.allows_subscription(&full)
                })
                .collect();
            match effort::step_down(desired, &candidates) {
                Some(picked) => (format!("{stem}-{}", picked.as_str()), picked),
                None => (model_id.to_string(), id_level),
            }
        } else {
            (model_id.to_string(), id_level)
        };
        let effort_asked = (sent_level.as_str() != raw_word).then_some(raw_word);
        let effort_in_id = (id_level != sent_level).then(|| id_level.as_str().to_string());
        let rec = EffortRecord {
            effort: Some(sent_level.as_str().to_string()),
            effort_from: Some("app".to_string()),
            effort_asked,
            effort_in_id,
        };
        Ok((effective_model, rec))
    }

    async fn attempt_inner(
        &self,
        model_id: &str,
        req: SubscriptionRequest<'_>,
        profile: Option<&ProfileConfig>,
        capture: UpstreamCapture,
    ) -> SubscriptionAttempt {
        let finish_err = |mut guard: HttpAttemptGuard,
                          failure: &str,
                          message: &str,
                          attempt: SubscriptionAttempt|
         -> SubscriptionAttempt {
            guard.mark_failed(failure, message);
            if attempt.falls_back() {
                capture.park_deferred(guard);
            } else {
                guard.finish();
            }
            attempt
        };

        let request_deadline = tokio::time::Instant::now() + req.deadline;
        let req_json: Value = match serde_json::from_slice::<Value>(req.raw_body) {
            Ok(v) if v.is_object() => v,
            Ok(_) => {
                let upstream_tag = format!("{}/{model_id}", self.name());
                let guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
                return finish_err(
                    guard,
                    "invalid_request",
                    "Request body must be a JSON object",
                    bad_request_failure(
                        "Request body must be a JSON object",
                        "invalid_request_error",
                        &upstream_tag,
                    ),
                );
            }
            Err(_) => {
                let upstream_tag = format!("{}/{model_id}", self.name());
                let guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
                return finish_err(
                    guard,
                    "invalid_request",
                    "Invalid JSON body",
                    bad_request_failure("Invalid JSON body", "invalid_json", &upstream_tag),
                );
            }
        };

        let (effective_model, effort_rec) = match self
            .resolve_antigravity_effort(model_id, &req_json, profile, request_deadline)
            .await
        {
            Ok(res) => res,
            Err(msg) => {
                let upstream_tag = format!("{}/{model_id}", self.name());
                let guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
                return finish_err(
                    guard,
                    "invalid_request",
                    &msg,
                    bad_request_failure(&msg, "invalid_request_error", &upstream_tag),
                );
            }
        };
        let model_id = effective_model.as_str();
        let upstream_tag = format!("{}/{model_id}", self.name());
        let mut guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
        guard.set_effort(effort_rec.clone());
        if !effort_rec.is_empty() {
            tracing::debug!(
                subscription = self.name(),
                model = model_id,
                effort = effort_rec.effort.as_deref().unwrap_or(""),
                effort_from = effort_rec.effort_from.as_deref().unwrap_or(""),
                effort_asked = effort_rec.effort_asked.as_deref().unwrap_or(""),
                effort_in_id = effort_rec.effort_in_id.as_deref().unwrap_or(""),
                "reasoning effort"
            );
        }

        let stored_state = match tokio::time::timeout_at(request_deadline, self.store.status()).await {
            Ok(Ok(Some(st))) => st,
            Ok(Ok(None)) => {
                let msg = SubscriptionError::NotLoggedIn {
                    name: self.name().to_string(),
                }
                .to_string();
                return finish_err(
                    guard,
                    "auth",
                    &msg,
                    not_logged_in_failure(msg.clone(), &upstream_tag),
                );
            }
            Ok(Err(_)) | Err(_) => {
                return finish_err(
                    guard,
                    "network",
                    "subscription token status failed",
                    unavailable_failure(self.name(), &upstream_tag),
                );
            }
        };

        let Some(project_id) = stored_state
            .project_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
        else {
            return finish_err(
                guard,
                "auth",
                "antigravity subscription is not eligible",
                not_eligible_failure(self.name(), &upstream_tag),
            );
        };
        if stored_state.eligibility.as_deref() != Some("ok") {
            return finish_err(
                guard,
                "auth",
                "antigravity subscription is not eligible",
                not_eligible_failure(self.name(), &upstream_tag),
            );
        }

        let refresh_cfg = self.refresh_config();
        let mut access =
            match tokio::time::timeout_at(request_deadline, self.store.get_valid_access_token(&refresh_cfg))
                .await
            {
                Ok(Ok(tok)) => tok,
                Ok(Err(
                    e @ (SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. }),
                )) => {
                    let msg = e.to_string();
                    return finish_err(
                        guard,
                        "auth",
                        &msg,
                        not_logged_in_failure(msg.clone(), &upstream_tag),
                    );
                }
                Ok(Err(_)) | Err(_) => {
                    return finish_err(
                        guard,
                        "network",
                        "subscription token lookup failed",
                        unavailable_failure(self.name(), &upstream_tag),
                    );
                }
            };

        let model_info = AntigravityModelInfo::unknown(model_id);
        let translated =
            match translate::translate_request_with_thinking(&req_json, &model_info, self.thinking) {
                Ok(t) => t,
                Err(e) => {
                    return finish_err(
                        guard,
                        "invalid_request",
                        &e.message,
                        bad_request_failure(&e.message, e.code, &upstream_tag),
                    );
                }
            };
        let is_stream = translated.stream;
        let include_usage = translated.include_usage;
        let envelope = translated.into_envelope(&project_id, model_id);
        let body_bytes = match serde_json::to_vec(&envelope) {
            Ok(b) => Bytes::from(b),
            Err(_) => {
                return finish_err(
                    guard,
                    "invalid_request",
                    "Cannot serialize translated request",
                    bad_request_failure(
                        "Cannot serialize translated request",
                        "invalid_request_error",
                        &upstream_tag,
                    ),
                );
            }
        };

        let (mut resp, mut guard) = match self
            .post_cloudcode_stream(
                STREAM_GENERATE_CONTENT_PATH,
                model_id,
                &access,
                &body_bytes,
                request_deadline,
                &capture,
                guard,
                &effort_rec,
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                let (kind, g) = *err;
                return match kind {
                    StreamSendError::ServerError(status) => finish_err(
                        g,
                        http_failure_code(status.as_u16()),
                        &format!("HTTP {}", status.as_u16()),
                        server_status_failure(self.name(), status, &upstream_tag),
                    ),
                    StreamSendError::Unavailable => finish_err(
                        g,
                        "network",
                        "upstream request failed or timed out",
                        unavailable_failure(self.name(), &upstream_tag),
                    ),
                };
            }
        };

        if resp.status() == StatusCode::UNAUTHORIZED {
            guard.set_response_meta(StatusCode::UNAUTHORIZED.as_u16(), resp.headers());
            guard.mark_failed("auth", "HTTP 401");
            guard.set_took_over_by(self.name());
            guard.finish();
            drop(resp);

            let mut retry_guard =
                HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
            retry_guard.set_effort(effort_rec.clone());
            access = match tokio::time::timeout_at(
                request_deadline,
                self.store.refresh_after_401(&access, &refresh_cfg),
            )
            .await
            {
                Ok(Ok(tok)) => tok,
                Ok(Err(
                    e @ (SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. }),
                )) => {
                    let msg = e.to_string();
                    return finish_err(
                        retry_guard,
                        "auth",
                        &msg,
                        not_logged_in_failure(msg.clone(), &upstream_tag),
                    );
                }
                Ok(Err(_)) | Err(_) => {
                    return finish_err(
                        retry_guard,
                        "auth",
                        "token refresh after 401 failed",
                        unavailable_failure(self.name(), &upstream_tag),
                    );
                }
            };
            let pair = match self
                .post_cloudcode_stream(
                    STREAM_GENERATE_CONTENT_PATH,
                    model_id,
                    &access,
                    &body_bytes,
                    request_deadline,
                    &capture,
                    retry_guard,
                    &effort_rec,
                )
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    let (kind, g) = *err;
                    return match kind {
                        StreamSendError::ServerError(status) => finish_err(
                            g,
                            http_failure_code(status.as_u16()),
                            &format!("HTTP {}", status.as_u16()),
                            server_status_failure(self.name(), status, &upstream_tag),
                        ),
                        StreamSendError::Unavailable => finish_err(
                            g,
                            "network",
                            "upstream request failed or timed out",
                            unavailable_failure(self.name(), &upstream_tag),
                        ),
                    };
                }
            };
            resp = pair.0;
            guard = pair.1;
        }

        let status = resp.status();
        let status_u16 = status.as_u16();
        let resp_headers = resp.headers().clone();
        guard.set_response_meta(status_u16, &resp_headers);
        if !status.is_success() {
            if status == StatusCode::UNAUTHORIZED {
                return finish_err(
                    guard,
                    "auth",
                    "HTTP 401",
                    upstream_auth_failure(self.name(), 401, &upstream_tag),
                );
            }
            let retry_after_hdr = resp.headers().get(header::RETRY_AFTER).cloned();
            let err_bytes = tokio::time::timeout_at(request_deadline, resp.bytes())
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            guard.set_raw_response_body(&err_bytes);
            return finish_err(
                guard,
                http_failure_code(status_u16),
                &format!("HTTP {status_u16}"),
                map_upstream_error(
                    self.name(),
                    model_id,
                    status,
                    &err_bytes,
                    retry_after_hdr,
                    self.store.now_unix(),
                    &upstream_tag,
                ),
            );
        }

        if is_stream {
            guard.force_sse_mode();
            let response = build_streaming_response(
                resp,
                model_id,
                self.thinking,
                include_usage,
                request_deadline,
                &upstream_tag,
                guard,
            );
            return SubscriptionAttempt::Ready(response);
        }

        collect_non_streaming_response(
            self.name(),
            resp,
            status_u16,
            resp_headers,
            model_id,
            self.thinking,
            request_deadline,
            &upstream_tag,
            &capture,
            guard,
        )
        .await
    }
}

enum CatalogFetchFailure {
    NotLoggedIn,
    Failed,
}

enum StreamSendError {
    ServerError(StatusCode),
    Unavailable,
}

#[async_trait]
impl SubscriptionProvider for AntigravitySubscription {
    fn name(&self) -> &str {
        self.store.name()
    }

    async fn model_ids(&self) -> Vec<String> {
        let infos = self.fetch_catalog().await;
        match &self.configured_models {
            Some(allowed) => infos
                .into_iter()
                .map(|m| m.id)
                .filter(|id| allowed.iter().any(|a| a == id))
                .collect(),
            None => infos.into_iter().map(|m| m.id).collect(),
        }
    }

    async fn attempt(&self, model_id: &str, req: SubscriptionRequest<'_>) -> SubscriptionAttempt {
        self.attempt_with_capture(model_id, req, UpstreamCapture::disabled())
            .await
    }

    async fn attempt_with_capture(
        &self,
        model_id: &str,
        req: SubscriptionRequest<'_>,
        capture: UpstreamCapture,
    ) -> SubscriptionAttempt {
        self.attempt_inner(model_id, req, None, capture).await
    }

    async fn attempt_with_profile(
        &self,
        model_id: &str,
        req: SubscriptionRequest<'_>,
        profile: &ProfileConfig,
        capture: UpstreamCapture,
    ) -> SubscriptionAttempt {
        self.attempt_inner(model_id, req, Some(profile), capture).await
    }

    async fn usage(&self) -> UsageReport {
        let name = self.store.name().to_string();
        let stored_state = self.store.status().await.ok().flatten();
        let elig_note = stored_state
            .as_ref()
            .and_then(|s| format_eligibility_status(s.eligibility.as_deref()));
        let project_id = stored_state.and_then(|s| s.project_id);

        let refresh_cfg = self.refresh_config();
        let mut access = match self.store.get_valid_access_token(&refresh_cfg).await {
            Ok(tok) => tok,
            Err(e) => {
                return UsageReport {
                    name,
                    windows: Vec::new(),
                    source: None,
                    note: combine_notes(elig_note, Some(e.to_string())),
                };
            }
        };

        let (status, bytes) = match self
            .post_cloudcode_with_401_retry(RETRIEVE_USER_QUOTA_SUMMARY_PATH, &mut access, &json!({}))
            .await
        {
            Ok(r) => r,
            Err(msg) => {
                return UsageReport {
                    name,
                    windows: Vec::new(),
                    source: None,
                    note: combine_notes(elig_note, Some(format!("no quota data ({msg})"))),
                };
            }
        };

        if status == StatusCode::TOO_MANY_REQUESTS {
            return fallback_cached_usage(&self.store, elig_note).await;
        }

        if status == StatusCode::FORBIDDEN {
            return self
                .fallback_catalog_usage(&mut access, project_id.as_deref(), elig_note)
                .await;
        }

        if !status.is_success() {
            return UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: combine_notes(
                    elig_note,
                    Some(format!(
                        "no quota data (quota endpoint returned status {})",
                        status.as_u16()
                    )),
                ),
            };
        }

        match serde_json::from_slice::<QuotaSummaryResponse>(&bytes) {
            Ok(parsed) => {
                let windows = parsed.into_windows();
                self.persist_usage_windows(&windows).await;
                UsageReport {
                    name,
                    windows,
                    source: Some(UsageSource::Live),
                    note: elig_note,
                }
            }
            Err(_) => UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: combine_notes(
                    elig_note,
                    Some("no quota data (quota response is not valid JSON)".to_string()),
                ),
            },
        }
    }

    fn attach_secret_vault(&self, vault: SecretVault) {
        self.store.attach_secret_vault(vault);
    }
}

fn catalog_request_body(project_id: Option<&str>) -> Value {
    match project_id.filter(|p| !p.trim().is_empty()) {
        Some(pid) => json!({ "project": pid }),
        None => json!({}),
    }
}

fn combine_notes(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(a), Some(b)) => Some(format!("{a}; {b}")),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn looks_like_html(bytes: &[u8]) -> bool {
    let prefix = String::from_utf8_lossy(&bytes[..bytes.len().min(64)]);
    let trimmed = prefix.trim_start().to_ascii_lowercase();
    trimmed.starts_with("<!doctype") || trimmed.starts_with("<html")
}

fn normalize_eligibility_code(raw: Option<&str>) -> String {
    let clean: String = raw
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
        .chars()
        .take(48)
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect();
    if clean.is_empty() {
        "ineligible".to_string()
    } else {
        clean
    }
}

/// Return `true` when an upstream HTTP response is `403` with `SUBSCRIPTION_REQUIRED`.
pub fn is_subscription_required_403(status: StatusCode, bytes: &[u8]) -> bool {
    if status != StatusCode::FORBIDDEN {
        return false;
    }
    let Ok(val) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    val.get("error")
        .and_then(|e| e.get("details"))
        .and_then(Value::as_array)
        .is_some_and(|details| {
            details.iter().any(|item| {
                item.get("reason")
                    .and_then(Value::as_str)
                    .is_some_and(|r| r == "SUBSCRIPTION_REQUIRED")
            })
        })
}

#[derive(Deserialize)]
struct LoadCodeAssistResponse {
    #[serde(rename = "cloudaicompanionProject", default)]
    cloudaicompanion_project: Option<Value>,
    #[serde(rename = "ineligibleTiers", default)]
    ineligible_tiers: Vec<IneligibleTier>,
}

impl LoadCodeAssistResponse {
    fn project_id(&self) -> Option<String> {
        let val = self.cloudaicompanion_project.as_ref()?;
        match val {
            Value::String(s) => {
                let t = s.trim();
                (!t.is_empty()).then(|| t.to_string())
            }
            Value::Object(obj) => obj
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct IneligibleTier {
    #[serde(rename = "reasonCode", default)]
    reason_code: Option<String>,
    #[serde(rename = "reasonMessage", default)]
    reason_message: Option<String>,
    #[serde(rename = "validationErrorMessage", default)]
    validation_error_message: Option<String>,
    #[serde(rename = "validationUrlLinkText", default)]
    validation_url_link_text: Option<String>,
    #[serde(rename = "validationUrl", default)]
    validation_url: Option<String>,
}

#[derive(Deserialize)]
struct QuotaSummaryResponse {
    #[serde(default)]
    groups: Vec<QuotaGroup>,
}

#[derive(Deserialize)]
struct QuotaGroup {
    #[serde(rename = "displayName", default)]
    display_name: Option<String>,
    #[serde(default)]
    buckets: Vec<QuotaBucket>,
}

#[derive(Deserialize)]
struct QuotaBucket {
    #[serde(rename = "bucketId", default)]
    bucket_id: Option<String>,
    #[serde(default)]
    window: Option<String>,
    #[serde(rename = "resetTime", default)]
    reset_time: Option<String>,
    #[serde(rename = "remainingFraction", default)]
    remaining_fraction: Option<f64>,
}

impl QuotaSummaryResponse {
    fn into_windows(self) -> Vec<UsageWindow> {
        let mut out = Vec::new();
        for group in self.groups {
            for bucket in group.buckets {
                let Some(rem_frac) = bucket.remaining_fraction.filter(|f| f.is_finite()) else {
                    continue;
                };
                let label = bucket
                    .bucket_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| {
                        let win = bucket.window.as_deref()?.trim();
                        if win.is_empty() {
                            return None;
                        }
                        match group
                            .display_name
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            Some(g) => Some(format!("{g} {win}")),
                            None => Some(win.to_string()),
                        }
                    });
                let Some(label) = label else {
                    continue;
                };
                let remaining_percent = rem_frac.clamp(0.0, 1.0) * 100.0;
                let used_percent = (100.0 - remaining_percent).clamp(0.0, 100.0);
                out.push(UsageWindow {
                    label,
                    used_percent,
                    remaining_percent,
                    reset_at: bucket.reset_time,
                });
            }
        }
        out
    }
}

/// Filter and parse `fetchAvailableModels` response into chat models.
///
/// Drops ids starting with `tab_`, ending with `-disabled`, or containing `image`.
pub fn parse_available_models(val: &Value) -> Vec<AntigravityModelInfo> {
    let Some(models_obj) = val.get("models").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (id, entry) in models_obj {
        let id = id.trim();
        if !is_chat_model_id(id) {
            continue;
        }
        let quota = entry.get("quotaInfo");
        let quota_remaining_fraction = quota
            .and_then(|q| q.get("remainingFraction"))
            .and_then(Value::as_f64)
            .filter(|f| f.is_finite());
        let quota_reset_time = quota
            .and_then(|q| q.get("resetTime"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        out.push(AntigravityModelInfo {
            id: id.to_string(),
            family: AntigravityModelFamily::from_model_id(id),
            display_name: entry
                .get("displayName")
                .and_then(Value::as_str)
                .map(str::to_string),
            supports_thinking: entry
                .get("supportsThinking")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            supports_images: entry
                .get("supportsImages")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            max_tokens: entry
                .get("maxTokens")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n > 0),
            max_output_tokens: entry
                .get("maxOutputTokens")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n > 0),
            quota_remaining_fraction,
            quota_reset_time,
        });
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

fn is_chat_model_id(id: &str) -> bool {
    !id.is_empty()
        && !id.starts_with("tab_")
        && !id.ends_with("-disabled")
        && !id.to_ascii_lowercase().contains("image")
}

fn summarize_catalog_quota_by_family(models: &[AntigravityModelInfo]) -> Vec<UsageWindow> {
    let mut per_family: BTreeMap<AntigravityModelFamily, (f64, Option<String>)> = BTreeMap::new();
    for model in models {
        let Some(frac) = model.quota_remaining_fraction.filter(|f| f.is_finite()) else {
            continue;
        };
        let clamped = frac.clamp(0.0, 1.0);
        match per_family.get_mut(&model.family) {
            Some((min_frac, reset)) => {
                if clamped < *min_frac {
                    *min_frac = clamped;
                    *reset = model.quota_reset_time.clone();
                } else if reset.is_none() {
                    *reset = model.quota_reset_time.clone();
                }
            }
            None => {
                per_family.insert(model.family, (clamped, model.quota_reset_time.clone()));
            }
        }
    }

    per_family
        .into_iter()
        .map(|(family, (frac, reset_at))| {
            let remaining_percent = frac * 100.0;
            let used_percent = (100.0 - remaining_percent).clamp(0.0, 100.0);
            UsageWindow {
                label: family.label().to_string(),
                used_percent,
                remaining_percent,
                reset_at,
            }
        })
        .collect()
}

fn build_streaming_response(
    resp: reqwest::Response,
    model_id: &str,
    thinking: ThinkingOutputMode,
    include_usage: bool,
    request_deadline: tokio::time::Instant,
    upstream_tag: &str,
    guard: HttpAttemptGuard,
) -> Response {
    struct StreamState {
        resp: Option<reqwest::Response>,
        decoder: SseFrameDecoder,
        translator: StreamTranslator,
        pending: VecDeque<String>,
        deadline: tokio::time::Instant,
        done: bool,
        failed: bool,
        guard: Option<HttpAttemptGuard>,
    }

    let translator = StreamTranslator::new(include_usage)
        .with_model(model_id)
        .with_thinking(thinking)
        .with_created(current_epoch_seconds());
    let state = StreamState {
        resp: Some(resp),
        decoder: SseFrameDecoder::new(),
        translator,
        pending: VecDeque::new(),
        deadline: request_deadline,
        done: false,
        failed: false,
        guard: Some(guard),
    };

    let stream = futures::stream::unfold(state, |mut st| async move {
        loop {
            if let Some(frame) = st.pending.pop_front() {
                if let Some(g) = st.guard.as_mut() {
                    g.push_chunk(frame.as_bytes());
                }
                return Some((Ok::<Bytes, std::io::Error>(Bytes::from(frame)), st));
            }
            if st.done {
                if let Some(mut g) = st.guard.take() {
                    if !st.failed {
                        g.mark_ok();
                    }
                    g.finish();
                }
                return None;
            }
            let resp = st.resp.as_mut()?;
            match tokio::time::timeout_at(st.deadline, resp.chunk()).await {
                Ok(Ok(Some(chunk))) => match st.decoder.push_bytes(&chunk) {
                    Ok(frames) => {
                        for (event, data) in frames {
                            for frame in st.translator.push_event(event.as_deref(), &data) {
                                st.pending.push_back(frame);
                            }
                        }
                        if st.translator.is_finished() {
                            st.done = true;
                            st.resp = None;
                        }
                    }
                    Err(err) => {
                        st.done = true;
                        st.failed = true;
                        st.resp = None;
                        if let Some(g) = st.guard.as_mut() {
                            g.mark_failed("provider_error", &err.to_string());
                        }
                        if !st.translator.is_finished() {
                            st.pending
                                .push_back(format_sse_error("upstream_unavailable", &err.to_string()));
                            st.pending.push_back("data: [DONE]\n\n".to_string());
                        }
                    }
                },
                Ok(Ok(None)) => {
                    st.done = true;
                    st.resp = None;
                    match st.decoder.finish() {
                        Ok(frames) => {
                            for (event, data) in frames {
                                for frame in st.translator.push_event(event.as_deref(), &data) {
                                    st.pending.push_back(frame);
                                }
                            }
                            for frame in st.translator.finish() {
                                st.pending.push_back(frame);
                            }
                        }
                        Err(err) => {
                            st.failed = true;
                            if let Some(g) = st.guard.as_mut() {
                                g.mark_failed("provider_error", &err.to_string());
                            }
                            if !st.translator.is_finished() {
                                st.pending
                                    .push_back(format_sse_error("upstream_unavailable", &err.to_string()));
                                st.pending.push_back("data: [DONE]\n\n".to_string());
                            }
                        }
                    }
                }
                Ok(Err(err)) => {
                    st.done = true;
                    st.failed = true;
                    st.resp = None;
                    if let Some(g) = st.guard.as_mut() {
                        g.mark_failed("network", &err.without_url().to_string());
                    }
                    if !st.translator.is_finished() {
                        st.pending.push_back(format_sse_error(
                            "upstream_unavailable",
                            "upstream stream failed or timed out",
                        ));
                        st.pending.push_back("data: [DONE]\n\n".to_string());
                    }
                }
                Err(_) => {
                    st.done = true;
                    st.failed = true;
                    st.resp = None;
                    if let Some(g) = st.guard.as_mut() {
                        g.mark_failed("network", "upstream stream timed out");
                    }
                    if !st.translator.is_finished() {
                        st.pending.push_back(format_sse_error(
                            "upstream_unavailable",
                            "upstream stream failed or timed out",
                        ));
                        st.pending.push_back("data: [DONE]\n\n".to_string());
                    }
                }
            }
        }
    });

    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    set_upstream_header(headers, upstream_tag);
    response
}

#[allow(clippy::too_many_arguments)]
async fn collect_non_streaming_response(
    name: &str,
    mut resp: reqwest::Response,
    http_status: u16,
    resp_headers: axum::http::HeaderMap,
    model_id: &str,
    thinking: ThinkingOutputMode,
    request_deadline: tokio::time::Instant,
    upstream_tag: &str,
    capture: &UpstreamCapture,
    mut guard: HttpAttemptGuard,
) -> SubscriptionAttempt {
    let mut decoder = SseFrameDecoder::new();
    let mut agg = ResponseAggregator::new()
        .with_model(model_id)
        .with_thinking(thinking)
        .with_created(current_epoch_seconds());

    loop {
        match tokio::time::timeout_at(request_deadline, resp.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                let frames = match decoder.push_bytes(&chunk) {
                    Ok(frames) => frames,
                    Err(err) => {
                        guard.mark_failed("provider_error", &err.to_string());
                        capture.park_deferred(guard);
                        return unavailable_failure(name, upstream_tag);
                    }
                };
                for (event, data) in frames {
                    if agg.push_event(event.as_deref(), &data).is_err() || agg.is_finished() {
                        break;
                    }
                }
                if agg.is_finished() {
                    drop(resp);
                    break;
                }
            }
            Ok(Ok(None)) => {
                let frames = match decoder.finish() {
                    Ok(frames) => frames,
                    Err(err) => {
                        guard.mark_failed("provider_error", &err.to_string());
                        capture.park_deferred(guard);
                        return unavailable_failure(name, upstream_tag);
                    }
                };
                for (event, data) in frames {
                    if agg.push_event(event.as_deref(), &data).is_err() || agg.is_finished() {
                        break;
                    }
                }
                break;
            }
            Ok(Err(_)) | Err(_) => {
                guard.mark_failed("network", "upstream stream failed or timed out");
                capture.park_deferred(guard);
                return unavailable_failure(name, upstream_tag);
            }
        }
    }

    match agg.finish() {
        Ok(openai_body) => {
            guard.set_response_json(http_status, &resp_headers, openai_body.clone());
            guard.mark_ok();
            guard.finish();
            let mut response = (StatusCode::OK, axum::Json(openai_body)).into_response();
            set_upstream_header(response.headers_mut(), upstream_tag);
            SubscriptionAttempt::Ready(response)
        }
        Err(err) => {
            guard.mark_failed(&err.code, &err.message);
            capture.park_deferred(guard);
            let body = OpenAiErrorResponse::new(err.message, "api_error", None, Some(err.code));
            let mut response = (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response();
            set_upstream_header(response.headers_mut(), upstream_tag);
            SubscriptionAttempt::Failure {
                status: StatusCode::BAD_GATEWAY.as_u16(),
                falls_back: true,
                retry_after: None,
                response,
            }
        }
    }
}

fn bad_request_failure(message: &str, code: &str, upstream_tag: &str) -> SubscriptionAttempt {
    let (status, body) = OpenAiErrorResponse::bad_request_with_code(message, code);
    let mut response = (status, body).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_REQUEST.as_u16(),
        falls_back: false,
        retry_after: None,
        response,
    }
}

fn bad_request_upstream_failure(upstream_tag: &str) -> SubscriptionAttempt {
    let (status, body) =
        OpenAiErrorResponse::bad_request_with_code("Upstream rejected the request", "upstream_bad_request");
    let mut response = (status, body).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_REQUEST.as_u16(),
        falls_back: false,
        retry_after: None,
        response,
    }
}

fn not_logged_in_failure(message: String, upstream_tag: &str) -> SubscriptionAttempt {
    let body = OpenAiErrorResponse::new(
        message,
        "api_error",
        None,
        Some("subscription_not_logged_in".to_string()),
    );
    let mut response = (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_GATEWAY.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn not_eligible_failure(name: &str, upstream_tag: &str) -> SubscriptionAttempt {
    let body = OpenAiErrorResponse::new(
        format!(
            "Subscription '{name}' is not eligible for Antigravity: verify your Google account and run `gateway sub login {name}`"
        ),
        "api_error",
        None,
        Some("subscription_not_eligible".to_string()),
    );
    let mut response = (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_GATEWAY.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn upstream_auth_failure(name: &str, upstream_status: u16, upstream_tag: &str) -> SubscriptionAttempt {
    let body = OpenAiErrorResponse::new(
        format!("Subscription '{name}' upstream authentication failed ({upstream_status})"),
        "api_error",
        None,
        Some("upstream_auth".to_string()),
    );
    let mut response = (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_GATEWAY.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn unavailable_failure(name: &str, upstream_tag: &str) -> SubscriptionAttempt {
    let body = OpenAiErrorResponse::new(
        format!("The subscription '{name}' is unavailable"),
        "api_error",
        None,
        Some("upstream_unavailable".to_string()),
    );
    let mut response = (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::BAD_GATEWAY.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn model_not_found_failure(upstream_tag: &str) -> SubscriptionAttempt {
    let (status, body) =
        OpenAiErrorResponse::model_not_found(format!("The model '{upstream_tag}' does not exist"));
    let mut response = (status, body).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::NOT_FOUND.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn server_status_failure(name: &str, status: StatusCode, upstream_tag: &str) -> SubscriptionAttempt {
    let status_u16 = status.as_u16();
    let body = OpenAiErrorResponse::new(
        format!("Subscription '{name}' returned upstream status {status_u16}"),
        "api_error",
        None,
        Some("upstream_error".to_string()),
    );
    let mut response = (status, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: status_u16,
        falls_back: true,
        retry_after: None,
        response,
    }
}

fn map_upstream_error(
    name: &str,
    _model_id: &str,
    status: StatusCode,
    bytes: &[u8],
    retry_after_hdr: Option<HeaderValue>,
    now_unix: u64,
    upstream_tag: &str,
) -> SubscriptionAttempt {
    if status == StatusCode::FORBIDDEN {
        if is_subscription_required_403(status, bytes) {
            return not_eligible_failure(name, upstream_tag);
        }
        return upstream_auth_failure(name, 403, upstream_tag);
    }
    if status == StatusCode::NOT_FOUND {
        return model_not_found_failure(upstream_tag);
    }
    if status == StatusCode::BAD_REQUEST {
        return bad_request_upstream_failure(upstream_tag);
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        let retry_after = parse_antigravity_retry_after(retry_after_hdr.as_ref(), bytes, now_unix);
        let body = OpenAiErrorResponse::new(
            format!("Subscription '{name}' is rate limited"),
            "rate_limit_error",
            None,
            Some("rate_limit_exceeded".to_string()),
        );
        let mut response = (StatusCode::TOO_MANY_REQUESTS, axum::Json(body)).into_response();
        if let Some(hdr) = retry_after_hdr {
            response.headers_mut().insert(header::RETRY_AFTER, hdr);
        } else if let Some(dur) = retry_after {
            let secs = if dur.subsec_nanos() > 0 {
                dur.as_secs().saturating_add(1)
            } else {
                dur.as_secs()
            };
            if let Ok(v) = HeaderValue::from_str(&secs.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, v);
            }
        }
        set_upstream_header(response.headers_mut(), upstream_tag);
        return SubscriptionAttempt::Failure {
            status: StatusCode::TOO_MANY_REQUESTS.as_u16(),
            falls_back: true,
            retry_after,
            response,
        };
    }
    if status.is_server_error() {
        return server_status_failure(name, status, upstream_tag);
    }

    let status_u16 = status.as_u16();
    let error_type = if status.is_client_error() {
        "invalid_request_error"
    } else {
        "api_error"
    };
    let body = OpenAiErrorResponse::new(
        format!("Subscription '{name}' returned upstream status {status_u16}"),
        error_type,
        None,
        Some("upstream_error".to_string()),
    );
    let mut response = (status, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    let falls_back = matches!(status_u16, 401 | 402 | 403 | 404 | 408 | 429 | 500..=599);
    SubscriptionAttempt::Failure {
        status: status_u16,
        falls_back,
        retry_after: None,
        response,
    }
}

fn parse_antigravity_retry_after(
    retry_after_hdr: Option<&HeaderValue>,
    bytes: &[u8],
    now_unix: u64,
) -> Option<Duration> {
    if let Some(hdr) = retry_after_hdr.and_then(|v| v.to_str().ok()) {
        let trimmed = hdr.trim();
        if let Some(d) = parse_seconds_or_duration(trimmed) {
            return Some(d);
        }
        if let Some(ts) = parse_rfc3339_unix(trimmed) {
            return Some(Duration::from_secs(ts.saturating_sub(now_unix)));
        }
    }
    let val: Value = serde_json::from_slice(bytes).ok()?;
    let err = val.get("error").unwrap_or(&val);
    if let Some(details) = err.get("details").and_then(Value::as_array) {
        for item in details {
            if let Some(d) = extract_retry_from_obj(item, now_unix) {
                return Some(d);
            }
            if let Some(meta) = item.get("metadata")
                && let Some(d) = extract_retry_from_obj(meta, now_unix)
            {
                return Some(d);
            }
        }
    }
    extract_retry_from_obj(err, now_unix).or_else(|| extract_retry_from_obj(&val, now_unix))
}

fn extract_retry_from_obj(obj: &Value, now_unix: u64) -> Option<Duration> {
    for key in ["retryDelay", "quotaResetDelay"] {
        if let Some(v) = obj.get(key)
            && let Some(d) = parse_retry_delay_value(v)
        {
            return Some(d);
        }
    }
    for key in ["resetTime", "quotaResetTimeStamp", "resetAt", "reset_at"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str)
            && let Some(ts) = parse_rfc3339_unix(s)
        {
            return Some(Duration::from_secs(ts.saturating_sub(now_unix)));
        }
    }
    None
}

fn parse_retry_delay_value(val: &Value) -> Option<Duration> {
    match val {
        Value::String(s) => parse_seconds_or_duration(s),
        Value::Number(n) => n
            .as_f64()
            .filter(|f| f.is_finite() && *f >= 0.0)
            .and_then(|f| Duration::try_from_secs_f64(f).ok()),
        Value::Object(map) => {
            let secs = map.get("seconds").and_then(Value::as_u64).unwrap_or(0);
            let nanos = map
                .get("nanos")
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n < 1_000_000_000)
                .unwrap_or(0);
            if map.contains_key("seconds") || map.contains_key("nanos") {
                Some(Duration::new(secs, nanos))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_seconds_or_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(secs) = s.parse::<f64>()
        && secs.is_finite()
        && secs >= 0.0
    {
        return Duration::try_from_secs_f64(secs).ok();
    }
    if let Some(num) = s.strip_suffix(['s', 'S'])
        && let Ok(secs) = num.trim().parse::<f64>()
        && secs.is_finite()
        && secs >= 0.0
    {
        return Duration::try_from_secs_f64(secs).ok();
    }
    // Compound Go/Google duration strings such as `1h2m3.5s` or `15m`
    let mut total_secs = 0.0_f64;
    let mut cur = String::new();
    let mut matched = false;
    for ch in s.chars() {
        if ch.is_ascii_digit() || ch == '.' {
            cur.push(ch);
            continue;
        }
        let val: f64 = cur.parse().ok()?;
        if !val.is_finite() || val < 0.0 {
            return None;
        }
        cur.clear();
        let mult = match ch {
            'h' | 'H' => 3_600.0,
            'm' | 'M' => 60.0,
            's' | 'S' => 1.0,
            _ => return None,
        };
        total_secs += val * mult;
        matched = true;
    }
    if matched && cur.is_empty() && total_secs.is_finite() && total_secs >= 0.0 {
        Duration::try_from_secs_f64(total_secs).ok()
    } else {
        None
    }
}
