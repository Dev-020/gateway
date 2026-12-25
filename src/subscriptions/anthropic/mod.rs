//! Anthropic Claude subscription OAuth login, usage reader, model cache, and API client.

pub mod translate;

use std::collections::VecDeque;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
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
use serde_json::Value;

use super::effort::{self, EffortLevel};
use super::oauth::{
    BrowserOpener, DEFAULT_LOGIN_TIMEOUT, OAuthBodyStyle, OAuthLoginConfig, OAuthRefreshConfig,
    OAuthTokenState, RateLimitSnapshot, RateLimitWindowSnapshot, TokenStore, run_headless_login,
    run_loopback_login,
};
use super::{
    CLAUDE_CLI_USER_AGENT, SubscriptionAttempt, SubscriptionError, SubscriptionProvider, SubscriptionRequest,
    UsageReport, UsageSource, UsageWindow, fallback_cached_usage, parse_rfc3339_unix, set_upstream_header,
};
pub use super::{format_age, format_unix_rfc3339};
use crate::api::errors::OpenAiErrorResponse;
use crate::api::sse::{current_epoch_seconds, format_sse_error};
use crate::config::{SubscriptionConfig, ThinkingOutputMode};
use crate::passthrough::{Clock, DEFAULT_MODEL_CACHE_TTL};
use crate::secret::{Secret, SecretVault};
use crate::traffic::http::{HttpAttemptGuard, UpstreamCapture, http_failure_code};
use translate::{ModelInfo, SseFrameDecoder, StreamTranslator, parse_models_response};

pub const ANTHROPIC_AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
pub const ANTHROPIC_TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
pub const ANTHROPIC_USAGE_URL: &str = "https://api.anthropic.com/api/oauth/usage";
pub const ANTHROPIC_MESSAGES_URL: &str = "https://api.anthropic.com/v1/messages";
pub const ANTHROPIC_MODELS_URL: &str = "https://api.anthropic.com/v1/models";
pub const ANTHROPIC_HEADLESS_REDIRECT_URL: &str = "https://platform.claude.com/oauth/code/callback";
pub const ANTHROPIC_LOOPBACK_PORT: u16 = 53692;
pub const ANTHROPIC_CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
pub const ANTHROPIC_SCOPES: &str = "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";
pub const ANTHROPIC_OAUTH_BETA: &str = "oauth-2025-04-20";
pub const ANTHROPIC_BETA_HEADER: &str = "claude-code-20250219,oauth-2025-04-20";
pub const ANTHROPIC_API_VERSION: &str = "2023-06-01";

const USAGE_HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const MODELS_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const MODELS_FAILURE_BACKOFF: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Endpoints and OAuth client settings for Anthropic subscriptions.
///
/// Always uses the built-in constants in production; tests inject mock URLs via this struct.
#[derive(Debug, Clone)]
pub struct AnthropicEndpoints {
    pub authorize_url: String,
    pub token_url: String,
    pub usage_url: String,
    pub messages_url: String,
    pub models_url: String,
    pub headless_redirect_url: String,
    pub loopback_port: u16,
    pub client_id: String,
    pub scopes: String,
}

impl Default for AnthropicEndpoints {
    fn default() -> Self {
        Self {
            authorize_url: ANTHROPIC_AUTHORIZE_URL.to_string(),
            token_url: ANTHROPIC_TOKEN_URL.to_string(),
            usage_url: ANTHROPIC_USAGE_URL.to_string(),
            messages_url: ANTHROPIC_MESSAGES_URL.to_string(),
            models_url: ANTHROPIC_MODELS_URL.to_string(),
            headless_redirect_url: ANTHROPIC_HEADLESS_REDIRECT_URL.to_string(),
            loopback_port: ANTHROPIC_LOOPBACK_PORT,
            client_id: ANTHROPIC_CLIENT_ID.to_string(),
            scopes: ANTHROPIC_SCOPES.to_string(),
        }
    }
}

struct CachedModels {
    at: Instant,
    models: Vec<ModelInfo>,
}

type ModelsFlight = Shared<BoxFuture<'static, Vec<ModelInfo>>>;

#[derive(Default)]
struct ModelsState {
    good: Option<CachedModels>,
    failed_at: Option<Instant>,
    inflight: Option<ModelsFlight>,
}

/// Anthropic subscription backend (OAuth login, usage reader, model cache, and `/v1/messages` client).
#[derive(Clone)]
pub struct AnthropicSubscription {
    store: TokenStore,
    endpoints: AnthropicEndpoints,
    configured_models: Option<Vec<String>>,
    thinking: ThinkingOutputMode,
    login_timeout: Duration,
    usage_http_timeout: Duration,
    model_cache_ttl: Duration,
    clock: Clock,
    models_state: Arc<Mutex<ModelsState>>,
    warned_models: Arc<AtomicBool>,
    http: reqwest::Client,
}

impl std::fmt::Debug for AnthropicSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnthropicSubscription")
            .field("name", &self.store.name())
            .field("thinking", &self.thinking)
            .field("configured_models", &self.configured_models)
            .finish()
    }
}

impl AnthropicSubscription {
    pub fn new(name: impl Into<String>, data_dir: &Path) -> Self {
        Self::with_store_and_endpoints(TokenStore::new(data_dir, name), AnthropicEndpoints::default())
    }

    pub fn with_config(name: impl Into<String>, data_dir: &Path, cfg: &SubscriptionConfig) -> Self {
        Self::new(name, data_dir)
            .with_thinking(cfg.thinking)
            .with_configured_models(cfg.models.clone())
    }

    pub fn with_store_and_endpoints(store: TokenStore, endpoints: AnthropicEndpoints) -> Self {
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
            usage_http_timeout: USAGE_HTTP_TIMEOUT,
            model_cache_ttl: DEFAULT_MODEL_CACHE_TTL,
            clock: Arc::new(Instant::now),
            models_state: Arc::new(Mutex::new(ModelsState::default())),
            warned_models: Arc::new(AtomicBool::new(false)),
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

    pub fn with_usage_http_timeout(mut self, timeout: Duration) -> Self {
        self.usage_http_timeout = timeout;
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

    pub fn refresh_config(&self) -> OAuthRefreshConfig {
        OAuthRefreshConfig {
            token_url: self.endpoints.token_url.clone(),
            client_id: self.endpoints.client_id.clone(),
            client_secret: None,
            body_style: OAuthBodyStyle::Json,
            user_agent: Some(CLAUDE_CLI_USER_AGENT.to_string()),
            rotating_refresh: true,
        }
    }

    pub fn login_config(&self) -> OAuthLoginConfig {
        OAuthLoginConfig {
            authorize_url: self.endpoints.authorize_url.clone(),
            token_url: self.endpoints.token_url.clone(),
            client_id: self.endpoints.client_id.clone(),
            client_secret: None,
            scopes: self.endpoints.scopes.clone(),
            preferred_port: self.endpoints.loopback_port,
            callback_path: "/callback".to_string(),
            headless_redirect_url: self.endpoints.headless_redirect_url.clone(),
            login_timeout: self.login_timeout,
            body_style: OAuthBodyStyle::Json,
            user_agent: Some(CLAUDE_CLI_USER_AGENT.to_string()),
            extra_auth_params: vec![("code".to_string(), "true".to_string())],
        }
    }

    pub async fn login(
        &self,
        browser: &dyn BrowserOpener,
        out: &mut (dyn Write + Send),
    ) -> Result<OAuthTokenState, SubscriptionError> {
        run_loopback_login(&self.store, &self.login_config(), browser, out).await
    }

    pub async fn login_headless(
        &self,
        input: &mut (dyn BufRead + Send),
        out: &mut (dyn Write + Send),
    ) -> Result<OAuthTokenState, SubscriptionError> {
        run_headless_login(&self.store, &self.login_config(), input, out).await
    }

    pub async fn logout(&self) -> Result<bool, SubscriptionError> {
        self.store.logout().await
    }

    fn apply_cli_headers(
        &self,
        req: reqwest::RequestBuilder,
        access: &Secret,
        accept: &'static str,
    ) -> reqwest::RequestBuilder {
        let mut auth_val = HeaderValue::from_str(&format!("Bearer {}", access.expose_secret()))
            .unwrap_or_else(|_| HeaderValue::from_static(""));
        auth_val.set_sensitive(true);
        req.header(header::AUTHORIZATION, auth_val)
            .header(header::ACCEPT, accept)
            .header(header::CONTENT_TYPE, "application/json")
            .header("anthropic-version", ANTHROPIC_API_VERSION)
            .header("anthropic-dangerous-direct-browser-access", "true")
            .header("user-agent", CLAUDE_CLI_USER_AGENT)
            .header("x-app", "cli")
            .header("anthropic-beta", ANTHROPIC_BETA_HEADER)
    }

    async fn fetch_usage_http(&self, access: &Secret) -> Result<(reqwest::StatusCode, Bytes), String> {
        let deadline = tokio::time::Instant::now() + self.usage_http_timeout;
        let resp = tokio::time::timeout_at(
            deadline,
            self.http
                .get(&self.endpoints.usage_url)
                .header("Authorization", format!("Bearer {}", access.expose_secret()))
                .header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .header("anthropic-version", ANTHROPIC_API_VERSION)
                .header("anthropic-dangerous-direct-browser-access", "true")
                .header("user-agent", CLAUDE_CLI_USER_AGENT)
                .header("x-app", "cli")
                .header("anthropic-beta", ANTHROPIC_OAUTH_BETA)
                .send(),
        )
        .await
        .map_err(|_| "usage request timed out".to_string())?
        .map_err(|e| e.without_url().to_string())?;

        let status = resp.status();
        let bytes = tokio::time::timeout_at(deadline, resp.bytes())
            .await
            .map_err(|_| "usage response body timed out".to_string())?
            .map_err(|e| e.without_url().to_string())?;
        Ok((status, bytes))
    }

    async fn fallback_cached_usage(&self) -> UsageReport {
        fallback_cached_usage(&self.store, None).await
    }

    async fn persist_usage_windows(&self, windows: &[UsageWindow]) {
        if windows.is_empty() {
            return;
        }
        let find_window = |label: &str| -> Option<RateLimitWindowSnapshot> {
            windows
                .iter()
                .find(|w| w.label == label)
                .map(|w| RateLimitWindowSnapshot {
                    used_percent: w.used_percent,
                    status: None,
                    reset_at_unix: w.reset_at.as_deref().and_then(parse_rfc3339_unix),
                })
        };
        let snap = RateLimitSnapshot {
            captured_at_unix: self.store.now_unix(),
            five_hour: find_window("5h"),
            seven_day: find_window("7d"),
            status: None,
            reset_at_unix: None,
            windows: windows.to_vec(),
        };
        if let Err(e) = self.store.write_usage_cache(snap).await {
            tracing::debug!(
                subscription = self.name(),
                error = %e,
                "failed to persist subscription usage cache"
            );
        }
    }

    /// Return cached `/v1/models` metadata, sharing one concurrent fetch across callers.
    /// Returns `Err(())` when the model list is unavailable and no cached list exists.
    async fn cached_model_infos_checked(&self) -> Result<Vec<ModelInfo>, ()> {
        let flight = {
            let now = (self.clock)();
            let mut m = self.models_state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = &m.good
                && now.saturating_duration_since(c.at) < self.model_cache_ttl
            {
                return Ok(c.models.clone());
            }
            if let Some(failed) = m.failed_at
                && now.saturating_duration_since(failed) < MODELS_FAILURE_BACKOFF
            {
                return m.good.as_ref().map(|c| c.models.clone()).ok_or(());
            }
            match &m.inflight {
                Some(f) => f.clone(),
                None => {
                    let f = self.spawn_models_refresh();
                    m.inflight = Some(f.clone());
                    f
                }
            }
        };
        let list = flight.await;
        if list.is_empty() {
            let m = self.models_state.lock().unwrap_or_else(|e| e.into_inner());
            if m.good.is_none() {
                return Err(());
            }
        }
        Ok(list)
    }

    /// Return cached `/v1/models` metadata, returning an empty list if unavailable.
    async fn cached_model_infos(&self) -> Vec<ModelInfo> {
        self.cached_model_infos_checked().await.unwrap_or_default()
    }

    fn spawn_models_refresh(&self) -> ModelsFlight {
        let this = self.clone();
        let handle = tokio::spawn(async move {
            let fetched = this.fetch_models_uncached().await;
            let mut m = this.models_state.lock().unwrap_or_else(|e| e.into_inner());
            m.inflight = None;
            match fetched {
                Ok(models) => {
                    m.good = Some(CachedModels {
                        at: (this.clock)(),
                        models: models.clone(),
                    });
                    m.failed_at = None;
                    models
                }
                Err(ModelFetchFailure::NotLoggedIn) => {
                    // Do not poison the 30s failure backoff when the user has not logged in yet.
                    m.good.as_ref().map(|c| c.models.clone()).unwrap_or_default()
                }
                Err(ModelFetchFailure::Failed) => {
                    m.failed_at = Some((this.clock)());
                    if !this.warned_models.swap(true, Ordering::Relaxed) {
                        tracing::warn!(subscription = this.name(), "cannot fetch subscription model list");
                    }
                    m.good.as_ref().map(|c| c.models.clone()).unwrap_or_default()
                }
            }
        });
        async move { handle.await.unwrap_or_default() }.boxed().shared()
    }

    async fn fetch_models_uncached(&self) -> Result<Vec<ModelInfo>, ModelFetchFailure> {
        let deadline = tokio::time::Instant::now() + MODELS_FETCH_TIMEOUT;
        let refresh_cfg = self.refresh_config();
        let access =
            match tokio::time::timeout_at(deadline, self.store.get_valid_access_token(&refresh_cfg)).await {
                Ok(Ok(tok)) => tok,
                Ok(Err(SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. })) => {
                    return Err(ModelFetchFailure::NotLoggedIn);
                }
                _ => return Err(ModelFetchFailure::Failed),
            };

        let mut resp = self
            .fetch_models_once(&access, deadline)
            .await
            .map_err(|()| ModelFetchFailure::Failed)?;

        if resp.0 == StatusCode::UNAUTHORIZED {
            let new_access =
                match tokio::time::timeout_at(deadline, self.store.refresh_after_401(&access, &refresh_cfg))
                    .await
                {
                    Ok(Ok(tok)) => tok,
                    Ok(Err(SubscriptionError::NotLoggedIn { .. } | SubscriptionError::LoggedOut { .. })) => {
                        return Err(ModelFetchFailure::NotLoggedIn);
                    }
                    _ => return Err(ModelFetchFailure::Failed),
                };
            resp = self
                .fetch_models_once(&new_access, deadline)
                .await
                .map_err(|()| ModelFetchFailure::Failed)?;
        }

        if !resp.0.is_success() {
            return Err(ModelFetchFailure::Failed);
        }
        let val: Value = serde_json::from_slice(&resp.1).map_err(|_| ModelFetchFailure::Failed)?;
        Ok(parse_models_response(&val))
    }

    async fn fetch_models_once(
        &self,
        access: &Secret,
        deadline: tokio::time::Instant,
    ) -> Result<(StatusCode, Bytes), ()> {
        let req = self.apply_cli_headers(
            self.http.get(&self.endpoints.models_url),
            access,
            "application/json",
        );
        let resp = tokio::time::timeout_at(deadline, req.send())
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        let status = resp.status();
        let bytes = tokio::time::timeout_at(deadline, resp.bytes())
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        Ok((status, bytes))
    }

    async fn resolve_model_and_effort(
        &self,
        model_id: &str,
        app_effort: Option<(EffortLevel, &str)>,
        request_deadline: tokio::time::Instant,
    ) -> Result<(ModelInfo, Option<EffortLevel>, effort::EffortRecord), ResolveModelFailure> {
        let infos = match tokio::time::timeout_at(request_deadline, self.cached_model_infos_checked()).await {
            Ok(Ok(list)) => list,
            Ok(Err(())) | Err(_) => {
                if effort::split_level_id(model_id).is_some() {
                    return Err(ResolveModelFailure::Unavailable);
                }
                let (sent, rec) = effort::resolve_effort(app_effort, None, &[]);
                return Ok((ModelInfo::unknown(model_id), sent, rec));
            }
        };
        // 1. Exact match: a real model name always wins.
        if let Some(info) = infos.iter().find(|m| m.id == model_id).cloned() {
            let (sent, rec) = effort::resolve_effort(app_effort, None, &info.effort_levels);
            return Ok((info, sent, rec));
        }
        // 2. `<model>-<level>` where `<model>` is in the list and takes effort.
        if let Some((base, id_level)) = effort::split_level_id(model_id)
            && let Some(base_info) = infos.into_iter().find(|m| m.id == base)
        {
            if base_info.effort_levels.is_empty() {
                return Err(ResolveModelFailure::NotFound);
            }
            let (sent, rec) = effort::resolve_effort(app_effort, Some(id_level), &base_info.effort_levels);
            return Ok((base_info, sent, rec));
        }
        // 3. Unknown id: pass through unchanged so the provider refuses it as today.
        let (sent, rec) = effort::resolve_effort(app_effort, None, &[]);
        Ok((ModelInfo::unknown(model_id), sent, rec))
    }

    async fn send_messages_http(
        &self,
        access: &Secret,
        body: &Bytes,
        stream: bool,
        deadline: tokio::time::Instant,
        guard: &mut HttpAttemptGuard,
    ) -> Result<reqwest::Response, ()> {
        let accept = if stream {
            "text/event-stream"
        } else {
            "application/json"
        };
        let req = self
            .apply_cli_headers(self.http.post(&self.endpoints.messages_url), access, accept)
            .body(body.clone());
        let built = req.build().map_err(|_| ())?;
        guard.set_sent(built.url().as_str(), built.headers(), Some(body.as_ref()));
        tokio::time::timeout_at(deadline, self.http.execute(built))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())
    }
}

enum ModelFetchFailure {
    NotLoggedIn,
    Failed,
}

enum ResolveModelFailure {
    Unavailable,
    NotFound,
}

#[async_trait]
impl SubscriptionProvider for AnthropicSubscription {
    fn name(&self) -> &str {
        self.store.name()
    }

    async fn model_ids(&self) -> Vec<String> {
        let infos = self.cached_model_infos().await;
        match &self.configured_models {
            Some(allowed) => infos
                .into_iter()
                .map(|m| m.id)
                .filter(|id| allowed.iter().any(|a| a == id))
                .collect(),
            None => infos.into_iter().map(|m| m.id).collect(),
        }
    }

    async fn extra_model_ids(&self, exact_ids: &[String]) -> Vec<String> {
        let infos = self.cached_model_infos().await;
        let mut out = Vec::new();
        for id in exact_ids {
            // Exact real model ids are already handled by `model_ids()`.
            if infos.iter().any(|m| m.id == *id) {
                continue;
            }
            let Some((base, _level)) = effort::split_level_id(id) else {
                continue;
            };
            let Some(base_info) = infos.iter().find(|m| m.id == base) else {
                continue;
            };
            if base_info.effort_levels.is_empty() {
                continue;
            }
            if let Some(allowed) = &self.configured_models
                && !allowed.iter().any(|a| a == id || a == base)
            {
                continue;
            }
            out.push(id.clone());
        }
        out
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
        let upstream_tag = format!("{}/{model_id}", self.name());
        let mut guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));

        let req_json: Value = match serde_json::from_slice::<Value>(req.raw_body) {
            Ok(v) if v.is_object() => v,
            Ok(_) => {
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
                return finish_err(
                    guard,
                    "invalid_request",
                    "Invalid JSON body",
                    bad_request_failure("Invalid JSON body", "invalid_json", &upstream_tag),
                );
            }
        };

        let app_effort = match effort::parse_app_effort(req_json.get("reasoning_effort")) {
            Ok(e) => e,
            Err(msg) => {
                return finish_err(
                    guard,
                    "invalid_request",
                    &msg,
                    bad_request_failure(&msg, "invalid_request_error", &upstream_tag),
                );
            }
        };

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

        let (model_info, sent_effort, effort_rec) = match self
            .resolve_model_and_effort(
                model_id,
                app_effort.as_ref().map(|(l, s)| (*l, s.as_str())),
                request_deadline,
            )
            .await
        {
            Ok(res) => res,
            Err(ResolveModelFailure::Unavailable) => {
                return finish_err(
                    guard,
                    "network",
                    "subscription model list unavailable",
                    unavailable_failure(self.name(), &upstream_tag),
                );
            }
            Err(ResolveModelFailure::NotFound) => {
                let msg = format!("The model '{upstream_tag}' does not exist");
                return finish_err(
                    guard,
                    "other",
                    &msg,
                    model_not_found_failure(msg.clone(), &upstream_tag),
                );
            }
        };
        guard.set_effort(effort_rec.clone());
        if !effort_rec.is_empty() {
            tracing::debug!(
                subscription = self.name(),
                model = model_id,
                resolved_model = %model_info.id,
                effort = effort_rec.effort.as_deref().unwrap_or(""),
                effort_from = effort_rec.effort_from.as_deref().unwrap_or(""),
                effort_asked = effort_rec.effort_asked.as_deref().unwrap_or(""),
                effort_in_id = effort_rec.effort_in_id.as_deref().unwrap_or(""),
                "reasoning effort"
            );
        }
        let translated = match translate::translate_request_with_effort(
            &req_json,
            &model_info,
            self.thinking,
            sent_effort,
        ) {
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

        if !translated.dropped_settings.is_empty() {
            let dropped = translated.dropped_settings.join(", ");
            tracing::warn!(
                profile = req.profile_name,
                model = %upstream_tag,
                dropped_settings = %dropped,
                "subscription model ignores unsupported settings ({dropped}); dropping for profile '{}' model '{}'",
                req.profile_name,
                upstream_tag
            );
        }

        let body_bytes = match serde_json::to_vec(&translated.body) {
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

        let mut resp = match self
            .send_messages_http(
                &access,
                &body_bytes,
                translated.stream,
                request_deadline,
                &mut guard,
            )
            .await
        {
            Ok(r) => r,
            Err(()) => {
                return finish_err(
                    guard,
                    "network",
                    "upstream request failed or timed out",
                    unavailable_failure(self.name(), &upstream_tag),
                );
            }
        };

        if resp.status() == StatusCode::UNAUTHORIZED {
            guard.set_response_meta(StatusCode::UNAUTHORIZED.as_u16(), resp.headers());
            guard.mark_failed("auth", "HTTP 401");
            guard.set_took_over_by(self.name());
            guard.finish();
            drop(resp);

            guard = HttpAttemptGuard::start(&capture, "subscription", self.name(), Some(model_id));
            guard.set_effort(effort_rec.clone());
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
                        guard,
                        "auth",
                        &msg,
                        not_logged_in_failure(msg.clone(), &upstream_tag),
                    );
                }
                Ok(Err(_)) | Err(_) => {
                    return finish_err(
                        guard,
                        "auth",
                        "token refresh after 401 failed",
                        unavailable_failure(self.name(), &upstream_tag),
                    );
                }
            };
            resp = match self
                .send_messages_http(
                    &access,
                    &body_bytes,
                    translated.stream,
                    request_deadline,
                    &mut guard,
                )
                .await
            {
                Ok(r) => r,
                Err(()) => {
                    return finish_err(
                        guard,
                        "network",
                        "upstream request failed or timed out",
                        unavailable_failure(self.name(), &upstream_tag),
                    );
                }
            };
        }

        if let Some(snap) = parse_rate_limit_headers(resp.headers(), self.store.now_unix()) {
            let usage_deadline = request_deadline.min(tokio::time::Instant::now() + Duration::from_secs(1));
            match tokio::time::timeout_at(usage_deadline, self.store.write_usage_cache(snap)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::debug!(
                        subscription = self.name(),
                        error = %e,
                        "failed to persist subscription usage cache"
                    );
                }
                Err(_) => {
                    tracing::debug!(
                        subscription = self.name(),
                        "timed out persisting subscription usage cache"
                    );
                }
            }
        }

        let status = resp.status();
        let status_u16 = status.as_u16();
        let resp_headers = resp.headers().clone();
        guard.set_response_meta(status_u16, &resp_headers);
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return finish_err(
                guard,
                "auth",
                &format!("HTTP {status_u16}"),
                upstream_auth_failure(self.name(), status_u16, &upstream_tag),
            );
        }

        if !status.is_success() {
            let retry_after = resp.headers().get(header::RETRY_AFTER).cloned();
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
                upstream_status_failure(self.name(), status, &err_bytes, retry_after, &upstream_tag),
            );
        }

        if translated.stream {
            guard.force_sse_mode();
            let response = build_streaming_response(
                resp,
                translated.tool_names,
                self.thinking,
                translated.include_usage,
                request_deadline,
                &upstream_tag,
                guard,
            );
            return SubscriptionAttempt::Ready(response);
        }

        let bytes = match tokio::time::timeout_at(request_deadline, resp.bytes()).await {
            Ok(Ok(b)) => b,
            _ => {
                return finish_err(
                    guard,
                    "network",
                    "failed reading upstream response body",
                    unavailable_failure(self.name(), &upstream_tag),
                );
            }
        };
        let msg_json: Value = match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) if v.is_object() => v,
            _ => {
                guard.set_raw_response_body(&bytes);
                return finish_err(
                    guard,
                    "provider_error",
                    "upstream returned invalid JSON",
                    unavailable_failure(self.name(), &upstream_tag),
                );
            }
        };
        let openai_body = translate::translate_response_with_meta(
            &msg_json,
            &translated.tool_names,
            self.thinking,
            None,
            current_epoch_seconds(),
        );
        guard.set_response_json(status_u16, &resp_headers, openai_body.clone());
        guard.mark_ok();
        guard.finish();
        let mut response = (StatusCode::OK, axum::Json(openai_body)).into_response();
        set_upstream_header(response.headers_mut(), &upstream_tag);
        SubscriptionAttempt::Ready(response)
    }

    async fn usage(&self) -> UsageReport {
        let name = self.store.name().to_string();
        let refresh_cfg = self.refresh_config();
        let mut access = match self.store.get_valid_access_token(&refresh_cfg).await {
            Ok(tok) => tok,
            Err(e) => {
                return UsageReport {
                    name,
                    windows: Vec::new(),
                    source: None,
                    note: Some(e.to_string()),
                };
            }
        };

        let (mut status, mut bytes) = match self.fetch_usage_http(&access).await {
            Ok(r) => r,
            Err(msg) => {
                return UsageReport {
                    name,
                    windows: Vec::new(),
                    source: None,
                    note: Some(msg),
                };
            }
        };

        if status == reqwest::StatusCode::UNAUTHORIZED {
            match self.store.refresh_after_401(&access, &refresh_cfg).await {
                Ok(new_access) => {
                    access = new_access;
                    (status, bytes) = match self.fetch_usage_http(&access).await {
                        Ok(r) => r,
                        Err(msg) => {
                            return UsageReport {
                                name,
                                windows: Vec::new(),
                                source: None,
                                note: Some(msg),
                            };
                        }
                    };
                }
                Err(e) => {
                    return UsageReport {
                        name,
                        windows: Vec::new(),
                        source: None,
                        note: Some(e.to_string()),
                    };
                }
            }
        }

        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return self.fallback_cached_usage().await;
        }

        if !status.is_success() {
            return UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: Some(format!("usage endpoint returned status {}", status.as_u16())),
            };
        }

        match serde_json::from_slice::<AnthropicUsageResponse>(&bytes) {
            Ok(parsed) => {
                let windows = parsed.into_windows();
                self.persist_usage_windows(&windows).await;
                UsageReport {
                    name,
                    windows,
                    source: Some(UsageSource::Live),
                    note: None,
                }
            }
            Err(_) => UsageReport {
                name,
                windows: Vec::new(),
                source: None,
                note: Some("usage response is not valid JSON".to_string()),
            },
        }
    }

    fn attach_secret_vault(&self, vault: SecretVault) {
        self.store.attach_secret_vault(vault);
    }
}

fn build_streaming_response(
    resp: reqwest::Response,
    tool_names: translate::ToolNames,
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

    let translator =
        StreamTranslator::new(tool_names, thinking, include_usage).with_created(current_epoch_seconds());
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

fn model_not_found_failure(message: String, upstream_tag: &str) -> SubscriptionAttempt {
    let body = OpenAiErrorResponse::new(
        message,
        "invalid_request_error",
        None,
        Some("model_not_found".to_string()),
    );
    let mut response = (StatusCode::NOT_FOUND, axum::Json(body)).into_response();
    set_upstream_header(response.headers_mut(), upstream_tag);
    SubscriptionAttempt::Failure {
        status: StatusCode::NOT_FOUND.as_u16(),
        falls_back: true,
        retry_after: None,
        response,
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

fn upstream_status_failure(
    name: &str,
    status: StatusCode,
    bytes: &[u8],
    retry_after: Option<HeaderValue>,
    upstream_tag: &str,
) -> SubscriptionAttempt {
    let status_u16 = status.as_u16();
    let (upstream_type, upstream_msg) = parse_anthropic_error(bytes);
    let (error_type, code, message) = if status == StatusCode::TOO_MANY_REQUESTS {
        (
            "rate_limit_error",
            "rate_limit_exceeded".to_string(),
            upstream_msg.unwrap_or_else(|| format!("Subscription '{name}' is rate limited")),
        )
    } else {
        let err_type = if status.is_client_error() {
            "invalid_request_error"
        } else {
            "api_error"
        };
        (
            err_type,
            upstream_type.unwrap_or_else(|| "upstream_error".to_string()),
            upstream_msg
                .unwrap_or_else(|| format!("Subscription '{name}' returned upstream status {status_u16}")),
        )
    };

    let body = OpenAiErrorResponse::new(message, error_type, None, Some(code));
    let mut response = (status, axum::Json(body)).into_response();
    if let Some(ra) = retry_after {
        response.headers_mut().insert(header::RETRY_AFTER, ra);
    }
    set_upstream_header(response.headers_mut(), upstream_tag);
    let falls_back = matches!(status_u16, 401 | 402 | 403 | 404 | 408 | 429 | 500..=599);
    SubscriptionAttempt::Failure {
        status: status_u16,
        falls_back,
        retry_after: None,
        response,
    }
}

fn parse_anthropic_error(bytes: &[u8]) -> (Option<String>, Option<String>) {
    let Ok(val) = serde_json::from_slice::<Value>(bytes) else {
        return (None, None);
    };
    let err = val.get("error").unwrap_or(&val);
    let code = err
        .get("type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let msg = err
        .get("message")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    (code, msg)
}

/// Extract `anthropic-ratelimit-unified-*` headers into a [`RateLimitSnapshot`].
pub fn parse_rate_limit_headers(
    headers: &reqwest::header::HeaderMap,
    captured_at_unix: u64,
) -> Option<RateLimitSnapshot> {
    let has_unified = headers
        .keys()
        .any(|k| k.as_str().starts_with("anthropic-ratelimit-unified-"));
    if !has_unified {
        return None;
    }

    let get_str = |name: &str| -> Option<String> {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let get_u64 = |name: &str| -> Option<u64> { get_str(name)?.parse::<u64>().ok() };
    let get_pct = |name: &str| -> Option<f64> {
        get_str(name)?
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .map(|u| (u * 100.0).clamp(0.0, 100.0))
    };

    let five_hour =
        get_pct("anthropic-ratelimit-unified-5h-utilization").map(|used_percent| RateLimitWindowSnapshot {
            used_percent,
            status: get_str("anthropic-ratelimit-unified-5h-status"),
            reset_at_unix: get_u64("anthropic-ratelimit-unified-5h-reset"),
        });
    let seven_day =
        get_pct("anthropic-ratelimit-unified-7d-utilization").map(|used_percent| RateLimitWindowSnapshot {
            used_percent,
            status: get_str("anthropic-ratelimit-unified-7d-status"),
            reset_at_unix: get_u64("anthropic-ratelimit-unified-7d-reset"),
        });

    Some(RateLimitSnapshot {
        captured_at_unix,
        five_hour,
        seven_day,
        status: get_str("anthropic-ratelimit-unified-status"),
        reset_at_unix: get_u64("anthropic-ratelimit-unified-reset"),
        windows: Vec::new(),
    })
}

#[derive(Deserialize)]
struct AnthropicUsageWindow {
    #[serde(default)]
    utilization: Option<f64>,
    #[serde(default)]
    resets_at: Option<String>,
}

#[derive(Deserialize)]
struct AnthropicUsageResponse {
    #[serde(default)]
    five_hour: Option<AnthropicUsageWindow>,
    #[serde(default)]
    seven_day: Option<AnthropicUsageWindow>,
    #[serde(default)]
    seven_day_sonnet: Option<AnthropicUsageWindow>,
    #[serde(default)]
    seven_day_opus: Option<AnthropicUsageWindow>,
    #[serde(default)]
    seven_day_oauth_apps: Option<AnthropicUsageWindow>,
    #[serde(default)]
    seven_day_cowork: Option<AnthropicUsageWindow>,
}

impl AnthropicUsageResponse {
    fn into_windows(self) -> Vec<UsageWindow> {
        let mut windows = Vec::new();
        for (label, win) in [
            ("5h", self.five_hour),
            ("7d", self.seven_day),
            ("7d_sonnet", self.seven_day_sonnet),
            ("7d_opus", self.seven_day_opus),
            ("7d_oauth_apps", self.seven_day_oauth_apps),
            ("7d_cowork", self.seven_day_cowork),
        ] {
            if let Some(w) = win
                && let Some(u) = w.utilization
            {
                let used = u.clamp(0.0, 100.0);
                windows.push(UsageWindow {
                    label: label.to_string(),
                    used_percent: used,
                    remaining_percent: (100.0 - used).max(0.0),
                    reset_at: w.resets_at,
                });
            }
        }
        windows
    }
}
