//! Subscription model providers (`[subscriptions.*]`): token store, OAuth, and usage reporting.

pub mod anthropic;
pub mod antigravity;
pub mod effort;
pub mod oauth;

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::api::errors::OpenAiErrorResponse;
use crate::config::{Config, ProfileConfig, SubscriptionKind};
use crate::secret::SecretVault;
use crate::traffic::http::UpstreamCapture;

/// Shared User-Agent header value confirmed in Stage 0 probes.
pub const CLAUDE_CLI_USER_AGENT: &str = "claude-cli/2.1.280";

/// Errors produced by subscription token storage, OAuth login/refresh, and usage checks.
///
/// Invariant: no error variant carries a token, authorization code, PKCE verifier, or email.
#[derive(Debug, thiserror::Error)]
pub enum SubscriptionError {
    #[error("subscription '{name}' is not configured")]
    NotConfigured { name: String },
    #[error("subscription '{name}' is not logged in: run `gateway sub login {name}`")]
    NotLoggedIn { name: String },
    #[error("logged out: run `gateway sub login {name}`")]
    LoggedOut { name: String },
    #[error("timed out waiting for lock on subscription '{name}'")]
    LockTimeout { name: String },
    #[error("cannot restrict subscription folder access: {0}")]
    FolderAccess(String),
    #[error("OAuth state mismatch")]
    StateMismatch,
    #[error("missing authorization code")]
    MissingCode,
    #[error("pasted authorization input exceeds maximum length of {max_bytes} bytes")]
    PasteTooLarge { max_bytes: usize },
    #[error("OAuth login timed out or was cancelled")]
    LoginTimeout,
    #[error("OAuth request failed for subscription '{name}': {message}")]
    Http { name: String, message: String },
    #[error("OAuth endpoint returned status {status} for subscription '{name}' ({code})")]
    OAuthStatus { name: String, status: u16, code: String },
    #[error("I/O error for subscription '{name}': {message}")]
    Io { name: String, message: String },
    #[error("invalid token or usage JSON for subscription '{name}': {message}")]
    Json { name: String, message: String },
}

/// Where a [`UsageReport`]'s numbers came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageSource {
    Live,
    CachedAt(u64),
}

/// One normalized quota window in a [`UsageReport`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageWindow {
    pub label: String,
    pub used_percent: f64,
    pub remaining_percent: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
}

/// Quota/usage report for a single configured subscription.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageReport {
    pub name: String,
    pub windows: Vec<UsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<UsageSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Request context passed to [`SubscriptionProvider::attempt`].
#[derive(Debug, Clone, Copy)]
pub struct SubscriptionRequest<'a> {
    pub profile_name: &'a str,
    pub raw_body: &'a [u8],
    pub deadline: Duration,
}

/// Outcome of one subscription provider attempt, decided before any reply byte is relayed.
pub enum SubscriptionAttempt {
    /// Ready HTTP response (status, headers including `x-gateway-upstream`, and body) to relay.
    Ready(Response),
    /// Pre-response failure with the HTTP status the client sees and whether a chain may fall back.
    Failure {
        status: u16,
        falls_back: bool,
        retry_after: Option<Duration>,
        response: Response,
    },
}

impl SubscriptionAttempt {
    /// The HTTP status code the client receives for this attempt.
    pub fn status(&self) -> u16 {
        match self {
            Self::Ready(r) => r.status().as_u16(),
            Self::Failure { status, .. } => *status,
        }
    }

    /// Whether a fallback chain may move on to its next entry after this attempt.
    pub fn falls_back(&self) -> bool {
        match self {
            Self::Ready(_) => false,
            Self::Failure { falls_back, .. } => *falls_back,
        }
    }

    /// Optional upstream retry delay for rate-limit chain cooldowns.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Ready(_) => None,
            Self::Failure { retry_after, .. } => *retry_after,
        }
    }

    /// Convert into an Axum HTTP response.
    pub fn into_response(self) -> Response {
        match self {
            Self::Ready(r) | Self::Failure { response: r, .. } => r,
        }
    }
}

/// Backend contract for a configured subscription provider.
#[async_trait]
pub trait SubscriptionProvider: Send + Sync {
    /// Configured subscription name (`[subscriptions.<name>]`).
    fn name(&self) -> &str;

    /// Model IDs exposed by this subscription (without the `<name>/` prefix).
    async fn model_ids(&self) -> Vec<String>;

    /// Extra exact model IDs (e.g. effort-level ids) that this provider resolves beyond `model_ids()`.
    ///
    /// Called with exact `<model_id>` entries named in a profile's `subscriptions` list
    /// (never wildcards). Results preserve input order and honour the subscription's `models` filter.
    async fn extra_model_ids(&self, _exact_ids: &[String]) -> Vec<String> {
        Vec::new()
    }

    /// Attempt a chat completion, returning before any reply byte is relayed.
    async fn attempt(&self, model_id: &str, req: SubscriptionRequest<'_>) -> SubscriptionAttempt;

    /// Attempt a chat completion while recording upstream attempt traffic.
    async fn attempt_with_capture(
        &self,
        model_id: &str,
        req: SubscriptionRequest<'_>,
        _capture: UpstreamCapture,
    ) -> SubscriptionAttempt {
        self.attempt(model_id, req).await
    }

    /// Attempt a chat completion with access to the caller's profile allowlist
    /// (used by Antigravity so sibling effort-level switches obey `allows_subscription`).
    async fn attempt_with_profile(
        &self,
        model_id: &str,
        req: SubscriptionRequest<'_>,
        _profile: &ProfileConfig,
        capture: UpstreamCapture,
    ) -> SubscriptionAttempt {
        self.attempt_with_capture(model_id, req, capture).await
    }

    /// Query current subscription usage/quota windows (or cached fallback on 429).
    async fn usage(&self) -> UsageReport;

    /// Attach a [`SecretVault`] so stored/refreshed tokens are recorded for traffic redaction.
    fn attach_secret_vault(&self, _vault: SecretVault) {}
}

/// Registry of configured subscription providers keyed by `[subscriptions.<name>]`.
#[derive(Default, Clone)]
pub struct SubscriptionRegistry {
    providers: BTreeMap<String, Arc<dyn SubscriptionProvider>>,
}

impl fmt::Debug for SubscriptionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.providers.keys().map(String::as_str).collect();
        f.debug_struct("SubscriptionRegistry")
            .field("providers", &names)
            .finish()
    }
}

impl SubscriptionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a registry of all configured `[subscriptions.*]` providers.
    pub fn from_config(config: &Config, data_dir: &Path) -> Self {
        let mut registry = Self::new();
        for (name, sub_cfg) in &config.subscriptions {
            match sub_cfg.kind {
                SubscriptionKind::Anthropic => {
                    registry.insert(
                        name.clone(),
                        Arc::new(anthropic::AnthropicSubscription::with_config(
                            name.clone(),
                            data_dir,
                            sub_cfg,
                        )),
                    );
                }
                SubscriptionKind::Antigravity => {
                    registry.insert(
                        name.clone(),
                        Arc::new(antigravity::AntigravitySubscription::with_config(
                            name.clone(),
                            data_dir,
                            sub_cfg,
                        )),
                    );
                }
            }
        }
        registry
    }

    pub fn insert(&mut self, name: impl Into<String>, provider: Arc<dyn SubscriptionProvider>) {
        self.providers.insert(name.into(), provider);
    }

    pub fn get(&self, name: &str) -> Option<&Arc<dyn SubscriptionProvider>> {
        self.providers.get(name)
    }

    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.providers.keys().map(String::as_str)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Arc<dyn SubscriptionProvider>)> {
        self.providers.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Split `<name>/<model_id>` when `<name>` is a configured subscription and `<model_id>` is non-empty.
    pub fn split<'a>(
        &'a self,
        resolved: &'a str,
    ) -> Option<(&'a str, &'a Arc<dyn SubscriptionProvider>, &'a str)> {
        let (name, rest) = resolved.split_once('/')?;
        if rest.is_empty() {
            return None;
        }
        let (key, provider) = self.providers.get_key_value(name)?;
        Some((key.as_str(), provider, rest))
    }

    /// Return the model IDs exposed by subscription `name` (without the `<name>/` prefix).
    pub async fn model_ids(&self, name: &str) -> Vec<String> {
        match self.providers.get(name) {
            Some(p) => p.model_ids().await,
            None => Vec::new(),
        }
    }

    /// Execute a chat completion against subscription `name` and return the OpenAI response.
    pub async fn chat(
        &self,
        name: &str,
        model_id: &str,
        profile_name: &str,
        raw_body: &[u8],
        deadline: Duration,
    ) -> Response {
        self.chat_with_capture(
            name,
            model_id,
            profile_name,
            raw_body,
            deadline,
            UpstreamCapture::disabled(),
        )
        .await
    }

    /// Execute a chat completion against subscription `name` while capturing upstream attempt(s).
    pub async fn chat_with_capture(
        &self,
        name: &str,
        model_id: &str,
        profile_name: &str,
        raw_body: &[u8],
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        self.chat_with_profile_inner(name, model_id, profile_name, None, raw_body, deadline, capture)
            .await
    }

    /// Execute a chat completion against subscription `name` with profile allowlist awareness.
    #[allow(clippy::too_many_arguments)]
    pub async fn chat_with_profile_and_capture(
        &self,
        name: &str,
        model_id: &str,
        profile_name: &str,
        profile: &ProfileConfig,
        raw_body: &[u8],
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        self.chat_with_profile_inner(
            name,
            model_id,
            profile_name,
            Some(profile),
            raw_body,
            deadline,
            capture,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn chat_with_profile_inner(
        &self,
        name: &str,
        model_id: &str,
        profile_name: &str,
        profile: Option<&ProfileConfig>,
        raw_body: &[u8],
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        let Some(provider) = self.providers.get(name) else {
            return OpenAiErrorResponse::model_not_found(format!(
                "The model '{name}/{model_id}' does not exist"
            ))
            .into_response();
        };
        let started = Instant::now();
        let req = SubscriptionRequest {
            profile_name,
            raw_body,
            deadline,
        };
        let attempt = match profile {
            Some(p) => {
                provider
                    .attempt_with_profile(model_id, req, p, capture.clone())
                    .await
            }
            None => {
                provider
                    .attempt_with_capture(model_id, req, capture.clone())
                    .await
            }
        };
        capture.flush_deferred(None);
        tracing::debug!(
            subscription = name,
            model = model_id,
            status = attempt.status(),
            latency_ms = started.elapsed().as_millis() as u64,
            "subscription"
        );
        attempt.into_response()
    }

    /// Collect usage reports across all configured subscriptions in name order.
    pub async fn all_usage(&self) -> Vec<UsageReport> {
        let mut reports = Vec::with_capacity(self.providers.len());
        for provider in self.providers.values() {
            reports.push(provider.usage().await);
        }
        reports
    }

    /// Attach a [`SecretVault`] to every subscription provider in this registry.
    pub fn attach_secret_vault(&self, vault: SecretVault) {
        for provider in self.providers.values() {
            provider.attach_secret_vault(vault.clone());
        }
    }
}

/// Format a subscription's token state (`logged in (expires in ...)`, `expired (refreshable)`, or `not logged in`),
/// appending stored eligibility status when present.
pub async fn describe_subscription_status(store: &oauth::TokenStore) -> String {
    match store.status().await {
        Ok(None) => "not logged in".to_string(),
        Ok(Some(state)) => {
            let now = store.now_unix();
            let base = if state.expires_at_unix > now {
                let rem = format_duration_short(state.expires_at_unix - now);
                format!("logged in (expires in {rem})")
            } else {
                "expired (refreshable)".to_string()
            };
            match format_eligibility_status(state.eligibility.as_deref()) {
                Some(elig) => format!("{base}, {elig}"),
                None => base,
            }
        }
        Err(e) => format!("error ({e})"),
    }
}

pub(crate) fn format_eligibility_status(eligibility: Option<&str>) -> Option<String> {
    match eligibility {
        None | Some("ok") => None,
        Some("validation_required") => Some("not eligible: verification required".to_string()),
        Some(other) => Some(format!("not eligible: {}", other.replace('_', " "))),
    }
}

pub(crate) fn set_upstream_header(headers: &mut HeaderMap, upstream_tag: &str) {
    if let Ok(v) = HeaderValue::from_str(upstream_tag) {
        headers.insert("x-gateway-upstream", v);
    }
}

pub(crate) fn windows_from_snapshot(snap: &oauth::RateLimitSnapshot) -> Vec<UsageWindow> {
    if !snap.windows.is_empty() {
        return snap.windows.clone();
    }
    let mut windows = Vec::new();
    for (label, win) in [("5h", &snap.five_hour), ("7d", &snap.seven_day)] {
        if let Some(oauth::RateLimitWindowSnapshot {
            used_percent,
            reset_at_unix,
            ..
        }) = win
        {
            let used = used_percent.clamp(0.0, 100.0);
            windows.push(UsageWindow {
                label: label.to_string(),
                used_percent: used,
                remaining_percent: (100.0 - used).max(0.0),
                reset_at: reset_at_unix.map(format_unix_rfc3339),
            });
        }
    }
    windows
}

/// Format Unix epoch seconds as UTC RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn format_unix_rfc3339(ts: u64) -> String {
    let days = (ts / 86_400) as i64;
    let rem = ts % 86_400;
    let h = rem / 3_600;
    let m = (rem % 3_600) / 60;
    let s = rem % 60;
    let (y, mo, d) = crate::outcome::civil_from_days(days);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

/// Parse UTC or offset RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SSZ` or `±HH:MM`) to Unix seconds.
pub(crate) fn parse_rfc3339_unix(s: &str) -> Option<u64> {
    let s = s.trim();
    let (date, rest) = s.split_once(['T', 't'])?;
    let (time_part, offset_secs): (&str, i64) = if let Some(tp) = rest.strip_suffix(['Z', 'z']) {
        (tp, 0)
    } else {
        let pos = rest.rfind(['+', '-'])?;
        let (tp, off) = rest.split_at(pos);
        let sign: i64 = if off.starts_with('+') { 1 } else { -1 };
        let (oh, om) = off[1..].split_once(':')?;
        let hh: i64 = oh.parse().ok()?;
        let mm: i64 = om.parse().ok()?;
        if !(0..=23).contains(&hh) || !(0..=59).contains(&mm) {
            return None;
        }
        (tp, sign * (hh * 3_600 + mm * 60))
    };
    let time_no_frac = time_part.split('.').next()?;
    let mut d_it = date.split('-');
    let y: i64 = d_it.next()?.parse().ok()?;
    let m: i64 = d_it.next()?.parse().ok()?;
    let d: i64 = d_it.next()?.parse().ok()?;
    if d_it.next().is_some()
        || !(1970..=9999).contains(&y)
        || !(1..=12).contains(&m)
        || !(1..=31).contains(&d)
    {
        return None;
    }
    let mut t_it = time_no_frac.split(':');
    let hh: i64 = t_it.next()?.parse().ok()?;
    let mm: i64 = t_it.next()?.parse().ok()?;
    let ss: i64 = t_it.next()?.parse().ok()?;
    if t_it.next().is_some() || !(0..=23).contains(&hh) || !(0..=59).contains(&mm) || !(0..=59).contains(&ss)
    {
        return None;
    }
    let days = days_from_civil(y, m, d)?;
    let unix = days
        .checked_mul(86_400)?
        .checked_add(hh * 3_600 + mm * 60 + ss)?
        .checked_sub(offset_secs)?;
    u64::try_from(unix).ok()
}

fn days_from_civil(y: i64, m: i64, d: i64) -> Option<i64> {
    let y = y.checked_sub(if m <= 2 { 1 } else { 0 })?;
    let era = if y >= 0 { y } else { y.checked_sub(399)? } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era.checked_mul(146_097)?.checked_add(doe)?.checked_sub(719_468)
}

/// Format an elapsed duration between `now` and `then` (Unix seconds) concisely.
pub fn format_age(now: u64, then: u64) -> String {
    format_duration_short(now.saturating_sub(then))
}

pub(crate) async fn fallback_cached_usage(
    store: &oauth::TokenStore,
    elig_note: Option<String>,
) -> UsageReport {
    let name = store.name().to_string();
    let combine = |detail: String| match &elig_note {
        Some(e) => format!("{e}; {detail}"),
        None => detail,
    };
    match store.read_usage_cache().await {
        Ok(Some(snap)) => {
            let windows = windows_from_snapshot(&snap);
            let age = format_age(store.now_unix(), snap.captured_at_unix);
            UsageReport {
                name,
                windows,
                source: Some(UsageSource::CachedAt(snap.captured_at_unix)),
                note: Some(combine(format!("rate limited (429); cached {age} ago"))),
            }
        }
        Ok(None) => UsageReport {
            name,
            windows: Vec::new(),
            source: None,
            note: Some(combine("rate limited (429); no cached usage data".to_string())),
        },
        Err(e) => UsageReport {
            name,
            windows: Vec::new(),
            source: None,
            note: Some(combine(format!("rate limited (429); {e}"))),
        },
    }
}

/// Format a duration in seconds concisely (`45s`, `12m`, `3h 5m`, `2d`).
pub fn format_duration_short(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3_600 {
        format!("{}m", secs / 60)
    } else if secs < 86_400 {
        let h = secs / 3_600;
        let m = (secs % 3_600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h {m}m")
        }
    } else {
        format!("{}d", secs / 86_400)
    }
}

/// Format human-readable output for `gateway usage`.
pub fn format_usage_reports(reports: &[UsageReport]) -> String {
    if reports.is_empty() {
        return "No subscriptions configured.\n".to_string();
    }
    let mut out = String::new();
    for (idx, rep) in reports.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        let source_label = match rep.source {
            Some(UsageSource::Live) => "live",
            Some(UsageSource::CachedAt(_)) => "cached",
            None => "unavailable",
        };
        out.push_str(&format!("{} ({source_label}):\n", rep.name));
        for w in &rep.windows {
            out.push_str(&format!(
                "  {}: {:.0}% used ({:.0}% remaining)",
                w.label, w.used_percent, w.remaining_percent
            ));
            if let Some(reset) = &w.reset_at {
                out.push_str(&format!("  resets {reset}"));
            }
            out.push('\n');
        }
        if let Some(note) = &rep.note {
            out.push_str(&format!("  note: {note}\n"));
        }
    }
    out
}
