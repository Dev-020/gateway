//! The models passthrough (P5): a request for `<upstream>/<id>` goes straight to that upstream's
//! `/chat/completions` as raw bytes, and the reply comes back unchanged.
//!
//! - The forwarded body is the client's bytes with only the `model` string value replaced.
//! - Only `content-type` and `accept` are copied from the client; `Authorization` is the upstream's
//!   key, never the client's gateway token.
//! - The response (status, headers, body) is relayed as it arrives; the gateway never parses it.
//! - `GET /models` lists each allowed upstream's ids, cached per upstream.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use serde::Deserialize;
use serde::de::{IgnoredAny, MapAccess, Visitor};

use crate::api::errors::OpenAiErrorResponse;
use crate::config::{ChainConfig, ProfileConfig, UpstreamConfig};
use crate::keys::{KeyResolver, KeySource};
use crate::secret::{Secret, SecretVault};
use crate::subscriptions::{SubscriptionRegistry, SubscriptionRequest};
use crate::tool_ids::{MAX_TOOL_ID_LEN, outbound_tool_id};
use crate::traffic::MAX_ATTEMPT_RECORD_BYTES;
use crate::traffic::http::{HttpAttemptGuard, UpstreamCapture, http_failure_code};

/// How long an upstream's model list is cached.
pub const DEFAULT_MODEL_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const MODELS_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SUBSCRIPTION_CHAIN_COOLDOWN: Duration = Duration::from_secs(3_600);

/// The request's `model`, when the body is a JSON object holding a string `model`.
///
/// Reads nothing else: every other field is skipped. A body that is not a JSON object, or has no
/// string `model`, gives `None` and goes down the normal path with the normal errors.
pub fn peek_model(body: &[u8]) -> Option<String> {
    struct Peek(Option<String>);
    impl<'de> Deserialize<'de> for Peek {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Peek;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a JSON object")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Peek, A::Error> {
                    let mut model = None;
                    let mut seen_model = false;
                    while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                        if key == "model" {
                            if seen_model {
                                // A duplicate `model` is read one way here and another by the
                                // splice: leave it to today's path, which refuses it.
                                return Ok(Peek(None));
                            }
                            seen_model = true;
                            #[derive(Deserialize)]
                            #[serde(untagged)]
                            enum M {
                                S(String),
                                Other(IgnoredAny),
                            }
                            if let M::S(s) = map.next_value::<M>()? {
                                model = Some(s);
                            }
                        } else {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                    Ok(Peek(model))
                }
            }
            d.deserialize_map(V)
        }
    }
    serde_json::from_slice::<Peek>(body).ok().and_then(|p| p.0)
}

/// Skip whitespace from `i`.
fn skip_ws(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    i
}

/// The end of the JSON string literal that starts at `i` (`b[i] == '"'`).
fn string_end(b: &[u8], i: usize) -> Option<usize> {
    let mut j = i + 1;
    while j < b.len() {
        match b[j] {
            b'\\' => j += 2,
            b'"' => return Some(j + 1),
            _ => j += 1,
        }
    }
    None
}

/// The end of the JSON value that starts at `i`. The body is already known to be valid JSON.
fn value_end(b: &[u8], i: usize) -> Option<usize> {
    match *b.get(i)? {
        b'"' => string_end(b, i),
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut j = i;
            while j < b.len() {
                match b[j] {
                    b'"' => j = string_end(b, j)?,
                    b'{' | b'[' => {
                        depth += 1;
                        j += 1;
                    }
                    b'}' | b']' => {
                        depth -= 1;
                        j += 1;
                        if depth == 0 {
                            return Some(j);
                        }
                    }
                    _ => j += 1,
                }
            }
            None
        }
        _ => {
            let mut j = i;
            while j < b.len() && !matches!(b[j], b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                j += 1;
            }
            Some(j)
        }
    }
}

/// `body` with the top-level `model` string value replaced by `new_model`; every other byte is
/// kept exactly (key order, whitespace, number forms, escapes). `None` if there is no top-level
/// string `model`.
pub fn replace_model(body: &[u8], new_model: &str) -> Option<Vec<u8>> {
    let mut i = skip_ws(body, 0);
    if body.get(i) != Some(&b'{') {
        return None;
    }
    i = skip_ws(body, i + 1);
    while body.get(i) == Some(&b'"') {
        let key_end = string_end(body, i)?;
        let key: String = serde_json::from_slice(&body[i..key_end]).ok()?;
        i = skip_ws(body, key_end);
        if body.get(i) != Some(&b':') {
            return None;
        }
        i = skip_ws(body, i + 1);
        let end = value_end(body, i)?;
        if key == "model" && body[i] == b'"' {
            let mut out = Vec::with_capacity(body.len() + new_model.len());
            out.extend_from_slice(&body[..i]);
            out.extend_from_slice(serde_json::to_string(new_model).ok()?.as_bytes());
            out.extend_from_slice(&body[end..]);
            return Some(out);
        }
        i = skip_ws(body, end);
        if body.get(i) == Some(&b',') {
            i = skip_ws(body, i + 1);
        } else {
            break;
        }
    }
    None
}

/// The members of the object at `i`: each key and where its value starts and ends. Empty when the
/// value at `i` is not an object.
fn members(b: &[u8], i: usize) -> Vec<(String, usize, usize)> {
    let mut out = Vec::new();
    if b.get(i) != Some(&b'{') {
        return out;
    }
    let mut i = skip_ws(b, i + 1);
    while b.get(i) == Some(&b'"') {
        let Some(key_end) = string_end(b, i) else { break };
        let Ok(key) = serde_json::from_slice::<String>(&b[i..key_end]) else {
            break;
        };
        i = skip_ws(b, key_end);
        if b.get(i) != Some(&b':') {
            break;
        }
        i = skip_ws(b, i + 1);
        let Some(end) = value_end(b, i) else { break };
        out.push((key, i, end));
        i = skip_ws(b, end);
        if b.get(i) != Some(&b',') {
            break;
        }
        i = skip_ws(b, i + 1);
    }
    out
}

/// Where each element of the array at `i` starts. Empty when the value at `i` is not an array.
fn elements(b: &[u8], i: usize) -> Vec<usize> {
    let mut out = Vec::new();
    if b.get(i) != Some(&b'[') {
        return out;
    }
    let mut i = skip_ws(b, i + 1);
    while b.get(i).is_some_and(|&c| c != b']') {
        let Some(end) = value_end(b, i) else { break };
        out.push(i);
        i = skip_ws(b, end);
        if b.get(i) != Some(&b',') {
            break;
        }
        i = skip_ws(b, i + 1);
    }
    out
}

/// `body` with every message's over-long tool ids (`tool_call_id` and `tool_calls[].id`) shortened
/// (#041, [`outbound_tool_id`]). A short id is left alone whatever its characters: some providers
/// expect their own back. Only the id strings that change are rewritten; every other byte is kept,
/// and with no id to change `body` comes back as it is.
fn outbound_tool_ids(body: Vec<u8>) -> Vec<u8> {
    let b = body.as_slice();
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut edit = |start: usize, end: usize| {
        if let Ok(id) = serde_json::from_slice::<String>(&b[start..end])
            && id.len() > MAX_TOOL_ID_LEN
            && let Cow::Owned(new) = outbound_tool_id(&id)
        {
            edits.push((start, end, format!("\"{new}\"")));
        }
    };
    for (key, messages, _) in members(b, skip_ws(b, 0)) {
        if key != "messages" {
            continue;
        }
        for message in elements(b, messages) {
            for (key, start, end) in members(b, message) {
                match key.as_str() {
                    "tool_call_id" => edit(start, end),
                    "tool_calls" => {
                        for call in elements(b, start) {
                            for (key, start, end) in members(b, call) {
                                if key == "id" {
                                    edit(start, end);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if edits.is_empty() {
        return body;
    }
    let mut out = Vec::with_capacity(body.len());
    let mut copied = 0;
    for (start, end, new) in edits {
        out.extend_from_slice(&body[copied..start]);
        out.extend_from_slice(new.as_bytes());
        copied = end;
    }
    out.extend_from_slice(&body[copied..]);
    out
}

impl ProfileConfig {
    /// Whether the profile allows the passthrough model `<upstream>/<id>` (`resolved`).
    pub fn allows_model(&self, resolved: &str) -> bool {
        crate::config::matches_route_pattern(&self.models, resolved)
    }
}

struct Cached {
    at: Instant,
    ids: Vec<String>,
}

/// How long after a failed `/models` fetch the upstream is not asked again.
const MODELS_FAILURE_BACKOFF: Duration = Duration::from_secs(30);

type ModelsFlight = Shared<BoxFuture<'static, Vec<String>>>;

/// An upstream's model list: the last good one, the last failure, and the fetch in flight (which
/// concurrent callers share).
#[derive(Default)]
struct ModelsState {
    good: Option<Cached>,
    failed_at: Option<Instant>,
    inflight: Option<ModelsFlight>,
}

#[derive(Default)]
struct UpstreamState {
    next_key: AtomicUsize,
    models: std::sync::Mutex<ModelsState>,
    warned_key: AtomicBool,
    warned_models: AtomicBool,
    /// Whether each key resolved the last time a request needed it (for the dashboard).
    key_results: std::sync::Mutex<HashMap<usize, bool>>,
}

/// The passthrough's shared state: the one HTTP client, a round-robin index and a model cache per
/// upstream.
pub struct Passthrough {
    client: Option<reqwest::Client>,
    resolver: KeyResolver,
    ttl: Duration,
    clock: Clock,
    states: HashMap<String, Arc<UpstreamState>>,
    /// `(chain, entry index)` -> when the entry may be tried again.
    cooldowns: std::sync::Mutex<HashMap<(String, usize), Instant>>,
}

/// The time source for the model cache and chain cooldowns (injectable for tests).
pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Tunables of [`Passthrough`], for tests.
#[derive(Clone)]
pub struct PassthroughOptions {
    pub model_cache_ttl: Duration,
    pub clock: Clock,
}

impl Default for PassthroughOptions {
    fn default() -> Self {
        Self {
            model_cache_ttl: DEFAULT_MODEL_CACHE_TTL,
            clock: Arc::new(Instant::now),
        }
    }
}

/// Why an upstream attempt failed before producing an HTTP reply.
#[derive(Clone, Copy)]
enum AttemptFailure {
    Unavailable,
    KeyError,
    BadBody,
}

/// The outcome of one entry's attempt, before anything is relayed to the client.
enum Attempt {
    Reply(reqwest::Response, HttpAttemptGuard),
    Failed(AttemptFailure, Option<HttpAttemptGuard>),
}

impl Attempt {
    /// The status the client would see for this attempt.
    fn status(&self) -> u16 {
        match self {
            Self::Reply(r, _) => r.status().as_u16(),
            Self::Failed(AttemptFailure::Unavailable | AttemptFailure::KeyError, _) => 502,
            Self::Failed(AttemptFailure::BadBody, _) => 400,
        }
    }

    /// Whether a chain moves to its next entry (P5 decision 14).
    fn falls_back(&self) -> bool {
        match self {
            Self::Failed(AttemptFailure::Unavailable | AttemptFailure::KeyError, _) => true,
            Self::Failed(AttemptFailure::BadBody, _) => false,
            Self::Reply(r, _) => matches!(r.status().as_u16(), 401 | 402 | 403 | 404 | 408 | 429 | 500..=599),
        }
    }
}

/// The reply for an attempt: the relayed upstream reply or a 502, with `x-gateway-upstream`.
fn finish(attempt: Attempt, name: &str, model_id: &str, deadline: Duration) -> Response {
    let mut response = match attempt {
        Attempt::Reply(resp, guard) => relay(resp, deadline, guard),
        Attempt::Failed(AttemptFailure::Unavailable, guard) => {
            if let Some(g) = guard {
                g.finish();
            }
            error_response(name, "upstream_unavailable", "is unavailable")
        }
        Attempt::Failed(AttemptFailure::KeyError, guard) => {
            if let Some(g) = guard {
                g.finish();
            }
            error_response(name, "upstream_key_error", "has a key that cannot be resolved")
        }
        Attempt::Failed(AttemptFailure::BadBody, guard) => {
            if let Some(g) = guard {
                g.finish();
            }
            let (status, b) = OpenAiErrorResponse::bad_request("Invalid JSON body");
            return (status, b).into_response();
        }
    };
    if let Ok(v) = HeaderValue::from_str(&format!("{name}/{model_id}")) {
        response.headers_mut().insert("x-gateway-upstream", v);
    }
    response
}

const MAX_ERROR_DRAIN_TASKS: usize = 64;
static ERROR_DRAIN_SEMAPHORE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_ERROR_DRAIN_TASKS)));

/// Detach a falling-back HTTP error response into a bounded background task for capture so chain
/// fallback proceeds immediately with zero added latency.
fn finalize_falling_back_attempt(attempt: Attempt, capture: &UpstreamCapture) {
    match attempt {
        Attempt::Reply(mut resp, mut guard) => {
            let status_u16 = resp.status().as_u16();
            guard.mark_failed(http_failure_code(status_u16), &format!("HTTP {status_u16}"));
            guard.stop_live();
            if !capture.traffic.is_upstream_enabled() {
                drop(resp);
                guard.finish();
                return;
            }
            let Ok(permit) = ERROR_DRAIN_SEMAPHORE.clone().try_acquire_owned() else {
                drop(resp);
                capture.park_deferred(guard);
                return;
            };
            let (tx, rx) = tokio::sync::oneshot::channel::<Option<String>>();
            capture.park_takeover(tx);
            tokio::spawn(async move {
                let _permit = permit;
                let mut captured = 0usize;
                let drain = async {
                    while let Ok(Some(chunk)) = resp.chunk().await {
                        captured = captured.saturating_add(chunk.len());
                        guard.push_chunk(&chunk);
                        if captured >= MAX_ATTEMPT_RECORD_BYTES {
                            break;
                        }
                    }
                };
                let _ = tokio::time::timeout(Duration::from_millis(50), drain).await;
                drop(resp);
                let _ = tokio::time::timeout(Duration::from_secs(5), async {
                    if let Ok(Some(next)) = rx.await {
                        guard.set_took_over_by(&next);
                    }
                })
                .await;
                guard.finish();
            });
        }
        Attempt::Failed(_, Some(guard)) => {
            capture.park_deferred(guard);
        }
        Attempt::Failed(_, None) => {}
    }
}

/// Why a request could not be sent.
enum SendError {
    KeyError,
    Unavailable,
}

/// The names of headers never relayed from an upstream (hop-by-hop, plus `set-cookie`).
fn is_dropped_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "set-cookie"
            | "connection"
            | "transfer-encoding"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "upgrade"
    )
}

fn error_response(name: &str, code: &'static str, what: &str) -> Response {
    let body = OpenAiErrorResponse::new(
        format!("The upstream '{name}' {what}"),
        "api_error",
        None,
        Some(code.to_string()),
    );
    (StatusCode::BAD_GATEWAY, axum::Json(body)).into_response()
}

impl Passthrough {
    pub fn new(
        upstreams: &std::collections::BTreeMap<String, UpstreamConfig>,
        options: PassthroughOptions,
    ) -> Self {
        let client = match reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
        {
            Ok(c) => Some(c),
            Err(e) => {
                tracing::error!(error = %e, "cannot build the HTTP client; passthrough models are unavailable");
                None
            }
        };
        Self {
            client,
            resolver: KeyResolver::new(),
            ttl: options.model_cache_ttl,
            clock: options.clock,
            cooldowns: std::sync::Mutex::new(HashMap::new()),
            states: upstreams
                .keys()
                .map(|n| (n.clone(), Arc::new(UpstreamState::default())))
                .collect(),
        }
    }

    /// Attach a [`SecretVault`] so every resolved upstream key is recorded for traffic redaction.
    pub fn attach_secret_vault(&self, vault: SecretVault) {
        self.resolver.attach_secret_vault(vault);
    }

    /// Whether key `idx` of upstream `name` resolved when a request last used it; `None` if no
    /// request has. Resolves nothing.
    pub fn key_state(&self, name: &str, idx: usize) -> Option<bool> {
        let state = self.states.get(name)?;
        let results = state.key_results.lock().unwrap_or_else(|e| e.into_inner());
        results.get(&idx).copied()
    }

    /// The chain entries cooling down now: chain, entry index and time left. Changes nothing.
    pub fn cooldown_snapshot(&self) -> Vec<(String, usize, Duration)> {
        let now = (self.clock)();
        let mut out: Vec<(String, usize, Duration)> = self
            .cooldowns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, until)| **until > now)
            .map(|((chain, entry), until)| (chain.clone(), *entry, *until - now))
            .collect();
        out.sort();
        out
    }

    /// The upstream and model id of `resolved` (`<upstream>/<id>`), when `<upstream>` is configured
    /// and `<id>` is not empty.
    pub fn split<'a>(
        upstreams: &'a std::collections::BTreeMap<String, UpstreamConfig>,
        resolved: &'a str,
    ) -> Option<(&'a str, &'a UpstreamConfig, &'a str)> {
        let (name, rest) = resolved.split_once('/')?;
        if rest.is_empty() {
            return None;
        }
        let (name, up) = upstreams.get_key_value(name)?;
        Some((name.as_str(), up, rest))
    }

    /// The round-robin start index of one attempt (taken once per request).
    fn start_index(&self, name: &str) -> usize {
        self.states
            .get(name)
            .map_or(0, |st| st.next_key.fetch_add(1, Ordering::Relaxed))
    }

    /// Key number `idx` (modulo the count) of the upstream, resolved now. `Ok(None)` for an
    /// upstream without keys.
    async fn resolve_key(&self, name: &str, sources: &[KeySource], idx: usize) -> Result<Option<Secret>, ()> {
        let Some(state) = self.states.get(name) else {
            return Err(());
        };
        if sources.is_empty() {
            return Ok(None);
        }
        let resolved = self.resolver.resolve_source(&sources[idx % sources.len()]).await;
        state
            .key_results
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(idx % sources.len(), resolved.is_ok());
        match resolved {
            Ok(k) => Ok(Some(k)),
            Err(e) => {
                if !state.warned_key.swap(true, Ordering::Relaxed) {
                    tracing::warn!(upstream = name, error = %e, "cannot resolve an upstream key");
                }
                Err(())
            }
        }
    }

    /// Forward a chat completion to `name` and relay the reply.
    pub async fn chat(
        &self,
        name: &str,
        up: &UpstreamConfig,
        model_id: &str,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
    ) -> Response {
        self.chat_with_capture(
            name,
            up,
            model_id,
            body,
            client_headers,
            deadline,
            UpstreamCapture::disabled(),
        )
        .await
    }

    /// Forward a chat completion to `name` and capture the upstream attempt(s).
    #[allow(clippy::too_many_arguments)]
    pub async fn chat_with_capture(
        &self,
        name: &str,
        up: &UpstreamConfig,
        model_id: &str,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        let started = Instant::now();
        let attempt = self
            .attempt(name, up, model_id, body, client_headers, deadline, &capture)
            .await;
        tracing::debug!(
            upstream = name,
            status = attempt.status(),
            latency_ms = started.elapsed().as_millis() as u64,
            "passthrough"
        );
        finish(attempt, name, model_id, deadline)
    }

    /// Run a fallback chain (P5 decision 14, #028 S3): entries may be `<upstream>/<id>` or
    /// `<subscription>/<id>`, tried in order while skipping those cooling down, moving on while an
    /// entry fails before a reply byte is relayed.
    #[allow(clippy::too_many_arguments)]
    pub async fn chain(
        &self,
        chain_name: &str,
        chain: &ChainConfig,
        upstreams: &std::collections::BTreeMap<String, UpstreamConfig>,
        subscriptions: &SubscriptionRegistry,
        profile_name: &str,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
    ) -> Response {
        self.chain_with_capture(
            chain_name,
            chain,
            upstreams,
            subscriptions,
            profile_name,
            body,
            client_headers,
            deadline,
            UpstreamCapture::disabled(),
        )
        .await
    }

    /// Run a fallback chain while recording upstream attempts (including `skipped` cooldown entries).
    #[allow(clippy::too_many_arguments)]
    pub async fn chain_with_capture(
        &self,
        chain_name: &str,
        chain: &ChainConfig,
        upstreams: &std::collections::BTreeMap<String, UpstreamConfig>,
        subscriptions: &SubscriptionRegistry,
        profile_name: &str,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        self.chain_with_profile_and_capture(
            chain_name,
            chain,
            upstreams,
            subscriptions,
            profile_name,
            None,
            body,
            client_headers,
            deadline,
            capture,
        )
        .await
    }

    /// Run a fallback chain with profile allowlist awareness for subscription entries.
    #[allow(clippy::too_many_arguments)]
    pub async fn chain_with_profile_and_capture(
        &self,
        chain_name: &str,
        chain: &ChainConfig,
        upstreams: &std::collections::BTreeMap<String, UpstreamConfig>,
        subscriptions: &SubscriptionRegistry,
        profile_name: &str,
        profile: Option<&crate::config::ProfileConfig>,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
        capture: UpstreamCapture,
    ) -> Response {
        let now = (self.clock)();
        let cooldown = Duration::from_secs(chain.cooldown_seconds);
        let ready: Vec<usize> = {
            let cooling = self.cooldowns.lock().unwrap_or_else(|e| e.into_inner());
            (0..chain.models.len())
                .filter(|i| {
                    cooling
                        .get(&(chain_name.to_string(), *i))
                        .is_none_or(|until| now >= *until)
                })
                .collect()
        };
        let skipped_any = !ready.is_empty();
        // Every entry cooling down: try them all, in order.
        let order: Vec<usize> = if ready.is_empty() {
            (0..chain.models.len()).collect()
        } else {
            ready
        };

        let record_skipped_range = |start: usize, end: usize| {
            if !skipped_any {
                return;
            }
            for idx in start..end {
                if let Some((name, model_id)) = chain.models[idx].split_once('/') {
                    let tier = if subscriptions.get(name).is_some() {
                        "subscription"
                    } else {
                        "passthrough"
                    };
                    capture.record_skipped(tier, name, Some(model_id), "cooldown", "chain entry in cooldown");
                }
            }
        };

        let last = order.len() - 1;
        let mut next_unskipped = 0usize;
        for (pos, &i) in order.iter().enumerate() {
            record_skipped_range(next_unskipped, i);
            next_unskipped = i + 1;

            let entry = &chain.models[i];
            let Some((name, model_id)) = entry.split_once('/') else {
                continue;
            };
            if let Some(up) = upstreams.get(name) {
                capture.flush_deferred(Some(name));
                let attempt = self
                    .attempt(name, up, model_id, body, client_headers, deadline, &capture)
                    .await;
                tracing::debug!(
                    chain = chain_name,
                    entry = entry.as_str(),
                    status = attempt.status(),
                    "chain attempt"
                );
                if matches!(attempt.status(), 429 | 402) {
                    let until = (self.clock)() + cooldown;
                    self.cooldowns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert((chain_name.to_string(), i), until);
                }
                let falls_back = attempt.falls_back();
                if pos == last || !falls_back {
                    if falls_back {
                        record_skipped_range(next_unskipped, chain.models.len());
                    }
                    return finish(attempt, name, model_id, deadline);
                }
                // Nothing has been relayed: finalize the failed attempt and wait for fallback target.
                finalize_falling_back_attempt(attempt, &capture);
                continue;
            }
            if let Some(sub) = subscriptions.get(name) {
                capture.flush_deferred(Some(name));
                let started = Instant::now();
                let req = SubscriptionRequest {
                    profile_name,
                    raw_body: body,
                    deadline,
                };
                let attempt = match profile {
                    Some(p) => sub.attempt_with_profile(model_id, req, p, capture.clone()).await,
                    None => sub.attempt_with_capture(model_id, req, capture.clone()).await,
                };
                let status = attempt.status();
                tracing::debug!(
                    chain = chain_name,
                    subscription = name,
                    model = model_id,
                    status,
                    latency_ms = started.elapsed().as_millis() as u64,
                    "subscription chain attempt"
                );
                if matches!(status, 429 | 402) {
                    let entry_cooldown = match attempt.retry_after() {
                        Some(ra) => cooldown.max(ra).min(MAX_SUBSCRIPTION_CHAIN_COOLDOWN),
                        None => cooldown,
                    };
                    let until = (self.clock)() + entry_cooldown;
                    self.cooldowns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert((chain_name.to_string(), i), until);
                }
                let falls_back = attempt.falls_back();
                if pos == last || !falls_back {
                    if falls_back {
                        record_skipped_range(next_unskipped, chain.models.len());
                    }
                    capture.flush_deferred(None);
                    return attempt.into_response();
                }
            }
        }
        record_skipped_range(next_unskipped, chain.models.len());
        capture.flush_deferred(None);
        error_response(chain_name, "upstream_unavailable", "has no usable entry")
    }

    /// One entry's attempt (P5 decision 5): the key rotation included, nothing relayed yet.
    #[allow(clippy::too_many_arguments)]
    async fn attempt(
        &self,
        name: &str,
        up: &UpstreamConfig,
        model_id: &str,
        body: &[u8],
        client_headers: &HeaderMap,
        deadline: Duration,
        capture: &UpstreamCapture,
    ) -> Attempt {
        let Some(client) = &self.client else {
            let mut guard = HttpAttemptGuard::start(capture, "passthrough", name, Some(model_id));
            guard.mark_failed("network", "upstream HTTP client is unavailable");
            return Attempt::Failed(AttemptFailure::Unavailable, Some(guard));
        };
        let Some(new_body) = replace_model(body, model_id) else {
            let mut guard = HttpAttemptGuard::start(capture, "passthrough", name, Some(model_id));
            guard.mark_failed("invalid_request", "Invalid JSON body");
            return Attempt::Failed(AttemptFailure::BadBody, Some(guard));
        };
        let new_body = Bytes::from(outbound_tool_ids(new_body));
        let Ok(sources) = up.key_sources() else {
            let mut guard = HttpAttemptGuard::start(capture, "passthrough", name, Some(model_id));
            guard.mark_failed("auth", "upstream key cannot be resolved");
            return Attempt::Failed(AttemptFailure::KeyError, Some(guard));
        };
        let url = format!("{}/chat/completions", up.base_url());
        let max_attempts = if sources.len() >= 2 { 2 } else { 1 };

        // The start index is taken once; the retry uses the next key, whatever other requests did.
        let start = self.start_index(name);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut guard = HttpAttemptGuard::start(capture, "passthrough", name, Some(model_id));
            let sent = self
                .send_once(
                    client,
                    name,
                    &sources,
                    start + attempt - 1,
                    &url,
                    &new_body,
                    client_headers,
                    deadline,
                    &mut guard,
                )
                .await;
            let resp = match sent {
                Ok(r) => r,
                Err(SendError::KeyError) => {
                    guard.mark_failed("auth", "upstream key cannot be resolved");
                    return Attempt::Failed(AttemptFailure::KeyError, Some(guard));
                }
                Err(SendError::Unavailable) => {
                    guard.mark_failed("network", "upstream request failed or timed out");
                    return Attempt::Failed(AttemptFailure::Unavailable, Some(guard));
                }
            };
            let code = resp.status().as_u16();
            guard.set_response_meta(code, resp.headers());
            if matches!(code, 401 | 403 | 429) && attempt < max_attempts {
                // Nothing has been relayed yet: drop this reply and try the next key.
                guard.mark_failed(http_failure_code(code), &format!("HTTP {code}"));
                guard.set_took_over_by(name);
                guard.finish();
                drop(resp);
                continue;
            }
            return Attempt::Reply(resp, guard);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_once(
        &self,
        client: &reqwest::Client,
        name: &str,
        sources: &[KeySource],
        key_index: usize,
        url: &str,
        body: &Bytes,
        client_headers: &HeaderMap,
        deadline: Duration,
        guard: &mut HttpAttemptGuard,
    ) -> Result<reqwest::Response, SendError> {
        let key = self
            .resolve_key(name, sources, key_index)
            .await
            .map_err(|()| SendError::KeyError)?;
        let mut req = client.post(url).body(body.clone());
        for h in [header::CONTENT_TYPE, header::ACCEPT] {
            if let Some(v) = client_headers.get(&h) {
                req = req.header(h, v.clone());
            }
        }
        if let Some(key) = key {
            let Ok(mut v) = HeaderValue::from_str(&format!("Bearer {}", key.expose_secret())) else {
                return Err(SendError::KeyError);
            };
            v.set_sensitive(true);
            req = req.header(header::AUTHORIZATION, v);
        }
        let built = req.build().map_err(|_| SendError::Unavailable)?;
        guard.set_sent(built.url().as_str(), built.headers(), Some(body.as_ref()));
        match tokio::time::timeout(deadline, client.execute(built)).await {
            Ok(Ok(r)) => Ok(r),
            _ => Err(SendError::Unavailable),
        }
    }

    /// The model ids of `name` for `GET /models` (without the gateway's prefix): the config's fixed
    /// list, else upstream's list, cached. Concurrent refreshes share one fetch, the cache lock is
    /// never held across it, and after a failed fetch the upstream is not asked again for 30 s
    /// (the last good list is served, or nothing).
    pub async fn model_ids(&self, name: &str, up: &UpstreamConfig) -> Vec<String> {
        if let Some(list) = &up.models {
            return list.clone();
        }
        let Some(state) = self.states.get(name) else {
            return Vec::new();
        };
        let flight = {
            let now = (self.clock)();
            let mut m = state.models.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = &m.good
                && now.saturating_duration_since(c.at) < self.ttl
            {
                return c.ids.clone();
            }
            if let Some(failed) = m.failed_at
                && now.saturating_duration_since(failed) < MODELS_FAILURE_BACKOFF
            {
                return m.good.as_ref().map(|c| c.ids.clone()).unwrap_or_default();
            }
            match &m.inflight {
                Some(f) => f.clone(),
                None => {
                    let f = self.refresh_models(name, up, state.clone());
                    m.inflight = Some(f.clone());
                    f
                }
            }
        };
        flight.await
    }

    /// The shared fetch of one upstream's model list; it records its result when done.
    fn refresh_models(&self, name: &str, up: &UpstreamConfig, state: Arc<UpstreamState>) -> ModelsFlight {
        let client = self.client.clone();
        let resolver = self.resolver.clone();
        let clock = self.clock.clone();
        let up = up.clone();
        let name = name.to_string();
        let start = state.next_key.fetch_add(1, Ordering::Relaxed);
        async move {
            let fetched =
                match tokio::time::timeout(MODELS_FETCH_TIMEOUT, fetch_models(client, resolver, up, start))
                    .await
                {
                    Ok(Some(ids)) => Some(ids),
                    _ => None,
                };
            let mut m = state.models.lock().unwrap_or_else(|e| e.into_inner());
            m.inflight = None;
            match fetched {
                Some(ids) => {
                    m.good = Some(Cached {
                        at: clock(),
                        ids: ids.clone(),
                    });
                    m.failed_at = None;
                    ids
                }
                None => {
                    m.failed_at = Some(clock());
                    if !state.warned_models.swap(true, Ordering::Relaxed) {
                        tracing::warn!(upstream = name.as_str(), "cannot fetch the upstream's model list");
                    }
                    m.good.as_ref().map(|c| c.ids.clone()).unwrap_or_default()
                }
            }
        }
        .boxed()
        .shared()
    }
}

/// `GET <base_url>/models` with key number `start` (modulo the count); `None` on any failure.
async fn fetch_models(
    client: Option<reqwest::Client>,
    resolver: KeyResolver,
    up: UpstreamConfig,
    start: usize,
) -> Option<Vec<String>> {
    let client = client?;
    let sources = up.key_sources().ok()?;
    let key = if sources.is_empty() {
        None
    } else {
        Some(
            resolver
                .resolve_source(&sources[start % sources.len()])
                .await
                .ok()?,
        )
    };
    let mut req = client
        .get(format!("{}/models", up.base_url()))
        .header(header::ACCEPT, "application/json");
    if let Some(key) = key {
        let mut v = HeaderValue::from_str(&format!("Bearer {}", key.expose_secret())).ok()?;
        v.set_sensitive(true);
        req = req.header(header::AUTHORIZATION, v);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let list = v.get("data").or_else(|| v.get("models"))?.as_array()?;
    Some(
        list.iter()
            .filter_map(|m| m.get("id").and_then(|i| i.as_str()))
            .map(|id| id.strip_prefix("models/").unwrap_or(id).to_string())
            .collect(),
    )
}

/// Relay an upstream reply: status and headers as they are (minus hop-by-hop ones), the body as the
/// bytes arrive. An upstream error or an idle gap of `deadline` after the body started ends the
/// client's response abruptly (the connection closes without a clean end).
fn relay(resp: reqwest::Response, deadline: Duration, guard: HttpAttemptGuard) -> Response {
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let is_sse = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.trim_start()
                .to_ascii_lowercase()
                .starts_with("text/event-stream")
        });
    let mut headers = HeaderMap::new();
    for (name, value) in resp.headers() {
        if is_dropped_response_header(name) || (is_sse && name == header::CONTENT_LENGTH) {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    let expected_len = if is_sse || matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) {
        None
    } else {
        headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
    };
    if matches!(status, StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) || expected_len == Some(0) {
        guard.finish_from_http_status();
        let mut response = Response::new(Body::empty());
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        return response;
    }
    let stream = futures::stream::unfold(
        (resp, Some(guard), false, 0u64),
        move |(mut resp, mut guard, failed, mut relayed_bytes)| async move {
            if failed {
                return None;
            }
            match tokio::time::timeout(deadline, resp.chunk()).await {
                Ok(Ok(Some(chunk))) => {
                    if let Some(g) = guard.as_mut() {
                        g.push_chunk(&chunk);
                    }
                    relayed_bytes = relayed_bytes.saturating_add(chunk.len() as u64);
                    // Hyper stops polling once `Content-Length` bytes have been yielded; finalize
                    // here rather than letting Body drop record `cancelled`.
                    if expected_len.is_some_and(|n| relayed_bytes >= n)
                        && let Some(g) = guard.take()
                    {
                        g.finish_from_http_status();
                    }
                    Some((
                        Ok::<Bytes, std::io::Error>(chunk),
                        (resp, guard, false, relayed_bytes),
                    ))
                }
                Ok(Ok(None)) => {
                    if let Some(g) = guard.take() {
                        g.finish_from_http_status();
                    }
                    None
                }
                Ok(Err(err)) => {
                    if let Some(mut g) = guard.take() {
                        g.mark_failed("network", &err.to_string());
                        g.finish();
                    }
                    Some((
                        Err(std::io::Error::other("upstream stream failed")),
                        (resp, None, true, relayed_bytes),
                    ))
                }
                Err(_) => {
                    if let Some(mut g) = guard.take() {
                        g.mark_failed("network", "upstream stream timed out");
                        g.finish();
                    }
                    Some((
                        Err(std::io::Error::other("upstream stream failed")),
                        (resp, None, true, relayed_bytes),
                    ))
                }
            }
        },
    );
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

/// A shared handle (kept in `AppState`).
pub type SharedPassthrough = Arc<Passthrough>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peek_reads_only_a_string_model() {
        assert_eq!(
            peek_model(br#"{"a":[1,{"model":"x"}],"model":"m/n"}"#).as_deref(),
            Some("m/n")
        );
        assert_eq!(peek_model(br#"{"model":5}"#), None);
        assert_eq!(peek_model(br#"["model"]"#), None);
        assert_eq!(peek_model(b"not json"), None);
        assert_eq!(peek_model(br#"{"messages":[]}"#), None);
        assert_eq!(peek_model(br#"{"model":"a","model":"b"}"#), None);
        assert_eq!(peek_model(br#"{"model":5,"model":"b"}"#), None);
    }

    #[test]
    fn replace_keeps_every_other_byte() {
        let old_model = r#""mistral\/xé""#;
        let body = format!(
            r#"  {{ "z" : 1e3 ,"temperature":1.0, "model" :  {old_model} , "m":{{"model":"no"}},"n":"\"model\""}}  "#
        );
        let out = replace_model(body.as_bytes(), "x\u{e9}").unwrap();
        let expected = body.replace(old_model, "\"x\u{e9}\"");
        assert_eq!(String::from_utf8(out).unwrap(), expected);
        assert!(replace_model(br#"{"model":5}"#, "x").is_none());
        assert!(replace_model(br#"{"a":1}"#, "x").is_none());
    }

    #[test]
    fn allowlist_matching() {
        let p = ProfileConfig {
            models: vec!["mistral/*".into(), "gemini/exact-1".into()],
            ..ProfileConfig::default()
        };
        assert!(p.allows_model("mistral/a"));
        assert!(p.allows_model("mistral/a/b"));
        assert!(!p.allows_model("mistral/"));
        assert!(!p.allows_model("mistralx/a"));
        assert!(p.allows_model("gemini/exact-1"));
        assert!(!p.allows_model("gemini/exact-2"));
        assert!(!ProfileConfig::default().allows_model("mistral/a"));
    }
}
