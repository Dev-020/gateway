//! Capture helpers for upstream HTTP attempts (passthrough, chains, and subscriptions).
//!
//! - Captures URL (scheme/host/path only; query, fragment, and userinfo dropped), header names
//!   only (never values), and redacted bodies (with system prompts replaced by placeholders).
//! - Streams pass through unchanged with buffers bounded to [`MAX_ATTEMPT_RECORD_BYTES`] while
//!   running, redacting the assembled content at attempt close.
//! - Drop guards ensure cancelled or early-returned attempts still emit a record.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, header};
use serde_json::{Map, Value};

use crate::dashboard::live::{LiveAttemptGuard, LiveAttempts};
use crate::secret::SecretVault;

use super::assemble::{SseAssembler, extract_reply_metadata};
use super::redact::{
    MAX_LABEL_BYTES, MODEL_TOO_LONG, push_bounded_bytes, redact_and_cap_label, redact_and_truncate,
    redact_str, redact_upstream_request_body, redact_value, replace_upstream_media_placeholders,
    sanitize_url_for_traffic,
};
use super::{
    AttemptRecord, AttemptTarget, MAX_ATTEMPT_RECORD_BYTES, TrafficLog, TrafficUsage, new_attempt_id,
};

enum DeferredAttempt {
    Guard(Box<HttpAttemptGuard>),
    PendingTakeover(tokio::sync::oneshot::Sender<Option<String>>),
}

impl DeferredAttempt {
    fn flush(self, took_over_by: Option<&str>) {
        match self {
            Self::Guard(mut g) => {
                if let Some(next) = took_over_by {
                    g.set_took_over_by(next);
                }
                g.finish();
            }
            Self::PendingTakeover(tx) => {
                let _ = tx.send(took_over_by.map(str::to_string));
            }
        }
    }
}

/// Shared per-request capture context passed to passthrough, chains, and subscriptions.
#[derive(Clone)]
pub struct UpstreamCapture {
    pub traffic: TrafficLog,
    pub secrets: SecretVault,
    pub parent_id: Option<String>,
    pub live_attempts: Option<Arc<LiveAttempts>>,
    next_ordinal: Arc<AtomicU32>,
    deferred: Arc<Mutex<Option<DeferredAttempt>>>,
}

impl Default for UpstreamCapture {
    fn default() -> Self {
        Self::disabled()
    }
}

impl UpstreamCapture {
    pub fn disabled() -> Self {
        Self {
            traffic: TrafficLog::disabled(),
            secrets: SecretVault::new(),
            parent_id: None,
            live_attempts: None,
            next_ordinal: Arc::new(AtomicU32::new(1)),
            deferred: Arc::new(Mutex::new(None)),
        }
    }

    pub fn new(
        traffic: TrafficLog,
        secrets: SecretVault,
        parent_id: Option<String>,
        live_attempts: Option<Arc<LiveAttempts>>,
    ) -> Self {
        Self {
            traffic,
            secrets,
            parent_id,
            live_attempts,
            next_ordinal: Arc::new(AtomicU32::new(1)),
            deferred: Arc::new(Mutex::new(None)),
        }
    }

    /// Allocate the next 1-based attempt ordinal for this request.
    pub fn next_n(&self) -> u32 {
        self.next_ordinal.fetch_add(1, Ordering::Relaxed)
    }

    /// Record a `skipped` attempt (e.g., chain entry in cooldown).
    pub fn record_skipped(&self, tier: &str, name: &str, model: Option<&str>, failure: &str, message: &str) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        let n = self.next_n();
        let secrets = self.secrets.snapshot();
        let clean_model = model.map(|m| redact_and_cap_label(m, &secrets, MODEL_TOO_LONG));
        let clean_msg = redact_and_truncate(message, &secrets, MAX_LABEL_BYTES);
        self.traffic.record_attempt(AttemptRecord {
            kind: "attempt".to_string(),
            id: new_attempt_id(),
            parent: self.parent_id.clone(),
            ts: self.traffic.now_rfc3339(),
            n,
            target: AttemptTarget {
                tier: tier.to_string(),
                name: name.to_string(),
                model: clean_model,
            },
            status: "skipped".to_string(),
            failure: Some(failure.to_string()),
            message: Some(clean_msg),
            took_over_by: None,
            first_byte_ms: None,
            duration_ms: 0,
            sent: None,
            received: None,
            usage: None,
            finish_reason: None,
            truncated: false,
            refusal_line: false,
            effort: None,
            effort_from: None,
            effort_asked: None,
            effort_in_id: None,
        });
    }

    /// Park a failed attempt guard briefly so a chain caller can attach `took_over_by` if it
    /// falls back to the next entry.
    pub fn park_deferred(&self, guard: HttpAttemptGuard) {
        let prev = {
            let mut slot = self.deferred.lock().unwrap_or_else(|e| e.into_inner());
            slot.replace(DeferredAttempt::Guard(Box::new(guard)))
        };
        if let Some(p) = prev {
            p.flush(None);
        }
    }

    /// Park a oneshot takeover channel for a background error-draining attempt.
    pub fn park_takeover(&self, tx: tokio::sync::oneshot::Sender<Option<String>>) {
        let prev = {
            let mut slot = self.deferred.lock().unwrap_or_else(|e| e.into_inner());
            slot.replace(DeferredAttempt::PendingTakeover(tx))
        };
        if let Some(p) = prev {
            p.flush(None);
        }
    }

    /// Flush any parked guard or pending takeover, optionally setting `took_over_by` when falling back.
    pub fn flush_deferred(&self, took_over_by: Option<&str>) {
        let item = self.deferred.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(d) = item {
            d.flush(took_over_by);
        }
    }
}

/// Map an HTTP error status code to the fixed failure code vocabulary.
pub fn http_failure_code(status: u16) -> &'static str {
    match status {
        401 | 403 => "auth",
        402 => "quota",
        429 => "rate_limit",
        408 => "network",
        500..=599 => "provider_error",
        _ => "other",
    }
}

enum RecvMode {
    None,
    Sse(Box<SseAssembler>),
    Bytes { buf: Vec<u8>, truncated: bool },
    Json(Value),
}

/// Drop-safe recorder for one upstream HTTP attempt (passthrough or subscription).
pub struct HttpAttemptGuard {
    traffic: TrafficLog,
    secrets: SecretVault,
    parent_id: Option<String>,
    n: u32,
    tier: String,
    name: String,
    model: Option<String>,
    started: Instant,
    first_byte: Option<Duration>,
    live_guard: Option<LiveAttemptGuard>,
    status: Option<&'static str>,
    failure: Option<String>,
    message: Option<String>,
    took_over_by: Option<String>,
    sent_url: Option<String>,
    sent_headers: Vec<String>,
    sent_body: Option<Vec<u8>>,
    http_status: Option<u16>,
    resp_headers: Vec<String>,
    content_type: Option<String>,
    recv_mode: RecvMode,
    truncated: bool,
    effort: crate::subscriptions::effort::EffortRecord,
    armed: bool,
}

impl HttpAttemptGuard {
    pub fn start(capture: &UpstreamCapture, tier: &str, name: &str, model: Option<&str>) -> Self {
        let n = capture.next_n();
        let live_guard = capture.live_attempts.as_ref().map(|live| {
            live.begin(
                capture.parent_id.clone(),
                n,
                tier,
                name,
                model.map(str::to_string),
            )
        });
        Self {
            traffic: capture.traffic.clone(),
            secrets: capture.secrets.clone(),
            parent_id: capture.parent_id.clone(),
            n,
            tier: tier.to_string(),
            name: name.to_string(),
            model: model.map(str::to_string),
            started: Instant::now(),
            first_byte: None,
            live_guard,
            status: None,
            failure: None,
            message: None,
            took_over_by: None,
            sent_url: None,
            sent_headers: Vec::new(),
            sent_body: None,
            http_status: None,
            resp_headers: Vec::new(),
            content_type: None,
            recv_mode: RecvMode::None,
            truncated: false,
            effort: crate::subscriptions::effort::EffortRecord::default(),
            armed: true,
        }
    }

    /// Attach reasoning-effort metadata to this attempt record.
    pub fn set_effort(&mut self, effort: crate::subscriptions::effort::EffortRecord) {
        self.effort = effort;
    }

    /// Record what was sent upstream: URL (sanitized on flush), header names only, and body bytes.
    pub fn set_sent(&mut self, url: &str, headers: &HeaderMap, body: Option<&[u8]>) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        self.sent_url = Some(url.to_string());
        self.sent_headers = header_names(headers);
        self.sent_body = body.map(|b| b.to_vec());
    }

    /// Record response status and header names (plus `content-type` value) before streaming body.
    pub fn set_response_meta(&mut self, http_status: u16, headers: &HeaderMap) {
        self.http_status = Some(http_status);
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        self.resp_headers = header_names(headers);
        self.content_type = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let is_sse = self.content_type.as_deref().is_some_and(|ct| {
            ct.trim_start()
                .to_ascii_lowercase()
                .starts_with("text/event-stream")
        });
        self.recv_mode = if is_sse {
            RecvMode::Sse(Box::new(SseAssembler::with_max_bytes(MAX_ATTEMPT_RECORD_BYTES)))
        } else {
            RecvMode::Bytes {
                buf: Vec::new(),
                truncated: false,
            }
        };
    }

    /// Force SSE assembly mode (used when subscription streams emit translated OpenAI SSE frames).
    pub fn force_sse_mode(&mut self) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        if !matches!(self.recv_mode, RecvMode::Sse(_)) {
            self.recv_mode = RecvMode::Sse(Box::new(SseAssembler::with_max_bytes(MAX_ATTEMPT_RECORD_BYTES)));
        }
    }

    /// Record a collected JSON response body (e.g. non-streaming Antigravity reply).
    pub fn set_response_json(&mut self, http_status: u16, headers: &HeaderMap, body: Value) {
        self.set_response_meta(http_status, headers);
        let approx_bytes = serde_json::to_vec(&body).map(|b| b.len()).unwrap_or(0);
        if approx_bytes > 0 && self.first_byte.is_none() {
            self.first_byte = Some(self.started.elapsed());
        }
        if let Some(ref g) = self.live_guard {
            g.add_bytes(approx_bytes);
        }
        if self.traffic.is_upstream_enabled() {
            self.recv_mode = RecvMode::Json(body);
        }
    }

    /// Push a chunk of response bytes (bounded to `MAX_ATTEMPT_RECORD_BYTES` while running).
    pub fn push_chunk(&mut self, chunk: &[u8]) {
        if !chunk.is_empty() && self.first_byte.is_none() {
            self.first_byte = Some(self.started.elapsed());
        }
        if let Some(ref g) = self.live_guard {
            g.add_bytes(chunk.len());
        }
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        match &mut self.recv_mode {
            RecvMode::Sse(asm) => asm.push_bytes(chunk),
            RecvMode::Bytes { buf, truncated } => {
                push_bounded_bytes(buf, chunk, MAX_ATTEMPT_RECORD_BYTES, truncated);
            }
            RecvMode::None | RecvMode::Json(_) => {}
        }
    }

    /// Record a collected non-streaming response body (error body or raw JSON).
    pub fn set_raw_response_body(&mut self, bytes: &[u8]) {
        if matches!(self.recv_mode, RecvMode::None | RecvMode::Sse(_)) && self.traffic.is_upstream_enabled() {
            self.recv_mode = RecvMode::Bytes {
                buf: Vec::new(),
                truncated: false,
            };
        }
        self.push_chunk(bytes);
    }

    pub fn mark_ok(&mut self) {
        self.status = Some("ok");
    }

    pub fn mark_failed(&mut self, failure: &str, message: &str) {
        self.status = Some("failed");
        self.failure = Some(failure.to_string());
        self.message = Some(message.to_string());
    }

    pub fn set_took_over_by(&mut self, next: &str) {
        self.took_over_by = Some(next.to_string());
    }

    /// Clear the in-flight live marker (used when detaching a background error drain).
    pub fn stop_live(&mut self) {
        self.live_guard = None;
    }

    /// Finalize using `http_status` if no explicit status was recorded yet.
    pub fn finish_from_http_status(mut self) {
        if self.status.is_none() {
            match self.http_status {
                Some(code) if code >= 400 => {
                    self.mark_failed(http_failure_code(code), &format!("HTTP {code}"));
                }
                Some(_) => self.mark_ok(),
                None => self.mark_failed("network", "no upstream response"),
            }
        }
        self.flush();
    }

    pub fn finish(mut self) {
        self.flush();
    }

    fn flush(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        self.live_guard = None;
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        let traffic = self.traffic.clone();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let secrets = self.secrets.snapshot();
            let duration_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let first_byte_ms = self
                .first_byte
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
            let clean_model = self
                .model
                .as_deref()
                .map(|m| redact_and_cap_label(m, &secrets, MODEL_TOO_LONG));

            let sent_val = self.sent_url.take().map(|url| {
                let mut obj = Map::new();
                obj.insert(
                    "url".to_string(),
                    Value::String(sanitize_url_for_traffic(&url, &secrets)),
                );
                obj.insert(
                    "headers".to_string(),
                    Value::Array(
                        std::mem::take(&mut self.sent_headers)
                            .into_iter()
                            .map(Value::String)
                            .collect(),
                    ),
                );
                let body_val = match self.sent_body.take() {
                    Some(raw) => {
                        let mut val = serde_json::from_slice::<Value>(&raw)
                            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into_owned()));
                        redact_upstream_request_body(&mut val, &secrets);
                        val
                    }
                    None => Value::Null,
                };
                obj.insert("body".to_string(), body_val);
                Value::Object(obj)
            });

            let mut truncated = self.truncated;
            let mut usage: Option<TrafficUsage> = None;
            let mut finish_reason: Option<String> = None;

            let recv_mode = std::mem::replace(&mut self.recv_mode, RecvMode::None);
            let received_val = self.http_status.map(|http_status| {
                let body_val = match recv_mode {
                    RecvMode::None => Value::Null,
                    RecvMode::Sse(mut asm) => {
                        asm.finish();
                        truncated |= asm.truncated();
                        let sse_err = asm.take_error();
                        let mut assembled = asm.into_reply("attempt", clean_model.as_deref());
                        if let Some(ref mut v) = assembled {
                            replace_upstream_media_placeholders(v);
                            redact_value(v, &secrets);
                            let (u, fr, _) = extract_reply_metadata(v, &secrets);
                            usage = u;
                            finish_reason = fr;
                        }
                        match sse_err {
                            Some(mut e) => {
                                redact_value(&mut e, &secrets);
                                e
                            }
                            None => assembled.unwrap_or(Value::Null),
                        }
                    }
                    RecvMode::Bytes { buf, truncated: t } => {
                        truncated |= t;
                        if buf.is_empty() {
                            Value::Null
                        } else {
                            let mut val = serde_json::from_slice::<Value>(&buf).unwrap_or_else(|_| {
                                Value::String(String::from_utf8_lossy(&buf).into_owned())
                            });
                            replace_upstream_media_placeholders(&mut val);
                            redact_value(&mut val, &secrets);
                            let (u, fr, _) = extract_reply_metadata(&val, &secrets);
                            usage = u;
                            finish_reason = fr;
                            val
                        }
                    }
                    RecvMode::Json(mut val) => {
                        replace_upstream_media_placeholders(&mut val);
                        redact_value(&mut val, &secrets);
                        let (u, fr, _) = extract_reply_metadata(&val, &secrets);
                        usage = u;
                        finish_reason = fr;
                        val
                    }
                };

                let mut obj = Map::new();
                obj.insert("http_status".to_string(), Value::from(http_status));
                obj.insert(
                    "headers".to_string(),
                    Value::Array(
                        std::mem::take(&mut self.resp_headers)
                            .into_iter()
                            .map(Value::String)
                            .collect(),
                    ),
                );
                obj.insert(
                    "content_type".to_string(),
                    self.content_type
                        .take()
                        .map_or(Value::Null, |ct| Value::String(redact_str(&ct, &secrets))),
                );
                obj.insert("body".to_string(), body_val);
                Value::Object(obj)
            });

            let status = self.status.unwrap_or_else(|| {
                if self.failure.is_some() {
                    "failed"
                } else {
                    "cancelled"
                }
            });
            if status == "cancelled" && self.message.is_none() {
                self.message = Some("client disconnected".to_string());
            }
            let message = self
                .message
                .take()
                .map(|m| redact_and_truncate(&m, &secrets, MAX_LABEL_BYTES));

            traffic.record_attempt(AttemptRecord {
                kind: "attempt".to_string(),
                id: new_attempt_id(),
                parent: self.parent_id.clone(),
                ts: traffic.now_rfc3339(),
                n: self.n,
                target: AttemptTarget {
                    tier: self.tier.clone(),
                    name: self.name.clone(),
                    model: clean_model,
                },
                status: status.to_string(),
                failure: self.failure.take(),
                message,
                took_over_by: self.took_over_by.take(),
                first_byte_ms,
                duration_ms,
                sent: sent_val,
                received: received_val,
                usage,
                finish_reason,
                truncated,
                refusal_line: false,
                effort: self.effort.effort.take(),
                effort_from: self.effort.effort_from.take(),
                effort_asked: self.effort.effort_asked.take(),
                effort_in_id: self.effort.effort_in_id.take(),
            });
        }));
        if res.is_err() {
            traffic.note_drop("attempt capture panic");
        }
    }
}

impl Drop for HttpAttemptGuard {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Sorted unique lowercase header names (values are never captured).
fn header_names(headers: &HeaderMap) -> Vec<String> {
    headers
        .keys()
        .map(|k| k.as_str().to_string())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
