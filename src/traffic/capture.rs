//! Zero-buffering HTTP capture wrapper for `POST /v1/chat/completions`.
//!
//! - Captures authenticated requests when `TrafficLog` is enabled.
//! - Passes every response byte and header through unchanged with no buffering and no disk awaits.
//! - Detects client disconnects (both before response headers and mid-stream) via `Drop` guards
//!   and records them with `status = "cancelled"` and whatever had been sent so far.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use axum::body::{Body, BodyDataStream, HttpBody};
use axum::http::{HeaderMap, header};
use axum::response::Response;
use bytes::Bytes;
use futures::Stream;
use serde_json::{Value, json};

use crate::api::auth::AuthenticatedProfile;
use crate::keying;
use crate::secret::SecretVault;

use super::assemble::{SseAssembler, extract_reply_metadata};
use super::redact::{
    ANSWERED_BY_TOO_LONG, MAX_LABEL_BYTES, MODEL_TOO_LONG, push_bounded_bytes, redact_and_cap_label,
    redact_value, replace_media_placeholders,
};
use super::{TrafficLog, TrafficRecord, new_request_id};

/// Maximum non-streaming response bytes collected in memory before truncating capture.
const MAX_COLLECT_BYTES: usize = 4 * 1024 * 1024;

/// In-flight request capture armed before dispatching the request.
///
/// If dropped without calling [`PendingCapture::wrap_response`] (for example, a client
/// disconnected while awaiting a non-streaming response), `Drop` records `status = "cancelled"`.
pub struct PendingCapture {
    traffic: TrafficLog,
    secrets: SecretVault,
    id: String,
    profile: String,
    conversation: Option<String>,
    model: Option<String>,
    req_stream: bool,
    started: Instant,
    request: Option<Value>,
    agent_slot: Arc<Mutex<Option<String>>>,
    armed: bool,
}

impl PendingCapture {
    /// Start capturing a request if `traffic` is enabled; returns `None` when capture is off
    /// (or if capture preparation panics, which drops the record without affecting the request).
    pub fn start(
        traffic: &TrafficLog,
        secrets: &SecretVault,
        profile: &AuthenticatedProfile,
        headers: &HeaderMap,
        raw_bytes: &[u8],
    ) -> Option<Self> {
        if !traffic.is_enabled() {
            return None;
        }

        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (model, req_stream, conversation, request) = match serde_json::from_slice::<Value>(raw_bytes)
            {
                Ok(mut val) => {
                    let model = val.get("model").and_then(Value::as_str).map(|m| {
                        if m.len() > MAX_LABEL_BYTES {
                            MODEL_TOO_LONG.to_string()
                        } else {
                            m.to_string()
                        }
                    });
                    let req_stream = val
                        .get("stream")
                        .and_then(Value::as_bool)
                        .unwrap_or(profile.profile.stream_default);
                    let conversation = if val.is_object() {
                        keying::conversation_key(
                            &profile.name,
                            &profile.profile.conversation_key,
                            &val,
                            headers,
                        )
                        .ok()
                        .map(|k| keying::sha256_hex(k.key.as_bytes())[..16].to_string())
                    } else {
                        None
                    };
                    replace_media_placeholders(&mut val);
                    (model, req_stream, conversation, Some(val))
                }
                Err(_) => {
                    let text = String::from_utf8_lossy(raw_bytes).into_owned();
                    (None, false, None, Some(Value::String(text)))
                }
            };

            Self {
                traffic: traffic.clone(),
                secrets: secrets.clone(),
                id: new_request_id(),
                profile: profile.name.clone(),
                conversation,
                model,
                req_stream,
                started: Instant::now(),
                request,
                agent_slot: Arc::new(Mutex::new(None)),
                armed: true,
            }
        }));
        match res {
            Ok(cap) => Some(cap),
            Err(_) => {
                traffic.note_drop("capture panic");
                None
            }
        }
    }

    /// The client record id (`tr_...`) assigned when capture started.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Shared slot where the conversation runner records `"agent/<kind>"`.
    pub fn agent_slot(&self) -> Arc<Mutex<Option<String>>> {
        Arc::clone(&self.agent_slot)
    }

    /// Use `slot` for the agent name instead of this capture's own.
    pub fn share_agent_slot(&mut self, slot: Arc<Mutex<Option<String>>>) {
        self.agent_slot = slot;
    }

    /// Record a `413 Payload Too Large` error when reading the request body exceeded the limit.
    pub fn record_payload_too_large(
        traffic: &TrafficLog,
        secrets: &SecretVault,
        profile: &AuthenticatedProfile,
        response: &Response,
    ) {
        if !traffic.is_enabled() {
            return;
        }
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let secret_list = secrets.snapshot();
            let mut error = json!({
                "error": {
                    "message": "Payload too large",
                    "type": "invalid_request_error",
                    "param": null,
                    "code": "payload_too_large"
                }
            });
            redact_value(&mut error, &secret_list);
            traffic.record(TrafficRecord {
                id: new_request_id(),
                ts: traffic.now_rfc3339(),
                profile: profile.name.clone(),
                conversation: None,
                model: None,
                answered_by: None,
                status: "error".to_string(),
                http_status: Some(response.status().as_u16()),
                duration_ms: 0,
                stream: false,
                usage: None,
                finish_reason: None,
                tool_calls: Vec::new(),
                request: None,
                reply: None,
                error: Some(error),
                truncated: true,
            });
        }));
        if res.is_err() {
            traffic.note_drop("capture panic");
        }
    }

    /// Wrap `response`'s body so traffic is captured without changing status, headers, framing, or
    /// bytes. In-memory bodies stay in memory (`Body::from`) so `Content-Length` is preserved;
    /// streams pass through chunk by chunk with no buffering.
    pub async fn wrap_response(mut self, response: Response) -> Response {
        let http_status = response.status().as_u16();
        let upstream_header = response
            .headers()
            .get("x-gateway-upstream")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let is_sse = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| {
                ct.trim_start()
                    .to_ascii_lowercase()
                    .starts_with("text/event-stream")
            });

        if !is_sse && response.body().size_hint().exact().is_some() {
            let (parts, body) = response.into_parts();
            let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default();
            self.armed = false;
            let traffic = self.traffic.clone();
            let meta = self.take_meta(http_status, is_sse, upstream_header);
            let mut buf = Vec::new();
            let mut truncated = false;
            push_bounded_bytes(&mut buf, &bytes, MAX_COLLECT_BYTES, &mut truncated);
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                finalize_capture(meta, CaptureMode::Bytes { buf, truncated }, None, false);
            }))
            .is_err()
            {
                traffic.note_drop("capture panic");
            }
            return Response::from_parts(parts, Body::from(bytes));
        }

        self.armed = false;
        let (parts, body) = response.into_parts();
        let expected_len = if is_sse || matches!(http_status, 204 | 304) {
            None
        } else {
            parts
                .headers
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
        };
        let mode = if is_sse {
            CaptureMode::Sse(Box::default())
        } else {
            CaptureMode::Bytes {
                buf: Vec::new(),
                truncated: false,
            }
        };

        let captured = CapturedBodyStream {
            inner: body.into_data_stream(),
            meta: Some(self.take_meta(http_status, is_sse, upstream_header)),
            mode,
            expected_len,
            relayed_bytes: 0,
            stream_error: None,
            finished: false,
        };

        Response::from_parts(parts, Body::from_stream(captured))
    }

    fn take_meta(
        &mut self,
        http_status: u16,
        is_sse: bool,
        answered_by_header: Option<String>,
    ) -> CaptureMeta {
        CaptureMeta {
            traffic: self.traffic.clone(),
            secrets: self.secrets.clone(),
            id: std::mem::take(&mut self.id),
            profile: std::mem::take(&mut self.profile),
            conversation: self.conversation.take(),
            model: self.model.take(),
            answered_by_header,
            agent_slot: Arc::clone(&self.agent_slot),
            http_status,
            is_sse,
            started: self.started,
            request: self.request.take(),
        }
    }
}

impl Drop for PendingCapture {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let traffic = self.traffic.clone();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let secret_list = self.secrets.snapshot();
            let mut request = self.request.take();
            if let Some(ref mut req) = request {
                redact_value(req, &secret_list);
            }
            let model = self
                .model
                .take()
                .map(|m| redact_and_cap_label(&m, &secret_list, MODEL_TOO_LONG));
            let answered_by = self
                .agent_slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .map(|a| redact_and_cap_label(&a, &secret_list, ANSWERED_BY_TOO_LONG));

            self.traffic.record(TrafficRecord {
                id: std::mem::take(&mut self.id),
                ts: self.traffic.now_rfc3339(),
                profile: std::mem::take(&mut self.profile),
                conversation: self.conversation.take(),
                model,
                answered_by,
                status: "cancelled".to_string(),
                http_status: None,
                duration_ms: millis_elapsed(self.started),
                stream: self.req_stream,
                usage: None,
                finish_reason: None,
                tool_calls: Vec::new(),
                request,
                reply: None,
                error: None,
                truncated: false,
            });
        }));
        if res.is_err() {
            traffic.note_drop("capture panic");
        }
    }
}

struct CaptureMeta {
    traffic: TrafficLog,
    secrets: SecretVault,
    id: String,
    profile: String,
    conversation: Option<String>,
    model: Option<String>,
    answered_by_header: Option<String>,
    agent_slot: Arc<Mutex<Option<String>>>,
    http_status: u16,
    is_sse: bool,
    started: Instant,
    request: Option<Value>,
}

enum CaptureMode {
    Sse(Box<SseAssembler>),
    Bytes { buf: Vec<u8>, truncated: bool },
}

struct CapturedBodyStream {
    inner: BodyDataStream,
    meta: Option<CaptureMeta>,
    mode: CaptureMode,
    expected_len: Option<u64>,
    relayed_bytes: u64,
    stream_error: Option<String>,
    finished: bool,
}

impl CapturedBodyStream {
    fn push_chunk(&mut self, chunk: &[u8]) {
        match &mut self.mode {
            CaptureMode::Sse(asm) => asm.push_bytes(chunk),
            CaptureMode::Bytes { buf, truncated } => {
                push_bounded_bytes(buf, chunk, MAX_COLLECT_BYTES, truncated);
            }
        }
    }

    fn push_chunk_safe(&mut self, chunk: &[u8]) {
        if self.finished {
            return;
        }
        let traffic = self.meta.as_ref().map(|m| m.traffic.clone());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.push_chunk(chunk)));
        if res.is_err() {
            self.finished = true;
            self.meta = None;
            if let Some(t) = traffic {
                t.note_drop("capture panic");
            }
        }
    }

    fn finalize_safe(&mut self, cancelled: bool) {
        let traffic = self.meta.as_ref().map(|m| m.traffic.clone());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.finalize(cancelled)));
        if res.is_err() {
            self.finished = true;
            self.meta = None;
            if let Some(t) = traffic {
                t.note_drop("capture panic");
            }
        }
    }

    fn finalize(&mut self, cancelled: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        let Some(meta) = self.meta.take() else {
            return;
        };
        let mode = std::mem::replace(
            &mut self.mode,
            CaptureMode::Bytes {
                buf: Vec::new(),
                truncated: false,
            },
        );
        finalize_capture(meta, mode, self.stream_error.take(), cancelled);
    }
}

fn finalize_capture(meta: CaptureMeta, mode: CaptureMode, stream_error: Option<String>, cancelled: bool) {
    let secret_list = meta.secrets.snapshot();
    let mut request = meta.request;
    if let Some(ref mut req) = request {
        redact_value(req, &secret_list);
    }
    let model = meta
        .model
        .map(|m| redact_and_cap_label(&m, &secret_list, MODEL_TOO_LONG));
    let answered_by = meta
        .answered_by_header
        .or_else(|| meta.agent_slot.lock().unwrap_or_else(|e| e.into_inner()).clone())
        .map(|a| redact_and_cap_label(&a, &secret_list, ANSWERED_BY_TOO_LONG));
    let duration_ms = millis_elapsed(meta.started);

    let (status, reply, mut error, truncated) = match mode {
        CaptureMode::Sse(mut asm) => {
            asm.finish();
            let trunc = asm.truncated();
            let sse_err = asm.take_error();
            let mut assembled = asm.into_reply(&meta.id, model.as_deref());
            if let Some(ref mut r) = assembled {
                replace_media_placeholders(r);
                redact_value(r, &secret_list);
            }
            if let Some(msg) = stream_error {
                (
                    "error".to_string(),
                    assembled,
                    Some(json!({"error": {"message": msg}})),
                    trunc,
                )
            } else if cancelled {
                ("cancelled".to_string(), assembled, sse_err, trunc)
            } else if let Some(err_val) = sse_err {
                ("error".to_string(), assembled, Some(err_val), trunc)
            } else if meta.http_status >= 400 {
                ("error".to_string(), None, assembled, trunc)
            } else {
                ("ok".to_string(), assembled, None, trunc)
            }
        }
        CaptureMode::Bytes {
            buf,
            truncated: trunc,
        } => {
            let mut parsed = if buf.is_empty() {
                None
            } else {
                let mut val = serde_json::from_slice::<Value>(&buf)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&buf).into_owned()));
                replace_media_placeholders(&mut val);
                redact_value(&mut val, &secret_list);
                Some(val)
            };
            if let Some(msg) = stream_error {
                (
                    "error".to_string(),
                    None,
                    Some(json!({"error": {"message": msg}})),
                    trunc,
                )
            } else if cancelled {
                if meta.http_status >= 400 {
                    ("cancelled".to_string(), None, parsed, trunc)
                } else {
                    ("cancelled".to_string(), parsed, None, trunc)
                }
            } else if meta.http_status >= 400 {
                ("error".to_string(), None, parsed.take(), trunc)
            } else {
                ("ok".to_string(), parsed.take(), None, trunc)
            }
        }
    };

    if let Some(ref mut e) = error {
        redact_value(e, &secret_list);
    }
    let (usage, finish_reason, tool_calls) = reply.as_ref().map_or((None, None, Vec::new()), |r| {
        extract_reply_metadata(r, &secret_list)
    });

    meta.traffic.record(TrafficRecord {
        id: meta.id,
        ts: meta.traffic.now_rfc3339(),
        profile: meta.profile,
        conversation: meta.conversation,
        model,
        answered_by,
        status,
        http_status: Some(meta.http_status),
        duration_ms,
        stream: meta.is_sse,
        usage,
        finish_reason,
        tool_calls,
        request,
        reply,
        error,
        truncated,
    });
}

impl Stream for CapturedBodyStream {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(chunk))) => {
                this.push_chunk_safe(&chunk);
                this.relayed_bytes = this.relayed_bytes.saturating_add(chunk.len() as u64);
                // Hyper stops polling once `Content-Length` bytes have been yielded; finalize
                // here rather than letting Body drop record `cancelled`.
                if this.expected_len.is_some_and(|n| this.relayed_bytes >= n) {
                    this.finalize_safe(false);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.stream_error = Some(err.to_string());
                this.finalize_safe(false);
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                this.finalize_safe(false);
                Poll::Ready(None)
            }
        }
    }
}

impl Drop for CapturedBodyStream {
    fn drop(&mut self) {
        if !self.finished {
            let completed_by_len = self.expected_len.is_some_and(|n| self.relayed_bytes >= n);
            let cancelled = self.stream_error.is_none() && !completed_by_len;
            self.finalize_safe(cancelled);
        }
    }
}

fn millis_elapsed(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}
