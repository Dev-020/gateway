//! Requests in flight and recent failures, kept in memory while the dashboard is on.
//!
//! A [`RequestGuard`] is made when an authenticated chat request arrives and removes its entry when
//! dropped. It lives in the handler and then in the reply body, so every exit releases it: a plain
//! answer, an error, the end of a stream, and a client that goes away at any point.
//!
//! The reply's bytes and framing are not changed: a body already in memory stays one (its length
//! is kept), and a stream is passed through chunk by chunk.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime};

use axum::body::{Body, BodyDataStream, HttpBody};
use axum::http::header;
use axum::response::Response;
use bytes::Bytes;
use futures::Stream;
use serde_json::Value;

use crate::outcome::format_rfc3339_ms;

/// How many failures are remembered.
const MAX_FAILURES: usize = 200;
/// Maximum in-flight attempts tracked in memory.
pub const MAX_LIVE_ATTEMPTS: usize = 200;
/// The largest error body read for its code.
const MAX_ERROR_BODY: u64 = 64 * 1024;

/// Where the agent that runs a turn is recorded (`agent/<kind>`).
pub type AgentSlot = Arc<Mutex<Option<String>>>;

struct Entry {
    capture_id: Option<String>,
    profile: String,
    model: Option<String>,
    /// The upstream, subscription or chain; an agent is read from `agent`.
    route: Option<String>,
    agent: AgentSlot,
    stream: bool,
    /// Content has started to reach the client.
    streaming: bool,
    started: Instant,
}

/// One request in flight, as a snapshot.
#[derive(Debug, Clone)]
pub struct InFlight {
    pub id: Option<String>,
    pub profile: String,
    pub model: Option<String>,
    pub route: Option<String>,
    pub age_ms: u64,
    pub stream: bool,
    pub streaming: bool,
}

/// How often one `(agent, code)` failure happened, as a snapshot.
#[derive(Debug, Clone)]
pub struct FailureCount {
    pub agent: Option<String>,
    pub code: String,
    pub count: u64,
    pub last_ts: String,
}

/// The registry. All locks are short and never held across an await.
#[derive(Default)]
pub struct LiveRequests {
    next_id: AtomicU64,
    entries: Mutex<BTreeMap<u64, Entry>>,
    failures: Mutex<VecDeque<(Option<String>, String, SystemTime)>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl LiveRequests {
    /// Count a request of `profile` from now until the guard is dropped.
    pub fn begin(self: &Arc<Self>, profile: &str) -> RequestGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let agent = AgentSlot::default();
        lock(&self.entries).insert(
            id,
            Entry {
                capture_id: None,
                profile: profile.to_string(),
                model: None,
                route: None,
                agent: agent.clone(),
                stream: false,
                streaming: false,
                started: Instant::now(),
            },
        );
        RequestGuard {
            live: self.clone(),
            id,
            agent,
        }
    }

    /// The requests in flight, oldest first.
    pub fn snapshot(&self) -> Vec<InFlight> {
        lock(&self.entries)
            .values()
            .map(|e| InFlight {
                id: e.capture_id.clone(),
                profile: e.profile.clone(),
                model: e.model.clone(),
                route: lock(&e.agent).clone().or_else(|| e.route.clone()),
                age_ms: u64::try_from(e.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                stream: e.stream,
                streaming: e.streaming,
            })
            .collect()
    }

    pub fn note_failure(&self, code: &str) {
        self.note_failure_for(None, code);
    }

    pub fn note_failure_for(&self, agent: Option<String>, code: &str) {
        let mut failures = lock(&self.failures);
        if failures.len() >= MAX_FAILURES {
            failures.pop_front();
        }
        // An upstream chooses its own codes. A long one is dropped whole, not cut: half a secret
        // would get past the redaction.
        let code = if code.len() > 64 { "other" } else { code };
        failures.push_back((agent, code.to_string(), SystemTime::now()));
    }

    /// The remembered failures grouped by agent and code, most frequent first.
    pub fn failures(&self) -> Vec<FailureCount> {
        let mut by_key: BTreeMap<(Option<String>, String), (u64, SystemTime)> = BTreeMap::new();
        for (agent, code, at) in lock(&self.failures).iter() {
            let slot = by_key.entry((agent.clone(), code.clone())).or_insert((0, *at));
            slot.0 += 1;
            slot.1 = slot.1.max(*at);
        }
        let mut out: Vec<FailureCount> = by_key
            .into_iter()
            .map(|((agent, code), (count, at))| FailureCount {
                agent,
                code,
                count,
                last_ts: format_rfc3339_ms(at),
            })
            .collect();
        out.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.code.cmp(&b.code))
                .then_with(|| a.agent.cmp(&b.agent))
        });
        out
    }
}

struct LiveAttemptEntry {
    parent: Option<String>,
    n: u32,
    tier: String,
    name: String,
    model: Option<String>,
    started: Instant,
    bytes: u64,
    streaming: bool,
}

/// One upstream attempt currently running, as a snapshot (no bodies).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAttempt {
    pub parent: Option<String>,
    pub n: u32,
    pub tier: String,
    pub name: String,
    pub model: Option<String>,
    pub age_ms: u64,
    pub bytes: u64,
    pub streaming: bool,
}

/// In-memory table of running upstream attempts, bounded to the 200 newest (no bodies).
#[derive(Default)]
pub struct LiveAttempts {
    next_id: AtomicU64,
    entries: Mutex<BTreeMap<u64, LiveAttemptEntry>>,
}

impl LiveAttempts {
    /// Register a running attempt until the returned [`LiveAttemptGuard`] is dropped.
    pub fn begin(
        self: &Arc<Self>,
        parent: Option<String>,
        n: u32,
        tier: &str,
        name: &str,
        model: Option<String>,
    ) -> LiveAttemptGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let name = if name.len() > crate::traffic::redact::MAX_LABEL_BYTES {
            crate::traffic::redact::ANSWERED_BY_TOO_LONG.to_string()
        } else {
            name.to_string()
        };
        let model = model.map(|m| {
            if m.len() > crate::traffic::redact::MAX_LABEL_BYTES {
                crate::traffic::redact::MODEL_TOO_LONG.to_string()
            } else {
                m
            }
        });
        let mut entries = lock(&self.entries);
        while entries.len() >= MAX_LIVE_ATTEMPTS {
            entries.pop_first();
        }
        entries.insert(
            id,
            LiveAttemptEntry {
                parent,
                n,
                tier: tier.to_string(),
                name,
                model,
                started: Instant::now(),
                bytes: 0,
                streaming: false,
            },
        );
        LiveAttemptGuard {
            live: self.clone(),
            id,
        }
    }

    /// Snapshot of currently running attempts, oldest first.
    pub fn snapshot(&self) -> Vec<LiveAttempt> {
        lock(&self.entries)
            .values()
            .map(|e| LiveAttempt {
                parent: e.parent.clone(),
                n: e.n,
                tier: e.tier.clone(),
                name: e.name.clone(),
                model: e.model.clone(),
                age_ms: u64::try_from(e.started.elapsed().as_millis()).unwrap_or(u64::MAX),
                bytes: e.bytes,
                streaming: e.streaming,
            })
            .collect()
    }

    pub fn len(&self) -> usize {
        lock(&self.entries).len()
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.entries).is_empty()
    }
}

/// Guard keeping one entry in [`LiveAttempts`] while an attempt is running.
pub struct LiveAttemptGuard {
    live: Arc<LiveAttempts>,
    id: u64,
}

impl LiveAttemptGuard {
    /// Record observed output bytes for this running attempt.
    pub fn add_bytes(&self, bytes: usize) {
        if let Some(e) = lock(&self.live.entries).get_mut(&self.id) {
            e.bytes = e.bytes.saturating_add(bytes as u64);
            if bytes > 0 {
                e.streaming = true;
            }
        }
    }
}

impl Drop for LiveAttemptGuard {
    fn drop(&mut self) {
        lock(&self.live.entries).remove(&self.id);
    }
}

/// One request's place in the registry.
pub struct RequestGuard {
    live: Arc<LiveRequests>,
    id: u64,
    agent: AgentSlot,
}

impl RequestGuard {
    fn update(&self, f: impl FnOnce(&mut Entry)) {
        if let Some(e) = lock(&self.live.entries).get_mut(&self.id) {
            f(e);
        }
    }

    /// Link this in-flight request to the traffic capture's `tr_…` parent ID.
    pub fn set_capture_id(&self, capture_id: String) {
        self.update(|e| e.capture_id = Some(capture_id));
    }

    /// The model asked for and whether a stream was asked for.
    pub fn describe(&self, model: Option<String>, stream: bool) {
        self.update(|e| {
            e.model = model;
            e.stream = stream;
        });
    }

    /// Where the request goes, when that is not an agent.
    pub fn set_route(&self, route: String) {
        let route = if route.len() > crate::traffic::redact::MAX_LABEL_BYTES {
            crate::traffic::redact::ANSWERED_BY_TOO_LONG.to_string()
        } else {
            route
        };
        self.update(|e| e.route = Some(route));
    }

    pub fn agent_slot(&self) -> AgentSlot {
        self.agent.clone()
    }

    fn failure_agent(&self) -> Option<String> {
        lock(&self.agent).clone().or_else(|| {
            lock(&self.live.entries)
                .get(&self.id)
                .and_then(|e| e.route.clone())
        })
    }

    /// Hand the guard to the reply: it is released when the reply's body ends or is dropped.
    pub async fn track(self, response: Response) -> Response {
        let status = response.status().as_u16();
        if let Some(upstream) = response
            .headers()
            .get("x-gateway-upstream")
            .and_then(|v| v.to_str().ok())
        {
            self.set_route(upstream.to_string());
        }
        let is_sse = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                v.trim_start()
                    .to_ascii_lowercase()
                    .starts_with("text/event-stream")
            });

        match response.body().size_hint().exact() {
            // Already in memory: it is as good as sent. An error's code is read from it.
            Some(len) if status >= 400 && len <= MAX_ERROR_BODY => {
                let agent = self.failure_agent();
                let (parts, body) = response.into_parts();
                let bytes = axum::body::to_bytes(body, MAX_ERROR_BODY as usize)
                    .await
                    .unwrap_or_default();
                let code = error_code(&bytes).unwrap_or_else(|| format!("http_{status}"));
                self.live.note_failure_for(agent, &code);
                Response::from_parts(parts, Body::from(bytes))
            }
            Some(_) => {
                if status >= 400 {
                    self.live
                        .note_failure_for(self.failure_agent(), &format!("http_{status}"));
                }
                response
            }
            None => {
                if status >= 400 {
                    self.live
                        .note_failure_for(self.failure_agent(), &format!("http_{status}"));
                }
                let (parts, body) = response.into_parts();
                let tracked = TrackedBody {
                    inner: body.into_data_stream(),
                    guard: Some(self),
                    is_sse,
                };
                Response::from_parts(parts, Body::from_stream(tracked))
            }
        }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        lock(&self.live.entries).remove(&self.id);
    }
}

/// The `error.code` (or `error.type`) of an OpenAI-style error.
fn error_code(json: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(json).ok()?;
    let error = value.get("error")?;
    ["code", "type"]
        .iter()
        .find_map(|k| error.get(k).and_then(Value::as_str))
        .map(str::to_string)
}

struct TrackedBody {
    inner: BodyDataStream,
    guard: Option<RequestGuard>,
    is_sse: bool,
}

impl TrackedBody {
    /// An SSE chunk: keepalive comments are not content, and an error event is a failure.
    fn look_at(&self, chunk: &[u8]) {
        let Some(guard) = &self.guard else { return };
        if !self.is_sse || chunk.is_empty() || chunk.starts_with(b":") {
            return;
        }
        guard.update(|e| e.streaming = true);
        if let Some(data) = chunk.strip_prefix(b"data: ")
            && data.starts_with(b"{\"error\"")
        {
            let end = data.iter().position(|b| *b == b'\n').unwrap_or(data.len());
            let code = error_code(&data[..end]).unwrap_or_else(|| "stream_error".to_string());
            guard.live.note_failure_for(guard.failure_agent(), &code);
        }
    }
}

impl Stream for TrackedBody {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let item = Pin::new(&mut this.inner).poll_next(cx);
        match &item {
            Poll::Ready(Some(Ok(chunk))) => this.look_at(chunk),
            Poll::Ready(Some(Err(_))) => {
                if let Some(guard) = this.guard.take() {
                    guard.live.note_failure_for(guard.failure_agent(), "stream_error");
                }
            }
            Poll::Ready(None) => this.guard = None,
            Poll::Pending => {}
        }
        item
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_attempts_is_bounded_to_200_newest_and_tracks_bytes_until_drop() {
        let live = Arc::new(LiveAttempts::default());
        let mut guards = Vec::new();
        for i in 0..250 {
            let g = live.begin(
                Some(format!("tr_{i:024x}")),
                1,
                "agent",
                "claude",
                Some("orion".to_string()),
            );
            g.add_bytes(i);
            guards.push(g);
        }
        assert_eq!(live.len(), MAX_LIVE_ATTEMPTS);
        let snap = live.snapshot();
        assert_eq!(snap.len(), MAX_LIVE_ATTEMPTS);
        assert_eq!(snap.first().unwrap().bytes, 50);
        assert_eq!(snap.last().unwrap().bytes, 249);
        assert!(snap.last().unwrap().streaming);

        guards.clear();
        assert!(live.is_empty());
    }
}
