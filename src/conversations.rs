//! Conversations manager, per-conversation actor tasks, and branch routing.
//!
//! Enforces:
//! - One actor task per live [`ConversationKey`], receiving turns over an `mpsc` channel. Different
//!   keys never share a conversation (Decision 7).
//! - Up to 4 branches per conversation (Decision 8 & SF2), tracked by delivered prefix hash.
//! - Strict in-flight turn concurrency per branch:
//!   - Client retry (same history as in-flight turn) cancels the in-flight turn and goes to the
//!     head of the branch's queue; the queued extensions stay and run after it.
//!   - Strict extension queues behind the in-flight turn.
//!   - Divergent history forks onto another branch.
//! - The actor never awaits the supervisor: a turn's acquire, prompt and run all happen in the
//!   turn's own task, the branch is marked busy before it starts, and the result comes back
//!   through `branch_done`.
//! - A streaming request gets its response (headers) and a running keepalive as soon as the actor
//!   accepts it, whether the turn starts, queues or waits for a slot.
//! - Delta vs Rebuild decision (Decision 10 & 13):
//!   - Delta when lease is not fresh, generation matches branch's last, branch not dirty, not rewritten.
//!   - Rebuild otherwise (clean context via `need_clean`, full or focused transcript via [`handoff::rebuild`]).
//! - Cancellation sets `branch.dirty = true` and passes lease to [`Lease::into_drain`].
//! - Per-request deadline (`deadline_seconds`), counted from the request's arrival: on expiry,
//!   cancels turn and emits `deadline_exceeded` error.
//! - Tool call parsing via [`ReplyParser`] with keepalives running while a reply is held.
//! - One repair turn on invalid tool call before emitting error.
//! - Expiry after `conversation_idle_seconds`: deletes `<data-dir>/work/<path_id>/` and notifies supervisor.

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Json;
use axum::http::StatusCode;
use futures::{FutureExt, Stream};
use serde_json::Value;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::adapters::{Adapter, AgentEvent, AgentKind, AgentTurn, SessionHandle, TurnFile, TurnImage};
use crate::api::errors::OpenAiErrorResponse;
use crate::api::sse::{
    CHUNK_SIZE_BYTES, KEEPALIVE_COMMENT, MAX_TEXT_BYTES, MAX_TOOL_ARGUMENT_BYTES, MAX_TOOL_CALLS, chunk_text,
    current_epoch_seconds, estimate_tokens, format_sse_data, format_sse_error, generate_random_chunk_id,
};
use crate::api::types::{
    ChatChoice, ChatCompletionChunk, ChatCompletionResponse, ChunkChoice, ChunkDelta, ChunkFunctionCall,
    ChunkToolCall, FunctionCall, ResponseMessage, ToolCall, Usage,
};
use crate::config::{Config, DefaultWorkspace, ProfileConfig};
use crate::dashboard::live::{LiveAttemptGuard, LiveAttempts};
use crate::handoff::{self, budget_tokens, render_delta};
use crate::keying::{self, Binding, BranchChoice, BranchId, BranchView, ConversationKey, MAX_BRANCHES};
use crate::outcome::{Failure, OutcomeLog, OutcomeRecord, RouteInfo, UsageInfo, failure_code};
use crate::policy::PolicyLevel;
use crate::router::{
    self, AgentView, CooldownConfig, CooldownInfo, DefaultDecider, EntryMode, EntryResult, HealthCache,
    NoAgentCause, RequestTraits, RouteInput, TrialGuard,
};
use crate::secret::SecretVault;
use crate::supervisor::{Lease, Supervisor, SupervisorError};
use crate::toolcall::{ClientTools, Finished, ReplyParser, parse_reply, repair_message};
use crate::traffic::redact::{
    MODEL_TOO_LONG, protocol_prompt_placeholder, push_bounded_str, raw_base64_placeholder,
    redact_and_cap_label, redact_and_truncate, redact_str, redact_value, replace_folded_system_prompt,
    system_prompt_placeholder,
};
use crate::traffic::{
    AttemptRecord, AttemptTarget, MAX_ATTEMPT_RECORD_BYTES, TrafficLog, TrafficUsage, new_attempt_id,
};

pub type ConversationError = (StatusCode, Json<OpenAiErrorResponse>);

type SseItem = Result<bytes::Bytes, std::convert::Infallible>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;
type Drain = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The longest a client waits to be told about a turn the gateway stopped, for the agent to stop.
const STOP_WAIT: Duration = Duration::from_secs(5);

/// A future that resolves when the agent's send has ended.
fn send_ended(mut ended: watch::Receiver<bool>) -> Drain {
    Box::pin(async move {
        let _ = ended.wait_for(|v| *v).await;
    })
}

/// An SSE byte stream implementing [`Stream`], with a cancellation guard that triggers on drop.
pub struct SseStream {
    rx: mpsc::Receiver<SseItem>,
    _cancel_tx: oneshot::Sender<()>,
}

impl Stream for SseStream {
    type Item = SseItem;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// The writing end of one response stream, plus its keepalive switch.
///
/// Keepalives are written by their own task for the request's whole life. They use `try_send`
/// (a full channel already holds bytes the client has not read) and stop for good before the
/// terminal `[DONE]` is written, so nothing follows `[DONE]`.
#[derive(Clone)]
struct StreamOut {
    tx: mpsc::Sender<SseItem>,
    keepalive: Arc<KeepaliveGate>,
}

struct KeepaliveGate {
    open: Mutex<bool>,
    closed: Notify,
}

impl StreamOut {
    fn new(tx: mpsc::Sender<SseItem>) -> Self {
        Self {
            tx,
            keepalive: Arc::new(KeepaliveGate {
                open: Mutex::new(true),
                closed: Notify::new(),
            }),
        }
    }

    /// A stream nobody reads (non-streaming requests): every write is dropped.
    fn sink() -> Self {
        let (tx, _rx) = mpsc::channel(1);
        Self::new(tx)
    }

    async fn send(&self, bytes: impl Into<bytes::Bytes>) {
        let _ = self.tx.send(Ok(bytes.into())).await;
    }

    /// Stop the keepalives; after this returns none is written.
    fn close_keepalive(&self) {
        *self.keepalive.open.lock().unwrap_or_else(|e| e.into_inner()) = false;
        self.keepalive.closed.notify_one();
    }

    /// Write one keepalive comment. `false` once the keepalives are closed or the reader is gone.
    fn keepalive_tick(&self) -> bool {
        let open = self.keepalive.open.lock().unwrap_or_else(|e| e.into_inner());
        if !*open {
            return false;
        }
        !matches!(
            self.tx.try_send(Ok(bytes::Bytes::from(KEEPALIVE_COMMENT))),
            Err(mpsc::error::TrySendError::Closed(_))
        )
    }

    /// The terminal event: keepalives end first, then `[DONE]`.
    async fn done(&self) {
        self.close_keepalive();
        self.send("data: [DONE]\n\n").await;
    }

    async fn error_and_done(&self, code: &str, message: &str) {
        self.send(format_sse_error(code, message)).await;
        self.done().await;
    }

    /// Write an error chunk and `[DONE]` from a detached task, so a client that is not reading
    /// can never hold up the turn (or the retry queued behind it).
    fn spawn_error_and_done(&self, code: &str, message: &str) {
        let out = self.clone();
        let (code, message) = (code.to_string(), message.to_string());
        tokio::spawn(async move {
            out.error_and_done(&code, &message).await;
        });
    }

    /// Write keepalives every `interval` until [`StreamOut::close_keepalive`] or the reader leaves.
    fn spawn_keepalives(&self, interval: Duration) {
        let out = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(Instant::now() + interval, interval);
            loop {
                tokio::select! {
                    biased;
                    _ = out.keepalive.closed.notified() => break,
                    _ = out.tx.closed() => break,
                    _ = ticker.tick() => {
                        if !out.keepalive_tick() {
                            break;
                        }
                    }
                }
            }
        });
    }
}

/// Per-turn capture handles passed from the HTTP handler to [`ConversationsManager`].
#[derive(Clone, Default)]
pub struct TurnCapture {
    pub agent_slot: Option<Arc<Mutex<Option<String>>>>,
    pub traffic: TrafficLog,
    pub secrets: SecretVault,
    pub parent_id: Option<String>,
    pub live_attempts: Option<Arc<LiveAttempts>>,
}

/// Request parameters for a single conversation turn.
pub struct TurnRequest {
    pub key: ConversationKey,
    pub profile_name: String,
    pub profile: Arc<ProfileConfig>,
    pub policy: PolicyLevel,
    pub model: String,
    pub agent_override: Option<AgentKind>,
    pub raw_request: Value,
    pub messages: Vec<Value>,
    pub stream: bool,
    pub include_usage: bool,
}

enum ActorCommand {
    Turn {
        request: TurnRequest,
        response_tx: oneshot::Sender<Result<TurnOutput, ConversationError>>,
        cancel_rx: oneshot::Receiver<()>,
        arrived: Instant,
        capture: TurnCapture,
    },
}

/// Result of submitting a turn to a conversation.
pub enum TurnOutput {
    Streaming(SseStream),
    NonStreaming(ChatCompletionResponse),
}

/// How the client of one accepted request is answered.
enum Reply {
    /// Streaming: the response and its headers are out; every outcome is written into the stream.
    Stream(StreamOut),
    /// Non-streaming: one answer, when the turn ends.
    Once(oneshot::Sender<Result<TurnOutput, ConversationError>>),
}

impl Reply {
    /// Answer the client with an error without running the turn.
    fn fail(self, err: ConversationError) {
        match self {
            Reply::Once(tx) => {
                let _ = tx.send(Err(err));
            }
            Reply::Stream(out) => {
                let code = err.1.0.error.code.clone().unwrap_or_else(|| "error".to_string());
                out.spawn_error_and_done(&code, &err.1.0.error.message);
            }
        }
    }
}

/// A request the actor has accepted but not started (or is about to start).
struct Accepted {
    request: TurnRequest,
    reply: Reply,
    /// The client of a non-streaming request went away.
    cancel_rx: oneshot::Receiver<()>,
    /// The client of a streaming request went away (its [`SseStream`] was dropped).
    stream_cancel_rx: oneshot::Receiver<()>,
    arrived: Instant,
    /// A retry waiting at the head of its branch's queue.
    is_retry: bool,
    capture: TurnCapture,
}

impl Accepted {
    /// Accept a request. A streaming one gets its response now: the stream, with headers to
    /// follow, and a running keepalive.
    fn new(
        request: TurnRequest,
        response_tx: oneshot::Sender<Result<TurnOutput, ConversationError>>,
        cancel_rx: oneshot::Receiver<()>,
        arrived: Instant,
        is_retry: bool,
        capture: TurnCapture,
    ) -> Self {
        if request.stream {
            let (sse_tx, sse_rx) = mpsc::channel(64);
            let (stream_cancel_tx, stream_cancel_rx) = oneshot::channel();
            let out = StreamOut::new(sse_tx);
            out.spawn_keepalives(request.profile.keepalive_interval());
            let stream = SseStream {
                rx: sse_rx,
                _cancel_tx: stream_cancel_tx,
            };
            let _ = response_tx.send(Ok(TurnOutput::Streaming(stream)));
            Self {
                request,
                reply: Reply::Stream(out),
                cancel_rx,
                stream_cancel_rx,
                arrived,
                is_retry,
                capture,
            }
        } else {
            let (_unused_tx, stream_cancel_rx) = oneshot::channel();
            Self {
                request,
                reply: Reply::Once(response_tx),
                cancel_rx,
                stream_cancel_rx,
                arrived,
                is_retry,
                capture,
            }
        }
    }
}

/// Information about a turn currently executing (or acquiring) on a branch.
struct ActiveBranchTurn {
    in_flight_delivered: Vec<Value>,
    cancel_tx: Option<oneshot::Sender<()>>,
    /// A retry replaced this turn: even if it ends well, its history was never delivered.
    superseded: bool,
}

/// Internal state of a branch within a conversation.
struct BranchState {
    id: BranchId,
    pinned_kind: Option<AgentKind>,
    policy: PolicyLevel,
    delivered_history: Vec<Value>,
    last_system_prompt: Option<String>,
    last_client_tools: Option<ClientTools>,
    last_binding: Option<Binding>,
    last_generation: Option<u64>,
    dirty: bool,
    last_used: u64,
    active_turn: Option<ActiveBranchTurn>,
    queued_turns: Vec<Accepted>,
    /// Turns that reached routing on this branch, failed ones included.
    turns: u64,
}

enum BranchAction {
    StartImmediate {
        branch_idx: usize,
        is_new_branch: bool,
        is_rewrite: bool,
    },
    Retry {
        branch_idx: usize,
    },
    Queue {
        branch_idx: usize,
    },
}

/// What one turn leaves behind for the outcome log. The turn path fills it as it goes and the
/// place that knows the final outcome sends it: no message content is ever put in here.
struct TurnTrace {
    log: OutcomeLog,
    profile: String,
    conversation: String,
    branch: u32,
    turn: u64,
    streaming: bool,
    media: Vec<String>,
    arrived: Instant,
    route: Option<RouteInfo>,
    escalated_to: Option<String>,
    agent: Option<String>,
    generation: Option<u64>,
    history: Option<&'static str>,
    first_byte: Option<Duration>,
    usage: Option<UsageInfo>,
    repair_turn: bool,
    tool_calls: u64,
    /// The code of the turn's first failed agent attempt.
    failure: Option<&'static str>,
    /// The running attempt's failure, until `report_failure` takes it.
    attempt_failure: Option<&'static str>,
}

impl TurnTrace {
    /// A trace that sends nothing.
    fn inert() -> Self {
        Self {
            log: OutcomeLog::disabled(),
            profile: String::new(),
            conversation: String::new(),
            branch: 0,
            turn: 0,
            streaming: false,
            media: Vec::new(),
            arrived: Instant::now(),
            route: None,
            escalated_to: None,
            agent: None,
            generation: None,
            history: None,
            first_byte: None,
            usage: None,
            repair_turn: false,
            tool_calls: 0,
            failure: None,
            attempt_failure: None,
        }
    }

    /// The turn moves to another agent: what the first one left is not the final story.
    fn escalate_to(&mut self, kind: &AgentKind) {
        self.escalated_to = Some(kind.to_string());
        self.agent = Some(kind.to_string());
        self.generation = None;
        self.history = None;
        self.first_byte = None;
        self.usage = None;
        self.repair_turn = false;
        self.tool_calls = 0;
    }

    /// The running agent attempt failed. Only the code of its error is kept.
    fn note_failure(&mut self, failure: Failure<'_>) {
        self.attempt_failure = Some(failure_code(failure));
    }

    /// Log the attempt's failure, if it had one; `to` is the agent that takes the turn over.
    fn report_failure(&mut self, from: &AgentKind, to: Option<&AgentKind>) {
        let Some(failure) = self.attempt_failure.take() else {
            return;
        };
        self.failure.get_or_insert(failure);
        tracing::warn!(from = %from, to = to.map(tracing::field::display), failure, "agent attempt failed");
    }

    /// The agent produced content: the first time is the first byte.
    fn note_text(&mut self) {
        if self.first_byte.is_none() {
            self.first_byte = Some(self.arrived.elapsed());
        }
    }

    /// Send the record: `result` is `text`, `tool_calls`, `error`, `cancelled` or `superseded`.
    fn send(self, result: &str, error_code: Option<String>) {
        if !self.log.is_enabled() {
            return;
        }
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let record = OutcomeRecord {
            ts: self.log.now_rfc3339(),
            profile: self.profile,
            conversation: self.conversation,
            branch: self.branch,
            turn: self.turn,
            route: self.route,
            escalated_to: self.escalated_to,
            agent: self.agent,
            generation: self.generation,
            history: self.history.map(str::to_string),
            latency_ms: millis(self.arrived.elapsed()),
            first_byte_ms: self.first_byte.map(millis),
            usage: self.usage,
            result: result.to_string(),
            error_code,
            failure: self.failure.map(str::to_string),
            repair_turn: self.repair_turn,
            tool_calls: self.tool_calls,
            streaming: self.streaming,
            media: self.media,
        };
        self.log.record(record);
    }

    /// The turn ended in this error (its code, never its text).
    fn send_error(self, err: &ConversationError) {
        let code = err.1.0.error.code.clone();
        self.send("error", code);
    }

    /// The turn ended as `result` says.
    fn send_result(self, result: &Result<TurnResult, ConversationError>) {
        match result {
            Ok(TurnResult::Streaming(_) | TurnResult::NonStreaming(..)) => {
                let kind = if self.tool_calls > 0 { "tool_calls" } else { "text" };
                self.send(kind, None);
            }
            Ok(TurnResult::Cancelled) => self.send("cancelled", None),
            Ok(TurnResult::Superseded) => self.send("superseded", None),
            Ok(TurnResult::DeadlineExceeded) => self.send("error", Some("deadline_exceeded".to_string())),
            Ok(TurnResult::Escalate(_)) => self.send("error", Some("agent_error".to_string())),
            Err(e) => self.send_error(e),
        }
    }
}

/// What the actor decided about a turn at the moment it starts, for the turn's task to use.
struct StartPlan {
    binding: Binding,
    kind: AgentKind,
    client_tools: ClientTools,
    acquire: AcquireInputs,
    last_client_tools: Option<ClientTools>,
    incoming: Vec<Value>,
    messages: Vec<Value>,
    model: String,
    include_usage: bool,
    is_streaming: bool,
    deadline_secs: u64,
    /// The newest user message's images, decoded from `data:` URLs (decision 9).
    images: Vec<TurnImage>,
    /// The newest user message's documents (PDF `file` parts), decoded from `data:` URLs.
    files: Vec<TurnFile>,
    /// The request's last message is that user message (a delta turn only sends images then).
    images_are_fresh: bool,
    /// What the router decided from, so a failed turn can be routed again (decision 3), and
    /// where a failed kind is recorded.
    route: RouteCtx,
    /// For the outcome log; the turn's task takes it at launch.
    trace: Option<TurnTrace>,
    capture: TurnCapture,
    /// Ordinal `n` for the first active agent attempt (follows any `skipped` health candidates).
    start_n: u32,
    /// Held for the duration of an agent attempt; carries its sequence token and, when entering a
    /// cooldown entry, releases its in-flight count on every exit path (including drop/panic).
    trial_guard: Option<TrialGuard>,
    /// Monotonic sequence token (allocated under `HealthCache`'s lock) for the first attempt.
    attempt_seq: u64,
}

/// The router's input for a turn and the health cache a failure is recorded in.
struct RouteCtx {
    input: RouteInput,
    health: Arc<HealthCache>,
    /// The client did not name the agent, so a failed turn may go to another one: an override
    /// never escalates.
    escalates: bool,
    /// True when the profile has at least two real failover candidates (excluding `fake`).
    /// Cooldowns only record/clear when true.
    can_cool: bool,
}

impl RouteCtx {
    /// A failed start or an agent error records a failure with its classified code (decision 1),
    /// whether or not the turn can escalate. A profile with fewer than two real candidates has
    /// nowhere else to route, so it is left alone, as before the router.
    fn mark_failed_seq(&self, kind: &AgentKind, code: &str, attempt_seq: u64) {
        if self.can_cool {
            self.health.record_failure_seq(kind, code, attempt_seq);
        }
    }

    /// The health cache to record an agent error in, if marking applies.
    fn health_for_errors(&self) -> Option<Arc<HealthCache>> {
        self.can_cool.then(|| self.health.clone())
    }
}

/// The branch state that decides delta vs rebuild once the lease is known.
#[derive(Clone, Copy)]
struct AcquireInputs {
    need_clean: bool,
    dirty: bool,
    is_rewritten: bool,
    is_new_branch: bool,
    last_generation: Option<u64>,
    delivered_len: usize,
}

/// How a turn ended, as far as the branch is concerned.
enum Outcome {
    /// The reply reached the client; the lease generation it ran on.
    Delivered(u64),
    /// Cancelled, superseded or past its deadline.
    Cancelled,
    /// Failed to start or to run.
    Failed,
}

/// A turn's task reports to the actor.
struct BranchDone {
    branch_idx: usize,
    outcome: Outcome,
    messages: Vec<Value>,
    binding: Binding,
    client_tools: ClientTools,
    kind: AgentKind,
    /// A lease was obtained, so `kind` is a real agent of this branch.
    acquired: bool,
}

/// The turns waiting behind a running one, per conversation. Each actor writes its own entry after
/// every change, so a reader never has to ask an actor (a command would also keep it alive).
type QueueBoard = Arc<std::sync::Mutex<HashMap<ConversationKey, Waiting>>>;

struct Waiting {
    count: usize,
    oldest: Instant,
}

/// One conversation with turns waiting, as [`ConversationsManager::queue_snapshot`] reports it.
#[derive(Debug, Clone)]
pub struct QueueSnapshot {
    pub profile: String,
    /// The first 16 hex characters of SHA-256 of the conversation key (as in the outcome log).
    pub conversation: String,
    pub waiting: usize,
    pub oldest_age: Duration,
}

/// Per-conversation actor task.
struct ConversationActor {
    key: ConversationKey,
    config: Config,
    supervisor: Supervisor,
    data_dir: PathBuf,
    branches: Vec<BranchState>,
    next_use_seq: u64,
    cmd_rx: mpsc::Receiver<ActorCommand>,
    branch_done_tx: mpsc::Sender<BranchDone>,
    branch_done_rx: mpsc::Receiver<BranchDone>,
    weak_inner: Weak<ConversationsInner>,
    created_work_dir: Option<PathBuf>,
    health: Arc<HealthCache>,
    outcome: OutcomeLog,
    queue_board: QueueBoard,
}

fn conversation_expired() -> ConversationError {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(OpenAiErrorResponse::new(
            "conversation expired; send the request again",
            "server_error",
            None,
            Some("conversation_expired".to_string()),
        )),
    )
}

fn superseded_error(message: &str) -> ConversationError {
    (
        StatusCode::CONFLICT,
        Json(OpenAiErrorResponse::new(
            message,
            "invalid_request_error",
            None,
            Some("superseded".to_string()),
        )),
    )
}

impl ConversationActor {
    fn new(
        key: ConversationKey,
        cmd_rx: mpsc::Receiver<ActorCommand>,
        inner: &Arc<ConversationsInner>,
    ) -> Self {
        let (branch_done_tx, branch_done_rx) = mpsc::channel(32);
        Self {
            key,
            config: inner.config.clone(),
            supervisor: inner.supervisor.clone(),
            data_dir: inner.data_dir.clone(),
            branches: Vec::new(),
            next_use_seq: 1,
            cmd_rx,
            branch_done_tx,
            branch_done_rx,
            weak_inner: Arc::downgrade(inner),
            created_work_dir: None,
            health: inner.health.clone(),
            outcome: inner.outcome.clone(),
            queue_board: inner.queue_board.clone(),
        }
    }

    /// Write how many turns wait here to the board (or remove the entry when none does).
    fn publish_queue(&self) {
        let waiting = self.branches.iter().flat_map(|b| &b.queued_turns);
        let count = waiting.clone().count();
        let oldest = waiting.map(|q| q.arrived).min();
        let mut board = self.queue_board.lock().unwrap_or_else(|e| e.into_inner());
        match oldest {
            Some(oldest) => {
                board.insert(self.key.clone(), Waiting { count, oldest });
            }
            None => {
                board.remove(&self.key);
            }
        }
    }

    async fn run(mut self) {
        let idle_timeout = Duration::from_secs(self.config.server.conversation_idle_seconds);
        let mut idle_deadline = Instant::now() + idle_timeout;

        loop {
            let has_activity = self
                .branches
                .iter()
                .any(|b| b.active_turn.is_some() || !b.queued_turns.is_empty());

            if !has_activity {
                let sleep_dur = idle_deadline.saturating_duration_since(Instant::now());
                tokio::select! {
                    // A command that is ready when the timer fires is served, not lost.
                    biased;
                    cmd_opt = self.cmd_rx.recv() => {
                        match cmd_opt {
                            Some(cmd) => {
                                idle_deadline = Instant::now() + idle_timeout;
                                self.handle_command(cmd);
                                self.publish_queue();
                            }
                            None => break,
                        }
                    }
                    _ = tokio::time::sleep(sleep_dur) => {
                        break;
                    }
                }
            } else {
                tokio::select! {
                    cmd_opt = self.cmd_rx.recv() => {
                        match cmd_opt {
                            Some(cmd) => {
                                idle_deadline = Instant::now() + idle_timeout;
                                self.handle_command(cmd);
                                self.publish_queue();
                            }
                            None => break,
                        }
                    }
                    done_opt = self.branch_done_rx.recv() => {
                        if let Some(done) = done_opt {
                            self.handle_branch_done(done);
                            self.publish_queue();
                            idle_deadline = Instant::now() + idle_timeout;
                        }
                    }
                }
            }
        }

        // Expiry. Close the command channel, then answer whatever slipped in before it closed
        // (a request that arrives later finds the channel closed and gets a new actor).
        self.cmd_rx.close();
        while let Ok(cmd) = self.cmd_rx.try_recv() {
            let ActorCommand::Turn { response_tx, .. } = cmd;
            let _ = response_tx.send(Err(conversation_expired()));
        }

        // Expiry cleanup: delete work directory if created, mark expired
        if let Some(ref work_dir) = self.created_work_dir {
            let _ = std::fs::remove_dir_all(work_dir);
        }
        self.supervisor.mark_conversation_expired(&self.key);
        self.supervisor.prune_conversation_state(&self.key);

        // F15 (N2): Prune self from manager actors map, unless a newer actor already replaced it.
        if let Some(inner) = self.weak_inner.upgrade() {
            let mut actors = inner.actors.lock().unwrap_or_else(|e| e.into_inner());
            if actors.get(&self.key).is_some_and(|s| s.is_closed()) {
                actors.remove(&self.key);
            }
        }
    }

    fn handle_command(&mut self, cmd: ActorCommand) {
        let ActorCommand::Turn {
            request,
            response_tx,
            cancel_rx,
            arrived,
            capture,
        } = cmd;
        self.handle_incoming_turn(request, response_tx, cancel_rx, arrived, capture);
    }

    fn handle_incoming_turn(
        &mut self,
        req: TurnRequest,
        response_tx: oneshot::Sender<Result<TurnOutput, ConversationError>>,
        cancel_rx: oneshot::Receiver<()>,
        arrived: Instant,
        capture: TurnCapture,
    ) {
        self.supervisor
            .register_profile_extensions(&req.profile_name, req.profile.pi_extensions.clone());

        let choice = match self.select_or_create_branch(&req) {
            Ok(c) => c,
            Err(e) => {
                let _ = response_tx.send(Err(e));
                return;
            }
        };

        match choice {
            BranchAction::StartImmediate {
                branch_idx,
                is_new_branch,
                is_rewrite,
            } => match self.prepare_start(branch_idx, &req, arrived, is_new_branch, is_rewrite, capture) {
                Ok(plan) => {
                    let accepted = Accepted::new(
                        req,
                        response_tx,
                        cancel_rx,
                        arrived,
                        false,
                        TurnCapture::default(),
                    );
                    self.launch(branch_idx, plan, accepted);
                }
                Err(e) => {
                    let _ = response_tx.send(Err(e));
                }
            },
            BranchAction::Retry { branch_idx } => {
                let accepted = Accepted::new(req, response_tx, cancel_rx, arrived, true, capture);
                let b = &mut self.branches[branch_idx];
                b.dirty = true;
                if let Some(active) = b.active_turn.as_mut() {
                    active.superseded = true;
                    if let Some(tx) = active.cancel_tx.take() {
                        let _ = tx.send(());
                    }
                }
                // A newer retry replaces an older queued one; the older one is told so.
                // Queued extensions stay, behind the retry.
                if let Some(pos) = b.queued_turns.iter().position(|q| q.is_retry) {
                    let old = b.queued_turns.remove(pos);
                    old.reply
                        .fail(superseded_error("request superseded by a newer retry"));
                }
                b.queued_turns.insert(0, accepted);
                self.start_queued(branch_idx);
            }
            BranchAction::Queue { branch_idx } => {
                let accepted = Accepted::new(req, response_tx, cancel_rx, arrived, false, capture);
                self.branches[branch_idx].queued_turns.push(accepted);
                self.start_queued(branch_idx);
            }
        }
    }

    fn handle_branch_done(&mut self, done: BranchDone) {
        let BranchDone {
            branch_idx,
            outcome,
            messages,
            binding,
            client_tools,
            kind,
            acquired,
        } = done;
        if branch_idx >= self.branches.len() {
            return;
        }
        let b = &mut self.branches[branch_idx];
        let superseded = b.active_turn.take().is_some_and(|a| a.superseded);
        if acquired {
            b.pinned_kind = Some(kind);
        }

        match outcome {
            // A superseded turn that still finished well did not deliver its history: the retry
            // behind it must rebuild, so `dirty` stays set.
            Outcome::Delivered(generation) if !superseded => {
                b.delivered_history = keying::delivered_history(&messages);
                b.last_generation = Some(generation);
                b.last_binding = Some(binding);
                b.last_client_tools = Some(client_tools);
                b.dirty = false;
                b.last_used = self.next_use_seq;
                self.next_use_seq += 1;
            }
            Outcome::Delivered(_) | Outcome::Cancelled | Outcome::Failed => {
                b.dirty = true;
            }
        }

        self.start_queued(branch_idx);
    }

    /// Start queued turns on a branch until one is running or the queue is empty. A turn that
    /// cannot start answers its own client with its error and the next one is tried.
    fn start_queued(&mut self, branch_idx: usize) {
        while self.branches[branch_idx].active_turn.is_none()
            && !self.branches[branch_idx].queued_turns.is_empty()
        {
            let mut next = self.branches[branch_idx].queued_turns.remove(0);
            let capture = std::mem::take(&mut next.capture);
            match self.prepare_start(branch_idx, &next.request, next.arrived, false, false, capture) {
                Ok(plan) => self.launch(branch_idx, plan, next),
                Err(err) => next.reply.fail(err),
            }
        }
    }

    fn select_or_create_branch(&mut self, req: &TurnRequest) -> Result<BranchAction, ConversationError> {
        if self.branches.is_empty() {
            self.branches.push(BranchState {
                id: 0,
                pinned_kind: None,
                policy: req.policy,
                delivered_history: Vec::new(),
                last_system_prompt: None,
                last_client_tools: None,
                last_binding: None,
                last_generation: None,
                dirty: false,
                last_used: self.next_use_seq,
                active_turn: None,
                queued_turns: Vec::new(),
                turns: 0,
            });
            self.next_use_seq += 1;
            return Ok(BranchAction::StartImmediate {
                branch_idx: 0,
                is_new_branch: true,
                is_rewrite: false,
            });
        }

        let views: Vec<BranchView> = self
            .branches
            .iter()
            .map(|b| {
                let (history, busy) = match &b.active_turn {
                    Some(active) => (active.in_flight_delivered.as_slice(), true),
                    None => (b.delivered_history.as_slice(), false),
                };
                BranchView {
                    id: b.id,
                    history,
                    busy,
                    last_used: b.last_used,
                }
            })
            .collect();

        let incoming = keying::delivered_history(&req.messages);

        match keying::choose_branch(&views, &incoming) {
            BranchChoice::Extend { branch, .. } => {
                let idx = self.branches.iter().position(|b| b.id == branch).unwrap_or(0);
                Ok(BranchAction::StartImmediate {
                    branch_idx: idx,
                    is_new_branch: false,
                    is_rewrite: false,
                })
            }
            BranchChoice::Retry { branch } => {
                let idx = self.branches.iter().position(|b| b.id == branch).unwrap_or(0);
                Ok(BranchAction::Retry { branch_idx: idx })
            }
            BranchChoice::Queue { branch } => {
                let idx = self.branches.iter().position(|b| b.id == branch).unwrap_or(0);
                Ok(BranchAction::Queue { branch_idx: idx })
            }
            BranchChoice::Rewrite { branch } => {
                let idx = self.branches.iter().position(|b| b.id == branch).unwrap_or(0);
                self.branches[idx].delivered_history.clear();
                self.branches[idx].last_client_tools = None;
                self.branches[idx].dirty = true;
                Ok(BranchAction::StartImmediate {
                    branch_idx: idx,
                    is_new_branch: false,
                    is_rewrite: true,
                })
            }
            BranchChoice::New => {
                let mut used_ids = [false; MAX_BRANCHES];
                for b in &self.branches {
                    if (b.id as usize) < MAX_BRANCHES {
                        used_ids[b.id as usize] = true;
                    }
                }
                let new_id = used_ids
                    .iter()
                    .position(|&used| !used)
                    .unwrap_or(self.branches.len()) as BranchId;
                self.branches.push(BranchState {
                    id: new_id,
                    pinned_kind: None,
                    policy: req.policy,
                    delivered_history: Vec::new(),
                    last_system_prompt: None,
                    last_client_tools: None,
                    last_binding: None,
                    last_generation: None,
                    dirty: false,
                    last_used: self.next_use_seq,
                    active_turn: None,
                    queued_turns: Vec::new(),
                    turns: 0,
                });
                self.next_use_seq += 1;
                Ok(BranchAction::StartImmediate {
                    branch_idx: self.branches.len() - 1,
                    is_new_branch: true,
                    is_rewrite: false,
                })
            }
            BranchChoice::Busy => Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(OpenAiErrorResponse::new(
                    "all conversation branches are busy",
                    "server_error",
                    None,
                    Some("conversation_busy".to_string()),
                )),
            )),
        }
    }

    /// Everything about starting a turn that needs the branch (not the supervisor). Errors here
    /// (a bad `tools`/`tool_choice`, an unusable workspace) are the request's own.
    fn prepare_start(
        &mut self,
        branch_idx: usize,
        req: &TurnRequest,
        arrived: Instant,
        is_new_branch: bool,
        is_rewrite: bool,
        capture: TurnCapture,
    ) -> Result<StartPlan, ConversationError> {
        // F7 (B7): ClientTools validation error -> 400
        let client_tools = ClientTools::from_request(&req.raw_request).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(OpenAiErrorResponse::new(
                    e.to_string(),
                    "invalid_request_error",
                    None,
                    Some("invalid_request_error".to_string()),
                )),
            )
        })?;

        let dirs = self.resolve_workspace_dirs(req)?;

        // The router picks the agent: override, pin, filter, default (decision 1). The pin is set
        // when a turn gets its lease (`handle_branch_done`), so a kind that cannot start pins nothing.
        // From here on the turn has reached routing, so it is in the outcome log.
        self.branches[branch_idx].turns += 1;
        let mut trace = TurnTrace {
            log: self.outcome.clone(),
            profile: req.profile_name.clone(),
            conversation: keying::sha256_hex(self.key.key.as_bytes())[..16].to_string(),
            branch: self.branches[branch_idx].id,
            turn: self.branches[branch_idx].turns,
            streaming: req.stream,
            media: router::request_media(&req.messages)
                .iter()
                .map(ToString::to_string)
                .collect(),
            arrived,
            ..TurnTrace::inert()
        };
        let (choice, route_input, trial_guard, can_cool) = match self.route_turn(branch_idx, req) {
            Ok(routed) => routed,
            Err(e) => {
                trace.send_error(&e);
                return Err(e);
            }
        };
        let attempt_seq = trial_guard.seq();
        let kind = choice.kind.clone();
        trace.agent = Some(kind.to_string());
        trace.route = Some(RouteInfo {
            agent: kind.to_string(),
            reason: choice.reason.clone(),
            moved_pin: choice.moved_pin,
            override_: req.agent_override.is_some(),
        });
        let images = match newest_user_images(&req.messages) {
            Ok(v) => v,
            Err(e) => {
                trace.send_error(&e);
                return Err(e);
            }
        };
        let files = match newest_user_files(&req.messages, kind == AgentKind::Claude) {
            Ok(v) => v,
            Err(e) => {
                trace.send_error(&e);
                return Err(e);
            }
        };
        let images_are_fresh = req
            .messages
            .last()
            .and_then(|m| m.get("role"))
            .and_then(Value::as_str)
            == Some("user");

        let branch_id = self.branches[branch_idx].id;
        self.branches[branch_idx].policy = req.policy;

        let incoming = keying::delivered_history(&req.messages);

        // F2 (B2): System message comparison & prefix check on delivered history
        let current_system = Some(keying::extract_system_prompt(&req.messages));
        let system_changed = current_system != self.branches[branch_idx].last_system_prompt;
        self.branches[branch_idx].last_system_prompt = current_system;

        let binding = Binding {
            key: self.key.clone(),
            branch: branch_id,
            policy: req.policy,
            dirs,
        };
        let b = &self.branches[branch_idx];
        let binding_changed = b.last_binding.as_ref() != Some(&binding);

        let is_rewritten = is_rewrite || !keying::is_prefix(&b.delivered_history, &incoming);
        let need_clean = b.dirty
            || choice.moved_pin
            || is_rewritten
            || is_new_branch
            || system_changed
            || binding_changed
            || b.delivered_history.is_empty();

        let mut start_n = 1u32;
        if capture.traffic.is_upstream_enabled() {
            for skipped_kind in &choice.skipped_unhealthy {
                record_skipped_agent(&capture, start_n, skipped_kind, &req.model);
                start_n += 1;
            }
            for skipped in &choice.skipped_cooling {
                record_skipped_agent_cooling(&capture, start_n, &skipped.kind, &skipped.code, &req.model);
                start_n += 1;
            }
        }

        Ok(StartPlan {
            binding,
            kind,
            client_tools,
            acquire: AcquireInputs {
                need_clean,
                dirty: b.dirty,
                is_rewritten,
                is_new_branch,
                last_generation: b.last_generation,
                delivered_len: b.delivered_history.len(),
            },
            last_client_tools: b.last_client_tools.clone(),
            incoming,
            messages: req.messages.clone(),
            model: req.model.clone(),
            include_usage: req.include_usage,
            is_streaming: req.stream,
            deadline_secs: req.profile.deadline_seconds,
            images,
            files,
            images_are_fresh,
            route: RouteCtx {
                input: route_input,
                health: self.health.clone(),
                escalates: req.agent_override.is_none(),
                can_cool,
            },
            trace: Some(trace),
            capture,
            start_n,
            trial_guard: Some(trial_guard),
            attempt_seq,
        })
    }

    /// Mark the branch busy and run the turn in its own task. Never awaits.
    fn launch(&mut self, branch_idx: usize, mut plan: StartPlan, accepted: Accepted) {
        let trace = plan.trace.take().unwrap_or_else(TurnTrace::inert);
        let (turn_cancel_tx, turn_cancel_rx) = oneshot::channel();
        self.branches[branch_idx].active_turn = Some(ActiveBranchTurn {
            in_flight_delivered: plan.incoming.clone(),
            cancel_tx: Some(turn_cancel_tx),
            superseded: false,
        });

        let ctx = TurnTask {
            supervisor: self.supervisor.clone(),
            branch_idx,
            plan,
            reply: accepted.reply,
            cancel_rx: accepted.cancel_rx,
            stream_cancel_rx: accepted.stream_cancel_rx,
            arrived: accepted.arrived,
            turn_cancel_rx,
            done_tx: self.branch_done_tx.clone(),
            trace,
        };
        tokio::spawn(run_turn_task(ctx));
    }

    /// Ask the router which agent runs this turn, entering it through the single `HealthCache`
    /// entry helper so every attempt carries a sequence token and tracked guard.
    fn route_turn(
        &self,
        branch_idx: usize,
        req: &TurnRequest,
    ) -> Result<(router::RouteChoice, RouteInput, TrialGuard, bool), ConversationError> {
        let mut allowed: Vec<AgentKind> = req
            .profile
            .allowed_agents
            .iter()
            .filter_map(|a| a.parse().ok())
            .collect();
        // A kind with no registered adapter cannot run, so it is not a candidate, unless the
        // client named it: that fails at the acquire, as before. (If none is registered the list
        // stays, and the acquire reports the missing adapter as before.)
        let registered: Vec<AgentKind> = allowed
            .iter()
            .filter(|k| self.supervisor.get_adapter(k).is_ok() || req.agent_override.as_ref() == Some(k))
            .cloned()
            .collect();
        if !registered.is_empty() {
            allowed = registered;
        }
        // A profile with one agent has nowhere to route to: its health and context size are not
        // reasons to refuse, so it behaves exactly as it did before the router. (The media check
        // still applies: that is a new refusal, decision 9.)
        let sole_agent = allowed.len() <= 1;
        // `fake` is never a real failover partner (N2-2), even when explicitly requested: only
        // profiles with at least two real agents record or clear cooldowns.
        let real_agent_count = allowed.iter().filter(|k| **k != AgentKind::Fake).count();
        let can_cool = real_agent_count >= 2;
        let agents = allowed
            .iter()
            .map(|kind| {
                // B3-2: pass cooldown info whenever `!sole_agent`, even when `can_cool` is false
                // (e.g. `["claude", "fake"]`), so a cooling real agent is selected via best_cooling
                // instead of being refused with 503.
                let (healthy, cooldown) = if sole_agent {
                    (true, None)
                } else {
                    self.health.health_and_cooldown(kind)
                };
                AgentView {
                    kind: kind.clone(),
                    capabilities: self.supervisor.get_capabilities(kind),
                    healthy,
                    cooldown,
                }
            })
            .collect();
        let mut input = RouteInput {
            model_name: self.config.gateway.model_name.clone(),
            allowed,
            default_agent: req.profile.default_agent.as_deref().and_then(|s| s.parse().ok()),
            override_kind: req.agent_override.clone(),
            pin: self.branches[branch_idx].pinned_kind.clone(),
            traits: RequestTraits {
                media: router::request_media(&req.messages),
                estimated_tokens: if sole_agent {
                    0
                } else {
                    router::estimate_tokens(&req.messages, &req.raw_request)
                },
            },
            agents,
        };
        let is_override = req.agent_override.is_some();
        match pick_and_enter_agent(&self.health, &mut input, can_cool, is_override) {
            Ok((choice, guard)) => {
                tracing::debug!(
                    reason = %choice.reason,
                    moved_pin = choice.moved_pin,
                    is_trial = guard.is_trial(),
                    "route"
                );
                Ok((choice, input, guard, can_cool))
            }
            Err(no_agent) => {
                tracing::debug!(reason = %no_agent.reason, "route: no agent");
                Err(match no_agent.cause {
                    NoAgentCause::UnsupportedMedia => (
                        StatusCode::BAD_REQUEST,
                        Json(OpenAiErrorResponse::new(
                            no_agent.reason,
                            "invalid_request_error",
                            None,
                            Some("unsupported_content".to_string()),
                        )),
                    ),
                    NoAgentCause::Unavailable => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(OpenAiErrorResponse::new(
                            no_agent.reason,
                            "server_error",
                            None,
                            Some("no_agent_available".to_string()),
                        )),
                    ),
                })
            }
        }
    }

    fn resolve_workspace_dirs(&mut self, req: &TurnRequest) -> Result<Vec<PathBuf>, ConversationError> {
        if !req.profile.workspace_dirs.is_empty() {
            Ok(req.profile.workspace_dirs.clone())
        } else {
            match req.profile.default_workspace {
                DefaultWorkspace::Gateway => {
                    let cwd = std::env::current_dir().map_err(|e| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(OpenAiErrorResponse::new(
                                format!("cannot read current dir: {e}"),
                                "server_error",
                                None,
                                None,
                            )),
                        )
                    })?;
                    let resolved =
                        crate::workspace::resolve_path(&cwd, crate::workspace::Existence::MustExist)
                            .map_err(|e| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(OpenAiErrorResponse::new(
                                        format!("cannot canonicalise gateway cwd: {e}"),
                                        "server_error",
                                        None,
                                        None,
                                    )),
                                )
                            })?;
                    Ok(vec![resolved])
                }
                DefaultWorkspace::Empty => {
                    let path_id = keying::path_id(&self.key);
                    let work_dir = self.data_dir.join("work").join(path_id);
                    let _ = std::fs::create_dir_all(&work_dir);
                    let resolved =
                        crate::workspace::resolve_path(&work_dir, crate::workspace::Existence::MustExist)
                            .unwrap_or_else(|_| work_dir.clone());
                    self.created_work_dir = Some(work_dir);
                    Ok(vec![resolved])
                }
            }
        }
    }
}

enum TurnResult {
    Streaming(u64),
    NonStreaming(ChatCompletionResponse, u64),
    Cancelled,
    /// A retry replaced the turn.
    Superseded,
    DeadlineExceeded,
    /// The agent failed before the client saw any content; nothing was written to the stream
    /// yet. `run_turn` escalates it or turns it into the client's error.
    Escalate(String),
}

/// Why a running turn must stop.
#[derive(Clone, Copy)]
enum Abort {
    Deadline,
    /// A retry of the same history replaced this turn.
    Superseded,
    /// The client went away.
    ClientGone,
}

/// Everything that can stop a turn, from its arrival to its last byte.
struct Aborts {
    deadline: Pin<Box<tokio::time::Sleep>>,
    turn_cancel_rx: oneshot::Receiver<()>,
    client_cancel_rx: oneshot::Receiver<()>,
    stream_cancel_rx: oneshot::Receiver<()>,
    is_streaming: bool,
}

impl Aborts {
    /// Cancel-safe; resolves once, after which the caller returns.
    async fn wait(&mut self) -> Abort {
        tokio::select! {
            biased;
            _ = &mut self.deadline => Abort::Deadline,
            _ = &mut self.turn_cancel_rx => Abort::Superseded,
            _ = &mut self.client_cancel_rx, if !self.is_streaming => Abort::ClientGone,
            _ = &mut self.stream_cancel_rx, if self.is_streaming => Abort::ClientGone,
        }
    }
}

/// What a turn's task owns.
struct TurnTask {
    supervisor: Supervisor,
    branch_idx: usize,
    plan: StartPlan,
    reply: Reply,
    cancel_rx: oneshot::Receiver<()>,
    stream_cancel_rx: oneshot::Receiver<()>,
    arrived: Instant,
    turn_cancel_rx: oneshot::Receiver<()>,
    done_tx: mpsc::Sender<BranchDone>,
    trace: TurnTrace,
}

/// A turn, from acquire to the last byte, then its report to the actor.
async fn run_turn_task(task: TurnTask) {
    let TurnTask {
        supervisor,
        branch_idx,
        mut plan,
        reply,
        cancel_rx,
        stream_cancel_rx,
        arrived,
        turn_cancel_rx,
        done_tx,
        mut trace,
    } = task;

    let out = match &reply {
        Reply::Stream(out) => out.clone(),
        Reply::Once(_) => StreamOut::sink(),
    };
    let aborts = Aborts {
        deadline: Box::pin(tokio::time::sleep_until(
            arrived + Duration::from_secs(plan.deadline_secs),
        )),
        turn_cancel_rx,
        client_cancel_rx: cancel_rx,
        stream_cancel_rx,
        is_streaming: plan.is_streaming,
    };

    let run = run_turn(&supervisor, &mut plan, &mut trace, out, aborts).await;
    // Every turn that was started ends here, whatever stopped it: this is where its record is sent.
    trace.send_result(&run.result);

    let outcome = match reply {
        Reply::Stream(_) => match run.result {
            Ok(TurnResult::Streaming(generation)) => Outcome::Delivered(generation),
            Ok(TurnResult::NonStreaming(_, generation)) => Outcome::Delivered(generation),
            Ok(TurnResult::Cancelled | TurnResult::Superseded | TurnResult::DeadlineExceeded) => {
                Outcome::Cancelled
            }
            Ok(TurnResult::Escalate(_)) | Err(_) => Outcome::Failed,
        },
        Reply::Once(response_tx) => match run.result {
            Ok(TurnResult::NonStreaming(resp, generation)) => {
                let _ = response_tx.send(Ok(TurnOutput::NonStreaming(resp)));
                Outcome::Delivered(generation)
            }
            Ok(TurnResult::Streaming(generation)) => {
                let _ = response_tx.send(Err(OpenAiErrorResponse::internal_error(
                    "turn produced a stream for a non-streaming request",
                )));
                Outcome::Delivered(generation)
            }
            Ok(TurnResult::Cancelled) => {
                let _ = response_tx.send(Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(OpenAiErrorResponse::new(
                        "request cancelled",
                        "server_error",
                        None,
                        None,
                    )),
                )));
                Outcome::Cancelled
            }
            Ok(TurnResult::Superseded) => {
                let _ = response_tx.send(Err(superseded_error("request superseded by a retry")));
                Outcome::Cancelled
            }
            Ok(TurnResult::DeadlineExceeded) => {
                let _ = response_tx.send(Err((
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(OpenAiErrorResponse::new(
                        "request deadline exceeded",
                        "server_error",
                        None,
                        Some("deadline_exceeded".to_string()),
                    )),
                )));
                Outcome::Cancelled
            }
            Ok(TurnResult::Escalate(message)) => {
                // `run_turn` turns this into an error; it cannot reach here.
                let _ = response_tx.send(Err(OpenAiErrorResponse::internal_error(message)));
                Outcome::Failed
            }
            Err(e) => {
                let _ = response_tx.send(Err(e));
                Outcome::Failed
            }
        },
    };

    let StartPlan {
        binding,
        kind,
        client_tools,
        messages,
        ..
    } = plan;
    let _ = done_tx
        .send(BranchDone {
            branch_idx,
            outcome,
            messages,
            binding,
            client_tools,
            kind,
            acquired: run.acquired,
        })
        .await;
}

struct TurnRun {
    result: Result<TurnResult, ConversationError>,
    acquired: bool,
    /// The agent could not be started (nothing was written to the stream for it yet).
    start_failed: bool,
}

/// A failed acquire; `start_failure` is set when it was a failed start (which can escalate).
struct AcquireFail {
    err: ConversationError,
    start_failure: Option<&'static str>,
}

impl From<SupervisorError> for AcquireFail {
    fn from(e: SupervisorError) -> Self {
        let start_failure = match &e {
            SupervisorError::StartTimeout => Some(failure_code(Failure::StartTimeout)),
            SupervisorError::StartFailed(text) => Some(failure_code(Failure::StartFailed(text))),
            _ => None,
        };
        AcquireFail {
            err: acquire_error(e),
            start_failure,
        }
    }
}

fn acquire_error(e: SupervisorError) -> ConversationError {
    match e {
        SupervisorError::NoAgentSlot => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(OpenAiErrorResponse::new(
                "No agent slot available",
                "server_error",
                None,
                Some("no_agent_slot".to_string()),
            )),
        ),
        e => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(OpenAiErrorResponse::new(
                format!("supervisor error: {e}"),
                "server_error",
                None,
                None,
            )),
        ),
    }
}

/// Write a failed turn's error into its stream (a non-streaming request is answered by the caller).
fn stream_error(out: &StreamOut, is_streaming: bool, err: &ConversationError) {
    if is_streaming {
        let code = err.1.0.error.code.clone().unwrap_or_else(|| "error".to_string());
        out.spawn_error_and_done(&code, &err.1.0.error.message);
    }
}

/// Acquire the lease and decide delta vs rebuild. If the lease is not fresh and the turn is not a
/// delta, the first lease is dropped before the clean re-acquire, so it cannot wait on itself.
async fn acquire_for_turn(
    supervisor: &Supervisor,
    binding: &Binding,
    kind: &AgentKind,
    inputs: AcquireInputs,
) -> Result<(Lease, bool), AcquireFail> {
    let lease = supervisor
        .acquire(binding, kind.clone(), inputs.need_clean)
        .await?;

    let is_delta = !inputs.need_clean
        && !lease.fresh
        && inputs.last_generation == Some(lease.generation)
        && !inputs.dirty
        && !inputs.is_rewritten
        && !inputs.is_new_branch
        && inputs.delivered_len > 0;

    // F6 (B6): If not delta and not fresh lease, re-acquire with need_clean
    if !is_delta && !lease.fresh {
        drop(lease);
        let lease = supervisor.acquire(binding, kind.clone(), true).await?;
        return Ok((lease, false));
    }
    Ok((lease, is_delta))
}

/// Cancel the agent and hand the lease to the drain (the session stays Draining until the send
/// ends or the grace runs out).
fn cancel_and_drain(lease: Lease, adapter: Arc<dyn Adapter>, handle: SessionHandle, drain: Drain) {
    tokio::spawn(async move {
        let _ = adapter.cancel(&handle).await;
    });
    lease.into_drain(drain);
}

/// Stop a turn. `running` is set while the agent is still sending: it is cancelled and the lease
/// drains. Otherwise the lease is simply released.
fn abort_turn(
    abort: Abort,
    out: &StreamOut,
    is_streaming: bool,
    lease: Lease,
    running: Option<(Arc<dyn Adapter>, SessionHandle, Drain)>,
) -> TurnResult {
    match running {
        Some((adapter, handle, drain)) => cancel_and_drain(lease, adapter, handle, drain),
        None => drop(lease),
    }
    abort_result(abort, out, is_streaming)
}

fn abort_result(abort: Abort, out: &StreamOut, is_streaming: bool) -> TurnResult {
    match abort {
        Abort::Deadline => {
            if is_streaming {
                out.spawn_error_and_done("deadline_exceeded", "request deadline exceeded");
            }
            TurnResult::DeadlineExceeded
        }
        Abort::Superseded => {
            if is_streaming {
                out.spawn_error_and_done("superseded", "request superseded by a retry");
            }
            TurnResult::Superseded
        }
        Abort::ClientGone => TurnResult::Cancelled,
    }
}

const MAX_ATTEMPT_STREAM_BYTES: usize = MAX_ATTEMPT_RECORD_BYTES;
const MAX_TOOL_ACTIVITY_ITEMS: usize = 256;
const MAX_TOOL_ACTIVITY_BYTES: usize = 64 * 1024;

struct AttemptSent {
    agent: String,
    is_delta: bool,
    tool_policy: String,
    system_prompt: Option<String>,
    protocol_prompt: String,
    prompt: String,
    images: Vec<Value>,
    files: Vec<Value>,
    repair_prompt: Option<String>,
}

/// Record a `skipped` attempt when `HealthCache` excludes an agent candidate.
fn record_skipped_agent(capture: &TurnCapture, n: u32, kind: &AgentKind, model: &str) {
    if !capture.traffic.is_upstream_enabled() {
        return;
    }
    let secrets = capture.secrets.snapshot();
    capture.traffic.record_attempt(AttemptRecord {
        kind: "attempt".to_string(),
        id: new_attempt_id(),
        parent: capture.parent_id.clone(),
        ts: capture.traffic.now_rfc3339(),
        n,
        target: AttemptTarget {
            tier: "agent".to_string(),
            name: kind.to_string(),
            model: Some(redact_and_cap_label(model, &secrets, MODEL_TOO_LONG)),
        },
        status: "skipped".to_string(),
        failure: Some("unhealthy".to_string()),
        message: Some("agent marked unhealthy in health cache".to_string()),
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

/// Record a `skipped` attempt when an agent candidate is cooling down.
fn record_skipped_agent_cooling(capture: &TurnCapture, n: u32, kind: &AgentKind, code: &str, model: &str) {
    if !capture.traffic.is_upstream_enabled() {
        return;
    }
    let secrets = capture.secrets.snapshot();
    capture.traffic.record_attempt(AttemptRecord {
        kind: "attempt".to_string(),
        id: new_attempt_id(),
        parent: capture.parent_id.clone(),
        ts: capture.traffic.now_rfc3339(),
        n,
        target: AttemptTarget {
            tier: "agent".to_string(),
            name: kind.to_string(),
            model: Some(redact_and_cap_label(model, &secrets, MODEL_TOO_LONG)),
        },
        status: "skipped".to_string(),
        failure: Some("cooling".to_string()),
        message: Some(format!("agent cooling down ({code})")),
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

/// Drop-safe recorder for one upstream agent attempt.
///
/// Registers in [`LiveAttempts`] while running, bounds streamed text in memory, redacts assembled
/// text before queuing, and guarantees a record is queued even on early return or panic.
struct AttemptGuard {
    traffic: TrafficLog,
    secrets: SecretVault,
    parent_id: Option<String>,
    n: u32,
    kind: AgentKind,
    model: String,
    started: Instant,
    first_byte: Option<Duration>,
    live_guard: Option<LiveAttemptGuard>,
    status: Option<&'static str>,
    failure: Option<String>,
    message: Option<String>,
    took_over_by: Option<String>,
    sent: Option<AttemptSent>,
    text_buf: String,
    tool_activity: Vec<String>,
    tool_activity_bytes: usize,
    tool_calls: Vec<Value>,
    agent_error: Option<String>,
    repair_text: Option<String>,
    repair_error: Option<String>,
    usage: Option<TrafficUsage>,
    finish_reason: Option<String>,
    truncated: bool,
    refusal_line: bool,
    armed: bool,
}

impl AttemptGuard {
    fn start(capture: &TurnCapture, n: u32, kind: &AgentKind, model: &str) -> Self {
        let name = kind.to_string();
        let live_guard = capture.live_attempts.as_ref().map(|live| {
            live.begin(
                capture.parent_id.clone(),
                n,
                "agent",
                &name,
                Some(model.to_string()),
            )
        });
        Self {
            traffic: capture.traffic.clone(),
            secrets: capture.secrets.clone(),
            parent_id: capture.parent_id.clone(),
            n,
            kind: kind.clone(),
            model: model.to_string(),
            started: Instant::now(),
            first_byte: None,
            live_guard,
            status: None,
            failure: None,
            message: None,
            took_over_by: None,
            sent: None,
            text_buf: String::new(),
            tool_activity: Vec::new(),
            tool_activity_bytes: 0,
            tool_calls: Vec::new(),
            agent_error: None,
            repair_text: None,
            repair_error: None,
            usage: None,
            finish_reason: None,
            truncated: false,
            refusal_line: false,
            armed: true,
        }
    }

    fn stop_live(&mut self) {
        self.live_guard = None;
    }

    fn set_took_over_by(&mut self, next: &AgentKind) {
        self.took_over_by = Some(next.to_string());
    }

    #[allow(clippy::too_many_arguments)]
    fn record_sent(
        &mut self,
        policy: PolicyLevel,
        is_delta: bool,
        client_system: &str,
        protocol_prompt: &str,
        prompt: &str,
        images: &[TurnImage],
        files: &[TurnFile],
    ) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        let sys_ph = (!client_system.is_empty()).then(|| system_prompt_placeholder(client_system));
        let proto_ph = protocol_prompt_placeholder(protocol_prompt);
        let safe_prompt = replace_folded_system_prompt(prompt, client_system);
        let image_phs = images
            .iter()
            .map(|img| raw_base64_placeholder(&img.mime_type, &img.data))
            .collect();
        let file_phs = files
            .iter()
            .map(|f| raw_base64_placeholder(&f.mime_type, &f.data))
            .collect();
        self.sent = Some(AttemptSent {
            agent: self.kind.to_string(),
            is_delta,
            tool_policy: policy.as_str().to_string(),
            system_prompt: sys_ph,
            protocol_prompt: proto_ph,
            prompt: safe_prompt,
            images: image_phs,
            files: file_phs,
            repair_prompt: None,
        });
    }

    fn push_text(&mut self, delta: &str) {
        if !delta.is_empty() && self.first_byte.is_none() {
            self.first_byte = Some(self.started.elapsed());
        }
        if let Some(ref g) = self.live_guard {
            g.add_bytes(delta.len());
        }
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        push_bounded_stream_text(&mut self.text_buf, delta, &mut self.truncated);
    }

    fn push_tool_activity(&mut self, act: &str) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        if self.tool_activity.len() >= MAX_TOOL_ACTIVITY_ITEMS
            || self.tool_activity_bytes.saturating_add(act.len()) > MAX_TOOL_ACTIVITY_BYTES
        {
            self.truncated = true;
            return;
        }
        self.tool_activity_bytes += act.len();
        self.tool_activity.push(act.to_string());
    }

    fn set_usage(&mut self, prompt_tokens: u64, completion_tokens: u64) {
        self.usage = Some(TrafficUsage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens.saturating_add(completion_tokens),
        });
    }

    fn set_agent_error(&mut self, err: &str) {
        self.agent_error = Some(err.to_string());
    }

    fn set_repair_prompt(&mut self, prompt: &str) {
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        if let Some(ref mut sent) = self.sent {
            sent.repair_prompt = Some(prompt.to_string());
        }
        self.repair_text = Some(String::new());
    }

    fn push_repair_text(&mut self, delta: &str) {
        if let Some(ref g) = self.live_guard {
            g.add_bytes(delta.len());
        }
        if !self.traffic.is_upstream_enabled() {
            return;
        }
        let buf = self.repair_text.get_or_insert_with(String::new);
        push_bounded_stream_text(buf, delta, &mut self.truncated);
    }

    fn set_repair_error(&mut self, err: &str) {
        self.repair_error = Some(err.to_string());
    }

    fn mark_ok(
        &mut self,
        finish_reason: &str,
        tool_calls: &[crate::api::sse::ToolCallInput],
        refusal_line: bool,
    ) {
        self.status = Some("ok");
        self.finish_reason = Some(finish_reason.to_string());
        self.refusal_line = refusal_line;
        if self.traffic.is_upstream_enabled() {
            self.tool_calls = tool_calls
                .iter()
                .map(|tc| {
                    serde_json::json!({
                        "id": tc.id,
                        "name": tc.name,
                        "arguments": tc.arguments,
                    })
                })
                .collect();
        }
    }

    fn mark_failed(&mut self, code: &str, msg: &str) {
        self.status = Some("failed");
        self.failure = Some(code.to_string());
        self.message = Some(msg.to_string());
        if self.sent.is_some() && self.agent_error.is_none() {
            self.agent_error = Some(msg.to_string());
        }
    }

    fn mark_aborted(&mut self, abort: Abort) {
        match abort {
            Abort::Deadline => {
                self.status = Some("failed");
                self.failure = Some("deadline_exceeded".to_string());
                self.message = Some("request deadline exceeded".to_string());
            }
            Abort::Superseded => {
                self.status = Some("cancelled");
                self.message = Some("superseded by retry".to_string());
            }
            Abort::ClientGone => {
                self.status = Some("cancelled");
                self.message = Some("client disconnected".to_string());
            }
        }
    }

    fn finish(mut self) {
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
            let model = Some(redact_and_cap_label(&self.model, &secrets, MODEL_TOO_LONG));
            let message = self
                .message
                .take()
                .map(|m| redact_and_truncate(&m, &secrets, crate::traffic::redact::MAX_LABEL_BYTES));

            let sent_val = self.sent.take().map(|s| {
                let mut obj = serde_json::Map::new();
                obj.insert("agent".to_string(), Value::String(s.agent));
                obj.insert("is_delta".to_string(), Value::Bool(s.is_delta));
                obj.insert("tool_policy".to_string(), Value::String(s.tool_policy));
                obj.insert(
                    "system_prompt".to_string(),
                    s.system_prompt.map_or(Value::Null, Value::String),
                );
                obj.insert("protocol_prompt".to_string(), Value::String(s.protocol_prompt));
                obj.insert(
                    "prompt".to_string(),
                    Value::String(redact_str(&s.prompt, &secrets)),
                );
                obj.insert("images".to_string(), Value::Array(s.images));
                obj.insert("files".to_string(), Value::Array(s.files));
                if let Some(rp) = s.repair_prompt {
                    obj.insert(
                        "repair_prompt".to_string(),
                        Value::String(redact_str(&rp, &secrets)),
                    );
                }
                Value::Object(obj)
            });

            let received_val = sent_val.as_ref().map(|_| {
                let mut obj = serde_json::Map::new();
                obj.insert(
                    "text".to_string(),
                    Value::String(redact_str(&self.text_buf, &secrets)),
                );
                let activity: Vec<Value> = self
                    .tool_activity
                    .iter()
                    .map(|a| Value::String(redact_str(a, &secrets)))
                    .collect();
                obj.insert("tool_activity".to_string(), Value::Array(activity));
                let mut tcs = Value::Array(std::mem::take(&mut self.tool_calls));
                redact_value(&mut tcs, &secrets);
                obj.insert("tool_calls".to_string(), tcs);
                obj.insert(
                    "error".to_string(),
                    self.agent_error
                        .as_deref()
                        .map_or(Value::Null, |e| Value::String(redact_str(e, &secrets))),
                );
                if let Some(rt) = self.repair_text.as_deref() {
                    obj.insert("repair_text".to_string(), Value::String(redact_str(rt, &secrets)));
                }
                if let Some(re) = self.repair_error.as_deref() {
                    obj.insert(
                        "repair_error".to_string(),
                        Value::String(redact_str(re, &secrets)),
                    );
                }
                Value::Object(obj)
            });

            let rec = AttemptRecord {
                kind: "attempt".to_string(),
                id: new_attempt_id(),
                parent: self.parent_id.clone(),
                ts: traffic.now_rfc3339(),
                n: self.n,
                target: AttemptTarget {
                    tier: "agent".to_string(),
                    name: self.kind.to_string(),
                    model,
                },
                status: self.status.unwrap_or("cancelled").to_string(),
                failure: self.failure.take(),
                message,
                took_over_by: self.took_over_by.take(),
                first_byte_ms,
                duration_ms,
                sent: sent_val,
                received: received_val,
                usage: self.usage,
                finish_reason: self.finish_reason.take(),
                truncated: self.truncated,
                refusal_line: self.refusal_line,
                effort: None,
                effort_from: None,
                effort_asked: None,
                effort_in_id: None,
            };
            traffic.record_attempt(rec);
        }));
        if res.is_err() {
            traffic.note_drop("attempt capture panic");
        }
    }
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        self.flush();
    }
}

fn push_bounded_stream_text(buf: &mut String, piece: &str, truncated: &mut bool) {
    let mut used = buf.len();
    push_bounded_str(buf, piece, &mut used, MAX_ATTEMPT_STREAM_BYTES, truncated);
}

/// Run a turn; if the agent fails before the client saw any content, try the next agent once
/// (decision 3). Escalation is a failed start, or an agent error (`Err` from `send` or an
/// `AgentEvent::Error`), before the first content chunk of a stream or before a non-streaming
/// response is written. Never for an override, a full cap, a cancel, a deadline or a client error,
/// and never twice. The failed kind is marked unhealthy, the retry gets a fresh lease (the history
/// is rebuilt), and the pin moves with it.
fn mark_cooling_view(input: &mut RouteInput, kind: &AgentKind, cd: CooldownInfo) {
    for view in &mut input.agents {
        if &view.kind == kind {
            view.healthy = false;
            view.cooldown = Some(cd.clone());
        }
    }
}

/// Single routing-and-entry loop shared by normal routing and escalation.
///
/// Every path into an agent (ready, trial, all-cooling fallback, bypass/override) goes through
/// [`HealthCache::enter_agent`] and returns a [`TrialGuard`] carrying the attempt's sequence token
/// and (when entering a cooldown entry) tracking its in-flight count.
fn pick_and_enter_agent(
    health: &HealthCache,
    input: &mut RouteInput,
    can_cool: bool,
    is_override: bool,
) -> Result<(router::RouteChoice, TrialGuard), router::NoAgent> {
    let max_attempts = input.allowed.len() * 2 + 1;
    for attempt in 0..max_attempts {
        let choice = router::route(input, &DefaultDecider)?;
        if !can_cool || is_override {
            let EntryResult::Entered(guard) = health.enter_agent(&choice.kind, EntryMode::Bypass) else {
                unreachable!("EntryMode::Bypass always enters");
            };
            return Ok((choice, guard));
        }
        let prev_cd = input
            .agents
            .iter()
            .find(|v| v.kind == choice.kind)
            .and_then(|v| v.cooldown.as_ref());
        let chosen_cooling = prev_cd.is_some();
        let prev_in_flight = prev_cd.is_some_and(|cd| cd.trial_in_flight);
        let last_attempt = attempt + 1 == max_attempts;
        if last_attempt || (chosen_cooling && prev_in_flight) {
            let EntryResult::Entered(guard) = health.enter_agent(&choice.kind, EntryMode::AllowCooling)
            else {
                unreachable!("EntryMode::AllowCooling always enters");
            };
            return Ok((choice, guard));
        }
        let mode = if chosen_cooling {
            EntryMode::AllowCoolingIfIdle
        } else {
            EntryMode::ClaimIfDue
        };
        match health.enter_agent(&choice.kind, mode) {
            EntryResult::Entered(guard) => return Ok((choice, guard)),
            EntryResult::Cooling(cd) => mark_cooling_view(input, &choice.kind, cd),
        }
    }
    unreachable!("max_attempts guarantees termination via Entered or router::route Err")
}

/// Run a turn on the planned agent; if it fails before anything is written to the client, try
/// the next agent the router picks once.
async fn run_turn(
    supervisor: &Supervisor,
    plan: &mut StartPlan,
    trace: &mut TurnTrace,
    out: StreamOut,
    mut aborts: Aborts,
) -> TurnRun {
    let set_agent_slot = |slot: &Option<Arc<Mutex<Option<String>>>>, kind: &AgentKind| {
        if let Some(s) = slot {
            *s.lock().unwrap_or_else(|e| e.into_inner()) = Some(format!("agent/{kind}"));
        }
    };
    set_agent_slot(&plan.capture.agent_slot, &plan.kind);
    let is_streaming = plan.is_streaming;
    let mut trial_guard = plan.trial_guard.take();
    let attempt1_seq = plan.attempt_seq;
    let mut attempt1 = AttemptGuard::start(&plan.capture, plan.start_n, &plan.kind, &plan.model);
    let first = run_turn_once(
        supervisor,
        plan,
        trace,
        &mut attempt1,
        out.clone(),
        &mut aborts,
        attempt1_seq,
    )
    .await;
    attempt1.stop_live();
    if first.start_failed {
        plan.route.mark_failed_seq(
            &plan.kind,
            trace.attempt_failure.unwrap_or("start_failed"),
            attempt1_seq,
        );
    }

    let failure = match (&first.result, first.start_failed) {
        (Ok(TurnResult::Escalate(message)), _) => Some(message.clone()),
        (Err(_), true) => Some(String::new()),
        _ => None,
    };
    let Some(first_message) = failure else {
        if matches!(
            first.result,
            Ok(TurnResult::Streaming(_) | TurnResult::NonStreaming(..))
        ) && plan.route.can_cool
            && let Some(guard) = trial_guard.take()
        {
            guard.finish_success();
        }
        drop(trial_guard);
        // An agent that failed after the client saw content is a failed attempt too.
        trace.report_failure(&plan.kind, None);
        attempt1.finish();
        return first;
    };
    drop(trial_guard);

    // Where could it go instead? Exclude the agent that just failed (and `fake`, since overrides
    // never escalate), refresh every remaining candidate atomically, and run the shared entry loop.
    let next = Some(&plan.route).filter(|ctx| ctx.escalates).and_then(|ctx| {
        let mut input = ctx.input.clone();
        input.allowed.retain(|k| k != &plan.kind && *k != AgentKind::Fake);
        if input.allowed.is_empty() {
            return None;
        }
        if ctx.can_cool {
            for view in &mut input.agents {
                let (healthy, cooldown) = ctx.health.health_and_cooldown(&view.kind);
                view.healthy = healthy;
                view.cooldown = cooldown;
            }
        }
        input.override_kind = None;
        input.pin = None;
        pick_and_enter_agent(&ctx.health, &mut input, ctx.can_cool, false).ok()
    });

    let Some((choice, second_trial)) = next else {
        trace.report_failure(&plan.kind, None);
        attempt1.finish();
        return finish_without_fallback(first, first_message, &out, is_streaming);
    };
    let attempt2_seq = second_trial.seq();

    trace.report_failure(&plan.kind, Some(&choice.kind));
    trace.escalate_to(&choice.kind);
    attempt1.set_took_over_by(&choice.kind);
    attempt1.finish();

    plan.kind = choice.kind;
    plan.acquire.need_clean = true;
    set_agent_slot(&plan.capture.agent_slot, &plan.kind);
    let mut attempt2 = AttemptGuard::start(&plan.capture, plan.start_n + 1, &plan.kind, &plan.model);
    let second = run_turn_once(
        supervisor,
        plan,
        trace,
        &mut attempt2,
        out.clone(),
        &mut aborts,
        attempt2_seq,
    )
    .await;
    attempt2.finish();
    if second.start_failed {
        plan.route.mark_failed_seq(
            &plan.kind,
            trace.attempt_failure.unwrap_or("start_failed"),
            attempt2_seq,
        );
        drop(second_trial);
    } else if matches!(
        second.result,
        Ok(TurnResult::Streaming(_) | TurnResult::NonStreaming(..))
    ) && plan.route.can_cool
    {
        second_trial.finish_success();
    } else {
        drop(second_trial);
    }
    trace.report_failure(&plan.kind, None);
    let message = match &second.result {
        Ok(TurnResult::Escalate(m)) => Some(m.clone()),
        _ => None,
    };
    // The second failure is the client's error.
    if message.is_some() || second.start_failed {
        finish_without_fallback(second, message.unwrap_or_default(), &out, is_streaming)
    } else {
        second
    }
}

/// The turn failed and no other agent will take it: write the error as it would have been.
fn finish_without_fallback(run: TurnRun, message: String, out: &StreamOut, is_streaming: bool) -> TurnRun {
    match run.result {
        Ok(TurnResult::Escalate(_)) => TurnRun {
            result: fail_turn(
                out,
                is_streaming,
                "agent_error",
                &message,
                OpenAiErrorResponse::internal_error(format!("agent turn error: {message}")),
            ),
            acquired: run.acquired,
            start_failed: false,
        },
        Err(err) if run.start_failed => {
            stream_error(out, is_streaming, &err);
            TurnRun {
                result: Err(err),
                acquired: run.acquired,
                start_failed: false,
            }
        }
        other => TurnRun {
            result: other,
            acquired: run.acquired,
            start_failed: false,
        },
    }
}

async fn run_turn_once(
    supervisor: &Supervisor,
    plan: &StartPlan,
    trace: &mut TurnTrace,
    attempt: &mut AttemptGuard,
    out: StreamOut,
    aborts: &mut Aborts,
    attempt_seq: u64,
) -> TurnRun {
    let is_streaming = plan.is_streaming;

    // A turn that was stopped while it waited in the queue never acquires anything.
    if let Some(abort) = aborts.wait().now_or_never() {
        attempt.mark_aborted(abort);
        return TurnRun {
            result: Ok(abort_result(abort, &out, is_streaming)),
            acquired: false,
            start_failed: false,
        };
    }

    // The acquire runs in a task of its own, so stopping this turn mid-wait cannot leave the
    // supervisor half way through a session start.
    let (acquire_tx, mut acquire_rx) = oneshot::channel();
    {
        let supervisor = supervisor.clone();
        let binding = plan.binding.clone();
        let kind = plan.kind.clone();
        let inputs = plan.acquire;
        tokio::spawn(async move {
            let res = acquire_for_turn(&supervisor, &binding, &kind, inputs).await;
            let _ = acquire_tx.send(res);
        });
    }
    let (lease, is_delta) = tokio::select! {
        biased;
        abort = aborts.wait() => {
            // Whatever the acquire yields is released the moment it arrives.
            tokio::spawn(async move {
                if let Ok(Ok((lease, _))) = acquire_rx.await {
                    drop(lease);
                }
            });
            attempt.mark_aborted(abort);
            return TurnRun { result: Ok(abort_result(abort, &out, is_streaming)), acquired: false, start_failed: false };
        }
        res = &mut acquire_rx => match res {
            Ok(Ok(got)) => got,
            Ok(Err(fail)) => {
                // A failed start may still escalate, so it is written only if nothing takes over.
                let start_failed = fail.start_failure.is_some();
                if !start_failed {
                    stream_error(&out, is_streaming, &fail.err);
                }
                trace.attempt_failure = fail.start_failure;
                let failure_name = fail
                    .start_failure
                    .or(fail.err.1.0.error.code.as_deref())
                    .unwrap_or("start_failed");
                attempt.mark_failed(failure_name, &fail.err.1.0.error.message);
                return TurnRun { result: Err(fail.err), acquired: false, start_failed };
            }
            Err(_) => {
                let err = OpenAiErrorResponse::internal_error("acquire task failed");
                stream_error(&out, is_streaming, &err);
                attempt.mark_failed("other", "acquire task failed");
                return TurnRun { result: Err(err), acquired: false, start_failed: false };
            }
        },
    };

    trace.agent = Some(plan.kind.to_string());
    trace.generation = Some(lease.generation);
    trace.history = Some(if is_delta { "delta" } else { "rebuilt" });

    let prompt = if is_delta {
        let tools_changed = if plan.last_client_tools.as_ref() != Some(&plan.client_tools) {
            Some(&plan.client_tools)
        } else {
            None
        };
        render_delta(&plan.messages, plan.acquire.delivered_len, tools_changed)
    } else {
        let caps = supervisor.get_capabilities(&plan.kind);
        let budget = budget_tokens(caps.context_tokens as u64);
        handoff::rebuild(&plan.messages, &plan.client_tools, budget)
            .text()
            .to_string()
    };
    let images = if is_delta && !plan.images_are_fresh {
        Vec::new()
    } else {
        plan.images.clone()
    };
    let files = if is_delta && !plan.images_are_fresh {
        Vec::new()
    } else {
        plan.files.clone()
    };

    if attempt.traffic.is_upstream_enabled() {
        let confines = supervisor
            .get_adapter(&plan.kind)
            .map(|a| a.confines_paths())
            .unwrap_or(false);
        let proto_prompt = crate::supervisor::session_protocol_prompt(
            &plan.kind,
            plan.binding.policy,
            confines,
            &plan.binding.dirs,
        );
        let client_system = crate::handoff::system_text(&plan.messages);
        attempt.record_sent(
            plan.binding.policy,
            is_delta,
            &client_system,
            &proto_prompt,
            &prompt,
            &images,
            &files,
        );
    }

    let result = run_turn_execution(ExecParams {
        supervisor: supervisor.clone(),
        binding: plan.binding.clone(),
        lease,
        kind: plan.kind.clone(),
        prompt,
        is_delta,
        images,
        files,
        client_tools: plan.client_tools.clone(),
        model: plan.model.clone(),
        is_streaming,
        include_usage: plan.include_usage,
        out,
        aborts,
        health_on_error: plan.route.health_for_errors(),
        attempt_seq,
        trace,
        attempt,
    })
    .await;
    TurnRun {
        result,
        acquired: true,
        start_failed: false,
    }
}

struct ExecParams<'a> {
    supervisor: Supervisor,
    binding: Binding,
    lease: Lease,
    kind: AgentKind,
    prompt: String,
    is_delta: bool,
    images: Vec<TurnImage>,
    files: Vec<TurnFile>,
    client_tools: ClientTools,
    model: String,
    is_streaming: bool,
    include_usage: bool,
    out: StreamOut,
    aborts: &'a mut Aborts,
    /// Where an agent error marks `kind` unhealthy (`None`: not applicable).
    health_on_error: Option<Arc<HealthCache>>,
    /// Monotonic sequence token (from `HealthCache`) when this attempt entered its agent.
    attempt_seq: u64,
    trace: &'a mut TurnTrace,
    attempt: &'a mut AttemptGuard,
}

/// A 400 for content the gateway cannot deliver.
fn unsupported_content(message: impl Into<String>) -> ConversationError {
    (
        StatusCode::BAD_REQUEST,
        Json(OpenAiErrorResponse::new(
            message,
            "invalid_request_error",
            None,
            Some("unsupported_content".to_string()),
        )),
    )
}

/// Decode `data:<mime>;base64,<payload>`: the MIME type and the base64 payload (kept as base64,
/// which is what an ACP `image` block carries). `None` for anything else.
fn parse_image_data_url(url: &str) -> Option<TurnImage> {
    let rest = url.trim().get(..)?;
    let head = rest.get(..5)?;
    if !head.eq_ignore_ascii_case("data:") {
        return None;
    }
    let (meta, payload) = rest[5..].split_once(',')?;
    let mut params = meta.split(';');
    let mime = params.next()?.trim().to_ascii_lowercase();
    if !mime.starts_with("image/") || mime.len() <= "image/".len() {
        return None;
    }
    if !params.any(|p| p.trim().eq_ignore_ascii_case("base64")) {
        return None;
    }
    let data: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    let valid = !data.is_empty()
        && data
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '-' | '_'));
    valid.then_some(TurnImage {
        mime_type: mime,
        data,
    })
}

/// The images of the newest user message, decoded. A remote `http(s)` URL (or anything that is
/// not a base64 `data:` image) is a 400: the gateway doesn't fetch URLs. Older messages' images
/// are `[image]` placeholders in a rebuilt history and are not looked at.
fn newest_user_images(messages: &[Value]) -> Result<Vec<TurnImage>, ConversationError> {
    let newest = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"));
    let mut images = Vec::new();
    let Some(Value::Array(parts)) = newest.and_then(|m| m.get("content")) else {
        return Ok(images);
    };
    for part in parts {
        if part.get("type").and_then(Value::as_str) != Some("image_url") {
            continue;
        }
        let url = match part.get("image_url") {
            Some(Value::String(s)) => Some(s.as_str()),
            Some(obj) => obj.get("url").and_then(Value::as_str),
            None => None,
        };
        match url.and_then(parse_image_data_url) {
            Some(image) => images.push(image),
            None => {
                return Err(unsupported_content(
                    "An image must be a base64 data: URL (data:image/png;base64,...). The gateway does not fetch http(s) image URLs.",
                ));
            }
        }
    }
    Ok(images)
}

/// Decode a base64 `data:application/pdf` URL into a document.
fn parse_pdf_data_url(url: &str) -> Option<TurnFile> {
    let rest = url.trim();
    if !rest.get(..5)?.eq_ignore_ascii_case("data:") {
        return None;
    }
    let (meta, payload) = rest[5..].split_once(',')?;
    let mut params = meta.split(';');
    let mime = params.next()?.trim().to_ascii_lowercase();
    if mime != "application/pdf" || !params.any(|p| p.trim().eq_ignore_ascii_case("base64")) {
        return None;
    }
    let data: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = decode_standard_base64(&data)?;
    if !bytes.starts_with(b"%PDF-") {
        return None;
    }
    Some(TurnFile {
        mime_type: mime,
        data,
    })
}

/// Strict standard base64 (RFC 4648 section 4): the `+` and `/` alphabet, length a multiple of 4,
/// `=` padding only at the end (one or two). Anything else, including the URL-safe alphabet, is
/// `None`.
fn decode_standard_base64(data: &str) -> Option<Vec<u8>> {
    let bytes = data.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let pad = bytes.iter().rev().take_while(|b| **b == b'=').count();
    if pad > 2 {
        return None;
    }
    let body = &bytes[..bytes.len() - pad];
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &b in body {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = (acc << 6) | u32::from(v);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// The PDF `file` parts of the newest user message, decoded. For an agent that takes them as
/// documents (`strict`), a part that is not a base64 PDF `data:` URL is a 400; for any other agent
/// the parts that do not decode are left alone, as before.
fn newest_user_files(messages: &[Value], strict: bool) -> Result<Vec<TurnFile>, ConversationError> {
    let newest = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"));
    let mut files = Vec::new();
    let Some(Value::Array(parts)) = newest.and_then(|m| m.get("content")) else {
        return Ok(files);
    };
    for part in parts {
        if part.get("type").and_then(Value::as_str) != Some("file") {
            continue;
        }
        let url = part.pointer("/file/file_data").and_then(Value::as_str);
        match url.and_then(parse_pdf_data_url) {
            Some(file) => files.push(file),
            None if strict => {
                return Err(unsupported_content(
                    "A file must be a base64 PDF data: URL (data:application/pdf;base64,...) in `file_data`. The gateway does not fetch URLs or accept other file types here.",
                ));
            }
            None => {}
        }
    }
    Ok(files)
}

/// Write `err` into the stream (if streaming) and return it.
fn fail_turn<T>(
    out: &StreamOut,
    is_streaming: bool,
    code: &str,
    message: &str,
    err: ConversationError,
) -> Result<T, ConversationError> {
    if is_streaming {
        out.spawn_error_and_done(code, message);
    }
    Err(err)
}

async fn run_turn_execution(params: ExecParams<'_>) -> Result<TurnResult, ConversationError> {
    let ExecParams {
        supervisor,
        binding,
        lease,
        kind,
        prompt,
        is_delta,
        images,
        files,
        client_tools,
        model,
        is_streaming,
        include_usage,
        out,
        aborts,
        health_on_error,
        attempt_seq,
        trace,
        attempt,
    } = params;
    let handle = lease.handle.clone();
    let generation = lease.generation;
    let adapter = match supervisor.get_adapter(&kind) {
        Ok(a) => a,
        Err(e) => {
            let msg = e.to_string();
            attempt.mark_failed("other", &msg);
            let err = OpenAiErrorResponse::internal_error(msg);
            stream_error(&out, is_streaming, &err);
            return Err(err);
        }
    };

    let (event_tx, mut event_rx) = mpsc::channel(64);
    let wrapped_tx = supervisor.wrap_event_channel(binding.clone(), generation, event_tx);

    let parse_mode = client_tools.parse_mode();
    let mut parser = ReplyParser::new(parse_mode);

    let turn = AgentTurn {
        prompt,
        is_delta,
        images,
        files,
    };

    // F4 (B4): Spawn adapter.send in its own task so lease.into_drain can await send completion
    let (send_task_done_tx, mut send_task_done_rx) = oneshot::channel();
    let adapter_send = adapter.clone();
    let handle_send = handle.clone();
    let send_task = tokio::spawn(async move {
        let outcome = adapter_send.send(&handle_send, turn, wrapped_tx).await;
        let _ = send_task_done_tx.send(outcome);
    });

    // `true` once the agent's send has really ended.
    let (ended_tx, ended_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = send_task.await;
        let _ = ended_tx.send(true);
    });

    let mut streamed_text = String::new();
    let mut sent_role = false;

    // F14 (N1): Single chunk_id per stream
    let chunk_id = generate_random_chunk_id();

    let mut outcome: Option<Result<crate::adapters::TurnOutcome, BoxError>> = None;
    let mut event_rx_open = true;
    let mut agent_error: Option<String> = None;

    // Runs until the send has ended and every event it produced has been read. Every wait in
    // here is also a place where the turn can be stopped.
    while outcome.is_none() || event_rx_open {
        tokio::select! {
            biased;

            abort = aborts.wait() => {
                attempt.mark_aborted(abort);
                let drain = send_ended(ended_rx);
                return Ok(abort_turn(abort, &out, is_streaming, lease, Some((adapter, handle, drain))));
            }
            event_opt = event_rx.recv(), if event_rx_open => {
                match event_opt {
                    Some(AgentEvent::TextDelta(delta)) => {
                        if !delta.is_empty() {
                            trace.note_text();
                        }
                        attempt.push_text(&delta);
                        let to_stream = parser.push(&delta);
                        if !to_stream.is_empty() {
                            streamed_text.push_str(&to_stream);
                            if streamed_text.len() > MAX_TEXT_BYTES {
                                attempt.mark_failed("text_too_large", "text exceeded limit");
                                // G8 (S6): the agent may still be sending: cancel it and drain,
                                // exactly as for a cancel. The client is told once the agent has
                                // stopped (or after a bounded wait), so its next request does not
                                // meet a send still in flight.
                                cancel_and_drain(lease, adapter, handle, send_ended(ended_rx.clone()));
                                if is_streaming {
                                    let out = out.clone();
                                    let mut ended = ended_rx;
                                    tokio::spawn(async move {
                                        let _ = tokio::time::timeout(STOP_WAIT, ended.wait_for(|v| *v)).await;
                                        out.error_and_done("text_too_large", "text exceeded limit").await;
                                    });
                                }
                                return Err(OpenAiErrorResponse::bad_request_with_code(
                                    "text exceeded limit",
                                    "text_too_large",
                                ));
                            }

                            if is_streaming {
                                if !sent_role {
                                    send_role_chunk(&out, &chunk_id, &model).await;
                                    sent_role = true;
                                }
                                send_text_delta(&out, &chunk_id, &to_stream, &model).await;
                            }
                        }
                    }
                    Some(AgentEvent::ToolActivity(act)) => {
                        attempt.push_tool_activity(&act);
                    }
                    Some(AgentEvent::Error(err)) => {
                        attempt.set_agent_error(&err);
                        agent_error = Some(err);
                    }
                    Some(AgentEvent::Usage { prompt_tokens, completion_tokens }) => {
                        trace.usage = Some(UsageInfo {
                            input_tokens: prompt_tokens as u64,
                            output_tokens: completion_tokens as u64,
                        });
                        attempt.set_usage(prompt_tokens as u64, completion_tokens as u64);
                    }
                    None => {
                        event_rx_open = false;
                    }
                }
            }
            res = &mut send_task_done_rx, if outcome.is_none() => {
                outcome = Some(res.unwrap_or_else(|_| Err("send task cancelled".into())));
            }
        }
    }

    let err_str = outcome
        .as_ref()
        .and_then(|res| res.as_ref().err().map(|e| e.to_string()))
        .or(agent_error);

    if let Some(err_str) = err_str {
        let code = failure_code(Failure::Agent(&err_str));
        // An agent error: record it now with its classified code, whether or not the turn can move on.
        if let Some(health) = &health_on_error {
            health.record_failure_seq(&kind, code, attempt_seq);
        }
        trace.note_failure(Failure::Agent(&err_str));
        attempt.mark_failed(code, &err_str);
        // Nothing reached the client yet: the caller may give the turn to the next agent.
        if !sent_role {
            return Ok(TurnResult::Escalate(err_str));
        }
        return fail_turn(
            &out,
            is_streaming,
            "agent_error",
            &err_str,
            OpenAiErrorResponse::internal_error(format!("agent turn error: {err_str}")),
        );
    }

    let (remaining_text, finished_state) = parser.finish();
    if !remaining_text.is_empty() {
        streamed_text.push_str(&remaining_text);
    }

    // What is left to tell the client: nothing for a streamed reply but its end, or a held reply.
    let mut final_text: Option<String> = None;
    let mut final_tool_calls: Vec<crate::api::sse::ToolCallInput> = Vec::new();

    let reply_was_streamed = matches!(finished_state, Finished::Streamed);
    match finished_state {
        Finished::Streamed => {}
        Finished::Held(held) => {
            let (tool_calls, text) = match parse_reply(&held, &client_tools) {
                Ok(reply) => (reply.tool_calls, reply.text),
                Err(first_err) => {
                    let repair_prompt = repair_message(&first_err);
                    trace.repair_turn = true;
                    attempt.set_repair_prompt(&repair_prompt);

                    let (repair_tx, mut repair_rx) = mpsc::channel(64);
                    let repair_wrapped_tx =
                        supervisor.wrap_event_channel(binding.clone(), generation, repair_tx);

                    let repair_turn = AgentTurn {
                        prompt: repair_prompt,
                        is_delta: true,
                        images: Vec::new(),
                        files: Vec::new(),
                    };

                    let (repair_done_tx, mut repair_done_rx) = oneshot::channel();
                    let adapter_repair = adapter.clone();
                    let handle_repair = handle.clone();
                    let repair_task = tokio::spawn(async move {
                        let res = adapter_repair
                            .send(&handle_repair, repair_turn, repair_wrapped_tx)
                            .await;
                        let _ = repair_done_tx.send(res);
                    });

                    let mut repair_held = String::new();
                    let mut repair_rx_open = true;
                    let mut repair_error: Option<String> = None;

                    // F8 (B8): Drive repair inside select! with the same aborts, draining repair_rx
                    let repair_outcome = loop {
                        tokio::select! {
                            biased;

                            abort = aborts.wait() => {
                                attempt.mark_aborted(abort);
                                let (tx, rx) = oneshot::channel();
                                tokio::spawn(async move {
                                    let _ = repair_task.await;
                                    let _ = tx.send(());
                                });
                                let drain: Drain = Box::pin(async move { let _ = rx.await; });
                                return Ok(abort_turn(abort, &out, is_streaming, lease, Some((adapter, handle, drain))));
                            }
                            // G9 (S7): only a closed channel stops the reading.
                            event_opt = repair_rx.recv(), if repair_rx_open => {
                                match event_opt {
                                    Some(AgentEvent::TextDelta(d)) => {
                                        attempt.push_repair_text(&d);
                                        repair_held.push_str(&d);
                                    }
                                    Some(AgentEvent::ToolActivity(act)) => {
                                        attempt.push_tool_activity(&act);
                                    }
                                    Some(AgentEvent::Error(err)) => {
                                        attempt.set_repair_error(&err);
                                        repair_error = Some(err);
                                    }
                                    Some(_) => {}
                                    None => repair_rx_open = false,
                                }
                            }
                            res = &mut repair_done_rx => {
                                break res;
                            }
                        }
                    };

                    while let Some(event) = repair_rx.recv().await {
                        match event {
                            AgentEvent::TextDelta(d) => {
                                attempt.push_repair_text(&d);
                                repair_held.push_str(&d);
                            }
                            AgentEvent::ToolActivity(act) => attempt.push_tool_activity(&act),
                            AgentEvent::Error(err) => {
                                attempt.set_repair_error(&err);
                                repair_error = Some(err);
                            }
                            _ => {}
                        }
                    }

                    if let Some(err) = repair_error {
                        let code = failure_code(Failure::Agent(&err));
                        if let Some(health) = &health_on_error {
                            health.record_failure_seq(&kind, code, attempt_seq);
                        }
                        trace.note_failure(Failure::Agent(&err));
                        attempt.mark_failed(code, &err);
                        return fail_turn(
                            &out,
                            is_streaming,
                            "agent_error",
                            &err,
                            OpenAiErrorResponse::internal_error(format!("agent turn error: {err}")),
                        );
                    }

                    if let Ok(Err(e)) = repair_outcome {
                        let err_str = e.to_string();
                        let code = failure_code(Failure::Agent(&err_str));
                        if let Some(health) = &health_on_error {
                            health.record_failure_seq(&kind, code, attempt_seq);
                        }
                        trace.note_failure(Failure::Agent(&err_str));
                        attempt.mark_failed(code, &err_str);
                        return fail_turn(
                            &out,
                            is_streaming,
                            "agent_error",
                            &err_str,
                            OpenAiErrorResponse::internal_error(format!("agent turn error: {err_str}")),
                        );
                    }

                    match parse_reply(&repair_held, &client_tools) {
                        Ok(reply) => (reply.tool_calls, reply.text),
                        Err(second_err) => {
                            attempt.mark_failed("invalid_tool_call", &second_err.to_string());
                            return fail_turn(
                                &out,
                                is_streaming,
                                "invalid_tool_call",
                                &second_err.to_string(),
                                OpenAiErrorResponse::bad_request_with_code(
                                    second_err.to_string(),
                                    "invalid_tool_call",
                                ),
                            );
                        }
                    }
                }
            };

            if tool_calls.len() > MAX_TOOL_CALLS {
                attempt.mark_failed("too_many_tool_calls", "MAX_TOOL_CALLS exceeded");
                return fail_turn(
                    &out,
                    is_streaming,
                    "too_many_tool_calls",
                    "MAX_TOOL_CALLS exceeded",
                    OpenAiErrorResponse::bad_request_with_code(
                        "MAX_TOOL_CALLS exceeded",
                        "too_many_tool_calls",
                    ),
                );
            }

            let mut total_argument_bytes = 0;
            for tc in &tool_calls {
                let args_str = match &tc.arguments {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                total_argument_bytes += args_str.len();
            }
            if total_argument_bytes > MAX_TOOL_ARGUMENT_BYTES {
                attempt.mark_failed("arguments_too_large", "MAX_TOOL_ARGUMENT_BYTES exceeded");
                return fail_turn(
                    &out,
                    is_streaming,
                    "arguments_too_large",
                    "MAX_TOOL_ARGUMENT_BYTES exceeded",
                    OpenAiErrorResponse::bad_request_with_code(
                        "MAX_TOOL_ARGUMENT_BYTES exceeded",
                        "arguments_too_large",
                    ),
                );
            }

            // F13 (S4): Enforce MAX_TEXT_BYTES on held and remaining text
            let total_text_len = streamed_text.len() + text.as_ref().map_or(0, |s| s.len());
            if total_text_len > MAX_TEXT_BYTES {
                attempt.mark_failed("text_too_large", "text exceeded limit");
                return fail_turn(
                    &out,
                    is_streaming,
                    "text_too_large",
                    "text exceeded limit",
                    OpenAiErrorResponse::bad_request_with_code("text exceeded limit", "text_too_large"),
                );
            }

            final_text = text;
            final_tool_calls = tool_calls;
            trace.tool_calls = final_tool_calls.len() as u64;
        }
    }

    let finish_reason = if !final_tool_calls.is_empty() {
        "tool_calls"
    } else {
        "stop"
    };
    let attempt_tool_calls = if !final_tool_calls.is_empty() {
        final_tool_calls.as_slice()
    } else if let Some(Ok(ref o)) = outcome {
        o.tool_calls.as_slice()
    } else {
        &[]
    };
    let attempt_finish_reason = if !final_tool_calls.is_empty() {
        "tool_calls"
    } else if let Some(Ok(ref o)) = outcome
        && !o.finish_reason.is_empty()
    {
        o.finish_reason.as_str()
    } else {
        finish_reason
    };

    let refusal_line = outcome
        .as_ref()
        .is_some_and(|res| res.as_ref().is_ok_and(|o| o.refusal_line));

    if !is_streaming {
        let text = if reply_was_streamed {
            Some(streamed_text)
        } else {
            final_text
        };
        attempt.mark_ok(attempt_finish_reason, attempt_tool_calls, refusal_line);
        let resp = build_non_streaming_response(&model, text, final_tool_calls, finish_reason);
        drop(lease);
        return Ok(TurnResult::NonStreaming(resp, generation));
    }

    // The last bytes: a held reply can be megabytes, and the client may read slowly, so this too
    // can be stopped (a retry must not find its predecessor still "delivering").
    let text_len = final_text.as_ref().map_or(streamed_text.len(), |t| t.len());
    let write_final = async {
        if let Some(ref text) = final_text {
            if !sent_role {
                send_role_chunk(&out, &chunk_id, &model).await;
                sent_role = true;
            }
            send_text_delta(&out, &chunk_id, text, &model).await;
        }
        if !final_tool_calls.is_empty() {
            if !sent_role {
                send_role_chunk(&out, &chunk_id, &model).await;
            }
            send_tool_calls_stream(&out, &chunk_id, &final_tool_calls, &model).await;
        }
        send_finish_chunk(&out, &chunk_id, finish_reason, &model, include_usage, text_len).await;
        out.done().await;
    };
    tokio::select! {
        biased;
        abort = aborts.wait() => {
            attempt.mark_aborted(abort);
            return Ok(abort_turn(abort, &out, true, lease, None));
        }
        _ = write_final => {}
    }

    attempt.mark_ok(attempt_finish_reason, attempt_tool_calls, refusal_line);
    drop(lease);
    Ok(TurnResult::Streaming(generation))
}

async fn send_role_chunk(out: &StreamOut, chunk_id: &str, model: &str) {
    let chunk = ChatCompletionChunk {
        id: chunk_id.to_string(),
        object: "chat.completion.chunk".to_string(),
        created: current_epoch_seconds(),
        model: model.to_string(),
        choices: vec![ChunkChoice {
            index: 0,
            delta: ChunkDelta {
                role: Some("assistant".to_string()),
                ..Default::default()
            },
            finish_reason: None,
        }],
        usage: None,
    };
    out.send(format_sse_data(&chunk)).await;
}

async fn send_text_delta(out: &StreamOut, chunk_id: &str, text: &str, model: &str) {
    for piece in chunk_text(text, CHUNK_SIZE_BYTES) {
        let chunk = ChatCompletionChunk {
            id: chunk_id.to_string(),
            object: "chat.completion.chunk".to_string(),
            created: current_epoch_seconds(),
            model: model.to_string(),
            choices: vec![ChunkChoice {
                index: 0,
                delta: ChunkDelta {
                    content: Some(piece.to_string()),
                    ..Default::default()
                },
                finish_reason: None,
            }],
            usage: None,
        };
        out.send(format_sse_data(&chunk)).await;
    }
}

async fn send_tool_calls_stream(
    out: &StreamOut,
    chunk_id: &str,
    tool_calls: &[crate::api::sse::ToolCallInput],
    model: &str,
) {
    for (i, call) in tool_calls.iter().enumerate() {
        let call_index = call.index.unwrap_or(i);
        let call_id = call.id.clone().unwrap_or_else(|| format!("call_{call_index}"));
        let args_str = call.arguments.to_string();

        let arg_pieces = chunk_text(&args_str, CHUNK_SIZE_BYTES);
        let first_arg = arg_pieces.first().cloned().unwrap_or_default();

        let first_chunk = ChatCompletionChunk {
            id: chunk_id.to_string(),
            object: "chat.completion.chunk".to_string(),
            created: current_epoch_seconds(),
            model: model.to_string(),
            choices: vec![ChunkChoice {
                index: 0,
                delta: ChunkDelta {
                    tool_calls: Some(vec![ChunkToolCall {
                        index: call_index,
                        id: Some(call_id),
                        tool_type: Some("function".to_string()),
                        function: Some(ChunkFunctionCall {
                            name: Some(call.name.clone()),
                            arguments: Some(first_arg),
                        }),
                    }]),
                    ..Default::default()
                },
                finish_reason: None,
            }],
            usage: None,
        };
        out.send(format_sse_data(&first_chunk)).await;

        for piece in arg_pieces.iter().skip(1) {
            let next_chunk = ChatCompletionChunk {
                id: chunk_id.to_string(),
                object: "chat.completion.chunk".to_string(),
                created: current_epoch_seconds(),
                model: model.to_string(),
                choices: vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta {
                        tool_calls: Some(vec![ChunkToolCall {
                            index: call_index,
                            id: None,
                            tool_type: None,
                            function: Some(ChunkFunctionCall {
                                name: None,
                                arguments: Some(piece.to_string()),
                            }),
                        }]),
                        ..Default::default()
                    },
                    finish_reason: None,
                }],
                usage: None,
            };
            out.send(format_sse_data(&next_chunk)).await;
        }
    }
}

async fn send_finish_chunk(
    out: &StreamOut,
    chunk_id: &str,
    finish_reason: &str,
    model: &str,
    include_usage: bool,
    text_len: usize,
) {
    let usage = if include_usage {
        Some(Usage {
            prompt_tokens: 10,
            completion_tokens: estimate_tokens(text_len),
            total_tokens: 10 + estimate_tokens(text_len),
        })
    } else {
        None
    };

    let chunk = ChatCompletionChunk {
        id: chunk_id.to_string(),
        object: "chat.completion.chunk".to_string(),
        created: current_epoch_seconds(),
        model: model.to_string(),
        choices: vec![ChunkChoice {
            index: 0,
            delta: ChunkDelta::default(),
            finish_reason: Some(finish_reason.to_string()),
        }],
        usage,
    };
    out.send(format_sse_data(&chunk)).await;
}

fn build_non_streaming_response(
    model: &str,
    text: Option<String>,
    tool_calls: Vec<crate::api::sse::ToolCallInput>,
    finish_reason: &str,
) -> ChatCompletionResponse {
    let formatted_calls: Option<Vec<ToolCall>> = if tool_calls.is_empty() {
        None
    } else {
        Some(
            tool_calls
                .into_iter()
                .enumerate()
                .map(|(i, tc)| {
                    let id = tc.id.unwrap_or_else(|| format!("call_{i}"));
                    ToolCall {
                        id,
                        tool_type: "function".to_string(),
                        function: FunctionCall {
                            name: tc.name,
                            arguments: tc.arguments.to_string(),
                        },
                    }
                })
                .collect(),
        )
    };

    let text_len = text.as_ref().map(|t| t.len()).unwrap_or(0);
    ChatCompletionResponse {
        id: generate_random_chunk_id(),
        object: "chat.completion".to_string(),
        created: current_epoch_seconds(),
        model: model.to_string(),
        choices: vec![ChatChoice {
            index: 0,
            message: ResponseMessage {
                role: "assistant".to_string(),
                content: text,
                reasoning_content: None,
                tool_calls: formatted_calls,
            },
            finish_reason: Some(finish_reason.to_string()),
        }],
        usage: Some(Usage {
            prompt_tokens: 10,
            completion_tokens: estimate_tokens(text_len),
            total_tokens: 10 + estimate_tokens(text_len),
        }),
    }
}

/// Central manager coordinating all conversation actors.
#[derive(Clone)]
pub struct ConversationsManager {
    inner: Arc<ConversationsInner>,
}

struct ConversationsInner {
    config: Config,
    supervisor: Supervisor,
    data_dir: PathBuf,
    health: Arc<HealthCache>,
    outcome: OutcomeLog,
    actors: std::sync::Mutex<HashMap<ConversationKey, mpsc::Sender<ActorCommand>>>,
    queue_board: QueueBoard,
}

impl ConversationsManager {
    /// A manager whose empty work folders live under `<data_dir>/work/`. There is no default:
    /// only `serve` and the CLI resolve the platform's data folder.
    pub fn new(config: Config, supervisor: Supervisor, data_dir: PathBuf) -> Self {
        let resolved =
            crate::workspace::resolve_path(&data_dir, crate::workspace::Existence::ParentMustExist)
                .unwrap_or(data_dir);
        let outcome = OutcomeLog::start(&resolved.join("logs"), config.gateway.outcome_log);
        Self::with_outcome_log(config, supervisor, resolved, outcome)
    }

    /// A manager that writes its outcome records to `outcome` (`data_dir` is used as given).
    pub fn with_outcome_log(
        config: Config,
        supervisor: Supervisor,
        data_dir: PathBuf,
        outcome: OutcomeLog,
    ) -> Self {
        for (name, prof) in &config.profiles {
            supervisor.register_profile_extensions(name, prof.pi_extensions.clone());
        }

        let health = Arc::new(HealthCache::with_persistence(
            router::HEALTH_TTL,
            CooldownConfig {
                enabled: config.gateway.agent_cooldown,
                max_duration: Duration::from_secs(config.gateway.agent_cooldown_max_seconds.max(1)),
            },
            Arc::new(std::time::Instant::now),
            Arc::new(std::time::SystemTime::now),
            data_dir.join(router::COOLDOWNS_FILENAME),
        ));
        Self {
            inner: Arc::new(ConversationsInner {
                config,
                supervisor,
                data_dir,
                health,
                outcome,
                actors: std::sync::Mutex::new(HashMap::new()),
                queue_board: QueueBoard::default(),
            }),
        }
    }

    /// The health cache the router reads; a failed start or agent error marks a kind unhealthy here.
    pub fn health_cache(&self) -> Arc<HealthCache> {
        self.inner.health.clone()
    }

    /// Data directory configured for this manager.
    pub fn data_dir(&self) -> &std::path::Path {
        &self.inner.data_dir
    }

    /// The same as [`ConversationsManager::new`].
    pub fn with_data_dir(config: Config, supervisor: Supervisor, data_dir: PathBuf) -> Self {
        Self::new(config, supervisor, data_dir)
    }

    /// The command channel of the live actor for `key`, started if there is none.
    fn actor_for(&self, key: &ConversationKey) -> mpsc::Sender<ActorCommand> {
        let mut actors = self.inner.actors.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = actors.get(key).filter(|s| !s.is_closed()) {
            return s.clone();
        }
        actors.remove(key);
        let (cmd_tx, cmd_rx) = mpsc::channel(16);
        let actor = ConversationActor::new(key.clone(), cmd_rx, &self.inner);
        tokio::spawn(actor.run());
        actors.insert(key.clone(), cmd_tx.clone());
        cmd_tx
    }

    /// Submit a turn to the target conversation actor.
    ///
    /// A streaming turn is answered as soon as the actor accepts it; the turn's output follows
    /// in the returned stream.
    pub async fn submit_turn(
        &self,
        req: TurnRequest,
        client_cancel_rx: oneshot::Receiver<()>,
    ) -> Result<TurnOutput, ConversationError> {
        self.submit_turn_with_agent_slot(req, client_cancel_rx, None)
            .await
    }

    /// Submit a turn while optionally observing the final chosen `agent/<kind>`.
    pub async fn submit_turn_with_agent_slot(
        &self,
        req: TurnRequest,
        client_cancel_rx: oneshot::Receiver<()>,
        agent_slot: Option<Arc<Mutex<Option<String>>>>,
    ) -> Result<TurnOutput, ConversationError> {
        self.submit_turn_with_capture(
            req,
            client_cancel_rx,
            TurnCapture {
                agent_slot,
                ..TurnCapture::default()
            },
        )
        .await
    }

    /// Submit a turn with full capture context (agent slot, traffic log, secrets, live attempts).
    pub async fn submit_turn_with_capture(
        &self,
        req: TurnRequest,
        client_cancel_rx: oneshot::Receiver<()>,
        capture: TurnCapture,
    ) -> Result<TurnOutput, ConversationError> {
        let arrived = Instant::now();
        let key = req.key.clone();
        self.refresh_health(&req.profile).await;
        let (resp_tx, resp_rx) = oneshot::channel();
        let mut cmd = ActorCommand::Turn {
            request: req,
            response_tx: resp_tx,
            cancel_rx: client_cancel_rx,
            arrived,
            capture,
        };

        // An actor that expires between the lookup and the send hands the command back: the
        // conversation simply gets a new actor.
        let mut attempts = 0;
        loop {
            let sender = self.actor_for(&key);
            match sender.send(cmd).await {
                Ok(()) => break,
                Err(mpsc::error::SendError(returned)) => {
                    attempts += 1;
                    if attempts >= 2 {
                        return Err(OpenAiErrorResponse::internal_error(
                            "conversation actor failed to receive command",
                        ));
                    }
                    cmd = returned;
                }
            }
        }

        match resp_rx.await {
            Ok(res) => res,
            Err(_) => Err(OpenAiErrorResponse::internal_error(
                "conversation actor dropped response channel",
            )),
        }
    }

    /// Refresh the stale health entries of the profile's agents, so the router (which cannot
    /// wait) reads them. A profile with one agent has nothing to route, so nothing is asked.
    async fn refresh_health(&self, profile: &ProfileConfig) {
        if profile.allowed_agents.len() < 2 {
            return;
        }
        for kind in profile
            .allowed_agents
            .iter()
            .filter_map(|a| a.parse::<AgentKind>().ok())
        {
            if let Ok(adapter) = self.inner.supervisor.get_adapter(&kind) {
                self.inner.health.refresh_if_stale(&kind, adapter.as_ref()).await;
            }
        }
    }

    /// The conversations with turns waiting, longest waiting first. Changes nothing.
    pub fn queue_snapshot(&self) -> Vec<QueueSnapshot> {
        let entries: Vec<(ConversationKey, usize, Instant)> = {
            let board = self.inner.queue_board.lock().unwrap_or_else(|e| e.into_inner());
            board
                .iter()
                .map(|(key, w)| (key.clone(), w.count, w.oldest))
                .collect()
        };
        let mut out: Vec<QueueSnapshot> = entries
            .into_iter()
            .map(|(key, waiting, oldest)| QueueSnapshot {
                conversation: keying::sha256_hex(key.key.as_bytes())[..16].to_string(),
                profile: key.profile,
                waiting,
                oldest_age: oldest.elapsed(),
            })
            .collect();
        out.sort_by_key(|q| std::cmp::Reverse(q.oldest_age));
        out
    }

    pub fn active_conversations_count(&self) -> usize {
        let actors = self.inner.actors.lock().unwrap_or_else(|e| e.into_inner());
        actors.len()
    }
}

#[cfg(test)]
mod file_part_tests {
    use super::*;
    use serde_json::json;

    fn msgs(file_data: &str) -> Vec<Value> {
        vec![json!({"role": "user", "content": [
            {"type": "text", "text": "read it"},
            {"type": "file", "file": {"file_data": file_data, "filename": "a.pdf"}}]})]
    }

    #[test]
    fn a_pdf_data_url_is_decoded() {
        let files = newest_user_files(&msgs("data:application/pdf;base64,JVBERi0xLjQ="), true).expect("ok");
        assert_eq!(
            files,
            vec![TurnFile {
                mime_type: "application/pdf".to_string(),
                data: "JVBERi0xLjQ=".to_string()
            }]
        );
    }

    #[test]
    fn for_claude_anything_else_is_a_400() {
        for bad in [
            "AAAA",
            // Not base64 at all, a truncated payload, the URL-safe alphabet, bad padding, and a
            // valid base64 payload that is not a PDF.
            "data:application/pdf;base64,A",
            "data:application/pdf;base64,JVBERi0xLjQ",
            "data:application/pdf;base64,JVBERi0-LjQ=",
            "data:application/pdf;base64,JVBERi0_LjQ=",
            "data:application/pdf;base64,JV=ERi0xLjQ=",
            "data:application/pdf;base64,AAAA",
            "data:application/pdf;base64,===",
            "https://example.com/a.pdf",
            "data:text/plain;base64,AAAA",
            "data:application/pdf,AAAA",
        ] {
            let (status, _) = newest_user_files(&msgs(bad), true).expect_err(bad);
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
        }
    }

    #[test]
    fn for_other_agents_undecodable_parts_are_left_alone() {
        assert!(newest_user_files(&msgs("AAAA"), false).expect("ok").is_empty());
    }

    #[test]
    fn older_messages_files_are_not_looked_at() {
        let mut m = msgs("AAAA");
        m.push(json!({"role": "assistant", "content": "ok"}));
        m.push(json!({"role": "user", "content": "plain"}));
        assert!(newest_user_files(&m, true).expect("ok").is_empty());
    }
}
