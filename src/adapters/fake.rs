//! Fake agent adapter for testing the API layer in-process without external processes.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use tokio::sync::mpsc;

use super::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, Modality, SessionHandle, SessionSpec,
    TurnOutcome,
};

/// A turn recorded by the fake agent for test assertions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedTurn {
    pub is_delta: bool,
    pub text: String,
}

#[derive(Debug, Default)]
struct SessionState {
    cancel_flag: Arc<AtomicBool>,
    ignore_cancel: Arc<AtomicBool>,
    turns: Vec<RecordedTurn>,
    new_context_called: bool,
    script: Option<Vec<String>>,
    script_cursor: usize,
}

/// Builder for configuring a [`FakeAdapter`].
#[derive(Debug, Clone)]
pub struct FakeAdapterBuilder {
    context_tokens: usize,
    recycle_after_turns: usize,
    new_context_support: bool,
    start_delay: Option<std::time::Duration>,
    start_failure: Option<String>,
    input: Vec<Modality>,
    kind: AgentKind,
    confines_paths: bool,
    send_failure: Option<String>,
}

impl Default for FakeAdapterBuilder {
    fn default() -> Self {
        Self {
            context_tokens: 200_000,
            recycle_after_turns: usize::MAX,
            new_context_support: true,
            start_delay: None,
            start_failure: None,
            input: Modality::ALL.to_vec(),
            kind: AgentKind::Fake,
            confines_paths: false,
            send_failure: None,
        }
    }
}

impl FakeAdapterBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn context_tokens(mut self, tokens: usize) -> Self {
        self.context_tokens = tokens;
        self
    }

    pub fn recycle_after_turns(mut self, turns: usize) -> Self {
        self.recycle_after_turns = turns;
        self
    }

    pub fn new_context_support(mut self, support: bool) -> Self {
        self.new_context_support = support;
        self
    }

    pub fn start_delay(mut self, delay: std::time::Duration) -> Self {
        self.start_delay = Some(delay);
        self
    }

    pub fn start_failure(mut self, failure: bool) -> Self {
        self.start_failure = failure.then(|| "fake start failure".to_string());
        self
    }

    /// Every start of this fake fails with `message`.
    pub fn start_failure_message(mut self, message: impl Into<String>) -> Self {
        self.start_failure = Some(message.into());
        self
    }

    /// Image input on or off (shorthand for [`FakeAdapterBuilder::input`]).
    pub fn vision(mut self, vision: bool) -> Self {
        self.input.retain(|m| *m != Modality::Image);
        if vision {
            self.input.push(Modality::Image);
        }
        self
    }

    /// The media this fake takes.
    pub fn input(mut self, input: Vec<Modality>) -> Self {
        self.input = input;
        self
    }

    /// The kind this fake reports, so tests can run two fakes as two agents.
    pub fn kind(mut self, kind: AgentKind) -> Self {
        self.kind = kind;
        self
    }

    pub fn confines_paths(mut self, confines: bool) -> Self {
        self.confines_paths = confines;
        self
    }

    /// Every turn of this fake fails with `message` (an agent error before any content).
    pub fn send_failure(mut self, message: impl Into<String>) -> Self {
        self.send_failure = Some(message.into());
        self
    }

    pub fn build(self) -> FakeAdapter {
        FakeAdapter::from_builder(self)
    }
}

/// An in-process fake agent for testing and early phases.
#[derive(Clone)]
pub struct FakeAdapter {
    cancel_count: Arc<AtomicUsize>,
    stop_count: Arc<AtomicUsize>,
    start_count: Arc<AtomicUsize>,
    sessions: Arc<std::sync::Mutex<HashMap<String, Arc<std::sync::Mutex<SessionState>>>>>,
    dead_sessions: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    capabilities: Capabilities,
    new_context_support: bool,
    start_delay: Option<std::time::Duration>,
    start_failure: Option<String>,
    confines_paths: bool,
    kind: AgentKind,
    send_failure: Arc<std::sync::Mutex<Option<String>>>,
}

impl Default for FakeAdapter {
    fn default() -> Self {
        FakeAdapterBuilder::default().build()
    }
}

impl FakeAdapter {
    /// A handle on the same fake (shared state) that reports another kind, so a test can run one
    /// fake as a real agent kind: the router never picks `fake` beside another allowed agent.
    pub fn rekinded(&self, kind: AgentKind) -> Self {
        let mut c = self.clone();
        c.kind = kind;
        c
    }

    pub fn builder() -> FakeAdapterBuilder {
        FakeAdapterBuilder::new()
    }

    pub fn from_builder(builder: FakeAdapterBuilder) -> Self {
        Self {
            cancel_count: Arc::new(AtomicUsize::new(0)),
            stop_count: Arc::new(AtomicUsize::new(0)),
            start_count: Arc::new(AtomicUsize::new(0)),
            sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
            dead_sessions: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
            capabilities: Capabilities {
                input: builder.input,
                context_tokens: builder.context_tokens,
                recycle_after_turns: builder.recycle_after_turns,
            },
            new_context_support: builder.new_context_support,
            start_delay: builder.start_delay,
            start_failure: builder.start_failure,
            confines_paths: builder.confines_paths,
            kind: builder.kind,
            send_failure: Arc::new(std::sync::Mutex::new(builder.send_failure)),
        }
    }

    /// Make every later turn fail with `message`, or stop failing (`None`).
    pub fn set_send_failure(&self, message: Option<String>) {
        *self.send_failure.lock().unwrap_or_else(|e| e.into_inner()) = message;
    }

    /// Return the number of times `cancel` has been called.
    pub fn cancel_count(&self) -> usize {
        self.cancel_count.load(Ordering::SeqCst)
    }

    /// Return the number of times `stop` has been called.
    pub fn stop_count(&self) -> usize {
        self.stop_count.load(Ordering::SeqCst)
    }

    /// Return the number of times `start` has been called.
    pub fn start_count(&self) -> usize {
        self.start_count.load(Ordering::SeqCst)
    }

    pub fn mark_dead(&self, handle: &SessionHandle) {
        let mut guard = self.dead_sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(handle.id.clone());
    }

    /// Return every turn recorded for the session.
    pub fn turns_for_session(&self, session_id: &str) -> Vec<RecordedTurn> {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(session_id) {
            Some(state_arc) => {
                let state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
                state.turns.clone()
            }
            None => Vec::new(),
        }
    }

    /// Return whether `new_context` was called on the session.
    pub fn new_context_called(&self, session_id: &str) -> bool {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(session_id) {
            Some(state_arc) => {
                let state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
                state.new_context_called
            }
            None => false,
        }
    }

    /// Return the session IDs that have been registered.
    pub fn recorded_sessions(&self) -> Vec<String> {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.keys().cloned().collect()
    }
}

fn extract_last_user_message(prompt: &str) -> &str {
    if let Some(pos) = prompt.rfind("[Final request]") {
        let rest = &prompt[pos + 15..];
        rest.strip_prefix("\r\n")
            .or_else(|| rest.strip_prefix('\n'))
            .unwrap_or(rest)
    } else {
        prompt
    }
}

fn extract_slow_ms(prompt: &str) -> Option<u64> {
    let idx = prompt.find("#slow")?;
    let remainder = &prompt[idx + 5..].trim_start();
    let num_str: String = remainder.chars().take_while(|c| c.is_ascii_digit()).collect();
    num_str.parse::<u64>().ok()
}

#[async_trait]
impl Adapter for FakeAdapter {
    fn kind(&self) -> AgentKind {
        self.kind.clone()
    }

    async fn start(
        &self,
        _spec: &SessionSpec,
    ) -> Result<SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
        self.start_count.fetch_add(1, Ordering::SeqCst);
        if let Some(message) = &self.start_failure {
            return Err(message.clone().into());
        }
        if let Some(delay) = self.start_delay {
            tokio::time::sleep(delay).await;
        }

        let rand_num: u64 = rand::random();
        let id = format!("fake-session-{rand_num}");
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            id.clone(),
            Arc::new(std::sync::Mutex::new(SessionState::default())),
        );
        Ok(SessionHandle { id })
    }

    async fn send(
        &self,
        s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let (cancel_flag, ignore_cancel, _turn_index) = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let state_arc = match guard.get(&s.id) {
                Some(state) => state.clone(),
                None => Arc::new(std::sync::Mutex::new(SessionState::default())),
            };
            let mut state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
            let turn_index = state.turns.len();
            state.turns.push(RecordedTurn {
                is_delta: turn.is_delta,
                text: turn.prompt.clone(),
            });
            tracing::debug!(
                is_delta = turn.is_delta,
                turn = turn_index,
                "fake turn recorded: is_delta={}",
                turn.is_delta
            );
            state.cancel_flag.store(false, Ordering::SeqCst);
            (state.cancel_flag.clone(), state.ignore_cancel.clone(), turn_index)
        };

        let failure = self
            .send_failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(message) = failure {
            let _ = out.send(AgentEvent::Error(message.clone())).await;
            return Err(message.into());
        }

        let effective_prompt = extract_last_user_message(&turn.prompt);

        // #text-then-error: some content, then an agent error
        if effective_prompt.contains("#text-then-error") {
            let _ = out
                .send(AgentEvent::TextDelta("partial answer".to_string()))
                .await;
            let _ = out
                .send(AgentEvent::Error("agent error: after content".to_string()))
                .await;
            return Err("agent error: after content".into());
        }

        // 1. #ignore-cancel directive
        if turn.prompt.contains("#ignore-cancel") {
            ignore_cancel.store(true, Ordering::SeqCst);
        }

        // 2. #fail directive
        if effective_prompt.contains("#fail") {
            return Err("agent error: requested #fail".into());
        }
        if effective_prompt.contains("#error") {
            let _ = out
                .send(AgentEvent::Error("agent error: simulated #error".to_string()))
                .await;
            return Err("agent error: simulated #error".into());
        }

        // 3. #slow <ms> directive
        if effective_prompt.contains("#slow") {
            let ms = extract_slow_ms(effective_prompt).unwrap_or(200);

            // Send initial delta before sleeping (verifying streaming arrives before completion)
            let _ = out
                .send(AgentEvent::TextDelta("echo: #slow starting\n".to_string()))
                .await;

            let start = tokio::time::Instant::now();
            let target = std::time::Duration::from_millis(ms);

            while start.elapsed() < target {
                if cancel_flag.load(Ordering::SeqCst) {
                    return Err("agent turn cancelled".into());
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            if cancel_flag.load(Ordering::SeqCst) {
                return Err("agent turn cancelled".into());
            }

            let _ = out.send(AgentEvent::TextDelta("done".to_string())).await;

            return Ok(TurnOutcome {
                finish_reason: "stop".to_string(),
                tool_calls: Vec::new(),
                ..Default::default()
            });
        }

        // 4. #script <json array of strings> directive: replies with sequential strings across turns
        let script_reply = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(state_arc) = guard.get(&s.id) {
                let mut state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(idx) = effective_prompt.find("#script") {
                    let json_str = effective_prompt[idx + 7..].trim();
                    let script: Vec<String> = serde_json::from_str(json_str)
                        .map_err(|e| format!("failed to parse #script JSON: {e}"))?;
                    state.script = Some(script);
                    state.script_cursor = 0;
                }
                if let Some(script) = state.script.as_ref() {
                    if state.script_cursor < script.len() {
                        let text = script[state.script_cursor].clone();
                        state.script_cursor += 1;
                        Some(text)
                    } else if effective_prompt.contains("#script") {
                        Some(String::new())
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some(reply_text) = script_reply {
            let _ = out.send(AgentEvent::TextDelta(reply_text)).await;
            return Ok(TurnOutcome {
                finish_reason: "stop".to_string(),
                tool_calls: Vec::new(),
                ..Default::default()
            });
        }

        // 5. #reply <text> directive
        if let Some(idx) = effective_prompt.find("#reply") {
            let reply_text = effective_prompt[idx + 6..].trim_start().to_string();
            let _ = out.send(AgentEvent::TextDelta(reply_text)).await;
            return Ok(TurnOutcome {
                finish_reason: "stop".to_string(),
                tool_calls: Vec::new(),
                ..Default::default()
            });
        }

        // 6. #tools <json> directive (Decision 14: emits JSON line as text so it goes through toolcall.rs)
        if let Some(idx) = effective_prompt.find("#tools") {
            let json_str = effective_prompt[idx + 6..].trim();
            let json_line = if json_str.starts_with('{') && json_str.contains("\"tool_calls\"") {
                json_str.to_string()
            } else {
                format!("{{\"tool_calls\": {json_str}}}")
            };
            let _ = out.send(AgentEvent::TextDelta(json_line)).await;
            return Ok(TurnOutcome {
                finish_reason: "stop".to_string(),
                tool_calls: Vec::new(),
                ..Default::default()
            });
        }

        // 7. #usage directive: report token counts (12 in, 34 out), then echo
        if effective_prompt.contains("#usage") {
            let _ = out
                .send(AgentEvent::Usage {
                    prompt_tokens: 12,
                    completion_tokens: 34,
                })
                .await;
        }

        // 8. Default echo behaviour: multiple TextDelta events
        let _ = out.send(AgentEvent::TextDelta("echo: ".to_string())).await;
        let _ = out
            .send(AgentEvent::TextDelta(effective_prompt.to_string()))
            .await;

        Ok(TurnOutcome {
            finish_reason: "stop".to_string(),
            tool_calls: Vec::new(),
            ..Default::default()
        })
    }

    async fn cancel(&self, s: &SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.cancel_count.fetch_add(1, Ordering::SeqCst);
        let session_state = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).cloned()
        };
        if let Some(state_arc) = session_state {
            let state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
            if !state.ignore_cancel.load(Ordering::SeqCst) {
                state.cancel_flag.store(true, Ordering::SeqCst);
            }
        }
        Ok(())
    }

    async fn stop(&self, s: SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.stop_count.fetch_add(1, Ordering::SeqCst);
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state_arc) = guard.remove(&s.id) {
            let state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
            state.cancel_flag.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn new_context(&self, s: &SessionHandle) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if !self.new_context_support {
            return Ok(false);
        }
        let session_state = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).cloned()
        };
        if let Some(state_arc) = session_state {
            let mut state = state_arc.lock().unwrap_or_else(|e| e.into_inner());
            state.new_context_called = true;
            state.script = None;
            state.script_cursor = 0;
        }
        Ok(true)
    }

    fn is_alive(&self, s: &SessionHandle) -> bool {
        let guard = self.dead_sessions.lock().unwrap_or_else(|e| e.into_inner());
        !guard.contains(&s.id)
    }

    fn capabilities(&self) -> Capabilities {
        self.capabilities.clone()
    }

    fn confines_paths(&self) -> bool {
        self.confines_paths
    }

    async fn health(&self) -> Health {
        Health {
            available: true,
            message: None,
        }
    }
}
