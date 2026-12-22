//! The agent supervisor (plan §4.5; brief #004 decision 12).
//!
//! Owns every agent session and is the only component that starts, acquires, evicts,
//! recycles, or stops them.
//!
//! - **States:** `Starting → Idle ⇄ Busy → Stopping → Gone`, keyed by [`Binding`].
//! - **Acquire:** `acquire(binding, kind, need_clean) -> Lease { handle, generation, fresh }`
//!   atomic under one lock, never held across async calls or process starts.
//! - **Cap:** `max_resident_agents` counts `Starting`, `Busy`, `Draining`, `Idle`, and `Stopping`.
//! - **Eviction:** expired conversation first, then idle > `evict_prefer_idle_seconds`, then LRU.
//! - **Waiting:** when all slots are busy, waits up to `slot_wait_seconds` with running
//!   conversations prioritised ahead of new ones, or returns 503 `{"code":"no_agent_slot"}`.
//! - **Drain:** cancelled turns pass to a drain task releasing on turn end or after
//!   `cancel_grace_seconds` + kill.
//! - **Recycling:** after `recycle_after_turns` turns at the next Idle.
//! - **Clean context:** via `new_context` when supported, or session restart when not.

pub mod job;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::adapters::{Adapter, AgentEvent, AgentKind, Capabilities, SessionHandle, SessionSpec};
use crate::config::ServerConfig;
use crate::keying::{Binding, ConversationKey};

/// Current lifecycle state of a resident agent session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    /// A slot is reserved and the process is starting.
    Starting,
    /// Ready to serve turns, not currently busy.
    Idle,
    /// Actively serving a turn.
    Busy,
    /// Turn was cancelled and is draining.
    Draining,
    /// Stopping / being terminated.
    Stopping,
}

impl SessionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Busy => "busy",
            Self::Draining => "draining",
            Self::Stopping => "stopping",
        }
    }
}

/// One resident session, as [`Supervisor::sessions_snapshot`] reports it.
#[derive(Debug, Clone)]
pub struct SessionSnapshot {
    pub agent: String,
    pub profile: String,
    /// The first 16 hex characters of SHA-256 of the conversation key (as in the outcome log).
    pub conversation: String,
    pub state: SessionState,
    /// How long it has been idle; `None` unless it is idle.
    pub idle: Option<std::time::Duration>,
    pub turns: usize,
}

/// Errors returned by supervisor operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SupervisorError {
    #[error("no agent slot available")]
    NoAgentSlot,
    #[error("agent start timed out")]
    StartTimeout,
    #[error("agent start failed: {0}")]
    StartFailed(String),
    #[error("adapter not found for agent kind: {0:?}")]
    AdapterNotFound(AgentKind),
    #[error("adapter error: {0}")]
    AdapterError(String),
}

/// A resident session record owned by the supervisor.
struct SessionRecord {
    handle: Option<SessionHandle>,
    state: SessionState,
    generation: u64,
    kind: AgentKind,
    turns: usize,
    idle_since: Instant,
    last_active: Instant,
}

/// A waiter queued for an agent slot.
struct SlotWaiter {
    id: u64,
    has_prior_turn: bool,
    created_at: Instant,
    waker: oneshot::Sender<()>,
}

/// A waiter queued specifically for a busy/draining binding session.
struct BindingWaiter {
    id: u64,
    created_at: Instant,
    waker: oneshot::Sender<()>,
}

#[derive(Default)]
struct SupervisorState {
    sessions: HashMap<Binding, SessionRecord>,
    slot_waiters: Vec<SlotWaiter>,
    binding_waiters: HashMap<Binding, Vec<BindingWaiter>>,
    next_waiter_id: u64,
    conversation_turns: HashMap<ConversationKey, usize>,
    expired_conversations: HashSet<ConversationKey>,
}

/// Wakes the highest-priority slot waiter, skipping any dead/timed-out waiters.
fn wake_best_slot_waiter(state: &mut SupervisorState) {
    while !state.slot_waiters.is_empty() {
        let mut best_idx = 0;
        for i in 1..state.slot_waiters.len() {
            let best = &state.slot_waiters[best_idx];
            let curr = &state.slot_waiters[i];
            if (curr.has_prior_turn && !best.has_prior_turn)
                || (curr.has_prior_turn == best.has_prior_turn && curr.created_at < best.created_at)
            {
                best_idx = i;
            }
        }
        let waiter = state.slot_waiters.remove(best_idx);
        if waiter.waker.send(()).is_ok() {
            break;
        }
    }
}

/// Wakes the oldest waiter for a specific binding, skipping dead waiters.
/// Returns true if a live waiter was woken.
fn wake_binding_waiter(state: &mut SupervisorState, binding: &Binding) -> bool {
    if let Some(waiters) = state.binding_waiters.get_mut(binding) {
        while !waiters.is_empty() {
            let mut best_idx = 0;
            for i in 1..waiters.len() {
                if waiters[i].created_at < waiters[best_idx].created_at {
                    best_idx = i;
                }
            }
            let waiter = waiters.remove(best_idx);
            if waiter.waker.send(()).is_ok() {
                return true;
            }
        }
    }
    false
}

/// Wakes waiters when a binding session transitions to Idle.
fn wake_on_session_idle(state: &mut SupervisorState, binding: &Binding) {
    if !wake_binding_waiter(state, binding) {
        wake_best_slot_waiter(state);
    }
}

/// Wakes waiters when a session is removed (freeing a slot).
fn wake_on_session_removed(state: &mut SupervisorState, binding: &Binding) {
    wake_binding_waiter(state, binding);
    wake_best_slot_waiter(state);
}

/// Eviction score tuple: (tier, idle_since).
/// Tier 0 = expired conversation.
/// Tier 1 = idle >= evict_prefer_idle_seconds.
/// Tier 2 = idle < evict_prefer_idle_seconds.
/// Smaller is evicted first; within each tier, smaller `idle_since` (older) wins.
type EvictionScore = (u8, Instant);

fn pick_session_to_evict(state: &SupervisorState, evict_prefer_idle_seconds: u64) -> Option<Binding> {
    let mut best: Option<(&Binding, EvictionScore)> = None;
    let now = Instant::now();

    for (binding, session) in &state.sessions {
        if session.state != SessionState::Idle {
            continue;
        }
        let is_expired = state.expired_conversations.contains(&binding.key);
        let idle_secs = now.duration_since(session.idle_since).as_secs();

        let score = if is_expired {
            (0, session.idle_since)
        } else if idle_secs >= evict_prefer_idle_seconds {
            (1, session.idle_since)
        } else {
            (2, session.idle_since)
        };

        match best {
            None => best = Some((binding, score)),
            Some((_, best_score)) => {
                if score < best_score {
                    best = Some((binding, score));
                }
            }
        }
    }

    best.map(|(b, _)| b.clone())
}

pub struct SupervisorInner {
    pub config: ServerConfig,
    adapters: std::sync::RwLock<HashMap<AgentKind, Arc<dyn Adapter>>>,
    profile_extensions: std::sync::RwLock<HashMap<String, Vec<String>>>,
    state: std::sync::Mutex<SupervisorState>,
}

/// The process supervisor controlling all resident agent sessions.
#[derive(Clone)]
pub struct Supervisor {
    inner: Arc<SupervisorInner>,
}

/// Build the gateway's fixed protocol prompt for an agent session.
pub fn session_protocol_prompt(
    kind: &AgentKind,
    policy: crate::policy::PolicyLevel,
    confines_paths: bool,
    dirs: &[std::path::PathBuf],
) -> String {
    let own_tools = match kind {
        AgentKind::Claude => {
            crate::launch::launch_plan(crate::launch::NativeAgent::Claude, policy, false, dirs).own_tools
        }
        AgentKind::Pi => {
            crate::launch::launch_plan(crate::launch::NativeAgent::Pi, policy, confines_paths, dirs).own_tools
        }
        AgentKind::Agy => crate::adapters::agy_acp::agy_own_tools(policy),
        _ => Vec::new(),
    };
    crate::toolcall::protocol_prompt(&own_tools)
}

impl Supervisor {
    /// Create a supervisor with a single default adapter.
    pub fn new(config: ServerConfig, adapter: Arc<dyn Adapter>) -> Self {
        let mut adapters = HashMap::new();
        adapters.insert(adapter.kind(), adapter);
        Self::new_with_adapters(config, adapters)
    }

    /// Create a supervisor with a map of adapters by agent kind.
    pub fn new_with_adapters(config: ServerConfig, adapters: HashMap<AgentKind, Arc<dyn Adapter>>) -> Self {
        let inner = Arc::new(SupervisorInner {
            config: config.clone(),
            adapters: std::sync::RwLock::new(adapters),
            profile_extensions: std::sync::RwLock::new(HashMap::new()),
            state: std::sync::Mutex::new(SupervisorState::default()),
        });

        // Background idle-unload loop
        let sup_weak = Arc::downgrade(&inner);
        let idle_stop_secs = config.idle_stop_seconds;
        tokio::spawn(async move {
            let interval_secs = (idle_stop_secs / 10).clamp(1, 60);
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            loop {
                ticker.tick().await;
                let inner_arc = match sup_weak.upgrade() {
                    Some(a) => a,
                    None => break,
                };
                let supervisor = Supervisor { inner: inner_arc };
                let _ = supervisor.unload_idle().await;
            }
        });

        Self { inner }
    }

    /// Register or replace an adapter for an agent kind.
    pub fn register_adapter(&self, adapter: Arc<dyn Adapter>) {
        let mut adapters = self.inner.adapters.write().unwrap_or_else(|e| e.into_inner());
        adapters.insert(adapter.kind(), adapter);
    }

    /// Register extensions for a profile name.
    pub fn register_profile_extensions(&self, profile: impl Into<String>, extensions: Vec<String>) {
        let mut map = self
            .inner
            .profile_extensions
            .write()
            .unwrap_or_else(|e| e.into_inner());
        map.insert(profile.into(), extensions);
    }

    pub fn get_adapter(&self, kind: &AgentKind) -> Result<Arc<dyn Adapter>, SupervisorError> {
        let adapters = self.inner.adapters.read().unwrap_or_else(|e| e.into_inner());
        match adapters.get(kind) {
            Some(a) => Ok(a.clone()),
            None => Err(SupervisorError::AdapterNotFound(kind.clone())),
        }
    }

    pub fn get_capabilities(&self, kind: &AgentKind) -> Capabilities {
        let adapters = self.inner.adapters.read().unwrap_or_else(|e| e.into_inner());
        match adapters.get(kind) {
            Some(a) => a.capabilities(),
            None => Capabilities::default(),
        }
    }

    /// Acquire a session lease for the given binding and agent kind.
    ///
    /// If `need_clean` is true, attempts [`Adapter::new_context`] in-place,
    /// or restarts the session if unsupported.
    pub async fn acquire(
        &self,
        binding: &Binding,
        kind: AgentKind,
        need_clean: bool,
    ) -> Result<Lease, SupervisorError> {
        self.get_adapter(&kind)?;
        let deadline = Instant::now() + std::time::Duration::from_secs(self.inner.config.slot_wait_seconds);
        let mut original_created_at: Option<Instant> = None;

        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(SupervisorError::NoAgentSlot);
            }
            let waiter_created_at = original_created_at.unwrap_or(now);
            original_created_at = Some(waiter_created_at);

            enum Action {
                ReuseIdle {
                    handle: SessionHandle,
                    generation: u64,
                },
                CleanIdle {
                    handle: SessionHandle,
                    old_kind: AgentKind,
                    generation: u64,
                },
                RecycleIdle {
                    handle: SessionHandle,
                    old_kind: AgentKind,
                },
                ReplaceMismatchKind {
                    handle: SessionHandle,
                    old_kind: AgentKind,
                },
                StartNew {
                    generation: u64,
                },
                EvictAndStartNew {
                    evict_binding: Binding,
                    evict_handle: SessionHandle,
                    evict_kind: AgentKind,
                },
                WaitBinding {
                    rx: oneshot::Receiver<()>,
                    waiter_id: u64,
                },
                WaitSlot {
                    rx: oneshot::Receiver<()>,
                    waiter_id: u64,
                },
            }

            let action = {
                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());

                if let Some(record) = state.sessions.get_mut(binding) {
                    match record.state {
                        SessionState::Starting
                        | SessionState::Busy
                        | SessionState::Draining
                        | SessionState::Stopping => {
                            let (tx, rx) = oneshot::channel();
                            let id = state.next_waiter_id;
                            state.next_waiter_id += 1;
                            state
                                .binding_waiters
                                .entry(binding.clone())
                                .or_default()
                                .push(BindingWaiter {
                                    id,
                                    created_at: waiter_created_at,
                                    waker: tx,
                                });
                            Action::WaitBinding { rx, waiter_id: id }
                        }
                        SessionState::Idle => {
                            let handle = match &record.handle {
                                Some(h) => h.clone(),
                                None => {
                                    return Err(SupervisorError::AdapterError(
                                        "idle session missing handle".into(),
                                    ));
                                }
                            };

                            let is_alive = {
                                let adapters = self.inner.adapters.read().unwrap_or_else(|e| e.into_inner());
                                adapters
                                    .get(&record.kind)
                                    .map(|a| a.is_alive(&handle))
                                    .unwrap_or(false)
                            };

                            if !is_alive {
                                let old_handle = handle.clone();
                                let old_kind = record.kind.clone();
                                let old_adapter = {
                                    let adapters =
                                        self.inner.adapters.read().unwrap_or_else(|e| e.into_inner());
                                    adapters.get(&old_kind).cloned()
                                };
                                tokio::spawn(async move {
                                    if let Some(a) = old_adapter {
                                        let _ = a.stop(old_handle).await;
                                    }
                                });

                                let new_gen = record.generation + 1;
                                record.handle = None;
                                record.state = SessionState::Starting;
                                record.generation = new_gen;
                                record.kind = kind.clone();
                                record.turns = 0;
                                record.idle_since = Instant::now();
                                record.last_active = Instant::now();
                                Action::StartNew { generation: new_gen }
                            } else {
                                let old_kind = record.kind.clone();
                                if record.kind != kind {
                                    record.state = SessionState::Stopping;
                                    Action::ReplaceMismatchKind { handle, old_kind }
                                } else {
                                    let caps = self.get_capabilities(&kind);
                                    if record.turns >= caps.recycle_after_turns {
                                        record.state = SessionState::Stopping;
                                        Action::RecycleIdle { handle, old_kind }
                                    } else if need_clean {
                                        record.state = SessionState::Busy;
                                        Action::CleanIdle {
                                            handle,
                                            old_kind,
                                            generation: record.generation,
                                        }
                                    } else {
                                        record.state = SessionState::Busy;
                                        Action::ReuseIdle {
                                            handle,
                                            generation: record.generation,
                                        }
                                    }
                                }
                            }
                        }
                    }
                } else {
                    let max_resident = self.inner.config.max_resident_agents as usize;
                    if state.sessions.len() < max_resident {
                        state.sessions.insert(
                            binding.clone(),
                            SessionRecord {
                                handle: None,
                                state: SessionState::Starting,
                                generation: 1,
                                kind: kind.clone(),
                                turns: 0,
                                idle_since: Instant::now(),
                                last_active: Instant::now(),
                            },
                        );
                        Action::StartNew { generation: 1 }
                    } else if let Some(evict_binding) =
                        pick_session_to_evict(&state, self.inner.config.evict_prefer_idle_seconds)
                    {
                        let evict_record = match state.sessions.get_mut(&evict_binding) {
                            Some(r) => r,
                            None => continue,
                        };
                        evict_record.state = SessionState::Stopping;
                        let evict_handle = match &evict_record.handle {
                            Some(h) => h.clone(),
                            None => {
                                return Err(SupervisorError::AdapterError(
                                    "evict session missing handle".into(),
                                ));
                            }
                        };
                        let evict_kind = evict_record.kind.clone();

                        Action::EvictAndStartNew {
                            evict_binding,
                            evict_handle,
                            evict_kind,
                        }
                    } else {
                        let (tx, rx) = oneshot::channel();
                        let id = state.next_waiter_id;
                        state.next_waiter_id += 1;
                        let has_prior_turn =
                            state.conversation_turns.get(&binding.key).copied().unwrap_or(0) > 0;
                        state.slot_waiters.push(SlotWaiter {
                            id,
                            has_prior_turn,
                            created_at: waiter_created_at,
                            waker: tx,
                        });
                        Action::WaitSlot { rx, waiter_id: id }
                    }
                }
            };

            match action {
                Action::WaitBinding { rx, waiter_id } => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    match tokio::time::timeout(remaining, rx).await {
                        Ok(Ok(())) => continue,
                        _ => {
                            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(waiters) = state.binding_waiters.get_mut(binding) {
                                waiters.retain(|w| w.id != waiter_id);
                            }
                            return Err(SupervisorError::NoAgentSlot);
                        }
                    }
                }
                Action::WaitSlot { rx, waiter_id } => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    match tokio::time::timeout(remaining, rx).await {
                        Ok(Ok(())) => continue,
                        _ => {
                            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                            state.slot_waiters.retain(|w| w.id != waiter_id);
                            return Err(SupervisorError::NoAgentSlot);
                        }
                    }
                }
                Action::ReuseIdle { handle, generation } => {
                    {
                        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.expired_conversations.remove(&binding.key);
                    }
                    return Ok(Lease::new(
                        self.inner.clone(),
                        binding.clone(),
                        handle,
                        generation,
                        false,
                    ));
                }
                Action::CleanIdle {
                    handle,
                    old_kind,
                    generation,
                } => {
                    let adapter = self.get_adapter(&old_kind)?;
                    let clean_timeout =
                        std::time::Duration::from_secs(self.inner.config.start_timeout_seconds);
                    let clean_res = tokio::time::timeout(clean_timeout, adapter.new_context(&handle)).await;
                    match clean_res {
                        Ok(Ok(true)) => {
                            {
                                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                                state.expired_conversations.remove(&binding.key);
                            }
                            return Ok(Lease::new(
                                self.inner.clone(),
                                binding.clone(),
                                handle,
                                generation,
                                true,
                            ));
                        }
                        _ => {
                            let _ = adapter.stop(handle).await;
                            let new_gen = generation + 1;
                            {
                                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(record) = state.sessions.get_mut(binding) {
                                    record.state = SessionState::Starting;
                                    record.handle = None;
                                    record.generation = new_gen;
                                    record.turns = 0;
                                }
                            }
                            return self.start_and_lease(binding, &kind, new_gen).await;
                        }
                    }
                }
                Action::RecycleIdle { handle, old_kind }
                | Action::ReplaceMismatchKind { handle, old_kind } => {
                    let adapter = self.get_adapter(&old_kind)?;
                    let _ = adapter.stop(handle).await;
                    {
                        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.sessions.remove(binding);
                        wake_on_session_removed(&mut state, binding);
                    }
                    continue;
                }
                Action::EvictAndStartNew {
                    evict_binding,
                    evict_handle,
                    evict_kind,
                } => {
                    if let Ok(evict_adapter) = self.get_adapter(&evict_kind) {
                        let _ = evict_adapter.stop(evict_handle).await;
                    }
                    let maybe_gen = {
                        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.sessions.remove(&evict_binding);
                        wake_on_session_removed(&mut state, &evict_binding);

                        let max_resident = self.inner.config.max_resident_agents as usize;
                        if state.sessions.len() < max_resident && !state.sessions.contains_key(binding) {
                            state.sessions.insert(
                                binding.clone(),
                                SessionRecord {
                                    handle: None,
                                    state: SessionState::Starting,
                                    generation: 1,
                                    kind: kind.clone(),
                                    turns: 0,
                                    idle_since: Instant::now(),
                                    last_active: Instant::now(),
                                },
                            );
                            Some(1)
                        } else {
                            None
                        }
                    };

                    match maybe_gen {
                        Some(generation) => {
                            return self.start_and_lease(binding, &kind, generation).await;
                        }
                        None => continue,
                    }
                }
                Action::StartNew { generation } => {
                    return self.start_and_lease(binding, &kind, generation).await;
                }
            }
        }
    }

    async fn start_and_lease(
        &self,
        binding: &Binding,
        kind: &AgentKind,
        generation: u64,
    ) -> Result<Lease, SupervisorError> {
        let adapter = self.get_adapter(kind)?;
        let protocol_prompt = Some(session_protocol_prompt(
            kind,
            binding.policy,
            adapter.confines_paths(),
            &binding.dirs,
        ));
        let extensions = self
            .inner
            .profile_extensions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&binding.key.profile)
            .cloned()
            .unwrap_or_default();
        let spec = SessionSpec {
            system_prompt: None,
            tool_policy: binding.policy,
            binding: Some(binding.clone()),
            dirs: binding.dirs.clone(),
            protocol_prompt,
            extensions,
        };
        let timeout_duration = std::time::Duration::from_secs(self.inner.config.start_timeout_seconds);

        let start_time = Instant::now();
        match tokio::time::timeout(timeout_duration, adapter.start(&spec)).await {
            Ok(Ok(handle)) => {
                let elapsed = start_time.elapsed();
                tracing::info!(
                    agent = %kind,
                    generation,
                    elapsed_ms = elapsed.as_millis(),
                    "session started"
                );
                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                state.expired_conversations.remove(&binding.key);
                if let Some(record) = state.sessions.get_mut(binding) {
                    record.state = SessionState::Busy;
                    record.handle = Some(handle.clone());
                    record.generation = generation;
                    record.last_active = Instant::now();
                }
                Ok(Lease::new(
                    self.inner.clone(),
                    binding.clone(),
                    handle,
                    generation,
                    true,
                ))
            }
            Ok(Err(e)) => {
                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                state.sessions.remove(binding);
                wake_on_session_removed(&mut state, binding);
                Err(SupervisorError::StartFailed(e.to_string()))
            }
            Err(_) => {
                let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                state.sessions.remove(binding);
                wake_on_session_removed(&mut state, binding);
                Err(SupervisorError::StartTimeout)
            }
        }
    }

    /// Stop sessions that have been idle longer than `idle_stop_seconds`.
    pub async fn unload_idle(&self) -> usize {
        let now = Instant::now();
        let idle_limit_secs = self.inner.config.idle_stop_seconds;

        let to_stop: Vec<(Binding, SessionHandle, AgentKind)> = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut candidates = Vec::new();
            for (binding, session) in &mut state.sessions {
                if session.state == SessionState::Idle
                    && now.duration_since(session.idle_since).as_secs() >= idle_limit_secs
                    && let Some(handle) = session.handle.clone()
                {
                    session.state = SessionState::Stopping;
                    candidates.push((binding.clone(), handle, session.kind.clone()));
                }
            }
            candidates
        };

        let count = to_stop.len();
        for (binding, handle, kind) in to_stop {
            let start_time = Instant::now();
            if let Ok(adapter) = self.get_adapter(&kind) {
                let _ = adapter.stop(handle).await;
            }
            let elapsed = start_time.elapsed();
            tracing::info!(
                agent = %kind,
                elapsed_ms = elapsed.as_millis(),
                "session stopped"
            );
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.sessions.remove(&binding);
            wake_on_session_removed(&mut state, &binding);
        }
        count
    }

    /// Inform the supervisor that a conversation key has expired.
    ///
    /// The conversation holds no process; marking it here places any resident
    /// sessions belonging to it at the front of the eviction queue.
    pub fn mark_conversation_expired(&self, key: &ConversationKey) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expired_conversations.insert(key.clone());
    }

    /// Prune bookkeeping state for a conversation key if it has no resident sessions.
    pub fn prune_conversation_state(&self, key: &ConversationKey) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let has_resident = state.sessions.keys().any(|b| &b.key == key);
        if !has_resident {
            state.expired_conversations.remove(key);
            state.conversation_turns.remove(key);
        }
    }

    /// Prune expired conversation bookkeeping for all keys that have no resident sessions.
    pub fn prune_expired_conversations(&self) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let resident_keys: HashSet<ConversationKey> = state.sessions.keys().map(|b| b.key.clone()).collect();
        state.expired_conversations.retain(|k| resident_keys.contains(k));
        let SupervisorState {
            conversation_turns,
            expired_conversations,
            ..
        } = &mut *state;
        conversation_turns.retain(|k, _| resident_keys.contains(k) || !expired_conversations.contains(k));
    }

    /// Check if a conversation key is marked as expired.
    pub fn is_conversation_expired(&self, key: &ConversationKey) -> bool {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.expired_conversations.contains(key)
    }

    /// Return total turns recorded for a conversation key.
    pub fn conversation_turns(&self, key: &ConversationKey) -> Option<usize> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.conversation_turns.get(key).copied()
    }

    /// Check if an event's generation matches the active generation for this binding.
    pub fn is_current_generation(&self, binding: &Binding, generation: u64) -> bool {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        match state.sessions.get(binding) {
            Some(record) => record.generation == generation,
            None => false,
        }
    }

    /// Drop an event if its generation does not match the session's current generation.
    pub fn filter_event(&self, binding: &Binding, generation: u64, event: AgentEvent) -> Option<AgentEvent> {
        if self.is_current_generation(binding, generation) {
            Some(event)
        } else {
            None
        }
    }

    /// Return a sender that forwards events only if generation matches the session's generation.
    pub fn wrap_event_channel(
        &self,
        binding: Binding,
        generation: u64,
        out: mpsc::Sender<AgentEvent>,
    ) -> mpsc::Sender<AgentEvent> {
        let (tx, mut rx) = mpsc::channel::<AgentEvent>(64);
        let supervisor = self.clone();
        tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                if let Some(forward_event) = supervisor.filter_event(&binding, generation, event)
                    && out.send(forward_event).await.is_err()
                {
                    break;
                }
            }
        });
        tx
    }

    /// Return the count of resident sessions (Starting, Idle, Busy, Draining, Stopping).
    pub fn resident_count(&self) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sessions.len()
    }

    /// Every resident session. Copies under the state lock and changes nothing.
    pub fn sessions_snapshot(&self) -> Vec<SessionSnapshot> {
        let records: Vec<(ConversationKey, AgentKind, SessionState, Instant, usize)> = {
            let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state
                .sessions
                .iter()
                .map(|(b, r)| (b.key.clone(), r.kind.clone(), r.state, r.idle_since, r.turns))
                .collect()
        };
        let mut out: Vec<SessionSnapshot> = records
            .into_iter()
            .map(|(key, kind, state, idle_since, turns)| SessionSnapshot {
                agent: kind.to_string(),
                conversation: crate::keying::sha256_hex(key.key.as_bytes())[..16].to_string(),
                profile: key.profile,
                state,
                idle: (state == SessionState::Idle).then(|| idle_since.elapsed()),
                turns,
            })
            .collect();
        out.sort_by(|a, b| {
            (&a.profile, &a.conversation, &a.agent).cmp(&(&b.profile, &b.conversation, &b.agent))
        });
        out
    }

    /// Return the current state of a binding's session, if present.
    pub fn session_state(&self, binding: &Binding) -> Option<SessionState> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sessions.get(binding).map(|r| r.state)
    }

    /// Return the active generation of a binding's session, if present.
    pub fn generation(&self, binding: &Binding) -> Option<u64> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sessions.get(binding).map(|r| r.generation)
    }

    /// Return the turn count of a binding's session, if present.
    pub fn session_turns(&self, binding: &Binding) -> Option<usize> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.sessions.get(binding).map(|r| r.turns)
    }
}

/// An exclusive lease on an agent session for the duration of one turn.
pub struct Lease {
    pub handle: SessionHandle,
    pub generation: u64,
    pub fresh: bool,
    binding: Binding,
    supervisor: Arc<SupervisorInner>,
    draining: bool,
}

impl Lease {
    fn new(
        supervisor: Arc<SupervisorInner>,
        binding: Binding,
        handle: SessionHandle,
        generation: u64,
        fresh: bool,
    ) -> Self {
        Self {
            handle,
            generation,
            fresh,
            binding,
            supervisor,
            draining: false,
        }
    }

    #[doc(hidden)]
    pub fn clone_for_test(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            generation: self.generation,
            fresh: self.fresh,
            binding: self.binding.clone(),
            supervisor: self.supervisor.clone(),
            draining: self.draining,
        }
    }

    /// Convert this lease into a background drain task after a cancellation.
    ///
    /// The drain task keeps the slot reserved as [`SessionState::Draining`].
    /// It releases to [`SessionState::Idle`] if `turn_done` resolves before
    /// `cancel_grace_seconds`, or terminates the session via [`Adapter::stop`]
    /// if the grace period expires.
    pub fn into_drain<F>(mut self, turn_done: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.draining = true;
        let binding = self.binding.clone();
        let handle = self.handle.clone();
        let supervisor = self.supervisor.clone();
        let generation = self.generation;

        {
            let mut state = supervisor.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(record) = state.sessions.get_mut(&binding) {
                if record.generation != generation {
                    return;
                }
                record.state = SessionState::Draining;
            }
        }

        let grace_duration = std::time::Duration::from_secs(supervisor.config.cancel_grace_seconds);

        tokio::spawn(async move {
            tokio::select! {
                _ = turn_done => {
                    let mut state = supervisor.state.lock().unwrap_or_else(|e| e.into_inner());
                    let is_match = match state.sessions.get(&binding) {
                        Some(record) => record.generation == generation,
                        None => false,
                    };
                    if !is_match {
                        return;
                    }

                    state.conversation_turns
                        .entry(binding.key.clone())
                        .and_modify(|c| *c += 1)
                        .or_insert(1);

                    if let Some(record) = state.sessions.get_mut(&binding) {
                        record.turns += 1;
                        record.last_active = Instant::now();
                        record.idle_since = Instant::now();

                        let adapter_opt = {
                            let adapters = supervisor.adapters.read().unwrap_or_else(|e| e.into_inner());
                            adapters.get(&record.kind).cloned()
                        };
                        let recycle_after = match adapter_opt {
                            Some(ref a) => a.capabilities().recycle_after_turns,
                            None => usize::MAX,
                        };

                        if record.turns >= recycle_after {
                            record.state = SessionState::Stopping;
                            let h = handle.clone();
                            let sup_clone = supervisor.clone();
                            let b_clone = binding.clone();
                            tokio::spawn(async move {
                                if let Some(adapter) = adapter_opt {
                                    let _ = adapter.stop(h).await;
                                }
                                let mut s = sup_clone.state.lock().unwrap_or_else(|e| e.into_inner());
                                if matches!(s.sessions.get(&b_clone), Some(rec) if rec.generation == generation) {
                                    s.sessions.remove(&b_clone);
                                    wake_on_session_removed(&mut s, &b_clone);
                                }
                            });
                        } else {
                            record.state = SessionState::Idle;
                            wake_on_session_idle(&mut state, &binding);
                        }
                    }
                }
                _ = tokio::time::sleep(grace_duration) => {
                    let adapter_opt = {
                        let adapters = supervisor.adapters.read().unwrap_or_else(|e| e.into_inner());
                        let state = supervisor.state.lock().unwrap_or_else(|e| e.into_inner());
                        match state.sessions.get(&binding) {
                            Some(r) if r.generation == generation => adapters.get(&r.kind).cloned(),
                            _ => None,
                        }
                    };

                    if let Some(adapter) = adapter_opt {
                        let _ = adapter.stop(handle).await;
                    }

                    let mut state = supervisor.state.lock().unwrap_or_else(|e| e.into_inner());
                    if matches!(state.sessions.get(&binding), Some(record) if record.generation == generation) {
                        state.sessions.remove(&binding);
                        wake_on_session_removed(&mut state, &binding);
                    }
                }
            }
        });
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.draining {
            return;
        }

        let mut state = self.supervisor.state.lock().unwrap_or_else(|e| e.into_inner());
        let is_match = match state.sessions.get(&self.binding) {
            Some(record) => record.generation == self.generation,
            None => false,
        };
        if !is_match {
            return;
        }

        state
            .conversation_turns
            .entry(self.binding.key.clone())
            .and_modify(|c| *c += 1)
            .or_insert(1);

        if let Some(record) = state.sessions.get_mut(&self.binding) {
            record.turns += 1;
            record.last_active = Instant::now();
            record.idle_since = Instant::now();

            let adapter_opt = {
                let adapters = self.supervisor.adapters.read().unwrap_or_else(|e| e.into_inner());
                adapters.get(&record.kind).cloned()
            };
            let recycle_after = match adapter_opt {
                Some(ref a) => a.capabilities().recycle_after_turns,
                None => usize::MAX,
            };

            if record.turns >= recycle_after {
                record.state = SessionState::Stopping;
                let h = self.handle.clone();
                let sup_clone = self.supervisor.clone();
                let b_clone = self.binding.clone();
                let generation = self.generation;
                tokio::spawn(async move {
                    if let Some(adapter) = adapter_opt {
                        let _ = adapter.stop(h).await;
                    }
                    let mut s = sup_clone.state.lock().unwrap_or_else(|e| e.into_inner());
                    if matches!(s.sessions.get(&b_clone), Some(rec) if rec.generation == generation) {
                        s.sessions.remove(&b_clone);
                        wake_on_session_removed(&mut s, &b_clone);
                    }
                });
            } else {
                record.state = SessionState::Idle;
                wake_on_session_idle(&mut state, &self.binding);
            }
        }
    }
}
