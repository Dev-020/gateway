//! The router: which agent answers a turn (plan §4.4).
//!
//! [`route`] is pure: it takes everything it needs in a [`RouteInput`] and returns a choice, so its
//! tests need no processes. [`HealthCache`] holds each kind's health for 30 s, because
//! [`Adapter::health`] walks `PATH` and the file system.
//!
//! Order: override, pin, filter (allowed, healthy, takes the media, big enough), the [`Decider`],
//! `default_agent`, then the first survivor in `allowed_agents` order.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::adapters::{Adapter, AgentKind, Capabilities, Modality};
use crate::subscriptions::oauth::{FolderAccess, SystemFolderAccess};

/// Filename of the persisted cooldowns file under `<data-dir>`.
pub const COOLDOWNS_FILENAME: &str = "agent-cooldowns.json";

/// How long a kind's health is trusted.
pub const HEALTH_TTL: Duration = Duration::from_secs(30);

/// Default upper cap on any agent cooldown length (2 hours).
pub const DEFAULT_COOLDOWN_MAX_SECONDS: u64 = 7200;

/// The time source for the health cache and agent cooldowns (injectable for tests).
pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Wall-clock source for persisted cooldown timestamps (injectable for tests).
pub type WallClock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// One persisted cooldown entry in `agent-cooldowns.json`. Holds no error text or tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedCooldown {
    pub code: String,
    pub count: u32,
    /// Unix epoch seconds when the cooldown ends.
    pub ends_at: u64,
}

/// Settings for per-agent cooldowns after a failure.
#[derive(Debug, Clone)]
pub struct CooldownConfig {
    pub enabled: bool,
    pub max_duration: Duration,
}

impl Default for CooldownConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_duration: Duration::from_secs(DEFAULT_COOLDOWN_MAX_SECONDS),
        }
    }
}

/// First length and maximum length for a failure code, or `None` when the code does not cool an
/// agent down (`context_length`, `tool_call_malformed`, or non-failure codes).
pub fn cooldown_policy(code: &str) -> Option<(&'static str, Duration, Duration)> {
    let (canonical, first_secs, max_secs) = match code {
        "quota" => ("quota", 15 * 60, 2 * 60 * 60),
        "auth" => ("auth", 5 * 60, 60 * 60),
        "rate_limit" => ("rate_limit", 60, 30 * 60),
        "provider_error" => ("provider_error", 60, 10 * 60),
        "network" => ("network", 60, 10 * 60),
        "process_exited" => ("process_exited", 60, 10 * 60),
        "start_failed" => ("start_failed", 60, 10 * 60),
        "start_timeout" => ("start_timeout", 60, 10 * 60),
        "other" => ("other", 60, 5 * 60),
        _ => return None,
    };
    Some((
        canonical,
        Duration::from_secs(first_secs),
        Duration::from_secs(max_secs),
    ))
}

/// Active cooldown state of one agent as the router sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CooldownInfo {
    /// Fixed failure code from `outcome::failure_code`.
    pub code: String,
    /// Remaining wait (`Duration::ZERO` while a trial request is in flight).
    pub remaining: Duration,
    /// Consecutive failures that triggered this cooldown.
    pub count: u32,
    /// True while one trial request is currently running for this agent.
    pub trial_in_flight: bool,
}

/// An agent skipped by the router because it is cooling down.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedCooling {
    pub kind: AgentKind,
    pub code: String,
}

pub fn format_remaining(d: Duration) -> String {
    let secs = if d.is_zero() {
        0
    } else {
        d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0))
    };
    if secs >= 3600 {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h {m}m")
        }
    } else if secs > 3540 {
        "1h".to_string()
    } else if secs >= 60 {
        format!("{}m", secs.div_ceil(60))
    } else {
        format!("{secs}s")
    }
}

/// One agent kind as the router sees it.
#[derive(Debug, Clone)]
pub struct AgentView {
    pub kind: AgentKind,
    pub capabilities: Capabilities,
    /// From the health cache.
    pub healthy: bool,
    /// Active cooldown (`remaining > 0` or `trial_in_flight`).
    pub cooldown: Option<CooldownInfo>,
}

/// What the request needs of an agent.
#[derive(Debug, Clone, Default)]
pub struct RequestTraits {
    /// The non-text media of the request (see [`request_media`]).
    pub media: BTreeSet<Modality>,
    /// See [`estimate_tokens`].
    pub estimated_tokens: usize,
}

/// Everything [`route`] decides from.
#[derive(Debug, Clone)]
pub struct RouteInput {
    /// The model name clients see (`orion`), for messages.
    pub model_name: String,
    /// The profile's `allowed_agents`, in order.
    pub allowed: Vec<AgentKind>,
    pub default_agent: Option<AgentKind>,
    /// `orion/<agent>`.
    pub override_kind: Option<AgentKind>,
    /// The conversation branch's current agent.
    pub pin: Option<AgentKind>,
    pub traits: RequestTraits,
    /// Capabilities and health of the kinds that may matter.
    pub agents: Vec<AgentView>,
}

/// The agent chosen for a turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteChoice {
    pub kind: AgentKind,
    /// Why, for the debug log (and the outcome log, later).
    pub reason: String,
    /// The pin was set and this is a different kind: the history is rebuilt for the new agent.
    pub moved_pin: bool,
    /// Agents that were actually passed over because they were marked unhealthy (not cooling).
    pub skipped_unhealthy: Vec<AgentKind>,
    /// Agents that were actually passed over because they were cooling down.
    pub skipped_cooling: Vec<SkippedCooling>,
}

/// Why no agent was chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoAgentCause {
    /// Every allowed agent is unhealthy or too small: a 503 `no_agent_available`.
    Unavailable,
    /// The request's media can't be taken: a 400 `unsupported_content`.
    UnsupportedMedia,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoAgent {
    pub reason: String,
    pub cause: NoAgentCause,
}

/// The hook for a smarter chooser (Tev, #008). It sees the survivors of the filter, in order.
pub trait Decider: Send + Sync {
    fn decide(&self, candidates: &[AgentKind], input: &RouteInput) -> Option<AgentKind>;
}

/// v1's decider: no opinion.
pub struct DefaultDecider;

impl Decider for DefaultDecider {
    fn decide(&self, _candidates: &[AgentKind], _input: &RouteInput) -> Option<AgentKind> {
        None
    }
}

/// A kind's view, or an optimistic default for a kind nobody described (no adapter registered:
/// starting it fails with its own error, as before).
fn view_of(input: &RouteInput, kind: &AgentKind) -> AgentView {
    input
        .agents
        .iter()
        .find(|a| &a.kind == kind)
        .cloned()
        .unwrap_or_else(|| AgentView {
            kind: kind.clone(),
            capabilities: Capabilities::default(),
            healthy: true,
            cooldown: None,
        })
}

fn join_media(media: &[Modality]) -> String {
    media
        .iter()
        .map(Modality::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// The request's media that `kind` can't take.
fn missing_media(input: &RouteInput, kind: &AgentKind) -> Vec<Modality> {
    let caps = view_of(input, kind).capabilities;
    input
        .traits
        .media
        .iter()
        .copied()
        .filter(|m| !caps.takes(*m))
        .collect()
}

/// Why `kind` fails the filter (allowed, healthy, takes the media, big enough), if it does.
fn problem(input: &RouteInput, kind: &AgentKind) -> Option<String> {
    if !input.allowed.contains(kind) {
        return Some(format!("{kind} is not allowed for this profile"));
    }
    let v = view_of(input, kind);
    if let Some(cd) = &v.cooldown {
        return if cd.trial_in_flight {
            Some(format!("{kind} is cooling ({}, trial in flight)", cd.code))
        } else {
            Some(format!(
                "{kind} is cooling ({}, {} left)",
                cd.code,
                format_remaining(cd.remaining)
            ))
        };
    }
    if !v.healthy {
        return Some(format!("{kind} is unhealthy"));
    }
    let missing = missing_media(input, kind);
    if !missing.is_empty() {
        return Some(format!("{kind} can't take {}", join_media(&missing)));
    }
    if v.capabilities.context_tokens < input.traits.estimated_tokens {
        return Some(format!(
            "{kind}'s context ({} tokens) is below the request's estimate ({})",
            v.capabilities.context_tokens, input.traits.estimated_tokens
        ));
    }
    None
}

/// The allowed agents (other than `except`) that take every medium of the request.
fn agents_taking_media(input: &RouteInput, except: Option<&AgentKind>) -> Vec<AgentKind> {
    input
        .allowed
        .iter()
        .filter(|k| Some(*k) != except && missing_media(input, k).is_empty())
        .cloned()
        .collect()
}

/// A text-first list of what an agent takes, for messages: `[text, image]`.
fn input_list(caps: &Capabilities) -> String {
    let mut all = vec![Modality::Text];
    all.extend(caps.input.iter().copied().filter(|m| *m != Modality::Text));
    format!("[{}]", join_media(&all))
}

/// The refusal for an override that can't take the request's media.
fn media_refusal(input: &RouteInput, kind: &AgentKind) -> NoAgent {
    let missing = join_media(&missing_media(input, kind));
    let caps = view_of(input, kind).capabilities;
    let others = agents_taking_media(input, Some(kind));
    let suggestion = if others.is_empty() {
        "No other allowed agent can take it".to_string()
    } else {
        let names: Vec<String> = others
            .iter()
            .map(|k| format!("{}/{k}", input.model_name))
            .collect();
        format!("Use {}, which can", names.join(" or "))
    };
    NoAgent {
        reason: format!(
            "{}/{kind} can't take {missing} input (its capabilities.input is {}). {suggestion}, or set capabilities.input for {kind} if its model supports {missing} input.",
            input.model_name,
            input_list(&caps),
        ),
        cause: NoAgentCause::UnsupportedMedia,
    }
}

/// Choose the agent for a turn.
pub fn route(input: &RouteInput, decider: &dyn Decider) -> Result<RouteChoice, NoAgent> {
    // `fake` is a test agent: it is a candidate only when the request names it or it is the
    // profile's only allowed agent. Everywhere else (default, first available, escalation, a
    // kept pin) it is as if the profile didn't allow it.
    let named_fake = input.override_kind.as_ref() == Some(&AgentKind::Fake);
    let narrowed;
    let input = if !named_fake && input.allowed.len() > 1 && input.allowed.contains(&AgentKind::Fake) {
        let mut n = input.clone();
        n.allowed.retain(|k| *k != AgentKind::Fake);
        narrowed = n;
        &narrowed
    } else {
        input
    };
    let moved = |kind: &AgentKind| input.pin.as_ref().is_some_and(|p| p != kind);

    // 1. The override wins, except that media the agent can't take is refused.
    if let Some(o) = &input.override_kind
        && input.allowed.contains(o)
    {
        if !missing_media(input, o).is_empty() {
            return Err(media_refusal(input, o));
        }
        return Ok(RouteChoice {
            kind: o.clone(),
            reason: format!("override: {o}"),
            moved_pin: moved(o),
            skipped_unhealthy: Vec::new(),
            skipped_cooling: Vec::new(),
        });
    }

    // 2. The pin stays while it passes the filter.
    let mut pin_problem = None;
    if let Some(p) = &input.pin {
        match problem(input, p) {
            None => {
                return Ok(RouteChoice {
                    kind: p.clone(),
                    reason: format!("pin kept: {p}"),
                    moved_pin: false,
                    skipped_unhealthy: Vec::new(),
                    skipped_cooling: Vec::new(),
                });
            }
            Some(why) => pin_problem = Some(why),
        }
    }

    // 3. The filter.
    let survivors: Vec<AgentKind> = input
        .allowed
        .iter()
        .filter(|k| problem(input, k).is_none())
        .cloned()
        .collect();
    let (kind, via) = if survivors.is_empty() {
        // Soft "last not removed": a cooldown never refuses a request by itself. If every
        // candidate that takes the media and fits the context is cooling, try the one whose
        // cooldown ends first.
        let best_cooling = input
            .allowed
            .iter()
            .filter_map(|k| {
                let v = view_of(input, k);
                let cd = v.cooldown?;
                if !missing_media(input, k).is_empty() {
                    return None;
                }
                if v.capabilities.context_tokens < input.traits.estimated_tokens {
                    return None;
                }
                Some((k, cd))
            })
            .min_by_key(|(_, cd)| (cd.trial_in_flight, cd.remaining));

        if let Some((k, cd)) = best_cooling {
            let k = k.clone();
            let mut skipped_unhealthy = Vec::new();
            let mut skipped_cooling = Vec::new();
            let mut push_if_skipped = |cand: &AgentKind| {
                if !input.allowed.contains(cand) {
                    return;
                }
                let v = view_of(input, cand);
                if let Some(c) = v.cooldown {
                    if !skipped_cooling.iter().any(|s: &SkippedCooling| &s.kind == cand) {
                        skipped_cooling.push(SkippedCooling {
                            kind: cand.clone(),
                            code: c.code,
                        });
                    }
                } else if !v.healthy && !skipped_unhealthy.contains(cand) {
                    skipped_unhealthy.push(cand.clone());
                }
            };
            if let Some(p) = &input.pin
                && p != &k
            {
                push_if_skipped(p);
            }
            if let Some(d) = &input.default_agent
                && d != &k
            {
                push_if_skipped(d);
            }
            for cand in &input.allowed {
                if cand == &k {
                    break;
                }
                push_if_skipped(cand);
            }
            let reason = match (&input.pin, pin_problem) {
                (Some(p), Some(why)) if p != &k => {
                    format!(
                        "pin moved: {why}; all candidates cooling; trying {k} (ends first, {})",
                        cd.code
                    )
                }
                _ => format!("all candidates cooling; trying {k} (ends first, {})", cd.code),
            };
            return Ok(RouteChoice {
                moved_pin: moved(&k),
                kind: k,
                reason,
                skipped_unhealthy,
                skipped_cooling,
            });
        }

        if !input.traits.media.is_empty() && agents_taking_media(input, None).is_empty() {
            let agents: Vec<String> = input
                .allowed
                .iter()
                .map(|k| format!("{k} {}", input_list(&view_of(input, k).capabilities)))
                .collect();
            let media: Vec<Modality> = input.traits.media.iter().copied().collect();
            return Err(NoAgent {
                reason: format!(
                    "No allowed agent can take {} input (allowed: {}). Set capabilities.input for an agent whose model supports it.",
                    join_media(&media),
                    agents.join(", ")
                ),
                cause: NoAgentCause::UnsupportedMedia,
            });
        }
        let why: Vec<String> = input.allowed.iter().filter_map(|k| problem(input, k)).collect();
        return Err(NoAgent {
            reason: format!("no agent available: {}", why.join("; ")),
            cause: NoAgentCause::Unavailable,
        });
    } else if let Some(k) = decider
        .decide(&survivors, input)
        .filter(|k| survivors.contains(k))
    {
        (k, "decider")
    } else if let Some(d) = input.default_agent.as_ref().filter(|d| survivors.contains(d)) {
        (d.clone(), "default")
    } else {
        (survivors[0].clone(), "first available")
    };

    let mut skipped_unhealthy = Vec::new();
    let mut skipped_cooling = Vec::new();
    let mut push_if_skipped = |k: &AgentKind| {
        if !input.allowed.contains(k) {
            return;
        }
        let v = view_of(input, k);
        if let Some(cd) = v.cooldown {
            if !skipped_cooling.iter().any(|s: &SkippedCooling| &s.kind == k) {
                skipped_cooling.push(SkippedCooling {
                    kind: k.clone(),
                    code: cd.code,
                });
            }
        } else if !v.healthy && !skipped_unhealthy.contains(k) {
            skipped_unhealthy.push(k.clone());
        }
    };
    if let Some(p) = &input.pin
        && p != &kind
    {
        push_if_skipped(p);
    }
    if via == "first available" {
        if let Some(d) = &input.default_agent
            && d != &kind
        {
            push_if_skipped(d);
        }
        for k in &input.allowed {
            if k == &kind {
                break;
            }
            push_if_skipped(k);
        }
    }

    let reason = {
        let skipped_notes: Vec<String> = skipped_cooling
            .iter()
            .filter_map(|s| {
                let cd = view_of(input, &s.kind).cooldown?;
                if cd.trial_in_flight {
                    Some(format!(
                        "skipped {}: cooling ({}, trial in flight)",
                        s.kind, s.code
                    ))
                } else {
                    Some(format!(
                        "skipped {}: cooling ({}, {} left)",
                        s.kind,
                        s.code,
                        format_remaining(cd.remaining)
                    ))
                }
            })
            .collect();
        match (&input.pin, pin_problem) {
            (Some(p), Some(why)) if p != &kind => {
                format!("pin moved: {why}; chose {kind} ({via})")
            }
            _ if !skipped_notes.is_empty() => {
                format!("{}; {via}: {kind}", skipped_notes.join("; "))
            }
            _ => format!("{via}: {kind}"),
        }
    };
    Ok(RouteChoice {
        moved_pin: moved(&kind),
        kind,
        reason,
        skipped_unhealthy,
        skipped_cooling,
    })
}

fn message_text_chars(m: &Value) -> usize {
    let mut n = match m.get("content") {
        Some(Value::String(s)) => s.chars().count(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .map(|t| t.chars().count())
            .sum(),
        _ => 0,
    };
    if let Some(calls) = m.get("tool_calls").and_then(Value::as_array) {
        for c in calls {
            let f = c.get("function").unwrap_or(c);
            n += f
                .get("name")
                .and_then(Value::as_str)
                .map_or(0, |s| s.chars().count());
            n += f
                .get("arguments")
                .and_then(Value::as_str)
                .map_or(0, |s| s.chars().count());
        }
    }
    n
}

/// The non-text media of the request's newest user message (older images are `[image]`
/// placeholders in a rebuilt history, so they need no agent that can see).
pub fn request_media(messages: &[Value]) -> BTreeSet<Modality> {
    let mut out = BTreeSet::new();
    let newest_user = messages
        .iter()
        .rev()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"));
    if let Some(Value::Array(parts)) = newest_user.and_then(|m| m.get("content")) {
        for p in parts {
            match p.get("type").and_then(Value::as_str) {
                Some("image_url") => {
                    out.insert(Modality::Image);
                }
                Some("input_audio") => {
                    out.insert(Modality::Audio);
                }
                Some("file") => {
                    out.insert(Modality::File);
                }
                _ => {}
            }
        }
    }
    out
}

/// A token estimate for the filter: the characters of the messages' text plus the tool
/// definitions, divided by 4. Media data is not counted.
pub fn estimate_tokens(messages: &[Value], raw_request: &Value) -> usize {
    let chars: usize = messages.iter().map(message_text_chars).sum();
    let tools = raw_request
        .get("tools")
        .filter(|t| t.as_array().is_some_and(|a| !a.is_empty()))
        .map_or(0, |t| t.to_string().chars().count());
    (chars + tools) / 4
}

#[derive(Debug, Clone)]
struct CooldownEntry {
    started_seq: u64,
    started_at: Instant,
    started_wall: SystemTime,
    until: Instant,
    ends_at: u64,
    count: u32,
    code: &'static str,
    trials_in_flight: usize,
    generation: u64,
}

#[derive(Default)]
struct CacheState {
    next_seq: u64,
    entries: HashMap<AgentKind, (bool, Instant)>,
    cooldowns: HashMap<AgentKind, CooldownEntry>,
    last_success_seq: HashMap<AgentKind, u64>,
}

impl CacheState {
    fn alloc_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        self.next_seq
    }
}

const MAX_COOLDOWNS_FILE_BYTES: u64 = 64 * 1024;

fn epoch_secs(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs()
}

fn snapshot_persisted(state: &CacheState, now: Instant) -> BTreeMap<String, PersistedCooldown> {
    let mut out = BTreeMap::new();
    for (kind, entry) in &state.cooldowns {
        if entry.until <= now {
            continue;
        }
        out.insert(
            kind.to_string(),
            PersistedCooldown {
                code: entry.code.to_string(),
                count: entry.count,
                ends_at: entry.ends_at,
            },
        );
    }
    out
}

static COOLDOWN_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn persist_current_state(persist_lock: &Mutex<()>, state: &Mutex<CacheState>, path: &Path, clock: &Clock) {
    let _io_guard = persist_lock.lock().unwrap_or_else(|e| e.into_inner());
    let snap = {
        let state = state.lock().unwrap_or_else(|e| e.into_inner());
        let now = clock();
        snapshot_persisted(&state, now)
    };
    write_cooldowns_file(path, &snap);
}

fn write_cooldowns_file(path: &Path, map: &BTreeMap<String, PersistedCooldown>) {
    let bytes = match serde_json::to_vec_pretty(map) {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!("agent cooldowns: failed to serialize: {e}");
            return;
        }
    };
    if let Some(parent) = path.parent()
        && let Err(e) = std::fs::create_dir_all(parent)
    {
        tracing::warn!("agent cooldowns: cannot create '{}': {e}", parent.display());
        return;
    }
    let seq = COOLDOWN_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{}", std::process::id(), seq));
    let write_res = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.flush()?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        tracing::warn!("agent cooldowns: cannot write '{}': {e}", tmp.display());
        return;
    }
    if let Err(e) = SystemFolderAccess.restrict_file(&tmp) {
        tracing::warn!("agent cooldowns: cannot restrict '{}': {e}", tmp.display());
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        tracing::warn!("agent cooldowns: cannot replace '{}': {e}", path.display());
    }
}

/// Read non-expired persisted cooldowns from `path` (for `gateway check` and startup).
/// Missing, corrupt, oversized, or invalid entries are silently ignored (with a warning for
/// corrupt or oversized files).
pub fn read_active_cooldowns(path: &Path, now: SystemTime) -> Vec<(String, PersistedCooldown, Duration)> {
    use std::io::Read;

    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => {
            tracing::warn!("agent cooldowns: cannot read '{}': {e}", path.display());
            return Vec::new();
        }
    };
    let mut bytes = Vec::new();
    if let Err(e) = file.take(MAX_COOLDOWNS_FILE_BYTES + 1).read_to_end(&mut bytes) {
        tracing::warn!("agent cooldowns: cannot read '{}': {e}", path.display());
        return Vec::new();
    }
    if bytes.len() as u64 > MAX_COOLDOWNS_FILE_BYTES {
        tracing::warn!(
            "agent cooldowns: ignoring oversized file '{}' (> {MAX_COOLDOWNS_FILE_BYTES} bytes)",
            path.display()
        );
        return Vec::new();
    }
    let parsed: BTreeMap<String, PersistedCooldown> = match serde_json::from_slice(&bytes) {
        Ok(m) => m,
        Err(_) => {
            tracing::warn!("agent cooldowns: ignoring corrupt file '{}'", path.display());
            return Vec::new();
        }
    };
    let now_secs = epoch_secs(now);
    parsed
        .into_iter()
        .filter_map(|(name, entry)| {
            if name.parse::<AgentKind>().is_err() {
                return None;
            }
            if entry.count == 0 || entry.ends_at <= now_secs {
                return None;
            }
            let (canonical, _, code_max) = cooldown_policy(&entry.code)?;
            let remaining = Duration::from_secs(entry.ends_at - now_secs).min(code_max);
            let ends_at = now_secs.saturating_add(remaining.as_secs());
            Some((
                name,
                PersistedCooldown {
                    code: canonical.to_string(),
                    count: entry.count,
                    ends_at,
                },
                remaining,
            ))
        })
        .collect()
}

/// How a caller enters an agent through [`HealthCache::enter_agent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryMode {
    /// Normal routing or escalation: refuse to enter a cooling or in-flight agent, claiming the
    /// single trial slot if the cooldown has expired and no request is in flight on it.
    ClaimIfDue,
    /// Cooling fallback when the candidate looked idle: enter under the same lock if no request
    /// is currently in flight on it (even if still cooling), otherwise return
    /// [`EntryResult::Cooling`].
    AllowCoolingIfIdle,
    /// All-cooling fallback: enter even if the agent is still cooling or has a request in flight,
    /// incrementing the in-flight count on the cooldown entry so the guard keeps it tracked.
    AllowCooling,
    /// Bypass cooldown tracking (explicit `orion/<agent>` override, or non-cooling profile):
    /// allocates a sequence number without claiming or incrementing the in-flight count.
    Bypass,
}

/// Result of [`HealthCache::enter_agent`].
pub enum EntryResult {
    /// Request entered the agent; hold the guard until the attempt ends.
    Entered(TrialGuard),
    /// Agent is actively cooling or already has a request in flight
    /// (`EntryMode::ClaimIfDue` and `EntryMode::AllowCoolingIfIdle` only).
    Cooling(CooldownInfo),
}

/// Outcome of atomically attempting to enter an agent under cooldown tracking.
pub enum EnterOutcome {
    /// No active cooldown and no trial due; caller may proceed normally.
    Ready,
    /// Cooldown had expired and caller claimed the single trial slot.
    ClaimedTrial(TrialGuard),
    /// Agent is actively cooling or another request holds its trial slot.
    Cooling(CooldownInfo),
}

/// Guard held for the duration of a single attempt on an agent.
///
/// Always carries the attempt's monotonic sequence number (allocated under the `HealthCache` lock).
/// If the attempt entered a cooldown entry (`generation.is_some()`), dropping the guard decrements
/// that generation's `trials_in_flight` count on every exit path (success, failure, cancel,
/// superseded, deadline, client disconnect, start failure, panic, drop).
pub struct TrialGuard {
    state: Arc<Mutex<CacheState>>,
    persist_lock: Arc<Mutex<()>>,
    clock: Clock,
    kind: AgentKind,
    generation: Option<u64>,
    seq: u64,
    is_trial: bool,
    enabled: bool,
    active: bool,
    persist_path: Option<PathBuf>,
}

impl TrialGuard {
    /// Monotonic sequence number assigned when this attempt entered the agent.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Whether this guard claimed a trial slot on an expired cooldown entry.
    pub fn is_trial(&self) -> bool {
        self.is_trial
    }

    /// Mark the attempt as succeeded and clear the agent's cooldown unless it is newer than this
    /// attempt (or superseded by a newer cooldown generation).
    pub fn finish_success(mut self) {
        self.active = false;
        if !self.enabled {
            return;
        }
        let removed = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .cooldowns
                .get(&self.kind)
                .is_some_and(|e| self.seq < e.started_seq)
            {
                if let Some(expected_gen) = self.generation
                    && let Some(entry) = state.cooldowns.get_mut(&self.kind)
                    && entry.generation == expected_gen
                {
                    entry.trials_in_flight = entry.trials_in_flight.saturating_sub(1);
                }
                return;
            }
            let prev = state.last_success_seq.get(&self.kind).copied();
            let newest = prev.map_or(self.seq, |p| p.max(self.seq));
            state.last_success_seq.insert(self.kind.clone(), newest);
            state.cooldowns.remove(&self.kind)
        };
        if let Some(entry) = removed {
            tracing::warn!(agent = %self.kind, code = entry.code, "agent cooldown ended");
            if let Some(path) = &self.persist_path {
                persist_current_state(&self.persist_lock, &self.state, path, &self.clock);
            }
        }
    }
}

impl Drop for TrialGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let Some(expected_gen) = self.generation else {
            return;
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.cooldowns.get_mut(&self.kind)
            && entry.generation == expected_gen
        {
            entry.trials_in_flight = entry.trials_in_flight.saturating_sub(1);
        }
    }
}

/// Each kind's health (trusted for 30 s by default) and per-agent failure cooldowns.
pub struct HealthCache {
    ttl: Duration,
    cooldown: CooldownConfig,
    clock: Clock,
    wall_clock: WallClock,
    persist_path: Option<PathBuf>,
    persist_lock: Arc<Mutex<()>>,
    state: Arc<Mutex<CacheState>>,
}

impl Default for HealthCache {
    fn default() -> Self {
        Self::with_config(HEALTH_TTL, CooldownConfig::default(), Arc::new(Instant::now))
    }
}

impl HealthCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// A cache whose health entries last `ttl` (tests use a short one).
    pub fn with_ttl(ttl: Duration) -> Self {
        Self::with_config(ttl, CooldownConfig::default(), Arc::new(Instant::now))
    }

    /// A cache with explicit health TTL, cooldown settings, and clock.
    pub fn with_config(ttl: Duration, cooldown: CooldownConfig, clock: Clock) -> Self {
        Self {
            ttl,
            cooldown,
            clock,
            wall_clock: Arc::new(SystemTime::now),
            persist_path: None,
            persist_lock: Arc::new(Mutex::new(())),
            state: Arc::new(Mutex::new(CacheState::default())),
        }
    }

    /// A cache with explicit health TTL, cooldown settings, monotonic clock, wall clock, and
    /// persistence file path. Active (non-expired) cooldowns are loaded immediately.
    pub fn with_persistence(
        ttl: Duration,
        cooldown: CooldownConfig,
        clock: Clock,
        wall_clock: WallClock,
        persist_path: PathBuf,
    ) -> Self {
        let cache = Self {
            ttl,
            cooldown,
            clock,
            wall_clock,
            persist_path: Some(persist_path),
            persist_lock: Arc::new(Mutex::new(())),
            state: Arc::new(Mutex::new(CacheState::default())),
        };
        cache.load_persisted();
        cache
    }

    /// Load active (non-expired) cooldowns from `persist_path`, ignoring missing or corrupt files.
    pub fn load_persisted(&self) {
        if !self.cooldown.enabled {
            return;
        }
        let Some(path) = &self.persist_path else {
            return;
        };
        let loaded = read_active_cooldowns(path, (self.wall_clock)());
        if loaded.is_empty() {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        let wall_now = (self.wall_clock)();
        for (name, entry, remaining) in loaded {
            let Ok(kind) = name.parse::<AgentKind>() else {
                continue;
            };
            let Some((canonical, _, code_max)) = cooldown_policy(&entry.code) else {
                continue;
            };
            let capped = remaining.min(code_max).min(self.cooldown.max_duration);
            if capped.is_zero() {
                continue;
            }
            let started_seq = state.alloc_seq();
            state.cooldowns.insert(
                kind,
                CooldownEntry {
                    started_seq,
                    started_at: now,
                    started_wall: wall_now,
                    until: now + capped,
                    ends_at: epoch_secs(wall_now + capped),
                    count: entry.count,
                    code: canonical,
                    trials_in_flight: 0,
                    generation: started_seq,
                },
            );
        }
    }

    /// Current monotonic timestamp from this cache's clock.
    pub fn now(&self) -> Instant {
        (self.clock)()
    }

    /// Allocate a monotonic sequence token under this cache's lock.
    pub fn next_seq(&self) -> u64 {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.alloc_seq()
    }

    fn fresh_entry(&self, kind: &AgentKind) -> Option<bool> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        state
            .entries
            .get(kind)
            .filter(|(_, at)| now.saturating_duration_since(*at) < self.ttl)
            .map(|(healthy, _)| *healthy)
    }

    /// Active cooldown info for `kind` (`remaining > 0` or `trial_in_flight`).
    pub fn cooldown_info(&self, kind: &AgentKind) -> Option<CooldownInfo> {
        if !self.cooldown.enabled {
            return None;
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        let entry = state.cooldowns.get(kind)?;
        let remaining = entry.until.saturating_duration_since(now);
        let trial_in_flight = entry.trials_in_flight > 0;
        if remaining.is_zero() && !trial_in_flight {
            return None;
        }
        Some(CooldownInfo {
            code: entry.code.to_string(),
            remaining,
            count: entry.count,
            trial_in_flight,
        })
    }

    /// Atomically snapshot `(healthy, cooldown)` for `kind` under one lock and clock read.
    pub fn health_and_cooldown(&self, kind: &AgentKind) -> (bool, Option<CooldownInfo>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        if self.cooldown.enabled
            && let Some(entry) = state.cooldowns.get(kind)
        {
            let remaining = entry.until.saturating_duration_since(now);
            let trial_in_flight = entry.trials_in_flight > 0;
            if !remaining.is_zero() || trial_in_flight {
                return (
                    false,
                    Some(CooldownInfo {
                        code: entry.code.to_string(),
                        remaining,
                        count: entry.count,
                        trial_in_flight,
                    }),
                );
            }
        }
        let healthy = state
            .entries
            .get(kind)
            .filter(|(_, at)| now.saturating_duration_since(*at) < self.ttl)
            .is_none_or(|(healthy, _)| *healthy);
        (healthy, None)
    }

    /// All currently active agent cooldowns, sorted by agent name (for the dashboard `now` view).
    pub fn cooldown_snapshot(&self) -> Vec<(AgentKind, CooldownInfo)> {
        if !self.cooldown.enabled {
            return Vec::new();
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        let mut out: Vec<(AgentKind, CooldownInfo)> = state
            .cooldowns
            .iter()
            .filter_map(|(kind, entry)| {
                let remaining = entry.until.saturating_duration_since(now);
                let trial_in_flight = entry.trials_in_flight > 0;
                if remaining.is_zero() && !trial_in_flight {
                    return None;
                }
                Some((
                    kind.clone(),
                    CooldownInfo {
                        code: entry.code.to_string(),
                        remaining,
                        count: entry.count,
                        trial_in_flight,
                    },
                ))
            })
            .collect();
        out.sort_by_key(|(k, _)| k.to_string());
        out
    }

    /// Whether `kind`'s cooldown has ended and no request is currently running on it.
    pub fn is_trial_due(&self, kind: &AgentKind) -> bool {
        if !self.cooldown.enabled {
            return false;
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        state
            .cooldowns
            .get(kind)
            .is_some_and(|e| e.until <= now && e.trials_in_flight == 0)
    }

    /// Single atomic entry step for every route into an agent.
    ///
    /// Under the `HealthCache` lock (no I/O, no awaiting):
    /// - allocates the attempt's monotonic `u64` sequence number;
    /// - checks the cooldown entry and in-flight count;
    /// - in [`EntryMode::ClaimIfDue`], claims the trial slot when expired and idle, or returns
    ///   [`EntryResult::Cooling`] when actively cooling or already in flight;
    /// - in [`EntryMode::AllowCoolingIfIdle`], enters when no request is in flight on the entry
    ///   (even if still cooling), or returns [`EntryResult::Cooling`] when already in flight;
    /// - in [`EntryMode::AllowCooling`], increments the cooldown entry's in-flight count and
    ///   returns a guard so overlapping fallback requests keep it tracked;
    /// - in [`EntryMode::Bypass`] (or when cooldowns are disabled), returns an untracked guard
    ///   carrying only the sequence number.
    pub fn enter_agent(&self, kind: &AgentKind, mode: EntryMode) -> EntryResult {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();

        if !self.cooldown.enabled || mode == EntryMode::Bypass {
            let seq = state.alloc_seq();
            return EntryResult::Entered(TrialGuard {
                state: self.state.clone(),
                persist_lock: self.persist_lock.clone(),
                clock: self.clock.clone(),
                kind: kind.clone(),
                generation: None,
                seq,
                is_trial: false,
                enabled: self.cooldown.enabled,
                active: true,
                persist_path: self.persist_path.clone(),
            });
        }

        let Some(entry) = state.cooldowns.get_mut(kind) else {
            let seq = state.alloc_seq();
            return EntryResult::Entered(TrialGuard {
                state: self.state.clone(),
                persist_lock: self.persist_lock.clone(),
                clock: self.clock.clone(),
                kind: kind.clone(),
                generation: None,
                seq,
                is_trial: false,
                enabled: true,
                active: true,
                persist_path: self.persist_path.clone(),
            });
        };

        let remaining = entry.until.saturating_duration_since(now);
        let in_flight = entry.trials_in_flight > 0;

        match mode {
            EntryMode::ClaimIfDue if !remaining.is_zero() || in_flight => {
                EntryResult::Cooling(CooldownInfo {
                    code: entry.code.to_string(),
                    remaining,
                    count: entry.count,
                    trial_in_flight: in_flight,
                })
            }
            EntryMode::AllowCoolingIfIdle if in_flight => EntryResult::Cooling(CooldownInfo {
                code: entry.code.to_string(),
                remaining,
                count: entry.count,
                trial_in_flight: true,
            }),
            EntryMode::ClaimIfDue | EntryMode::AllowCoolingIfIdle | EntryMode::AllowCooling => {
                entry.trials_in_flight = entry.trials_in_flight.saturating_add(1);
                let generation = entry.generation;
                let seq = state.alloc_seq();
                EntryResult::Entered(TrialGuard {
                    state: self.state.clone(),
                    persist_lock: self.persist_lock.clone(),
                    clock: self.clock.clone(),
                    kind: kind.clone(),
                    generation: Some(generation),
                    seq,
                    is_trial: remaining.is_zero(),
                    enabled: true,
                    active: true,
                    persist_path: self.persist_path.clone(),
                })
            }
            EntryMode::Bypass => unreachable!("handled above"),
        }
    }

    /// Atomically inspect `kind` and, if its cooldown has expired with no request running, claim
    /// the single trial slot.
    pub fn try_enter_agent(&self, kind: &AgentKind) -> EnterOutcome {
        match self.enter_agent(kind, EntryMode::ClaimIfDue) {
            EntryResult::Entered(guard) if guard.is_trial() => EnterOutcome::ClaimedTrial(guard),
            EntryResult::Entered(guard) => {
                drop(guard);
                EnterOutcome::Ready
            }
            EntryResult::Cooling(cd) => EnterOutcome::Cooling(cd),
        }
    }

    /// Atomically claim the single trial slot for `kind` if its cooldown has ended and no request
    /// is already running on it.
    pub fn try_claim_trial(&self, kind: &AgentKind) -> Option<TrialGuard> {
        match self.try_enter_agent(kind) {
            EnterOutcome::ClaimedTrial(guard) => Some(guard),
            EnterOutcome::Ready | EnterOutcome::Cooling(_) => None,
        }
    }

    /// Record a classified failure for `kind`, allocating a fresh sequence number under the lock.
    pub fn record_failure(&self, kind: &AgentKind, code: &str) -> bool {
        self.record_failure_inner(kind, code, None)
    }

    /// Record a classified failure for an attempt that entered with `attempt_seq`.
    ///
    /// Ordering uses the cache's monotonic `u64` sequence counter (never `Instant` comparisons):
    /// - Ignores failures whose `attempt_seq` precedes `last_success_seq[kind]`.
    /// - Ignores stale failures (`attempt_seq <= existing.started_seq`) once `existing.until <= now`
    ///   (cannot double, upgrade, reset `trials_in_flight`, or bump `generation`).
    /// - For same-outage failures while still actively cooling (`existing.until > now` and
    ///   `attempt_seq <= existing.started_seq`), only lengthens the cooldown to a stronger code
    ///   anchored at the original start (`existing.started_at` / `existing.started_wall`); never
    ///   downgrades and never re-persists for the same code.
    ///
    /// Returns `true` if the failure code is coolable (or cooldowns are disabled and unhealthy was
    /// marked), unless rejected as stale.
    pub fn record_failure_seq(&self, kind: &AgentKind, code: &str, attempt_seq: u64) -> bool {
        self.record_failure_inner(kind, code, Some(attempt_seq))
    }

    fn record_failure_inner(&self, kind: &AgentKind, code: &str, explicit_seq: Option<u64>) -> bool {
        if !self.cooldown.enabled {
            self.mark_unhealthy(kind);
            return true;
        }
        let Some((canonical, first, code_max)) = cooldown_policy(code) else {
            return false;
        };
        let log_info = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = (self.clock)();
            let wall_now = (self.wall_clock)();
            let attempt_seq = explicit_seq.unwrap_or_else(|| state.alloc_seq());
            if state
                .last_success_seq
                .get(kind)
                .is_some_and(|&ok_seq| attempt_seq < ok_seq)
            {
                return false;
            }
            let is_same_wave = state
                .cooldowns
                .get(kind)
                .is_some_and(|e| attempt_seq <= e.started_seq);
            if is_same_wave {
                let Some(existing) = state.cooldowns.get_mut(kind) else {
                    return false;
                };
                if existing.until <= now {
                    return false;
                }
                let first_secs = first
                    .as_secs()
                    .min(code_max.as_secs())
                    .min(self.cooldown.max_duration.as_secs());
                let dur = Duration::from_secs(first_secs);
                let candidate_until = existing.started_at + dur;
                if candidate_until > existing.until {
                    existing.until = candidate_until;
                    existing.ends_at = epoch_secs(existing.started_wall + dur);
                    existing.code = canonical;
                    Some((existing.count, first_secs, true))
                } else {
                    None
                }
            } else {
                let started_seq = state.alloc_seq();
                if let Some(existing) = state.cooldowns.get_mut(kind) {
                    existing.count = existing.count.saturating_add(1);
                    let mult = 1u64
                        .checked_shl(existing.count.saturating_sub(1))
                        .unwrap_or(u64::MAX);
                    let secs = first
                        .as_secs()
                        .saturating_mul(mult)
                        .min(code_max.as_secs())
                        .min(self.cooldown.max_duration.as_secs());
                    let dur = Duration::from_secs(secs);
                    existing.started_seq = started_seq;
                    existing.started_at = now;
                    existing.started_wall = wall_now;
                    existing.until = now + dur;
                    existing.ends_at = epoch_secs(wall_now + dur);
                    existing.code = canonical;
                    existing.trials_in_flight = 0;
                    existing.generation = started_seq;
                    Some((existing.count, secs, false))
                } else {
                    let secs = first
                        .as_secs()
                        .min(code_max.as_secs())
                        .min(self.cooldown.max_duration.as_secs());
                    let dur = Duration::from_secs(secs);
                    state.cooldowns.insert(
                        kind.clone(),
                        CooldownEntry {
                            started_seq,
                            started_at: now,
                            started_wall: wall_now,
                            until: now + dur,
                            ends_at: epoch_secs(wall_now + dur),
                            count: 1,
                            code: canonical,
                            trials_in_flight: 0,
                            generation: started_seq,
                        },
                    );
                    Some((1, secs, false))
                }
            }
        };
        if let Some((count, secs, upgraded)) = log_info {
            if upgraded {
                tracing::warn!(
                    agent = %kind,
                    code = canonical,
                    count,
                    duration_secs = secs,
                    "agent cooldown upgraded"
                );
            } else {
                tracing::warn!(
                    agent = %kind,
                    code = canonical,
                    count,
                    duration_secs = secs,
                    "agent cooldown started"
                );
            }
            if let Some(path) = &self.persist_path {
                persist_current_state(&self.persist_lock, &self.state, path, &self.clock);
            }
        }
        true
    }

    /// A successful turn clears any cooldown and consecutive failure count for `kind`.
    pub fn record_success(&self, kind: &AgentKind) {
        self.record_success_inner(kind, None);
    }

    /// Record success for an attempt that entered with `attempt_seq`.
    /// Ignores stale successes whose `attempt_seq` precedes the active cooldown's `started_seq`.
    pub fn record_success_seq(&self, kind: &AgentKind, attempt_seq: u64) {
        self.record_success_inner(kind, Some(attempt_seq));
    }

    fn record_success_inner(&self, kind: &AgentKind, explicit_seq: Option<u64>) {
        if !self.cooldown.enabled {
            return;
        }
        let removed = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let attempt_seq = explicit_seq.unwrap_or_else(|| state.alloc_seq());
            if state
                .cooldowns
                .get(kind)
                .is_some_and(|e| attempt_seq < e.started_seq)
            {
                return;
            }
            let prev = state.last_success_seq.get(kind).copied();
            let newest = prev.map_or(attempt_seq, |p| p.max(attempt_seq));
            state.last_success_seq.insert(kind.clone(), newest);
            state.cooldowns.remove(kind)
        };
        if let Some(entry) = removed {
            tracing::warn!(agent = %kind, code = entry.code, "agent cooldown ended");
            if let Some(path) = &self.persist_path {
                persist_current_state(&self.persist_lock, &self.state, path, &self.clock);
            }
        }
    }

    /// The cached health of `kind`. Unknown or expired reads as healthy: the next refresh finds out.
    pub fn is_healthy(&self, kind: &AgentKind) -> bool {
        self.health_and_cooldown(kind).0
    }

    /// Whether `kind` has a fresh health entry (cooldowns are tracked separately).
    pub fn is_fresh(&self, kind: &AgentKind) -> bool {
        self.fresh_entry(kind).is_some()
    }

    pub fn set(&self, kind: &AgentKind, healthy: bool) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = (self.clock)();
        state.entries.insert(kind.clone(), (healthy, now));
    }

    /// A failed start or an agent error: unhealthy at once.
    pub fn mark_unhealthy(&self, kind: &AgentKind) {
        self.set(kind, false);
    }

    /// Ask the adapter for its health unless there is a fresh entry. Does not overwrite a cooldown.
    pub async fn refresh_if_stale(&self, kind: &AgentKind, adapter: &dyn Adapter) {
        if !self.is_fresh(kind) {
            let health = adapter.health().await;
            self.set(kind, health.available);
        }
    }
}
