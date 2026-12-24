//! Configuration loading, validation, and initialization for the gateway.
//!
//! Enforces:
//! - Loopback-only bind addresses (127.0.0.1, localhost, ::1).
//! - Tokens are unique and at least 32 bytes.
//! - Unknown keys are accepted and ignored; every key added after P1 has a default.
//! - `workspace_dirs` are canonicalised at load (`workspace.rs`) and must exist; overlap with the
//!   gateway's own folders is checked by [`Config::check_workspace_overlap`] at `serve` start.

use std::collections::{BTreeMap, HashSet};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::adapters::Modality;
use crate::keys::{KeySource, KeySourceParseError};
use crate::policy::PolicyLevel;
use crate::secret::Secret;
use crate::workspace::{self, Existence, PathError};

/// The model name clients see when `[gateway] model_name` isn't set.
pub const DEFAULT_MODEL_NAME: &str = "orion";

/// Top-level gateway configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    #[serde(default)]
    pub gateway: GatewayConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub agents: BTreeMap<String, AgentConfig>,
    #[serde(default)]
    pub profiles: BTreeMap<String, ProfileConfig>,
    /// OpenAI-compatible upstreams the models passthrough can reach (`[models.<name>]`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, UpstreamConfig>,
    /// Fallback chains over the upstreams (`[chains.<name>]`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub chains: BTreeMap<String, ChainConfig>,
    /// Subscription model providers (`[subscriptions.<name>]`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub subscriptions: BTreeMap<String, SubscriptionConfig>,
    /// Monitoring dashboard and traffic capture settings (`[dashboard]`).
    #[serde(default, skip_serializing_if = "DashboardConfig::is_default")]
    pub dashboard: DashboardConfig,
}

/// Monitoring dashboard and traffic capture settings (`[dashboard]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DashboardConfig {
    /// Serve the monitoring dashboard page and API on loopback (default `false`).
    #[serde(default)]
    pub enabled: bool,
    /// Capture client-side request/reply traffic to `<data-dir>/traffic/` (default `false`).
    #[serde(default)]
    pub capture: bool,
    /// Capture upstream attempts (agents, passthrough, subscriptions) when `capture = true` (default `true`).
    #[serde(default = "default_dashboard_capture_upstream")]
    pub capture_upstream: bool,
    /// Retain traffic files for this many UTC days (default `3`, at least `1`).
    #[serde(default = "default_dashboard_keep_days")]
    pub keep_days: u64,
    /// Maximum total size of traffic files in megabytes (default `200`, at least `1`).
    #[serde(default = "default_dashboard_max_mb")]
    pub max_mb: u64,
}

fn default_dashboard_capture_upstream() -> bool {
    true
}

fn default_dashboard_keep_days() -> u64 {
    3
}

fn default_dashboard_max_mb() -> u64 {
    200
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            capture: false,
            capture_upstream: default_dashboard_capture_upstream(),
            keep_days: default_dashboard_keep_days(),
            max_mb: default_dashboard_max_mb(),
        }
    }
}

impl DashboardConfig {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Supported subscription provider types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SubscriptionKind {
    Anthropic,
    Antigravity,
}

impl SubscriptionKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic",
            Self::Antigravity => "antigravity",
        }
    }
}

/// Whether thinking blocks from a subscription model are exposed (`reasoning_content`) or omitted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThinkingOutputMode {
    #[default]
    Expose,
    Omit,
}

impl ThinkingOutputMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Expose => "expose",
            Self::Omit => "omit",
        }
    }
}

/// One subscription model provider (`[subscriptions.<name>]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionConfig {
    /// Provider kind (`"anthropic"` or `"antigravity"`).
    #[serde(rename = "type")]
    pub kind: SubscriptionKind,
    /// Optional curated/override model IDs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<String>>,
    /// Whether thinking blocks are exposed as `reasoning_content` (`"expose"`, default) or omitted
    /// (accepted and ignored for `"antigravity"` in group A).
    #[serde(default)]
    pub thinking: ThinkingOutputMode,
}

/// Whether `name` is a Windows reserved device name (unsafe as a file stem).
pub fn is_windows_reserved_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "con"
            | "nul"
            | "aux"
            | "prn"
            | "com1"
            | "com2"
            | "com3"
            | "com4"
            | "com5"
            | "com6"
            | "com7"
            | "com8"
            | "com9"
            | "lpt1"
            | "lpt2"
            | "lpt3"
            | "lpt4"
            | "lpt5"
            | "lpt6"
            | "lpt7"
            | "lpt8"
            | "lpt9"
    )
}

/// A fallback chain (`[chains.<name>]`): `<upstream>/<id>` entries tried in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainConfig {
    /// 1 to 8 entries, each `<upstream>/<id>` with a configured upstream.
    pub models: Vec<String>,
    /// After a 429 or 402 an entry is skipped for this long.
    #[serde(default = "default_chain_cooldown_seconds")]
    pub cooldown_seconds: u64,
}

fn default_chain_cooldown_seconds() -> u64 {
    60
}

/// Whether `name` is `[a-z0-9][a-z0-9-]*` (an upstream, chain, or subscription name).
pub fn is_valid_route_name(name: &str) -> bool {
    name.chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// One OpenAI-compatible upstream (`[models.<name>]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamConfig {
    /// `http://` or `https://`; plain http only to a loopback host.
    pub base_url: String,
    /// Zero or more key sources (`!<command>`, `env:<NAME>`, `dotenv:<path>#<NAME>`).
    #[serde(default)]
    pub keys: Vec<String>,
    /// A fixed model list, used instead of asking the upstream's `GET /models`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<String>>,
}

impl UpstreamConfig {
    /// The base URL without a trailing `/`.
    pub fn base_url(&self) -> &str {
        self.base_url.trim_end_matches('/')
    }

    /// The configured key sources, parsed.
    pub fn key_sources(&self) -> Result<Vec<KeySource>, KeySourceParseError> {
        self.keys.iter().map(|k| KeySource::parse(k)).collect()
    }
}

/// Agent-level settings (`[agents.<name>]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentConfig {
    #[serde(default = "default_agent_command")]
    pub command: String,
    #[serde(default = "default_agent_transport")]
    pub transport: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_command: Option<String>,
    /// A key source (`!<command>`, `env:<NAME>`, `dotenv:<path>#<NAME>`); `key_command = "x"` means
    /// `key = "!x"`, and setting both is a config error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default)]
    pub capabilities: AgentCapabilitiesConfig,
    #[serde(default)]
    pub confines_paths: bool,
    #[serde(default = "default_recycle_after_turns")]
    pub recycle_after_turns: usize,
    #[serde(default)]
    pub load_profile_extensions: bool,
    #[serde(default)]
    pub extensions: Vec<String>,
}

fn default_agent_command() -> String {
    "pi".to_string()
}

fn default_agent_transport() -> String {
    "pi-rpc".to_string()
}

fn default_recycle_after_turns() -> usize {
    10
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            command: default_agent_command(),
            transport: default_agent_transport(),
            profile_dir: None,
            provider: None,
            model: None,
            key_command: None,
            key: None,
            capabilities: AgentCapabilitiesConfig::default(),
            confines_paths: false,
            recycle_after_turns: default_recycle_after_turns(),
            load_profile_extensions: false,
            extensions: Vec::new(),
        }
    }
}

impl AgentConfig {
    /// The provider key source: `key`, else `key_command` as a command. `None` when neither is set.
    pub fn key_source(&self) -> Result<Option<KeySource>, KeySourceParseError> {
        match (&self.key, &self.key_command) {
            (Some(k), _) => KeySource::parse(k).map(Some),
            (None, Some(cmd)) => Ok(Some(KeySource::Command(cmd.clone()))),
            (None, None) => Ok(None),
        }
    }

    /// Resolve the profile directory, defaulting to `<data_dir>/engines/<agent_name>`.
    pub fn resolve_profile_dir(&self, agent_name: &str, data_dir: &Path) -> PathBuf {
        if let Some(p) = &self.profile_dir {
            let s = p.to_string_lossy();
            if s.starts_with("%LOCALAPPDATA%")
                && let Ok(local) = std::env::var("LOCALAPPDATA")
            {
                let rel = s
                    .trim_start_matches("%LOCALAPPDATA%")
                    .trim_start_matches(['/', '\\']);
                return PathBuf::from(local).join(rel);
            }
            p.clone()
        } else {
            data_dir.join("engines").join(agent_name)
        }
    }
}

/// Capabilities configured for an agent.
///
/// `input` lists the media the agent takes with its configured model. The older `vision` flag is
/// still accepted as shorthand (`true` adds `image`); setting both is a config error. When neither
/// is set, the agent's own default applies ([`AgentCapabilitiesConfig::effective_input`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawCapabilities")]
pub struct AgentCapabilitiesConfig {
    /// The shorthand's value; `true` when it was not set. Only `input` decides what is taken.
    #[serde(skip_serializing)]
    pub vision: bool,
    /// The media taken, when the config names them (or `vision` was set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Vec<Modality>>,
    pub context_tokens: usize,
}

#[derive(Deserialize)]
struct RawCapabilities {
    #[serde(default)]
    vision: Option<bool>,
    #[serde(default)]
    input: Option<Vec<Modality>>,
    #[serde(default = "default_agent_context_tokens")]
    context_tokens: usize,
}

impl TryFrom<RawCapabilities> for AgentCapabilitiesConfig {
    type Error = String;

    fn try_from(raw: RawCapabilities) -> Result<Self, Self::Error> {
        match (raw.vision, raw.input) {
            (Some(_), Some(_)) => Err(
                "capabilities sets both `vision` and `input`; use `input` (for example input = [\"text\", \"image\"])"
                    .to_string(),
            ),
            (Some(v), None) => Ok(Self {
                vision: v,
                input: Some(if v {
                    vec![Modality::Text, Modality::Image]
                } else {
                    vec![Modality::Text]
                }),
                context_tokens: raw.context_tokens,
            }),
            (None, input) => Ok(Self {
                vision: true,
                input,
                context_tokens: raw.context_tokens,
            }),
        }
    }
}

impl AgentCapabilitiesConfig {
    /// The media the agent takes: the configured list, else `default` (the agent kind's own).
    pub fn effective_input(&self, default: &[Modality]) -> Vec<Modality> {
        self.input.clone().unwrap_or_else(|| default.to_vec())
    }
}

fn default_agent_context_tokens() -> usize {
    128_000
}

impl Default for AgentCapabilitiesConfig {
    fn default() -> Self {
        Self {
            vision: true,
            input: None,
            context_tokens: default_agent_context_tokens(),
        }
    }
}

/// Gateway-wide settings (`[gateway]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayConfig {
    /// The model name clients see: model ids are `<model_name>` and `<model_name>/<agent>`.
    #[serde(default = "default_model_name")]
    pub model_name: String,
    /// Write one JSON line per finished turn to `<data-dir>/logs/outcomes-YYYY-MM-DD.jsonl`.
    #[serde(default = "default_outcome_log")]
    pub outcome_log: bool,
    /// Write `serve` tracing events to `<data-dir>/logs/gateway-YYYY-MM-DD.log`.
    #[serde(default = "default_log_file")]
    pub log_file: bool,
    /// Cool failed agents down by error code instead of a fixed 30 s mark (default `true`).
    #[serde(default = "default_agent_cooldown")]
    pub agent_cooldown: bool,
    /// Upper cap on any agent cooldown length in seconds (default `7200`, at least `1`).
    #[serde(default = "default_agent_cooldown_max_seconds")]
    pub agent_cooldown_max_seconds: u64,
}

fn default_outcome_log() -> bool {
    true
}

fn default_log_file() -> bool {
    true
}

fn default_agent_cooldown() -> bool {
    true
}

fn default_agent_cooldown_max_seconds() -> u64 {
    7200
}

fn default_model_name() -> String {
    DEFAULT_MODEL_NAME.to_string()
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            model_name: default_model_name(),
            outcome_log: default_outcome_log(),
            log_file: default_log_file(),
            agent_cooldown: default_agent_cooldown(),
            agent_cooldown_max_seconds: default_agent_cooldown_max_seconds(),
        }
    }
}

/// Server network and resource settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_body_limit_mb")]
    pub body_limit_mb: usize,
    /// Resident agent sessions of any kind (1–32).
    #[serde(default = "default_max_resident_agents")]
    pub max_resident_agents: u32,
    /// How long a turn waits for a slot when every resident session is busy.
    #[serde(default = "default_slot_wait_seconds")]
    pub slot_wait_seconds: u64,
    /// Eviction prefers a session idle this long, but may take any Idle one.
    #[serde(default = "default_evict_prefer_idle_seconds")]
    pub evict_prefer_idle_seconds: u64,
    /// An Idle session is stopped after this long.
    #[serde(default = "default_idle_stop_seconds")]
    pub idle_stop_seconds: u64,
    /// A conversation with no request for this long expires.
    #[serde(default = "default_conversation_idle_seconds")]
    pub conversation_idle_seconds: u64,
    /// A session that takes longer than this to start is an agent error.
    #[serde(default = "default_start_timeout_seconds")]
    pub start_timeout_seconds: u64,
    /// After a cancel, how long the drain waits for the turn's end before stopping the session.
    #[serde(default = "default_cancel_grace_seconds")]
    pub cancel_grace_seconds: u64,
}

fn default_bind() -> String {
    "127.0.0.1".to_string()
}

fn default_port() -> u16 {
    8791
}

fn default_body_limit_mb() -> usize {
    32
}

fn default_max_resident_agents() -> u32 {
    5
}

fn default_slot_wait_seconds() -> u64 {
    60
}

fn default_evict_prefer_idle_seconds() -> u64 {
    120
}

fn default_idle_stop_seconds() -> u64 {
    1800
}

fn default_conversation_idle_seconds() -> u64 {
    1800
}

fn default_start_timeout_seconds() -> u64 {
    60
}

fn default_cancel_grace_seconds() -> u64 {
    5
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            bind: default_bind(),
            port: default_port(),
            body_limit_mb: default_body_limit_mb(),
            max_resident_agents: default_max_resident_agents(),
            slot_wait_seconds: default_slot_wait_seconds(),
            evict_prefer_idle_seconds: default_evict_prefer_idle_seconds(),
            idle_stop_seconds: default_idle_stop_seconds(),
            conversation_idle_seconds: default_conversation_idle_seconds(),
            start_timeout_seconds: default_start_timeout_seconds(),
            cancel_grace_seconds: default_cancel_grace_seconds(),
        }
    }
}

/// How a request is keyed to a conversation of its profile (`conversation_key`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum ConversationKeyMode {
    /// The bridge's `computeConversationId` over the request.
    #[default]
    Hash,
    /// The value of this request header (stored lowercase; a valid header name).
    Header(String),
    /// The request's `user` field.
    UserField,
}

impl TryFrom<String> for ConversationKeyMode {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value == "hash" {
            return Ok(Self::Hash);
        }
        if value == "user-field" {
            return Ok(Self::UserField);
        }
        if let Some(name) = value.strip_prefix("header:") {
            return match axum::http::HeaderName::from_bytes(name.as_bytes()) {
                Ok(h) => Ok(Self::Header(h.as_str().to_string())),
                Err(_) => Err(format!(
                    "conversation_key 'header:{name}' does not name a valid header"
                )),
            };
        }
        Err(format!(
            "conversation_key must be 'hash', 'header:<name>' or 'user-field', not '{value}'"
        ))
    }
}

impl From<ConversationKeyMode> for String {
    fn from(value: ConversationKeyMode) -> Self {
        match value {
            ConversationKeyMode::Hash => "hash".to_string(),
            ConversationKeyMode::Header(name) => format!("header:{name}"),
            ConversationKeyMode::UserField => "user-field".to_string(),
        }
    }
}

/// Where a conversation works when its profile sets no `workspace_dirs`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DefaultWorkspace {
    /// An empty folder per conversation, `<data-dir>/work/<path_id>/`.
    #[default]
    Empty,
    /// The working directory `gateway serve` started in.
    Gateway,
}

/// Per-client profile configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileConfig {
    pub token: Secret,
    #[serde(default = "default_allowed_agents")]
    pub allowed_agents: Vec<String>,
    #[serde(default)]
    pub aliases: BTreeMap<String, String>,
    #[serde(default = "default_keepalive_seconds")]
    pub keepalive_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keepalive_ms: Option<u64>,
    #[serde(default = "default_stream_default")]
    pub stream_default: bool,
    /// The agent used when a request names none; it must be in `allowed_agents`. Unset: the first
    /// of `allowed_agents` (see [`ProfileConfig::effective_default_agent`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_agent: Option<String>,
    /// The ceiling of every request's tool policy.
    #[serde(default)]
    pub tool_policy: PolicyLevel,
    #[serde(default)]
    pub conversation_key: ConversationKeyMode,
    /// Per request: at the deadline the turn is cancelled and the client gets an error.
    #[serde(default = "default_deadline_seconds")]
    pub deadline_seconds: u64,
    /// The directories agents may use; the first is the agent's cwd. Canonicalised at load.
    #[serde(default)]
    pub workspace_dirs: Vec<PathBuf>,
    /// Used when `workspace_dirs` is empty.
    #[serde(default)]
    pub default_workspace: DefaultWorkspace,
    /// Optional per-profile Pi extensions.
    #[serde(default)]
    pub pi_extensions: Vec<String>,
    /// Passthrough models the profile may use: `<upstream>/*` or an exact `<upstream>/<id>`.
    /// Empty: no passthrough.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    /// Subscription models the profile may use: `<name>/*` or an exact `<name>/<id>`.
    /// Empty: no subscription models.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subscriptions: Vec<String>,
}

impl Default for ProfileConfig {
    /// Every key's default, with an empty token (which `validate` refuses).
    fn default() -> Self {
        Self {
            token: Secret::default(),
            allowed_agents: default_allowed_agents(),
            aliases: BTreeMap::new(),
            keepalive_seconds: default_keepalive_seconds(),
            keepalive_ms: None,
            stream_default: default_stream_default(),
            default_agent: None,
            tool_policy: PolicyLevel::default(),
            conversation_key: ConversationKeyMode::default(),
            deadline_seconds: default_deadline_seconds(),
            workspace_dirs: Vec::new(),
            default_workspace: DefaultWorkspace::default(),
            pi_extensions: Vec::new(),
            models: Vec::new(),
            subscriptions: Vec::new(),
        }
    }
}

/// Whether `resolved` (`<prefix>/<id>`) matches any `<prefix>/*` or exact `<prefix>/<id>` pattern.
pub fn matches_route_pattern(patterns: &[String], resolved: &str) -> bool {
    patterns.iter().any(|pattern| match pattern.strip_suffix("/*") {
        Some(prefix) => resolved
            .strip_prefix(prefix)
            .and_then(|r| r.strip_prefix('/'))
            .is_some_and(|rest| !rest.is_empty()),
        None => pattern == resolved,
    })
}

impl ProfileConfig {
    /// Whether the profile allows the subscription model `<name>/<id>` (`resolved`).
    pub fn allows_subscription(&self, resolved: &str) -> bool {
        matches_route_pattern(&self.subscriptions, resolved)
    }

    /// The agent a request gets when it names none: `default_agent`, else the first allowed one.
    pub fn effective_default_agent(&self) -> Option<&str> {
        self.default_agent
            .as_deref()
            .or_else(|| self.allowed_agents.first().map(String::as_str))
    }

    pub fn keepalive_interval(&self) -> std::time::Duration {
        let dur = if let Some(ms) = self.keepalive_ms {
            std::time::Duration::from_millis(ms)
        } else {
            std::time::Duration::from_secs(self.keepalive_seconds)
        };
        if dur.is_zero() {
            std::time::Duration::from_secs(20)
        } else {
            dur
        }
    }
}

fn default_allowed_agents() -> Vec<String> {
    vec!["fake".to_string()]
}

fn default_keepalive_seconds() -> u64 {
    20
}

fn default_stream_default() -> bool {
    true
}

fn default_deadline_seconds() -> u64 {
    1140
}

/// Whether a model name is non-empty ASCII letters, digits, `-`, `_` or `.` (so never a `/`).
pub fn is_valid_model_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
}

/// Format a TOML deserialization error without leaking source snippets or secrets.
fn format_toml_error(err: &toml::de::Error, input: &str) -> String {
    let message = err.message();
    if let Some(span) = err.span() {
        let prefix = &input[..span.start.min(input.len())];
        let line = prefix.chars().filter(|&c| c == '\n').count() + 1;
        let last_nl = prefix.rfind('\n').map(|idx| idx + 1).unwrap_or(0);
        let col = prefix[last_nl..].chars().count() + 1;
        format!("{message} at line {line}, column {col}")
    } else {
        message.to_string()
    }
}

/// Errors that can occur during config loading, validation, or initialization.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("non-loopback bind address: '{0}' (must be loopback, e.g. 127.0.0.1, ::1, localhost)")]
    NonLoopbackBind(String),
    #[error("token for profile '{profile}' is too short: {len} bytes (minimum is 32 bytes)")]
    TokenTooShort { profile: String, len: usize },
    #[error("duplicate token across profiles")]
    DuplicateToken,
    #[error("invalid keepalive for profile '{profile}': {message}")]
    InvalidKeepalive { profile: String, message: String },
    #[error("invalid [gateway] model_name '{0}': use ASCII letters, digits, '-', '_' or '.', and no '/'")]
    InvalidModelName(String),
    #[error("invalid [gateway] {key}: {message}")]
    InvalidGateway { key: &'static str, message: String },
    #[error("invalid [server] {key}: {message}")]
    InvalidServer { key: &'static str, message: String },
    #[error("invalid [dashboard] {key}: {message}")]
    InvalidDashboard { key: &'static str, message: String },
    #[error("invalid [agents.{agent}]: {message}")]
    InvalidAgent { agent: String, message: String },
    #[error("invalid [models.{name}]: {message}")]
    InvalidModels { name: String, message: String },
    #[error("invalid [subscriptions.{name}]: {message}")]
    InvalidSubscription { name: String, message: String },
    #[error("invalid [chains.{name}]: {message}")]
    InvalidChain { name: String, message: String },
    #[error("invalid profile '{profile}': {message}")]
    InvalidProfile { profile: String, message: String },
    #[error("invalid workspace_dirs entry '{path}' in profile '{profile}': {source}")]
    WorkspaceDir {
        profile: String,
        path: String,
        source: PathError,
    },
    #[error("{what} '{}' overlaps the gateway's folder '{}'", .dir.display(), .protected.display())]
    WorkspaceOverlap {
        what: String,
        dir: PathBuf,
        protected: PathBuf,
    },
    #[error("cannot resolve the gateway folder '{}': {source}", .path.display())]
    ProtectedDir { path: PathBuf, source: PathError },
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TOML parse error: {0}")]
    Toml(String),
    #[error("TOML serialize error: {0}")]
    TomlSer(#[from] toml::ser::Error),
    #[error("config file already exists at '{0}'")]
    AlreadyExists(PathBuf),
    #[error("missing APPDATA / HOME directory")]
    MissingHomeDir,
    #[error("cannot determine parent directory for '{0}'")]
    MissingParentDir(PathBuf),
}

/// Parse a host/bind string into an IP address (`localhost` maps to `127.0.0.1`, surrounding
/// brackets are trimmed).
pub fn bind_ip(bind: &str) -> Option<IpAddr> {
    let host = bind.trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") {
        return Some(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }
    host.parse::<IpAddr>().ok()
}

/// Check if a host/bind string is a loopback address.
pub fn is_loopback(bind: &str) -> bool {
    bind_ip(bind).is_some_and(|ip| ip.is_loopback())
}

impl Config {
    /// Data directory configured either at top level or under `[server]`.
    pub fn data_dir(&self) -> Option<&Path> {
        self.data_dir.as_deref().or(self.server.data_dir.as_deref())
    }

    /// Validate config invariants that need no file system access:
    /// - Bind address must be loopback; `model_name` must be valid.
    /// - `[server]` limits: every duration ≥ 1, `max_resident_agents` 1–32.
    /// - Tokens must be at least 32 bytes and unique across profiles.
    /// - Keepalive and `deadline_seconds` must be greater than zero.
    /// - `allowed_agents` is non-empty and holds `default_agent`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !is_loopback(&self.server.bind) {
            return Err(ConfigError::NonLoopbackBind(self.server.bind.clone()));
        }
        if !is_valid_model_name(&self.gateway.model_name) {
            return Err(ConfigError::InvalidModelName(self.gateway.model_name.clone()));
        }
        if self.gateway.agent_cooldown_max_seconds == 0 {
            return Err(ConfigError::InvalidGateway {
                key: "agent_cooldown_max_seconds",
                message: "must be greater than 0".to_string(),
            });
        }
        self.validate_server()?;
        self.validate_dashboard()?;
        self.validate_agents()?;
        self.validate_upstreams()?;
        self.validate_chains()?;
        self.validate_subscriptions()?;

        let mut seen_tokens = HashSet::new();
        for (name, profile) in &self.profiles {
            if profile.keepalive_seconds == 0 {
                return Err(ConfigError::InvalidKeepalive {
                    profile: name.clone(),
                    message: "keepalive_seconds must be greater than 0".to_string(),
                });
            }
            if let Some(0) = profile.keepalive_ms {
                return Err(ConfigError::InvalidKeepalive {
                    profile: name.clone(),
                    message: "keepalive_ms must be greater than 0".to_string(),
                });
            }
            validate_profile(
                name,
                profile,
                &self.gateway.model_name,
                &self.agents,
                &self.models,
                &self.chains,
                &self.subscriptions,
            )?;

            let token_bytes = profile.token.as_bytes();
            if token_bytes.len() < 32 {
                return Err(ConfigError::TokenTooShort {
                    profile: name.clone(),
                    len: token_bytes.len(),
                });
            }
            if !seen_tokens.insert(profile.token.expose_secret().to_string()) {
                return Err(ConfigError::DuplicateToken);
            }
        }

        Ok(())
    }

    fn validate_server(&self) -> Result<(), ConfigError> {
        let s = &self.server;
        if !(1..=32).contains(&s.max_resident_agents) {
            return Err(ConfigError::InvalidServer {
                key: "max_resident_agents",
                message: format!("must be between 1 and 32, not {}", s.max_resident_agents),
            });
        }
        for (key, value) in [
            ("slot_wait_seconds", s.slot_wait_seconds),
            ("evict_prefer_idle_seconds", s.evict_prefer_idle_seconds),
            ("idle_stop_seconds", s.idle_stop_seconds),
            ("conversation_idle_seconds", s.conversation_idle_seconds),
            ("start_timeout_seconds", s.start_timeout_seconds),
            ("cancel_grace_seconds", s.cancel_grace_seconds),
        ] {
            if value < 1 {
                return Err(ConfigError::InvalidServer {
                    key,
                    message: "must be at least 1".to_string(),
                });
            }
        }
        Ok(())
    }

    fn validate_dashboard(&self) -> Result<(), ConfigError> {
        if self.dashboard.keep_days < 1 {
            return Err(ConfigError::InvalidDashboard {
                key: "keep_days",
                message: "must be at least 1".to_string(),
            });
        }
        if self.dashboard.max_mb < 1 {
            return Err(ConfigError::InvalidDashboard {
                key: "max_mb",
                message: "must be at least 1".to_string(),
            });
        }
        Ok(())
    }

    /// `[models.<name>]` (P5 decision 1).
    fn validate_upstreams(&self) -> Result<(), ConfigError> {
        for (name, up) in &self.models {
            let invalid = |message: String| ConfigError::InvalidModels {
                name: name.clone(),
                message,
            };
            if !is_valid_route_name(name) {
                return Err(invalid("the name must match [a-z0-9][a-z0-9-]*".to_string()));
            }
            if *name == self.gateway.model_name {
                return Err(invalid(format!(
                    "the name must differ from [gateway] model_name '{name}'"
                )));
            }
            let url = reqwest::Url::parse(up.base_url())
                .map_err(|_| invalid("base_url is not a valid URL".to_string()))?;
            let host = url.host_str().unwrap_or("");
            if host.is_empty() {
                return Err(invalid("base_url has no host".to_string()));
            }
            match url.scheme() {
                "https" => {}
                "http" => {
                    if !is_loopback(host) {
                        return Err(invalid(
                            "plain http is only allowed to a loopback host (a key would cross the network in clear); use https"
                                .to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(invalid(
                        "base_url must start with http:// or https://".to_string(),
                    ));
                }
            }
            for (i, key) in up.keys.iter().enumerate() {
                if let Err(e) = KeySource::parse(key) {
                    return Err(invalid(format!("keys[{i}]: {e}")));
                }
            }
            if let Some(list) = &up.models
                && list.iter().any(|m| m.trim().is_empty())
            {
                return Err(invalid("models must not hold an empty id".to_string()));
            }
        }
        Ok(())
    }

    /// `[chains.<name>]` (P5 decision 13).
    fn validate_chains(&self) -> Result<(), ConfigError> {
        for (name, chain) in &self.chains {
            let invalid = |message: String| ConfigError::InvalidChain {
                name: name.clone(),
                message,
            };
            if !is_valid_route_name(name) {
                return Err(invalid("the name must match [a-z0-9][a-z0-9-]*".to_string()));
            }
            if *name == self.gateway.model_name {
                return Err(invalid(
                    "the name must differ from [gateway] model_name".to_string(),
                ));
            }
            if self.models.contains_key(name) {
                return Err(invalid(
                    "the name must differ from every [models.*] upstream".to_string(),
                ));
            }
            if let Some((profile, _)) = self.profiles.iter().find(|(_, p)| p.aliases.contains_key(name)) {
                return Err(invalid(format!(
                    "the name is also an alias of profile '{profile}'"
                )));
            }
            if chain.models.is_empty() || chain.models.len() > 8 {
                return Err(invalid(format!(
                    "models must hold 1 to 8 entries, not {}",
                    chain.models.len()
                )));
            }
            if chain.cooldown_seconds < 1 {
                return Err(invalid("cooldown_seconds must be at least 1".to_string()));
            }
            for entry in &chain.models {
                let ok = entry.split_once('/').is_some_and(|(backend, rest)| {
                    !rest.trim().is_empty()
                        && (self.models.contains_key(backend) || self.subscriptions.contains_key(backend))
                });
                if !ok {
                    return Err(invalid(format!(
                        "entry '{entry}' must be '<upstream>/<id>' or '<subscription>/<id>' with a configured [models.*] or [subscriptions.*] backend (a chain cannot be an entry)"
                    )));
                }
            }
        }
        Ok(())
    }

    /// `[subscriptions.<name>]` (#028 S1).
    fn validate_subscriptions(&self) -> Result<(), ConfigError> {
        for (name, sub) in &self.subscriptions {
            let invalid = |message: String| ConfigError::InvalidSubscription {
                name: name.clone(),
                message,
            };
            if !is_valid_route_name(name) {
                return Err(invalid("the name must match [a-z0-9][a-z0-9-]*".to_string()));
            }
            if is_windows_reserved_name(name) {
                return Err(invalid(format!(
                    "the name '{name}' is a Windows reserved device name"
                )));
            }
            if *name == self.gateway.model_name {
                return Err(invalid(format!(
                    "the name must differ from [gateway] model_name '{name}'"
                )));
            }
            if self.models.contains_key(name) {
                return Err(invalid(
                    "the name must differ from every [models.*] upstream".to_string(),
                ));
            }
            if self.chains.contains_key(name) {
                return Err(invalid(
                    "the name must differ from every [chains.*] chain".to_string(),
                ));
            }
            if self.agents.contains_key(name) {
                return Err(invalid(
                    "the name must differ from every [agents.*] route name".to_string(),
                ));
            }
            if let Some(list) = &sub.models
                && list.iter().any(|m| m.trim().is_empty())
            {
                return Err(invalid("models must not hold an empty id".to_string()));
            }
        }
        Ok(())
    }

    fn validate_agents(&self) -> Result<(), ConfigError> {
        for (name, agent) in &self.agents {
            let invalid = |message: String| ConfigError::InvalidAgent {
                agent: name.clone(),
                message,
            };
            if agent.key.is_some() && agent.key_command.is_some() {
                return Err(invalid(
                    "set `key` or `key_command`, not both (`key_command = \"x\"` means `key = \"!x\"`)"
                        .to_string(),
                ));
            }
            if let Err(e) = agent.key_source() {
                return Err(invalid(format!("key: {e}")));
            }
            if agent.transport == "pi-rpc"
                && agent.model.is_none()
                && agent.provider.as_deref().is_some_and(|p| p != "ollama")
            {
                return Err(invalid(
                    "`model` is required when `provider` is not \"ollama\"".to_string(),
                ));
            }
            if agent.transport != "pi-rpc"
                && agent.transport != "claude-stream-json"
                && agent.transport != "acp"
                && agent.transport != "agy-acp"
            {
                return Err(ConfigError::InvalidAgent {
                    agent: name.clone(),
                    message: format!(
                        "unknown transport: '{}' (expected 'pi-rpc', 'claude-stream-json', 'acp' or 'agy-acp')",
                        agent.transport
                    ),
                });
            }
        }
        Ok(())
    }

    /// Canonicalise every profile's `workspace_dirs` (`workspace.rs` rules); each must be an
    /// existing directory.
    pub fn resolve_workspace_dirs(&mut self) -> Result<(), ConfigError> {
        for (name, profile) in &mut self.profiles {
            let mut resolved = Vec::with_capacity(profile.workspace_dirs.len());
            for dir in &profile.workspace_dirs {
                let path = workspace::resolve_path(dir, Existence::MustExist).map_err(|source| {
                    ConfigError::WorkspaceDir {
                        profile: name.clone(),
                        path: dir.display().to_string(),
                        source,
                    }
                })?;
                if !path.is_dir() {
                    return Err(ConfigError::WorkspaceDir {
                        profile: name.clone(),
                        path: dir.display().to_string(),
                        source: PathError::Missing(format!("{} (not a directory)", dir.display())),
                    });
                }
                resolved.push(path);
            }
            profile.workspace_dirs = resolved;
        }
        Ok(())
    }

    /// Refuse any workspace that overlaps (contains, or lies inside) one of the gateway's own
    /// folders (`protected`: the data folder, `%APPDATA%/gateway`, the config file's folder).
    /// `gateway_cwd` is the folder `serve` started in, checked for each profile with
    /// `default_workspace = "gateway"` and no `workspace_dirs`. A protected folder that doesn't
    /// exist yet is resolved from its nearest existing ancestor.
    pub fn check_workspace_overlap(
        &self,
        protected: &[PathBuf],
        gateway_cwd: Option<&Path>,
    ) -> Result<(), ConfigError> {
        let mut guarded = Vec::with_capacity(protected.len());
        for p in protected {
            let resolved = workspace::resolve_path(p, Existence::AnyAncestor).map_err(|source| {
                ConfigError::ProtectedDir {
                    path: p.clone(),
                    source,
                }
            })?;
            guarded.push(resolved);
        }
        let cwd = match gateway_cwd {
            Some(c) => Some(
                workspace::resolve_path(c, Existence::MustExist).map_err(|source| {
                    ConfigError::ProtectedDir {
                        path: c.to_path_buf(),
                        source,
                    }
                })?,
            ),
            None => None,
        };

        for (name, profile) in &self.profiles {
            let mut dirs: Vec<(String, &Path)> = profile
                .workspace_dirs
                .iter()
                .map(|d| (format!("workspace_dirs entry of profile '{name}'"), d.as_path()))
                .collect();
            if profile.workspace_dirs.is_empty()
                && profile.default_workspace == DefaultWorkspace::Gateway
                && let Some(c) = cwd.as_deref()
            {
                dirs.push((format!("the gateway workspace (cwd) of profile '{name}'"), c));
            }
            for (what, dir) in dirs {
                if let Some(p) = guarded.iter().find(|p| workspace::overlaps(dir, p)) {
                    return Err(ConfigError::WorkspaceOverlap {
                        what,
                        dir: dir.to_path_buf(),
                        protected: p.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Profiles whose `tool_policy` is `unrestricted` (for `gateway check`'s warnings).
    pub fn unrestricted_profiles(&self) -> Vec<&str> {
        self.profiles
            .iter()
            .filter(|(_, p)| p.tool_policy == PolicyLevel::Unrestricted)
            .map(|(n, _)| n.as_str())
            .collect()
    }

    /// `[agents.agy]` (decision 4): the fields it leaves out take AGY's defaults (`command = "agy"`,
    /// `transport = "agy-acp"`, `recycle_after_turns = 20`, `context_tokens = 1000000`), and the
    /// fields that mean nothing for AGY (`provider`, `key_command`, extensions) are refused.
    fn apply_agy_defaults(&mut self, raw: &toml::Table) -> Result<(), ConfigError> {
        let Some(agy) = self.agents.get_mut("agy") else {
            return Ok(());
        };
        let table = raw
            .get("agents")
            .and_then(|a| a.get("agy"))
            .and_then(|a| a.as_table());
        let has = |key: &str| table.is_some_and(|t| t.contains_key(key));
        let invalid = |message: &str| ConfigError::InvalidAgent {
            agent: "agy".to_string(),
            message: message.to_string(),
        };
        if !has("command") {
            agy.command = "agy".to_string();
        }
        if !has("transport") {
            agy.transport = "agy-acp".to_string();
        } else if agy.transport != "agy-acp" && agy.transport != "acp" {
            return Err(invalid("transport must be \"agy-acp\""));
        }
        if !has("recycle_after_turns") {
            agy.recycle_after_turns = 20;
        }
        let caps_has_tokens = table
            .and_then(|t| t.get("capabilities"))
            .and_then(|c| c.as_table())
            .is_some_and(|c| c.contains_key("context_tokens"));
        if !caps_has_tokens {
            agy.capabilities.context_tokens = 1_000_000;
        }
        if agy.provider.is_some() || agy.key_command.is_some() || agy.key.is_some() {
            return Err(invalid(
                "AGY is logged in by the user: `provider`, `key` and `key_command` do not apply",
            ));
        }
        if agy.load_profile_extensions || !agy.extensions.is_empty() {
            return Err(invalid(
                "`extensions` and `load_profile_extensions` are Pi's, not AGY's",
            ));
        }
        Ok(())
    }

    /// `[agents.claude]` (brief #007 P4b decision 1): the fields it leaves out take Claude's
    /// defaults (`command = "claude"`, `transport = "claude-stream-json"`, `recycle_after_turns =
    /// 20`, `context_tokens = 200000`), `confines_paths` is always true, and the fields that mean
    /// nothing for Claude (`provider`, `key_command`, extensions) are refused.
    fn apply_claude_defaults(&mut self, raw: &toml::Table) -> Result<(), ConfigError> {
        let Some(claude) = self.agents.get_mut("claude") else {
            return Ok(());
        };
        let table = raw
            .get("agents")
            .and_then(|a| a.get("claude"))
            .and_then(|a| a.as_table());
        let has = |key: &str| table.is_some_and(|t| t.contains_key(key));
        let invalid = |message: &str| ConfigError::InvalidAgent {
            agent: "claude".to_string(),
            message: message.to_string(),
        };
        if !has("command") {
            claude.command = "claude".to_string();
        }
        if !has("transport") {
            claude.transport = "claude-stream-json".to_string();
        } else if claude.transport != "claude-stream-json" {
            return Err(invalid("transport must be \"claude-stream-json\""));
        }
        if !has("recycle_after_turns") {
            claude.recycle_after_turns = 20;
        }
        let caps_has_tokens = table
            .and_then(|t| t.get("capabilities"))
            .and_then(|c| c.as_table())
            .is_some_and(|c| c.contains_key("context_tokens"));
        if !caps_has_tokens {
            claude.capabilities.context_tokens = 200_000;
        }
        if claude.provider.is_some() || claude.key_command.is_some() || claude.key.is_some() {
            return Err(invalid(
                "Claude is logged in by the user: `provider`, `key` and `key_command` do not apply",
            ));
        }
        if claude.load_profile_extensions || !claude.extensions.is_empty() {
            return Err(invalid(
                "`extensions` and `load_profile_extensions` are Pi's, not Claude's",
            ));
        }
        claude.confines_paths = true;
        Ok(())
    }

    /// Load and validate a configuration from a TOML string, canonicalising `workspace_dirs`.
    pub fn load_from_str(s: &str) -> Result<Self, ConfigError> {
        let mut config: Config =
            toml::from_str(s).map_err(|e| ConfigError::Toml(format_toml_error(&e, s)))?;
        // The raw table tells which keys of `[agents.agy]` were left out (they take AGY's own
        // defaults, not Pi's).
        if let Ok(raw) = s.parse::<toml::Table>() {
            config.apply_agy_defaults(&raw)?;
            config.apply_claude_defaults(&raw)?;
        }
        config.validate()?;
        config.resolve_workspace_dirs()?;
        Ok(config)
    }

    /// Load and validate a configuration from a file path.
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)?;
        Self::load_from_str(&content)
    }
}

fn validate_profile(
    name: &str,
    profile: &ProfileConfig,
    model_name: &str,
    agents: &BTreeMap<String, AgentConfig>,
    upstreams: &BTreeMap<String, UpstreamConfig>,
    chains: &BTreeMap<String, ChainConfig>,
    subscriptions: &BTreeMap<String, SubscriptionConfig>,
) -> Result<(), ConfigError> {
    let invalid = |message: String| ConfigError::InvalidProfile {
        profile: name.to_string(),
        message,
    };
    if profile.allowed_agents.is_empty() {
        return Err(invalid("allowed_agents must name at least one agent".to_string()));
    }
    for agent in &profile.allowed_agents {
        let is_usable = match agent.as_str() {
            "fake" | "pi" => true,
            _ => agents.contains_key(agent),
        };
        if !is_usable {
            return Err(invalid(format!(
                "allowed_agents names '{agent}', which has no usable entry"
            )));
        }
    }
    if let Some(agent) = &profile.default_agent
        && !profile.allowed_agents.contains(agent)
    {
        return Err(invalid(format!(
            "default_agent '{agent}' is not in allowed_agents"
        )));
    }
    if profile.deadline_seconds < 1 {
        return Err(invalid("deadline_seconds must be at least 1".to_string()));
    }
    for pattern in &profile.models {
        if let Some(chain) = chains.get(pattern) {
            // A chain the profile reaches: every entry must be allowed by its own backend list.
            for entry in &chain.models {
                let (backend, _) = entry.split_once('/').unwrap_or((entry.as_str(), ""));
                if subscriptions.contains_key(backend) {
                    if !profile.allows_subscription(entry) {
                        return Err(invalid(format!(
                            "models lists the chain '{pattern}', but its entry '{entry}' is not allowed by the profile's subscriptions patterns"
                        )));
                    }
                } else if !profile.allows_model(entry) {
                    return Err(invalid(format!(
                        "models lists the chain '{pattern}', but its entry '{entry}' is not allowed by the profile's other models patterns"
                    )));
                }
            }
            continue;
        }
        let shape = format!("models entry '{pattern}' must be '<upstream>/*' or '<upstream>/<id>'");
        let Some((upstream, rest)) = pattern.split_once('/') else {
            return Err(invalid(shape));
        };
        if rest.is_empty() {
            return Err(invalid(shape));
        }
        if !upstreams.contains_key(upstream) {
            return Err(invalid(format!(
                "models entry '{pattern}' names '{upstream}', which is not a [models.*] upstream"
            )));
        }
    }
    for pattern in &profile.subscriptions {
        let shape =
            format!("subscriptions entry '{pattern}' must be '<subscription>/*' or '<subscription>/<id>'");
        let Some((sub_name, rest)) = pattern.split_once('/') else {
            return Err(invalid(shape));
        };
        if rest.is_empty() {
            return Err(invalid(shape));
        }
        if !subscriptions.contains_key(sub_name) {
            return Err(invalid(format!(
                "subscriptions entry '{pattern}' names '{sub_name}', which is not a [subscriptions.*] provider"
            )));
        }
    }
    for (alias_key, target) in &profile.aliases {
        let is_gateway_model = alias_key == model_name
            || alias_key
                .strip_prefix(model_name)
                .is_some_and(|r| r.starts_with('/'));
        if is_gateway_model && target_uses_subscription(target, chains, subscriptions) {
            return Err(invalid(format!(
                "alias '{alias_key}' cannot point to subscription target '{target}'"
            )));
        }
    }
    Ok(())
}

fn target_uses_subscription(
    target: &str,
    chains: &BTreeMap<String, ChainConfig>,
    subscriptions: &BTreeMap<String, SubscriptionConfig>,
) -> bool {
    if let Some(chain) = chains.get(target) {
        return chain.models.iter().any(|entry| {
            entry
                .split_once('/')
                .is_some_and(|(backend, rest)| !rest.is_empty() && subscriptions.contains_key(backend))
        });
    }
    target
        .split_once('/')
        .is_some_and(|(backend, rest)| !rest.is_empty() && subscriptions.contains_key(backend))
}

/// The default data folder (`%LOCALAPPDATA%/gateway` on Windows); it holds `work/`.
pub fn default_data_dir() -> Result<PathBuf, ConfigError> {
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        return Ok(PathBuf::from(local).join("gateway"));
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        return Ok(PathBuf::from(home).join(".local").join("share").join("gateway"));
    }
    Err(ConfigError::MissingHomeDir)
}

/// Determine the default config file path (`%APPDATA%/gateway/gateway.toml` on Windows).
pub fn default_config_path() -> Result<PathBuf, ConfigError> {
    if let Ok(appdata) = std::env::var("APPDATA") {
        return Ok(PathBuf::from(appdata).join("gateway").join("gateway.toml"));
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        return Ok(PathBuf::from(home)
            .join(".config")
            .join("gateway")
            .join("gateway.toml"));
    }
    Err(ConfigError::MissingHomeDir)
}

/// A new bearer token: 32 random bytes as 64 hex characters, different from every token in
/// `existing`. Shared by `init`, `profile add` and `profile rotate`.
pub fn new_token(existing: &HashSet<String>) -> String {
    loop {
        let bytes: [u8; 32] = rand::random();
        let token: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        if !existing.contains(&token) {
            return token;
        }
    }
}

/// Initialize a new config file at `target_path`.
///
/// - Refuses to overwrite if `target_path` already exists.
/// - Writes to a temporary file in the same folder first, then renames it (`safe-write.md`).
/// - Writes `zephium` (`read-only`) and `cli` (`all`), both keyed by `hash`, `empty` workspaces.
/// - Returns the written path.
pub fn init_config(target_path: &Path) -> Result<PathBuf, ConfigError> {
    if target_path.exists() {
        return Err(ConfigError::AlreadyExists(target_path.to_path_buf()));
    }

    let parent = target_path
        .parent()
        .ok_or_else(|| ConfigError::MissingParentDir(target_path.to_path_buf()))?;
    std::fs::create_dir_all(parent)?;

    let zephium_token_hex = new_token(&HashSet::new());
    let mut used = HashSet::new();
    used.insert(zephium_token_hex.clone());
    let cli_token_hex = new_token(&used);

    let gateway = GatewayConfig::default();

    let mut zephium_aliases = BTreeMap::new();
    zephium_aliases.insert("claude-code-bridge".to_string(), gateway.model_name.clone());

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "zephium".to_string(),
        ProfileConfig {
            token: Secret::new(zephium_token_hex),
            aliases: zephium_aliases,
            tool_policy: PolicyLevel::ReadOnly,
            conversation_key: ConversationKeyMode::Hash,
            default_workspace: DefaultWorkspace::Empty,
            ..ProfileConfig::default()
        },
    );
    profiles.insert(
        "cli".to_string(),
        ProfileConfig {
            token: Secret::new(cli_token_hex),
            tool_policy: PolicyLevel::All,
            conversation_key: ConversationKeyMode::Hash,
            default_workspace: DefaultWorkspace::Empty,
            ..ProfileConfig::default()
        },
    );

    let config = Config {
        data_dir: None,
        gateway,
        server: ServerConfig::default(),
        agents: BTreeMap::new(),
        profiles,
        models: BTreeMap::new(),
        chains: BTreeMap::new(),
        subscriptions: BTreeMap::new(),
        dashboard: DashboardConfig::default(),
    };

    let mut content = toml::to_string_pretty(&config)?;
    content.push_str(
        "\n# [agents.pi]\n\
         # transport = \"pi-rpc\"\n\
         # command = \"pi\"\n\
         # provider = \"ollama\"\n\
         # model = \"gemma4:31b-cloud\"\n\
         \n\
         # [agents.agy]\n\
         # command = \"agy\"\n\
         # transport = \"agy-acp\"\n\
         # model = \"gemini-3.8-flash-medium\"\n\
         \n\
         # [agents.claude]\n\
         # command = \"claude\"\n\
         # transport = \"claude-stream-json\"\n\
         # model = \"claude-sonnet-5-5\"\n\
         \n\
         # Passthrough upstreams: a request for model \"<name>/<id>\" goes straight to the upstream.\n\
         # A key source is \"!<command>\", \"env:<NAME>\" or \"dotenv:<path>#<NAME>\".\n\
         # Allow them per profile with, in [profiles.<name>]:\n\
         # models = [\"mistral/*\"]\n\
         \n\
         # [models.mistral]\n\
         # base_url = \"https://api.mistral.ai/v1\"\n\
         # keys = [\"dotenv:C:/path/to/.env#MISTRAL_0\"]\n\
         \n\
         # [models.gemini]\n\
         # base_url = \"https://generativelanguage.googleapis.com/v1beta/openai\"\n\
         # keys = [\"dotenv:C:/path/to/.env#GEMINI_0\"]\n\
         \n\
         # [models.openrouter]\n\
         # base_url = \"https://openrouter.ai/api/v1\"\n\
         # keys = [\"dotenv:C:/path/to/.env#OPENROUTER_0\"]\n\
         \n\
         # [models.ollama]\n\
         # base_url = \"https://ollama.com/v1\"\n\
         # keys = [\"env:OLLAMA_API_KEY\"]\n\
         \n\
         # [models.ollama-local]\n\
         # base_url = \"http://127.0.0.1:11434/v1\"\n\
         \n\
         # Subscription model providers: raw model access through your own consumer subscription.\n\
         # Allow them per profile with, in [profiles.<name>]:\n\
         # subscriptions = [\"anthropic/*\"]\n\
         # Then log in with: gateway sub login anthropic\n\
         # [subscriptions.anthropic]\n\
         # type = \"anthropic\"\n\
         # thinking = \"expose\"\n\
         \n\
         # A fallback chain: ask for model \"free\"; the entries are tried in order when one fails\n\
         # (401, 402, 403, 404, 408, 429, 5xx or unreachable) before any reply byte is sent.\n\
         # A profile reaches it with models = [\"free\", \"openrouter/*\", \"mistral/*\", \"gemini/*\"].\n\
         # Known limit: a fallback moves the same request body to another provider, so a\n\
         # conversation that carries Gemini tool-call signatures may not work elsewhere.\n\
         # [chains.free]\n\
         # models = [\"openrouter/openrouter/free\", \"mistral/ministral-8b-latest\", \"gemini/gemini-3.1-flash-lite\"]\n\
         # cooldown_seconds = 60\n",
    );

    // Atomic safe-write via temp file in the same directory:
    // Generate random suffix for temp file
    let suffix: [u8; 8] = rand::random();
    let suffix_hex: String = suffix.iter().map(|b| format!("{:02x}", b)).collect();
    let temp_path = parent.join(format!(".gateway_init_{}.tmp", suffix_hex));

    let write_res = (|| -> Result<(), std::io::Error> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        file.write_all(content.as_bytes())?;
        file.flush()?;
        file.sync_all()?;
        std::fs::rename(&temp_path, target_path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&temp_path);
        return Err(ConfigError::Io(err));
    }

    Ok(target_path.to_path_buf())
}
