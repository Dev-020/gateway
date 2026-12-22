//! Agent adapter interface and implementations.

pub mod acp;
pub mod agy_acp;
pub mod claude;
pub mod fake;
pub mod pi;

use async_trait::async_trait;
use tokio::sync::mpsc;

/// Agent kind identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AgentKind {
    Fake,
    Pi,
    Claude,
    Agy,
}

impl AgentKind {
    /// The media this kind takes when `capabilities.input` is not configured: Pi is text-only (set
    /// it per model), AGY and Claude take images, the fake takes everything.
    pub fn default_input(&self) -> Vec<Modality> {
        match self {
            AgentKind::Fake => Modality::ALL.to_vec(),
            AgentKind::Pi => vec![Modality::Text],
            AgentKind::Agy => vec![Modality::Text, Modality::Image],
            AgentKind::Claude => vec![Modality::Text, Modality::Image, Modality::File],
        }
    }
}

impl std::str::FromStr for AgentKind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "fake" => Ok(AgentKind::Fake),
            "pi" => Ok(AgentKind::Pi),
            "claude" => Ok(AgentKind::Claude),
            "agy" => Ok(AgentKind::Agy),
            other => Err(format!("unknown agent kind: '{other}'")),
        }
    }
}

impl std::fmt::Display for AgentKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AgentKind::Fake => write!(f, "fake"),
            AgentKind::Pi => write!(f, "pi"),
            AgentKind::Claude => write!(f, "claude"),
            AgentKind::Agy => write!(f, "agy"),
        }
    }
}

/// Specifications for starting a session with an agent.
#[derive(Debug, Clone, Default)]
pub struct SessionSpec {
    pub system_prompt: Option<String>,
    /// The request's effective tool policy: the profile's, or narrower (`X-Gateway-Tool-Policy`).
    pub tool_policy: crate::policy::PolicyLevel,
    /// The conversation binding this session belongs to.
    pub binding: Option<crate::keying::Binding>,
    /// Workspace directories this session is restricted to.
    pub dirs: Vec<std::path::PathBuf>,
    /// The gateway's fixed protocol prompt.
    pub protocol_prompt: Option<String>,
    /// Extensions to load for this session.
    pub extensions: Vec<String>,
}

/// Handle to a running agent session.
#[derive(Debug, Clone)]
pub struct SessionHandle {
    pub id: String,
}

/// A kind of input an agent can take (`capabilities.input`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Modality {
    Text,
    Image,
    Audio,
    /// A document such as a PDF.
    File,
}

impl Modality {
    /// Every modality, in display order.
    pub const ALL: [Modality; 4] = [Modality::Text, Modality::Image, Modality::Audio, Modality::File];
}

impl std::fmt::Display for Modality {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Modality::Text => "text",
            Modality::Image => "image",
            Modality::Audio => "audio",
            Modality::File => "file",
        })
    }
}

/// Capabilities advertised by an agent adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    /// The media the agent takes with its configured model. `Text` is always implied.
    pub input: Vec<Modality>,
    pub context_tokens: usize,
    pub recycle_after_turns: usize,
}

impl Capabilities {
    /// Whether the agent takes this kind of input.
    pub fn takes(&self, m: Modality) -> bool {
        m == Modality::Text || self.input.contains(&m)
    }
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            input: Modality::ALL.to_vec(),
            context_tokens: 200_000,
            recycle_after_turns: usize::MAX,
        }
    }
}

/// A single turn input sent to an agent.
#[derive(Debug, Clone, Default)]
pub struct AgentTurn {
    pub prompt: String,
    pub is_delta: bool,
    /// The newest user message's images, for agents that take them (decision 9).
    pub images: Vec<TurnImage>,
    /// The newest user message's documents (PDFs), for agents that take them.
    pub files: Vec<TurnFile>,
}

/// An image of a turn, decoded from a `data:` URL: its MIME type and its base64 payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnImage {
    pub mime_type: String,
    pub data: String,
}

/// A document of a turn, decoded from a `data:` URL: its MIME type and its base64 payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnFile {
    pub mime_type: String,
    pub data: String,
}

impl AgentTurn {
    pub fn full(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            is_delta: false,
            images: Vec::new(),
            files: Vec::new(),
        }
    }

    pub fn delta(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            is_delta: true,
            images: Vec::new(),
            files: Vec::new(),
        }
    }

    /// The same turn with documents attached.
    pub fn with_files(mut self, files: Vec<TurnFile>) -> Self {
        self.files = files;
        self
    }

    /// The same turn with images attached.
    pub fn with_images(mut self, images: Vec<TurnImage>) -> Self {
        self.images = images;
        self
    }
}

/// Streaming events emitted by an agent.
#[derive(Debug, Clone)]
pub enum AgentEvent {
    TextDelta(String),
    ToolActivity(String),
    Usage {
        prompt_tokens: usize,
        completion_tokens: usize,
    },
    Error(String),
}

/// Outcome of a completed agent turn.
#[derive(Debug, Clone, Default)]
pub struct TurnOutcome {
    pub finish_reason: String,
    pub tool_calls: Vec<crate::api::sse::ToolCallInput>,
    /// True when the adapter synthesized a client-visible refusal line after a refused tool
    /// request ended with empty text (#022).
    pub refusal_line: bool,
}

/// Health status of an adapter.
#[derive(Debug, Clone)]
pub struct Health {
    pub available: bool,
    pub message: Option<String>,
}

/// Trait implemented by all backends (fake agent in P1, real agents in later phases).
#[async_trait]
pub trait Adapter: Send + Sync {
    fn kind(&self) -> AgentKind;
    async fn start(
        &self,
        spec: &SessionSpec,
    ) -> Result<SessionHandle, Box<dyn std::error::Error + Send + Sync>>;
    async fn send(
        &self,
        s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>>;
    async fn cancel(&self, s: &SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    async fn stop(&self, s: SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    async fn new_context(&self, s: &SessionHandle) -> Result<bool, Box<dyn std::error::Error + Send + Sync>>;
    fn is_alive(&self, _s: &SessionHandle) -> bool {
        true
    }
    fn capabilities(&self) -> Capabilities;
    fn confines_paths(&self) -> bool {
        false
    }
    async fn health(&self) -> Health;
}
