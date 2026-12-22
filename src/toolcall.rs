//! The JSON tool-call protocol (plan §4.5; brief #004 decision 11). Pure: no I/O, no supervisor.
//!
//! - [`protocol_prompt`]: the session's fixed system prompt, the #001 S2 wording with the agent's
//!   own tools (`launch::LaunchPlan::own_tools`) in place of "read, grep, find, ls".
//! - [`ClientTools`]: the request's `tools` and `tool_choice`; [`render_offer`] tells the agent
//!   which client tools exist ("The client offers the tool `<name>` …").
//! - [`ReplyParser`]: holds the reply only while it could still be the JSON line; once the first
//!   non-space character isn't `{`, everything streams as text.
//! - [`parse_reply`]: a held reply → text plus validated tool calls, or a [`ToolCallError`] that
//!   becomes one repair turn ([`repair_message`]).

use serde_json::{Map, Value};

use crate::api::sse::ToolCallInput;

/// One tool the client offers.
#[derive(Debug, Clone)]
pub struct ClientTool {
    pub name: String,
    pub description: Option<String>,
    /// The tool's JSON schema (`{}` when the client sent none).
    pub parameters: Value,
    validator: Option<std::sync::Arc<jsonschema::Validator>>,
}

impl PartialEq for ClientTool {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.description == other.description
            && self.parameters == other.parameters
    }
}

/// The request's `tool_choice`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ToolChoice {
    #[default]
    Auto,
    /// Offer no tools at all.
    None,
    /// At least one call.
    Required,
    /// At least one call of this tool.
    Named(String),
}

/// What the client offers this turn.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ClientTools {
    pub tools: Vec<ClientTool>,
    pub choice: ToolChoice,
}

/// Why a request's tools or a reply's tool calls were refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ToolCallError {
    /// The request: a tool's schema doesn't compile (remote `$ref`s are never fetched).
    #[error("the schema of tool '{tool}' is invalid: {message}")]
    InvalidSchema { tool: String, message: String },
    /// The request: `tool_choice` isn't `auto`, `none`, `required` or an offered function.
    #[error("invalid tool_choice: {0}")]
    InvalidChoice(String),
    /// The reply: held text that isn't JSON at all.
    #[error("the reply starts with '{{' but is not valid JSON: {0}")]
    NotJson(String),
    /// The reply: JSON, but not `{"text"?: string, "tool_calls"?: [{"name", "arguments"}]}`.
    #[error(
        "the reply is not of the form {{\"text\"?: string, \"tool_calls\"?: [{{\"name\", \"arguments\"}}]}}: {0}"
    )]
    BadShape(String),
    #[error("'{0}' is not a tool the client offers")]
    UnknownTool(String),
    #[error("the arguments of '{tool}' don't match its schema: {message}")]
    BadArguments { tool: String, message: String },
    #[error("tool_choice is 'required' but the reply calls no tool")]
    CallRequired,
    #[error("tool_choice names '{0}' but the reply doesn't call it")]
    NamedToolMissing(String),
}

impl ClientTools {
    /// Read `tools[].function.{name, description, parameters}` and `tool_choice` from a raw
    /// request, compiling each schema. Tools without a name are skipped (P1 already refuses them).
    pub fn from_request(request: &Value) -> Result<Self, ToolCallError> {
        let mut tools = Vec::new();
        for tool in request
            .get("tools")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(function) = tool.get("function") else {
                continue;
            };
            let Some(name) = function
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
            else {
                continue;
            };
            let parameters = function
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| Value::Object(Map::new()));
            let validator =
                jsonschema::validator_for(&parameters).map_err(|e| ToolCallError::InvalidSchema {
                    tool: name.to_string(),
                    message: e.to_string(),
                })?;
            tools.push(ClientTool {
                name: name.to_string(),
                description: function
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                parameters,
                validator: Some(std::sync::Arc::new(validator)),
            });
        }

        let choice = match request.get("tool_choice") {
            None | Some(Value::Null) => ToolChoice::Auto,
            Some(Value::String(s)) => match s.as_str() {
                "auto" => ToolChoice::Auto,
                "none" => ToolChoice::None,
                "required" => ToolChoice::Required,
                other => return Err(ToolCallError::InvalidChoice(format!("'{other}'"))),
            },
            Some(obj @ Value::Object(_)) => {
                let name = obj
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolCallError::InvalidChoice("an object without function.name".into()))?;
                if !tools.iter().any(|t| t.name == name) {
                    return Err(ToolCallError::InvalidChoice(format!(
                        "'{name}' is not an offered tool"
                    )));
                }
                ToolChoice::Named(name.to_string())
            }
            Some(other) => return Err(ToolCallError::InvalidChoice(other.to_string())),
        };
        Ok(Self { tools, choice })
    }

    /// The tools actually offered: none under `tool_choice: "none"`.
    pub fn offered(&self) -> &[ClientTool] {
        if self.choice == ToolChoice::None {
            &[]
        } else {
            &self.tools
        }
    }

    /// Whether the reply must call a tool (`required` or a named choice) with tools offered.
    pub fn must_call(&self) -> bool {
        !self.offered().is_empty() && matches!(self.choice, ToolChoice::Required | ToolChoice::Named(_))
    }

    /// How the reply parser treats this turn.
    pub fn parse_mode(&self) -> ParseMode {
        if self.offered().is_empty() {
            ParseMode::TextOnly
        } else if self.must_call() {
            ParseMode::MustCall
        } else {
            ParseMode::Auto
        }
    }
}

/// The prompt that worked in the agent probes, with the agent's own tools.
pub fn protocol_prompt(own_tools: &[&str]) -> String {
    let mine = if own_tools.is_empty() {
        "1. YOUR tools: you have none in this session.".to_string()
    } else {
        format!(
            "1. YOUR tools ({}) run on this machine. Use them through native tool calls. They are never written as text.",
            own_tools.join(", ")
        )
    };
    let mut lines = vec![
        "You answer for a client application.".to_string(),
        "There are two kinds of tools.".to_string(),
        mine,
        "2. CLIENT tools run in the client app. They exist only when the user's message says 'The client offers the tool <name>'. To call one, your whole reply is one line: {\"tool_calls\":[{\"name\":\"<name>\",\"arguments\":{...}}]}".to_string(),
    ];
    if !own_tools.is_empty() {
        lines.push(format!("{} are never client tools.", join_and(own_tools)));
    }
    lines.push("If no tool is needed, reply with plain text.".to_string());
    lines.join("\n")
}

/// `a`, `a and b`, `a, b and c`.
fn join_and(items: &[&str]) -> String {
    match items {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// The block at the top of a turn's user message that names the client's tools. With no tool
/// offered (none sent, or `tool_choice: "none"`) it says so, for a session that saw tools before.
pub fn render_offer(tools: &ClientTools) -> String {
    let offered = tools.offered();
    if offered.is_empty() {
        return "The client offers no tools for this reply.".to_string();
    }
    let mut out = Vec::new();
    for t in offered {
        let schema = serde_json::to_string(&t.parameters).unwrap_or_else(|_| "{}".to_string());
        let mut line = format!("The client offers the tool `{}`", t.name);
        if let Some(d) = t.description.as_deref().filter(|d| !d.trim().is_empty()) {
            line.push_str(&format!(": {}", d.trim()));
        }
        line.push_str(&format!(". Its arguments follow this JSON schema: {schema}"));
        out.push(line);
    }
    match &tools.choice {
        ToolChoice::Required => out.push("This reply must call at least one client tool.".to_string()),
        ToolChoice::Named(n) => out.push(format!("This reply must call the client tool `{n}`.")),
        ToolChoice::Auto | ToolChoice::None => {}
    }
    out.join("\n")
}

/// How [`ReplyParser`] treats a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseMode {
    /// No client tools: every byte streams as text at once.
    TextOnly,
    /// Hold while the reply could still be the JSON line.
    Auto,
    /// A call is required: a plain-text reply would need a repair, so everything is held.
    MustCall,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum State {
    /// Only whitespace so far (held).
    Undecided,
    Streaming,
    Holding,
}

/// Splits a streamed reply into text to forward now and a held reply to parse at the end.
#[derive(Debug, Clone)]
pub struct ReplyParser {
    mode: ParseMode,
    state: State,
    held: String,
}

/// What a finished reply turned out to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finished {
    /// Everything was already streamed as text.
    Streamed,
    /// The whole reply was held: parse it with [`parse_reply`].
    Held(String),
}

impl ReplyParser {
    pub fn new(mode: ParseMode) -> Self {
        Self {
            mode,
            state: if mode == ParseMode::TextOnly {
                State::Streaming
            } else {
                State::Undecided
            },
            held: String::new(),
        }
    }

    /// Whether the reply is being held (keepalives continue meanwhile).
    pub fn is_holding(&self) -> bool {
        self.state != State::Streaming
    }

    /// Feed one delta; returns the text to stream now (empty while held).
    pub fn push(&mut self, delta: &str) -> String {
        match self.state {
            State::Streaming => delta.to_string(),
            State::Holding => {
                self.held.push_str(delta);
                String::new()
            }
            State::Undecided => {
                self.held.push_str(delta);
                match self.held.trim_start().chars().next() {
                    None => String::new(),
                    Some('{') => {
                        self.state = State::Holding;
                        String::new()
                    }
                    Some(_) if self.mode == ParseMode::MustCall => {
                        self.state = State::Holding;
                        String::new()
                    }
                    Some(_) => {
                        self.state = State::Streaming;
                        std::mem::take(&mut self.held)
                    }
                }
            }
        }
    }

    /// The reply ended. A reply of only whitespace was held and is returned as streamed text.
    pub fn finish(self) -> (String, Finished) {
        match self.state {
            State::Streaming => (String::new(), Finished::Streamed),
            State::Undecided if self.mode != ParseMode::MustCall => (self.held, Finished::Streamed),
            State::Undecided | State::Holding => (String::new(), Finished::Held(self.held)),
        }
    }
}

/// A parsed reply: optional text and validated calls (IDs `call_<24 hex>`).
#[derive(Debug, Clone)]
pub struct Reply {
    pub text: Option<String>,
    pub tool_calls: Vec<ToolCallInput>,
}

fn new_call_id() -> String {
    let bytes: [u8; 12] = rand::random();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("call_{hex}")
}

/// Parse and validate a held reply against what the client offers.
///
/// - A reply that doesn't start with `{` (held only under `MustCall`) is plain text: valid only
///   if no call is required.
/// - JSON without `text` or `tool_calls` keys is plain text too (the agent answered in JSON).
pub fn parse_reply(held: &str, tools: &ClientTools) -> Result<Reply, ToolCallError> {
    let trimmed = held.trim();
    if !trimmed.starts_with('{') {
        check_choice(tools, &[])?;
        return Ok(Reply {
            text: Some(held.to_string()),
            tool_calls: Vec::new(),
        });
    }
    let value: Value = serde_json::from_str(trimmed).map_err(|e| ToolCallError::NotJson(e.to_string()))?;
    let Value::Object(obj) = value else {
        return Err(ToolCallError::BadShape("not an object".into()));
    };
    if !obj.contains_key("text") && !obj.contains_key("tool_calls") {
        check_choice(tools, &[])?;
        return Ok(Reply {
            text: Some(held.to_string()),
            tool_calls: Vec::new(),
        });
    }

    let text = match obj.get("text") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(ToolCallError::BadShape("'text' is not a string".into())),
    };
    let raw_calls = match obj.get("tool_calls") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => a.clone(),
        Some(_) => return Err(ToolCallError::BadShape("'tool_calls' is not an array".into())),
    };

    let mut calls = Vec::with_capacity(raw_calls.len());
    for (i, raw) in raw_calls.iter().enumerate() {
        let Some(name) = raw.get("name").and_then(Value::as_str) else {
            return Err(ToolCallError::BadShape(format!(
                "tool_calls[{i}] has no string 'name'"
            )));
        };
        let arguments = match raw.get("arguments") {
            None | Some(Value::Null) => Value::Object(Map::new()),
            Some(Value::String(s)) => serde_json::from_str(s).map_err(|e| ToolCallError::BadArguments {
                tool: name.to_string(),
                message: format!("a string that isn't JSON: {e}"),
            })?,
            Some(v) => v.clone(),
        };
        let Some(tool) = tools.offered().iter().find(|t| t.name == name) else {
            return Err(ToolCallError::UnknownTool(name.to_string()));
        };
        if let Some(validator) = &tool.validator {
            let errors: Vec<String> = validator.iter_errors(&arguments).map(|e| e.to_string()).collect();
            if !errors.is_empty() {
                return Err(ToolCallError::BadArguments {
                    tool: name.to_string(),
                    message: errors.join("; "),
                });
            }
        }
        calls.push(ToolCallInput {
            index: Some(i),
            id: Some(new_call_id()),
            name: name.to_string(),
            arguments,
        });
    }
    check_choice(tools, &calls)?;
    Ok(Reply {
        text: text.filter(|t| !t.is_empty()),
        tool_calls: calls,
    })
}

fn check_choice(tools: &ClientTools, calls: &[ToolCallInput]) -> Result<(), ToolCallError> {
    if tools.offered().is_empty() {
        return Ok(());
    }
    match &tools.choice {
        ToolChoice::Required if calls.is_empty() => Err(ToolCallError::CallRequired),
        ToolChoice::Named(n) if !calls.iter().any(|c| &c.name == n) => {
            Err(ToolCallError::NamedToolMissing(n.clone()))
        }
        _ => Ok(()),
    }
}

/// The user message of the one repair turn.
pub fn repair_message(err: &ToolCallError) -> String {
    format!(
        "Your last reply could not be used: {err}. Reply again. To call a client tool, your whole reply is one line: {{\"tool_calls\":[{{\"name\":\"<name>\",\"arguments\":{{...}}}}]}}; otherwise reply with plain text."
    )
}
