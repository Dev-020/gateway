//! Pure wire translation between OpenAI `/v1/chat/completions` and Anthropic `/v1/messages`.
//!
//! No I/O, no clock, no logging.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

pub use crate::api::sse::SseFrameDecoder;
use crate::api::sse::{
    CHUNK_SIZE_BYTES, MAX_TEXT_BYTES, MAX_TOOL_ARGUMENT_BYTES, MAX_TOOL_CALLS, chunk_text, format_sse_data,
    format_sse_error,
};
use crate::api::types::{
    ChatChoice, ChatCompletionChunk, ChatCompletionResponse, ChunkChoice, ChunkDelta, ChunkFunctionCall,
    ChunkToolCall, FunctionCall, ResponseMessage, ToolCall, Usage,
};
use crate::config::ThinkingOutputMode;
use crate::subscriptions::effort::EffortLevel;
use crate::tool_ids::outbound_tool_id;

pub type ThinkingMode = ThinkingOutputMode;

/// Required Claude Code identity prefix in the Anthropic `system` array (confirmed in Stage 0A).
pub const CLAUDE_CODE_SYSTEM_PREFIX: &str = "You are Claude Code, Anthropic's official CLI for Claude.";

/// Default `max_tokens` when neither the request nor model metadata specifies one.
pub const DEFAULT_MAX_TOKENS: usize = 8_192;

/// Upper cap for the model metadata default when the client omits `max_tokens`.
pub const MAX_DEFAULT_MODEL_TOKENS: usize = 32_000;

/// Maximum `stop` sequences allowed by OpenAI and Anthropic.
pub const MAX_STOP_SEQUENCES: usize = 4;

const CANONICAL_TOOL_NAMES: [&str; 9] = [
    "Read",
    "Write",
    "Edit",
    "Bash",
    "Grep",
    "Glob",
    "AskUserQuestion",
    "WebFetch",
    "WebSearch",
];

/// Model capability metadata extracted from Anthropic `GET /v1/models`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelInfo {
    pub id: String,
    pub max_tokens: Option<usize>,
    pub adaptive: bool,
    pub between_tools: bool,
    pub effort_levels: Vec<EffortLevel>,
}

impl ModelInfo {
    /// Construct metadata for a model whose capabilities are unknown (e.g. cold-cache fallback).
    pub fn unknown(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            max_tokens: None,
            adaptive: false,
            between_tools: false,
            effort_levels: Vec::new(),
        }
    }

    /// Parse one entry from Anthropic's `GET /v1/models` `data` array.
    pub fn from_anthropic_json(val: &Value) -> Option<Self> {
        let id = val.get("id")?.as_str()?.trim();
        if id.is_empty() {
            return None;
        }
        let max_tokens = val
            .get("max_tokens")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n > 0);
        let thinking_types = val
            .get("capabilities")
            .and_then(|c| c.get("thinking"))
            .and_then(|t| t.get("types"));
        let adaptive = thinking_types
            .and_then(|t| t.get("adaptive"))
            .and_then(|a| a.get("supported"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let between_tools = thinking_types
            .and_then(|t| t.get("between_tools"))
            .and_then(|b| b.get("supported"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let effort_obj = val.get("capabilities").and_then(|c| c.get("effort"));
        let effort_levels = EffortLevel::ALL
            .iter()
            .copied()
            .filter(|level| {
                effort_obj
                    .and_then(|e| e.get(level.as_str()))
                    .and_then(|l| l.get("supported"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            })
            .collect();
        Some(Self {
            id: id.to_string(),
            max_tokens,
            adaptive,
            between_tools,
            effort_levels,
        })
    }
}

/// Parse Anthropic's `GET /v1/models` response body into [`ModelInfo`] records.
pub fn parse_models_response(val: &Value) -> Vec<ModelInfo> {
    val.get("data")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(ModelInfo::from_anthropic_json).collect())
        .unwrap_or_default()
}

/// Error produced when validating or translating an OpenAI request to Anthropic format.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct TranslateError {
    pub message: String,
    pub code: &'static str,
}

impl TranslateError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: "invalid_request_error",
        }
    }

    pub fn unsupported_content(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: "unsupported_content",
        }
    }
}

/// Bidirectional tool-name mapping between client tool names and Claude Code PascalCase names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolNames {
    to_anthropic: HashMap<String, String>,
    to_client: HashMap<String, String>,
}

impl ToolNames {
    /// Build a tool-name map from client tool names.
    ///
    /// Maps case-insensitive matches of Claude Code's canonical names (`Read`, `Write`, `Edit`,
    /// `Bash`, `Grep`, `Glob`, `AskUserQuestion`, `WebFetch`, `WebSearch`) to PascalCase.
    /// If two client tools would land on the same canonical name, or a canonical name is already
    /// used by another client tool, neither is renamed.
    pub fn from_names<'a, I>(names: I) -> Self
    where
        I: IntoIterator<Item = &'a str>,
    {
        let client_names: Vec<&str> = names.into_iter().collect();
        let mut counts: HashMap<&'static str, usize> = HashMap::new();
        for &name in &client_names {
            if let Some(canon) = canonical_tool_name(name) {
                *counts.entry(canon).or_insert(0) += 1;
            }
        }

        let mut map = Self::default();
        for &name in &client_names {
            if let Some(canon) = canonical_tool_name(name)
                && counts.get(canon).copied().unwrap_or(0) == 1
                && name != canon
            {
                map.to_anthropic.insert(name.to_string(), canon.to_string());
                map.to_client.insert(canon.to_string(), name.to_string());
            }
        }
        map
    }

    /// Map a client tool name to the name sent to Anthropic.
    pub fn to_anthropic<'a>(&'a self, client_name: &'a str) -> &'a str {
        self.to_anthropic
            .get(client_name)
            .map(String::as_str)
            .unwrap_or(client_name)
    }

    /// Map an Anthropic `tool_use` name back to the client's original casing.
    pub fn to_client<'a>(&'a self, anthropic_name: &'a str) -> &'a str {
        self.to_client
            .get(anthropic_name)
            .map(String::as_str)
            .unwrap_or(anthropic_name)
    }
}

fn canonical_tool_name(name: &str) -> Option<&'static str> {
    CANONICAL_TOOL_NAMES
        .iter()
        .copied()
        .find(|canon| canon.eq_ignore_ascii_case(name))
}

/// Output of [`translate_request`].
#[derive(Debug, Clone, PartialEq)]
pub struct Translated {
    pub body: Value,
    pub dropped_settings: Vec<&'static str>,
    pub tool_names: ToolNames,
    pub stream: bool,
    pub include_usage: bool,
}

/// Translate an OpenAI `/v1/chat/completions` JSON request into an Anthropic `/v1/messages` body.
pub fn translate_request(
    req: &Value,
    model: &ModelInfo,
    thinking: ThinkingMode,
) -> Result<Translated, TranslateError> {
    translate_request_with_effort(req, model, thinking, None)
}

/// Translate an OpenAI request into an Anthropic `/v1/messages` body, optionally setting `output_config.effort`.
pub fn translate_request_with_effort(
    req: &Value,
    model: &ModelInfo,
    thinking: ThinkingMode,
    effort: Option<EffortLevel>,
) -> Result<Translated, TranslateError> {
    let obj = req
        .as_object()
        .ok_or_else(|| TranslateError::bad_request("Request body must be a JSON object"))?;

    let mut dropped_settings = Vec::new();
    for key in ["temperature", "top_p"] {
        if obj.get(key).is_some_and(|v| !v.is_null()) {
            dropped_settings.push(key);
        }
    }

    if let Some(n_val) = obj.get("n").filter(|v| !v.is_null())
        && n_val.as_u64() != Some(1)
    {
        return Err(TranslateError::bad_request(
            "Parameter 'n' other than 1 is not supported",
        ));
    }

    let stream = match obj.get("stream") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(TranslateError::bad_request("Field 'stream' must be a boolean")),
    };

    let include_usage = match obj.get("stream_options") {
        None | Some(Value::Null) => false,
        Some(Value::Object(so)) => match so.get("include_usage") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => {
                return Err(TranslateError::bad_request(
                    "Field 'stream_options.include_usage' must be a boolean",
                ));
            }
        },
        Some(_) => {
            return Err(TranslateError::bad_request(
                "Field 'stream_options' must be an object",
            ));
        }
    };

    let max_tokens = resolve_max_tokens(obj, model)?;
    let stop_sequences = resolve_stop_sequences(obj.get("stop"))?;

    let (anthropic_tools, tool_names) = translate_tools(obj.get("tools"))?;
    let tool_choice = translate_tool_choice(
        obj.get("tool_choice"),
        obj.get("parallel_tool_calls"),
        &tool_names,
        anthropic_tools.as_ref().is_some_and(|t| !t.is_empty()),
    )?;

    let (system_blocks, anthropic_messages) = translate_messages(obj.get("messages"), &tool_names)?;

    let mut body = Map::new();
    body.insert("model".to_string(), Value::String(model.id.clone()));
    body.insert("max_tokens".to_string(), Value::from(max_tokens));
    body.insert("system".to_string(), Value::Array(system_blocks));
    body.insert("messages".to_string(), Value::Array(anthropic_messages));
    body.insert("stream".to_string(), Value::Bool(stream));

    if let Some(stops) = stop_sequences {
        body.insert("stop_sequences".to_string(), Value::Array(stops));
    }
    if let Some(tools) = anthropic_tools
        && !tools.is_empty()
    {
        body.insert("tools".to_string(), Value::Array(tools));
    }
    if let Some(tc) = tool_choice {
        body.insert("tool_choice".to_string(), tc);
    }
    if model.adaptive {
        let display = match thinking {
            ThinkingMode::Expose => "summarized",
            ThinkingMode::Omit => "omitted",
        };
        body.insert(
            "thinking".to_string(),
            json!({ "type": "adaptive", "display": display }),
        );
    }
    if let Some(level) = effort {
        body.insert("output_config".to_string(), json!({ "effort": level.as_str() }));
    }

    Ok(Translated {
        body: Value::Object(body),
        dropped_settings,
        tool_names,
        stream,
        include_usage,
    })
}

fn resolve_max_tokens(obj: &Map<String, Value>, model: &ModelInfo) -> Result<usize, TranslateError> {
    for field in ["max_tokens", "max_completion_tokens"] {
        if let Some(val) = obj.get(field).filter(|v| !v.is_null()) {
            let n = val
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    TranslateError::bad_request(format!("Field '{field}' must be a positive integer"))
                })?;
            return Ok(n);
        }
    }
    Ok(model
        .max_tokens
        .filter(|&m| m > 0)
        .map(|m| m.min(MAX_DEFAULT_MODEL_TOKENS))
        .unwrap_or(DEFAULT_MAX_TOKENS))
}

fn resolve_stop_sequences(val: Option<&Value>) -> Result<Option<Vec<Value>>, TranslateError> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            if s.is_empty() {
                Ok(None)
            } else {
                Ok(Some(vec![Value::String(s.clone())]))
            }
        }
        Some(Value::Array(arr)) => {
            if arr.len() > MAX_STOP_SEQUENCES {
                return Err(TranslateError::bad_request(format!(
                    "Field 'stop' can contain at most {MAX_STOP_SEQUENCES} sequences"
                )));
            }
            let mut out = Vec::with_capacity(arr.len());
            for (i, item) in arr.iter().enumerate() {
                let s = item.as_str().ok_or_else(|| {
                    TranslateError::bad_request(format!("Field 'stop[{i}]' must be a string"))
                })?;
                out.push(Value::String(s.to_string()));
            }
            if out.is_empty() { Ok(None) } else { Ok(Some(out)) }
        }
        Some(_) => Err(TranslateError::bad_request(
            "Field 'stop' must be a string or an array of up to 4 strings",
        )),
    }
}

fn translate_tools(val: Option<&Value>) -> Result<(Option<Vec<Value>>, ToolNames), TranslateError> {
    let Some(val) = val.filter(|v| !v.is_null()) else {
        return Ok((None, ToolNames::default()));
    };
    let arr = val
        .as_array()
        .ok_or_else(|| TranslateError::bad_request("Field 'tools' must be an array"))?;

    let mut parsed = Vec::with_capacity(arr.len());
    let mut raw_names = Vec::with_capacity(arr.len());
    for (i, tool) in arr.iter().enumerate() {
        let tool_obj = tool
            .as_object()
            .ok_or_else(|| TranslateError::bad_request(format!("Tool at index {i} must be an object")))?;
        if let Some(t) = tool_obj.get("type").filter(|v| !v.is_null())
            && t.as_str() != Some("function")
        {
            return Err(TranslateError::bad_request(format!(
                "Tool at index {i} must have type 'function'"
            )));
        }
        let func = tool_obj
            .get("function")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                TranslateError::bad_request(format!("Tool at index {i} must have a 'function' object"))
            })?;
        let name = func
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                TranslateError::bad_request(format!(
                    "Tool at index {i} must have a non-empty 'function.name'"
                ))
            })?;
        let description = match func.get("description") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => {
                return Err(TranslateError::bad_request(format!(
                    "Tool '{name}' description must be a string"
                )));
            }
        };
        let input_schema = match func.get("parameters") {
            None | Some(Value::Null) => json!({ "type": "object", "properties": {} }),
            Some(v @ Value::Object(_)) => v.clone(),
            Some(_) => {
                return Err(TranslateError::bad_request(format!(
                    "Tool '{name}' parameters must be a JSON object"
                )));
            }
        };
        raw_names.push(name);
        parsed.push((name.to_string(), description, input_schema));
    }

    let tool_names = ToolNames::from_names(raw_names);
    let mut out = Vec::with_capacity(parsed.len());
    for (name, description, input_schema) in parsed {
        let mapped = tool_names.to_anthropic(&name);
        let mut entry = Map::new();
        entry.insert("name".to_string(), Value::String(mapped.to_string()));
        if let Some(desc) = description {
            entry.insert("description".to_string(), Value::String(desc));
        }
        entry.insert("input_schema".to_string(), input_schema);
        out.push(Value::Object(entry));
    }

    Ok((Some(out), tool_names))
}

fn translate_tool_choice(
    tool_choice: Option<&Value>,
    parallel_tool_calls: Option<&Value>,
    tool_names: &ToolNames,
    has_tools: bool,
) -> Result<Option<Value>, TranslateError> {
    let disable_parallel = match parallel_tool_calls {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => !*b,
        Some(_) => {
            return Err(TranslateError::bad_request(
                "Field 'parallel_tool_calls' must be a boolean",
            ));
        }
    };

    let Some(tc) = tool_choice.filter(|v| !v.is_null()) else {
        if disable_parallel && has_tools {
            return Ok(Some(json!({
                "type": "auto",
                "disable_parallel_tool_use": true
            })));
        }
        return Ok(None);
    };

    if !has_tools {
        return match tc {
            Value::String(s) if s == "auto" || s == "none" => Ok(None),
            Value::String(s) if s == "required" => Err(TranslateError::bad_request(
                "Field 'tool_choice' cannot be 'required' when 'tools' is absent or empty",
            )),
            Value::String(other) => Err(TranslateError::bad_request(format!(
                "Unsupported tool_choice '{other}'"
            ))),
            Value::Object(_) => Err(TranslateError::bad_request(
                "Field 'tool_choice' cannot name a function when 'tools' is absent or empty",
            )),
            _ => Err(TranslateError::bad_request(
                "Field 'tool_choice' must be a string or an object",
            )),
        };
    }

    let mut out = Map::new();
    match tc {
        Value::String(s) => match s.as_str() {
            "auto" => {
                out.insert("type".to_string(), Value::String("auto".to_string()));
                if disable_parallel {
                    out.insert("disable_parallel_tool_use".to_string(), Value::Bool(true));
                }
            }
            "none" => {
                out.insert("type".to_string(), Value::String("none".to_string()));
            }
            "required" => {
                out.insert("type".to_string(), Value::String("any".to_string()));
                if disable_parallel {
                    out.insert("disable_parallel_tool_use".to_string(), Value::Bool(true));
                }
            }
            other => {
                return Err(TranslateError::bad_request(format!(
                    "Unsupported tool_choice '{other}'"
                )));
            }
        },
        Value::Object(obj) => {
            if obj.get("type").and_then(Value::as_str) != Some("function") {
                return Err(TranslateError::bad_request(
                    "Object 'tool_choice' must have type 'function'",
                ));
            }
            let name = obj
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    TranslateError::bad_request("Object 'tool_choice' must specify 'function.name'")
                })?;
            out.insert("type".to_string(), Value::String("tool".to_string()));
            out.insert(
                "name".to_string(),
                Value::String(tool_names.to_anthropic(name).to_string()),
            );
            if disable_parallel {
                out.insert("disable_parallel_tool_use".to_string(), Value::Bool(true));
            }
        }
        _ => {
            return Err(TranslateError::bad_request(
                "Field 'tool_choice' must be a string or an object",
            ));
        }
    }

    Ok(Some(Value::Object(out)))
}

fn translate_messages(
    val: Option<&Value>,
    tool_names: &ToolNames,
) -> Result<(Vec<Value>, Vec<Value>), TranslateError> {
    let msgs = val
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| {
            TranslateError::bad_request("Field 'messages' is required and must be a non-empty array")
        })?;

    let mut system_blocks = vec![json!({
        "type": "text",
        "text": CLAUDE_CODE_SYSTEM_PREFIX,
    })];
    let mut anthropic_messages: Vec<Value> = Vec::new();

    for (i, msg) in msgs.iter().enumerate() {
        let msg_obj = msg
            .as_object()
            .ok_or_else(|| TranslateError::bad_request(format!("Message at index {i} must be an object")))?;
        let role = msg_obj
            .get("role")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        match role {
            "system" | "developer" => {
                if let Some(text) = extract_system_text(i, msg_obj.get("content"))?
                    && !text.is_empty()
                {
                    system_blocks.push(json!({ "type": "text", "text": text }));
                }
            }
            "user" => {
                let blocks = translate_user_content(i, msg_obj.get("content"))?;
                push_turn(&mut anthropic_messages, "user", blocks);
            }
            "assistant" => {
                let blocks = translate_assistant_message(i, msg_obj, tool_names)?;
                push_turn(&mut anthropic_messages, "assistant", blocks);
            }
            "tool" => {
                let tool_call_id = msg_obj
                    .get("tool_call_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        TranslateError::bad_request(format!(
                            "Message at index {i} with role 'tool' must have a non-empty 'tool_call_id'"
                        ))
                    })?;
                let content = translate_tool_result_content(i, msg_obj.get("content"))?;
                let block = json!({
                    "type": "tool_result",
                    "tool_use_id": outbound_tool_id(tool_call_id),
                    "content": content,
                });
                push_turn(&mut anthropic_messages, "user", vec![block]);
            }
            _ => {
                return Err(TranslateError::bad_request(format!(
                    "Message at index {i} has invalid role '{role}'. Expected one of: system, developer, user, assistant, tool"
                )));
            }
        }
    }

    if anthropic_messages.is_empty() {
        return Err(TranslateError::bad_request(
            "Field 'messages' must contain at least one non-system message",
        ));
    }

    Ok((system_blocks, anthropic_messages))
}

fn push_turn(messages: &mut Vec<Value>, role: &str, mut blocks: Vec<Value>) {
    if blocks.is_empty() {
        return;
    }
    if let Some(last) = messages.last_mut()
        && last.get("role").and_then(Value::as_str) == Some(role)
        && let Some(arr) = last.get_mut("content").and_then(Value::as_array_mut)
    {
        arr.append(&mut blocks);
        return;
    }
    messages.push(json!({
        "role": role,
        "content": blocks,
    }));
}

fn extract_system_text(index: usize, content: Option<&Value>) -> Result<Option<String>, TranslateError> {
    match content {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(Value::Array(parts)) => {
            let mut combined = String::new();
            for part in parts {
                let obj = part.as_object().ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Message at index {index} has a non-object content part"
                    ))
                })?;
                let part_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
                if part_type != "text" {
                    return Err(TranslateError::unsupported_content(format!(
                        "Message at index {index} with system/developer role only supports 'text' parts, got '{part_type}'"
                    )));
                }
                let text = obj.get("text").and_then(Value::as_str).ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Message at index {index} has a text part without a string 'text' field"
                    ))
                })?;
                combined.push_str(text);
            }
            Ok(Some(combined))
        }
        Some(_) => Err(TranslateError::bad_request(format!(
            "Message at index {index} has invalid 'content'"
        ))),
    }
}

fn translate_user_content(index: usize, content: Option<&Value>) -> Result<Vec<Value>, TranslateError> {
    match content {
        Some(Value::String(s)) => Ok(vec![json!({ "type": "text", "text": s })]),
        Some(Value::Array(parts)) => {
            if parts.is_empty() {
                return Err(TranslateError::bad_request(format!(
                    "User message at index {index} has an empty 'content' array"
                )));
            }
            let mut blocks = Vec::with_capacity(parts.len());
            for part in parts {
                blocks.push(translate_user_part(index, part)?);
            }
            Ok(blocks)
        }
        None | Some(Value::Null) => Err(TranslateError::bad_request(format!(
            "User message at index {index} must have 'content'"
        ))),
        Some(_) => Err(TranslateError::bad_request(format!(
            "User message at index {index} has invalid 'content'"
        ))),
    }
}

fn translate_tool_result_content(index: usize, content: Option<&Value>) -> Result<Value, TranslateError> {
    match content {
        None | Some(Value::Null) => Ok(Value::String(String::new())),
        Some(Value::String(s)) => Ok(Value::String(s.clone())),
        Some(Value::Array(parts)) => {
            let mut blocks = Vec::with_capacity(parts.len());
            for part in parts {
                blocks.push(translate_user_part(index, part)?);
            }
            Ok(Value::Array(blocks))
        }
        Some(_) => Err(TranslateError::bad_request(format!(
            "Tool message at index {index} has invalid 'content'"
        ))),
    }
}

fn translate_user_part(index: usize, part: &Value) -> Result<Value, TranslateError> {
    let obj = part.as_object().ok_or_else(|| {
        TranslateError::bad_request(format!("Message at index {index} has a non-object content part"))
    })?;
    let part_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    match part_type {
        "text" => {
            let text = obj.get("text").and_then(Value::as_str).ok_or_else(|| {
                TranslateError::bad_request(format!(
                    "Message at index {index} has a text part without a string 'text' field"
                ))
            })?;
            Ok(json!({ "type": "text", "text": text }))
        }
        "image_url" => {
            let url = obj
                .get("image_url")
                .and_then(|v| v.get("url"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Message at index {index} has an 'image_url' part missing 'image_url.url'"
                    ))
                })?;
            translate_image_url(index, url)
        }
        other => Err(TranslateError::unsupported_content(format!(
            "Message at index {index} has unsupported content part type '{other}'"
        ))),
    }
}

fn translate_image_url(index: usize, url: &str) -> Result<Value, TranslateError> {
    if let Some(rest) = url.strip_prefix("data:") {
        let Some((meta, data)) = rest.split_once(',') else {
            return Err(TranslateError::bad_request(format!(
                "Message at index {index} has malformed data URI in 'image_url'"
            )));
        };
        let mut meta_parts = meta.split(';');
        let media_type = meta_parts.next().unwrap_or("").trim();
        let is_base64 = meta_parts.any(|p| p.trim().eq_ignore_ascii_case("base64"));
        if !is_base64 || media_type.is_empty() || !media_type.contains('/') || data.is_empty() {
            return Err(TranslateError::bad_request(format!(
                "Message at index {index} has invalid base64 data URI in 'image_url'"
            )));
        }
        return Ok(json!({
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": media_type,
                "data": data,
            }
        }));
    }

    if url.starts_with("http://") || url.starts_with("https://") {
        return Ok(json!({
            "type": "image",
            "source": {
                "type": "url",
                "url": url,
            }
        }));
    }

    Err(TranslateError::bad_request(format!(
        "Message at index {index} has unsupported image_url scheme (expected data: or http(s):)"
    )))
}

fn translate_assistant_message(
    index: usize,
    msg_obj: &Map<String, Value>,
    tool_names: &ToolNames,
) -> Result<Vec<Value>, TranslateError> {
    let mut blocks = Vec::new();

    match msg_obj.get("content") {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) => {
            if !s.is_empty() {
                blocks.push(json!({ "type": "text", "text": s }));
            }
        }
        Some(Value::Array(parts)) => {
            for part in parts {
                let obj = part.as_object().ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Assistant message at index {index} has a non-object content part"
                    ))
                })?;
                match obj.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        let text = obj.get("text").and_then(Value::as_str).ok_or_else(|| {
                            TranslateError::bad_request(format!(
                                "Assistant message at index {index} has a text part without a string 'text' field"
                            ))
                        })?;
                        if !text.is_empty() {
                            blocks.push(json!({ "type": "text", "text": text }));
                        }
                    }
                    // Never replay thinking or redacted_thinking blocks.
                    "thinking" | "redacted_thinking" => {}
                    other => {
                        return Err(TranslateError::unsupported_content(format!(
                            "Assistant message at index {index} has unsupported content part type '{other}'"
                        )));
                    }
                }
            }
        }
        Some(_) => {
            return Err(TranslateError::bad_request(format!(
                "Assistant message at index {index} has invalid 'content'"
            )));
        }
    }

    if let Some(tool_calls_val) = msg_obj.get("tool_calls").filter(|v| !v.is_null()) {
        let tool_calls = tool_calls_val.as_array().ok_or_else(|| {
            TranslateError::bad_request(format!(
                "Assistant message at index {index} 'tool_calls' must be an array"
            ))
        })?;
        for (tc_idx, tc) in tool_calls.iter().enumerate() {
            let tc_obj = tc.as_object().ok_or_else(|| {
                TranslateError::bad_request(format!(
                    "Assistant message at index {index} tool_calls[{tc_idx}] must be an object"
                ))
            })?;
            let id = tc_obj
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Assistant message at index {index} tool_calls[{tc_idx}] must have a non-empty 'id'"
                    ))
                })?;
            if let Some(t) = tc_obj.get("type").filter(|v| !v.is_null())
                && t.as_str() != Some("function")
            {
                return Err(TranslateError::bad_request(format!(
                    "Assistant message at index {index} tool call '{id}' must have type 'function'"
                )));
            }
            let func = tc_obj.get("function").and_then(Value::as_object).ok_or_else(|| {
                TranslateError::bad_request(format!(
                    "Assistant message at index {index} tool call '{id}' must have a 'function' object"
                ))
            })?;
            let name = func
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Assistant message at index {index} tool call '{id}' must have a non-empty 'function.name'"
                    ))
                })?;
            let args_str = func.get("arguments").and_then(Value::as_str).ok_or_else(|| {
                TranslateError::bad_request(format!(
                    "Tool call '{name}' (id '{id}') must have string 'function.arguments'"
                ))
            })?;
            let input_val: Value = serde_json::from_str(args_str).map_err(|e| {
                TranslateError::bad_request(format!(
                    "Tool call '{name}' (id '{id}') has invalid JSON arguments: {e}"
                ))
            })?;
            if !input_val.is_object() {
                return Err(TranslateError::bad_request(format!(
                    "Tool call '{name}' (id '{id}') arguments must parse to a JSON object"
                )));
            }
            blocks.push(json!({
                "type": "tool_use",
                "id": outbound_tool_id(id),
                "name": tool_names.to_anthropic(name),
                "input": input_val,
            }));
        }
    }

    if blocks.is_empty() {
        return Err(TranslateError::bad_request(format!(
            "Assistant message at index {index} must have non-empty content or tool_calls"
        )));
    }

    Ok(blocks)
}

/// Map an Anthropic `stop_reason` to an OpenAI `finish_reason`.
pub fn map_finish_reason(stop_reason: Option<&str>) -> Option<String> {
    stop_reason.map(|sr| {
        match sr {
            "end_turn" | "stop_sequence" | "pause_turn" => "stop",
            "max_tokens" => "length",
            "tool_use" => "tool_calls",
            "refusal" => "content_filter",
            _ => "stop",
        }
        .to_string()
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct AnthropicUsageAcc {
    input_tokens: usize,
    cache_creation_input_tokens: usize,
    cache_read_input_tokens: usize,
    output_tokens: usize,
}

impl AnthropicUsageAcc {
    fn update_from(&mut self, usage: &Value) {
        if let Some(n) = usage.get("input_tokens").and_then(Value::as_u64) {
            self.input_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("cache_creation_input_tokens").and_then(Value::as_u64) {
            self.cache_creation_input_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("cache_read_input_tokens").and_then(Value::as_u64) {
            self.cache_read_input_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
    }

    fn to_openai(self) -> Usage {
        let prompt_tokens = self
            .input_tokens
            .saturating_add(self.cache_creation_input_tokens)
            .saturating_add(self.cache_read_input_tokens);
        let completion_tokens = self.output_tokens;
        Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens.saturating_add(completion_tokens),
        }
    }
}

/// Translate a non-streaming Anthropic `/v1/messages` JSON response to OpenAI `chat.completion` JSON.
pub fn translate_response(message: &Value, tool_names: &ToolNames, thinking: ThinkingMode) -> Value {
    translate_response_with_meta(message, tool_names, thinking, None, 0)
}

/// Variant of [`translate_response`] allowing an explicit model name and `created` timestamp.
pub fn translate_response_with_meta(
    message: &Value,
    tool_names: &ToolNames,
    thinking: ThinkingMode,
    model_override: Option<&str>,
    created: u64,
) -> Value {
    let id = message
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("chatcmpl-anthropic")
        .to_string();
    let model = model_override
        .filter(|s| !s.is_empty())
        .or_else(|| message.get("model").and_then(Value::as_str))
        .unwrap_or("")
        .to_string();

    let mut text_buf = String::new();
    let mut thinking_buf = String::new();
    let mut tool_calls: Vec<ToolCall> = Vec::new();

    if let Some(blocks) = message.get("content").and_then(Value::as_array) {
        for block in blocks {
            match block.get("type").and_then(Value::as_str).unwrap_or("") {
                "text" => {
                    if let Some(t) = block.get("text").and_then(Value::as_str) {
                        text_buf.push_str(t);
                    }
                }
                "thinking" if thinking == ThinkingMode::Expose => {
                    if let Some(t) = block.get("thinking").and_then(Value::as_str) {
                        thinking_buf.push_str(t);
                    }
                }
                "tool_use" => {
                    let tc_idx = tool_calls.len();
                    let call_id = block
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("call_{tc_idx}"));
                    let raw_name = block.get("name").and_then(Value::as_str).unwrap_or("");
                    let mapped_name = tool_names.to_client(raw_name).to_string();
                    let arguments = block
                        .get("input")
                        .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string()))
                        .unwrap_or_else(|| "{}".to_string());
                    tool_calls.push(ToolCall {
                        id: call_id,
                        tool_type: "function".to_string(),
                        function: FunctionCall {
                            name: mapped_name,
                            arguments,
                        },
                    });
                }
                _ => {}
            }
        }
    }

    let content = if text_buf.is_empty() && !tool_calls.is_empty() {
        None
    } else {
        Some(text_buf)
    };
    let reasoning_content = if thinking == ThinkingMode::Expose && !thinking_buf.is_empty() {
        Some(thinking_buf)
    } else {
        None
    };
    let tool_calls_opt = if tool_calls.is_empty() {
        None
    } else {
        Some(tool_calls)
    };

    let finish_reason = map_finish_reason(message.get("stop_reason").and_then(Value::as_str)).or_else(|| {
        if tool_calls_opt.is_some() {
            Some("tool_calls".to_string())
        } else {
            Some("stop".to_string())
        }
    });

    let usage = message.get("usage").map(|u| {
        let mut acc = AnthropicUsageAcc::default();
        acc.update_from(u);
        acc.to_openai()
    });

    let resp = ChatCompletionResponse {
        id,
        object: "chat.completion".to_string(),
        created,
        model,
        choices: vec![ChatChoice {
            index: 0,
            message: ResponseMessage {
                role: "assistant".to_string(),
                content,
                reasoning_content,
                tool_calls: tool_calls_opt,
            },
            finish_reason,
        }],
        usage,
    };
    serde_json::to_value(resp).unwrap_or_else(|_| json!({}))
}

#[derive(Debug, Clone)]
enum StreamBlock {
    Thinking,
    Text,
    ToolUse { tool_index: usize, has_args: bool },
    Ignored,
}

/// Stateful streaming translator fed one Anthropic SSE event at a time.
#[derive(Debug, Clone)]
pub struct StreamTranslator {
    tool_names: ToolNames,
    thinking: ThinkingMode,
    include_usage: bool,
    model_override: Option<String>,
    created: u64,
    id: String,
    model: String,
    blocks: BTreeMap<usize, StreamBlock>,
    next_tool_index: usize,
    total_text_bytes: usize,
    total_arg_bytes: usize,
    usage: AnthropicUsageAcc,
    finish_reason: Option<String>,
    role_sent: bool,
    finish_sent: bool,
    usage_sent: bool,
    done_sent: bool,
}

impl StreamTranslator {
    pub fn new(tool_names: ToolNames, thinking: ThinkingMode, include_usage: bool) -> Self {
        Self {
            tool_names,
            thinking,
            include_usage,
            model_override: None,
            created: 0,
            id: "chatcmpl-anthropic".to_string(),
            model: String::new(),
            blocks: BTreeMap::new(),
            next_tool_index: 0,
            total_text_bytes: 0,
            total_arg_bytes: 0,
            usage: AnthropicUsageAcc::default(),
            finish_reason: None,
            role_sent: false,
            finish_sent: false,
            usage_sent: false,
            done_sent: false,
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        let model = model.into();
        if !model.is_empty() {
            self.model = model.clone();
            self.model_override = Some(model);
        }
        self
    }

    pub fn with_created(mut self, created: u64) -> Self {
        self.created = created;
        self
    }

    pub fn is_finished(&self) -> bool {
        self.done_sent
    }

    /// Feed a single SSE event (`event:` name + `data:` payload) and get OpenAI SSE frames back.
    pub fn push_event(&mut self, event: Option<&str>, data: &str) -> Vec<String> {
        if self.done_sent {
            return Vec::new();
        }
        let trimmed = data.trim();
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return Vec::new();
        }

        let val: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => {
                if event == Some("error") {
                    self.done_sent = true;
                    return vec![
                        format_sse_error("upstream_error", trimmed),
                        "data: [DONE]\n\n".to_string(),
                    ];
                }
                return Vec::new();
            }
        };

        let event_type = val.get("type").and_then(Value::as_str).or(event).unwrap_or("");

        match event_type {
            "message_start" => self.handle_message_start(&val),
            "ping" => Vec::new(),
            "content_block_start" => self.handle_block_start(&val),
            "content_block_delta" => self.handle_block_delta(&val),
            "content_block_stop" => self.handle_block_stop(&val),
            "message_delta" => self.handle_message_delta(&val),
            "message_stop" => self.handle_message_stop(),
            "error" => self.handle_error(&val),
            _ => Vec::new(),
        }
    }

    /// Flush if the upstream stream ended before `message_stop` or `error`.
    pub fn finish(&mut self) -> Vec<String> {
        if self.done_sent {
            return Vec::new();
        }
        self.done_sent = true;
        vec![
            format_sse_error("upstream_truncated", "upstream stream ended before message_stop"),
            "data: [DONE]\n\n".to_string(),
        ]
    }

    fn make_chunk(&self, choices: Vec<ChunkChoice>, usage: Option<Usage>) -> ChatCompletionChunk {
        ChatCompletionChunk {
            id: self.id.clone(),
            object: "chat.completion.chunk".to_string(),
            created: self.created,
            model: self.model.clone(),
            choices,
            usage,
        }
    }

    fn ensure_role_chunk(&mut self, out: &mut Vec<String>) {
        if !self.role_sent {
            self.role_sent = true;
            let chunk = self.make_chunk(
                vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta {
                        role: Some("assistant".to_string()),
                        ..Default::default()
                    },
                    finish_reason: None,
                }],
                None,
            );
            out.push(format_sse_data(&chunk));
        }
    }

    fn emit_limit_error(&mut self, code: &str, message: &str) -> Vec<String> {
        self.done_sent = true;
        vec![format_sse_error(code, message), "data: [DONE]\n\n".to_string()]
    }

    fn handle_message_start(&mut self, val: &Value) -> Vec<String> {
        if let Some(msg) = val.get("message") {
            if let Some(id) = msg.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                self.id = id.to_string();
            }
            if self.model_override.is_none()
                && let Some(model) = msg.get("model").and_then(Value::as_str)
            {
                self.model = model.to_string();
            }
            if let Some(u) = msg.get("usage") {
                self.usage.update_from(u);
            }
        }
        let mut out = Vec::new();
        self.ensure_role_chunk(&mut out);
        out
    }

    fn handle_block_start(&mut self, val: &Value) -> Vec<String> {
        let Some(index) = val
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
        else {
            return Vec::new();
        };
        let Some(block) = val.get("content_block") else {
            return Vec::new();
        };
        let mut out = Vec::new();
        self.ensure_role_chunk(&mut out);

        match block.get("type").and_then(Value::as_str).unwrap_or("") {
            "thinking" => {
                if self.thinking == ThinkingMode::Expose {
                    self.blocks.insert(index, StreamBlock::Thinking);
                    if let Some(initial) = block.get("thinking").and_then(Value::as_str)
                        && !initial.is_empty()
                        && !self.push_reasoning_chunks(initial, &mut out)
                    {
                        return self.emit_limit_error("text_too_large", "text exceeded limit");
                    }
                } else {
                    self.blocks.insert(index, StreamBlock::Ignored);
                }
            }
            "redacted_thinking" => {
                self.blocks.insert(index, StreamBlock::Ignored);
            }
            "text" => {
                self.blocks.insert(index, StreamBlock::Text);
                if let Some(initial) = block.get("text").and_then(Value::as_str)
                    && !initial.is_empty()
                    && !self.push_text_chunks(initial, &mut out)
                {
                    return self.emit_limit_error("text_too_large", "text exceeded limit");
                }
            }
            "tool_use" => {
                let tool_index = self.next_tool_index;
                if tool_index >= MAX_TOOL_CALLS {
                    return self.emit_limit_error("too_many_tool_calls", "MAX_TOOL_CALLS exceeded");
                }
                self.next_tool_index += 1;

                let call_id = block
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("call_{tool_index}"));
                let raw_name = block.get("name").and_then(Value::as_str).unwrap_or("");
                let client_name = self.tool_names.to_client(raw_name).to_string();

                let initial_args = match block.get("input") {
                    Some(v @ Value::Object(map)) if !map.is_empty() => {
                        serde_json::to_string(v).unwrap_or_default()
                    }
                    _ => String::new(),
                };
                let has_args = !initial_args.is_empty();
                self.total_arg_bytes = self.total_arg_bytes.saturating_add(initial_args.len());
                if self.total_arg_bytes > MAX_TOOL_ARGUMENT_BYTES {
                    return self.emit_limit_error("arguments_too_large", "MAX_TOOL_ARGUMENT_BYTES exceeded");
                }

                self.blocks
                    .insert(index, StreamBlock::ToolUse { tool_index, has_args });

                let arg_pieces = chunk_text(&initial_args, CHUNK_SIZE_BYTES);
                let first_arg = arg_pieces.first().cloned().unwrap_or_default();
                let first_chunk = self.make_chunk(
                    vec![ChunkChoice {
                        index: 0,
                        delta: ChunkDelta {
                            tool_calls: Some(vec![ChunkToolCall {
                                index: tool_index,
                                id: Some(call_id),
                                tool_type: Some("function".to_string()),
                                function: Some(ChunkFunctionCall {
                                    name: Some(client_name),
                                    arguments: Some(first_arg),
                                }),
                            }]),
                            ..Default::default()
                        },
                        finish_reason: None,
                    }],
                    None,
                );
                out.push(format_sse_data(&first_chunk));

                for piece in arg_pieces.into_iter().skip(1) {
                    let cont = self.make_tool_arg_chunk(tool_index, piece);
                    out.push(format_sse_data(&cont));
                }
            }
            _ => {
                self.blocks.insert(index, StreamBlock::Ignored);
            }
        }
        out
    }

    fn handle_block_delta(&mut self, val: &Value) -> Vec<String> {
        let Some(index) = val
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
        else {
            return Vec::new();
        };
        let Some(delta) = val.get("delta") else {
            return Vec::new();
        };
        let delta_type = delta.get("type").and_then(Value::as_str).unwrap_or("");
        let Some(block_state) = self.blocks.get(&index).cloned() else {
            return Vec::new();
        };

        let mut out = Vec::new();
        match block_state {
            StreamBlock::Thinking => {
                if delta_type == "thinking_delta"
                    && let Some(text) = delta.get("thinking").and_then(Value::as_str)
                    && !text.is_empty()
                    && !self.push_reasoning_chunks(text, &mut out)
                {
                    return self.emit_limit_error("text_too_large", "text exceeded limit");
                }
                // signature_delta and unknown delta types are dropped.
            }
            StreamBlock::Text => {
                if delta_type == "text_delta"
                    && let Some(text) = delta.get("text").and_then(Value::as_str)
                    && !text.is_empty()
                    && !self.push_text_chunks(text, &mut out)
                {
                    return self.emit_limit_error("text_too_large", "text exceeded limit");
                }
            }
            StreamBlock::ToolUse { tool_index, .. } => {
                if delta_type == "input_json_delta"
                    && let Some(partial) = delta.get("partial_json").and_then(Value::as_str)
                    && !partial.is_empty()
                {
                    self.total_arg_bytes = self.total_arg_bytes.saturating_add(partial.len());
                    if self.total_arg_bytes > MAX_TOOL_ARGUMENT_BYTES {
                        return self
                            .emit_limit_error("arguments_too_large", "MAX_TOOL_ARGUMENT_BYTES exceeded");
                    }
                    if let Some(StreamBlock::ToolUse { has_args, .. }) = self.blocks.get_mut(&index) {
                        *has_args = true;
                    }
                    for piece in chunk_text(partial, CHUNK_SIZE_BYTES) {
                        let chunk = self.make_tool_arg_chunk(tool_index, piece);
                        out.push(format_sse_data(&chunk));
                    }
                }
            }
            StreamBlock::Ignored => {}
        }
        out
    }

    fn handle_block_stop(&mut self, val: &Value) -> Vec<String> {
        let Some(index) = val
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(StreamBlock::ToolUse {
            tool_index,
            has_args: false,
        }) = self.blocks.remove(&index)
        {
            self.total_arg_bytes = self.total_arg_bytes.saturating_add(2);
            if self.total_arg_bytes > MAX_TOOL_ARGUMENT_BYTES {
                return self.emit_limit_error("arguments_too_large", "MAX_TOOL_ARGUMENT_BYTES exceeded");
            }
            let chunk = self.make_tool_arg_chunk(tool_index, "{}".to_string());
            out.push(format_sse_data(&chunk));
        }
        out
    }

    fn handle_message_delta(&mut self, val: &Value) -> Vec<String> {
        if let Some(u) = val.get("usage") {
            self.usage.update_from(u);
        }
        let mut out = Vec::new();
        if let Some(sr) = val
            .get("delta")
            .and_then(|d| d.get("stop_reason"))
            .and_then(Value::as_str)
            && let Some(reason) = map_finish_reason(Some(sr))
        {
            self.finish_reason = Some(reason.clone());
            if !self.finish_sent {
                self.ensure_role_chunk(&mut out);
                self.finish_sent = true;
                let chunk = self.make_chunk(
                    vec![ChunkChoice {
                        index: 0,
                        delta: ChunkDelta::default(),
                        finish_reason: Some(reason),
                    }],
                    None,
                );
                out.push(format_sse_data(&chunk));
            }
        }
        out
    }

    fn handle_message_stop(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.finish_sent {
            self.ensure_role_chunk(&mut out);
            self.finish_sent = true;
            let reason = self.finish_reason.clone().unwrap_or_else(|| "stop".to_string());
            let chunk = self.make_chunk(
                vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta::default(),
                    finish_reason: Some(reason),
                }],
                None,
            );
            out.push(format_sse_data(&chunk));
        }
        if self.include_usage && !self.usage_sent {
            self.usage_sent = true;
            let usage_chunk = self.make_chunk(Vec::new(), Some(self.usage.to_openai()));
            out.push(format_sse_data(&usage_chunk));
        }
        if !self.done_sent {
            self.done_sent = true;
            out.push("data: [DONE]\n\n".to_string());
        }
        out
    }

    fn handle_error(&mut self, val: &Value) -> Vec<String> {
        self.done_sent = true;
        let err = val.get("error");
        let code = err
            .and_then(|e| e.get("type"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("upstream_error");
        let message = err
            .and_then(|e| e.get("message"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("upstream stream error");
        vec![format_sse_error(code, message), "data: [DONE]\n\n".to_string()]
    }

    fn push_reasoning_chunks(&mut self, text: &str, out: &mut Vec<String>) -> bool {
        self.total_text_bytes = self.total_text_bytes.saturating_add(text.len());
        if self.total_text_bytes > MAX_TEXT_BYTES {
            return false;
        }
        for piece in chunk_text(text, CHUNK_SIZE_BYTES) {
            let chunk = self.make_chunk(
                vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta {
                        reasoning_content: Some(piece),
                        ..Default::default()
                    },
                    finish_reason: None,
                }],
                None,
            );
            out.push(format_sse_data(&chunk));
        }
        true
    }

    fn push_text_chunks(&mut self, text: &str, out: &mut Vec<String>) -> bool {
        self.total_text_bytes = self.total_text_bytes.saturating_add(text.len());
        if self.total_text_bytes > MAX_TEXT_BYTES {
            return false;
        }
        for piece in chunk_text(text, CHUNK_SIZE_BYTES) {
            let chunk = self.make_chunk(
                vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta {
                        content: Some(piece),
                        ..Default::default()
                    },
                    finish_reason: None,
                }],
                None,
            );
            out.push(format_sse_data(&chunk));
        }
        true
    }

    fn make_tool_arg_chunk(&self, tool_index: usize, piece: String) -> ChatCompletionChunk {
        self.make_chunk(
            vec![ChunkChoice {
                index: 0,
                delta: ChunkDelta {
                    tool_calls: Some(vec![ChunkToolCall {
                        index: tool_index,
                        id: None,
                        tool_type: None,
                        function: Some(ChunkFunctionCall {
                            name: None,
                            arguments: Some(piece),
                        }),
                    }]),
                    ..Default::default()
                },
                finish_reason: None,
            }],
            None,
        )
    }
}
