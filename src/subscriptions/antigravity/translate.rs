//! Pure wire translation between OpenAI `/v1/chat/completions` and Antigravity
//! (Google Cloud Code Assist Gemini-format `streamGenerateContent?alt=sse`).
//!
//! No I/O, no clock, no logging.

use std::collections::{HashMap, HashSet};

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

use super::AntigravityModelFamily;

pub type ModelInfo = super::AntigravityModelInfo;

/// Maximum `stop` sequences accepted for Antigravity requests.
pub const MAX_STOP_SEQUENCES: usize = 5;

/// Maximum `$ref` nesting depth while inlining local JSON Schema references.
pub const MAX_SCHEMA_DEREFERENCE_DEPTH: usize = 64;

/// Maximum schema AST nodes visited while inlining local JSON Schema references.
pub const MAX_SCHEMA_DEREFERENCE_NODES: usize = 10_000;

/// Dummy thoughtSignature for unsigned foreign tool calls on Gemini; Google documents it as a last resort.
const SKIP_THOUGHT_SIGNATURE_VALIDATOR: &str = "skip_thought_signature_validator";

const SCHEMA_MAP_KEYWORDS: [&str; 4] = [
    "properties",
    "patternProperties",
    "dependentSchemas",
    "dependencies",
];

const SCHEMA_VALUE_KEYWORDS: [&str; 12] = [
    "additionalItems",
    "additionalProperties",
    "contains",
    "contentSchema",
    "else",
    "if",
    "items",
    "not",
    "propertyNames",
    "then",
    "unevaluatedItems",
    "unevaluatedProperties",
];

const SCHEMA_ARRAY_KEYWORDS: [&str; 4] = ["allOf", "anyOf", "oneOf", "prefixItems"];

const META_SCHEMA_KEYWORDS: [&str; 8] = [
    "$schema",
    "$id",
    "$anchor",
    "$dynamicAnchor",
    "$vocabulary",
    "$comment",
    "$defs",
    "definitions",
];

/// Error produced when validating or translating an OpenAI request to Antigravity format.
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

/// Error produced while decoding or aggregating an Antigravity SSE stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct StreamResponseError {
    pub code: String,
    pub message: String,
}

impl StreamResponseError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Output of [`translate_request`].
#[derive(Debug, Clone, PartialEq)]
pub struct Translated {
    /// The inner Gemini `request` object (`{ contents, systemInstruction?, tools?, toolConfig?, generationConfig? }`).
    pub body: Value,
    pub stream: bool,
    pub include_usage: bool,
}

impl Translated {
    /// Wrap the translated `request` object into the Cloud Code Assist request envelope.
    pub fn into_envelope(self, project_id: &str, model_id: &str) -> Value {
        build_envelope(project_id, model_id, self.body)
    }
}

/// Build the minimal Cloud Code Assist `streamGenerateContent` envelope:
/// `{ "project": <project_id>, "model": <model_id>, "request": <request> }` and nothing else.
pub fn build_envelope(project_id: &str, model_id: &str, request: Value) -> Value {
    json!({
        "project": project_id,
        "model": model_id,
        "request": request,
    })
}

/// Encode a `functionCall` id and optional base64 `thoughtSignature` into `<call_id>~<sig>`
/// (URL-safe base64 without `=` padding). Calls without a signature keep a plain id.
pub fn encode_tool_call_id(call_id: &str, thought_signature: Option<&str>) -> String {
    let Some(sig) = thought_signature.map(str::trim).filter(|s| !s.is_empty()) else {
        return call_id.to_string();
    };
    let encoded: String = sig
        .chars()
        .filter(|&c| c != '=')
        .map(|c| match c {
            '+' => '-',
            '/' => '_',
            other => other,
        })
        .collect();
    if encoded.is_empty() {
        call_id.to_string()
    } else {
        format!("{call_id}~{encoded}")
    }
}

/// Split an encoded tool call id back into `(call_id, Option<original_base64_signature>)`.
pub fn decode_tool_call_id(encoded: &str) -> (&str, Option<String>) {
    let Some((call_id, raw_sig)) = encoded.rsplit_once('~') else {
        return (encoded, None);
    };
    if raw_sig.is_empty() {
        return (call_id, None);
    }
    let mut restored: String = raw_sig
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    match restored.len() % 4 {
        2 => restored.push_str("=="),
        3 => restored.push('='),
        _ => {}
    }
    (call_id, Some(restored))
}

fn generate_tool_call_id() -> String {
    format!("call_{:08x}", rand::random::<u32>())
}

/// Translate an OpenAI `/v1/chat/completions` JSON request into an Antigravity Gemini `request` body.
pub fn translate_request(req: &Value, model: &ModelInfo) -> Result<Translated, TranslateError> {
    translate_request_with_thinking(req, model, ThinkingOutputMode::Expose)
}

/// Variant of [`translate_request`] honoring [`ThinkingOutputMode`] (`Expose` vs `Omit`).
pub fn translate_request_with_thinking(
    req: &Value,
    model: &ModelInfo,
    thinking: ThinkingOutputMode,
) -> Result<Translated, TranslateError> {
    let obj = req
        .as_object()
        .ok_or_else(|| TranslateError::bad_request("Request body must be a JSON object"))?;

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

    let generation_config = translate_generation_config(obj, model, thinking)?;
    let tools = translate_tools(obj.get("tools"))?;
    let has_tools = tools.is_some();
    let tool_config = translate_tool_choice(obj.get("tool_choice"), has_tools)?;
    let (system_instruction, contents) = translate_messages(obj.get("messages"), model.family)?;

    let mut body = Map::new();
    body.insert("contents".to_string(), Value::Array(contents));
    if let Some(sys) = system_instruction {
        body.insert("systemInstruction".to_string(), sys);
    }
    if let Some(t) = tools {
        body.insert("tools".to_string(), t);
    }
    if let Some(tc) = tool_config {
        body.insert("toolConfig".to_string(), tc);
    }
    if let Some(gc) = generation_config {
        body.insert("generationConfig".to_string(), Value::Object(gc));
    }

    Ok(Translated {
        body: Value::Object(body),
        stream,
        include_usage,
    })
}

fn translate_generation_config(
    obj: &Map<String, Value>,
    model: &ModelInfo,
    thinking: ThinkingOutputMode,
) -> Result<Option<Map<String, Value>>, TranslateError> {
    let mut cfg = Map::new();

    if let Some(max_tokens) = resolve_max_tokens(obj)? {
        cfg.insert("maxOutputTokens".to_string(), Value::from(max_tokens));
    }

    if let Some(temp) = obj.get("temperature").filter(|v| !v.is_null()) {
        if !temp.is_number() {
            return Err(TranslateError::bad_request(
                "Field 'temperature' must be a number",
            ));
        }
        cfg.insert("temperature".to_string(), temp.clone());
    }

    if let Some(top_p) = obj.get("top_p").filter(|v| !v.is_null()) {
        if !top_p.is_number() {
            return Err(TranslateError::bad_request("Field 'top_p' must be a number"));
        }
        cfg.insert("topP".to_string(), top_p.clone());
    }

    if let Some(stops) = resolve_stop_sequences(obj.get("stop"))? {
        cfg.insert("stopSequences".to_string(), Value::Array(stops));
    }

    if model.family == AntigravityModelFamily::Gemini && thinking == ThinkingOutputMode::Expose {
        cfg.insert("thinkingConfig".to_string(), json!({ "includeThoughts": true }));
    }

    if cfg.is_empty() { Ok(None) } else { Ok(Some(cfg)) }
}

fn resolve_max_tokens(obj: &Map<String, Value>) -> Result<Option<usize>, TranslateError> {
    for field in ["max_tokens", "max_completion_tokens"] {
        if let Some(val) = obj.get(field).filter(|v| !v.is_null()) {
            let n = val
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    TranslateError::bad_request(format!("Field '{field}' must be a positive integer"))
                })?;
            return Ok(Some(n));
        }
    }
    Ok(None)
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
        Some(_) => Err(TranslateError::bad_request(format!(
            "Field 'stop' must be a string or an array of up to {MAX_STOP_SEQUENCES} strings"
        ))),
    }
}

fn translate_tools(val: Option<&Value>) -> Result<Option<Value>, TranslateError> {
    let Some(val) = val.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let arr = val
        .as_array()
        .ok_or_else(|| TranslateError::bad_request("Field 'tools' must be an array"))?;
    if arr.is_empty() {
        return Ok(None);
    }

    let mut decls = Vec::with_capacity(arr.len());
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
        let raw_schema = match func.get("parameters") {
            None | Some(Value::Null) => json!({ "type": "object", "properties": {} }),
            Some(v @ Value::Object(_)) => v.clone(),
            Some(_) => {
                return Err(TranslateError::bad_request(format!(
                    "Tool '{name}' parameters must be a JSON object"
                )));
            }
        };
        let cleaned_schema = clean_tool_schema(name, &raw_schema)?;

        let mut decl = Map::new();
        decl.insert("name".to_string(), Value::String(name.to_string()));
        if let Some(desc) = description {
            decl.insert("description".to_string(), Value::String(desc));
        }
        decl.insert("parametersJsonSchema".to_string(), cleaned_schema);
        decls.push(Value::Object(decl));
    }

    Ok(Some(json!([{ "functionDeclarations": decls }])))
}

fn clean_tool_schema(tool_name: &str, root_schema: &Value) -> Result<Value, TranslateError> {
    let mut ref_stack = HashSet::new();
    let mut nodes = 0usize;
    let dereferenced = dereference_schema(
        tool_name,
        root_schema,
        root_schema,
        &mut ref_stack,
        &mut nodes,
        "$",
        0,
    )?;
    let stripped = strip_meta_schema(dereferenced);
    Ok(ensure_root_object_schema(stripped))
}

fn resolve_local_json_pointer<'a>(pointer: &str, root: &'a Value) -> Option<&'a Value> {
    if pointer == "#" {
        return Some(root);
    }
    let rest = pointer.strip_prefix("#/")?;
    let mut current = root;
    for raw_token in rest.split('/') {
        let token = raw_token.replace("~1", "/").replace("~0", "~");
        match current {
            Value::Array(arr) => {
                if token.is_empty() || (token.len() > 1 && token.starts_with('0')) {
                    return None;
                }
                let idx: usize = token.parse().ok()?;
                current = arr.get(idx)?;
            }
            Value::Object(map) => {
                current = map.get(&token)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

fn dereference_schema(
    tool_name: &str,
    schema: &Value,
    root_schema: &Value,
    ref_stack: &mut HashSet<String>,
    nodes: &mut usize,
    path: &str,
    depth: usize,
) -> Result<Value, TranslateError> {
    if depth > MAX_SCHEMA_DEREFERENCE_DEPTH {
        return Err(TranslateError::bad_request(format!(
            "Tool '{tool_name}' schema reference depth at '{path}' exceeds {MAX_SCHEMA_DEREFERENCE_DEPTH}"
        )));
    }
    *nodes += 1;
    if *nodes > MAX_SCHEMA_DEREFERENCE_NODES {
        return Err(TranslateError::bad_request(format!(
            "Tool '{tool_name}' schema expansion at '{path}' exceeds {MAX_SCHEMA_DEREFERENCE_NODES} nodes"
        )));
    }

    match schema {
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                out.push(dereference_schema(
                    tool_name,
                    item,
                    root_schema,
                    ref_stack,
                    nodes,
                    &format!("{path}[{idx}]"),
                    depth + 1,
                )?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            if let Some(ref_val) = map.get("$ref") {
                let ref_str = ref_val.as_str().ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Tool '{tool_name}' has non-string '$ref' at '{path}'"
                    ))
                })?;
                if ref_stack.contains(ref_str) {
                    return Err(TranslateError::bad_request(format!(
                        "Tool '{tool_name}' has circular schema reference '{ref_str}' at '{path}'"
                    )));
                }
                let target = resolve_local_json_pointer(ref_str, root_schema).ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Tool '{tool_name}' has unresolvable schema reference '{ref_str}' at '{path}'"
                    ))
                })?;

                ref_stack.insert(ref_str.to_string());
                let resolved_target =
                    dereference_schema(tool_name, target, root_schema, ref_stack, nodes, path, depth + 1);
                ref_stack.remove(ref_str);
                let resolved_target = resolved_target?;

                if map.len() == 1 {
                    return Ok(resolved_target);
                }

                let mut siblings_map = Map::new();
                for (k, v) in map {
                    if k != "$ref" {
                        siblings_map.insert(k.clone(), v.clone());
                    }
                }
                let siblings_val = dereference_schema(
                    tool_name,
                    &Value::Object(siblings_map),
                    root_schema,
                    ref_stack,
                    nodes,
                    path,
                    depth + 1,
                )?;
                if let (Value::Object(mut base), Value::Object(extra)) = (resolved_target, siblings_val) {
                    for (k, v) in extra {
                        base.insert(k, v);
                    }
                    return Ok(Value::Object(base));
                }
                return Ok(Value::Object(Map::new()));
            }

            let mut out = Map::new();
            for (key, value) in map {
                if key == "$defs" || key == "definitions" {
                    continue;
                }
                let next_val = if SCHEMA_MAP_KEYWORDS.contains(&key.as_str()) {
                    dereference_schema_map(
                        tool_name,
                        value,
                        root_schema,
                        ref_stack,
                        nodes,
                        &format!("{path}.{key}"),
                        depth + 1,
                    )?
                } else if SCHEMA_VALUE_KEYWORDS.contains(&key.as_str())
                    || SCHEMA_ARRAY_KEYWORDS.contains(&key.as_str())
                {
                    dereference_schema(
                        tool_name,
                        value,
                        root_schema,
                        ref_stack,
                        nodes,
                        &format!("{path}.{key}"),
                        depth + 1,
                    )?
                } else {
                    value.clone()
                };
                out.insert(key.clone(), next_val);
            }
            Ok(Value::Object(out))
        }
        _ => Ok(schema.clone()),
    }
}

fn dereference_schema_map(
    tool_name: &str,
    schema_map: &Value,
    root_schema: &Value,
    ref_stack: &mut HashSet<String>,
    nodes: &mut usize,
    path: &str,
    depth: usize,
) -> Result<Value, TranslateError> {
    let Some(map) = schema_map.as_object() else {
        return dereference_schema(tool_name, schema_map, root_schema, ref_stack, nodes, path, depth);
    };
    let mut out = Map::new();
    for (key, value) in map {
        let resolved = dereference_schema(
            tool_name,
            value,
            root_schema,
            ref_stack,
            nodes,
            &format!("{path}.{key}"),
            depth,
        )?;
        out.insert(key.clone(), resolved);
    }
    Ok(Value::Object(out))
}

fn strip_meta_schema(schema: Value) -> Value {
    match schema {
        Value::Array(arr) => Value::Array(arr.into_iter().map(strip_meta_schema).collect()),
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, value) in map {
                if META_SCHEMA_KEYWORDS.contains(&key.as_str()) {
                    continue;
                }
                let next = if SCHEMA_MAP_KEYWORDS.contains(&key.as_str()) {
                    strip_meta_schema_map(value)
                } else if SCHEMA_VALUE_KEYWORDS.contains(&key.as_str())
                    || SCHEMA_ARRAY_KEYWORDS.contains(&key.as_str())
                {
                    strip_meta_schema(value)
                } else {
                    value
                };
                out.insert(key, next);
            }
            Value::Object(out)
        }
        other => other,
    }
}

fn strip_meta_schema_map(schema_map: Value) -> Value {
    match schema_map {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, value) in map {
                out.insert(key, strip_meta_schema(value));
            }
            Value::Object(out)
        }
        other => strip_meta_schema(other),
    }
}

fn ensure_root_object_schema(schema: Value) -> Value {
    match schema {
        Value::Object(mut map) => {
            map.insert("type".to_string(), Value::String("object".to_string()));
            Value::Object(map)
        }
        _ => json!({ "type": "object", "properties": {} }),
    }
}

fn translate_tool_choice(
    tool_choice: Option<&Value>,
    has_tools: bool,
) -> Result<Option<Value>, TranslateError> {
    let Some(tc) = tool_choice.filter(|v| !v.is_null()) else {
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

    match tc {
        Value::String(s) => match s.as_str() {
            "auto" => Ok(None),
            "none" => Ok(Some(json!({ "functionCallingConfig": { "mode": "NONE" } }))),
            "required" => Ok(Some(json!({ "functionCallingConfig": { "mode": "ANY" } }))),
            other => Err(TranslateError::bad_request(format!(
                "Unsupported tool_choice '{other}'"
            ))),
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
            Ok(Some(json!({
                "functionCallingConfig": {
                    "mode": "ANY",
                    "allowedFunctionNames": [name]
                }
            })))
        }
        _ => Err(TranslateError::bad_request(
            "Field 'tool_choice' must be a string or an object",
        )),
    }
}

fn translate_messages(
    val: Option<&Value>,
    model_family: AntigravityModelFamily,
) -> Result<(Option<Value>, Vec<Value>), TranslateError> {
    let msgs = val
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| {
            TranslateError::bad_request("Field 'messages' is required and must be a non-empty array")
        })?;

    let mut system_parts: Vec<Value> = Vec::new();
    let mut contents: Vec<Value> = Vec::new();
    let mut tool_call_names: HashMap<String, String> = HashMap::new();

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
                    system_parts.push(json!({ "text": text }));
                }
            }
            "user" => {
                let parts = translate_user_content(i, msg_obj.get("content"))?;
                push_turn(&mut contents, "user", parts);
            }
            "assistant" => {
                let parts = translate_assistant_message(i, msg_obj, model_family, &mut tool_call_names)?;
                push_turn(&mut contents, "model", parts);
            }
            "tool" => {
                let parts = translate_tool_message(i, msg_obj, &tool_call_names)?;
                push_turn(&mut contents, "user", parts);
            }
            _ => {
                return Err(TranslateError::bad_request(format!(
                    "Message at index {i} has invalid role '{role}'. Expected one of: system, developer, user, assistant, tool"
                )));
            }
        }
    }

    if contents.is_empty() {
        return Err(TranslateError::bad_request(
            "Field 'messages' must contain at least one non-system message",
        ));
    }

    let system_instruction = if system_parts.is_empty() {
        None
    } else {
        Some(json!({
            "role": "user",
            "parts": system_parts,
        }))
    };

    Ok((system_instruction, contents))
}

fn push_turn(contents: &mut Vec<Value>, role: &str, mut parts: Vec<Value>) {
    if parts.is_empty() {
        return;
    }
    if let Some(last) = contents.last_mut()
        && last.get("role").and_then(Value::as_str) == Some(role)
        && let Some(arr) = last.get_mut("parts").and_then(Value::as_array_mut)
    {
        arr.append(&mut parts);
        return;
    }
    contents.push(json!({
        "role": role,
        "parts": parts,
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
        Some(Value::String(s)) => Ok(vec![json!({ "text": s })]),
        Some(Value::Array(parts)) => {
            if parts.is_empty() {
                return Err(TranslateError::bad_request(format!(
                    "User message at index {index} has an empty 'content' array"
                )));
            }
            let mut out = Vec::with_capacity(parts.len());
            for part in parts {
                out.push(translate_user_part(index, part)?);
            }
            Ok(out)
        }
        None | Some(Value::Null) => Err(TranslateError::bad_request(format!(
            "User message at index {index} must have 'content'"
        ))),
        Some(_) => Err(TranslateError::bad_request(format!(
            "User message at index {index} has invalid 'content'"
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
            Ok(json!({ "text": text }))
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
            "inlineData": {
                "mimeType": media_type,
                "data": data,
            }
        }));
    }

    if url.starts_with("http://") || url.starts_with("https://") {
        return Err(TranslateError::bad_request("images must be sent as data URIs"));
    }

    Err(TranslateError::bad_request(format!(
        "Message at index {index} has unsupported image_url scheme (images must be sent as data URIs)"
    )))
}

fn translate_assistant_message(
    index: usize,
    msg_obj: &Map<String, Value>,
    model_family: AntigravityModelFamily,
    tool_call_names: &mut HashMap<String, String>,
) -> Result<Vec<Value>, TranslateError> {
    let mut parts = Vec::new();

    match msg_obj.get("content") {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) => {
            if !s.is_empty() {
                parts.push(json!({ "text": s }));
            }
        }
        Some(Value::Array(arr)) => {
            for part in arr {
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
                            parts.push(json!({ "text": text }));
                        }
                    }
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
        let mut first_call_part_idx: Option<usize> = None;
        let mut any_call_signed = false;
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
            let args_val: Value = serde_json::from_str(args_str).map_err(|e| {
                TranslateError::bad_request(format!(
                    "Tool call '{name}' (id '{id}') has invalid JSON arguments: {e}"
                ))
            })?;
            if !args_val.is_object() {
                return Err(TranslateError::bad_request(format!(
                    "Tool call '{name}' (id '{id}') arguments must parse to a JSON object"
                )));
            }

            tool_call_names.insert(id.to_string(), name.to_string());
            let (clean_id, thought_sig) = decode_tool_call_id(id);
            let mut part = Map::new();
            part.insert(
                "functionCall".to_string(),
                json!({
                    "name": name,
                    "args": args_val,
                    "id": clean_id,
                }),
            );
            if first_call_part_idx.is_none() {
                first_call_part_idx = Some(parts.len());
            }
            if let Some(sig) = thought_sig {
                any_call_signed = true;
                part.insert("thoughtSignature".to_string(), Value::String(sig));
            }
            parts.push(Value::Object(part));
        }
        if model_family == AntigravityModelFamily::Gemini
            && !any_call_signed
            && let Some(first_idx) = first_call_part_idx
            && let Some(obj) = parts[first_idx].as_object_mut()
        {
            obj.insert(
                "thoughtSignature".to_string(),
                Value::String(SKIP_THOUGHT_SIGNATURE_VALIDATOR.to_string()),
            );
        }
    }

    if parts.is_empty() {
        return Err(TranslateError::bad_request(format!(
            "Assistant message at index {index} must have non-empty content or tool_calls"
        )));
    }

    Ok(parts)
}

fn translate_tool_message(
    index: usize,
    msg_obj: &Map<String, Value>,
    tool_call_names: &HashMap<String, String>,
) -> Result<Vec<Value>, TranslateError> {
    let tool_call_id = msg_obj
        .get("tool_call_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            TranslateError::bad_request(format!(
                "Message at index {index} with role 'tool' must have a non-empty 'tool_call_id'"
            ))
        })?;
    let name = tool_call_names.get(tool_call_id).ok_or_else(|| {
        TranslateError::bad_request(format!(
            "Tool message at index {index} references unknown tool_call_id '{tool_call_id}'"
        ))
    })?;
    let (clean_id, _) = decode_tool_call_id(tool_call_id);

    let mut extra_parts = Vec::new();
    let response_val = match msg_obj.get("content") {
        None | Some(Value::Null) => json!({ "output": "" }),
        Some(Value::String(s)) => parse_tool_response_text(s),
        Some(Value::Object(map)) => Value::Object(map.clone()),
        Some(Value::Array(arr)) => {
            let mut combined = String::new();
            for part in arr {
                let obj = part.as_object().ok_or_else(|| {
                    TranslateError::bad_request(format!(
                        "Tool message at index {index} has a non-object content part"
                    ))
                })?;
                match obj.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        let text = obj.get("text").and_then(Value::as_str).ok_or_else(|| {
                            TranslateError::bad_request(format!(
                                "Tool message at index {index} has a text part without a string 'text' field"
                            ))
                        })?;
                        combined.push_str(text);
                    }
                    "image_url" => {
                        let url = obj
                            .get("image_url")
                            .and_then(|v| v.get("url"))
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                TranslateError::bad_request(format!(
                                    "Tool message at index {index} has an 'image_url' part missing 'image_url.url'"
                                ))
                            })?;
                        extra_parts.push(translate_image_url(index, url)?);
                    }
                    other => {
                        return Err(TranslateError::unsupported_content(format!(
                            "Tool message at index {index} has unsupported content part type '{other}'"
                        )));
                    }
                }
            }
            parse_tool_response_text(&combined)
        }
        Some(_) => {
            return Err(TranslateError::bad_request(format!(
                "Tool message at index {index} has invalid 'content'"
            )));
        }
    };

    let mut out = vec![json!({
        "functionResponse": {
            "name": name,
            "id": clean_id,
            "response": response_val,
        }
    })];
    out.extend(extra_parts);
    Ok(out)
}

fn parse_tool_response_text(text: &str) -> Value {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => Value::Object(map),
        _ => json!({ "output": text }),
    }
}

/// Result of mapping a Gemini `finishReason`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinishMapping {
    Reason(String),
    MalformedFunctionCall,
}

/// Map a Gemini `finishReason` to an OpenAI `finish_reason` (or `MalformedFunctionCall`).
pub fn map_finish_reason(reason: Option<&str>, has_tool_calls: bool) -> Option<FinishMapping> {
    reason.map(|sr| match sr {
        "STOP" => {
            if has_tool_calls {
                FinishMapping::Reason("tool_calls".to_string())
            } else {
                FinishMapping::Reason("stop".to_string())
            }
        }
        "MAX_TOKENS" => FinishMapping::Reason("length".to_string()),
        "SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII" | "IMAGE_SAFETY" => {
            FinishMapping::Reason("content_filter".to_string())
        }
        "MALFORMED_FUNCTION_CALL" => FinishMapping::MalformedFunctionCall,
        _ => FinishMapping::Reason("stop".to_string()),
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct GeminiUsageAcc {
    prompt_tokens: usize,
    candidates_tokens: usize,
    thoughts_tokens: usize,
    total_tokens: Option<usize>,
    seen: bool,
}

impl GeminiUsageAcc {
    fn update_from(&mut self, usage: &Value) {
        self.seen = true;
        if let Some(n) = usage.get("promptTokenCount").and_then(Value::as_u64) {
            self.prompt_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("candidatesTokenCount").and_then(Value::as_u64) {
            self.candidates_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("thoughtsTokenCount").and_then(Value::as_u64) {
            self.thoughts_tokens = usize::try_from(n).unwrap_or(usize::MAX);
        }
        if let Some(n) = usage.get("totalTokenCount").and_then(Value::as_u64) {
            self.total_tokens = Some(usize::try_from(n).unwrap_or(usize::MAX));
        }
    }

    fn to_openai(self) -> Usage {
        let completion_tokens = self.candidates_tokens.saturating_add(self.thoughts_tokens);
        let total_tokens = self
            .total_tokens
            .unwrap_or_else(|| self.prompt_tokens.saturating_add(completion_tokens));
        Usage {
            prompt_tokens: self.prompt_tokens,
            completion_tokens,
            total_tokens,
        }
    }
}

#[derive(Debug, Clone)]
enum StreamDelta {
    Reasoning(String),
    Text(String),
    ToolCall {
        index: usize,
        id: String,
        name: String,
        arguments: String,
    },
    Finish(String),
}

#[derive(Debug, Clone)]
struct StreamCore {
    model_override: Option<String>,
    thinking: ThinkingOutputMode,
    id: String,
    model: String,
    next_tool_index: usize,
    saw_tool_call: bool,
    total_text_bytes: usize,
    total_arg_bytes: usize,
    usage: GeminiUsageAcc,
    done: bool,
}

impl StreamCore {
    fn new() -> Self {
        Self {
            model_override: None,
            thinking: ThinkingOutputMode::Expose,
            id: "chatcmpl-antigravity".to_string(),
            model: String::new(),
            next_tool_index: 0,
            saw_tool_call: false,
            total_text_bytes: 0,
            total_arg_bytes: 0,
            usage: GeminiUsageAcc::default(),
            done: false,
        }
    }

    fn set_model(&mut self, model: impl Into<String>) {
        let model = model.into();
        if !model.is_empty() {
            self.model = model.clone();
            self.model_override = Some(model);
        }
    }

    fn push_event_str(
        &mut self,
        event: Option<&str>,
        data: &str,
    ) -> Result<Vec<StreamDelta>, StreamResponseError> {
        if self.done {
            return Ok(Vec::new());
        }
        let trimmed = data.trim();
        if event == Some("error") {
            self.done = true;
            let code = serde_json::from_str::<Value>(trimmed)
                .ok()
                .map(|val| {
                    let err = val
                        .get("error")
                        .or_else(|| val.get("response").and_then(|r| r.get("error")))
                        .unwrap_or(&val);
                    extract_safe_error_code(err)
                })
                .unwrap_or_else(|| "upstream_error".to_string());
            return Err(StreamResponseError::new(code, "upstream stream error"));
        }
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return Ok(Vec::new());
        }
        let val: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => return Ok(Vec::new()),
        };
        self.push_value(&val)
    }

    fn push_value(&mut self, val: &Value) -> Result<Vec<StreamDelta>, StreamResponseError> {
        if self.done {
            return Ok(Vec::new());
        }

        let resp = val.get("response").filter(|v| v.is_object()).unwrap_or(val);

        if let Some(err) = val.get("error").or_else(|| resp.get("error")) {
            self.done = true;
            let code = extract_safe_error_code(err);
            return Err(StreamResponseError::new(code, "upstream stream error"));
        }

        if let Some(id) = resp
            .get("responseId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            self.id = id.to_string();
        }
        if self.model_override.is_none()
            && let Some(model) = resp.get("modelVersion").and_then(Value::as_str)
        {
            self.model = model.to_string();
        }
        if let Some(u) = resp.get("usageMetadata") {
            self.usage.update_from(u);
        }

        let mut deltas = Vec::new();
        let Some(candidate) = resp
            .get("candidates")
            .and_then(Value::as_array)
            .and_then(|c| c.first())
        else {
            return Ok(deltas);
        };

        if let Some(parts) = candidate
            .get("content")
            .and_then(|c| c.get("parts"))
            .and_then(Value::as_array)
        {
            for part in parts {
                let is_thought = part.get("thought").and_then(Value::as_bool) == Some(true);
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    if text.is_empty() {
                        continue;
                    }
                    if is_thought && self.thinking == ThinkingOutputMode::Omit {
                        continue;
                    }
                    self.total_text_bytes = self.total_text_bytes.saturating_add(text.len());
                    if self.total_text_bytes > MAX_TEXT_BYTES {
                        self.done = true;
                        return Err(StreamResponseError::new("text_too_large", "text exceeded limit"));
                    }
                    if is_thought {
                        deltas.push(StreamDelta::Reasoning(text.to_string()));
                    } else {
                        deltas.push(StreamDelta::Text(text.to_string()));
                    }
                } else if let Some(fc) = part.get("functionCall").and_then(Value::as_object) {
                    if self.next_tool_index >= MAX_TOOL_CALLS {
                        self.done = true;
                        return Err(StreamResponseError::new(
                            "too_many_tool_calls",
                            "MAX_TOOL_CALLS exceeded",
                        ));
                    }
                    let tool_index = self.next_tool_index;
                    self.next_tool_index += 1;
                    self.saw_tool_call = true;

                    let base_id = fc
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(generate_tool_call_id);
                    let thought_sig = part
                        .get("thoughtSignature")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let encoded_id = encode_tool_call_id(&base_id, thought_sig);
                    let name = fc.get("name").and_then(Value::as_str).unwrap_or("").to_string();
                    let arguments = fc
                        .get("args")
                        .filter(|v| v.is_object())
                        .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string()))
                        .unwrap_or_else(|| "{}".to_string());

                    self.total_arg_bytes = self.total_arg_bytes.saturating_add(arguments.len());
                    if self.total_arg_bytes > MAX_TOOL_ARGUMENT_BYTES {
                        self.done = true;
                        return Err(StreamResponseError::new(
                            "arguments_too_large",
                            "MAX_TOOL_ARGUMENT_BYTES exceeded",
                        ));
                    }

                    deltas.push(StreamDelta::ToolCall {
                        index: tool_index,
                        id: encoded_id,
                        name,
                        arguments,
                    });
                }
            }
        }

        if let Some(fr) = candidate
            .get("finishReason")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            self.done = true;
            match map_finish_reason(Some(fr), self.saw_tool_call) {
                Some(FinishMapping::MalformedFunctionCall) => {
                    return Err(StreamResponseError::new(
                        "tool_call_malformed",
                        "model produced a malformed function call",
                    ));
                }
                Some(FinishMapping::Reason(reason)) => {
                    deltas.push(StreamDelta::Finish(reason));
                }
                None => {}
            }
        }

        Ok(deltas)
    }

    fn finish(&mut self) -> Result<(), StreamResponseError> {
        if self.done {
            return Ok(());
        }
        self.done = true;
        Err(StreamResponseError::new(
            "upstream_truncated",
            "upstream stream ended before finishReason",
        ))
    }
}

/// Stateful streaming translator fed one Antigravity SSE event at a time.
#[derive(Debug, Clone)]
pub struct StreamTranslator {
    core: StreamCore,
    include_usage: bool,
    created: u64,
    role_sent: bool,
}

impl StreamTranslator {
    pub fn new(include_usage: bool) -> Self {
        Self {
            core: StreamCore::new(),
            include_usage,
            created: 0,
            role_sent: false,
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.core.set_model(model);
        self
    }

    pub fn with_created(mut self, created: u64) -> Self {
        self.created = created;
        self
    }

    pub fn with_thinking(mut self, thinking: ThinkingOutputMode) -> Self {
        self.core.thinking = thinking;
        self
    }

    pub fn is_finished(&self) -> bool {
        self.core.done
    }

    /// Feed a single SSE event (`event:` name + `data:` payload) and get OpenAI SSE frames back.
    pub fn push_event(&mut self, event: Option<&str>, data: &str) -> Vec<String> {
        match self.core.push_event_str(event, data) {
            Ok(deltas) => self.render_deltas(deltas),
            Err(err) => vec![
                format_sse_error(&err.code, &err.message),
                "data: [DONE]\n\n".to_string(),
            ],
        }
    }

    /// Flush if the upstream stream ended before a `finishReason` or error.
    pub fn finish(&mut self) -> Vec<String> {
        match self.core.finish() {
            Ok(()) => Vec::new(),
            Err(err) => vec![
                format_sse_error(&err.code, &err.message),
                "data: [DONE]\n\n".to_string(),
            ],
        }
    }

    fn render_deltas(&mut self, deltas: Vec<StreamDelta>) -> Vec<String> {
        let mut out = Vec::new();
        for delta in deltas {
            match delta {
                StreamDelta::Reasoning(text) => {
                    self.ensure_role_chunk(&mut out);
                    for piece in chunk_text(&text, CHUNK_SIZE_BYTES) {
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
                }
                StreamDelta::Text(text) => {
                    self.ensure_role_chunk(&mut out);
                    for piece in chunk_text(&text, CHUNK_SIZE_BYTES) {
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
                }
                StreamDelta::ToolCall {
                    index,
                    id,
                    name,
                    arguments,
                } => {
                    self.ensure_role_chunk(&mut out);
                    let chunk = self.make_chunk(
                        vec![ChunkChoice {
                            index: 0,
                            delta: ChunkDelta {
                                tool_calls: Some(vec![ChunkToolCall {
                                    index,
                                    id: Some(id),
                                    tool_type: Some("function".to_string()),
                                    function: Some(ChunkFunctionCall {
                                        name: Some(name),
                                        arguments: Some(arguments),
                                    }),
                                }]),
                                ..Default::default()
                            },
                            finish_reason: None,
                        }],
                        None,
                    );
                    out.push(format_sse_data(&chunk));
                }
                StreamDelta::Finish(reason) => {
                    self.ensure_role_chunk(&mut out);
                    let finish_chunk = self.make_chunk(
                        vec![ChunkChoice {
                            index: 0,
                            delta: ChunkDelta::default(),
                            finish_reason: Some(reason),
                        }],
                        None,
                    );
                    out.push(format_sse_data(&finish_chunk));
                    if self.include_usage {
                        let usage_chunk = self.make_chunk(Vec::new(), Some(self.core.usage.to_openai()));
                        out.push(format_sse_data(&usage_chunk));
                    }
                    out.push("data: [DONE]\n\n".to_string());
                }
            }
        }
        out
    }

    fn make_chunk(&self, choices: Vec<ChunkChoice>, usage: Option<Usage>) -> ChatCompletionChunk {
        ChatCompletionChunk {
            id: self.core.id.clone(),
            object: "chat.completion.chunk".to_string(),
            created: self.created,
            model: self.core.model.clone(),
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
}

/// Stateful aggregator turning an Antigravity `streamGenerateContent?alt=sse` stream into
/// a non-streaming OpenAI `chat.completion` JSON response.
#[derive(Debug, Clone)]
pub struct ResponseAggregator {
    core: StreamCore,
    created: u64,
    text_buf: String,
    reasoning_buf: String,
    tool_calls: Vec<ToolCall>,
    finish_reason: Option<String>,
    error: Option<StreamResponseError>,
}

impl Default for ResponseAggregator {
    fn default() -> Self {
        Self::new()
    }
}

impl ResponseAggregator {
    pub fn new() -> Self {
        Self {
            core: StreamCore::new(),
            created: 0,
            text_buf: String::new(),
            reasoning_buf: String::new(),
            tool_calls: Vec::new(),
            finish_reason: None,
            error: None,
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.core.set_model(model);
        self
    }

    pub fn with_created(mut self, created: u64) -> Self {
        self.created = created;
        self
    }

    pub fn with_thinking(mut self, thinking: ThinkingOutputMode) -> Self {
        self.core.thinking = thinking;
        self
    }

    pub fn is_finished(&self) -> bool {
        self.core.done
    }

    /// Feed a single SSE event into the aggregator.
    pub fn push_event(&mut self, event: Option<&str>, data: &str) -> Result<(), StreamResponseError> {
        if self.error.is_some() {
            return Ok(());
        }
        match self.core.push_event_str(event, data) {
            Ok(deltas) => {
                for delta in deltas {
                    match delta {
                        StreamDelta::Reasoning(t) => self.reasoning_buf.push_str(&t),
                        StreamDelta::Text(t) => self.text_buf.push_str(&t),
                        StreamDelta::ToolCall {
                            id, name, arguments, ..
                        } => self.tool_calls.push(ToolCall {
                            id,
                            tool_type: "function".to_string(),
                            function: FunctionCall { name, arguments },
                        }),
                        StreamDelta::Finish(reason) => {
                            self.finish_reason = Some(reason);
                        }
                    }
                }
                Ok(())
            }
            Err(err) => {
                self.error = Some(err.clone());
                Err(err)
            }
        }
    }

    /// Finalize the aggregated OpenAI `chat.completion` JSON response (or fail if truncated / errored).
    pub fn finish(mut self) -> Result<Value, StreamResponseError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        self.core.finish()?;

        let content = if self.text_buf.is_empty() && !self.tool_calls.is_empty() {
            None
        } else {
            Some(self.text_buf)
        };
        let reasoning_content = if self.reasoning_buf.is_empty() {
            None
        } else {
            Some(self.reasoning_buf)
        };
        let tool_calls = if self.tool_calls.is_empty() {
            None
        } else {
            Some(self.tool_calls)
        };
        let finish_reason = self.finish_reason.or_else(|| {
            if tool_calls.is_some() {
                Some("tool_calls".to_string())
            } else {
                Some("stop".to_string())
            }
        });
        let usage = self.core.usage.seen.then(|| self.core.usage.to_openai());

        let resp = ChatCompletionResponse {
            id: self.core.id,
            object: "chat.completion".to_string(),
            created: self.created,
            model: self.core.model,
            choices: vec![ChatChoice {
                index: 0,
                message: ResponseMessage {
                    role: "assistant".to_string(),
                    content,
                    reasoning_content,
                    tool_calls,
                },
                finish_reason,
            }],
            usage,
        };
        Ok(serde_json::to_value(resp).unwrap_or_else(|_| json!({})))
    }
}

/// Aggregate a full `streamGenerateContent?alt=sse` response payload into OpenAI `chat.completion` JSON.
pub fn translate_response(sse_bytes: &[u8]) -> Result<Value, StreamResponseError> {
    translate_response_with_meta(sse_bytes, None, 0)
}

/// Variant of [`translate_response`] allowing an explicit model name and `created` timestamp.
pub fn translate_response_with_meta(
    sse_bytes: &[u8],
    model_override: Option<&str>,
    created: u64,
) -> Result<Value, StreamResponseError> {
    translate_response_with_options(sse_bytes, model_override, created, ThinkingOutputMode::Expose)
}

/// Variant of [`translate_response_with_meta`] honoring [`ThinkingOutputMode`].
pub fn translate_response_with_options(
    sse_bytes: &[u8],
    model_override: Option<&str>,
    created: u64,
    thinking: ThinkingOutputMode,
) -> Result<Value, StreamResponseError> {
    let mut decoder = SseFrameDecoder::new();
    let mut agg = ResponseAggregator::new()
        .with_created(created)
        .with_thinking(thinking);
    if let Some(m) = model_override.filter(|s| !s.is_empty()) {
        agg = agg.with_model(m);
    }

    for (event, data) in decoder
        .push_bytes(sse_bytes)
        .map_err(|e| StreamResponseError::new("upstream_error", e.to_string()))?
    {
        agg.push_event(event.as_deref(), &data)?;
        if agg.is_finished() {
            break;
        }
    }
    if !agg.is_finished() {
        for (event, data) in decoder
            .finish()
            .map_err(|e| StreamResponseError::new("upstream_error", e.to_string()))?
        {
            agg.push_event(event.as_deref(), &data)?;
            if agg.is_finished() {
                break;
            }
        }
    }
    agg.finish()
}

fn extract_safe_error_code(err: &Value) -> String {
    let raw = err
        .get("status")
        .or_else(|| err.get("type"))
        .and_then(Value::as_str);
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty() && s.len() <= 48) else {
        return "upstream_error".to_string();
    };
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        s.to_string()
    } else {
        "upstream_error".to_string()
    }
}
