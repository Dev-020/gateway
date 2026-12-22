//! Conversation keys and branches (plan §4.3; brief #004 decision 7). Pure.
//!
//! A port of zephium-bridge `src/conversation.ts` (`extractSystemPrompt`,
//! `extractFirstUserMessage`, `computeConversationId`, `messageEquals`), working on the raw request
//! JSON so every field the bridge reads is seen (P1's typed request drops `max_tokens`, `name` and
//! `user`). A key is always `(profile, key)`, so two profiles never share a conversation.
//!
//! Known difference from the bridge (INFERRED harmless): serde_json sorts object keys, while
//! `JSON.stringify` keeps insertion order. It only matters where the bridge stringifies an object:
//! a user message whose content is neither a string nor an array (the hash), and `messageEquals`
//! on non-string content and `tool_calls` (where sorting makes the comparison key-order-blind).

use std::path::PathBuf;

use axum::http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::config::ConversationKeyMode;
use crate::policy::PolicyLevel;

/// A header key or `user` field longer than this is refused (400).
pub const MAX_KEY_BYTES: usize = 256;

/// At most this many branches per key.
pub const MAX_BRANCHES: usize = 4;

/// A conversation: its profile and the key from the profile's `conversation_key` function.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConversationKey {
    pub profile: String,
    /// `c_<16 hex>` (hash), `header:<value>` or `user:<value>`.
    pub key: String,
}

/// A branch of one conversation key.
pub type BranchId = u32;

/// What a session is bound to for its whole life.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Binding {
    pub key: ConversationKey,
    pub branch: BranchId,
    pub policy: PolicyLevel,
    pub dirs: Vec<PathBuf>,
}

/// Why a request couldn't be keyed (a 400).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyError {
    #[error("the conversation key '{source_name}' is longer than {MAX_KEY_BYTES} bytes")]
    TooLong { source_name: String },
    #[error("the conversation key header '{0}' is not visible ASCII")]
    NotText(String),
}

/// The text parts of a content value (strings and `{text: string}` parts).
fn text_parts(content: Option<&Value>) -> Vec<&str> {
    match content {
        Some(Value::String(s)) => vec![s.as_str()],
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect(),
        _ => Vec::new(),
    }
}

fn role(m: &Value) -> Option<&str> {
    m.get("role").and_then(Value::as_str)
}

/// `extractSystemPrompt`: every system message's text, joined by a blank line.
pub fn extract_system_prompt(messages: &[Value]) -> String {
    messages
        .iter()
        .filter(|m| role(m) == Some("system") || role(m) == Some("developer"))
        .flat_map(|m| text_parts(m.get("content")))
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// `JSON.stringify(x ?? '')`: a missing or null value is the empty string.
fn stringify_or_empty(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => "\"\"".to_string(),
        Some(v) => v.to_string(),
    }
}

/// `extractFirstUserMessage`: the first user message's text (string content, or its text parts
/// joined by a blank line, or else its content as JSON); `""` without a user message.
pub fn extract_first_user_message(messages: &[Value]) -> String {
    let Some(m) = messages.iter().find(|m| role(m) == Some("user")) else {
        return String::new();
    };
    match m.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(_)) => text_parts(m.get("content")).join("\n\n"),
        other => stringify_or_empty(other),
    }
}

/// JavaScript's `String(n)` for a JSON number: integral values print without a fraction.
fn js_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    match n.as_f64() {
        Some(f) if f.fract() == 0.0 && f.abs() < 1e21 => format!("{f:.0}"),
        Some(f) => f.to_string(),
        None => n.to_string(),
    }
}

/// `` `${request.max_tokens ?? 0}` ``.
fn max_tokens_text(request: &Value) -> String {
    match request.get("max_tokens") {
        None | Some(Value::Null) => "0".to_string(),
        Some(Value::Number(n)) => js_number(n),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(other) => other.to_string(),
    }
}

/// Lowercase hex of SHA-256.
pub fn sha256_hex(data: &[u8]) -> String {
    Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

/// `computeConversationId`: `c_` + the first 16 hex of
/// SHA-256(`system:::firstUser:::sortedToolNames:::maxTokens`).
pub fn compute_conversation_id(request: &Value) -> String {
    let empty = Vec::new();
    let messages = request
        .get("messages")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    let system = extract_system_prompt(messages);
    let first_user = extract_first_user_message(messages);
    let mut names: Vec<String> = request
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|t| {
            t.get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        })
        .collect();
    // JavaScript's default sort compares UTF-16 code units.
    names.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    let input = format!(
        "{system}:::{first_user}:::{}:::{}",
        names.join(","),
        max_tokens_text(request)
    );
    format!("c_{}", &sha256_hex(input.as_bytes())[..16])
}

/// `messageEquals`: role, `tool_call_id`, `name`, content (strings as-is, anything else as JSON,
/// a missing one as `""`) and `tool_calls` (as JSON, a missing one as `[]`).
pub fn message_equals(a: &Value, b: &Value) -> bool {
    if a.get("role") != b.get("role")
        || a.get("tool_call_id") != b.get("tool_call_id")
        || a.get("name") != b.get("name")
    {
        return false;
    }
    let content = |m: &Value| match m.get("content") {
        Some(Value::String(s)) => s.clone(),
        other => stringify_or_empty(other),
    };
    if content(a) != content(b) {
        return false;
    }
    let calls = |m: &Value| match m.get("tool_calls") {
        None => "[]".to_string(),
        Some(v) => v.to_string(),
    };
    calls(a) == calls(b)
}

/// The messages a conversation delivers: every non-system message, in order.
pub fn delivered_history(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .filter(|m| role(m) != Some("system") && role(m) != Some("developer"))
        .cloned()
        .collect()
}

/// Whether `prefix` equals the start of `messages`, message by message.
pub fn is_prefix(prefix: &[Value], messages: &[Value]) -> bool {
    prefix.len() <= messages.len() && prefix.iter().zip(messages).all(|(a, b)| message_equals(a, b))
}

/// How many leading messages two histories share.
pub fn common_prefix_len(a: &[Value], b: &[Value]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| message_equals(x, y)).count()
}

/// The key a request gets under its profile's function.
///
/// - `header:<name>`: the header's value; a missing or empty header falls back to the hash.
/// - `user-field`: the request's `user` string; missing or empty falls back to the hash.
/// - Values over [`MAX_KEY_BYTES`] are refused. Keys from different functions never collide
///   (`c_…`, `header:…`, `user:…`).
pub fn conversation_key(
    profile: &str,
    mode: &ConversationKeyMode,
    request: &Value,
    headers: &HeaderMap,
) -> Result<ConversationKey, KeyError> {
    let key = |key: String| ConversationKey {
        profile: profile.to_string(),
        key,
    };
    match mode {
        ConversationKeyMode::Hash => {}
        ConversationKeyMode::Header(name) => {
            if let Some(v) = headers.get(name.as_str()) {
                let text = v.to_str().map_err(|_| KeyError::NotText(name.clone()))?;
                if !text.is_empty() {
                    if text.len() > MAX_KEY_BYTES {
                        return Err(KeyError::TooLong {
                            source_name: format!("header {name}"),
                        });
                    }
                    return Ok(key(format!("header:{text}")));
                }
            }
        }
        ConversationKeyMode::UserField => {
            if let Some(user) = request
                .get("user")
                .and_then(Value::as_str)
                .filter(|u| !u.is_empty())
            {
                if user.len() > MAX_KEY_BYTES {
                    return Err(KeyError::TooLong {
                        source_name: "user".to_string(),
                    });
                }
                return Ok(key(format!("user:{user}")));
            }
        }
    }
    Ok(key(compute_conversation_id(request)))
}

/// `hex(sha256(profile + "\0" + key))[..16]`: the only form of a key that reaches a path.
pub fn path_id(key: &ConversationKey) -> String {
    let mut data = Vec::with_capacity(key.profile.len() + 1 + key.key.len());
    data.extend_from_slice(key.profile.as_bytes());
    data.push(0);
    data.extend_from_slice(key.key.as_bytes());
    sha256_hex(&data)[..16].to_string()
}

/// One branch as the branch rule sees it.
#[derive(Debug, Clone, Copy)]
pub struct BranchView<'a> {
    pub id: BranchId,
    /// Idle: what was delivered. Busy: the history of the turn in flight.
    pub history: &'a [Value],
    pub busy: bool,
    /// A use counter or timestamp: smaller is less recently used.
    pub last_used: u64,
}

/// Where a request goes (decisions 7 and 8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchChoice {
    /// An Idle branch whose history the request strictly extends: a delta from `delivered`.
    Extend { branch: BranchId, delivered: usize },
    /// A Busy branch whose in-flight history the request strictly extends: queue behind it.
    Queue { branch: BranchId },
    /// A Busy branch whose in-flight history the request equals (a client retry): cancel and
    /// replace.
    Retry { branch: BranchId },
    /// Extends no branch: this Idle branch is rewritten (a rebuild).
    Rewrite { branch: BranchId },
    /// Extends no branch and none is Idle: open a new branch.
    New,
    /// Extends no branch, none is Idle and all [`MAX_BRANCHES`] exist: 503 `conversation_busy`.
    Busy,
}

/// Pick the branch for `incoming` (the request's non-system messages).
///
/// 1. A Busy branch whose in-flight history equals the request: [`BranchChoice::Retry`].
/// 2. The branch with the longest history the request strictly extends (an Idle one first on a
///    tie): [`BranchChoice::Extend`] if Idle, [`BranchChoice::Queue`] if Busy.
/// 3. Otherwise an Idle branch is rewritten: the one sharing the longest prefix with the request,
///    the least recently used among equals (so a run whose history was edited rebuilds its own
///    branch rather than another run's).
/// 4. Otherwise a new branch, or [`BranchChoice::Busy`] when [`MAX_BRANCHES`] exist.
pub fn choose_branch(branches: &[BranchView<'_>], incoming: &[Value]) -> BranchChoice {
    if let Some(b) = branches
        .iter()
        .find(|b| b.busy && b.history.len() == incoming.len() && is_prefix(b.history, incoming))
    {
        return BranchChoice::Retry { branch: b.id };
    }

    let extended = branches
        .iter()
        .filter(|b| {
            !b.history.is_empty() && b.history.len() < incoming.len() && is_prefix(b.history, incoming)
        })
        .max_by(|x, y| {
            x.history
                .len()
                .cmp(&y.history.len())
                .then_with(|| y.busy.cmp(&x.busy))
                .then_with(|| x.last_used.cmp(&y.last_used))
        });
    if let Some(b) = extended {
        return if b.busy {
            BranchChoice::Queue { branch: b.id }
        } else {
            BranchChoice::Extend {
                branch: b.id,
                delivered: b.history.len(),
            }
        };
    }

    let rewrite = branches.iter().filter(|b| !b.busy).max_by(|x, y| {
        common_prefix_len(x.history, incoming)
            .cmp(&common_prefix_len(y.history, incoming))
            .then_with(|| y.last_used.cmp(&x.last_used))
    });
    if let Some(b) = rewrite {
        return BranchChoice::Rewrite { branch: b.id };
    }
    if branches.len() < MAX_BRANCHES {
        BranchChoice::New
    } else {
        BranchChoice::Busy
    }
}
