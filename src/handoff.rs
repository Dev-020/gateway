//! History rendering for agents (plan §4.3, Q2, Q10; brief #004 decision 10). Pure.
//!
//! - [`render_delta`]: what a resident session gets: only the new messages (and the client's
//!   tools when they changed).
//! - [`render_full`]: the whole transcript in one user message, in #001 T1's shape: the client's
//!   system message at the top, then the client's tools, the conversation so far, and the final
//!   request.
//! - [`rebuild`]: what a clean context gets. **Focused is the default**: the full render only when
//!   it fits the budget and the focused one would save less than [`FULL_IF_SAVING_BELOW`] of its
//!   tokens.
//!
//! Tool results render as ``Tool `<name>` returned: …``; an image part renders as `[image]`.
//! Tokens are estimated at [`CHARS_PER_TOKEN`] characters per token (INFERRED, good enough for a
//! budget check).

use serde_json::Value;

use crate::toolcall::{ClientTools, render_offer};

/// The share of an agent's `context_tokens` a rebuild may use, in percent.
pub const BUDGET_PERCENT: u64 = 40;
/// The full transcript is used only if the focused one would save less than this share of it.
pub const FULL_IF_SAVING_BELOW: f64 = 0.25;
/// The focused handoff keeps at most this many recent exchanges (plan Q2's default).
pub const KEEP_EXCHANGES: usize = 6;
/// The token estimate.
pub const CHARS_PER_TOKEN: usize = 4;

/// A rebuild's budget for an agent with `context_tokens`.
pub fn budget_tokens(context_tokens: u64) -> usize {
    usize::try_from(context_tokens.saturating_mul(BUDGET_PERCENT) / 100).unwrap_or(usize::MAX)
}

/// The estimated tokens of a text.
pub fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(CHARS_PER_TOKEN)
}

/// What a clean context gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rebuild {
    Full(String),
    Focused {
        text: String,
        /// Recent exchanges kept verbatim.
        kept_exchanges: usize,
        /// Earlier exchanges left out.
        left_out: usize,
    },
}

impl Rebuild {
    pub fn text(&self) -> &str {
        match self {
            Rebuild::Full(t) => t,
            Rebuild::Focused { text, .. } => text,
        }
    }
}

fn role(m: &Value) -> &str {
    m.get("role").and_then(Value::as_str).unwrap_or("")
}

/// A message's content as text: strings as-is, text parts joined by newlines, `[image]` for an
/// image part, nothing for null.
pub fn content_text(m: &Value) -> String {
    match m.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| match p.get("type").and_then(Value::as_str) {
                Some("image_url") | Some("image") | Some("input_image") => Some("[image]".to_string()),
                _ => p.get("text").and_then(Value::as_str).map(str::to_string),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        None | Some(Value::Null) => String::new(),
        Some(other) => other.to_string(),
    }
}

/// The calls of an assistant message: `(id, name, arguments)`.
fn tool_calls(m: &Value) -> Vec<(Option<&str>, &str, Value)> {
    m.get("tool_calls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|c| {
            let f = c.get("function").unwrap_or(c);
            let name = f.get("name").and_then(Value::as_str).unwrap_or("");
            let args = match f.get("arguments") {
                Some(Value::String(s)) => {
                    serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.clone()))
                }
                Some(v) => v.clone(),
                None => Value::Object(serde_json::Map::new()),
            };
            (c.get("id").and_then(Value::as_str), name, args)
        })
        .collect()
}

/// The protocol line for a list of calls, `name` before `arguments` as in the prompt.
fn calls_line(text: &str, calls: &[(Option<&str>, &str, Value)]) -> String {
    let rendered: Vec<String> = calls
        .iter()
        .map(|(_, name, args)| {
            format!(
                "{{\"name\":{},\"arguments\":{}}}",
                Value::String(name.to_string()),
                args
            )
        })
        .collect();
    let mut line = String::from("{");
    if !text.is_empty() {
        line.push_str(&format!("\"text\":{},", Value::String(text.to_string())));
    }
    line.push_str(&format!("\"tool_calls\":[{}]}}", rendered.join(",")));
    line
}

/// The name of the tool a `tool` message answers: the matching call in `all`, else its `name`.
fn tool_name<'a>(m: &'a Value, all: &'a [Value]) -> String {
    let id = m.get("tool_call_id").and_then(Value::as_str);
    if let Some(id) = id {
        for other in all {
            for (call_id, name, _) in tool_calls(other) {
                if call_id == Some(id) && !name.is_empty() {
                    return name.to_string();
                }
            }
        }
    }
    m.get("name")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| "unknown".to_string())
}

/// One message as a transcript line.
fn line(m: &Value, all: &[Value]) -> String {
    match role(m) {
        "assistant" => {
            let calls = tool_calls(m);
            let text = content_text(m);
            if calls.is_empty() {
                format!("Assistant: {text}")
            } else {
                format!("Assistant: {}", calls_line(&text, &calls))
            }
        }
        "tool" => format!("Tool `{}` returned: {}", tool_name(m, all), content_text(m)),
        "user" => format!("User: {}", content_text(m)),
        other => format!("{other}: {}", content_text(m)),
    }
}

/// The final request's messages: user messages as plain text, anything else as a line.
fn request_text(msgs: &[Value], all: &[Value]) -> String {
    msgs.iter()
        .map(|m| {
            if role(m) == "user" {
                content_text(m)
            } else {
                line(m, all)
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn system_text(messages: &[Value]) -> String {
    messages
        .iter()
        .filter(|m| role(m) == "system" || role(m) == "developer")
        .map(content_text)
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The non-system messages, and where the final request starts (after the last assistant).
fn split(messages: &[Value]) -> (Vec<Value>, usize) {
    let conv: Vec<Value> = messages
        .iter()
        .filter(|m| role(m) != "system" && role(m) != "developer")
        .cloned()
        .collect();
    let final_start = conv
        .iter()
        .rposition(|m| role(m) == "assistant")
        .map(|i| i + 1)
        .unwrap_or(0);
    (conv, final_start)
}

fn section(out: &mut Vec<String>, title: &str, body: &str) {
    if !body.is_empty() {
        out.push(format!("[{title}]\n{body}"));
    }
}

fn head_sections(out: &mut Vec<String>, messages: &[Value], tools: &ClientTools) {
    section(out, "Client system prompt", &system_text(messages));
    if !tools.offered().is_empty() {
        section(out, "Client tools", &render_offer(tools));
    }
}

/// What a resident session gets: `all[new_from..]` (the non-system messages it hasn't seen), with
/// the client's tools at the top when `tools_changed` is `Some`.
pub fn render_delta(all: &[Value], new_from: usize, tools_changed: Option<&ClientTools>) -> String {
    let conv: Vec<Value> = all
        .iter()
        .filter(|m| role(m) != "system" && role(m) != "developer")
        .cloned()
        .collect();
    let new = conv.get(new_from..).unwrap_or(&[]);
    let mut out = Vec::new();
    if let Some(tools) = tools_changed {
        section(&mut out, "Client tools", &render_offer(tools));
    }
    // Messages before the last assistant one (rare: the client inserted them) render as lines.
    let final_start = new
        .iter()
        .rposition(|m| role(m) == "assistant")
        .map(|i| i + 1)
        .unwrap_or(0);
    let lines: Vec<String> = new[..final_start].iter().map(|m| line(m, &conv)).collect();
    if !lines.is_empty() {
        out.push(lines.join("\n"));
    }
    let request = request_text(&new[final_start..], &conv);
    if !request.is_empty() {
        out.push(request);
    }
    out.join("\n\n")
}

/// The whole transcript in one user message (#001 T1's shape).
pub fn render_full(messages: &[Value], tools: &ClientTools) -> String {
    let (conv, final_start) = split(messages);
    let mut out = Vec::new();
    head_sections(&mut out, messages, tools);
    let history: Vec<String> = conv[..final_start].iter().map(|m| line(m, &conv)).collect();
    section(&mut out, "Conversation so far", &history.join("\n"));
    section(
        &mut out,
        "Final request",
        &request_text(&conv[final_start..], &conv),
    );
    out.join("\n\n")
}

/// The history before the final request, in exchanges: each starts at a user message (messages
/// before the first user message form an exchange of their own).
fn exchanges(history: &[Value]) -> Vec<std::ops::Range<usize>> {
    let mut starts: Vec<usize> = history
        .iter()
        .enumerate()
        .filter(|(_, m)| role(m) == "user")
        .map(|(i, _)| i)
        .collect();
    if starts.first() != Some(&0) && !history.is_empty() {
        starts.insert(0, 0);
    }
    starts
        .iter()
        .enumerate()
        .map(|(n, &s)| s..starts.get(n + 1).copied().unwrap_or(history.len()))
        .collect()
}

/// Whether `text` names `tool` as a whole word.
fn mentions(text: &str, tool: &str) -> bool {
    if tool.is_empty() {
        return false;
    }
    let is_word = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
    text.match_indices(tool).any(|(i, _)| {
        let before = text[..i].chars().next_back();
        let after = text[i + tool.len()..].chars().next();
        !before.is_some_and(is_word) && !after.is_some_and(is_word)
    })
}

/// The focused render keeping the last `k` exchanges of the history before the final request;
/// `None` when that would leave nothing out (it would be the full render).
pub fn render_focused(messages: &[Value], tools: &ClientTools, k: usize) -> Option<String> {
    focused_parts(messages, tools, k).map(|(text, _)| text)
}

/// [`render_focused`] and how many exchanges it left out.
fn focused_parts(messages: &[Value], tools: &ClientTools, k: usize) -> Option<(String, usize)> {
    let (conv, final_start) = split(messages);
    let history = &conv[..final_start];
    let ex = exchanges(history);
    if k >= ex.len() {
        return None;
    }
    let left_out = ex.len() - k;
    let kept_from = ex[left_out].start;
    let dropped = &history[..kept_from];
    let kept = &conv[kept_from..];

    // The first user message, if it was left out.
    let first_user = dropped.iter().find(|m| role(m) == "user");

    // Tool calls in the left-out part that the kept part still references: by `tool_call_id`, or
    // by naming the tool in its text (INFERRED rule for "still referenced").
    let kept_ids: Vec<&str> = kept
        .iter()
        .filter_map(|m| m.get("tool_call_id").and_then(Value::as_str))
        .collect();
    let kept_text: Vec<String> = kept.iter().map(content_text).collect();
    let mut referenced: Vec<String> = Vec::new();
    for m in dropped.iter().filter(|m| role(m) == "assistant") {
        for (id, name, args) in tool_calls(m) {
            let by_id = id.is_some_and(|i| kept_ids.contains(&i));
            let by_name = kept_text.iter().any(|t| mentions(t, name));
            if !(by_id || by_name) {
                continue;
            }
            referenced.push(format!(
                "Assistant: {}",
                calls_line("", &[(id, name, args.clone())])
            ));
            if !by_id {
                for result in dropped.iter().filter(|r| {
                    role(r) == "tool" && id.is_some() && r.get("tool_call_id").and_then(Value::as_str) == id
                }) {
                    referenced.push(line(result, &conv));
                }
            }
        }
    }

    let mut out = Vec::new();
    head_sections(&mut out, messages, tools);
    if let Some(first) = first_user {
        section(&mut out, "First request", &content_text(first));
    }
    section(
        &mut out,
        "Earlier tool calls still referenced",
        &referenced.join("\n"),
    );
    let mut lines = vec![format!(
        "({left_out} earlier exchange{} left out.)",
        if left_out == 1 { " was" } else { "s were" }
    )];
    lines.extend(history[kept_from..].iter().map(|m| line(m, &conv)));
    section(&mut out, "Conversation so far", &lines.join("\n"));
    section(
        &mut out,
        "Final request",
        &request_text(&conv[final_start..], &conv),
    );
    Some((out.join("\n\n"), left_out))
}

/// What a clean context gets, for an agent whose rebuild budget is `budget_tokens`.
///
/// The focused render keeps the last *K* exchanges, *K* = min([`KEEP_EXCHANGES`], the largest
/// that fits the budget), at least 1. The full render is used only when it fits the budget and
/// the focused one would save less than [`FULL_IF_SAVING_BELOW`] of its tokens.
pub fn rebuild(messages: &[Value], tools: &ClientTools, budget_tokens: usize) -> Rebuild {
    let full = render_full(messages, tools);
    let full_tokens = estimate_tokens(&full);

    let (conv, final_start) = split(messages);
    let n = exchanges(&conv[..final_start]).len();
    // K = min(KEEP_EXCHANGES, the largest that fits), at least 1. Keeping every exchange is the
    // full render itself.
    let mut focused = None;
    for k in (1..=KEEP_EXCHANGES.min(n)).rev() {
        let (text, left_out) = focused_parts(messages, tools, k).unwrap_or_else(|| (full.clone(), 0));
        if estimate_tokens(&text) <= budget_tokens || k == 1 {
            focused = Some((text, k, left_out));
            break;
        }
    }

    // Nothing could be left out (no earlier exchange, or all of them fit): the full render.
    let Some((text, kept_exchanges, left_out)) = focused.filter(|(_, _, left_out)| *left_out > 0) else {
        return Rebuild::Full(full);
    };
    let focused_tokens = estimate_tokens(&text);
    let saving = if full_tokens == 0 {
        0.0
    } else {
        full_tokens.saturating_sub(focused_tokens) as f64 / full_tokens as f64
    };
    if full_tokens <= budget_tokens && saving < FULL_IF_SAVING_BELOW {
        Rebuild::Full(full)
    } else {
        Rebuild::Focused {
            text,
            kept_exchanges,
            left_out,
        }
    }
}
