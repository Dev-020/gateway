//! SSE stream assembly into a `chat.completion`-shaped reply and 2 MB record size capping.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::api::sse::{SseFrameDecoder, current_epoch_seconds};
use crate::keying::sha256_hex;

use super::redact::{
    ANSWERED_BY_TOO_LONG, MAX_LABEL_BYTES, MODEL_TOO_LONG, push_bounded_str, redact_value, trim_partial_tail,
};
use super::{AttemptRecord, TrafficRecord, TrafficToolCall, TrafficUsage};

/// Hard ceiling on buffered text/reasoning/tool-argument bytes inside [`SseAssembler`]
/// so a huge stream cannot exhaust memory.
const MAX_ASSEMBLE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct AssembledToolCall {
    id: Option<String>,
    tool_type: Option<String>,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct AssembledChoice {
    role: Option<String>,
    content: String,
    has_content: bool,
    reasoning_content: String,
    has_reasoning: bool,
    tool_calls: BTreeMap<usize, AssembledToolCall>,
    finish_reason: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LastField {
    Content(usize),
    Reasoning(usize),
    ToolName(usize, usize),
    ToolArgs(usize, usize),
}

/// Incrementally assembles OpenAI-compatible SSE chunks into one `chat.completion`-shaped JSON object.
pub struct SseAssembler {
    decoder: SseFrameDecoder,
    id: Option<String>,
    created: Option<u64>,
    model: Option<String>,
    choices: BTreeMap<usize, AssembledChoice>,
    usage: Option<Value>,
    error: Option<Value>,
    saw_any_chunk: bool,
    saw_done: bool,
    accumulated_bytes: usize,
    max_bytes: usize,
    truncated: bool,
    last_field: Option<LastField>,
}

impl Default for SseAssembler {
    fn default() -> Self {
        Self::new()
    }
}

impl SseAssembler {
    pub fn new() -> Self {
        Self::with_max_bytes(MAX_ASSEMBLE_BYTES)
    }

    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            decoder: SseFrameDecoder::new(),
            id: None,
            created: None,
            model: None,
            choices: BTreeMap::new(),
            usage: None,
            error: None,
            saw_any_chunk: false,
            saw_done: false,
            accumulated_bytes: 0,
            max_bytes,
            truncated: false,
            last_field: None,
        }
    }

    /// Feed a raw SSE byte chunk as it is sent to the client.
    pub fn push_bytes(&mut self, bytes: &[u8]) {
        match self.decoder.push_bytes(bytes) {
            Ok(frames) => {
                for (_event, data) in frames {
                    self.process_frame(&data);
                }
            }
            Err(_) => {
                self.truncated = true;
            }
        }
    }

    /// Flush any trailing buffered SSE line at EOF.
    pub fn finish(&mut self) {
        match self.decoder.finish() {
            Ok(frames) => {
                for (_event, data) in frames {
                    self.process_frame(&data);
                }
            }
            Err(_) => {
                self.truncated = true;
            }
        }
    }

    pub fn truncated(&self) -> bool {
        self.truncated
    }

    pub fn saw_done(&self) -> bool {
        self.saw_done
    }

    pub fn take_error(&mut self) -> Option<Value> {
        self.error.take()
    }

    pub fn has_error(&self) -> bool {
        self.error.is_some()
    }

    fn field_mut(choices: &mut BTreeMap<usize, AssembledChoice>, field: LastField) -> Option<&mut String> {
        match field {
            LastField::Content(idx) => choices.get_mut(&idx).map(|c| &mut c.content),
            LastField::Reasoning(idx) => choices.get_mut(&idx).map(|c| &mut c.reasoning_content),
            LastField::ToolName(idx, tc_idx) => choices
                .get_mut(&idx)
                .and_then(|c| c.tool_calls.get_mut(&tc_idx))
                .map(|t| &mut t.name),
            LastField::ToolArgs(idx, tc_idx) => choices
                .get_mut(&idx)
                .and_then(|c| c.tool_calls.get_mut(&tc_idx))
                .map(|t| &mut t.arguments),
        }
    }

    fn push_field(&mut self, field: LastField, piece: &str) {
        if piece.is_empty() || self.truncated {
            return;
        }
        if self.accumulated_bytes >= self.max_bytes {
            if let Some(last) = self.last_field
                && let Some(buf) = Self::field_mut(&mut self.choices, last)
            {
                let old_len = buf.len();
                trim_partial_tail(buf);
                self.accumulated_bytes = self
                    .accumulated_bytes
                    .saturating_sub(old_len.saturating_sub(buf.len()));
            }
            self.truncated = true;
            return;
        }
        if let Some(dest) = Self::field_mut(&mut self.choices, field) {
            push_bounded_str(
                dest,
                piece,
                &mut self.accumulated_bytes,
                self.max_bytes,
                &mut self.truncated,
            );
            self.last_field = Some(field);
        }
    }

    fn process_frame(&mut self, raw_data: &str) {
        let data = raw_data.trim();
        if data.is_empty() {
            return;
        }
        if data == "[DONE]" {
            self.saw_done = true;
            return;
        }
        let Ok(val) = serde_json::from_str::<Value>(data) else {
            return;
        };
        if val.get("error").is_some() {
            self.error = Some(val);
            return;
        }
        self.saw_any_chunk = true;

        if self.id.is_none()
            && let Some(id) = val.get("id").and_then(Value::as_str).filter(|s| !s.is_empty())
        {
            self.id = Some(id.to_string());
        }
        if self.created.is_none()
            && let Some(created) = val.get("created").and_then(Value::as_u64)
        {
            self.created = Some(created);
        }
        if self.model.is_none()
            && let Some(model) = val.get("model").and_then(Value::as_str).filter(|s| !s.is_empty())
        {
            let capped = if model.len() > MAX_LABEL_BYTES {
                MODEL_TOO_LONG.to_string()
            } else {
                model.to_string()
            };
            self.model = Some(capped);
        }
        if let Some(usage) = val.get("usage").filter(|u| u.is_object()) {
            self.usage = Some(usage.clone());
        }

        let Some(choices) = val.get("choices").and_then(Value::as_array) else {
            return;
        };
        for choice in choices {
            let idx = choice
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0);
            let mut content_to_push: Option<String> = None;
            let mut reasoning_to_push: Option<String> = None;
            let mut tool_pushes: Vec<(LastField, String)> = Vec::new();
            {
                let entry = self.choices.entry(idx).or_default();

                if let Some(fr) = choice
                    .get("finish_reason")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry.finish_reason = Some(fr.to_string());
                }

                let Some(delta) = choice.get("delta").and_then(Value::as_object) else {
                    continue;
                };
                if let Some(role) = delta
                    .get("role")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry.role = Some(role.to_string());
                }
                if let Some(content) = delta.get("content").and_then(Value::as_str) {
                    if !content.is_empty() || !entry.has_content {
                        entry.has_content = true;
                    }
                    if !content.is_empty() {
                        content_to_push = Some(content.to_string());
                    }
                }
                if let Some(reasoning) = delta
                    .get("reasoning_content")
                    .or_else(|| delta.get("reasoning"))
                    .and_then(Value::as_str)
                    && !reasoning.is_empty()
                {
                    entry.has_reasoning = true;
                    reasoning_to_push = Some(reasoning.to_string());
                }
                if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    for tc in tool_calls {
                        let tc_idx = tc
                            .get("index")
                            .and_then(Value::as_u64)
                            .and_then(|n| usize::try_from(n).ok())
                            .unwrap_or(0);
                        if entry.tool_calls.len() >= 256 && !entry.tool_calls.contains_key(&tc_idx) {
                            self.truncated = true;
                            continue;
                        }
                        let tc_entry = entry.tool_calls.entry(tc_idx).or_default();
                        if let Some(id) = tc.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                            tc_entry.id = Some(id.to_string());
                        }
                        if let Some(t) = tc.get("type").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                            tc_entry.tool_type = Some(t.to_string());
                        }
                        if let Some(func) = tc.get("function").and_then(Value::as_object) {
                            if let Some(name) =
                                func.get("name").and_then(Value::as_str).filter(|s| !s.is_empty())
                            {
                                tool_pushes.push((LastField::ToolName(idx, tc_idx), name.to_string()));
                            }
                            if let Some(args) = func.get("arguments").and_then(Value::as_str)
                                && !args.is_empty()
                            {
                                tool_pushes.push((LastField::ToolArgs(idx, tc_idx), args.to_string()));
                            }
                        }
                    }
                }
            }
            if let Some(content) = content_to_push {
                self.push_field(LastField::Content(idx), &content);
            }
            if let Some(reasoning) = reasoning_to_push {
                self.push_field(LastField::Reasoning(idx), &reasoning);
            }
            for (field, piece) in tool_pushes {
                self.push_field(field, &piece);
            }
        }
    }

    /// Build the assembled `chat.completion`-shaped JSON object, or `None` if no chunks arrived.
    pub fn into_reply(self, fallback_id: &str, fallback_model: Option<&str>) -> Option<Value> {
        if !self.saw_any_chunk {
            return None;
        }
        let mut choices_out = Vec::with_capacity(self.choices.len());
        for (idx, choice) in self.choices {
            let mut msg = Map::new();
            msg.insert(
                "role".to_string(),
                Value::String(choice.role.unwrap_or_else(|| "assistant".to_string())),
            );
            if !choice.content.is_empty() || (choice.has_content && choice.tool_calls.is_empty()) {
                msg.insert("content".to_string(), Value::String(choice.content));
            }
            if choice.has_reasoning && !choice.reasoning_content.is_empty() {
                msg.insert(
                    "reasoning_content".to_string(),
                    Value::String(choice.reasoning_content),
                );
            }
            if !choice.tool_calls.is_empty() {
                let tcs: Vec<Value> = choice
                    .tool_calls
                    .into_iter()
                    .map(|(tc_idx, tc)| {
                        json!({
                            "id": tc.id.unwrap_or_else(|| format!("call_{tc_idx}")),
                            "type": tc.tool_type.unwrap_or_else(|| "function".to_string()),
                            "function": {
                                "name": tc.name,
                                "arguments": tc.arguments,
                            }
                        })
                    })
                    .collect();
                msg.insert("tool_calls".to_string(), Value::Array(tcs));
            }

            choices_out.push(json!({
                "index": idx,
                "message": Value::Object(msg),
                "finish_reason": choice.finish_reason,
            }));
        }

        let mut obj = Map::new();
        obj.insert(
            "id".to_string(),
            Value::String(self.id.unwrap_or_else(|| fallback_id.to_string())),
        );
        obj.insert("object".to_string(), Value::String("chat.completion".to_string()));
        obj.insert(
            "created".to_string(),
            Value::from(self.created.unwrap_or_else(current_epoch_seconds)),
        );
        obj.insert(
            "model".to_string(),
            Value::String(
                self.model
                    .or_else(|| fallback_model.map(str::to_string))
                    .unwrap_or_default(),
            ),
        );
        obj.insert("choices".to_string(), Value::Array(choices_out));
        if let Some(usage) = self.usage {
            obj.insert("usage".to_string(), usage);
        }
        Some(Value::Object(obj))
    }
}

/// Extract `usage`, `finish_reason`, and `tool_calls` (name + 16-hex SHA-256 of redacted arguments)
/// from an already-redacted `chat.completion`-shaped reply.
pub fn extract_reply_metadata(
    reply: &Value,
    secrets: &[String],
) -> (Option<TrafficUsage>, Option<String>, Vec<TrafficToolCall>) {
    let usage = reply.get("usage").and_then(|u| {
        let prompt = u
            .get("prompt_tokens")
            .or_else(|| u.get("input_tokens"))
            .and_then(Value::as_u64)?;
        let completion = u
            .get("completion_tokens")
            .or_else(|| u.get("output_tokens"))
            .and_then(Value::as_u64)?;
        let total = u
            .get("total_tokens")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| prompt.saturating_add(completion));
        Some(TrafficUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
        })
    });

    let choices = reply.get("choices").and_then(Value::as_array);
    let finish_reason = choices
        .and_then(|arr| arr.first())
        .and_then(|c| c.get("finish_reason"))
        .and_then(Value::as_str)
        .map(|fr| {
            if fr.len() > MAX_LABEL_BYTES {
                "(finish reason too long)".to_string()
            } else {
                fr.to_string()
            }
        });

    let mut tool_calls = Vec::new();
    if let Some(choices) = choices {
        for choice in choices {
            let Some(tcs) = choice
                .get("message")
                .and_then(|m| m.get("tool_calls"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for tc in tcs {
                let Some(func) = tc.get("function") else {
                    continue;
                };
                let raw_name = func.get("name").and_then(Value::as_str).unwrap_or_default();
                let name = if raw_name.len() > MAX_LABEL_BYTES {
                    "(tool name too long)".to_string()
                } else {
                    raw_name.to_string()
                };
                let mut args_val = func
                    .get("arguments")
                    .cloned()
                    .unwrap_or(Value::String(String::new()));
                redact_value(&mut args_val, secrets);
                let args_str = match args_val {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                let args_hash = sha256_hex(args_str.as_bytes())[..16].to_string();
                tool_calls.push(TrafficToolCall { name, args_hash });
            }
        }
    }

    (usage, finish_reason, tool_calls)
}

/// Ensure `serde_json::to_vec(&rec).len() + 1 <= max_bytes` (default 2 MB).
/// Marks `rec.truncated = true` and trims oversized bodies/metadata if needed.
pub fn cap_record_size(rec: &mut TrafficRecord, max_bytes: usize) {
    if let Some(ref m) = rec.model
        && m.len() > MAX_LABEL_BYTES
    {
        rec.model = Some(MODEL_TOO_LONG.to_string());
        rec.truncated = true;
    }
    if let Some(ref a) = rec.answered_by
        && a.len() > MAX_LABEL_BYTES
    {
        rec.answered_by = Some(ANSWERED_BY_TOO_LONG.to_string());
        rec.truncated = true;
    }

    let fits = |r: &TrafficRecord| {
        serde_json::to_vec(r)
            .map(|v| v.len().saturating_add(1) <= max_bytes)
            .unwrap_or(false)
    };
    if fits(rec) {
        return;
    }

    rec.truncated = true;
    let strip_non_body_overhead = |r: &mut TrafficRecord| {
        if !fits(r) {
            r.tool_calls.clear();
        }
        if !fits(r) {
            r.usage = None;
            r.finish_reason = None;
        }
        if !fits(r) {
            r.answered_by = None;
            r.model = None;
            r.conversation = None;
        }
    };

    let empty_clone = TrafficRecord {
        request: None,
        reply: None,
        error: None,
        ..rec.clone()
    };
    let overhead = serde_json::to_vec(&empty_clone)
        .map(|v| v.len().saturating_add(1))
        .unwrap_or(max_bytes);

    if overhead >= max_bytes {
        rec.request = None;
        rec.reply = None;
        rec.error = None;
        strip_non_body_overhead(rec);
        return;
    }

    let budget = max_bytes - overhead;
    let req_len = json_len(&rec.request);
    let rep_len = json_len(&rec.reply);
    let err_len = json_len(&rec.error);
    if req_len + rep_len + err_len > 0 {
        let (req_b, rep_b, err_b) = allocate_budgets(budget, req_len, rep_len, err_len);
        if req_len > req_b {
            rec.request = shrink_value(rec.request.take(), req_b);
        }
        if rep_len > rep_b {
            rec.reply = shrink_value(rec.reply.take(), rep_b);
        }
        if err_len > err_b {
            rec.error = shrink_value(rec.error.take(), err_b);
        }
    }

    while !fits(rec) {
        let mut shrank = false;
        if let Some(largest) = largest_field_mut(rec)
            && let Some(val) = largest.take()
        {
            let cur = serde_json::to_vec(&val).map(|v| v.len()).unwrap_or(0);
            if cur > 64 {
                *largest = shrink_value(Some(val), cur / 2);
                shrank = true;
            }
        }
        if !shrank {
            rec.request = None;
            rec.reply = None;
            rec.error = None;
            strip_non_body_overhead(rec);
            break;
        }
    }
}

/// Ensure `serde_json::to_vec(&rec).len() + 1 <= max_bytes` (default 512 KB).
/// Marks `rec.truncated = true` and trims oversized bodies/metadata if needed.
pub fn cap_attempt_record_size(rec: &mut AttemptRecord, max_bytes: usize) {
    if let Some(ref m) = rec.target.model
        && m.len() > MAX_LABEL_BYTES
    {
        rec.target.model = Some(MODEL_TOO_LONG.to_string());
        rec.truncated = true;
    }
    if rec.target.name.len() > MAX_LABEL_BYTES {
        rec.target.name = ANSWERED_BY_TOO_LONG.to_string();
        rec.truncated = true;
    }
    if let Some(ref fr) = rec.finish_reason
        && fr.len() > MAX_LABEL_BYTES
    {
        rec.finish_reason = Some("(finish reason too long)".to_string());
        rec.truncated = true;
    }
    if let Some(ref msg) = rec.message
        && msg.len() > MAX_LABEL_BYTES
    {
        let mut cut = MAX_LABEL_BYTES.saturating_sub("…".len());
        while cut > 0 && !msg.is_char_boundary(cut) {
            cut -= 1;
        }
        rec.message = Some(format!("{}…", &msg[..cut]));
        rec.truncated = true;
    }

    let fits = |r: &AttemptRecord| {
        serde_json::to_vec(r)
            .map(|v| v.len().saturating_add(1) <= max_bytes)
            .unwrap_or(false)
    };
    if fits(rec) {
        return;
    }

    rec.truncated = true;
    let strip_non_body_overhead = |r: &mut AttemptRecord| {
        if !fits(r) {
            r.usage = None;
            r.finish_reason = None;
        }
        if !fits(r) {
            r.message = None;
            r.took_over_by = None;
            r.target.model = None;
        }
    };

    let empty_clone = AttemptRecord {
        sent: None,
        received: None,
        ..rec.clone()
    };
    let overhead = serde_json::to_vec(&empty_clone)
        .map(|v| v.len().saturating_add(1))
        .unwrap_or(max_bytes);

    if overhead >= max_bytes {
        rec.sent = None;
        rec.received = None;
        strip_non_body_overhead(rec);
        return;
    }

    let budget = max_bytes - overhead;
    let sent_len = json_len(&rec.sent);
    let recv_len = json_len(&rec.received);
    if sent_len + recv_len > 0 {
        let (sent_b, recv_b, _) = allocate_budgets(budget, sent_len, recv_len, 0);
        if sent_len > sent_b {
            rec.sent = shrink_attempt_body(rec.sent.take(), sent_b, &["prompt", "repair_prompt", "body"]);
        }
        if recv_len > recv_b {
            rec.received = shrink_attempt_body(
                rec.received.take(),
                recv_b,
                &["text", "repair_text", "body", "error"],
            );
        }
    }

    while !fits(rec) {
        let sent_len = json_len(&rec.sent);
        let recv_len = json_len(&rec.received);
        let largest = if sent_len == 0 && recv_len == 0 {
            None
        } else if sent_len >= recv_len {
            Some(&mut rec.sent)
        } else {
            Some(&mut rec.received)
        };
        let mut shrank = false;
        if let Some(slot) = largest
            && let Some(val) = slot.take()
        {
            let cur = serde_json::to_vec(&val).map(|v| v.len()).unwrap_or(0);
            if cur > 64 {
                *slot = shrink_value(Some(val), cur / 2);
                shrank = true;
            }
        }
        if !shrank {
            rec.sent = None;
            rec.received = None;
            strip_non_body_overhead(rec);
            break;
        }
    }
}

/// Shrink large string fields inside an attempt `sent`/`received` object first so structured
/// metadata (`agent`, `system_prompt`, `tool_activity`, etc.) survives truncation when possible.
fn shrink_attempt_body(val: Option<Value>, max_json_bytes: usize, text_keys: &[&str]) -> Option<Value> {
    let mut val = val?;
    if serde_json::to_vec(&val).is_ok_and(|b| b.len() <= max_json_bytes) {
        return Some(val);
    }
    if let Value::Object(ref mut map) = val {
        for &key in text_keys {
            let current_len = serde_json::to_vec(&Value::Object(map.clone()))
                .map(|b| b.len())
                .unwrap_or(usize::MAX);
            if current_len <= max_json_bytes {
                return Some(val);
            }
            if let Some(field_val) = map.get(key).cloned() {
                let field_len = serde_json::to_vec(&field_val).map(|b| b.len()).unwrap_or(0);
                let excess = current_len.saturating_sub(max_json_bytes);
                if field_len > excess + 32 {
                    let target_field_budget = field_len - excess;
                    if let Some(shrunk) = shrink_value(Some(field_val), target_field_budget) {
                        map.insert(key.to_string(), shrunk);
                    }
                } else {
                    map.insert(key.to_string(), Value::String("… [truncated]".to_string()));
                }
            }
        }
    }
    shrink_value(Some(val), max_json_bytes)
}

fn json_len(v: &Option<Value>) -> usize {
    v.as_ref()
        .and_then(|val| serde_json::to_vec(val).ok())
        .map_or(0, |b| b.len())
}

fn allocate_budgets(budget: usize, a: usize, b: usize, c: usize) -> (usize, usize, usize) {
    let sizes = [a, b, c];
    let mut budgets = [0usize; 3];
    let mut rem = budget;
    let mut active = [a > 0, b > 0, c > 0];

    // Iteratively satisfy any fields smaller than an equal share first.
    loop {
        let count = active.iter().filter(|&&x| x).count();
        if count == 0 {
            break;
        }
        let share = rem / count;
        let mut settled_any = false;
        for i in 0..3 {
            if active[i] && sizes[i] <= share {
                budgets[i] = sizes[i];
                rem = rem.saturating_sub(sizes[i]);
                active[i] = false;
                settled_any = true;
            }
        }
        if !settled_any {
            for i in 0..3 {
                if active[i] {
                    budgets[i] = share;
                }
            }
            break;
        }
    }
    (budgets[0], budgets[1], budgets[2])
}

fn shrink_value(val: Option<Value>, max_json_bytes: usize) -> Option<Value> {
    let val = val?;
    let serialized = serde_json::to_string(&val).unwrap_or_default();
    if serialized.len() <= max_json_bytes {
        return Some(val);
    }
    const SUFFIX: &str = "… [truncated]";
    if max_json_bytes <= SUFFIX.len() + 16 {
        return Some(Value::String(SUFFIX.to_string()));
    }
    // Account for JSON quotes and potential escaping (\n, \", etc.) conservatively.
    let target_raw = (max_json_bytes - SUFFIX.len() - 4) / 2;
    let mut cut = target_raw.min(serialized.len());
    while cut > 0 && !serialized.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = format!("{}{SUFFIX}", &serialized[..cut]);
    while serde_json::to_string(&out).map_or(usize::MAX, |s| s.len()) > max_json_bytes {
        if out.len() <= SUFFIX.len() + 8 {
            return Some(Value::String(SUFFIX.to_string()));
        }
        let next = (cut / 2).min(cut.saturating_sub(1));
        cut = next;
        while cut > 0 && !serialized.is_char_boundary(cut) {
            cut -= 1;
        }
        out = format!("{}{SUFFIX}", &serialized[..cut]);
    }
    Some(Value::String(out))
}

fn largest_field_mut(rec: &mut TrafficRecord) -> Option<&mut Option<Value>> {
    let req = json_len(&rec.request);
    let rep = json_len(&rec.reply);
    let err = json_len(&rec.error);
    let max = req.max(rep).max(err);
    if max == 0 {
        return None;
    }
    if req == max {
        Some(&mut rec.request)
    } else if rep == max {
        Some(&mut rec.reply)
    } else {
        Some(&mut rec.error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_record_size_respects_limit_and_sets_truncated() {
        let mut rec = TrafficRecord {
            id: "req_1".to_string(),
            ts: "2026-12-17T00:00:00.000Z".to_string(),
            profile: "test".to_string(),
            conversation: Some("0123456789abcdef".to_string()),
            model: Some("orion".to_string()),
            answered_by: Some("agent/fake".to_string()),
            status: "ok".to_string(),
            http_status: Some(200),
            duration_ms: 12,
            stream: false,
            usage: None,
            finish_reason: Some("stop".to_string()),
            tool_calls: Vec::new(),
            request: Some(json!({"messages": [{"role": "user", "content": "x".repeat(5000)}]})),
            reply: Some(json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]})),
            error: None,
            truncated: false,
        };
        cap_record_size(&mut rec, 1024);
        assert!(rec.truncated);
        let line = serde_json::to_vec(&rec).unwrap();
        assert!(line.len() < 1024, "len={}", line.len());
        assert!(rec.reply.is_some(), "small reply preserved");
    }

    #[test]
    fn cap_record_size_caps_oversize_labels_and_never_exceeds_limit() {
        let mut rec = TrafficRecord {
            id: "tr_0123456789abcdef01234567".to_string(),
            ts: "2026-12-17T00:00:00.000Z".to_string(),
            profile: "test".to_string(),
            conversation: Some("0123456789abcdef".to_string()),
            model: Some("m".repeat(3 * 1024 * 1024)),
            answered_by: Some("a".repeat(3 * 1024 * 1024)),
            status: "ok".to_string(),
            http_status: Some(200),
            duration_ms: 12,
            stream: false,
            usage: Some(TrafficUsage {
                prompt_tokens: 1,
                completion_tokens: 1,
                total_tokens: 2,
            }),
            finish_reason: Some("f".repeat(10_000)),
            tool_calls: (0..64)
                .map(|i| TrafficToolCall {
                    name: format!("tool_{i}_{}", "n".repeat(200)),
                    args_hash: "0123456789abcdef".to_string(),
                })
                .collect(),
            request: Some(json!({"messages": [{"role": "user", "content": "x".repeat(5000)}]})),
            reply: Some(json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]})),
            error: None,
            truncated: false,
        };
        cap_record_size(&mut rec, 1024);
        assert!(rec.truncated);
        let line_len = serde_json::to_vec(&rec).unwrap().len() + 1;
        assert!(line_len <= 1024, "line_len={line_len}");
    }

    #[test]
    fn cap_attempt_record_size_preserves_metadata_and_respects_512kb() {
        use crate::traffic::{AttemptTarget, MAX_ATTEMPT_RECORD_BYTES};

        let mut att = AttemptRecord {
            kind: "attempt".to_string(),
            id: "at_0123456789abcdef01234567".to_string(),
            parent: Some("tr_0123456789abcdef01234567".to_string()),
            ts: "2026-12-18T00:00:00.000Z".to_string(),
            n: 1,
            target: AttemptTarget {
                tier: "agent".to_string(),
                name: "claude".to_string(),
                model: Some("m".repeat(500)),
            },
            status: "ok".to_string(),
            failure: None,
            message: Some("x".repeat(400)),
            took_over_by: None,
            first_byte_ms: Some(5),
            duration_ms: 25,
            sent: Some(json!({
                "agent": "claude",
                "is_delta": false,
                "system_prompt": "[system prompt, 10 bytes, sha256 01234567]",
                "prompt": "p".repeat(600 * 1024),
            })),
            received: Some(json!({
                "text": "r".repeat(600 * 1024),
                "tool_activity": ["Read"],
            })),
            usage: Some(TrafficUsage {
                prompt_tokens: 10,
                completion_tokens: 20,
                total_tokens: 30,
            }),
            finish_reason: Some("stop".to_string()),
            truncated: false,
            refusal_line: false,
            effort: None,
            effort_from: None,
            effort_asked: None,
            effort_in_id: None,
        };
        cap_attempt_record_size(&mut att, MAX_ATTEMPT_RECORD_BYTES);
        assert!(att.truncated);
        assert_eq!(att.target.model.as_deref(), Some(MODEL_TOO_LONG));
        assert!(att.message.as_ref().unwrap().len() <= MAX_LABEL_BYTES);
        let serialized = serde_json::to_vec(&att).unwrap();
        assert!(
            serialized.len() < MAX_ATTEMPT_RECORD_BYTES,
            "len={}",
            serialized.len()
        );
        assert_eq!(att.sent.as_ref().unwrap()["agent"], "claude");
        assert_eq!(att.received.as_ref().unwrap()["tool_activity"][0], "Read");
    }

    #[test]
    fn sse_assembler_handles_oversized_sse_line_by_marking_truncated() {
        let mut asm = SseAssembler::new();
        let huge = vec![b'x'; crate::api::sse::MAX_SSE_LINE_BYTES + 128];
        asm.push_bytes(&huge);
        asm.finish();
        assert!(asm.truncated());
        assert!(asm.into_reply("mock", None).is_none());
    }

    #[test]
    fn sse_assembler_exact_fit_boundary_trims_partial_secret_and_long_jwt() {
        let half_a = "canary-exact-";
        let half_b = "secret-0123456789abcdef";
        let max_bytes = 2048usize;
        let prefix = "hello ";
        let pad = "R".repeat(max_bytes - prefix.len() - half_a.len());

        // Overflow arrives on a DIFFERENT field (`reasoning_content`) after `content` hit exact cap.
        let mut asm = SseAssembler::with_max_bytes(max_bytes);
        let frames = format!(
            "data: {{\"id\":\"s1\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"reasoning_content\":\"{pad}\"}}}}]}}\n\n\
             data: {{\"id\":\"s1\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{prefix}{half_a}\"}}}}]}}\n\n\
             data: {{\"id\":\"s1\",\"choices\":[{{\"index\":0,\"delta\":{{\"reasoning_content\":\"{half_b}\"}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n"
        );
        asm.push_bytes(frames.as_bytes());
        asm.finish();
        assert!(asm.truncated());
        let reply = asm.into_reply("s1", Some("m")).unwrap();
        let s = reply.to_string();
        assert!(
            !s.contains(half_a),
            "half-cut secret survived exact-fit cross-field overflow: {s}"
        );

        // Compact JSON with >512B JWT straddling 512 KB cap.
        let header = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9";
        let payload = format!("eyJzdWIiOiIxMjM0NSIsInBhZCI6Ig{}", "A".repeat(700));
        let jwt = format!("{header}.{payload}.{}", "S".repeat(200));
        let json_prefix = format!("{{\"ok\":\"{}\",\"jwt\":\"", "x".repeat(512 * 1024 - 720));
        let full = format!("{json_prefix}{jwt}\"}}");
        let mut asm2 = SseAssembler::with_max_bytes(512 * 1024);
        let sse = format!(
            "data: {{\"id\":\"j1\",\"choices\":[{{\"index\":0,\"delta\":{{\"role\":\"assistant\",\"content\":{}}},\"finish_reason\":\"stop\"}}]}}\n\ndata: [DONE]\n\n",
            serde_json::to_string(&full).unwrap()
        );
        asm2.push_bytes(sse.as_bytes());
        asm2.finish();
        assert!(asm2.truncated());
        let mut rep2 = asm2.into_reply("j1", Some("m")).unwrap();
        redact_value(&mut rep2, &[]);
        assert!(!rep2.to_string().contains(header), "partial long JWT survived");
    }
}
