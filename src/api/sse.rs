//! Server-Sent Events (SSE) formatting for streaming chat completions.
//!
//! Port of zephium-bridge `src/sse.ts`.
//! Invariants:
//! - Never splits UTF-8 characters across chunk boundaries.
//! - finish_reason chunk is always emitted before [DONE].
//! - No keepalive comment starts with "zephium".
//! - Limits (64 tool calls, 2 MiB arguments, 2 MiB text) emit an error chunk then [DONE].

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::api::types::{
    ChatCompletionChunk, ChunkChoice, ChunkDelta, ChunkFunctionCall, ChunkToolCall, Usage,
};

pub const CHUNK_SIZE_BYTES: usize = 4096;
pub const DEFAULT_KEEPALIVE_INTERVAL_SECS: u64 = 20;
pub const KEEPALIVE_COMMENT: &str = ": keepalive\n\n";

pub const MAX_TOOL_CALLS: usize = 64;
pub const MAX_TOOL_ARGUMENT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_TEXT_BYTES: usize = 2 * 1024 * 1024;

/// Input tool call definition for generating SSE stream chunks.
#[derive(Debug, Clone, Default)]
pub struct ToolCallInput {
    pub index: Option<usize>,
    pub id: Option<String>,
    pub name: String,
    pub arguments: serde_json::Value,
}

/// Payload parameters for generating answer events.
#[derive(Debug, Clone, Default)]
pub struct SseAnswerPayload {
    pub model: Option<String>,
    pub id: Option<String>,
    pub created: Option<u64>,
    pub text: Option<String>,
    pub tool_calls: Option<Vec<ToolCallInput>>,
    pub prompt_tokens: Option<usize>,
    pub completion_tokens: Option<usize>,
}

/// Format raw text as an SSE data frame (`data: <text>\n\n`).
pub fn format_sse_data_str(data: &str) -> String {
    format!("data: {data}\n\n")
}

/// Format any serializable data as an SSE JSON data frame (`data: <json>\n\n`).
pub fn format_sse_data<T: Serialize>(data: &T) -> String {
    format!("data: {}\n\n", serde_json::to_string(data).unwrap_or_default())
}

/// Format an error chunk matching the bridge specification.
pub fn format_sse_error(code: &str, message: &str) -> String {
    let payload = serde_json::json!({
        "error": {
            "code": code,
            "message": message,
        }
    });
    format_sse_data(&payload)
}

/// Format timeout error events (`error` chunk followed by `[DONE]`).
pub fn format_timeout_error_events() -> String {
    let mut out = format_sse_error("timeout", "agent did not answer");
    out.push_str("data: [DONE]\n\n");
    out
}

/// Estimate tokens from character count: ceil(chars / 4), with a minimum of 1.
pub fn estimate_tokens(char_count: usize) -> usize {
    char_count.div_ceil(4).max(1)
}

/// Split text into chunks of at most `max_bytes` UTF-8 bytes, never splitting unicode scalar values.
pub fn chunk_text(text: &str, max_bytes: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }

    let mut chunks = Vec::new();
    let mut current_chunk = String::new();
    let mut current_bytes = 0;

    for ch in text.chars() {
        let ch_len = ch.len_utf8();
        if current_bytes + ch_len > max_bytes && !current_chunk.is_empty() {
            chunks.push(current_chunk);
            current_chunk = String::new();
            current_bytes = 0;
        }
        current_chunk.push(ch);
        current_bytes += ch_len;
    }

    if !current_chunk.is_empty() {
        chunks.push(current_chunk);
    }

    chunks
}

pub fn current_epoch_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn generate_random_chunk_id() -> String {
    let rand_num: u64 = rand::random();
    format!("chatcmpl-{:x}", rand_num)
}

/// Calculate total completion characters from text and tool call definitions.
pub fn calculate_completion_chars(text: &str, tool_calls: &[ToolCallInput]) -> usize {
    let mut comp_chars = text.len();
    for call in tool_calls {
        let args_len = match &call.arguments {
            serde_json::Value::String(s) => s.len(),
            other => other.to_string().len(),
        };
        comp_chars += call.name.len() + args_len;
    }
    comp_chars
}

/// Generates all SSE events for a completed turn answer according to the OpenAI chat completions SSE spec.
pub fn generate_answer_events(payload: SseAnswerPayload) -> Vec<String> {
    let text = payload.text.unwrap_or_default();
    let tool_calls = payload.tool_calls.unwrap_or_default();

    // Limit checks: text <= 2 MiB, tool_calls <= 64, arguments <= 2 MiB
    if text.len() > MAX_TEXT_BYTES {
        return vec![
            format_sse_error("text_too_large", "text exceeded limit"),
            "data: [DONE]\n\n".to_string(),
        ];
    }

    if tool_calls.len() > MAX_TOOL_CALLS {
        return vec![
            format_sse_error("too_many_tool_calls", "MAX_TOOL_CALLS exceeded"),
            "data: [DONE]\n\n".to_string(),
        ];
    }

    let mut total_argument_bytes = 0;
    for (i, call) in tool_calls.iter().enumerate() {
        let call_index = call.index.unwrap_or(i);
        if call_index >= MAX_TOOL_CALLS {
            return vec![
                format_sse_error("too_many_tool_calls", "tool call index exceeds MAX_TOOL_CALLS"),
                "data: [DONE]\n\n".to_string(),
            ];
        }
        let args_str = match &call.arguments {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        total_argument_bytes += args_str.len();
    }

    if total_argument_bytes > MAX_TOOL_ARGUMENT_BYTES {
        return vec![
            format_sse_error("arguments_too_large", "MAX_TOOL_ARGUMENT_BYTES exceeded"),
            "data: [DONE]\n\n".to_string(),
        ];
    }

    let mut events = Vec::new();
    let id = payload.id.unwrap_or_else(generate_random_chunk_id);
    let model = payload.model.unwrap_or_else(|| "claude-code-bridge".to_string());
    let created = payload.created.unwrap_or_else(current_epoch_seconds);

    // 1. Role chunk: assistant
    let role_chunk = ChatCompletionChunk {
        id: id.clone(),
        object: "chat.completion.chunk".to_string(),
        created,
        model: model.clone(),
        choices: vec![ChunkChoice {
            index: 0,
            delta: ChunkDelta {
                role: Some("assistant".to_string()),
                content: Some(String::new()),
                ..Default::default()
            },
            finish_reason: None,
        }],
        usage: None,
    };
    events.push(format_sse_data(&role_chunk));

    // 2. Content deltas chunked to <= 4096 bytes
    if !text.is_empty() {
        let pieces = chunk_text(&text, CHUNK_SIZE_BYTES);
        for piece in pieces {
            let content_chunk = ChatCompletionChunk {
                id: id.clone(),
                object: "chat.completion.chunk".to_string(),
                created,
                model: model.clone(),
                choices: vec![ChunkChoice {
                    index: 0,
                    delta: ChunkDelta {
                        content: Some(piece),
                        ..Default::default()
                    },
                    finish_reason: None,
                }],
                usage: None,
            };
            events.push(format_sse_data(&content_chunk));
        }
    }

    // 3. Tool calls deltas
    if !tool_calls.is_empty() {
        for (i, call) in tool_calls.iter().enumerate() {
            let call_index = call.index.unwrap_or(i);
            let call_id = call.id.clone().unwrap_or_else(|| format!("call_{call_index}"));
            let args_string = match &call.arguments {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };

            let arg_pieces = chunk_text(&args_string, CHUNK_SIZE_BYTES);
            if arg_pieces.len() <= 1 {
                let first_arg = arg_pieces.first().cloned().unwrap_or_default();
                let tool_chunk = ChatCompletionChunk {
                    id: id.clone(),
                    object: "chat.completion.chunk".to_string(),
                    created,
                    model: model.clone(),
                    choices: vec![ChunkChoice {
                        index: 0,
                        delta: ChunkDelta {
                            tool_calls: Some(vec![ChunkToolCall {
                                index: call_index,
                                id: Some(call_id),
                                tool_type: Some("function".to_string()),
                                function: Some(ChunkFunctionCall {
                                    name: Some(call.name.clone()),
                                    arguments: Some(first_arg),
                                }),
                            }]),
                            ..Default::default()
                        },
                        finish_reason: None,
                    }],
                    usage: None,
                };
                events.push(format_sse_data(&tool_chunk));
            } else {
                // Emit initial chunk with id and function name
                let first_chunk = ChatCompletionChunk {
                    id: id.clone(),
                    object: "chat.completion.chunk".to_string(),
                    created,
                    model: model.clone(),
                    choices: vec![ChunkChoice {
                        index: 0,
                        delta: ChunkDelta {
                            tool_calls: Some(vec![ChunkToolCall {
                                index: call_index,
                                id: Some(call_id),
                                tool_type: Some("function".to_string()),
                                function: Some(ChunkFunctionCall {
                                    name: Some(call.name.clone()),
                                    arguments: Some(arg_pieces[0].clone()),
                                }),
                            }]),
                            ..Default::default()
                        },
                        finish_reason: None,
                    }],
                    usage: None,
                };
                events.push(format_sse_data(&first_chunk));

                // Emit remaining argument continuation chunks
                for piece in &arg_pieces[1..] {
                    let cont_chunk = ChatCompletionChunk {
                        id: id.clone(),
                        object: "chat.completion.chunk".to_string(),
                        created,
                        model: model.clone(),
                        choices: vec![ChunkChoice {
                            index: 0,
                            delta: ChunkDelta {
                                tool_calls: Some(vec![ChunkToolCall {
                                    index: call_index,
                                    id: None,
                                    tool_type: None,
                                    function: Some(ChunkFunctionCall {
                                        name: None,
                                        arguments: Some(piece.clone()),
                                    }),
                                }]),
                                ..Default::default()
                            },
                            finish_reason: None,
                        }],
                        usage: None,
                    };
                    events.push(format_sse_data(&cont_chunk));
                }
            }
        }
    }

    // 4. Finish reason chunk
    let finish_reason = if tool_calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };

    let finish_chunk = ChatCompletionChunk {
        id: id.clone(),
        object: "chat.completion.chunk".to_string(),
        created,
        model: model.clone(),
        choices: vec![ChunkChoice {
            index: 0,
            delta: ChunkDelta::default(),
            finish_reason: Some(finish_reason.to_string()),
        }],
        usage: None,
    };
    events.push(format_sse_data(&finish_chunk));

    // 5. Usage chunk
    let prompt_tokens = payload.prompt_tokens.unwrap_or(1);
    let completion_chars = calculate_completion_chars(&text, &tool_calls);
    let completion_tokens = payload
        .completion_tokens
        .unwrap_or_else(|| estimate_tokens(completion_chars));

    let usage_chunk = ChatCompletionChunk {
        id,
        object: "chat.completion.chunk".to_string(),
        created,
        model,
        choices: Vec::new(),
        usage: Some(Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens + completion_tokens,
        }),
    };
    events.push(format_sse_data(&usage_chunk));

    // 6. Final [DONE] chunk
    events.push("data: [DONE]\n\n".to_string());

    events
}

/// Maximum bytes allowed for a single SSE line before `\n` (4 MiB, matching the 2 MiB text/arg caps plus JSON framing).
pub const MAX_SSE_LINE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum total bytes allowed for a single SSE event across its `event` and `data` lines (4 MiB).
pub const MAX_SSE_EVENT_BYTES: usize = 4 * 1024 * 1024;

/// Terminal error returned by [`SseFrameDecoder`] when a line or event exceeds its size cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SseDecodeError {
    #[error("SSE line exceeded {limit} byte limit")]
    LineTooLarge { limit: usize },
    #[error("SSE event exceeded {limit} byte limit")]
    EventTooLarge { limit: usize },
}

/// Incremental SSE event framer that splits raw byte/line chunks into `(event, data)` pairs.
#[derive(Debug, Clone)]
pub struct SseFrameDecoder {
    buf: Vec<u8>,
    event: Option<String>,
    data_lines: Vec<String>,
    event_bytes: usize,
    max_line_bytes: usize,
    max_event_bytes: usize,
    error: Option<SseDecodeError>,
}

impl Default for SseFrameDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl SseFrameDecoder {
    pub fn new() -> Self {
        Self::with_limits(MAX_SSE_LINE_BYTES, MAX_SSE_EVENT_BYTES)
    }

    pub fn with_limits(max_line_bytes: usize, max_event_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            event: None,
            data_lines: Vec::new(),
            event_bytes: 0,
            max_line_bytes,
            max_event_bytes,
            error: None,
        }
    }

    fn fail(&mut self, err: SseDecodeError) -> SseDecodeError {
        self.buf.clear();
        self.buf.shrink_to_fit();
        self.event = None;
        self.data_lines.clear();
        self.event_bytes = 0;
        self.error = Some(err);
        err
    }

    /// Push raw bytes from an HTTP chunk and return all completed `(event, data)` frames.
    ///
    /// Returns a terminal [`SseDecodeError`] if any line or event exceeds its size limit.
    pub fn push_bytes(&mut self, bytes: &[u8]) -> Result<Vec<(Option<String>, String)>, SseDecodeError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        let mut rest = bytes;
        let mut frames = Vec::new();
        while let Some(pos) = rest.iter().position(|&b| b == b'\n') {
            let segment = &rest[..pos];
            let raw_len = self.buf.len().saturating_add(segment.len());
            let effective_len =
                if segment.ends_with(b"\r") || (segment.is_empty() && self.buf.ends_with(b"\r")) {
                    raw_len.saturating_sub(1)
                } else {
                    raw_len
                };
            if effective_len > self.max_line_bytes {
                return Err(self.fail(SseDecodeError::LineTooLarge {
                    limit: self.max_line_bytes,
                }));
            }
            self.buf.extend_from_slice(segment);
            let mut line_bytes = std::mem::take(&mut self.buf);
            if line_bytes.ends_with(b"\r") {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(frame) = self.process_line(&line)? {
                frames.push(frame);
            }
            rest = &rest[pos + 1..];
        }
        if !rest.is_empty() {
            let raw_len = self.buf.len().saturating_add(rest.len());
            let effective_len = if rest.ends_with(b"\r") {
                raw_len.saturating_sub(1)
            } else {
                raw_len
            };
            if effective_len > self.max_line_bytes {
                return Err(self.fail(SseDecodeError::LineTooLarge {
                    limit: self.max_line_bytes,
                }));
            }
            self.buf.extend_from_slice(rest);
        }
        Ok(frames)
    }

    /// Flush any trailing buffered line at EOF.
    pub fn finish(&mut self) -> Result<Vec<(Option<String>, String)>, SseDecodeError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        let mut frames = Vec::new();
        if !self.buf.is_empty() {
            let mut line_bytes = std::mem::take(&mut self.buf);
            if line_bytes.ends_with(b"\r") {
                line_bytes.pop();
            }
            if line_bytes.len() > self.max_line_bytes {
                return Err(self.fail(SseDecodeError::LineTooLarge {
                    limit: self.max_line_bytes,
                }));
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(frame) = self.process_line(&line)? {
                frames.push(frame);
            }
        }
        if let Some(frame) = self.dispatch_event() {
            frames.push(frame);
        }
        Ok(frames)
    }

    fn process_line(&mut self, line: &str) -> Result<Option<(Option<String>, String)>, SseDecodeError> {
        if line.is_empty() {
            return Ok(self.dispatch_event());
        }
        if line.starts_with(':') {
            return Ok(None);
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "event" => {
                let prev_len = self.event.as_ref().map_or(0, String::len);
                let next_bytes = self
                    .event_bytes
                    .saturating_sub(prev_len)
                    .saturating_add(value.len());
                if next_bytes > self.max_event_bytes {
                    return Err(self.fail(SseDecodeError::EventTooLarge {
                        limit: self.max_event_bytes,
                    }));
                }
                self.event_bytes = next_bytes;
                self.event = Some(value.to_string());
            }
            "data" => {
                let sep = usize::from(!self.data_lines.is_empty());
                let next_bytes = self.event_bytes.saturating_add(sep + value.len());
                if next_bytes > self.max_event_bytes {
                    return Err(self.fail(SseDecodeError::EventTooLarge {
                        limit: self.max_event_bytes,
                    }));
                }
                self.event_bytes = next_bytes;
                self.data_lines.push(value.to_string());
            }
            _ => {}
        }
        Ok(None)
    }

    fn dispatch_event(&mut self) -> Option<(Option<String>, String)> {
        let event = self.event.take();
        self.event_bytes = 0;
        if self.data_lines.is_empty() {
            return None;
        }
        let data = std::mem::take(&mut self.data_lines).join("\n");
        Some((event, data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_decoder_rejects_oversized_line_without_newlines_as_terminal_error() {
        let mut dec = SseFrameDecoder::new();
        let half = vec![b'a'; 2 * 1024 * 1024 + 512 * 1024];
        assert_eq!(dec.push_bytes(&half), Ok(Vec::new()));
        // Pushing past 4 MiB without a newline fails immediately and stays failed.
        assert_eq!(
            dec.push_bytes(&half),
            Err(SseDecodeError::LineTooLarge {
                limit: MAX_SSE_LINE_BYTES
            })
        );
        assert_eq!(
            dec.push_bytes(b"data: ok\n\n"),
            Err(SseDecodeError::LineTooLarge {
                limit: MAX_SSE_LINE_BYTES
            })
        );
        assert_eq!(
            dec.finish(),
            Err(SseDecodeError::LineTooLarge {
                limit: MAX_SSE_LINE_BYTES
            })
        );
    }

    #[test]
    fn sse_decoder_rejects_oversized_multiline_event_and_allows_normal_lines_up_to_limit() {
        let mut ok_dec = SseFrameDecoder::with_limits(16, 32);
        assert_eq!(
            ok_dec.push_bytes(b"data: 1234567890\r\n\r\n"),
            Ok(vec![(None, "1234567890".to_string())])
        );
        assert_eq!(ok_dec.finish(), Ok(Vec::new()));

        let mut ev_dec = SseFrameDecoder::with_limits(64, 16);
        assert_eq!(ev_dec.push_bytes(b"data: 12345678\n"), Ok(Vec::new()));
        assert_eq!(
            ev_dec.push_bytes(b"data: 12345678\n\n"),
            Err(SseDecodeError::EventTooLarge { limit: 16 })
        );
        assert_eq!(ev_dec.finish(), Err(SseDecodeError::EventTooLarge { limit: 16 }));
    }
}
