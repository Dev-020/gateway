//! Test-only port of the Zephium decoder from `zephium-bridge/test/contract.test.ts`.
//!
//! Mirrors Zephium's own SSE parser and chat chunk decoder rules:
//! - Finish reason is strictly required.
//! - Chunks with an `error` key fail immediately as a stream error.
//! - Limits: at most 64 tool calls, 2 MiB arguments, 2 MiB text.
//! - Comments starting with `:` are ignored unless starting with `: zephium`.

pub const MAX_TOOL_CALLS: usize = 64;
pub const MAX_TOOL_ARGUMENT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_TEXT_BYTES: usize = 2 * 1024 * 1024;

/// A parsed SSE frame consisting of an event name and data payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: String,
    pub data: String,
}

/// Ports Zephium's line and event framing logic (`SseFramerPort`).
#[derive(Default)]
pub struct SseFramerPort {
    line: String,
    event: String,
    data: String,
    has_data: bool,
    skip_lf: bool,
    trailer: Option<String>,
}

impl SseFramerPort {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, chunk: &str, out: &mut Vec<SseEvent>) {
        for ch in chunk.chars() {
            if self.skip_lf {
                self.skip_lf = false;
                if ch == '\n' {
                    continue;
                }
            }
            if ch == '\r' {
                self.line_end(out);
                self.skip_lf = true;
            } else if ch == '\n' {
                self.line_end(out);
            } else {
                self.line.push(ch);
            }
        }
    }

    pub fn finish(&mut self, out: &mut Vec<SseEvent>) {
        if !self.line.is_empty() {
            self.line_end(out);
        }
        self.dispatch(out);
    }

    #[allow(dead_code)]
    pub fn get_trailer(&self) -> Option<&str> {
        self.trailer.as_deref()
    }

    fn line_end(&mut self, out: &mut Vec<SseEvent>) {
        if self.line.is_empty() {
            self.dispatch(out);
            return;
        }

        let line = std::mem::take(&mut self.line);

        if let Some(comment) = line.strip_prefix(':') {
            if comment.trim_start().starts_with("zephium") {
                self.trailer = Some(line);
            }
            return;
        }

        let (field, value) = if let Some(colon_idx) = line.find(':') {
            let f = &line[..colon_idx];
            let mut v = &line[colon_idx + 1..];
            if let Some(stripped) = v.strip_prefix(' ') {
                v = stripped;
            }
            (f, v)
        } else {
            (line.as_str(), "")
        };

        if field == "event" {
            self.event = value.to_string();
        } else if field == "data" {
            if self.has_data {
                self.data.push('\n');
            }
            self.data.push_str(value);
            self.has_data = true;
        }
    }

    fn dispatch(&mut self, out: &mut Vec<SseEvent>) {
        if !self.has_data {
            self.event.clear();
            return;
        }
        out.push(SseEvent {
            event: std::mem::take(&mut self.event),
            data: std::mem::take(&mut self.data),
        });
        self.has_data = false;
    }
}

/// A decoded tool call accumulator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

/// Token usage parsed from the stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageResult {
    pub prompt_tokens: usize,
    pub completion_tokens: usize,
}

/// Result of decoding a complete SSE stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedResult {
    pub text: String,
    pub calls: Vec<DecodedCall>,
    pub finish: String,
    pub usage: UsageResult,
}

/// Decoder control flow status for each frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecoderFlow {
    Continue,
    Done,
}

/// Ports Zephium's chat completion chunk decoder (`ChatDecoderPort`).
#[derive(Default)]
pub struct ChatDecoderPort {
    text: String,
    calls: Vec<DecodedCall>,
    finish_reason: Option<String>,
    usage: UsageResult,
}

fn parse_hex_u32(bytes: &[u8]) -> Option<u32> {
    let s = std::str::from_utf8(bytes).ok()?;
    u32::from_str_radix(s, 16).ok()
}

fn check_surrogates(str_val: &str) -> Result<(), String> {
    let bytes = str_val.as_bytes();
    let mut i = 0;
    while i + 5 < bytes.len() {
        let is_unicode_escape = bytes[i] == b'\\' && bytes[i + 1] == b'u';
        let code_opt = if is_unicode_escape {
            parse_hex_u32(&bytes[i + 2..i + 6])
        } else {
            None
        };
        if let Some(code) = code_opt {
            if (0xD800..=0xDBFF).contains(&code) {
                let has_low_pair = i + 11 < bytes.len()
                    && bytes[i + 6] == b'\\'
                    && bytes[i + 7] == b'u'
                    && parse_hex_u32(&bytes[i + 8..i + 12])
                        .is_some_and(|low| (0xDC00..=0xDFFF).contains(&low));
                if !has_low_pair {
                    return Err("Protocol: lone surrogate in hex escape".to_string());
                }
            } else if (0xDC00..=0xDFFF).contains(&code) {
                return Err("Protocol: lone surrogate in hex escape".to_string());
            }
        }
        i += 1;
    }
    Ok(())
}

impl ChatDecoderPort {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn event(&mut self, frame: &SseEvent) -> Result<DecoderFlow, String> {
        if frame.data.trim() == "[DONE]" {
            return Ok(DecoderFlow::Done);
        }

        check_surrogates(&frame.data)?;

        let data: serde_json::Value =
            serde_json::from_str(&frame.data).map_err(|e| format!("Protocol: invalid JSON: {e}"))?;

        // Fail on ANY error key, even when it is null
        if let Some(err_val) = data.get("error") {
            let code = if let Some(obj) = err_val.as_object() {
                obj.get("code")
                    .or_else(|| obj.get("type"))
                    .or_else(|| obj.get("message"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown_error")
            } else {
                err_val.as_str().unwrap_or("unknown_error")
            };
            return Err(format!("StreamError: {code}"));
        }

        if let Some(usage_val) = data.get("usage").and_then(|u| u.as_object()) {
            if let Some(pt) = usage_val.get("prompt_tokens").and_then(|v| v.as_u64()) {
                self.usage.prompt_tokens = pt as usize;
            }
            if let Some(ct) = usage_val.get("completion_tokens").and_then(|v| v.as_u64()) {
                self.usage.completion_tokens = ct as usize;
            }
        }

        let choices = match data.get("choices").and_then(|c| c.as_array()) {
            Some(arr) if !arr.is_empty() => arr,
            _ => return Ok(DecoderFlow::Continue),
        };

        let choice = &choices[0];
        let delta = choice.get("delta");

        if let Some(content) = delta.and_then(|d| d.get("content")).and_then(|c| c.as_str()) {
            if self.text.len() + content.len() > MAX_TEXT_BYTES {
                return Err("Protocol: text exceeded limit".to_string());
            }
            self.text.push_str(content);
        }

        if let Some(tool_calls) = delta.and_then(|d| d.get("tool_calls")).and_then(|t| t.as_array()) {
            for call in tool_calls {
                // If index is non-negative integer use it, otherwise fall back on calls.len()
                let index = if let Some(idx) = call.get("index").and_then(|i| i.as_i64()) {
                    if idx >= 0 { idx as usize } else { self.calls.len() }
                } else if let Some(idx) = call.get("index").and_then(|i| i.as_u64()) {
                    idx as usize
                } else {
                    self.calls.len()
                };

                if index >= MAX_TOOL_CALLS {
                    return Err("Protocol: MAX_TOOL_CALLS exceeded".to_string());
                }

                while self.calls.len() <= index {
                    self.calls.push(DecodedCall {
                        id: String::new(),
                        name: String::new(),
                        arguments: String::new(),
                    });
                }

                let pending = &mut self.calls[index];
                if let Some(id) = call.get("id").and_then(|v| v.as_str()) {
                    pending.id = id.to_string();
                }
                if let Some(func) = call.get("function") {
                    if let Some(name) = func.get("name").and_then(|v| v.as_str()) {
                        pending.name.push_str(name);
                    }
                    if let Some(args) = func.get("arguments").and_then(|v| v.as_str()) {
                        if pending.arguments.len() + args.len() > MAX_TOOL_ARGUMENT_BYTES {
                            return Err("Protocol: MAX_TOOL_ARGUMENT_BYTES exceeded".to_string());
                        }
                        pending.arguments.push_str(args);
                    }
                }
            }
        }

        if let Some(reason) = choice.get("finish_reason").and_then(|r| r.as_str()) {
            self.finish_reason = Some(reason.to_string());
        }

        Ok(DecoderFlow::Continue)
    }

    pub fn finish(self) -> Result<DecodedResult, String> {
        let finish = self
            .finish_reason
            .ok_or_else(|| "Protocol: finish_reason is required".to_string())?;

        Ok(DecodedResult {
            text: self.text,
            calls: self.calls.into_iter().filter(|c| !c.name.is_empty()).collect(),
            finish,
            usage: self.usage,
        })
    }
}

/// Frame and decode a full SSE stream string into a DecodedResult.
pub fn decode_sse_stream(stream_text: &str) -> Result<DecodedResult, String> {
    let mut framer = SseFramerPort::new();
    let mut frames = Vec::new();
    framer.push(stream_text, &mut frames);
    framer.finish(&mut frames);

    let mut decoder = ChatDecoderPort::new();
    for frame in &frames {
        match decoder.event(frame)? {
            DecoderFlow::Done => break,
            DecoderFlow::Continue => {}
        }
    }
    decoder.finish()
}
