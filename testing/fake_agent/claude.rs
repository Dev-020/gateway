//! The fake agent's Claude mode (`--protocol claude`, or `-p --input-format stream-json` as the
//! Claude adapter launches it): stream-json over stdio, speaking as a probe recorded real Claude
//! Code speaking.
//!
//! It records into its profile folder (`$CLAUDE_CONFIG_DIR`, or `$GATEWAY_PID_DIR`):
//! - `fake_agent.pid`, `args.json`, `cwd.txt` (its process cwd), `env.json` (every variable it
//!   sees);
//! - `claude_received.ndjson`: every line the client sent, verbatim, one per line.
//!
//! `system/init` comes on the first input, like real Claude. Text is sent as `stream_event`
//! `content_block_delta`s and then again in an `assistant` message; the turn ends with `result`
//! (`usage` included). Directives, anywhere in the user message's text blocks:
//! - plain text: `echo: <text>`;
//! - `#tool <name>`: an `assistant` message with a `tool_use` block naming `<name>`, first;
//! - `#ask <tool> <path-or-url-or-query>`: a `can_use_tool` request (a URL goes in `input.url`,
//!   `WebSearch` takes `input.query`, `Bash` and `PowerShell` `input.command`, anything else
//!   `input.file_path`); the reply text is `permission: allow` or `permission: deny: <message>`. If
//!   the request is never answered the turn stalls with no end, like real Claude;
//! - `#ask-unknown`: a tool name the adapter doesn't know;
//! - `#unknown-control`: a control request with a subtype the client doesn't know; the reply text
//!   names the subtype and error of the answer (`control: error unsupported`);
//! - `#error-result` (and `#error`; or the flag `error-result` in `fake_claude.flags` in the
//!   profile folder, for every turn): `result` with `subtype: "success"`, `is_error: true`, the
//!   text only in an `assistant` message (S0 9);
//! - `#describe-media`: `image: <media_type> <bytes>` and `document: <media_type> <bytes>` for each
//!   such block;
//! - `#bare-error-result`: `result` with `subtype: "error_during_execution"` and no `is_error`;
//! - `#bare-success-result`: a normal turn whose `result` has `subtype: "success"` and no `is_error`;
//! - `#subagent`: a subagent's `stream_event` and `assistant` message (with a non-null
//!   `parent_tool_use_id`, text `SUBAGENT-CANARY` and a `SubTool` call) before the real reply;
//! - `#env <NAME>`: `SET` or `UNSET`;
//! - `#slow <ms>`: wait after the first delta; an `interrupt` ends the turn
//!   `error_during_execution` with `is_error: true`, unless `#ignore-abort` is present (then the
//!   interrupt is ignored, and so is its answer);
//! - `#exit`: exit with code 1 mid-turn;
//! - `#child`: start a sleeping child process and name its pid.
//!
//! An `interrupt` outside a turn is answered with success at once. Closing stdin ends the process
//! with code 0.

use std::fs;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Whether the arguments ask for Claude mode.
pub fn requested(args: &[String]) -> bool {
    let flag = |name: &str, value: &str| args.windows(2).any(|w| w[0] == name && w[1] == value);
    flag("--protocol", "claude") || (args.iter().any(|a| a == "-p") && flag("--input-format", "stream-json"))
}

struct Fake {
    stdout: std::io::Stdout,
    rx: mpsc::Receiver<Value>,
    rec_dir: Option<PathBuf>,
    initialised: bool,
    next_request_id: u64,
}

pub fn run(args: &[String]) -> Result<(), BoxError> {
    let rec_dir = std::env::var("CLAUDE_CONFIG_DIR")
        .or_else(|_| std::env::var("GATEWAY_PID_DIR"))
        .ok()
        .map(PathBuf::from);
    if let Some(dir) = &rec_dir {
        let _ = fs::create_dir_all(dir);
        let _ = fs::write(dir.join("fake_agent.pid"), format!("{}", std::process::id()));
        let _ = fs::write(
            dir.join("args.json"),
            serde_json::to_string(args).unwrap_or_default(),
        );
        let cwd = std::env::current_dir()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        let _ = fs::write(dir.join("cwd.txt"), cwd);
        let env: serde_json::Map<String, Value> =
            std::env::vars().map(|(k, v)| (k, Value::String(v))).collect();
        let _ = fs::write(dir.join("env.json"), Value::Object(env).to_string());
    }

    // A reader thread, so a turn can notice an `interrupt` while it waits.
    let (tx, rx) = mpsc::channel::<Value>();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<Value>(trimmed)
                && tx.send(v).is_err()
            {
                break;
            }
        }
    });

    let mut fake = Fake {
        stdout: std::io::stdout(),
        rx,
        rec_dir,
        initialised: false,
        next_request_id: 0,
    };
    loop {
        // Disconnected means stdin closed: exit like Claude does.
        let Ok(msg) = fake.rx.recv() else {
            return Ok(());
        };
        fake.record(&msg);
        fake.handle(&msg)?;
    }
}

impl Fake {
    fn record(&self, msg: &Value) {
        if let Some(dir) = &self.rec_dir
            && let Ok(mut f) = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("claude_received.ndjson"))
        {
            let _ = writeln!(f, "{}", serde_json::to_string(msg).unwrap_or_default());
        }
    }

    fn send(&mut self, v: &Value) -> Result<(), BoxError> {
        self.stdout.write_all(serde_json::to_string(v)?.as_bytes())?;
        self.stdout.write_all(b"\n")?;
        self.stdout.flush()?;
        Ok(())
    }

    fn answer_interrupt(&mut self, msg: &Value) -> Result<(), BoxError> {
        let id = msg.get("request_id").cloned().unwrap_or(Value::Null);
        self.send(&json!({
            "type": "control_response",
            "response": {"subtype": "success", "request_id": id, "response": {"still_queued": []}}
        }))
    }

    fn handle(&mut self, msg: &Value) -> Result<(), BoxError> {
        match msg.get("type").and_then(Value::as_str) {
            Some("user") => self.turn(msg),
            Some("control_request") => {
                if msg.pointer("/request/subtype").and_then(Value::as_str) == Some("interrupt") {
                    self.answer_interrupt(msg)
                } else {
                    let id = msg.get("request_id").cloned().unwrap_or(Value::Null);
                    self.send(&json!({
                        "type": "control_response",
                        "response": {"subtype": "error", "request_id": id,
                                     "error": "Unsupported control request subtype"}
                    }))
                }
            }
            _ => Ok(()),
        }
    }

    fn delta(&mut self, text: &str) -> Result<(), BoxError> {
        self.send(&json!({
            "type": "stream_event",
            "event": {"type": "content_block_delta", "index": 0,
                      "delta": {"type": "text_delta", "text": text}}
        }))
    }

    fn assistant(&mut self, blocks: Value) -> Result<(), BoxError> {
        self.send(&json!({
            "type": "assistant",
            "message": {"role": "assistant", "content": blocks}
        }))
    }

    /// Wait up to `ms` for an `interrupt`; `true` if one came (and was honoured).
    fn wait_or_interrupt(&mut self, ms: u64, honour: bool) -> Result<bool, BoxError> {
        let deadline = Instant::now() + Duration::from_millis(ms);
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            match self
                .rx
                .recv_timeout((deadline - now).min(Duration::from_millis(20)))
            {
                Ok(msg) => {
                    self.record(&msg);
                    if honour && msg.pointer("/request/subtype").and_then(Value::as_str) == Some("interrupt")
                    {
                        self.answer_interrupt(&msg)?;
                        return Ok(true);
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // Stdin closed. A fake that ignores the interrupt keeps stalling (so only a
                    // kill ends it); any other stops waiting.
                    if honour {
                        return Ok(false);
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }

    fn interrupted_result(&mut self) -> Result<(), BoxError> {
        self.send(&json!({
            "type": "result", "subtype": "error_during_execution", "is_error": true,
            "result": "", "usage": {"input_tokens": 1, "output_tokens": 0}
        }))
    }

    /// Send a control request and wait for the matching `control_response`. `Ok(None)` if an
    /// `interrupt` ended the wait (already answered), or stdin closed.
    fn request(&mut self, request: Value) -> Result<Option<Value>, BoxError> {
        self.next_request_id += 1;
        let req_id = format!("fake-req-{}", self.next_request_id);
        self.send(&json!({"type": "control_request", "request_id": req_id, "request": request}))?;
        loop {
            let Ok(msg) = self.rx.recv() else {
                return Ok(None);
            };
            self.record(&msg);
            match msg.get("type").and_then(Value::as_str) {
                Some("control_response")
                    if msg.pointer("/response/request_id").and_then(Value::as_str)
                        == Some(req_id.as_str()) =>
                {
                    return Ok(Some(msg));
                }
                Some("control_request")
                    if msg.pointer("/request/subtype").and_then(Value::as_str) == Some("interrupt") =>
                {
                    self.answer_interrupt(&msg)?;
                    return Ok(None);
                }
                _ => {}
            }
        }
    }

    fn turn(&mut self, msg: &Value) -> Result<(), BoxError> {
        if !self.initialised {
            self.initialised = true;
            self.send(
                &json!({"type": "system", "subtype": "init", "session_id": "fake-session",
                              "tools": [], "model": "fake-model"}),
            )?;
        }
        let blocks = msg
            .pointer("/message/content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let text: String = blocks
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");

        if text.contains("#exit") {
            let _ = self.stdout.flush();
            std::process::exit(1);
        }
        // A control file `fake_claude.flags` in the profile folder (one flag per line) makes every
        // turn an error result, for tests whose prompt cannot carry a directive.
        let flagged = self.rec_dir.as_ref().is_some_and(|dir| {
            fs::read_to_string(dir.join("fake_claude.flags"))
                .is_ok_and(|t| t.lines().any(|l| l.trim() == "error-result"))
        });
        if flagged || text.contains("#error-result") || text.contains("#error") {
            let message = "Not logged in \u{b7} Please run /login";
            self.assistant(json!([{"type": "text", "text": message}]))?;
            return self.send(&json!({
                "type": "result", "subtype": "success", "is_error": true, "result": message,
                "usage": {"input_tokens": 0, "output_tokens": 0}
            }));
        }

        if text.contains("#bare-error-result") {
            return self.send(&json!({
                "type": "result", "subtype": "error_during_execution", "result": ""
            }));
        }
        if text.contains("#subagent") {
            self.send(&json!({
                "type": "stream_event", "parent_tool_use_id": "toolu_sub",
                "event": {"type": "content_block_delta", "index": 0,
                          "delta": {"type": "text_delta", "text": "SUBAGENT-CANARY"}}
            }))?;
            self.send(&json!({
                "type": "assistant", "parent_tool_use_id": "toolu_sub",
                "message": {"role": "assistant", "content": [
                    {"type": "text", "text": "SUBAGENT-CANARY"},
                    {"type": "tool_use", "id": "toolu_s", "name": "SubTool", "input": {}}]}
            }))?;
        }

        if let Some(rest) = directive_rest(&text, "#tool") {
            let name = rest.split_whitespace().next().unwrap_or("Read");
            self.assistant(json!([{"type": "tool_use", "id": "toolu_1", "name": name,
                                   "input": {"file_path": "x"}}]))?;
        }
        // A thinking delta: not text, so it must never reach the client.
        self.send(&json!({
            "type": "stream_event",
            "event": {"type": "content_block_delta", "index": 0,
                      "delta": {"type": "thinking_delta", "thinking": "THINKING-CANARY"}}
        }))?;

        let reply = if text.contains("#unknown-control") {
            match self.request(json!({"subtype": "mystery"}))? {
                Some(answer) => format!(
                    "control: {} {}",
                    answer
                        .pointer("/response/subtype")
                        .and_then(Value::as_str)
                        .unwrap_or("?"),
                    answer
                        .pointer("/response/error")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                ),
                None => return self.interrupted_result(),
            }
        } else if let Some((tool, target)) = ask_directive(&text) {
            let input = match tool.as_str() {
                "WebSearch" => json!({"query": target}),
                "Bash" | "PowerShell" => json!({"command": target}),
                _ if target.starts_with("http://") || target.starts_with("https://") => {
                    json!({"url": target, "prompt": "summarise"})
                }
                "FrobnicateTool" => json!({}),
                _ => json!({"file_path": target}),
            };
            let request = json!({
                "subtype": "can_use_tool", "tool_name": tool, "input": input,
                "tool_use_id": "toolu_ask", "description": "ask", "display_name": tool
            });
            match self.request(request)? {
                Some(answer) => {
                    let inner = answer.pointer("/response/response");
                    match inner.and_then(|i| i.get("behavior")).and_then(Value::as_str) {
                        Some("allow") => {
                            let echoed = inner.and_then(|i| i.get("updatedInput")).is_some();
                            format!("permission: allow updatedInput={echoed}")
                        }
                        Some("deny") => format!(
                            "permission: deny: {}",
                            inner
                                .and_then(|i| i.get("message"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                        ),
                        _ => format!("permission: unexpected {answer}"),
                    }
                }
                None => return self.interrupted_result(),
            }
        } else if let Some(rest) = directive_rest(&text, "#env") {
            let name = rest.split_whitespace().next().unwrap_or("");
            if std::env::var(name).is_ok() {
                "SET"
            } else {
                "UNSET"
            }
            .to_string()
        } else if text.contains("#describe-media") {
            let mut parts = Vec::new();
            for b in &blocks {
                let kind = b.get("type").and_then(Value::as_str).unwrap_or("");
                if kind != "image" && kind != "document" {
                    continue;
                }
                let mime = b
                    .pointer("/source/media_type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let data = b.pointer("/source/data").and_then(Value::as_str).unwrap_or("");
                let pad = data.chars().rev().take_while(|c| *c == '=').count();
                let bytes = (data.len() / 4 * 3).saturating_sub(pad);
                parts.push(format!("{kind}: {mime} {bytes}"));
            }
            if parts.is_empty() {
                "media: none".to_string()
            } else {
                parts.join(", ")
            }
        } else if let Some(rest) = directive_rest(&text, "#child") {
            let _ = rest;
            let current_exe = std::env::current_exe()?;
            let child = std::process::Command::new(&current_exe)
                .args(["--sleep", "3600"])
                .spawn()?;
            if let Some(dir) = &self.rec_dir {
                let _ = fs::write(dir.join("child.pid"), format!("{}", child.id()));
            }
            format!("child:{}", child.id())
        } else {
            format!("echo: {text}")
        };

        // Two deltas, so a turn visibly streams.
        let split = reply.char_indices().nth(6).map_or(reply.len(), |(i, _)| i);
        let (head, tail) = reply.split_at(split);
        self.delta(head)?;
        if let Some(rest) = directive_rest(&text, "#slow") {
            let ms: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(100);
            let honour = !text.contains("#ignore-abort");
            if self.wait_or_interrupt(ms, honour)? {
                return self.interrupted_result();
            }
        }
        if !tail.is_empty() {
            self.delta(tail)?;
        }
        self.assistant(json!([{"type": "text", "text": reply}]))?;
        let mut result = json!({
            "type": "result", "subtype": "success", "is_error": false, "result": reply,
            "usage": {"input_tokens": 10, "output_tokens": 5}
        });
        if text.contains("#bare-success-result") {
            result.as_object_mut().map(|o| o.remove("is_error"));
        }
        self.send(&result)
    }
}

/// The text after `directive`, if present.
fn directive_rest<'a>(text: &'a str, directive: &str) -> Option<&'a str> {
    let idx = text.find(directive)?;
    Some(&text[idx + directive.len()..])
}

/// `#ask <tool> <target>` or `#ask-unknown`: the tool name and the target.
fn ask_directive(text: &str) -> Option<(String, String)> {
    if text.contains("#ask-unknown") {
        return Some(("FrobnicateTool".to_string(), String::new()));
    }
    let rest = directive_rest(text, "#ask")?.trim();
    let mut words = rest.splitn(2, char::is_whitespace);
    let tool = words.next().unwrap_or("Read").to_string();
    let target = words.next().unwrap_or("").trim().to_string();
    Some((tool, target))
}
