//! The fake agent's ACP mode (`fake-agent acp`, or `--protocol acp`): JSON-RPC 2.0 over stdio,
//! speaking ACP as a probe recorded real AGY speaking it.
//!
//! It records into its profile folder (`$USERPROFILE`, which the AGY adapter points at the
//! profile, or `$GATEWAY_PID_DIR`):
//! - `fake_agent.pid`, `args.json`, `cwd.txt` (its process cwd), `env.json` (`USERPROFILE`, `HOME`,
//!   `TEMP`, `TMP` as it sees them);
//! - `acp_received.ndjson`: every message the client sent, verbatim, one per line.
//!
//! A control file `fake_acp.flags` in that folder (one flag per line) switches behaviour that no
//! prompt can reach: `stall-session-new` (the first `session/new` never answers),
//! `stall-second-session-new`.
//!
//! Prompt directives (anywhere in the prompt's text blocks):
//! - plain text: `echo: <text>` as one `agent_message_chunk`, then `end_turn` with `usage`;
//! - `#thought`: an `agent_thought_chunk` and a `user_message_chunk` first (neither is text);
//! - `#quota`: the `⚠` text, then `end_turn` without `usage`;
//! - `#slow <ms>`: wait after the first chunk (a `session/cancel` ends the turn `cancelled`,
//!   unless `#ignore-abort` is also present);
//! - `#ask <kind> <path-or-url>`: a permission request (path in `rawInput.Path` with backslashes and
//!   in `locations` with forward slashes; a URL goes in `rawInput.Url`); the reply text is
//!   `permission: selected <optionId>` or `permission: cancelled`;
//!   `#ask-mismatch <kind> <pathA> <pathB>`, `#ask-nopath <kind>`, `#ask-odd-options <kind> <path>`
//!   (option ids that don't match their kinds), `#ask-allow-only <kind> <path>` (no reject option);
//! - `#describe-image`: `image: <mimeType> <bytes>` for the first image block;
//! - `#bad-line`: a stdout line that is not JSON, first;
//! - `#env <NAME>`: `SET` or `UNSET`;
//! - `#tool <name>`: a `tool_call` and a `tool_call_update` naming `<name>`, then the echo;
//! - `#unknown-request`: a request with a method the client doesn't know; the reply names the
//!   JSON-RPC error code it got (`unknown: -32601`);
//! - `#exit`: exit with code 1 mid-turn;
//! - `#error`: a JSON-RPC error as the prompt's response;
//! - `#child`: start a sleeping child process and name its pid.

use std::fs;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Whether the arguments ask for ACP mode.
pub fn requested(args: &[String]) -> bool {
    args.iter().any(|a| a == "acp") || args.windows(2).any(|w| w[0] == "--protocol" && w[1] == "acp")
}

struct Fake {
    rec_dir: Option<PathBuf>,
    flags: Vec<String>,
    stdout: std::io::Stdout,
    rx: mpsc::Receiver<Value>,
    sessions_made: usize,
    set_modes_seen: usize,
    next_request_id: u64,
}

pub fn run(args: &[String]) -> Result<(), BoxError> {
    let rec_dir = std::env::var("USERPROFILE")
        .or_else(|_| std::env::var("GATEWAY_PID_DIR"))
        .ok()
        .map(PathBuf::from);
    let mut flags = Vec::new();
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
        let env_of = |k: &str| std::env::var(k).ok();
        let env = json!({
            "USERPROFILE": env_of("USERPROFILE"),
            "HOME": env_of("HOME"),
            "TEMP": env_of("TEMP"),
            "TMP": env_of("TMP"),
        });
        let _ = fs::write(dir.join("env.json"), env.to_string());
        if let Ok(text) = fs::read_to_string(dir.join("fake_acp.flags")) {
            flags = text.lines().map(|l| l.trim().to_string()).collect();
        }
    }

    // A reader thread, so a turn can notice `session/cancel` while it waits.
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
        rec_dir,
        flags,
        stdout: std::io::stdout(),
        rx,
        sessions_made: 0,
        set_modes_seen: 0,
        next_request_id: 1000,
    };
    fake.main_loop()
}

impl Fake {
    fn main_loop(&mut self) -> Result<(), BoxError> {
        loop {
            // Disconnected means stdin closed: exit like AGY does.
            let Ok(msg) = self.rx.recv() else {
                return Ok(());
            };
            self.record(&msg);
            self.handle(msg)?;
        }
    }

    fn record(&self, msg: &Value) {
        if let Some(dir) = &self.rec_dir
            && let Ok(mut f) = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("acp_received.ndjson"))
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

    fn respond(&mut self, id: &Value, result: Value) -> Result<(), BoxError> {
        self.send(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }

    fn respond_error(&mut self, id: &Value, code: i64, message: &str) -> Result<(), BoxError> {
        self.send(&json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}))
    }

    fn update(&mut self, session_id: &str, update: Value) -> Result<(), BoxError> {
        self.send(&json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": session_id, "update": update}
        }))
    }

    fn text_chunk(&mut self, session_id: &str, kind: &str, text: &str) -> Result<(), BoxError> {
        self.update(
            session_id,
            json!({"sessionUpdate": kind, "content": {"type": "text", "text": text}}),
        )
    }

    fn handle(&mut self, msg: Value) -> Result<(), BoxError> {
        let method = msg
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let id = msg.get("id").cloned();
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        let Some(id) = id else {
            // A notification (`session/cancel` outside a turn is simply ignored).
            return Ok(());
        };
        match method.as_str() {
            "initialize" => self.respond(
                &id,
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {"promptCapabilities": {"image": true, "audio": false}},
                    "authMethods": []
                }),
            ),
            "session/new" => {
                self.sessions_made += 1;
                let stall = (self.sessions_made == 1 && self.flags.iter().any(|f| f == "stall-session-new"))
                    || (self.sessions_made == 2
                        && self.flags.iter().any(|f| f == "stall-second-session-new"));
                if stall {
                    return Ok(());
                }
                self.respond(
                    &id,
                    json!({
                        "sessionId": format!("fake-session-{}", self.sessions_made),
                        "models": {
                            "currentModelId": "fake-default",
                            "availableModels": [{"modelId": "fake-default"}, {"modelId": "fake-model"}]
                        }
                    }),
                )
            }
            "session/set_mode" => {
                self.set_modes_seen += 1;
                if self.flags.iter().any(|f| f == "stall-set-mode") {
                    return Ok(());
                }
                let refuse = self.flags.iter().any(|f| f == "refuse-set-mode")
                    || (self.set_modes_seen == 2 && self.flags.iter().any(|f| f == "refuse-second-set-mode"));
                if refuse {
                    self.respond_error(&id, -32000, "mode rejected")
                } else {
                    self.respond(&id, json!({}))
                }
            }
            "session/set_model" | "session/close" => self.respond(&id, json!({})),
            "session/prompt" => self.prompt(&id, &params),
            other => self.respond_error(&id, -32601, &format!("method not found: {other}")),
        }
    }

    /// Wait up to `ms` for a cancel. `Some(true)` if it came.
    fn wait_or_cancel(&mut self, ms: u64, honour_cancel: bool) -> bool {
        let deadline = Instant::now() + Duration::from_millis(ms);
        loop {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            match self
                .rx
                .recv_timeout((deadline - now).min(Duration::from_millis(20)))
            {
                Ok(msg) => {
                    self.record(&msg);
                    if honour_cancel && msg.get("method").and_then(Value::as_str) == Some("session/cancel") {
                        return true;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => return false,
            }
        }
    }

    /// Send a permission request and wait for the client's answer.
    fn ask(&mut self, session_id: &str, tool_call: Value, options: Value) -> Result<Option<Value>, BoxError> {
        self.next_request_id += 1;
        let req_id = self.next_request_id;
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "session/request_permission",
            "params": {"sessionId": session_id, "toolCall": tool_call, "options": options}
        }))?;
        loop {
            let Ok(msg) = self.rx.recv() else {
                return Ok(None);
            };
            self.record(&msg);
            if msg.get("id").and_then(Value::as_u64) == Some(req_id) && msg.get("method").is_none() {
                return Ok(Some(msg));
            }
        }
    }

    fn prompt(&mut self, id: &Value, params: &Value) -> Result<(), BoxError> {
        let session_id = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let blocks = params
            .get("prompt")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let text: String = blocks
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");

        if text.contains("#bad-line") {
            self.stdout.write_all(
                b"NOT_JSON_CANARY line
",
            )?;
            self.stdout.flush()?;
        }
        if text.contains("#thought") {
            self.text_chunk(&session_id, "agent_thought_chunk", "thinking about it")?;
            self.text_chunk(&session_id, "user_message_chunk", "USER-ECHO")?;
        }
        if text.contains("#error") {
            return self.respond_error(id, -32000, "simulated agent error");
        }
        if text.contains("#exit") {
            let _ = self.stdout.flush();
            std::process::exit(1);
        }
        if text.contains("#quota") {
            self.text_chunk(
                &session_id,
                "agent_message_chunk",
                "\n\u{26a0} Your AI credits balance is too low to continue.\n",
            )?;
            return self.respond(id, json!({"stopReason": "end_turn"}));
        }

        if let Some(rest) = directive_rest(&text, "#tool") {
            let name = rest.split_whitespace().next().unwrap_or("read_file").to_string();
            self.update(
                &session_id,
                json!({"sessionUpdate": "tool_call", "toolCallId": "call-t", "name": name, "kind": "read", "status": "pending"}),
            )?;
            self.update(
                &session_id,
                json!({"sessionUpdate": "tool_call_update", "toolCallId": "call-t", "name": name, "status": "completed"}),
            )?;
        }

        let reply = if text.contains("#unknown-request") {
            self.next_request_id += 1;
            let req_id = self.next_request_id;
            self.send(&json!({
                "jsonrpc": "2.0", "id": req_id, "method": "fs/read_text_file",
                "params": {"sessionId": session_id, "path": "x"}
            }))?;
            let mut code = String::from("none");
            while let Ok(msg) = self.rx.recv() {
                self.record(&msg);
                if msg.get("id").and_then(Value::as_u64) == Some(req_id) && msg.get("method").is_none() {
                    code = msg
                        .pointer("/error/code")
                        .and_then(Value::as_i64)
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "result".to_string());
                    break;
                }
            }
            format!("unknown: {code}")
        } else if let Some(rest) = directive_rest(&text, "#env") {
            let name = rest.split_whitespace().next().unwrap_or("");
            if std::env::var(name).is_ok() {
                "SET".to_string()
            } else {
                "UNSET".to_string()
            }
        } else if text.contains("#describe-image") {
            match blocks
                .iter()
                .find(|b| b.get("type").and_then(Value::as_str) == Some("image"))
            {
                Some(b) => {
                    let mime = b.get("mimeType").and_then(Value::as_str).unwrap_or("");
                    let data = b.get("data").and_then(Value::as_str).unwrap_or("");
                    let pad = data.chars().rev().take_while(|c| *c == '=').count();
                    let bytes = (data.len() / 4 * 3).saturating_sub(pad);
                    format!("image: {mime} {bytes}")
                }
                None => "image: none".to_string(),
            }
        } else if let Some(rest) = directive_rest(&text, "#child") {
            let current_exe = std::env::current_exe()?;
            let child = std::process::Command::new(&current_exe)
                .args(["--sleep", "3600"])
                .spawn()?;
            if let Some(dir) = &self.rec_dir {
                let _ = fs::write(dir.join("child.pid"), format!("{}", child.id()));
            }
            let _ = rest;
            format!("child:{}", child.id())
        } else if let Some((variant, rest)) = ask_directive(&text) {
            match self.permission_round(&session_id, variant, &rest)? {
                Some(t) => t,
                None => return Ok(()),
            }
        } else {
            format!("echo: {text}")
        };

        if !text.contains("#silent-reply") {
            self.text_chunk(&session_id, "agent_message_chunk", &reply)?;
        }

        if let Some(rest) = directive_rest(&text, "#slow") {
            let ms: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(100);
            let honour = !text.contains("#ignore-abort");
            if self.wait_or_cancel(ms, honour) {
                return self.respond(id, json!({"stopReason": "cancelled"}));
            }
        }
        self.respond(
            id,
            json!({
                "stopReason": "end_turn",
                "usage": {"inputTokens": 10, "outputTokens": 5, "totalTokens": 15}
            }),
        )
    }

    /// Run one `#ask…` directive; returns the reply text.
    fn permission_round(
        &mut self,
        session_id: &str,
        variant: AskVariant,
        rest: &str,
    ) -> Result<Option<String>, BoxError> {
        let mut words = rest.split_whitespace();
        let kind = words.next().unwrap_or("other").to_string();
        let remainder: Vec<&str> = words.collect();
        let mut raw_input = json!({});
        let mut locations = json!([]);
        match variant {
            AskVariant::NoPath => {
                raw_input = json!({"CommandLine": "echo hi"});
            }
            AskVariant::Mismatch => {
                let a = remainder.first().copied().unwrap_or("");
                let b = remainder.get(1).copied().unwrap_or("");
                raw_input = json!({"Path": a.replace('/', "\\")});
                locations = json!([{"path": b.replace('\\', "/")}]);
            }
            _ => {
                let target = remainder.join(" ");
                if target.starts_with("http://") || target.starts_with("https://") {
                    raw_input = json!({"Url": target});
                } else if !target.is_empty() {
                    raw_input = json!({"Path": target.replace('/', "\\")});
                    locations = json!([{"path": target.replace('\\', "/")}]);
                }
            }
        }
        let tool_call = json!({
            "toolCallId": "call-1",
            "title": "File ../relative-title",
            "kind": kind,
            "status": "pending",
            "rawInput": raw_input,
            "locations": locations
        });
        let options = match variant {
            AskVariant::OddOptions => json!([
                {"optionId": "deny", "kind": "allow_once", "name": "Odd one"},
                {"optionId": "allow", "kind": "reject_once", "name": "Odd two"}
            ]),
            AskVariant::AllowOnly => json!([{"optionId": "allow", "kind": "allow_once", "name": "Allow"}]),
            _ => json!([
                {"optionId": "allow", "kind": "allow_once", "name": "Allow"},
                {"optionId": "deny", "kind": "reject_once", "name": "Deny"}
            ]),
        };
        let Some(answer) = self.ask(session_id, tool_call, options)? else {
            return Ok(None);
        };
        let outcome = answer.pointer("/result/outcome/outcome").and_then(Value::as_str);
        Ok(Some(match outcome {
            Some("selected") => format!(
                "permission: selected {}",
                answer
                    .pointer("/result/outcome/optionId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
            ),
            Some("cancelled") => "permission: cancelled".to_string(),
            _ => format!("permission: unexpected {}", answer),
        }))
    }
}

#[derive(Clone, Copy)]
enum AskVariant {
    Plain,
    Mismatch,
    NoPath,
    OddOptions,
    AllowOnly,
}

/// The text after `directive` (which must start a word), if present.
fn directive_rest<'a>(text: &'a str, directive: &str) -> Option<&'a str> {
    let idx = text.find(directive)?;
    Some(&text[idx + directive.len()..])
}

/// Which `#ask…` directive the text holds, and the text after it. The longer names are tried first.
fn ask_directive(text: &str) -> Option<(AskVariant, String)> {
    for (name, variant) in [
        ("#ask-mismatch", AskVariant::Mismatch),
        ("#ask-nopath", AskVariant::NoPath),
        ("#ask-odd-options", AskVariant::OddOptions),
        ("#ask-allow-only", AskVariant::AllowOnly),
        ("#ask", AskVariant::Plain),
    ] {
        if let Some(rest) = directive_rest(text, name) {
            return Some((variant, rest.trim().to_string()));
        }
    }
    None
}
