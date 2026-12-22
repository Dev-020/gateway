//! The Claude adapter: `claude -p` over stream-json, with its own isolated profile.
//!
//! Claude runs as the Claude Code harness, never as a raw model call. Every permission prompt
//! (`control_request` / `can_use_tool`, enabled by `--permission-prompt-tool stdio`) is answered
//! through [`crate::policy::decide`]; an unanswered prompt would stall the turn for ever, so every
//! request gets an answer, including ones this adapter cannot parse.
//!
//! The adapter reads the process's stdout itself, inside [`Adapter::send`], so a prompt that comes
//! mid-turn is answered at once. Between turns Claude says nothing.
//!
//! Logging (decision 7): session start and stop at `info`; a permission decision at `debug` as the
//! kind and allow or deny. Never prompts, replies, stream-json payloads, permission inputs, paths,
//! stderr text, environment values or credentials.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use crate::config::AgentConfig;
use crate::launch::{NativeAgent, launch_plan};
use crate::policy::{self, PermissionKind, PermissionRequest, PolicyLevel};
use crate::process::{AgentLaunch, AgentProcess, resolve_command, spawn_agent};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The message a denied prompt carries back to the model.
const DENY_MESSAGE: &str = "Denied by the gateway's tool policy.";

struct ClaudeSession {
    process: Arc<AgentProcess>,
    policy: PolicyLevel,
    dirs: Vec<PathBuf>,
    /// The private empty `cwd`, removed at stop.
    private_cwd: Option<PathBuf>,
    /// One turn per process at a time.
    turn_lock: tokio::sync::Mutex<()>,
    /// Held while `send` writes the user line and starts the turn, and while `cancel` decides
    /// whether a turn is running and writes the interrupt, so the two cannot interleave.
    io_lock: tokio::sync::Mutex<()>,
    /// A turn is running.
    turn_active: AtomicBool,
    /// The gateway sent an `interrupt` for the running turn.
    interrupted: AtomicBool,
    /// Ids for the control requests the gateway sends.
    next_request: AtomicU64,
}

/// The Claude adapter.
pub struct ClaudeAdapter {
    config: AgentConfig,
    profile_dir: PathBuf,
    data_dir: PathBuf,
    sessions: Arc<std::sync::Mutex<HashMap<String, Arc<ClaudeSession>>>>,
}

impl ClaudeAdapter {
    pub fn new(config: AgentConfig, data_dir: &Path) -> Self {
        let profile_dir = config.resolve_profile_dir("claude", data_dir);
        Self {
            config,
            profile_dir,
            data_dir: data_dir.to_path_buf(),
            sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    fn session(&self, s: &SessionHandle) -> Result<Arc<ClaudeSession>, BoxError> {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&s.id)
            .cloned()
            .ok_or_else(|| "claude session not found".into())
    }

    /// Claude's profile folder and the switch that stops it loading `CLAUDE.md` files (S0 6).
    fn extra_env(&self) -> Vec<(String, String)> {
        vec![
            (
                "CLAUDE_CONFIG_DIR".to_string(),
                self.profile_dir.to_string_lossy().to_string(),
            ),
            ("CLAUDE_CODE_DISABLE_CLAUDE_MDS".to_string(), "1".to_string()),
        ]
    }

    /// The arguments of the launch (decision 3).
    fn launch_args(&self, spec: &SessionSpec, mut args: Vec<String>) -> Vec<String> {
        for a in [
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--include-partial-messages",
            "--strict-mcp-config",
            "--disable-slash-commands",
            "--no-session-persistence",
            "--permission-prompts",
            "host",
            "--permission-prompt-tool",
            "stdio",
            "--system-prompt",
        ] {
            args.push(a.to_string());
        }
        args.push(spec.protocol_prompt.clone().unwrap_or_default());
        if let Some(model) = &self.config.model {
            args.push("--model".to_string());
            args.push(model.clone());
        }
        let plan = launch_plan(NativeAgent::Claude, spec.tool_policy, true, &spec.dirs);
        args.extend(plan.args);
        args
    }
}

async fn remove_private_cwd(path: &Path) {
    // The process must have released its cwd; Windows can take a moment.
    for _ in 0..10 {
        if !path.exists() || std::fs::remove_dir_all(path).is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tracing::debug!("could not remove a Claude private folder");
}

/// Cleans up after a `start` that fails or is dropped before it ends (the supervisor's start
/// timeout drops the future): kills the process and removes the private folder. Disarmed just
/// before `start` returns its session.
struct StartGuard {
    private_cwd: Option<PathBuf>,
    process: Option<Arc<AgentProcess>>,
    armed: bool,
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let process = self.process.take();
        let private = self.private_cwd.take();
        let cleanup = async move {
            if let Some(process) = process {
                let _ = process.kill().await;
            }
            if let Some(path) = private {
                remove_private_cwd(&path).await;
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(cleanup);
            }
            Err(_) => tracing::debug!("no runtime to clean up a dropped Claude start"),
        }
    }
}

/// Turn one `can_use_tool` request into the policy engine's terms (decision 4).
pub fn permission_request(tool_name: &str, input: &Value) -> PermissionRequest {
    let kind = match tool_name {
        "Read" | "NotebookRead" => PermissionKind::Read,
        "Glob" | "Grep" => PermissionKind::Search,
        "Edit" | "Write" | "NotebookEdit" | "MultiEdit" => PermissionKind::Edit,
        "WebFetch" => PermissionKind::Fetch,
        "WebSearch" => PermissionKind::WebSearch,
        "Bash" | "PowerShell" => PermissionKind::Execute,
        other => PermissionKind::Unknown(other.to_string()),
    };
    let mut paths: Vec<String> = Vec::new();
    for key in ["file_path", "path", "notebook_path"] {
        if let Some(p) = input.get(key).and_then(Value::as_str)
            && !paths.iter().any(|x| x == p)
        {
            paths.push(p.to_string());
        }
    }
    let text = |key: &str| input.get(key).and_then(Value::as_str).map(str::to_string);
    PermissionRequest {
        kind,
        paths,
        url: text("url"),
        query: text("query"),
    }
}

fn control_success(request_id: &Value, response: Value) -> Value {
    json!({
        "type": "control_response",
        "response": {"subtype": "success", "request_id": request_id, "response": response}
    })
}

fn control_error(request_id: &Value, error: &str) -> Value {
    json!({
        "type": "control_response",
        "response": {"subtype": "error", "request_id": request_id, "error": error}
    })
}

/// Answer one `control_request` from Claude. `None` only when it carries no `request_id`, so there
/// is nothing to answer. A `can_use_tool` the adapter cannot parse is denied; any other subtype
/// gets an `unsupported` error. Never panics on odd input.
pub fn answer_control_request(policy_level: PolicyLevel, dirs: &[PathBuf], msg: &Value) -> Option<Value> {
    let request_id = msg.get("request_id").filter(|v| !v.is_null())?;
    let request = msg.get("request");
    let subtype = request.and_then(|r| r.get("subtype")).and_then(Value::as_str);
    if subtype != Some("can_use_tool") {
        return Some(control_error(request_id, "unsupported"));
    }
    let tool_name = request.and_then(|r| r.get("tool_name")).and_then(Value::as_str);
    let input = request
        .and_then(|r| r.get("input"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let allow = match tool_name {
        Some(name) => {
            let req = permission_request(name, &input);
            let allowed = policy::decide(policy_level, dirs, &req).is_allow();
            tracing::debug!(kind = ?req.kind, allowed, "claude permission decision");
            allowed
        }
        None => {
            tracing::debug!("claude permission request without a tool name; denied");
            false
        }
    };
    Some(if allow {
        control_success(request_id, json!({"behavior": "allow", "updatedInput": input}))
    } else {
        control_success(request_id, json!({"behavior": "deny", "message": DENY_MESSAGE}))
    })
}

#[async_trait]
impl Adapter for ClaudeAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Claude
    }

    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        let started = std::time::Instant::now();
        let (program, base_args) = resolve_command(&self.config.command)?;
        let args = self.launch_args(spec, base_args);

        let id = format!("claude-{:016x}", rand::random::<u64>());
        let (cwd, private_cwd) = match spec.dirs.first() {
            Some(dir) => (dir.clone(), None),
            None => {
                let private = self.data_dir.join("work").join(&id);
                std::fs::create_dir_all(&private)?;
                (private.clone(), Some(private))
            }
        };
        let mut guard = StartGuard {
            private_cwd: private_cwd.clone(),
            process: None,
            armed: true,
        };

        let launch = AgentLaunch {
            program,
            args,
            cwd,
            extra_env: self.extra_env(),
        };
        let process = Arc::new(spawn_agent(&launch)?);
        guard.process = Some(process.clone());

        // Claude has no readiness event (it initialises on its first input), so `start` returns
        // once the process runs. This is an await point where the supervisor's start timeout can
        // drop us; the guard then cleans up.
        tokio::task::yield_now().await;

        guard.armed = false;
        tracing::info!(
            agent = "claude",
            pid = ?process.id(),
            elapsed_ms = started.elapsed().as_millis(),
            "session started"
        );
        let session = Arc::new(ClaudeSession {
            process,
            policy: spec.tool_policy,
            dirs: spec.dirs.clone(),
            private_cwd,
            turn_lock: tokio::sync::Mutex::new(()),
            io_lock: tokio::sync::Mutex::new(()),
            turn_active: AtomicBool::new(false),
            interrupted: AtomicBool::new(false),
            next_request: AtomicU64::new(1),
        });
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), session);
        Ok(SessionHandle { id })
    }

    async fn send(
        &self,
        s: &SessionHandle,
        turn: AgentTurn,
        out: mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, BoxError> {
        let session = self.session(s)?;
        let _turn = session.turn_lock.lock().await;
        let result = run_turn(&session, turn, &out).await;
        session.turn_active.store(false, Ordering::SeqCst);
        result
    }

    async fn cancel(&self, s: &SessionHandle) -> Result<(), BoxError> {
        let session = self.session(s)?;
        // Under the lock `send` holds while it starts a turn: either the turn has started (the
        // flag is set, and the interrupt follows its user line) or it has not (the interrupt
        // reaches an idle Claude and is harmless). Never the interrupt after the line with the
        // flag unset.
        let _io = session.io_lock.lock().await;
        if session.turn_active.load(Ordering::SeqCst) {
            session.interrupted.store(true, Ordering::SeqCst);
        }
        let id = session.next_request.fetch_add(1, Ordering::SeqCst);
        let line = json!({
            "type": "control_request",
            "request_id": format!("gw-{id}"),
            "request": {"subtype": "interrupt"}
        })
        .to_string();
        session.process.write_line_shared(&line).await?;
        Ok(())
    }

    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        let started = std::time::Instant::now();
        let session = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&s.id)
        };
        if let Some(session) = session {
            let pid = session.process.id();
            let _ = session.process.stop_shared().await;
            if let Some(p) = &session.private_cwd {
                remove_private_cwd(p).await;
            }
            tracing::info!(
                agent = "claude",
                pid = ?pid,
                elapsed_ms = started.elapsed().as_millis(),
                "session stopped"
            );
        }
        Ok(())
    }

    /// No control request clears Claude's context (S0 5): a clean context is a restart.
    async fn new_context(&self, _s: &SessionHandle) -> Result<bool, BoxError> {
        Ok(false)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            input: self
                .config
                .capabilities
                .effective_input(&AgentKind::Claude.default_input()),
            context_tokens: self.config.capabilities.context_tokens,
            recycle_after_turns: self.config.recycle_after_turns,
        }
    }

    /// Claude runs with `--restricted`, which confines it to the working directories.
    fn confines_paths(&self) -> bool {
        true
    }

    fn is_alive(&self, s: &SessionHandle) -> bool {
        let pid = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).and_then(|sess| sess.process.id())
        };
        match pid {
            Some(p) => crate::supervisor::job::is_process_alive(p),
            None => false,
        }
    }

    /// The command resolves, the profile folder exists, and `.credentials.json` exists in it (a
    /// metadata call; the file is never read).
    async fn health(&self) -> Health {
        let unhealthy = |message: String| Health {
            available: false,
            message: Some(message),
        };
        match resolve_command(&self.config.command) {
            Ok((exe, args)) => {
                let target = if exe.to_string_lossy() == "cmd.exe" {
                    args.last().map(PathBuf::from)
                } else if exe.to_string_lossy() == "node" {
                    None
                } else {
                    Some(exe)
                };
                if let Some(t) = target
                    && !t.exists()
                {
                    return unhealthy(format!("command executable '{}' does not exist", t.display()));
                }
            }
            Err(e) => {
                return unhealthy(format!(
                    "failed to resolve command '{}': {e}",
                    self.config.command
                ));
            }
        }
        if !self.profile_dir.is_dir() {
            return unhealthy(format!(
                "profile directory does not exist: {}",
                self.profile_dir.display()
            ));
        }
        if std::fs::metadata(self.profile_dir.join(".credentials.json")).is_err() {
            return unhealthy(format!(
                "Claude is not logged in: no .credentials.json in {}",
                self.profile_dir.display()
            ));
        }
        Health {
            available: true,
            message: None,
        }
    }
}

/// The `user` line of a turn: the text, then its images, then its PDFs.
fn user_line(turn: &AgentTurn) -> String {
    let mut blocks = vec![json!({"type": "text", "text": turn.prompt})];
    for image in &turn.images {
        blocks.push(json!({
            "type": "image",
            "source": {"type": "base64", "media_type": image.mime_type, "data": image.data}
        }));
    }
    for file in &turn.files {
        blocks.push(json!({
            "type": "document",
            "source": {"type": "base64", "media_type": file.mime_type, "data": file.data}
        }));
    }
    json!({"type": "user", "message": {"role": "user", "content": blocks}}).to_string()
}

async fn run_turn(
    session: &ClaudeSession,
    turn: AgentTurn,
    out: &mpsc::Sender<AgentEvent>,
) -> Result<TurnOutcome, BoxError> {
    let fail = |message: String| async {
        let _ = out.send(AgentEvent::Error(message.clone())).await;
        Err::<TurnOutcome, BoxError>(message.into())
    };
    {
        let _io = session.io_lock.lock().await;
        session.interrupted.store(false, Ordering::SeqCst);
        session.turn_active.store(true, Ordering::SeqCst);
        if let Err(e) = session.process.write_line_shared(&user_line(&turn)).await {
            return fail(format!("could not write to the agent: {e}")).await;
        }
    }

    loop {
        let Some(message) = session.process.next_message_shared().await else {
            return fail("agent process exited mid-turn".to_string()).await;
        };
        let value = match message {
            Ok(v) => v,
            Err(_) => {
                tracing::debug!("claude sent a line that was not usable JSON");
                continue;
            }
        };
        // A subagent's events carry the id of the tool call that started it: they are not
        // Claude's reply, and nothing of them reaches the client.
        let from_subagent = value.get("parent_tool_use_id").is_some_and(|p| !p.is_null());
        match value.get("type").and_then(Value::as_str) {
            Some("stream_event" | "assistant") if from_subagent => {}
            Some("stream_event") => {
                // Text comes from the deltas only: the `assistant` message repeats it (S0 1).
                if let Some(text) = value.pointer("/event/delta/text").and_then(Value::as_str)
                    && value.pointer("/event/type").and_then(Value::as_str) == Some("content_block_delta")
                    && !text.is_empty()
                {
                    let _ = out.send(AgentEvent::TextDelta(text.to_string())).await;
                }
            }
            Some("assistant") => {
                if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in blocks {
                        if block.get("type").and_then(Value::as_str) == Some("tool_use")
                            && let Some(name) = block.get("name").and_then(Value::as_str)
                        {
                            let _ = out.send(AgentEvent::ToolActivity(name.to_string())).await;
                        }
                    }
                }
            }
            Some("control_request") => {
                if let Some(reply) = answer_control_request(session.policy, &session.dirs, &value)
                    && let Err(e) = session.process.write_line_shared(&reply.to_string()).await
                {
                    tracing::debug!(error = %e, "could not answer an agent request");
                }
            }
            Some("result") => return finish(session, &value, out).await,
            // `system`, `user`, `rate_limit_event`, `control_response` and the rest are ignored.
            _ => {}
        }
    }
}

/// End the turn on Claude's `result` (decision 4): `is_error` decides, not `subtype`.
async fn finish(
    session: &ClaudeSession,
    result: &Value,
    out: &mpsc::Sender<AgentEvent>,
) -> Result<TurnOutcome, BoxError> {
    let stop = || TurnOutcome {
        finish_reason: "stop".to_string(),
        tool_calls: Vec::new(),
        ..Default::default()
    };
    // `is_error` decides when it is there; without it, only a `success` subtype is a success.
    let is_error = match result.get("is_error").and_then(Value::as_bool) {
        Some(flag) => flag,
        None => result
            .get("subtype")
            .and_then(Value::as_str)
            .is_some_and(|subtype| subtype != "success"),
    };
    if !is_error {
        if let Some(usage) = result.get("usage").filter(|u| u.is_object()) {
            let count = |key: &str| usage.get(key).and_then(Value::as_u64).unwrap_or(0) as usize;
            let _ = out
                .send(AgentEvent::Usage {
                    prompt_tokens: count("input_tokens"),
                    completion_tokens: count("output_tokens"),
                })
                .await;
        }
        return Ok(stop());
    }
    if session.interrupted.load(Ordering::SeqCst) {
        return Ok(stop());
    }
    let text = result
        .get("result")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let message = if text.is_empty() {
        match result.get("subtype").and_then(Value::as_str) {
            Some(subtype) if subtype != "success" => format!("the agent ended the turn: {subtype}"),
            _ => "the agent reported an error".to_string(),
        }
    } else {
        text.to_string()
    };
    let _ = out.send(AgentEvent::Error(message.clone())).await;
    Err(message.into())
}
