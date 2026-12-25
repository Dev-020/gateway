//! The AGY adapter: `agy acp` (ACP, JSON-RPC over stdio) with its own isolated profile.
//!
//! AGY runs as the AGY harness, never as a raw model call. Every `session/request_permission` is
//! answered through [`crate::policy::decide`]. Under `none`, `read-only` and `all` the session's
//! `cwd` is an empty private folder, so nothing is granted by the `cwd` and no workspace rules
//! file is loaded: every file access arrives as a permission request. Only `unrestricted` uses the
//! workspace as the `cwd` (with `--dangerously-skip-permissions`).
//!
//! Logging (decision 10): session start and stop at `info`; a permission decision at `debug` as
//! the kind and allow or deny. Never prompts, replies, ACP payloads, paths or stderr text.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::adapters::acp::{AcpClient, AcpError, Incoming, METHOD_NOT_FOUND, RequestHandler};
use crate::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use crate::config::AgentConfig;
use crate::launch::{AgyAnswerMode, agy_answer_mode};
use crate::policy::{self, PermissionRequest, PolicyLevel};
use crate::process::{AgentLaunch, resolve_command};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The text a failed model call starts with (S0 10b).
const WARNING_SIGN: char = '\u{26a0}';

/// The ACP agent mode forced on every new session (#054).
const DEFAULT_MODE_ID: &str = "default";

/// Set the ACP session's mode to `default` right after `session/new` (#054).
async fn set_default_mode(
    client: &AcpClient,
    session_id: &str,
    deadline: tokio::time::Instant,
) -> Result<(), BoxError> {
    match tokio::time::timeout_at(
        deadline,
        client.request(
            "session/set_mode",
            json!({"sessionId": session_id, "modeId": DEFAULT_MODE_ID}),
        ),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(format!("failed to set agent mode to '{DEFAULT_MODE_ID}': {e}").into()),
        Err(_) => Err(format!("timed out setting agent mode to '{DEFAULT_MODE_ID}'").into()),
    }
}

struct AgySession {
    client: Arc<AcpClient>,
    /// The ACP session id; `new_context` replaces it.
    acp_session: std::sync::Mutex<String>,
    /// The `session/new` parameters, reused by `new_context`.
    new_params: Value,
    /// The private empty `cwd`, removed at stop.
    private_cwd: Option<PathBuf>,
    /// One turn per process at a time.
    turn_lock: tokio::sync::Mutex<()>,
    /// Kinds of `session/request_permission` rejected during the current turn (#022).
    rejected_kinds: Arc<std::sync::Mutex<Vec<String>>>,
}

impl AgySession {
    fn session_id(&self) -> String {
        self.acp_session.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// The AGY adapter.
pub struct AgyAdapter {
    config: AgentConfig,
    profile_dir: PathBuf,
    data_dir: PathBuf,
    start_timeout_seconds: u64,
    sessions: Arc<std::sync::Mutex<HashMap<String, Arc<AgySession>>>>,
}

impl AgyAdapter {
    pub fn new(config: AgentConfig, data_dir: &Path, start_timeout_seconds: u64) -> Self {
        let profile_dir = config.resolve_profile_dir("agy", data_dir);
        Self {
            config,
            profile_dir,
            data_dir: data_dir.to_path_buf(),
            start_timeout_seconds,
            sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    fn session(&self, s: &SessionHandle) -> Result<Arc<AgySession>, BoxError> {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&s.id)
            .cloned()
            .ok_or_else(|| "agy session not found".into())
    }

    /// The Windows-user-independent environment of AGY: its profile folder stands in for the home
    /// and temp folders (S0 question 9).
    fn extra_env(&self) -> Vec<(String, String)> {
        let profile = self.profile_dir.to_string_lossy().to_string();
        let tmp = self.profile_dir.join("tmp").to_string_lossy().to_string();
        vec![
            ("USERPROFILE".to_string(), profile.clone()),
            ("HOME".to_string(), profile),
            ("TEMP".to_string(), tmp.clone()),
            ("TMP".to_string(), tmp),
        ]
    }

    /// The spawn, `initialize`, `session/new` and `session/set_model` of `start`.
    async fn handshake(
        &self,
        spec: &SessionSpec,
        launch: &AgentLaunch,
        new_params: &Value,
        slot: &ClientSlot,
        rejected_kinds: &Arc<std::sync::Mutex<Vec<String>>>,
    ) -> Result<(Arc<AcpClient>, String), BoxError> {
        let dirs = spec.dirs.clone();
        let policy = spec.tool_policy;
        let rejected = Arc::clone(rejected_kinds);
        let handler: RequestHandler = Arc::new(move |method, params| {
            if method == "session/request_permission" {
                let (resp, rejected_kind) = answer_permission_checked(policy, &dirs, params);
                if let Some(kind) = rejected_kind {
                    let mut guard = rejected.lock().unwrap_or_else(|e| e.into_inner());
                    if !guard.contains(&kind) {
                        guard.push(kind);
                    }
                }
                Ok(resp)
            } else {
                Err((METHOD_NOT_FOUND, format!("method not found: {method}")))
            }
        });
        let client = Arc::new(AcpClient::spawn(launch, handler)?);
        // The start guard can reach the process if this future is dropped.
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(client.clone());
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(self.start_timeout_seconds);
        let model = self.config.model.clone();
        let params = new_params.clone();
        let created_step = async {
            client
                .request(
                    "initialize",
                    json!({"protocolVersion": 1, "clientCapabilities": {}}),
                )
                .await?;
            let created = client.request("session/new", params).await?;
            let session_id = created
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or("session/new returned no sessionId")?
                .to_string();
            Ok::<String, BoxError>(session_id)
        };
        let session_id = match tokio::time::timeout_at(deadline, created_step).await {
            Ok(Ok(id)) => id,
            Ok(Err(e)) => {
                client.kill().await;
                return Err(e);
            }
            Err(_) => {
                client.kill().await;
                return Err("agent readiness timed out".into());
            }
        };
        if let Err(e) = set_default_mode(&client, &session_id, deadline).await {
            client.kill().await;
            return Err(e);
        }
        if let Some(model) = &model {
            let model_step = client.request(
                "session/set_model",
                json!({"sessionId": session_id, "modelId": model}),
            );
            match tokio::time::timeout_at(deadline, model_step).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    client.kill().await;
                    return Err(e.into());
                }
                Err(_) => {
                    client.kill().await;
                    return Err("agent readiness timed out".into());
                }
            }
        }
        Ok((client, session_id))
    }
}

/// `session/new` parameters (decision 6): the `cwd`, the further directories under
/// `unrestricted`, no MCP servers, and the protocol prompt in `_meta`.
fn session_new_params(spec: &SessionSpec, cwd: &Path) -> Value {
    let unrestricted = spec.tool_policy == PolicyLevel::Unrestricted;
    let mut params = json!({
        "cwd": cwd.to_string_lossy(),
        "mcpServers": [],
    });
    if unrestricted && spec.dirs.len() > 1 {
        let extra: Vec<String> = spec.dirs[1..]
            .iter()
            .map(|d| d.to_string_lossy().to_string())
            .collect();
        params["additionalDirectories"] = json!(extra);
    }
    let mut text = spec.protocol_prompt.clone().unwrap_or_default();
    if !unrestricted && !spec.dirs.is_empty() {
        let dirs: Vec<String> = spec.dirs.iter().map(|d| d.display().to_string()).collect();
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str(&format!(
            "Your working directory is an empty private folder; it is not the workspace. The \
             workspace you work in is: {}. Use absolute paths for every file operation.",
            dirs.join(", ")
        ));
    }
    if !text.is_empty() {
        params["_meta"] = json!({"antigravity": {"systemPrompt": {"append": text}}});
    }
    params
}

async fn remove_private_cwd(path: &Path) {
    // The process must have released its cwd; Windows can take a moment.
    for _ in 0..10 {
        if !path.exists() || std::fs::remove_dir_all(path).is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tracing::debug!("could not remove an AGY private folder");
}

/// Where a starting session's client is kept, so [`StartGuard`] can kill it.
type ClientSlot = Arc<std::sync::Mutex<Option<Arc<AcpClient>>>>;

/// Cleans up after a `start` that is dropped before it ends (the supervisor's start timeout drops
/// the future): kills the process and removes the private folder. Disarmed once `start` has
/// returned, whatever the result, because it cleans up its own errors.
struct StartGuard {
    private_cwd: Option<PathBuf>,
    client: ClientSlot,
    armed: bool,
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let client = self.client.lock().unwrap_or_else(|e| e.into_inner()).take();
        let private = self.private_cwd.take();
        let cleanup = async move {
            if let Some(client) = client {
                client.kill().await;
            }
            if let Some(path) = private {
                remove_private_cwd(&path).await;
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(cleanup);
            }
            Err(_) => tracing::debug!("no runtime to clean up a dropped AGY start"),
        }
    }
}

/// Every path an AGY permission request names: `toolCall.rawInput` string fields whose name
/// contains `path`, `file` or `dir` (any case), `toolCall.locations[].path`, and the forms the
/// policy engine already collects. Never the title.
fn request_paths(params: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |p: String| {
        if !out.contains(&p) {
            out.push(p);
        }
    };
    let call = params.get("toolCall").unwrap_or(params);
    if let Some(raw) = call.get("rawInput").and_then(Value::as_object) {
        for (key, value) in raw {
            let lower = key.to_ascii_lowercase();
            if ["path", "file", "dir"].iter().any(|n| lower.contains(n))
                && let Some(s) = value.as_str()
            {
                push(s.to_string());
            }
        }
    }
    if let Some(items) = call.get("locations").and_then(Value::as_array) {
        for item in items {
            if let Some(p) = item.get("path").and_then(Value::as_str) {
                push(p.to_string());
            }
        }
    }
    for p in policy::collect_acp_paths(params) {
        push(p);
    }
    out
}

/// Turn one `session/request_permission` into the policy engine's terms.
pub fn permission_request(params: &Value) -> PermissionRequest {
    let mut req = PermissionRequest::from_acp(params);
    req.paths = request_paths(params);
    req
}

/// The first offered option of `kind`.
fn option_of_kind<'a>(options: &'a [Value], kind: &str) -> Option<&'a str> {
    options
        .iter()
        .find(|o| o.get("kind").and_then(Value::as_str) == Some(kind))
        .and_then(|o| o.get("optionId").and_then(Value::as_str))
}

/// AGY's own tools by policy, as plain descriptions for the protocol prompt (AGY's native tool
/// names are not all known). Mirrors what `agy_answer_mode` lets through.
pub fn agy_own_tools(policy_level: PolicyLevel) -> Vec<&'static str> {
    let mut tools = Vec::new();
    if policy_level >= PolicyLevel::ReadOnly {
        tools.extend(["file reading", "file search", "web search"]);
    }
    if policy_level >= PolicyLevel::All {
        tools.push("file editing");
    }
    if policy_level >= PolicyLevel::Unrestricted {
        tools.push("commands");
    }
    tools
}

/// Answer one `session/request_permission` (plan §4.5 "Answering AGY"): the policy decides, and
/// an **offered** option is picked by `kind`, never by id. If the decision is to allow but no
/// `allow_once` is offered, it rejects; if no `reject_once` is offered either, the outcome is
/// `cancelled`. Every request gets an answer.
pub fn answer_permission(policy_level: PolicyLevel, dirs: &[PathBuf], params: &Value) -> Value {
    answer_permission_checked(policy_level, dirs, params).0
}

fn permission_kind_label(kind: &policy::PermissionKind) -> &str {
    use policy::PermissionKind;
    match kind {
        PermissionKind::Read => "read",
        PermissionKind::Search => "search",
        PermissionKind::Edit => "edit",
        PermissionKind::Delete => "delete",
        PermissionKind::Move => "move",
        PermissionKind::Fetch => "fetch",
        PermissionKind::WebSearch => "web_search",
        PermissionKind::Execute => "execute",
        PermissionKind::SwitchMode => "switch_mode",
        PermissionKind::Other => "other",
        PermissionKind::Unknown(s) if s.is_empty() || s.contains(['/', '\\']) => "unknown",
        PermissionKind::Unknown(s) => s.as_str(),
    }
}

fn answer_permission_checked(
    policy_level: PolicyLevel,
    dirs: &[PathBuf],
    params: &Value,
) -> (Value, Option<String>) {
    let req = permission_request(params);
    let allow = match agy_answer_mode(policy_level) {
        AgyAnswerMode::RejectAll => false,
        AgyAnswerMode::AllowAll => true,
        AgyAnswerMode::PolicyEngine => policy::decide(policy_level, dirs, &req).is_allow(),
    };
    let options: Vec<Value> = params
        .get("options")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let allow_id = if allow {
        option_of_kind(&options, "allow_once")
    } else {
        None
    };
    let (chosen, allowed) = match allow_id {
        Some(id) => (Some(id), true),
        None => (option_of_kind(&options, "reject_once"), false),
    };
    tracing::debug!(kind = ?req.kind, allowed, "agy permission decision");
    let response = match chosen {
        Some(id) => json!({"outcome": {"outcome": "selected", "optionId": id}}),
        None => json!({"outcome": {"outcome": "cancelled"}}),
    };
    let rejected_kind = (!allowed).then(|| permission_kind_label(&req.kind).to_string());
    (response, rejected_kind)
}

/// How the text of a turn is released to the client. Text that is empty so far, or starts with
/// the `⚠` of a failed model call, is held until the response shows which it is; any other text
/// goes out at once.
#[derive(Default)]
struct TextGate {
    all: String,
    held: String,
    released: bool,
}

impl TextGate {
    /// Feed a chunk; returns the text to emit now.
    fn push(&mut self, chunk: &str) -> Option<String> {
        self.all.push_str(chunk);
        if self.released {
            return Some(chunk.to_string());
        }
        self.held.push_str(chunk);
        let trimmed = self.held.trim_start();
        if trimmed.is_empty() || trimmed.starts_with(WARNING_SIGN) {
            return None;
        }
        self.released = true;
        Some(std::mem::take(&mut self.held))
    }

    /// At a successful end: whatever is still held was real text.
    fn flush(&mut self) -> Option<String> {
        self.released = true;
        let held = std::mem::take(&mut self.held);
        if held.is_empty() { None } else { Some(held) }
    }

    /// The turn's text, trimmed, for an error message.
    fn error_text(&self) -> String {
        self.all.trim().to_string()
    }

    /// Whether the turn produced no non-whitespace text.
    fn is_empty_text(&self) -> bool {
        self.all.trim().is_empty()
    }
}

/// How a `session/update` is understood.
fn update_kind(params: &Value) -> Option<(&str, &Value)> {
    let update = params.get("update")?;
    Some((update.get("sessionUpdate")?.as_str()?, update))
}

#[async_trait]
impl Adapter for AgyAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Agy
    }

    async fn start(&self, spec: &SessionSpec) -> Result<SessionHandle, BoxError> {
        let started = std::time::Instant::now();
        let (program, mut args) = resolve_command(&self.config.command)?;
        args.push("acp".to_string());
        if spec.tool_policy == PolicyLevel::Unrestricted {
            args.push("--dangerously-skip-permissions".to_string());
        }

        std::fs::create_dir_all(self.profile_dir.join("tmp"))?;

        let id = format!("agy-{:016x}", rand::random::<u64>());
        let (cwd, private_cwd) = if spec.tool_policy == PolicyLevel::Unrestricted {
            let cwd = spec
                .dirs
                .first()
                .cloned()
                .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
            (cwd, None)
        } else {
            let private = self.data_dir.join("work").join(&id);
            std::fs::create_dir_all(&private)?;
            (private.clone(), Some(private))
        };

        let mut guard = StartGuard {
            private_cwd: private_cwd.clone(),
            client: Arc::new(std::sync::Mutex::new(None)),
            armed: true,
        };

        let new_params = session_new_params(spec, &cwd);
        let launch = AgentLaunch {
            program,
            args,
            cwd,
            extra_env: self.extra_env(),
        };
        let rejected_kinds = Arc::new(std::sync::Mutex::new(Vec::new()));

        let (client, acp_session) = match self
            .handshake(spec, &launch, &new_params, &guard.client, &rejected_kinds)
            .await
        {
            Ok(ok) => ok,
            Err(e) => {
                guard.armed = false;
                if let Some(p) = &private_cwd {
                    remove_private_cwd(p).await;
                }
                return Err(e);
            }
        };
        guard.armed = false;

        tracing::info!(
            agent = "agy",
            pid = ?client.pid(),
            elapsed_ms = started.elapsed().as_millis(),
            "session started"
        );
        let session = Arc::new(AgySession {
            client,
            acp_session: std::sync::Mutex::new(acp_session),
            new_params,
            private_cwd,
            turn_lock: tokio::sync::Mutex::new(()),
            rejected_kinds,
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
        session.client.drain_events().await;
        session
            .rejected_kinds
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        struct ClearRejected<'a>(&'a std::sync::Mutex<Vec<String>>);
        impl Drop for ClearRejected<'_> {
            fn drop(&mut self) {
                self.0.lock().unwrap_or_else(|e| e.into_inner()).clear();
            }
        }
        let _clear_rejected = ClearRejected(&session.rejected_kinds);

        let session_id = session.session_id();
        let mut blocks = vec![json!({"type": "text", "text": turn.prompt})];
        for image in &turn.images {
            blocks.push(json!({"type": "image", "mimeType": image.mime_type, "data": image.data}));
        }
        let mut response = session
            .client
            .send_request(
                "session/prompt",
                json!({"sessionId": session_id, "prompt": blocks}),
            )
            .await?;

        let mut gate = TextGate::default();

        let result: Result<Value, AcpError> = loop {
            tokio::select! {
                resp = &mut response => break resp.unwrap_or(Err(AcpError::Closed)),
                event = session.client.next_event() => match event {
                    Some(ev) => self.handle_event(&session_id, ev, &mut gate, &out).await,
                    None => break Err(AcpError::Closed),
                },
            }
        };
        // Updates that were queued before the response are not lost.
        while let Some(ev) = session.client.try_event().await {
            self.handle_event(&session_id, ev, &mut gate, &out).await;
        }

        let fail = |message: String| async {
            let _ = out.send(AgentEvent::Error(message.clone())).await;
            Err::<TurnOutcome, BoxError>(message.into())
        };
        match result {
            Ok(value) => match value.get("stopReason").and_then(Value::as_str) {
                Some("end_turn") => match value.get("usage").filter(|u| !u.is_null()) {
                    Some(usage) => {
                        let rejected = std::mem::take(
                            &mut *session.rejected_kinds.lock().unwrap_or_else(|e| e.into_inner()),
                        );
                        let refusal_line = gate.is_empty_text() && !rejected.is_empty();
                        if refusal_line {
                            let line = format!(
                                "The agent asked to use a tool ({}), and the tool policy for this client refused it.",
                                rejected.join(", ")
                            );
                            let _ = out.send(AgentEvent::TextDelta(line)).await;
                        } else if let Some(text) = gate.flush() {
                            let _ = out.send(AgentEvent::TextDelta(text)).await;
                        }
                        let count = |key: &str| usage.get(key).and_then(Value::as_u64).unwrap_or(0) as usize;
                        let _ = out
                            .send(AgentEvent::Usage {
                                prompt_tokens: count("inputTokens"),
                                completion_tokens: count("outputTokens"),
                            })
                            .await;
                        Ok(TurnOutcome {
                            finish_reason: "stop".to_string(),
                            tool_calls: Vec::new(),
                            refusal_line,
                        })
                    }
                    None => {
                        // A failed model call looks like a normal reply (S0 10b).
                        let text = gate.error_text();
                        fail(if text.is_empty() {
                            "the agent ended the turn without a result".to_string()
                        } else {
                            text
                        })
                        .await
                    }
                },
                Some("cancelled") => Ok(TurnOutcome {
                    finish_reason: "stop".to_string(),
                    tool_calls: Vec::new(),
                    ..Default::default()
                }),
                other => {
                    fail(format!(
                        "the agent stopped the turn: {}",
                        other.unwrap_or("no stop reason")
                    ))
                    .await
                }
            },
            Err(AcpError::Closed) => fail("agent process exited mid-turn".to_string()).await,
            Err(e) => fail(e.to_string()).await,
        }
    }

    async fn cancel(&self, s: &SessionHandle) -> Result<(), BoxError> {
        let session = self.session(s)?;
        session
            .client
            .notify("session/cancel", json!({"sessionId": session.session_id()}))
            .await?;
        Ok(())
    }

    async fn stop(&self, s: SessionHandle) -> Result<(), BoxError> {
        let started = std::time::Instant::now();
        let session = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&s.id)
        };
        if let Some(session) = session {
            let pid = session.client.pid();
            session.client.stop().await;
            if let Some(p) = &session.private_cwd {
                remove_private_cwd(p).await;
            }
            tracing::info!(
                agent = "agy",
                pid = ?pid,
                elapsed_ms = started.elapsed().as_millis(),
                "session stopped"
            );
        }
        Ok(())
    }

    async fn new_context(&self, s: &SessionHandle) -> Result<bool, BoxError> {
        let session = self.session(s)?;
        let _turn = session.turn_lock.lock().await;
        session.client.drain_events().await;
        let old = session.session_id();
        let model = self.config.model.clone();
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(self.start_timeout_seconds);
        let created_step = async {
            let created = session
                .client
                .request("session/new", session.new_params.clone())
                .await?;
            let new_id = created
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or("session/new returned no sessionId")?
                .to_string();
            Ok::<String, BoxError>(new_id)
        };
        let new_id = match tokio::time::timeout_at(deadline, created_step).await {
            Ok(Ok(id)) => id,
            // A failure or a timeout: the supervisor restarts the process.
            Ok(Err(_)) | Err(_) => return Ok(false),
        };
        set_default_mode(&session.client, &new_id, deadline).await?;
        let finalize_step = async {
            if let Some(model) = &model {
                session
                    .client
                    .request(
                        "session/set_model",
                        json!({"sessionId": new_id, "modelId": model}),
                    )
                    .await?;
            }
            *session.acp_session.lock().unwrap_or_else(|e| e.into_inner()) = new_id;
            // The old session is closed once the new one works; its failure doesn't matter.
            let _ = session
                .client
                .request("session/close", json!({"sessionId": old}))
                .await;
            Ok::<(), BoxError>(())
        };
        match tokio::time::timeout_at(deadline, finalize_step).await {
            Ok(Ok(())) => Ok(true),
            // A failure or a timeout: the supervisor restarts the process.
            Ok(Err(_)) | Err(_) => Ok(false),
        }
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            input: self
                .config
                .capabilities
                .effective_input(&AgentKind::Agy.default_input()),
            context_tokens: self.config.capabilities.context_tokens,
            recycle_after_turns: self.config.recycle_after_turns,
        }
    }

    /// AGY's every file access is a permission request (decision 6).
    fn confines_paths(&self) -> bool {
        true
    }

    fn is_alive(&self, s: &SessionHandle) -> bool {
        let pid = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).and_then(|sess| sess.client.pid())
        };
        match pid {
            Some(p) => crate::supervisor::job::is_process_alive(p),
            None => false,
        }
    }

    /// The command resolves, and the profile folder exists or its parent does. There is no login
    /// check: AGY's login isn't in the profile (S0 10c), so a failed first turn is the signal.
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
        let parent_ok = self.profile_dir.parent().is_some_and(Path::exists);
        if !self.profile_dir.exists() && !parent_ok {
            return unhealthy(format!(
                "profile directory parent does not exist: {}",
                self.profile_dir.display()
            ));
        }
        Health {
            available: true,
            message: None,
        }
    }
}

impl AgyAdapter {
    /// Handle one notification during a turn.
    async fn handle_event(
        &self,
        session_id: &str,
        event: Incoming,
        gate: &mut TextGate,
        out: &mpsc::Sender<AgentEvent>,
    ) {
        let Incoming::Notification { method, params } = event else {
            tracing::debug!("agy sent a line that was not JSON");
            return;
        };
        if method != "session/update" {
            return;
        }
        if let Some(sid) = params.get("sessionId").and_then(Value::as_str)
            && sid != session_id
        {
            return;
        }
        let Some((kind, update)) = update_kind(&params) else {
            return;
        };
        match kind {
            "agent_message_chunk" => {
                let text = update.pointer("/content/text").and_then(Value::as_str);
                let is_text = update.pointer("/content/type").and_then(Value::as_str) == Some("text");
                if let (true, Some(text)) = (is_text, text)
                    && let Some(emit) = gate.push(text)
                {
                    let _ = out.send(AgentEvent::TextDelta(emit)).await;
                }
            }
            "tool_call" | "tool_call_update" => {
                if let Some(name) = update.get("name").and_then(Value::as_str) {
                    let _ = out.send(AgentEvent::ToolActivity(name.to_string())).await;
                }
            }
            // `user_message_chunk`, `agent_thought_chunk` and the rest are never text.
            _ => {}
        }
    }
}
