//! The Pi agent adapter (rpc transport over stdio).

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use crate::config::AgentConfig;
use crate::keys::KeyResolver;
use crate::process::{AgentLaunch, AgentProcess, resolve_command, resolve_pi_launch_command, spawn_agent};

/// Package name of an `npm:` extension spec, without a version suffix.
/// `npm:name@1.2.3` -> `name`; `npm:@scope/name@1.2.3` -> `@scope/name`.
/// Returns `None` for non-npm specs, empty names, or unsafe names (`..`, backslash,
/// absolute path).
pub fn npm_package_name(spec: &str) -> Option<&str> {
    let rest = spec.strip_prefix("npm:")?;
    // A leading `@` is the scope, so look for the version separator after it.
    let search_from = usize::from(rest.starts_with('@'));
    let name = match rest[search_from..].find('@') {
        Some(i) => &rest[..search_from + i],
        None => rest,
    };
    if name.is_empty() || name == "@" || name.contains('\\') || name.contains(':') {
        return None;
    }
    if name.starts_with('/') || name.split('/').any(|part| part == "..") {
        return None;
    }
    // A scoped name needs its `/name` half; the unscoped form must not have a slash.
    match (name.starts_with('@'), name.matches('/').count()) {
        (true, 1) | (false, 0) => {}
        _ => return None,
    }
    if name.ends_with('/') || name.starts_with("@/") {
        return None;
    }
    // npm's name grammar, per part (scope without its `@`, and the name). Rejecting
    // uppercase, trailing dots/spaces and dot-only names also stops Windows aliasing.
    let valid_part = |part: &str| {
        !part.is_empty()
            && !part.starts_with(['.', '_'])
            && !part.ends_with('.')
            && part
                .chars()
                .all(|c| matches!(c, 'a'..='z' | '0'..='9' | '.' | '_' | '~' | '-'))
    };
    let parts_ok = match name.strip_prefix('@') {
        Some(scoped) => scoped.split('/').all(valid_part),
        None => valid_part(name),
    };
    if !parts_ok {
        return None;
    }
    Some(name)
}

/// True when `spec` is an `npm:` extension whose package is already installed in the
/// profile (`<profile_dir>/npm/node_modules/<package>` is a directory). Metadata check only.
pub fn satisfied_by_profile(profile_dir: &Path, spec: &str) -> bool {
    let Some(name) = npm_package_name(spec) else {
        return false;
    };
    profile_dir.join("npm").join("node_modules").join(name).is_dir()
}

/// Writes Pi's `models.json` and `mcp.json` into `profile_dir`.
///
/// Both files are written atomically via temporary files in `profile_dir` and renamed into place,
/// preserving existing files such as `auth.json`.
pub fn write_profile_files(
    profile_dir: &Path,
    provider: &str,
    model: &str,
    base_url: Option<&str>,
    has_key: bool,
) -> Result<(), io::Error> {
    fs::create_dir_all(profile_dir)?;

    let base_url_given = base_url.is_some();
    let base_url = base_url.unwrap_or("https://ollama.com/v1");

    // Build models.json
    // Ollama, or a caller-given base URL: a full custom provider block. Any other provider is a
    // Pi built-in, which keeps its own base URL and model list: only its key is overridden.
    let providers_map = if provider == "ollama" || base_url_given {
        let mut provider_obj = serde_json::json!({
            "baseUrl": base_url,
            "api": "openai-completions",
            "models": [
                {
                    "id": model,
                    "input": ["text"],
                    "reasoning": true,
                    "compat": {
                        "supportsDeveloperRole": false
                    }
                }
            ]
        });

        if has_key {
            provider_obj["apiKey"] = serde_json::json!("$GATEWAY_PROVIDER_KEY");
        }

        serde_json::json!({
            provider: provider_obj
        })
    } else if has_key {
        serde_json::json!({
            provider: { "apiKey": "$GATEWAY_PROVIDER_KEY" }
        })
    } else {
        serde_json::json!({})
    };

    let models_json = serde_json::json!({
        "providers": providers_map
    });

    let models_content = serde_json::to_string_pretty(&models_json)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    write_atomic(profile_dir, "models.json", &models_content)?;

    // Build mcp.json
    let mcp_json = serde_json::json!({
        "mcpServers": {}
    });
    let mcp_content =
        serde_json::to_string_pretty(&mcp_json).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    write_atomic(profile_dir, "mcp.json", &mcp_content)?;

    Ok(())
}

fn write_atomic(dir: &Path, file_name: &str, content: &str) -> Result<(), io::Error> {
    let rand_suffix: u64 = rand::random();
    let tmp_path = dir.join(format!(".{file_name}.{rand_suffix}.tmp"));
    let target_path = dir.join(file_name);

    fs::write(&tmp_path, content)?;
    if let Err(_e) = fs::rename(&tmp_path, &target_path) {
        let _ = fs::remove_file(&target_path);
        if let Err(rename_err) = fs::rename(&tmp_path, &target_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(rename_err);
        }
    }

    Ok(())
}

#[derive(Clone)]
struct PiSession {
    process: Arc<AgentProcess>,
}

/// The Pi agent adapter running over RPC stdio framing.
pub struct PiAdapter {
    config: AgentConfig,
    key_resolver: Arc<KeyResolver>,
    profile_dir: PathBuf,
    start_timeout_seconds: u64,
    sessions: Arc<std::sync::Mutex<HashMap<String, PiSession>>>,
}

impl PiAdapter {
    pub fn new(
        config: AgentConfig,
        data_dir: &Path,
        key_resolver: Arc<KeyResolver>,
        start_timeout_seconds: u64,
    ) -> Self {
        let profile_dir = config.resolve_profile_dir("pi", data_dir);
        Self {
            config,
            key_resolver,
            profile_dir,
            start_timeout_seconds,
            sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    pub fn with_profile_dir(
        config: AgentConfig,
        profile_dir: PathBuf,
        key_resolver: Arc<KeyResolver>,
        start_timeout_seconds: u64,
    ) -> Self {
        Self {
            config,
            key_resolver,
            profile_dir,
            start_timeout_seconds,
            sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl Adapter for PiAdapter {
    fn kind(&self) -> AgentKind {
        AgentKind::Pi
    }

    async fn start(
        &self,
        spec: &SessionSpec,
    ) -> Result<SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
        let start_time = std::time::Instant::now();
        // 1. Resolve the key (`key`, or `key_command` as a command) if one is configured
        let key_opt = match self.config.key_source()? {
            Some(source) => Some(self.key_resolver.resolve_source(&source).await?),
            None => None,
        };

        // 2. Write profile files
        let provider = self.config.provider.as_deref().unwrap_or("ollama");
        let model = self.config.model.as_deref().unwrap_or("gemma4:31b-cloud");
        write_profile_files(&self.profile_dir, provider, model, None, key_opt.is_some())?;

        // 3. Resolve launch executable and arguments
        let (cmd_path, prefix_args) = resolve_pi_launch_command(&self.config.command)?;
        let mut all_args = prefix_args;
        all_args.extend(vec![
            "--mode".to_string(),
            "rpc".to_string(),
            "--provider".to_string(),
            provider.to_string(),
            "--model".to_string(),
            model.to_string(),
            "--no-context-files".to_string(),
            "--no-skills".to_string(),
            "--no-prompt-templates".to_string(),
            "--no-session".to_string(),
            "--no-approve".to_string(),
        ]);

        if !self.config.load_profile_extensions {
            all_args.push("--no-extensions".to_string());
        }

        let mut seen_extensions = std::collections::HashSet::new();
        for ext in self.config.extensions.iter().chain(spec.extensions.iter()) {
            if seen_extensions.insert(ext) {
                if self.config.load_profile_extensions && satisfied_by_profile(&self.profile_dir, ext) {
                    tracing::debug!(extension = %ext, "skipping -e: the profile already provides this extension");
                    continue;
                }
                all_args.push("-e".to_string());
                all_args.push(ext.clone());
            }
        }

        if let Some(ref proto) = spec.protocol_prompt {
            all_args.push("--system-prompt".to_string());
            all_args.push(proto.clone());
        }

        let plan = crate::launch::launch_plan(
            crate::launch::NativeAgent::Pi,
            spec.tool_policy,
            self.config.confines_paths,
            &spec.dirs,
        );
        all_args.extend(plan.args);

        let cwd = spec
            .dirs
            .first()
            .cloned()
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

        let mut extra_env = vec![(
            "PI_CODING_AGENT_DIR".to_string(),
            self.profile_dir.to_string_lossy().to_string(),
        )];
        if let Some(key) = key_opt {
            extra_env.push((
                "GATEWAY_PROVIDER_KEY".to_string(),
                key.expose_secret().to_string(),
            ));
        }

        let launch = AgentLaunch {
            program: cmd_path,
            args: all_args,
            cwd,
            extra_env,
        };

        let mut proc = spawn_agent(&launch)?;

        // 4. Readiness check via get_state
        proc.write_line(r#"{"id":"ready","type":"get_state"}"#).await?;
        let timeout_secs = self.start_timeout_seconds;
        let ready_future = async {
            while let Some(msg_res) = proc.next_message().await {
                if let Ok(val) = msg_res
                    && val.get("type").and_then(|v| v.as_str()) == Some("response")
                    && val.get("command").and_then(|v| v.as_str()) == Some("get_state")
                    && val.get("id").and_then(|v| v.as_str()) == Some("ready")
                {
                    if val.get("success").and_then(|v| v.as_bool()) == Some(true) {
                        return Ok(());
                    } else {
                        let err_msg = val
                            .get("error")
                            .and_then(|v| v.as_str())
                            .unwrap_or("get_state failed");
                        return Err(io::Error::other(format!("agent readiness failed: {err_msg}")));
                    }
                }
            }
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "agent exited before ready",
            ))
        };

        tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), ready_future)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "agent readiness timed out"))??;

        let pid = proc.id();
        let elapsed = start_time.elapsed();
        tracing::info!(
            agent = "pi",
            pid = ?pid,
            elapsed_ms = elapsed.as_millis(),
            "session started"
        );

        let id = format!("pi-session-{}", rand::random::<u64>());
        let session = PiSession {
            process: Arc::new(proc),
        };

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
    ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let session = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).cloned().ok_or("pi session not found")?
        };

        let prompt_id = format!("prompt-{}", rand::random::<u64>());
        let prompt_obj = serde_json::json!({
            "id": prompt_id,
            "type": "prompt",
            "message": turn.prompt,
        });

        session
            .process
            .write_line_shared(&serde_json::to_string(&prompt_obj)?)
            .await?;

        let mut turn_error: Option<String> = None;

        while let Some(msg_res) = session.process.next_message_shared().await {
            let val = match msg_res {
                Ok(v) => v,
                Err(e) => {
                    let err_str = e.to_string();
                    let _ = out.send(AgentEvent::Error(err_str.clone())).await;
                    turn_error = Some(err_str);
                    continue;
                }
            };

            let msg_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
            match msg_type {
                "response" => {
                    let cmd = val.get("command").and_then(|v| v.as_str()).unwrap_or("");
                    if cmd == "prompt" {
                        let success = val.get("success").and_then(|v| v.as_bool()).unwrap_or(false);
                        if !success {
                            let err_msg = val
                                .get("error")
                                .and_then(|v| v.as_str())
                                .unwrap_or("prompt failed");
                            let _ = out.send(AgentEvent::Error(err_msg.to_string())).await;
                            return Err(err_msg.into());
                        }
                        let disposition = val
                            .pointer("/data/disposition")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        if disposition != "started" {
                            // Turn ends immediately on non-"started" disposition (e.g. "handled")
                            if let Some(err) = turn_error {
                                return Err(err.into());
                            }
                            return Ok(TurnOutcome {
                                finish_reason: "stop".to_string(),
                                tool_calls: Vec::new(),
                                ..Default::default()
                            });
                        }
                    }
                }
                "message_update" => {
                    if let Some(event_type) = val
                        .pointer("/assistantMessageEvent/type")
                        .and_then(|v| v.as_str())
                        && event_type == "text_delta"
                        && let Some(delta) = val
                            .pointer("/assistantMessageEvent/delta")
                            .and_then(|v| v.as_str())
                    {
                        let _ = out.send(AgentEvent::TextDelta(delta.to_string())).await;
                    }
                }
                "tool_execution_start" | "tool_execution_update" | "tool_execution_end" => {
                    if let Some(tool_name) = val.get("toolName").and_then(|v| v.as_str()) {
                        let _ = out.send(AgentEvent::ToolActivity(tool_name.to_string())).await;
                    }
                }
                "message_end" => {
                    if let Some(stop_reason) = val.pointer("/message/stopReason").and_then(|v| v.as_str())
                        && stop_reason == "error"
                    {
                        let err_msg = val
                            .pointer("/message/errorMessage")
                            .and_then(|v| v.as_str())
                            .unwrap_or("agent message error");
                        let _ = out.send(AgentEvent::Error(err_msg.to_string())).await;
                        turn_error = Some(err_msg.to_string());
                    }
                }
                "agent_end" => {
                    // agent_end is NOT the end of turn; wait for agent_settled
                }
                "agent_settled" => {
                    if let Some(err) = turn_error {
                        return Err(err.into());
                    }
                    return Ok(TurnOutcome {
                        finish_reason: "stop".to_string(),
                        tool_calls: Vec::new(),
                        ..Default::default()
                    });
                }
                _ => {}
            }
        }

        let _ = out
            .send(AgentEvent::Error("agent process exited mid-turn".to_string()))
            .await;
        Err("agent process exited mid-turn".into())
    }

    async fn cancel(&self, s: &SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let session = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).cloned().ok_or("pi session not found")?
        };

        let abort_obj = serde_json::json!({
            "id": format!("abort-{}", rand::random::<u64>()),
            "type": "abort"
        });
        session
            .process
            .write_line_shared(&serde_json::to_string(&abort_obj)?)
            .await?;

        Ok(())
    }

    async fn stop(&self, s: SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let start_time = std::time::Instant::now();
        let session = {
            let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(&s.id)
        };
        if let Some(session) = session {
            let pid = session.process.id();
            let _ = session.process.stop_shared().await;
            let elapsed = start_time.elapsed();
            tracing::info!(
                agent = "pi",
                pid = ?pid,
                elapsed_ms = elapsed.as_millis(),
                "session stopped"
            );
        }
        Ok(())
    }

    async fn new_context(&self, s: &SessionHandle) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let session = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&s.id).cloned().ok_or("pi session not found")?
        };

        let msg_obj = serde_json::json!({
            "id": format!("new-session-{}", rand::random::<u64>()),
            "type": "new_session"
        });
        session
            .process
            .write_line_shared(&serde_json::to_string(&msg_obj)?)
            .await?;

        let timeout_duration = std::time::Duration::from_secs(self.start_timeout_seconds);
        let fut = async {
            while let Some(msg_res) = session.process.next_message_shared().await {
                let val = msg_res?;
                if val.get("type").and_then(|v| v.as_str()) == Some("response")
                    && val.get("command").and_then(|v| v.as_str()) == Some("new_session")
                {
                    let success = val.get("success").and_then(|v| v.as_bool()).unwrap_or(false);
                    let cancelled = val
                        .pointer("/data/cancelled")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    return Ok(success && !cancelled);
                }
            }
            Ok(false)
        };

        match tokio::time::timeout(timeout_duration, fut).await {
            Ok(res) => res,
            Err(_) => Ok(false),
        }
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            input: self
                .config
                .capabilities
                .effective_input(&AgentKind::Pi.default_input()),
            context_tokens: self.config.capabilities.context_tokens,
            recycle_after_turns: self.config.recycle_after_turns,
        }
    }

    fn confines_paths(&self) -> bool {
        self.config.confines_paths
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

    async fn health(&self) -> Health {
        // Health check must not write: report healthy if the folder exists or its nearest
        // existing parent is writable-looking; don't create it.
        let mut curr = self.profile_dir.as_path();
        while !curr.exists() {
            if let Some(parent) = curr.parent() {
                curr = parent;
            } else {
                return Health {
                    available: false,
                    message: Some(format!(
                        "profile directory parent does not exist: {}",
                        self.profile_dir.display()
                    )),
                };
            }
        }
        if !curr.is_dir() {
            return Health {
                available: false,
                message: Some(format!(
                    "profile directory path '{}' is not a directory",
                    curr.display()
                )),
            };
        }
        if let Ok(meta) = fs::metadata(curr) {
            if meta.permissions().readonly() {
                return Health {
                    available: false,
                    message: Some(format!(
                        "profile directory ancestor '{}' is read-only",
                        curr.display()
                    )),
                };
            }
        } else {
            return Health {
                available: false,
                message: Some(format!(
                    "cannot read metadata for profile directory ancestor '{}'",
                    curr.display()
                )),
            };
        }

        if let Ok(Some(crate::keys::KeySource::Command(ref cmd))) = self.config.key_source() {
            match resolve_command(cmd) {
                Ok((exe, args)) => {
                    if exe.to_string_lossy() == "node" {
                        let path_var = std::env::var_os("PATH").unwrap_or_default();
                        let mut node_found = false;
                        for dir in std::env::split_paths(&path_var) {
                            if dir.join("node.exe").exists() || dir.join("node").exists() {
                                node_found = true;
                                break;
                            }
                        }
                        if !node_found {
                            return Health {
                                available: false,
                                message: Some("'node' not found on PATH for key command".to_string()),
                            };
                        }
                        for arg in &args {
                            if arg.ends_with(".js") && !Path::new(arg).exists() {
                                return Health {
                                    available: false,
                                    message: Some(format!("key script '{arg}' does not exist")),
                                };
                            }
                        }
                    } else if exe.to_string_lossy() == "cmd.exe" {
                        for arg in &args {
                            if (arg.ends_with(".cmd") || arg.ends_with(".bat")) && !Path::new(arg).exists() {
                                return Health {
                                    available: false,
                                    message: Some(format!("key script '{arg}' does not exist")),
                                };
                            }
                        }
                    } else if !exe.exists() {
                        return Health {
                            available: false,
                            message: Some(format!(
                                "key command executable '{}' does not exist",
                                exe.display()
                            )),
                        };
                    }
                }
                Err(e) => {
                    return Health {
                        available: false,
                        message: Some(format!("failed to resolve key command '{cmd}': {e}")),
                    };
                }
            }
        }

        match resolve_pi_launch_command(&self.config.command) {
            Ok((exe, args)) => {
                if exe.to_string_lossy() == "node" {
                    let path_var = std::env::var_os("PATH").unwrap_or_default();
                    let mut node_found = false;
                    for dir in std::env::split_paths(&path_var) {
                        if dir.join("node.exe").exists() || dir.join("node").exists() {
                            node_found = true;
                            break;
                        }
                    }
                    if !node_found {
                        return Health {
                            available: false,
                            message: Some("'node' not found on PATH".to_string()),
                        };
                    }
                } else if !exe.exists() {
                    return Health {
                        available: false,
                        message: Some(format!("command executable '{}' does not exist", exe.display())),
                    };
                }

                for arg in &args {
                    if arg.ends_with("cli.js") && !Path::new(arg).exists() {
                        return Health {
                            available: false,
                            message: Some(format!("cli.js '{arg}' does not exist")),
                        };
                    }
                }
            }
            Err(e) => {
                return Health {
                    available: false,
                    message: Some(format!(
                        "failed to resolve command '{}': {e}",
                        self.config.command
                    )),
                };
            }
        }

        Health {
            available: true,
            message: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn npm_package_name_parses() {
        assert_eq!(npm_package_name("npm:pi-antigravity"), Some("pi-antigravity"));
        assert_eq!(
            npm_package_name("npm:pi-antigravity@1.0.0"),
            Some("pi-antigravity")
        );
        assert_eq!(npm_package_name("npm:@scope/ext"), Some("@scope/ext"));
        assert_eq!(npm_package_name("npm:@scope/ext@2"), Some("@scope/ext"));
        assert_eq!(npm_package_name("local:my-extension"), None);
        assert_eq!(npm_package_name("/abs/path"), None);
        assert_eq!(npm_package_name("npm:"), None);
        assert_eq!(npm_package_name("npm:@scope"), None);
    }

    #[test]
    fn npm_package_name_rejects_unsafe() {
        assert_eq!(npm_package_name("npm:../evil"), None);
        assert_eq!(npm_package_name("npm:a/../b"), None);
        assert_eq!(npm_package_name("npm:..\\evil"), None);
        assert_eq!(npm_package_name("npm:/etc/passwd"), None);
        assert_eq!(npm_package_name("npm:C:/x"), None);
        assert_eq!(npm_package_name("npm:@scope/../x"), None);
    }

    #[test]
    fn npm_package_name_enforces_npm_grammar() {
        for spec in [
            "npm:.",
            "npm:...",
            "npm:.. ",
            "npm:@scope/..",
            "npm:@scope/.",
            "npm:@scope/.. ",
            "npm:Pi-Antigravity",
            "npm:pi-antigravity ",
            "npm:pi-antigravity.",
            "npm:@Scope/ext",
            "npm:@scope/Ext",
            "npm:_hidden",
            "npm:.hidden",
            "npm:@_scope/ext",
            "npm:@scope/_ext",
        ] {
            assert_eq!(npm_package_name(spec), None, "{spec:?} must be rejected");
        }
        assert_eq!(npm_package_name("npm:a.b_c~d-1"), Some("a.b_c~d-1"));
        assert_eq!(
            npm_package_name("npm:@my-scope/ext.js@1"),
            Some("@my-scope/ext.js")
        );
    }

    #[test]
    fn satisfied_by_profile_checks_directory() {
        let temp = tempfile::tempdir().expect("temp dir");
        let nm = temp.path().join("npm/node_modules");
        fs::create_dir_all(nm.join("pi-antigravity")).unwrap();
        fs::create_dir_all(nm.join("@scope/ext")).unwrap();
        fs::write(nm.join("afile"), "x").unwrap();
        assert!(satisfied_by_profile(temp.path(), "npm:pi-antigravity@1.0.0"));
        assert!(satisfied_by_profile(temp.path(), "npm:@scope/ext@2"));
        assert!(!satisfied_by_profile(temp.path(), "npm:missing"));
        assert!(
            !satisfied_by_profile(temp.path(), "npm:afile"),
            "a file is not a package dir"
        );
        assert!(!satisfied_by_profile(temp.path(), "local:pi-antigravity"));
        assert!(!satisfied_by_profile(
            temp.path(),
            "npm:../npm/node_modules/pi-antigravity"
        ));
    }
}
