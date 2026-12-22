//! Agent process management: spawning, environment allowlist, stdio framing, and stop (plan §4.5; brief #006 decisions 2 and 5).
//!
//! Spawns real agent processes (or test fakes) with strict isolation:
//! - Full environment wipe (`env_clear()`) keeping only allowlisted variables plus agent-specific ones.
//! - Direct process spawning without shells or `cmd.exe` to avoid argument mangling.
//! - Piped stdio with background stderr draining (logging counts/lengths only, never content).
//! - Line-delimited JSON framing on stdout with an 8 MiB line limit.
//! - Orderly shutdown: stdin EOF, 2-second grace period, then SIGKILL/TerminateProcess fallback.

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::AsyncBufReadExt;
use tokio::sync::mpsc;

/// Environment variables allowed to pass through from the host to agent processes.
pub const ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "SystemRoot",
    "SystemDrive",
    "COMSPEC",
    "PATHEXT",
    "TEMP",
    "TMP",
    "NUMBER_OF_PROCESSORS",
];

/// Maximum allowed length for a single stdout line (8 MiB).
pub const MAX_STDOUT_LINE_BYTES: usize = 8 * 1024 * 1024;

/// Errors that can occur during process launching, communication, or termination.
#[derive(Debug, thiserror::Error)]
pub enum ProcessError {
    #[error("command not found: {0}")]
    CommandNotFound(String),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("stdout line exceeds 8 MiB limit ({0} bytes)")]
    LineTooLong(usize),
    #[error("invalid JSON on stdout line ({length} bytes): {error}")]
    InvalidJson { error: String, length: usize },
    #[error("child process stdout was not piped")]
    MissingStdout,
    #[error("child process stderr was not piped")]
    MissingStderr,
    #[error("process stdin is closed")]
    StdinClosed,
}

/// Specifications for launching an agent process.
#[derive(Debug, Clone)]
pub struct AgentLaunch {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub extra_env: Vec<(String, String)>,
}

/// A running agent process.
pub struct AgentProcess {
    child: std::sync::Arc<tokio::sync::Mutex<tokio::process::Child>>,
    stdin: std::sync::Arc<tokio::sync::Mutex<Option<tokio::process::ChildStdin>>>,
    stdout_rx: tokio::sync::Mutex<mpsc::Receiver<Result<serde_json::Value, ProcessError>>>,
    pid: Option<u32>,
    /// The agent's own kill-on-close job object: the process and every process it starts. Ending
    /// the job ends the tree; dropping it (with the process) does the same.
    job: Option<crate::supervisor::job::JobGuard>,
}

impl AgentProcess {
    /// End every process the agent started (and the agent, if it is still there).
    fn end_tree(&self) {
        if let Some(job) = &self.job {
            job.terminate();
        }
    }

    /// The OS process ID if available.
    pub fn id(&self) -> Option<u32> {
        self.pid
    }

    /// Access the shared stdin handle for writing out-of-band commands (e.g. abort during turn).
    pub fn stdin_handle(&self) -> std::sync::Arc<tokio::sync::Mutex<Option<tokio::process::ChildStdin>>> {
        self.stdin.clone()
    }

    /// Write a single line of text to the child process's stdin.
    pub async fn write_line(&mut self, line: &str) -> Result<(), ProcessError> {
        self.write_line_shared(line).await
    }

    /// Write a single line of text through a shared reference.
    pub async fn write_line_shared(&self, line: &str) -> Result<(), ProcessError> {
        use tokio::io::AsyncWriteExt;
        let mut guard = self.stdin.lock().await;
        if let Some(stdin) = guard.as_mut() {
            stdin.write_all(line.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await?;
            Ok(())
        } else {
            Err(ProcessError::StdinClosed)
        }
    }

    /// Close the child process's standard input to request an orderly exit.
    pub fn close_stdin(&self) {
        if let Ok(mut guard) = self.stdin.try_lock() {
            drop(guard.take());
        } else {
            let handle = self.stdin.clone();
            tokio::spawn(async move {
                let mut guard = handle.lock().await;
                drop(guard.take());
            });
        }
    }

    /// Receive the next framed JSON message from the child process's stdout.
    pub async fn next_message(&mut self) -> Option<Result<serde_json::Value, ProcessError>> {
        self.next_message_shared().await
    }

    /// Receive the next framed JSON message through a shared reference.
    pub async fn next_message_shared(&self) -> Option<Result<serde_json::Value, ProcessError>> {
        let mut rx = self.stdout_rx.lock().await;
        rx.recv().await
    }

    /// Wait for the child process to exit.
    pub async fn wait(&mut self) -> Result<std::process::ExitStatus, ProcessError> {
        let mut child = self.child.lock().await;
        Ok(child.wait().await?)
    }

    /// Request an orderly shutdown: close stdin, wait up to 2 seconds, then kill.
    pub async fn stop(&mut self) -> Result<std::process::ExitStatus, ProcessError> {
        self.stop_shared().await
    }

    /// Request an orderly shutdown through a shared reference.
    pub async fn stop_shared(&self) -> Result<std::process::ExitStatus, ProcessError> {
        self.close_stdin();
        let mut child = self.child.lock().await;
        let status = match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
            Ok(res) => res?,
            Err(_) => {
                let _ = child.kill().await;
                child.wait().await?
            }
        };
        // Whatever the agent left running goes too.
        self.end_tree();
        Ok(status)
    }

    /// Immediately terminate the child process.
    pub async fn kill(&self) -> Result<(), ProcessError> {
        self.close_stdin();
        let mut child = self.child.lock().await;
        let _ = child.kill().await;
        self.end_tree();
        Ok(())
    }
}

/// Resolve how a Pi command should be launched (Decision 2).
///
/// - `"pi"`, or any name with no path: find `pi.cmd` (or `<name>.cmd`) on `PATH`,
///   then return `("node", ["<folder>/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js"])`.
/// - A path ending in `.js`: return `("node", ["<path>"])`.
/// - Any other path: return `("<path>", [])`.
pub fn resolve_pi_launch_command(command: &str) -> Result<(PathBuf, Vec<String>), ProcessError> {
    let has_path_separator = command.contains('/') || command.contains('\\');

    if !has_path_separator {
        let path_var = std::env::var_os("PATH").unwrap_or_default();
        let target_cmd_name = if command.to_ascii_lowercase().ends_with(".cmd") {
            command.to_string()
        } else {
            format!("{command}.cmd")
        };

        for dir in std::env::split_paths(&path_var) {
            let cmd_path = dir.join(&target_cmd_name);
            if cmd_path.exists() {
                let bundle_path = dir
                    .join("node_modules")
                    .join("@earendil-works")
                    .join("pi-coding-agent")
                    .join("dist")
                    .join("bundle")
                    .join("cli.js");
                return Ok((
                    PathBuf::from("node"),
                    vec![bundle_path.to_string_lossy().to_string()],
                ));
            }
        }
        return Err(ProcessError::CommandNotFound(format!(
            "'{target_cmd_name}' not found on PATH"
        )));
    }

    if command.ends_with(".js") {
        return Ok((PathBuf::from("node"), vec![command.to_string()]));
    }

    Ok((PathBuf::from(command), Vec::new()))
}

/// Backwards-compatible alias for [`resolve_pi_launch_command`].
pub use resolve_pi_launch_command as resolve_launch_command;

/// Resolve a generic command (such as a `key_command`).
///
/// - A `.js` path: `node <path>`.
/// - A bare name: look up `X.exe` then `X.cmd`/`X.bat` on `PATH` and run it as-is
///   (a `.cmd`/`.bat` through `cmd.exe /d /c`).
/// - Any other path: run as-is (a `.cmd`/`.bat` through `cmd.exe /d /c`).
pub fn resolve_command(command: &str) -> Result<(PathBuf, Vec<String>), ProcessError> {
    if command.ends_with(".js") {
        return Ok((PathBuf::from("node"), vec![command.to_string()]));
    }

    let has_path_separator = command.contains('/') || command.contains('\\');

    if !has_path_separator {
        let path_var = std::env::var_os("PATH").unwrap_or_default();
        let lower = command.to_ascii_lowercase();

        if lower.ends_with(".exe") {
            for dir in std::env::split_paths(&path_var) {
                let p = dir.join(command);
                if p.exists() {
                    return Ok((p, Vec::new()));
                }
            }
            return Err(ProcessError::CommandNotFound(format!(
                "'{command}' not found on PATH"
            )));
        }

        if lower.ends_with(".cmd") || lower.ends_with(".bat") {
            for dir in std::env::split_paths(&path_var) {
                let p = dir.join(command);
                if p.exists() {
                    return Ok((
                        PathBuf::from("cmd.exe"),
                        vec![
                            "/d".to_string(),
                            "/c".to_string(),
                            p.to_string_lossy().to_string(),
                        ],
                    ));
                }
            }
            return Err(ProcessError::CommandNotFound(format!(
                "'{command}' not found on PATH"
            )));
        }

        // Look up X.exe first across PATH
        for dir in std::env::split_paths(&path_var) {
            let exe_path = dir.join(format!("{command}.exe"));
            if exe_path.exists() {
                return Ok((exe_path, Vec::new()));
            }
        }

        // Then look up X.cmd / X.bat across PATH
        for dir in std::env::split_paths(&path_var) {
            let cmd_path = dir.join(format!("{command}.cmd"));
            if cmd_path.exists() {
                return Ok((
                    PathBuf::from("cmd.exe"),
                    vec![
                        "/d".to_string(),
                        "/c".to_string(),
                        cmd_path.to_string_lossy().to_string(),
                    ],
                ));
            }
            let bat_path = dir.join(format!("{command}.bat"));
            if bat_path.exists() {
                return Ok((
                    PathBuf::from("cmd.exe"),
                    vec![
                        "/d".to_string(),
                        "/c".to_string(),
                        bat_path.to_string_lossy().to_string(),
                    ],
                ));
            }
        }

        return Err(ProcessError::CommandNotFound(format!(
            "'{command}' not found on PATH"
        )));
    }

    let p = PathBuf::from(command);
    let lower = command.to_ascii_lowercase();
    if lower.ends_with(".cmd") || lower.ends_with(".bat") {
        Ok((
            PathBuf::from("cmd.exe"),
            vec![
                "/d".to_string(),
                "/c".to_string(),
                p.to_string_lossy().to_string(),
            ],
        ))
    } else {
        Ok((p, Vec::new()))
    }
}

/// Spawn an agent process from an [`AgentLaunch`] specification (Decision 5).
pub fn spawn_agent(launch: &AgentLaunch) -> Result<AgentProcess, ProcessError> {
    let mut cmd = tokio::process::Command::new(&launch.program);
    cmd.args(&launch.args);

    cmd.current_dir(&launch.cwd);

    // Environment: wipe everything, apply allowlist, then extra_env
    cmd.env_clear();

    for allow_key in ENV_ALLOWLIST {
        for (k, v) in std::env::vars() {
            if k.eq_ignore_ascii_case(allow_key) {
                cmd.env(&k, &v);
            }
        }
    }

    for (k, v) in &launch.extra_env {
        cmd.env(k, v);
    }

    cmd.stdin(std::process::Stdio::piped());
    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::piped());

    #[cfg(windows)]
    {
        cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
    }
    cmd.kill_on_drop(true);

    let mut child = cmd.spawn()?;

    let stdin = child.stdin.take();
    let stdout = child.stdout.take().ok_or(ProcessError::MissingStdout)?;
    let stderr = child.stderr.take().ok_or(ProcessError::MissingStderr)?;

    // Background stderr drain: counts lines and total bytes, never logs content
    tokio::spawn(async move {
        let mut reader = tokio::io::BufReader::new(stderr).lines();
        let mut line_count = 0usize;
        let mut byte_length = 0usize;
        while let Ok(Some(line)) = reader.next_line().await {
            line_count += 1;
            byte_length += line.len();
        }
        tracing::debug!(line_count, byte_length, "agent stderr drained");
    });

    // Background stdout line framing into JSON objects with bounded buffering
    let (stdout_tx, stdout_rx) = mpsc::channel(64);
    tokio::spawn(async move {
        let mut reader = tokio::io::BufReader::new(stdout);
        let mut buf = Vec::new();
        let mut discarding = false;

        loop {
            let available = match reader.fill_buf().await {
                Ok([]) => {
                    // EOF
                    if !discarding && !buf.is_empty() {
                        let line = String::from_utf8_lossy(&buf);
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            match serde_json::from_str::<serde_json::Value>(trimmed) {
                                Ok(val) => {
                                    let _ = stdout_tx.send(Ok(val)).await;
                                }
                                Err(e) => {
                                    let _ = stdout_tx
                                        .send(Err(ProcessError::InvalidJson {
                                            error: e.to_string(),
                                            length: trimmed.len(),
                                        }))
                                        .await;
                                }
                            }
                        }
                    }
                    break;
                }
                Ok(s) => s,
                Err(e) => {
                    let _ = stdout_tx.send(Err(ProcessError::Io(e))).await;
                    break;
                }
            };

            if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
                let chunk = &available[..=newline_pos];
                let chunk_len = chunk.len();
                if discarding {
                    discarding = false;
                    buf.clear();
                } else if buf.len() + chunk_len > MAX_STDOUT_LINE_BYTES {
                    let total = buf.len() + chunk_len;
                    let _ = stdout_tx.send(Err(ProcessError::LineTooLong(total))).await;
                    buf.clear();
                } else {
                    buf.extend_from_slice(chunk);
                    let line = String::from_utf8_lossy(&buf);
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        match serde_json::from_str::<serde_json::Value>(trimmed) {
                            Ok(val) => {
                                if stdout_tx.send(Ok(val)).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                if stdout_tx
                                    .send(Err(ProcessError::InvalidJson {
                                        error: e.to_string(),
                                        length: trimmed.len(),
                                    }))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    buf.clear();
                }
                reader.consume(chunk_len);
            } else {
                let chunk_len = available.len();
                if discarding {
                    // Skip bytes without allocating until next newline
                } else if buf.len() + chunk_len > MAX_STDOUT_LINE_BYTES {
                    discarding = true;
                    let total = buf.len() + chunk_len;
                    if stdout_tx
                        .send(Err(ProcessError::LineTooLong(total)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    buf.clear();
                    buf.shrink_to_fit();
                } else {
                    buf.extend_from_slice(available);
                }
                reader.consume(chunk_len);
            }
        }
    });

    let pid = child.id();
    // A job object of its own, assigned right after the spawn (a process started in the first
    // instants before this runs is not covered). A failure is logged and the agent runs without.
    let job = match crate::supervisor::job::JobGuard::new_kill_on_close() {
        Ok(job) => match pid.map(|p| job.assign_pid(p)) {
            Some(Ok(())) => Some(job),
            Some(Err(e)) => {
                tracing::warn!("could not put an agent process in its own job: {e}");
                None
            }
            None => None,
        },
        Err(e) => {
            tracing::warn!("could not create a job object for an agent process: {e}");
            None
        }
    };
    Ok(AgentProcess {
        child: std::sync::Arc::new(tokio::sync::Mutex::new(child)),
        stdin: std::sync::Arc::new(tokio::sync::Mutex::new(stdin)),
        stdout_rx: tokio::sync::Mutex::new(stdout_rx),
        pid,
        job,
    })
}
