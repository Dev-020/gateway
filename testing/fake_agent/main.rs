//! Fake agent binary speaking Pi's rpc protocol for process and supervisor tests (Decision 3).
//!
//! Never touches the network. Supports:
//! - Host mode: `--job-host <dir> [--no-job]`
//! - Child mode: `--child <dir>`
//! - Sleep mode: `--sleep <seconds>`
//! - ACP mode: `acp` or `--protocol acp` (see `acp.rs`)
//! - Claude mode: `--protocol claude`, or `-p --input-format stream-json` (see `claude.rs`)
//! - Standard rpc mode: JSON lines over stdin/stdout, handling directives:
//!   echo, `#slow <ms>`, `#ignore-abort`, `#exit`, `#child`, `#env <NAME>`.

mod acp;
mod claude;

use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().collect();

    // 1. Host mode: assigns self to job (unless --no-job), spawns child, writes host.pid, sleeps
    if let Some(idx) = args.iter().position(|a| a == "--job-host") {
        let dir = PathBuf::from(args.get(idx + 1).expect("missing dir after --job-host"));
        let no_job = args.iter().any(|a| a == "--no-job");
        return run_job_host(&dir, no_job);
    }

    // 2. Child mode: writes child.pid, spawns grandchild with --sleep 3600, writes grandchild.pid, sleeps
    if let Some(idx) = args.iter().position(|a| a == "--child") {
        let dir = PathBuf::from(args.get(idx + 1).expect("missing dir after --child"));
        return run_child(&dir);
    }

    // 3. Sleep mode: sleeps for given seconds and exits
    if let Some(idx) = args.iter().position(|a| a == "--sleep") {
        let secs: u64 = args.get(idx + 1).and_then(|s| s.parse().ok()).unwrap_or(60);
        thread::sleep(Duration::from_secs(secs));
        return Ok(());
    }

    // 3b. Commit-memory mode: commits the requested MiB, prints "ready", sleeps until killed
    if let Some(idx) = args.iter().position(|a| a == "--commit-mb") {
        let mb: usize = args.get(idx + 1).and_then(|s| s.parse().ok()).unwrap_or(128);
        let bytes = mb.saturating_mul(1024 * 1024);
        let buf = vec![1u8; bytes];
        let mut stdout = std::io::stdout();
        writeln!(stdout, "ready")?;
        stdout.flush()?;
        loop {
            std::hint::black_box(&buf);
            thread::sleep(Duration::from_secs(3600));
        }
    }

    // 4. Emit raw mode: prints given argument verbatim followed by newline and flushes
    if let Some(idx) = args.iter().position(|a| a == "--emit-raw") {
        if let Some(raw) = args.get(idx + 1) {
            let mut stdout = std::io::stdout();
            stdout.write_all(raw.as_bytes())?;
            stdout.write_all(b"\n")?;
            stdout.flush()?;
        }
        return Ok(());
    }

    // 5. Burst unbounded mode: sends 9 MiB without newline in chunks, then \n{"type":"agent_settled"}\n
    if args.iter().any(|a| a == "--burst-unbounded") {
        let mut stdout = std::io::stdout();
        let chunk = vec![b'A'; 1024 * 1024]; // 1 MiB chunk
        for _ in 0..9 {
            stdout.write_all(&chunk)?;
            stdout.flush()?;
            thread::sleep(Duration::from_millis(50));
        }
        stdout.write_all(b"\n{\"type\":\"agent_settled\"}\n")?;
        stdout.flush()?;
        // Keep process alive briefly so receiver gets settled
        thread::sleep(Duration::from_millis(500));
        return Ok(());
    }

    // 6. ACP mode (`fake-agent acp`, as real AGY is launched): JSON-RPC 2.0, see `acp.rs`
    if acp::requested(&args) {
        return acp::run(&args);
    }

    // 7. Claude mode (`-p --input-format stream-json`, as real Claude is launched): see `claude.rs`
    if claude::requested(&args) {
        return claude::run(&args);
    }

    // 8. Standard rpc mode
    run_rpc_mode(&args)
}

fn run_job_host(dir: &Path, no_job: bool) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _job_guard = if no_job {
        None
    } else {
        Some(gateway::supervisor::job::assign_self_to_kill_on_close_job()?)
    };

    fs::create_dir_all(dir)?;
    fs::write(dir.join("host.pid"), format!("{}", std::process::id()))?;

    let current_exe = std::env::current_exe()?;
    let _child = Command::new(&current_exe).arg("--child").arg(dir).spawn()?;

    // Sleep indefinitely until killed
    loop {
        thread::sleep(Duration::from_secs(3600));
    }
}

fn run_child(dir: &Path) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    fs::create_dir_all(dir)?;
    fs::write(dir.join("child.pid"), format!("{}", std::process::id()))?;

    let current_exe = std::env::current_exe()?;
    let grandchild = Command::new(&current_exe).args(["--sleep", "3600"]).spawn()?;

    fs::write(dir.join("grandchild.pid"), format!("{}", grandchild.id()))?;

    // Sleep indefinitely until killed
    loop {
        thread::sleep(Duration::from_secs(3600));
    }
}

fn run_rpc_mode(args: &[String]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ignore_eof = args.iter().any(|a| a == "--ignore-eof");

    // Write PID if requested by arguments or environment
    let mut pid_dir: Option<PathBuf> = None;
    if let Some(idx) = args.iter().position(|a| a == "--pid-dir") {
        if let Some(d) = args.get(idx + 1) {
            pid_dir = Some(PathBuf::from(d));
        }
    } else if let Ok(d) = std::env::var("GATEWAY_PID_DIR").or_else(|_| std::env::var("PI_CODING_AGENT_DIR")) {
        pid_dir = Some(PathBuf::from(d));
    }

    if let Some(dir) = &pid_dir {
        let _ = fs::create_dir_all(dir);
        let _ = fs::write(dir.join("fake_agent.pid"), format!("{}", std::process::id()));
        let _ = fs::write(
            dir.join("args.json"),
            serde_json::to_string(args).unwrap_or_default(),
        );
    }
    if let Some(idx) = args.iter().position(|a| a == "--pid-file")
        && let Some(f) = args.get(idx + 1)
    {
        let p = Path::new(f);
        if let Some(parent) = p.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(p, format!("{}", std::process::id()));
    }

    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    let mut ignore_abort = false;
    let mut turn_active = false;
    let mut cancel_next_new_session = false;
    let mut ignore_new_session = args.iter().any(|a| a == "--ignore-new-session");
    let ignore_get_state = args
        .iter()
        .any(|a| a == "--ignore-get-state" || a == "never-ready");

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => {
                if ignore_eof {
                    loop {
                        thread::sleep(Duration::from_secs(3600));
                    }
                }
                break; // EOF or error
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let parsed: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };

        let msg_type = parsed.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let msg_id = parsed.get("id");

        match msg_type {
            "get_state" => {
                if ignore_get_state {
                    continue;
                }
                let resp = if let Some(id) = msg_id {
                    serde_json::json!({
                        "id": id,
                        "type": "response",
                        "command": "get_state",
                        "success": true,
                        "data": { "state": {} }
                    })
                } else {
                    serde_json::json!({
                        "type": "response",
                        "command": "get_state",
                        "success": true,
                        "data": { "state": {} }
                    })
                };
                send_line(&mut stdout, &resp)?;
            }
            "new_session" => {
                if ignore_new_session {
                    continue;
                }
                let cancelled = cancel_next_new_session;
                cancel_next_new_session = false;
                let resp = if let Some(id) = msg_id {
                    serde_json::json!({
                        "id": id,
                        "type": "response",
                        "command": "new_session",
                        "success": true,
                        "data": { "cancelled": cancelled }
                    })
                } else {
                    serde_json::json!({
                        "type": "response",
                        "command": "new_session",
                        "success": true,
                        "data": { "cancelled": cancelled }
                    })
                };
                send_line(&mut stdout, &resp)?;
            }
            "abort" => {
                let resp = if let Some(id) = msg_id {
                    serde_json::json!({
                        "id": id,
                        "type": "response",
                        "command": "abort",
                        "success": true
                    })
                } else {
                    serde_json::json!({
                        "type": "response",
                        "command": "abort",
                        "success": true
                    })
                };
                send_line(&mut stdout, &resp)?;

                if turn_active && !ignore_abort {
                    let end_evt = serde_json::json!({
                        "type": "message_end",
                        "message": { "stopReason": "aborted" }
                    });
                    send_line(&mut stdout, &end_evt)?;
                    let settled_evt = serde_json::json!({
                        "type": "agent_settled"
                    });
                    send_line(&mut stdout, &settled_evt)?;
                    turn_active = false;
                }
            }
            "prompt" => {
                let message_str = parsed.get("message").and_then(|v| v.as_str()).unwrap_or("");

                // Handle #handled disposition
                if message_str.contains("#handled") {
                    let resp = if let Some(id) = msg_id {
                        serde_json::json!({
                            "id": id,
                            "type": "response",
                            "command": "prompt",
                            "success": true,
                            "data": { "disposition": "handled" }
                        })
                    } else {
                        serde_json::json!({
                            "type": "response",
                            "command": "prompt",
                            "success": true,
                            "data": { "disposition": "handled" }
                        })
                    };
                    send_line(&mut stdout, &resp)?;
                    continue;
                }

                let resp = if let Some(id) = msg_id {
                    serde_json::json!({
                        "id": id,
                        "type": "response",
                        "command": "prompt",
                        "success": true,
                        "data": { "disposition": "started" }
                    })
                } else {
                    serde_json::json!({
                        "type": "response",
                        "command": "prompt",
                        "success": true,
                        "data": { "disposition": "started" }
                    })
                };
                send_line(&mut stdout, &resp)?;
                turn_active = true;

                // Handle #cancel-new-session
                if message_str.contains("#cancel-new-session") {
                    cancel_next_new_session = true;
                }

                // Handle #ignore-new-session
                if message_str.contains("#ignore-new-session") {
                    ignore_new_session = true;
                }

                // Handle #bad-line (emits invalid non-JSON line mid-turn before text)
                if message_str.contains("#bad-line") {
                    stdout.write_all(b"NOT_A_JSON_LINE_CANARY\n")?;
                    stdout.flush()?;
                }

                // Handle #slow <ms>
                if let Some(idx) = message_str.find("#slow") {
                    let after = &message_str[idx + 5..];
                    let ms: u64 = after
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(100);
                    thread::sleep(Duration::from_millis(ms));
                }

                // Handle #exit
                if message_str.contains("#exit") {
                    let _ = stdout.flush();
                    std::process::exit(1);
                }

                // Handle #ignore-abort
                if message_str.contains("#ignore-abort") {
                    ignore_abort = true;
                }

                // Handle #tool <name>
                if let Some(idx) = message_str.find("#tool") {
                    let tool_name = message_str[idx + 5..].split_whitespace().next().unwrap_or("read");
                    let start_evt = serde_json::json!({
                        "type": "tool_execution_start",
                        "toolCallId": "call_1",
                        "toolName": tool_name,
                        "args": {}
                    });
                    send_line(&mut stdout, &start_evt)?;
                    let end_evt = serde_json::json!({
                        "type": "tool_execution_end",
                        "toolCallId": "call_1",
                        "toolName": tool_name,
                        "result": {},
                        "isError": false
                    });
                    send_line(&mut stdout, &end_evt)?;
                }

                // Handle #error stopReason
                if message_str.contains("#error") {
                    let end_evt = serde_json::json!({
                        "type": "message_end",
                        "message": { "stopReason": "error", "errorMessage": "simulated agent error" }
                    });
                    send_line(&mut stdout, &end_evt)?;
                    let settled_evt = serde_json::json!({
                        "type": "agent_settled"
                    });
                    send_line(&mut stdout, &settled_evt)?;
                    turn_active = false;
                    continue;
                }

                // Handle #agent-end (emits agent_end before agent_settled)
                if message_str.contains("#agent-end") {
                    let agent_end_evt = serde_json::json!({
                        "type": "agent_end"
                    });
                    send_line(&mut stdout, &agent_end_evt)?;
                }

                // Handle #env <NAME>
                let delta_text = if let Some(idx) = message_str.find("#env") {
                    let var_name = message_str[idx + 4..].split_whitespace().next().unwrap_or("");
                    if std::env::var(var_name).is_ok() {
                        "SET".to_string()
                    } else {
                        "UNSET".to_string()
                    }
                } else if let Some(idx) = message_str.find("#child") {
                    let dir_arg = message_str[idx + 6..].split_whitespace().next();
                    let target_dir = dir_arg.map(PathBuf::from).or_else(|| pid_dir.clone());
                    let current_exe = std::env::current_exe()?;
                    let grandchild = Command::new(&current_exe).args(["--sleep", "3600"]).spawn()?;
                    let child_id = grandchild.id();
                    if let Some(dir) = &target_dir {
                        let _ = fs::create_dir_all(dir);
                        let _ = fs::write(dir.join("child.pid"), format!("{child_id}"));
                        let _ = fs::write(dir.join("fake_agent.pid"), format!("{}", std::process::id()));
                    }
                    format!("child:{child_id}")
                } else if message_str.contains("#pid") {
                    format!("pid:{} echo: {message_str}", std::process::id())
                } else {
                    format!("echo: {message_str}")
                };

                // Emit text delta
                let delta_evt = serde_json::json!({
                    "type": "message_update",
                    "assistantMessageEvent": {
                        "type": "text_delta",
                        "delta": delta_text
                    }
                });
                send_line(&mut stdout, &delta_evt)?;

                if !ignore_abort {
                    let end_evt = serde_json::json!({
                        "type": "message_end",
                        "message": { "stopReason": "end_turn" }
                    });
                    send_line(&mut stdout, &end_evt)?;
                    let settled_evt = serde_json::json!({
                        "type": "agent_settled"
                    });
                    send_line(&mut stdout, &settled_evt)?;
                    turn_active = false;
                }
            }
            _ => {}
        }
    }

    if ignore_eof {
        loop {
            thread::sleep(Duration::from_secs(3600));
        }
    }

    Ok(())
}

fn send_line(
    stdout: &mut std::io::Stdout,
    val: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let s = serde_json::to_string(val)?;
    stdout.write_all(s.as_bytes())?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}
