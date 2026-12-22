//! Integration tests for the Pi adapter, profile management, and key resolver (Step S2).

use std::fs;
use std::sync::Arc;

use gateway::adapters::Adapter;
use gateway::config::AgentConfig;
use gateway::keys::KeyResolver;

#[tokio::test]
async fn test_key_resolver_parallel_resolves_serialize() {
    let temp = tempfile::tempdir().expect("temp dir");
    let log_file = temp.path().join("calls.log");

    // Write a key resolution script that records start time, sleeps, and records end time
    let script_path = temp.path().join("key.js");
    let script_content = format!(
        r#"
const fs = require('fs');
const log = '{}';
const start = Date.now();
fs.appendFileSync(log, 'START ' + start + '\n');
const end_wait = start + 120;
while (Date.now() < end_wait) {{}}
const end = Date.now();
fs.appendFileSync(log, 'END ' + end + '\n');
console.log('TEST_API_KEY');
"#,
        log_file.to_string_lossy().replace('\\', "/")
    );
    fs::write(&script_path, script_content).expect("write script");

    let resolver = Arc::new(KeyResolver::new());
    let cmd = script_path.to_string_lossy().to_string();

    let r1 = resolver.clone();
    let cmd1 = cmd.clone();
    let r2 = resolver.clone();
    let cmd2 = cmd.clone();

    let (res1, res2) = tokio::join!(
        tokio::spawn(async move { r1.resolve(&cmd1).await }),
        tokio::spawn(async move { r2.resolve(&cmd2).await }),
    );

    let k1 = res1.expect("join 1").expect("resolve 1");
    let k2 = res2.expect("join 2").expect("resolve 2");
    assert_eq!(k1.expose_secret(), "TEST_API_KEY");
    assert_eq!(k2.expose_secret(), "TEST_API_KEY");

    // Parse log file: entries must be START 1, END 1, START 2, END 2 (non-overlapping)
    let log_content = fs::read_to_string(&log_file).expect("read log");
    let lines: Vec<&str> = log_content.lines().collect();
    assert_eq!(lines.len(), 4, "expected 4 log lines: {lines:?}");

    let mut start1 = 0u64;
    let mut end1 = 0u64;
    let mut start2 = 0u64;

    for line in &lines {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts[0] == "START" {
            let t: u64 = parts[1].parse().unwrap();
            if start1 == 0 {
                start1 = t;
            } else {
                start2 = t;
            }
        } else if parts[0] == "END" {
            let t: u64 = parts[1].parse().unwrap();
            if end1 == 0 {
                end1 = t;
            }
        }
    }

    assert!(
        start2 >= end1,
        "second key resolve (started at {start2}) must wait until first completes (ended at {end1})"
    );
}

#[tokio::test]
async fn test_key_resolver_secrets_never_appear_in_logs() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};

    let temp = tempfile::tempdir().expect("temp dir");
    let script_path = temp.path().join("key_secret.js");
    fs::write(&script_path, "console.log('MY_TOP_SECRET_API_KEY_9999');\n").expect("write script");

    let buf = Arc::new(std::sync::Mutex::new(Vec::new()));
    let buf_clone = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || {
            struct W(Arc<std::sync::Mutex<Vec<u8>>>);
            impl std::io::Write for W {
                fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(b);
                    Ok(b.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            W(buf_clone.clone())
        })
        .finish();

    let _guard = tracing::subscriber::set_default(subscriber);

    let resolver = Arc::new(KeyResolver::new());
    let secret = resolver
        .resolve(&script_path.to_string_lossy())
        .await
        .expect("resolve");

    assert_eq!(secret.expose_secret(), "MY_TOP_SECRET_API_KEY_9999");
    assert_eq!(format!("{secret}"), "<redacted>");
    assert_eq!(format!("{secret:?}"), "<redacted>");

    let config = gateway::config::AgentConfig {
        key_command: Some(script_path.to_string_lossy().to_string()),
        ..fake_agent_config()
    };
    let adapter = PiAdapter::with_profile_dir(config, temp.path().join("prof"), resolver.clone(), 5);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start PiAdapter with key");
    let _ = adapter.stop(handle).await;

    drop(_guard);

    let logs = String::from_utf8_lossy(&buf.lock().unwrap()).to_string();
    assert!(
        !logs.contains("MY_TOP_SECRET_API_KEY_9999"),
        "key secret must never appear in logs: {logs}"
    );
}

#[test]
fn test_profile_files_atomic_and_preserve_auth() {
    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("profile");
    fs::create_dir_all(&profile_dir).expect("create profile dir");

    let auth_file = profile_dir.join("auth.json");
    let canary_auth = b"{\"tokens\": {\"canary\": \"CANARY_AUTH_12345\"}}";
    fs::write(&auth_file, canary_auth).expect("write auth.json");

    let accounts_file = profile_dir.join("antigravity-accounts.json");
    let canary_accounts = b"{\"accounts\": {\"canary\": \"CANARY_ACCOUNTS_12345\"}}";
    fs::write(&accounts_file, canary_accounts).expect("write antigravity-accounts.json");

    let models_store_file = profile_dir.join("models-store.json");
    let canary_models_store = b"{\"store\": {\"canary\": \"CANARY_STORE_12345\"}}";
    fs::write(&models_store_file, canary_models_store).expect("write models-store.json");

    // Test with key
    gateway::adapters::pi::write_profile_files(&profile_dir, "ollama", "gemma4:31b-cloud", None, true)
        .expect("write profile files with key");

    // auth.json, antigravity-accounts.json, and models-store.json must be preserved byte-for-byte
    let auth_after = fs::read(&auth_file).expect("read auth.json after");
    assert_eq!(auth_after, canary_auth, "auth.json was altered");
    let accounts_after = fs::read(&accounts_file).expect("read antigravity-accounts.json after");
    assert_eq!(
        accounts_after, canary_accounts,
        "antigravity-accounts.json was altered"
    );
    let store_after = fs::read(&models_store_file).expect("read models-store.json after");
    assert_eq!(store_after, canary_models_store, "models-store.json was altered");

    // models.json must exist and have correct contents
    let models_file = profile_dir.join("models.json");
    assert!(models_file.exists(), "models.json must exist");
    let models_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&models_file).unwrap()).expect("parse models.json");
    assert_eq!(
        models_val["providers"]["ollama"]["baseUrl"],
        "https://ollama.com/v1"
    );
    assert_eq!(
        models_val["providers"]["ollama"]["apiKey"],
        "$GATEWAY_PROVIDER_KEY"
    );
    assert_eq!(
        models_val["providers"]["ollama"]["models"][0]["id"],
        "gemma4:31b-cloud"
    );

    // mcp.json must exist and have empty mcpServers
    let mcp_file = profile_dir.join("mcp.json");
    assert!(mcp_file.exists(), "mcp.json must exist");
    let mcp_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&mcp_file).unwrap()).expect("parse mcp.json");
    assert_eq!(mcp_val["mcpServers"], serde_json::json!({}));

    // Test without key: apiKey must be omitted
    gateway::adapters::pi::write_profile_files(&profile_dir, "ollama", "gemma4:31b-cloud", None, false)
        .expect("write profile files without key");
    let models_val_no_key: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&models_file).unwrap()).expect("parse models.json");
    assert!(
        models_val_no_key["providers"]["ollama"].get("apiKey").is_none(),
        "apiKey must be omitted when has_key is false"
    );

    // Ensure all credential/cache files remain preserved after second write
    assert_eq!(fs::read(&auth_file).unwrap(), canary_auth);
    assert_eq!(fs::read(&accounts_file).unwrap(), canary_accounts);
    assert_eq!(fs::read(&models_store_file).unwrap(), canary_models_store);

    // Ensure nothing written outside profile_dir
    let entries: Vec<_> = fs::read_dir(temp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(entries, vec!["profile"], "nothing written outside profile_dir");
}

#[tokio::test]
async fn test_dead_idle_process_gets_fresh_lease() {
    use gateway::adapters::AgentKind;
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentTurn};
    use gateway::config::ServerConfig;
    use gateway::keying::{Binding, ConversationKey};
    use gateway::policy::PolicyLevel;
    use gateway::supervisor::Supervisor;
    use std::collections::HashMap;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("prof");
    let work_dir = temp.path().join("work");
    fs::create_dir_all(&work_dir).expect("create work dir");

    let pi_config = fake_agent_config();
    let pi_adapter = Arc::new(PiAdapter::with_profile_dir(
        pi_config,
        profile_dir.clone(),
        Arc::new(KeyResolver::new()),
        5,
    ));

    let mut adapters: HashMap<AgentKind, Arc<dyn Adapter>> = HashMap::new();
    adapters.insert(AgentKind::Pi, pi_adapter.clone());

    let config = ServerConfig {
        start_timeout_seconds: 5,
        cancel_grace_seconds: 2,
        idle_stop_seconds: 60,
        max_resident_agents: 5,
        evict_prefer_idle_seconds: 10,
        ..ServerConfig::default()
    };
    let supervisor = Supervisor::new_with_adapters(config, adapters);

    let binding = Binding {
        key: ConversationKey {
            profile: "test".to_string(),
            key: "test-conv-dead-idle".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::None,
        dirs: vec![work_dir],
    };

    let lease1 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire lease1");
    assert!(lease1.fresh);
    let handle1 = lease1.handle.clone();

    // Release lease so session becomes Idle
    drop(lease1);

    // Read agent PID and kill it from outside
    let pid_file = profile_dir.join("fake_agent.pid");
    assert!(pid_file.exists(), "fake_agent.pid must exist");
    let pid_str = fs::read_to_string(&pid_file).expect("read pid file");
    let pid: u32 = pid_str.trim().parse().expect("parse pid");

    // Force-kill the Idle process from outside
    let _ = std::process::Command::new("taskkill")
        .args(["/F", "/PID", &pid.to_string()])
        .output();

    // Wait until process has exited
    for _ in 0..50 {
        if !gateway::supervisor::job::is_process_alive(pid) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        !gateway::supervisor::job::is_process_alive(pid),
        "process must be dead"
    );

    // Next acquire on same binding must detect dead process, replace it, and return fresh lease
    let lease2 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire lease2");

    assert!(lease2.fresh, "dead idle process must result in fresh lease");
    assert_ne!(
        lease2.handle.id, handle1.id,
        "dead handle must be replaced by a new process"
    );

    // Turn on lease2 succeeds
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let outcome = pi_adapter
        .send(&lease2.handle, AgentTurn::full("hello after dead"), tx)
        .await
        .expect("send turn on lease2");
    assert_eq!(outcome.finish_reason, "stop");

    drop(lease2);
}

fn fake_agent_config() -> gateway::config::AgentConfig {
    gateway::config::AgentConfig {
        command: env!("CARGO_BIN_EXE_fake-agent").to_string(),
        ..gateway::config::AgentConfig::default()
    }
}

#[tokio::test]
async fn test_pi_turn_streams_text_deltas_and_settles() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);

    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };

    let handle = adapter.start(&spec).await.expect("start pi session");

    let (tx, mut rx) = mpsc::channel(16);
    let outcome = adapter
        .send(&handle, AgentTurn::full("hello world"), tx)
        .await
        .expect("send turn");

    assert_eq!(outcome.finish_reason, "stop");

    let mut deltas = String::new();
    while let Ok(evt) = rx.try_recv() {
        if let AgentEvent::TextDelta(d) = evt {
            deltas.push_str(&d);
        }
    }

    assert_eq!(deltas, "echo: hello world");
}

#[tokio::test]
async fn test_pi_turn_delta_on_same_process() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir.clone(), Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    // Read initial PID
    let pid_file = profile_dir.join("fake_agent.pid");
    let pid1 = fs::read_to_string(&pid_file).expect("read pid 1");

    // Turn 1
    let (tx1, mut rx1) = mpsc::channel(16);
    let outcome1 = adapter
        .send(&handle, AgentTurn::full("turn 1"), tx1)
        .await
        .expect("send 1");
    assert_eq!(outcome1.finish_reason, "stop");
    let mut deltas1 = String::new();
    while let Ok(evt) = rx1.try_recv() {
        if let AgentEvent::TextDelta(d) = evt {
            deltas1.push_str(&d);
        }
    }
    assert_eq!(deltas1, "echo: turn 1");

    // Turn 2 on same process
    let (tx2, mut rx2) = mpsc::channel(16);
    let outcome2 = adapter
        .send(&handle, AgentTurn::delta("turn 2"), tx2)
        .await
        .expect("send 2");
    assert_eq!(outcome2.finish_reason, "stop");
    let mut deltas2 = String::new();
    while let Ok(evt) = rx2.try_recv() {
        if let AgentEvent::TextDelta(d) = evt {
            deltas2.push_str(&d);
        }
    }
    assert_eq!(deltas2, "echo: turn 2");

    // Verify process is still alive and has the same PID
    let pid2 = fs::read_to_string(&pid_file).expect("read pid 2");
    assert_eq!(pid1, pid2, "delta turn must run on same process");
    assert!(adapter.is_alive(&handle), "process must remain alive");

    adapter.stop(handle).await.expect("stop session");
}

#[tokio::test]
async fn test_pi_handled_disposition_ends_turn_without_settled() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    let (tx, _rx) = mpsc::channel(16);
    // When prompt contains #handled, fake agent responds with disposition: "handled"
    // and emits no agent_settled. Turn must end immediately without timing out.
    let outcome = adapter
        .send(&handle, AgentTurn::full("/custom #handled command"), tx)
        .await
        .expect("send #handled");

    assert_eq!(outcome.finish_reason, "stop");
    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_pi_tool_event_becomes_tool_activity_never_text() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    let (tx, mut rx) = mpsc::channel(16);
    let outcome = adapter
        .send(&handle, AgentTurn::full("run a tool #tool grep"), tx)
        .await
        .expect("send turn");

    assert_eq!(outcome.finish_reason, "stop");

    let mut events = Vec::new();
    while let Ok(evt) = rx.try_recv() {
        events.push(evt);
    }

    let has_tool_activity = events
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolActivity(name) if name == "grep"));
    assert!(has_tool_activity, "must emit AgentEvent::ToolActivity for grep");

    // Verify tool event did not appear as text delta
    for evt in &events {
        if let AgentEvent::TextDelta(d) = evt {
            assert!(
                !d.contains("tool_execution"),
                "tool execution json must not appear in text delta"
            );
        }
    }

    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_pi_message_end_error_emits_error_event() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    let (tx, mut rx) = mpsc::channel(16);
    let outcome_res = adapter
        .send(&handle, AgentTurn::full("trigger failure #error"), tx)
        .await;

    assert!(
        outcome_res.is_err(),
        "PiAdapter::send must return Err on message_end with stopReason: error"
    );

    let mut events = Vec::new();
    while let Ok(evt) = rx.try_recv() {
        events.push(evt);
    }

    let has_error = events.iter().any(|e| matches!(e, AgentEvent::Error(_)));
    assert!(
        has_error,
        "message_end with stopReason: error must emit AgentEvent::Error"
    );

    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_key_resolver_rejects_empty_stdout() {
    let temp = tempfile::tempdir().expect("temp dir");
    let empty_js = temp.path().join("empty_key.js");
    fs::write(&empty_js, "process.stdout.write('   \\n');\n").expect("write script");

    let resolver = KeyResolver::new();
    let res = resolver.resolve(&empty_js.to_string_lossy()).await;
    assert!(
        res.is_err(),
        "KeyResolver::resolve must fail on empty/whitespace stdout"
    );
}

#[tokio::test]
async fn test_pi_readiness_fails_on_get_state_success_false() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");
    let fail_js = temp.path().join("fail_get_state.js");
    fs::write(
        &fail_js,
        r#"
const readline = require("readline");
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.type === "get_state") {
    process.stdout.write(JSON.stringify({ id: msg.id, type: "response", command: "get_state", success: false, error: "readiness failed" }) + "\n");
  }
});
"#,
    )
    .expect("write fail_get_state.js");

    let config = gateway::config::AgentConfig {
        command: fail_js.to_string_lossy().to_string(),
        ..gateway::config::AgentConfig::default()
    };
    let adapter =
        PiAdapter::with_profile_dir(config, temp.path().join("prof"), Arc::new(KeyResolver::new()), 2);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let res = adapter.start(&spec).await;
    assert!(
        res.is_err(),
        "PiAdapter::start must fail when get_state returns success: false"
    );
}

#[tokio::test]
async fn test_pi_adapter_new_context_timeout_on_hung_agent() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");
    let hang_js = temp.path().join("hang_new_session.js");
    fs::write(
        &hang_js,
        r#"
const readline = require("readline");
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.type === "get_state") {
    process.stdout.write(JSON.stringify({ id: msg.id, type: "response", command: "get_state", success: true, data: { state: {} } }) + "\n");
  } else if (msg.type === "new_session") {
    // Hang forever without replying
  }
});
"#,
    )
    .expect("write hang_new_session.js");

    let config = gateway::config::AgentConfig {
        command: hang_js.to_string_lossy().to_string(),
        ..gateway::config::AgentConfig::default()
    };
    let adapter =
        PiAdapter::with_profile_dir(config, temp.path().join("prof"), Arc::new(KeyResolver::new()), 1);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start");

    // With start_timeout_seconds=1, new_context should time out after 1s and return Ok(false).
    // On old code without timeout, this future will hang indefinitely, so we place a 2s outer test deadline.
    let timeout_res = tokio::time::timeout(
        std::time::Duration::from_millis(1500),
        adapter.new_context(&handle),
    )
    .await;
    assert!(
        timeout_res.is_ok(),
        "new_context must return within start_timeout_seconds, not hang"
    );
    assert!(
        !timeout_res.unwrap().unwrap(),
        "new_context must return Ok(false) on timeout"
    );

    let _ = adapter.stop(handle).await;
}

#[tokio::test]
async fn test_pi_adapter_logs_session_start_and_stop_at_info() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");
    let config = fake_agent_config();

    let buf = Arc::new(std::sync::Mutex::new(Vec::new()));
    let buf_clone = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || {
            struct W(Arc<std::sync::Mutex<Vec<u8>>>);
            impl std::io::Write for W {
                fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(b);
                    Ok(b.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            W(buf_clone.clone())
        })
        .finish();

    let adapter =
        PiAdapter::with_profile_dir(config, temp.path().join("prof"), Arc::new(KeyResolver::new()), 5);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };

    let _guard = tracing::subscriber::set_default(subscriber);

    let handle = adapter.start(&spec).await.expect("start");
    let _ = adapter.stop(handle).await;
    drop(_guard);

    let logs = String::from_utf8_lossy(&buf.lock().unwrap()).to_string();
    assert!(
        logs.contains("session started") && logs.contains("session stopped"),
        "session start and stop must be logged at info: {logs}"
    );
}

#[tokio::test]
async fn test_pi_cancel_sends_abort_and_next_turn_succeeds_on_same_process() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = Arc::new(PiAdapter::with_profile_dir(
        config,
        profile_dir.clone(),
        Arc::new(KeyResolver::new()),
        30,
    ));
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    let (tx, _rx) = mpsc::channel(16);
    let a_clone = adapter.clone();
    let h_clone = handle.clone();

    // Spawn a slow turn
    let send_task = tokio::spawn(async move {
        a_clone
            .send(&h_clone, AgentTurn::full("slow turn #slow 1000"), tx)
            .await
    });

    // Send cancel shortly after turn starts
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    adapter.cancel(&handle).await.expect("cancel");

    let outcome = send_task.await.expect("join send task").expect("send result");
    assert_eq!(outcome.finish_reason, "stop");

    // Next turn on the SAME handle must succeed
    let (tx2, mut rx2) = mpsc::channel(16);
    let outcome2 = adapter
        .send(&handle, AgentTurn::full("after abort"), tx2)
        .await
        .expect("send turn after abort");
    assert_eq!(outcome2.finish_reason, "stop");

    let mut deltas = String::new();
    while let Ok(evt) = rx2.try_recv() {
        if let AgentEvent::TextDelta(d) = evt {
            deltas.push_str(&d);
        }
    }
    assert_eq!(deltas, "echo: after abort");

    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_pi_new_context_clean_session() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    // 1. Normal new_session returns true
    let ok = adapter.new_context(&handle).await.expect("new_context");
    assert!(ok, "new_session under normal conditions must return true");

    // 2. Turn that triggers cancelled new_session
    let (tx, _rx) = mpsc::channel(16);
    let _ = adapter
        .send(
            &handle,
            AgentTurn::full("trigger cancel next #cancel-new-session"),
            tx,
        )
        .await
        .expect("send turn");

    // Next new_session returns false (data.cancelled: true)
    let ok2 = adapter.new_context(&handle).await.expect("new_context 2");
    assert!(!ok2, "cancelled new_session must return false");

    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_pi_dying_process_mid_turn_returns_error() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, AgentEvent, AgentTurn, SessionSpec};
    use gateway::keys::KeyResolver;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start session");

    let (tx, mut rx) = mpsc::channel(16);
    let res = adapter
        .send(&handle, AgentTurn::full("crash now #exit"), tx)
        .await;
    assert!(res.is_err(), "send must return Err when process exits mid-turn");

    let mut events = Vec::new();
    while let Ok(evt) = rx.try_recv() {
        events.push(evt);
    }
    assert!(
        events.iter().any(|e| matches!(e, AgentEvent::Error(_))),
        "must emit AgentEvent::Error when process crashes"
    );

    assert!(!adapter.is_alive(&handle), "crashed process must not be alive");
}

#[tokio::test]
async fn test_pi_policy_flags_and_confinement() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::config::AgentConfig;
    use gateway::keys::KeyResolver;
    use gateway::policy::PolicyLevel;

    let temp = tempfile::tempdir().expect("temp dir");

    // Case 1: ReadOnly with confines_paths = false -> gets --no-tools --no-mcp
    {
        let prof = temp.path().join("p1");
        let cfg = AgentConfig {
            confines_paths: false,
            ..fake_agent_config()
        };
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            tool_policy: PolicyLevel::ReadOnly,
            dirs: vec![temp.path().to_path_buf()],
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 1");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 1");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 1");
        assert!(
            args.contains(&"--no-tools".to_string()),
            "must have --no-tools when confines_paths is false"
        );
        assert!(args.contains(&"--no-mcp".to_string()), "must have --no-mcp");
        adapter.stop(handle).await.expect("stop 1");
    }

    // Case 2: ReadOnly with confines_paths = true -> gets --tools read,grep,find,ls --no-mcp
    {
        let prof = temp.path().join("p2");
        let cfg = AgentConfig {
            confines_paths: true,
            ..fake_agent_config()
        };
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            tool_policy: PolicyLevel::ReadOnly,
            dirs: vec![temp.path().to_path_buf()],
            protocol_prompt: Some("tools available: read, grep, find, ls".to_string()),
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 2");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 2");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 2");
        assert!(args.contains(&"--tools".to_string()), "must have --tools");
        assert!(
            args.contains(&"read,grep,find,ls".to_string()),
            "must list read tools"
        );
        assert!(args.contains(&"--no-mcp".to_string()), "must have --no-mcp");
        adapter.stop(handle).await.expect("stop 2");
    }

    // Case 3: All with confines_paths = false -> gets --no-tools --no-mcp
    {
        let prof = temp.path().join("p3");
        let cfg = AgentConfig {
            confines_paths: false,
            ..fake_agent_config()
        };
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            tool_policy: PolicyLevel::All,
            dirs: vec![temp.path().to_path_buf()],
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 3");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 3");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 3");
        assert!(
            args.contains(&"--no-tools".to_string()),
            "All policy with confines_paths = false must have --no-tools"
        );
        assert!(args.contains(&"--no-mcp".to_string()), "must have --no-mcp");
        adapter.stop(handle).await.expect("stop 3");
    }
}

#[tokio::test]
async fn test_pi_supervisor_recycling_after_turns() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{AgentKind, AgentTurn};
    use gateway::config::ServerConfig;
    use gateway::keying::{Binding, ConversationKey};
    use gateway::keys::KeyResolver;
    use gateway::policy::PolicyLevel;
    use gateway::supervisor::Supervisor;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = AgentConfig {
        recycle_after_turns: 2,
        ..fake_agent_config()
    };

    let adapter = Arc::new(PiAdapter::with_profile_dir(
        config,
        profile_dir,
        Arc::new(KeyResolver::new()),
        30,
    ));

    let srv_config = ServerConfig {
        start_timeout_seconds: 5,
        cancel_grace_seconds: 2,
        idle_stop_seconds: 60,
        max_resident_agents: 5,
        evict_prefer_idle_seconds: 10,
        ..ServerConfig::default()
    };
    let supervisor = Supervisor::new(srv_config, adapter.clone());

    let binding = Binding {
        key: ConversationKey {
            profile: "test".to_string(),
            key: "conv-recycle".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::None,
        dirs: vec![temp.path().to_path_buf()],
    };

    // Turn 1
    let l1 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire 1");
    assert!(l1.fresh);
    assert_eq!(l1.generation, 1);
    let h1 = l1.handle.clone();
    let (tx1, _rx1) = mpsc::channel(16);
    let _ = adapter
        .send(&l1.handle, AgentTurn::full("turn 1"), tx1)
        .await
        .expect("turn 1");
    drop(l1); // turns = 1

    // Turn 2
    let l2 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire 2");
    assert!(!l2.fresh, "second acquire before recycling must not be fresh");
    assert_eq!(l2.generation, 1);
    assert_eq!(l2.handle.id, h1.id);
    let (tx2, _rx2) = mpsc::channel(16);
    let _ = adapter
        .send(&l2.handle, AgentTurn::full("turn 2"), tx2)
        .await
        .expect("turn 2");
    drop(l2); // turns = 2 >= recycle_after_turns

    // Turn 3: must be recycled at next Idle acquire
    let l3 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire 3");
    assert!(
        l3.fresh,
        "third acquire after reaching recycle_after_turns must be fresh"
    );
    assert_ne!(
        l3.handle.id, h1.id,
        "recycled session must have new process handle"
    );
    drop(l3);
}

#[tokio::test]
async fn test_pi_ignore_abort_kills_after_cancel_grace() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{AgentKind, AgentTurn};
    use gateway::config::ServerConfig;
    use gateway::keying::{Binding, ConversationKey};
    use gateway::keys::KeyResolver;
    use gateway::policy::PolicyLevel;
    use gateway::supervisor::Supervisor;
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("pi_profile");

    let config = fake_agent_config();

    let adapter = Arc::new(PiAdapter::with_profile_dir(
        config,
        profile_dir,
        Arc::new(KeyResolver::new()),
        30,
    ));

    let srv_config = ServerConfig {
        start_timeout_seconds: 5,
        cancel_grace_seconds: 1, // 1 second grace period
        idle_stop_seconds: 60,
        max_resident_agents: 5,
        evict_prefer_idle_seconds: 10,
        ..ServerConfig::default()
    };
    let supervisor = Supervisor::new(srv_config, adapter.clone());

    let binding = Binding {
        key: ConversationKey {
            profile: "test".to_string(),
            key: "conv-ignore-abort".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::None,
        dirs: vec![temp.path().to_path_buf()],
    };

    let l1 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire 1");
    let h1 = l1.handle.clone();

    // Start a turn with #ignore-abort and #slow 10000
    let a_clone = adapter.clone();
    let h_clone = h1.clone();
    let (tx, _rx) = mpsc::channel(16);
    let send_task = tokio::spawn(async move {
        a_clone
            .send(
                &h_clone,
                AgentTurn::full("slow turn #ignore-abort #slow 10000"),
                tx,
            )
            .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Put lease into drain with a dummy completion future that never completes
    l1.into_drain(std::future::pending::<()>());

    // Wait 1.5 seconds for cancel_grace_seconds (1s) + stop kill (up to 2s) to reap process
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;

    // Old process must be dead
    assert!(
        !adapter.is_alive(&h1),
        "ignored abort must result in process being killed"
    );

    // Next acquire gets fresh lease on a new process
    let l2 = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire 2");
    assert!(l2.fresh, "next acquire after killed drain must be fresh");
    assert_ne!(l2.handle.id, h1.id);
    drop(l2);

    let _ = send_task.await;
}

#[tokio::test]
async fn test_pi_health_checks() {
    use gateway::adapters::Adapter;
    use gateway::adapters::pi::PiAdapter;
    use gateway::config::AgentConfig;
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");

    // Case 1: Healthy configuration with fake-agent binary
    let prof1 = temp.path().join("h1");
    let cfg1 = fake_agent_config();
    let adapter1 = PiAdapter::with_profile_dir(cfg1, prof1.clone(), Arc::new(KeyResolver::new()), 30);
    let h1 = adapter1.health().await;
    assert!(h1.available, "healthy fake agent should report available: true");
    assert!(h1.message.is_none());
    assert!(!prof1.exists(), "health check must not create profile directory");

    // Case 2: Unhealthy command that does not exist
    let prof2 = temp.path().join("h2");
    let cfg2 = AgentConfig {
        command: "C:/non/existent/pi_cli_98765.exe".to_string(),
        ..fake_agent_config()
    };
    let adapter2 = PiAdapter::with_profile_dir(cfg2, prof2, Arc::new(KeyResolver::new()), 30);
    let h2 = adapter2.health().await;
    assert!(
        !h2.available,
        "non-existent command should report available: false"
    );
    assert!(h2.message.is_some());

    // Case 3: Key command that does not exist
    let prof3 = temp.path().join("h3");
    let cfg3 = AgentConfig {
        key_command: Some("C:/non/existent/key_script_98765.js".to_string()),
        ..fake_agent_config()
    };
    let adapter3 = PiAdapter::with_profile_dir(cfg3, prof3, Arc::new(KeyResolver::new()), 30);
    let h3 = adapter3.health().await;
    assert!(
        !h3.available,
        "non-existent key command should report available: false"
    );
    assert!(h3.message.is_some());
}

#[tokio::test]
async fn test_pi_turn_bad_line_emits_error_and_keeps_reading_until_settled() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{AgentEvent, AgentTurn, SessionSpec};
    use tokio::sync::mpsc;

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("profile");
    let work_dir = temp.path().join("work");
    fs::create_dir_all(&work_dir).expect("create work");

    let config = fake_agent_config();
    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 30);

    let spec = SessionSpec {
        dirs: vec![work_dir],
        ..Default::default()
    };

    let handle = adapter.start(&spec).await.expect("start");

    // Turn 1: includes #bad-line mid-turn
    let (tx1, mut rx1) = mpsc::channel(32);
    let turn1 = AgentTurn {
        prompt: "echo: #bad-line hello world".to_string(),
        is_delta: false,
        ..Default::default()
    };
    let send_fut = adapter.send(&handle, turn1, tx1);
    let outcome1_err = send_fut
        .await
        .expect_err("send turn 1 must fail due to bad line error");
    assert!(outcome1_err.to_string().contains("invalid JSON on stdout line"));

    let mut events1 = Vec::new();
    while let Ok(evt) = rx1.try_recv() {
        events1.push(evt);
    }

    // Must have received AgentEvent::Error before text delta
    let err_idx = events1
        .iter()
        .position(|e| matches!(e, AgentEvent::Error { .. }))
        .expect("must receive Error event for invalid JSON line");

    // Turn must have continued reading and collected the TextDelta
    let text_idx = events1
        .iter()
        .position(|e| matches!(e, AgentEvent::TextDelta(t) if t.contains("hello world")))
        .expect("must receive TextDelta after bad line error");

    assert!(err_idx < text_idx, "Error event must precede TextDelta");

    // Turn 2 on same process: must see ONLY turn 2's events
    let (tx2, mut rx2) = mpsc::channel(32);
    let turn2 = AgentTurn {
        prompt: "second clean turn".to_string(),
        is_delta: true,
        ..Default::default()
    };
    let outcome2 = adapter.send(&handle, turn2, tx2).await.expect("send turn 2");
    assert_eq!(outcome2.finish_reason, "stop");

    let mut events2 = Vec::new();
    while let Ok(evt) = rx2.try_recv() {
        events2.push(evt);
    }

    assert_eq!(events2.len(), 1);
    match &events2[0] {
        AgentEvent::TextDelta(t) => assert_eq!(t, "echo: second clean turn"),
        other => panic!("expected TextDelta, got {other:?}"),
    }

    let _ = adapter.stop(handle).await;
}

#[tokio::test]
async fn test_pi_start_timeout_uses_configured_value() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::keys::KeyResolver;
    use std::time::{Duration, Instant};

    let temp = tempfile::tempdir().expect("temp dir");
    let profile_dir = temp.path().join("profile");
    let work_dir = temp.path().join("work");
    fs::create_dir_all(&work_dir).expect("create work");

    // Launch fake agent with model "never-ready" so it never answers get_state
    let config = AgentConfig {
        model: Some("never-ready".to_string()),
        ..fake_agent_config()
    };
    // Configure start timeout of 1 second
    let adapter = PiAdapter::with_profile_dir(config, profile_dir, Arc::new(KeyResolver::new()), 1);

    let spec = SessionSpec {
        dirs: vec![work_dir],
        ..Default::default()
    };

    let start = Instant::now();
    let res = adapter.start(&spec).await;
    let elapsed = start.elapsed();

    assert!(res.is_err(), "start must fail on timeout");
    assert!(
        elapsed < Duration::from_secs(3),
        "start timeout must use configured 1s, not hardcoded 30s; took {elapsed:?}"
    );
}

#[tokio::test]
async fn test_pi_launch_bare_pi_resolves_and_starts_via_node() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::config::AgentConfig;
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");
    let npm_bin = temp.path().join("npm");
    fs::create_dir_all(&npm_bin).expect("create npm bin");

    // Create pi.cmd
    fs::write(npm_bin.join("pi.cmd"), "@echo off\r\n").expect("write pi.cmd");

    // Create node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js
    let bundle_dir = npm_bin
        .join("node_modules")
        .join("@earendil-works")
        .join("pi-coding-agent")
        .join("dist")
        .join("bundle");
    fs::create_dir_all(&bundle_dir).expect("create bundle dir");

    let cli_script = r#"
const readline = require('readline');
const rl = readline.createInterface({ input: process.stdin, output: process.stdout, terminal: false });
rl.on('line', (line) => {
    try {
        const obj = JSON.parse(line);
        if (obj.type === 'get_state') {
            console.log(JSON.stringify({ type: 'response', id: obj.id, command: 'get_state', success: true }));
        }
    } catch (e) {}
});
"#;
    fs::write(bundle_dir.join("cli.js"), cli_script).expect("write cli.js");

    let original_path = std::env::var_os("PATH").unwrap_or_default();
    let mut new_path = npm_bin.as_os_str().to_os_string();
    new_path.push(";");
    new_path.push(&original_path);
    unsafe {
        std::env::set_var("PATH", &new_path);
    }

    let prof_dir = temp.path().join("profile");
    let cfg = AgentConfig {
        command: "pi".to_string(),
        transport: "pi-rpc".to_string(),
        ..Default::default()
    };
    let adapter = PiAdapter::with_profile_dir(cfg, prof_dir, Arc::new(KeyResolver::new()), 10);

    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        ..Default::default()
    };

    let start_res = adapter.start(&spec).await;
    unsafe {
        std::env::set_var("PATH", original_path);
    }

    assert!(start_res.is_ok(), "start failed: {:?}", start_res.err());
}

#[tokio::test]
async fn test_pi_adapter_extension_flags() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::config::AgentConfig;
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");

    // Case 1: default flags must include --no-approve and --no-extensions, no -e
    {
        let prof = temp.path().join("p1");
        let cfg = fake_agent_config();
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            dirs: vec![temp.path().to_path_buf()],
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 1");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 1");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 1");
        assert!(
            args.contains(&"--no-approve".to_string()),
            "must always pass --no-approve"
        );
        assert!(
            args.contains(&"--no-extensions".to_string()),
            "default config must pass --no-extensions"
        );
        assert!(
            !args.contains(&"-e".to_string()),
            "default config must not pass -e"
        );
        adapter.stop(handle).await.expect("stop 1");
    }

    // Case 2: load_profile_extensions = true omits --no-extensions
    {
        let prof = temp.path().join("p2");
        let cfg = AgentConfig {
            load_profile_extensions: true,
            ..fake_agent_config()
        };
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            dirs: vec![temp.path().to_path_buf()],
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 2");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 2");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 2");
        assert!(
            args.contains(&"--no-approve".to_string()),
            "must always pass --no-approve"
        );
        assert!(
            !args.contains(&"--no-extensions".to_string()),
            "load_profile_extensions = true must omit --no-extensions"
        );
        adapter.stop(handle).await.expect("stop 2");
    }

    // Case 3: config extensions pass -e <ext> for each extension
    {
        let prof = temp.path().join("p3");
        let cfg = AgentConfig {
            extensions: vec!["npm:pi-antigravity".to_string(), "local:my-extension".to_string()],
            ..fake_agent_config()
        };
        let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
        let spec = SessionSpec {
            dirs: vec![temp.path().to_path_buf()],
            ..SessionSpec::default()
        };
        let handle = adapter.start(&spec).await.expect("start 3");
        let args_content = fs::read_to_string(prof.join("args.json")).expect("read args 3");
        let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args 3");
        assert!(
            args.contains(&"--no-approve".to_string()),
            "must always pass --no-approve"
        );
        assert!(
            args.contains(&"--no-extensions".to_string()),
            "load_profile_extensions = false must pass --no-extensions"
        );

        // Verify each -e flag is followed by its extension argument
        let e_indices: Vec<usize> = args
            .iter()
            .enumerate()
            .filter(|(_, arg)| *arg == "-e")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(e_indices.len(), 2, "expected two -e flags");
        assert_eq!(
            args.get(e_indices[0] + 1).map(String::as_str),
            Some("npm:pi-antigravity")
        );
        assert_eq!(
            args.get(e_indices[1] + 1).map(String::as_str),
            Some("local:my-extension")
        );

        adapter.stop(handle).await.expect("stop 3");
    }
}

#[test]
fn test_write_profile_files_preserves_non_ollama_providers() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("prof_antigravity");

    // Case 1: provider = "antigravity", has_key = false -> providers: {}
    gateway::adapters::pi::write_profile_files(&prof, "antigravity", "gemini-3.8-flash", None, false)
        .expect("write profile files antigravity no key");
    let models_file = prof.join("models.json");
    let val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&models_file).unwrap()).expect("parse models.json");
    assert_eq!(
        val["providers"],
        serde_json::json!({}),
        "non-ollama provider without key must write empty providers map"
    );

    // Case 2 (P5 decision 10): provider = "antigravity", has_key = true -> only the key is
    // overridden; the built-in base URL and model list stay (no custom block).
    gateway::adapters::pi::write_profile_files(&prof, "antigravity", "gemini-3.8-flash", None, true)
        .expect("write profile files antigravity with key");
    let val_key: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&models_file).unwrap()).expect("parse models.json");
    assert_eq!(
        val_key["providers"],
        serde_json::json!({"antigravity": {"apiKey": "$GATEWAY_PROVIDER_KEY"}})
    );

    // Case 3: provider = "ollama", has_key = false -> ollama provider written
    let prof_ollama = temp.path().join("prof_ollama");
    gateway::adapters::pi::write_profile_files(&prof_ollama, "ollama", "gemma4:31b-cloud", None, false)
        .expect("write profile files ollama no key");
    let val_ollama: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(prof_ollama.join("models.json")).unwrap())
            .expect("parse models.json");
    assert_eq!(
        val_ollama["providers"]["ollama"]["baseUrl"],
        "https://ollama.com/v1"
    );
    assert_eq!(
        val_ollama["providers"]["ollama"]["models"][0]["id"],
        "gemma4:31b-cloud"
    );
}

#[tokio::test]
async fn test_pi_adapter_spec_extensions_flag() {
    use gateway::adapters::pi::PiAdapter;
    use gateway::adapters::{Adapter, SessionSpec};
    use gateway::keys::KeyResolver;

    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p_spec_ext");
    let cfg = fake_agent_config();
    let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![temp.path().to_path_buf()],
        extensions: vec!["npm:pi-antigravity".to_string()],
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start");
    let args_content = fs::read_to_string(prof.join("args.json")).expect("read args");
    let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args");
    let e_idx = args.iter().position(|a| a == "-e");
    assert!(e_idx.is_some(), "must pass -e flag for spec.extensions");
    assert_eq!(
        args.get(e_idx.unwrap() + 1).map(String::as_str),
        Some("npm:pi-antigravity")
    );
    adapter.stop(handle).await.expect("stop");
}

#[tokio::test]
async fn test_supervisor_threads_profile_extensions_to_session_spec() {
    use gateway::adapters::AgentKind;
    use gateway::adapters::pi::PiAdapter;
    use gateway::config::ServerConfig;
    use gateway::keying::{Binding, ConversationKey};
    use gateway::keys::KeyResolver;
    use gateway::policy::PolicyLevel;
    use gateway::supervisor::Supervisor;
    use std::collections::HashMap;

    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("prof_threaded");
    let work_dir = temp.path().join("work");
    fs::create_dir_all(&work_dir).expect("create work dir");

    let cfg = fake_agent_config();
    let adapter = std::sync::Arc::new(PiAdapter::with_profile_dir(
        cfg,
        prof.clone(),
        std::sync::Arc::new(KeyResolver::new()),
        30,
    ));

    let mut adapters = HashMap::new();
    adapters.insert(
        AgentKind::Pi,
        adapter.clone() as std::sync::Arc<dyn gateway::adapters::Adapter>,
    );

    let srv_cfg = ServerConfig {
        start_timeout_seconds: 5,
        ..ServerConfig::default()
    };
    let supervisor = Supervisor::new_with_adapters(srv_cfg, adapters);

    // Register profile extensions for profile "my_prof"
    supervisor.register_profile_extensions(
        "my_prof",
        vec!["npm:pi-antigravity".to_string(), "local:threaded-ext".to_string()],
    );

    let binding = Binding {
        key: ConversationKey {
            profile: "my_prof".to_string(),
            key: "conv-1".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::None,
        dirs: vec![work_dir],
    };

    let lease = supervisor
        .acquire(&binding, AgentKind::Pi, false)
        .await
        .expect("acquire lease");

    let args_content = fs::read_to_string(prof.join("args.json")).expect("read args");
    let args: Vec<String> = serde_json::from_str(&args_content).expect("parse args");

    let e_indices: Vec<usize> = args
        .iter()
        .enumerate()
        .filter(|(_, arg)| *arg == "-e")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        e_indices.len(),
        2,
        "expected 2 -e flags from threaded profile extensions"
    );
    assert_eq!(
        args.get(e_indices[0] + 1).map(String::as_str),
        Some("npm:pi-antigravity")
    );
    assert_eq!(
        args.get(e_indices[1] + 1).map(String::as_str),
        Some("local:threaded-ext")
    );

    drop(lease);
}

/// Starts the fake agent with the given config and spec; returns the recorded args.
async fn start_and_read_args(
    cfg: AgentConfig,
    prof: std::path::PathBuf,
    spec_exts: Vec<String>,
    dir: &std::path::Path,
) -> Vec<String> {
    use gateway::adapters::SessionSpec;
    use gateway::adapters::pi::PiAdapter;
    let adapter = PiAdapter::with_profile_dir(cfg, prof.clone(), Arc::new(KeyResolver::new()), 30);
    let spec = SessionSpec {
        dirs: vec![dir.to_path_buf()],
        extensions: spec_exts,
        ..SessionSpec::default()
    };
    let handle = adapter.start(&spec).await.expect("start");
    let content = fs::read_to_string(prof.join("args.json")).expect("read args");
    adapter.stop(handle).await.expect("stop");
    serde_json::from_str(&content).expect("parse args")
}

fn make_pkg(prof: &std::path::Path, name: &str) {
    fs::create_dir_all(prof.join("npm").join("node_modules").join(name)).expect("pkg dir");
}

fn e_values(args: &[String]) -> Vec<String> {
    args.iter()
        .enumerate()
        .filter(|(_, a)| *a == "-e")
        .filter_map(|(i, _)| args.get(i + 1).cloned())
        .collect()
}

#[tokio::test]
async fn test_pi_extension_skipped_when_profile_has_package_config() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    make_pkg(&prof, "pi-antigravity");
    let cfg = AgentConfig {
        load_profile_extensions: true,
        extensions: vec!["npm:pi-antigravity".to_string()],
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec![], temp.path()).await;
    assert!(e_values(&args).is_empty(), "no -e expected: {args:?}");
    assert!(!args.contains(&"--no-extensions".to_string()));
}

#[tokio::test]
async fn test_pi_extension_skipped_when_profile_has_package_spec() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    make_pkg(&prof, "pi-antigravity");
    let cfg = AgentConfig {
        load_profile_extensions: true,
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec!["npm:pi-antigravity".to_string()], temp.path()).await;
    assert!(e_values(&args).is_empty(), "no -e expected: {args:?}");
    assert!(!args.contains(&"--no-extensions".to_string()));
}

#[tokio::test]
async fn test_pi_extension_passed_when_package_absent() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    let cfg = AgentConfig {
        load_profile_extensions: true,
        extensions: vec!["npm:pi-antigravity".to_string()],
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec![], temp.path()).await;
    assert_eq!(e_values(&args), vec!["npm:pi-antigravity".to_string()]);
}

#[tokio::test]
async fn test_pi_extension_passed_when_profile_extensions_off() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    make_pkg(&prof, "pi-antigravity");
    let cfg = AgentConfig {
        load_profile_extensions: false,
        extensions: vec!["npm:pi-antigravity".to_string()],
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec![], temp.path()).await;
    assert_eq!(e_values(&args), vec!["npm:pi-antigravity".to_string()]);
    assert!(args.contains(&"--no-extensions".to_string()));
}

#[tokio::test]
async fn test_pi_extension_versioned_and_scoped_specs_matched() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    make_pkg(&prof, "pi-antigravity");
    make_pkg(&prof, "@scope/ext");
    let cfg = AgentConfig {
        load_profile_extensions: true,
        extensions: vec![
            "npm:pi-antigravity@1.0.0".to_string(),
            "npm:@scope/ext@2".to_string(),
            "npm:other@3".to_string(),
        ],
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec![], temp.path()).await;
    assert_eq!(e_values(&args), vec!["npm:other@3".to_string()]);
}

#[tokio::test]
async fn test_pi_non_npm_extension_always_passed() {
    let temp = tempfile::tempdir().expect("temp dir");
    let prof = temp.path().join("p");
    make_pkg(&prof, "my-extension");
    let cfg = AgentConfig {
        load_profile_extensions: true,
        extensions: vec!["local:my-extension".to_string()],
        ..fake_agent_config()
    };
    let args = start_and_read_args(cfg, prof, vec![], temp.path()).await;
    assert_eq!(e_values(&args), vec!["local:my-extension".to_string()]);
}

#[test]
fn test_write_profile_files_builtin_providers_p5() {
    let temp = tempfile::tempdir().expect("temp dir");
    let read = |dir: &std::path::Path| -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(dir.join("models.json")).unwrap()).expect("parse")
    };
    // mistral with a key: only the apiKey, which is an env reference and never a value
    let with_key = temp.path().join("m_key");
    gateway::adapters::pi::write_profile_files(&with_key, "mistral", "ministral-8b-latest", None, true)
        .expect("write");
    assert_eq!(
        read(&with_key),
        serde_json::json!({"providers": {"mistral": {"apiKey": "$GATEWAY_PROVIDER_KEY"}}})
    );
    // mistral without a key
    let no_key = temp.path().join("m_nokey");
    gateway::adapters::pi::write_profile_files(&no_key, "mistral", "ministral-8b-latest", None, false)
        .expect("write");
    assert_eq!(read(&no_key), serde_json::json!({"providers": {}}));
    // a given base URL keeps the custom block, whatever the provider
    let custom = temp.path().join("m_custom");
    gateway::adapters::pi::write_profile_files(&custom, "mistral", "m", Some("http://127.0.0.1:1/v1"), true)
        .expect("write");
    assert_eq!(
        read(&custom)["providers"]["mistral"]["baseUrl"],
        "http://127.0.0.1:1/v1"
    );
    // ollama is unchanged
    let ollama = temp.path().join("o");
    gateway::adapters::pi::write_profile_files(&ollama, "ollama", "gemma4:31b-cloud", None, true)
        .expect("write");
    let o = read(&ollama);
    assert_eq!(o["providers"]["ollama"]["baseUrl"], "https://ollama.com/v1");
    assert_eq!(o["providers"]["ollama"]["apiKey"], "$GATEWAY_PROVIDER_KEY");
    assert_eq!(o["providers"]["ollama"]["models"][0]["id"], "gemma4:31b-cloud");
}
