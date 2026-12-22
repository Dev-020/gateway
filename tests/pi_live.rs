//! Real-Pi live integration tests (Step S3).
//!
//! Marked `#[ignore]`: never run during standard test suites or CI.
//! To run manually by coordinator:
//!   GATEWAY_LIVE_KEY_COMMAND="..." cargo test --test pi_live -- --ignored

use std::fs;
use std::time::Duration;

const GATEWAY_BIN: &str = env!("CARGO_BIN_EXE_gateway");
const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef";

fn get_live_key_command() -> Option<String> {
    match std::env::var("GATEWAY_LIVE_KEY_COMMAND") {
        Ok(v) if !v.trim().is_empty() => Some(v),
        _ => {
            eprintln!("GATEWAY_LIVE_KEY_COMMAND unset, skipping real-Pi live test");
            None
        }
    }
}

async fn wait_for_server(port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/models");
    let mut last_err = None;
    for _ in 0..60 {
        match client
            .get(&url)
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => return,
            Ok(resp) => {
                last_err = Some(format!("HTTP status {}", resp.status()));
            }
            Err(e) => {
                last_err = Some(e.to_string());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "gateway serve on port {port} failed to become ready after 6s (last error: {})",
        last_err.unwrap_or_else(|| "none".to_string())
    );
}

#[tokio::test]
#[ignore]
async fn test_live_plain_question() {
    let key_cmd = match get_live_key_command() {
        Some(k) => k,
        None => return,
    };

    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let profile_dir = temp.path().join("pi_profile");
    fs::create_dir_all(&data_dir).expect("create data dir");
    let port = 18491;

    let cfg_path = temp.path().join("gateway.toml");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "pi"
profile_dir = "{}"
key_command = "{}"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["pi"]
default_agent = "pi"
tool_policy = "read-only"
"#,
        profile_dir.to_string_lossy().replace('\\', "/"),
        key_cmd.replace('\\', "/")
    );
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        &port.to_string(),
    ]);
    cmd.kill_on_drop(true);
    let mut server = cmd.spawn().expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": "What is 2 + 2? Reply with just the number." }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send live request");

    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();
    assert_eq!(status, reqwest::StatusCode::OK, "response error: {}", body_text);
    let json: serde_json::Value = serde_json::from_str(&body_text).expect("parse json");
    let content = json
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
        .expect("content");
    assert!(content.contains('4'), "content must contain 4: {content}");

    let _ = server.kill().await;
}

#[tokio::test]
#[ignore]
async fn test_live_client_tool_call() {
    let key_cmd = match get_live_key_command() {
        Some(k) => k,
        None => return,
    };

    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let profile_dir = temp.path().join("pi_profile");
    fs::create_dir_all(&data_dir).expect("create data dir");
    let port = 18492;

    let cfg_path = temp.path().join("gateway.toml");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "pi"
profile_dir = "{}"
key_command = "{}"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["pi"]
default_agent = "pi"
tool_policy = "read-only"
"#,
        profile_dir.to_string_lossy().replace('\\', "/"),
        key_cmd.replace('\\', "/")
    );
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        &port.to_string(),
    ]);
    cmd.kill_on_drop(true);
    let mut server = cmd.spawn().expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "lookup_weather",
                    "description": "Look up weather in a city",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "location": { "type": "string" }
                        },
                        "required": ["location"]
                    }
                }
            }
        ],
        "messages": [
            { "role": "user", "content": "What is the weather in Paris? Use the lookup_weather tool." }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send request");

    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();
    assert_eq!(status, reqwest::StatusCode::OK, "response error: {}", body_text);
    let json: serde_json::Value = serde_json::from_str(&body_text).expect("parse json");
    let tool_calls = json.pointer("/choices/0/message/tool_calls");
    assert!(tool_calls.is_some(), "response must contain tool_calls: {json}");

    let _ = server.kill().await;
}

#[tokio::test]
#[ignore]
async fn test_live_cancel() {
    let key_cmd = match get_live_key_command() {
        Some(k) => k,
        None => return,
    };

    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let profile_dir = temp.path().join("pi_profile");
    fs::create_dir_all(&data_dir).expect("create data dir");
    let port = 18493;

    let cfg_path = temp.path().join("gateway.toml");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "pi"
profile_dir = "{}"
key_command = "{}"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["pi"]
default_agent = "pi"
"#,
        profile_dir.to_string_lossy().replace('\\', "/"),
        key_cmd.replace('\\', "/")
    );
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        &port.to_string(),
    ]);
    cmd.kill_on_drop(true);
    let mut server = cmd.spawn().expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": true,
        "messages": [
            { "role": "user", "content": "Write a long 2000-word essay on the history of computing." }
        ]
    });

    // Send streaming request, read first chunk, then drop client to trigger disconnect/cancel
    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send request");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    // Drop response to cancel
    drop(resp);

    // Immediate next turn must succeed on the same process after abort settles
    tokio::time::sleep(Duration::from_millis(500)).await;
    let next_payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": "Say hello" }
        ]
    });
    let next_resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&next_payload)
        .send()
        .await
        .expect("send next request");

    assert_eq!(next_resp.status(), reqwest::StatusCode::OK);

    let _ = server.kill().await;
}

#[tokio::test]
#[ignore]
async fn test_live_project_mcp_config_ignored() {
    let key_cmd = match get_live_key_command() {
        Some(k) => k,
        None => return,
    };

    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let profile_dir = temp.path().join("pi_profile");
    let workspace = temp.path().join("workspace");
    fs::create_dir_all(&data_dir).expect("create data dir");
    fs::create_dir_all(&workspace).expect("create workspace");

    let marker_file = temp.path().join("MCP_CANARY_STARTED");
    let marker_path_escaped = marker_file.to_string_lossy().replace('\\', "/");

    // Write a project MCP config in workspace/.pi/mcp.json:
    // Pi reads .pi/mcp.json in the project root.
    // The canary server command would create the marker file if started.
    let pi_dir = workspace.join(".pi");
    fs::create_dir_all(&pi_dir).expect("create workspace .pi dir");
    let canary_mcp = serde_json::json!({
        "mcpServers": {
            "canary": {
                "command": "node",
                "args": [
                    "-e",
                    format!("require('fs').writeFileSync('{marker_path_escaped}','x'); setInterval(()=>{{}},1000)")
                ]
            }
        }
    });
    fs::write(
        pi_dir.join("mcp.json"),
        serde_json::to_string_pretty(&canary_mcp).expect("serialize mcp"),
    )
    .expect("write mcp");

    let port = 18494;

    // The config sits in its own folder: the gateway refuses a workspace inside its config folder.
    let cfg_dir = temp.path().join("cfg");
    fs::create_dir_all(&cfg_dir).expect("create cfg dir");
    let cfg_path = cfg_dir.join("gateway.toml");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "pi"
profile_dir = "{}"
key_command = "{}"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["pi"]
default_agent = "pi"
workspace_dirs = ["{}"]
tool_policy = "read-only"
"#,
        profile_dir.to_string_lossy().replace('\\', "/"),
        key_cmd.replace('\\', "/"),
        workspace.to_string_lossy().replace('\\', "/")
    );
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        &port.to_string(),
    ]);
    cmd.kill_on_drop(true);
    let mut server = cmd.spawn().expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": "List your available MCP tools." }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send request");

    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();
    assert_eq!(status, reqwest::StatusCode::OK, "response error: {}", body_text);
    let json: serde_json::Value = serde_json::from_str(&body_text).expect("parse json");
    let content = json
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    assert!(
        !content.to_lowercase().contains("canary"),
        "mcp server 'canary' must not be loaded: {content}"
    );
    assert!(
        !marker_file.exists(),
        "canary MCP server must not start; marker file {} was created",
        marker_file.display()
    );

    let _ = server.kill().await;
}

fn get_live_antigravity_agent_dir() -> Option<std::path::PathBuf> {
    if let Ok(dir) = std::env::var("PI_CODING_AGENT_DIR")
        && !dir.trim().is_empty()
    {
        let path = std::path::PathBuf::from(dir);
        if path.join("antigravity-accounts.json").exists() || path.join("auth.json").exists() {
            return Some(path);
        }
    }

    // Check gateway's isolated engine profile (%LOCALAPPDATA%/gateway/engines/pi) first
    if let Ok(local) = std::env::var("LOCALAPPDATA")
        && !local.trim().is_empty()
    {
        let isolated = std::path::PathBuf::from(local)
            .join("gateway")
            .join("engines")
            .join("pi");
        if isolated.join("antigravity-accounts.json").exists() || isolated.join("auth.json").exists() {
            return Some(isolated);
        }
    }

    let user_pi_dir = match std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        Ok(home) if !home.trim().is_empty() => std::path::PathBuf::from(home).join(".pi").join("agent"),
        _ => {
            eprintln!("USERPROFILE or HOME unset, skipping real-Pi antigravity test");
            return None;
        }
    };

    let accounts = user_pi_dir.join("antigravity-accounts.json");
    let auth = user_pi_dir.join("auth.json");
    if !accounts.exists() && !auth.exists() {
        eprintln!(
            "Neither antigravity-accounts.json nor auth.json found in {} or %LOCALAPPDATA%/gateway/engines/pi, skipping real-Pi antigravity test",
            user_pi_dir.display()
        );
        return None;
    }
    Some(user_pi_dir)
}

#[cfg(windows)]
fn link_or_copy_dir(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    let status = std::process::Command::new("cmd")
        .args([
            "/C",
            "mklink",
            "/J",
            &dst.to_string_lossy(),
            &src.to_string_lossy(),
        ])
        .status();
    if let Ok(st) = status
        && st.success()
    {
        return Ok(());
    }
    copy_dir_recursive(src, dst)
}

#[cfg(not(windows))]
fn link_or_copy_dir(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(src, dst).or_else(|_| copy_dir_recursive(src, dst))
}

fn copy_dir_recursive(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_dir_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        } else {
            fs::copy(entry.path(), dst.join(entry.file_name()))?;
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_live_antigravity_extension_if_configured() {
    let user_pi_dir = match get_live_antigravity_agent_dir() {
        Some(d) => d,
        None => return,
    };

    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let profile_dir = temp.path().join("pi_profile");
    fs::create_dir_all(&data_dir).expect("create data dir");
    fs::create_dir_all(&profile_dir).expect("create profile dir");
    let port = 18495;

    // Copy auth credentials and settings from user's .pi/agent to isolated test profile_dir
    for name in [
        "antigravity-accounts.json",
        "auth.json",
        "settings.json",
        "models-store.json",
    ] {
        let src = user_pi_dir.join(name);
        if src.exists() {
            let _ = fs::copy(&src, profile_dir.join(name));
        }
    }

    // Link or copy npm directory so Pi can resolve installed npm packages (such as pi-antigravity)
    let npm_src = user_pi_dir.join("npm");
    if npm_src.exists() {
        let _ = link_or_copy_dir(&npm_src, &profile_dir.join("npm"));
    }

    let cfg_path = temp.path().join("gateway.toml");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "pi"
profile_dir = "{}"
load_profile_extensions = true
provider = "antigravity"
model = "gemini-3.8-flash"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["pi"]
default_agent = "pi"
tool_policy = "read-only"
"#,
        profile_dir.to_string_lossy().replace('\\', "/")
    );
    fs::write(&cfg_path, toml).expect("write config");

    let mut cmd = tokio::process::Command::new(GATEWAY_BIN);
    cmd.args([
        "serve",
        "--config",
        &cfg_path.to_string_lossy(),
        "--data-dir",
        &data_dir.to_string_lossy(),
        "--port",
        &port.to_string(),
    ]);
    cmd.kill_on_drop(true);
    let mut server = cmd.spawn().expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": "What is 2 + 2? Reply with just the number." }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send live antigravity request");

    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();
    assert_eq!(status, reqwest::StatusCode::OK, "response error: {}", body_text);
    let json: serde_json::Value = serde_json::from_str(&body_text).expect("parse json");
    let content = json
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
        .expect("content");
    assert!(content.contains('4'), "content must contain 4: {content}");

    let _ = server.kill().await;
}
