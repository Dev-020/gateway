//! End-to-end integration tests for Pi wiring into `gateway serve` and `gateway check` (Step S3).

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use gateway::supervisor::job::is_process_alive;

const GATEWAY_BIN: &str = env!("CARGO_BIN_EXE_gateway");
const FAKE_AGENT_BIN: &str = env!("CARGO_BIN_EXE_fake-agent");
const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef";

fn write_test_config(dir: &std::path::Path, port: u16, custom_pi_cmd: Option<&str>) -> PathBuf {
    let cfg_path = dir.join("gateway.toml");
    let cmd = custom_pi_cmd.unwrap_or(FAKE_AGENT_BIN).replace('\\', "/");
    let toml = format!(
        r#"
[server]
bind = "127.0.0.1"
port = {port}

[gateway]
model_name = "orion"

[agents.pi]
transport = "pi-rpc"
command = "{cmd}"

[profiles.test]
token = "{TEST_TOKEN}"
allowed_agents = ["fake", "pi"]
default_agent = "pi"
conversation_key = "header:x-conversation-id"
"#
    );
    fs::write(&cfg_path, toml).expect("write config");
    cfg_path
}

async fn wait_for_server(port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/models");
    for _ in 0..60 {
        if let Ok(resp) = client
            .get(&url)
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .send()
            .await
            && resp.status().is_success()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("gateway serve on port {port} failed to become ready");
}

#[tokio::test]
async fn test_e2e_chat_serve_orion_pi_streaming_and_non_streaming() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    fs::create_dir_all(&data_dir).expect("create data dir");
    let port = 18471;
    let cfg_path = write_test_config(temp.path(), port, None);

    let mut server = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            &port.to_string(),
        ])
        .spawn()
        .expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();

    // 1. Streaming chat completion with orion/pi
    let stream_payload = serde_json::json!({
        "model": "orion/pi",
        "stream": true,
        "messages": [
            { "role": "user", "content": "hello streaming pi" }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&stream_payload)
        .send()
        .await
        .expect("send streaming request");

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body = resp.text().await.expect("read stream body");
    assert!(body.contains("hello streaming pi"), "body: {body}");
    assert!(body.contains("[DONE]"), "body must finish with [DONE]: {body}");

    // 2. Non-streaming chat completion with orion/pi
    let non_stream_payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": "hello non-streaming pi" }
        ]
    });

    let resp_ns = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&non_stream_payload)
        .send()
        .await
        .expect("send non-streaming request");

    assert_eq!(resp_ns.status(), reqwest::StatusCode::OK);
    let json_ns: serde_json::Value = resp_ns.json().await.expect("parse json");
    let content = json_ns
        .pointer("/choices/0/message/content")
        .and_then(|v| v.as_str())
        .expect("content");
    assert!(content.contains("hello non-streaming pi"), "content: {content}");
    let finish_reason = json_ns
        .pointer("/choices/0/finish_reason")
        .and_then(|v| v.as_str())
        .expect("finish_reason");
    assert_eq!(finish_reason, "stop");

    let _ = server.kill().await;
}

#[tokio::test]
async fn test_three_parallel_conversations_no_crosstalk() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    fs::create_dir_all(&data_dir).expect("create data dir");
    let port = 18472;
    let cfg_path = write_test_config(temp.path(), port, None);

    let mut server = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            &port.to_string(),
        ])
        .spawn()
        .expect("spawn gateway serve");

    wait_for_server(port).await;

    let client = reqwest::Client::new();

    let make_request = |name: &'static str| {
        let cl = client.clone();
        async move {
            let payload = serde_json::json!({
                "model": "orion/pi",
                "stream": false,
                "messages": [
                    { "role": "user", "content": format!("{name} #slow 100 #pid") }
                ]
            });
            let resp = cl
                .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
                .header("Authorization", format!("Bearer {TEST_TOKEN}"))
                .header("X-Conversation-Id", format!("conv-{}", name))
                .json(&payload)
                .send()
                .await
                .expect("send request");
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let json: serde_json::Value = resp.json().await.expect("parse json");
            json.pointer("/choices/0/message/content")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        }
    };

    let f1 = make_request("alpha");
    let f2 = make_request("beta");
    let f3 = make_request("gamma");

    let (r1, r2, r3) = tokio::join!(f1, f2, f3);
    assert!(
        r1.contains("alpha") && !r1.contains("beta") && !r1.contains("gamma"),
        "r1: {r1}"
    );
    assert!(
        r2.contains("beta") && !r2.contains("alpha") && !r2.contains("gamma"),
        "r2: {r2}"
    );
    assert!(
        r3.contains("gamma") && !r3.contains("alpha") && !r3.contains("beta"),
        "r3: {r3}"
    );

    let extract_pid = |s: &str| -> u32 {
        let idx = s.find("pid:").expect("response must contain pid:");
        let after = &s[idx + 4..];
        after
            .split_whitespace()
            .next()
            .and_then(|p| p.parse().ok())
            .expect("parse pid")
    };

    let p1 = extract_pid(&r1);
    let p2 = extract_pid(&r2);
    let p3 = extract_pid(&r3);

    assert!(
        p1 != p2 && p2 != p3 && p1 != p3,
        "three distinct agent processes expected: p1={p1}, p2={p2}, p3={p3}"
    );

    let _ = server.kill().await;
}

#[tokio::test]
async fn test_gateway_check_output_with_pi_health_and_no_secrets() {
    let temp = tempfile::tempdir().expect("temp dir");
    let port = 18473;
    let cfg_path = write_test_config(temp.path(), port, None);

    let output = tokio::process::Command::new(GATEWAY_BIN)
        .args(["check", "--config", &cfg_path.to_string_lossy()])
        .output()
        .await
        .expect("run gateway check");

    assert!(output.status.success(), "gateway check must exit with 0");
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        stdout.contains("agent 'pi': healthy"),
        "stdout must report pi as healthy: {stdout}"
    );
    assert!(
        !stdout.contains(TEST_TOKEN),
        "stdout must never contain profile token: {stdout}"
    );
}

#[tokio::test]
async fn test_gateway_check_respects_data_dir() {
    let temp = tempfile::tempdir().expect("temp dir");
    let custom_data_dir = temp.path().join("custom_data");
    fs::create_dir_all(&custom_data_dir).expect("create custom data dir");
    let port = 18475;
    let cfg_path = write_test_config(temp.path(), port, None);

    let output = tokio::process::Command::new(GATEWAY_BIN)
        .args([
            "check",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &custom_data_dir.to_string_lossy(),
        ])
        .output()
        .await
        .expect("run gateway check with --data-dir");

    assert!(output.status.success(), "gateway check must exit with 0");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("agent 'pi': healthy"), "stdout: {stdout}");
}

#[tokio::test]
async fn test_e2e_job_object_kills_agent_and_grandchild() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("data");
    let job_dir = temp.path().join("job");
    fs::create_dir_all(&data_dir).expect("create data dir");
    fs::create_dir_all(&job_dir).expect("create job dir");
    let port = 18474;
    let cfg_path = write_test_config(temp.path(), port, None);

    let mut server = tokio::process::Command::new(GATEWAY_BIN)
        .kill_on_drop(true)
        .args([
            "serve",
            "--config",
            &cfg_path.to_string_lossy(),
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--port",
            &port.to_string(),
        ])
        .spawn()
        .expect("spawn gateway serve");

    wait_for_server(port).await;

    // Send a prompt with #child <job_dir> to orion/pi
    let client = reqwest::Client::new();
    let prompt = format!("#child {}", job_dir.to_string_lossy().replace('\\', "/"));
    let payload = serde_json::json!({
        "model": "orion/pi",
        "stream": false,
        "messages": [
            { "role": "user", "content": prompt }
        ]
    });

    let resp = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&payload)
        .send()
        .await
        .expect("send request");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // Wait until child.pid and fake_agent.pid are written
    let child_pid_file = job_dir.join("child.pid");
    let fake_agent_pid_file = job_dir.join("fake_agent.pid");
    for _ in 0..50 {
        if child_pid_file.exists() && fake_agent_pid_file.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(child_pid_file.exists(), "child.pid must exist");
    assert!(fake_agent_pid_file.exists(), "fake_agent.pid must exist");

    let agent_pid: u32 = fs::read_to_string(&fake_agent_pid_file)
        .expect("read fake_agent pid")
        .trim()
        .parse()
        .expect("parse fake_agent pid");
    let grandchild_pid: u32 = fs::read_to_string(&child_pid_file)
        .expect("read child pid")
        .trim()
        .parse()
        .expect("parse child pid");

    assert!(is_process_alive(agent_pid), "fake agent must be alive");
    assert!(is_process_alive(grandchild_pid), "grandchild must be alive");

    // Kill gateway hard
    server.kill().await.expect("kill gateway server");

    // Both agent_pid and grandchild_pid must be gone within 5 s
    let mut gone = false;
    for _ in 0..50 {
        if !is_process_alive(agent_pid) && !is_process_alive(grandchild_pid) {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        gone,
        "both agent PID ({agent_pid}) and grandchild PID ({grandchild_pid}) must terminate within 5s after gateway process is killed"
    );
}
