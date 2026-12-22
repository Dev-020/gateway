//! Tests for `gateway ask <prompt>` CLI client.

mod support;

use std::fs;
use support::guard::ServerGuard;

use assert_cmd::Command;
use gateway::config::{Config, init_config};

async fn start_ask_server(config_path: &std::path::Path) -> (String, ServerGuard) {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{port}");

    let mut cfg = Config::load_from_path(config_path).unwrap();
    cfg.server.port = port;

    let data = tempfile::tempdir().unwrap();
    let data_dir = data.path().to_path_buf();
    tokio::spawn(async move {
        let _ = gateway::serve_with_shutdown(cfg, data_dir, listener, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    (base_url, ServerGuard::new(shutdown_tx, data))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_streamed_echo_and_no_token_in_output() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    // Initialize config (creates `zephium` and `cli` profiles)
    init_config(&config_path).unwrap();

    // Read cli token to verify it never appears in stdout or stderr
    let cfg = Config::load_from_path(&config_path).unwrap();
    let cli_token = cfg.profiles.get("cli").unwrap().token.expose_secret();

    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    // 1. Streamed echo
    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let assert = cmd
        .args([
            "ask",
            "hello streamed ask",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();

    assert!(
        stdout.contains("echo: hello streamed ask"),
        "stdout must contain streamed echo: '{stdout}'"
    );

    // Verify token never leaked
    assert!(
        !stdout.contains(cli_token),
        "stdout must never leak profile token"
    );
    assert!(
        !stderr.contains(cli_token),
        "stderr must never leak profile token"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_no_stream_json_reply() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    init_config(&config_path).unwrap();
    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let assert = cmd
        .args([
            "ask",
            "hello json ask",
            "--no-stream",
            "--json",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();

    let parsed: serde_json::Value = serde_json::from_str(stdout.trim()).expect("stdout must be valid JSON");
    assert_eq!(parsed["object"], "chat.completion");
    assert_eq!(parsed["choices"][0]["message"]["content"], "echo: hello json ask");
    assert_eq!(parsed["choices"][0]["finish_reason"], "stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_tools_printed_as_tool_calls() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    init_config(&config_path).unwrap();
    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    let tools_prompt = r#"#tools [{"name": "web_search", "arguments": {"query": "rust lang"}}]"#;

    // Test with --client-tool flag offered
    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let assert = cmd
        .args([
            "ask",
            tools_prompt,
            "--client-tool",
            "web_search",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();

    // Verify printed tool call as JSON line
    let line = stdout
        .lines()
        .find(|l| l.contains("web_search"))
        .expect("must output a tool call line containing 'web_search'");

    let call_json: serde_json::Value = serde_json::from_str(line).expect("must parse tool call JSON");
    assert_eq!(call_json["type"], "function");
    assert_eq!(call_json["function"]["name"], "web_search");
    let args: serde_json::Value =
        serde_json::from_str(call_json["function"]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(args["query"], "rust lang");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_profile_selection_and_token_omission() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    init_config(&config_path).unwrap();

    let content = fs::read_to_string(&config_path).unwrap();
    assert!(content.contains("[profiles.zephium]"));
    assert!(content.contains("[profiles.cli]"));

    let cfg = Config::load_from_path(&config_path).unwrap();
    let zephium_token = cfg.profiles.get("zephium").unwrap().token.expose_secret();
    let cli_token = cfg.profiles.get("cli").unwrap().token.expose_secret();
    assert_ne!(zephium_token, cli_token, "tokens must be unique");

    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    // Call ask explicitly specifying profile zephium
    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let assert = cmd
        .args([
            "ask",
            "hello zephium profile",
            "--profile",
            "zephium",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();

    assert!(stdout.contains("echo: hello zephium profile"));
    assert!(!stdout.contains(zephium_token));
    assert!(!stderr.contains(zephium_token));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_fails_on_streaming_error_chunk() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    init_config(&config_path).unwrap();
    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let assert = cmd
        .args([
            "ask",
            "#fail",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .failure();

    let output = assert.get_output();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(
        stderr.contains("stream error") || stderr.contains("agent error"),
        "stderr must report stream error: '{stderr}'"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_ensures_trailing_newline() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");

    init_config(&config_path).unwrap();
    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    // Streaming
    let mut cmd_stream = Command::cargo_bin("gateway").unwrap();
    let assert_stream = cmd_stream
        .args([
            "ask",
            "check newline",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let stdout_stream = String::from_utf8(assert_stream.get_output().stdout.clone()).unwrap();
    assert!(
        stdout_stream.ends_with('\n'),
        "streaming stdout must end with newline"
    );

    // Non-streaming
    let mut cmd_ns = Command::cargo_bin("gateway").unwrap();
    let assert_ns = cmd_ns
        .args([
            "ask",
            "check newline",
            "--no-stream",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();

    let stdout_ns = String::from_utf8(assert_ns.get_output().stdout.clone()).unwrap();
    assert!(
        stdout_ns.ends_with('\n'),
        "non-streaming stdout must end with newline"
    );
}

/// `ask --policy` sends `X-Gateway-Tool-Policy`: narrowing the profile works, widening it is the
/// server's 403, and clap refuses `unrestricted` before any request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_policy_sends_the_narrowing_header() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");
    init_config(&config_path).unwrap(); // zephium: read-only, cli: all
    let (base_url, _shutdown) = start_ask_server(&config_path).await;
    let cfg_arg = config_path.to_str().unwrap();

    let run = |args: Vec<&str>| {
        let mut cmd = Command::cargo_bin("gateway").unwrap();
        cmd.arg("ask")
            .args(args)
            .args(["--config", cfg_arg, "--url", &base_url]);
        cmd.assert()
    };

    // Narrower or equal: answered.
    for (profile, policy) in [
        ("zephium", "none"),
        ("zephium", "read-only"),
        ("cli", "read-only"),
        ("cli", "all"),
    ] {
        let out = run(vec!["hi policy", "--profile", profile, "--policy", policy]).success();
        let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
        assert!(stdout.contains("echo: hi policy"), "{profile} {policy}: {stdout}");
    }

    // Wider than zephium's read-only: the server's 403 reaches stderr, so the header was sent.
    let out = run(vec!["hi", "--profile", "zephium", "--policy", "all"]).failure();
    let stderr = String::from_utf8(out.get_output().stderr.clone()).unwrap();
    assert!(stderr.contains("403"), "{stderr}");
    assert!(stderr.contains("policy_not_allowed"), "{stderr}");

    // unrestricted is not a value of --policy.
    let out = run(vec!["hi", "--policy", "unrestricted"]).failure().code(2);
    let stderr = String::from_utf8(out.get_output().stderr.clone()).unwrap();
    assert!(stderr.contains("unrestricted"), "{stderr}");
}

/// #013: without `--model`, `ask` uses the config's `[gateway] model_name`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_gateway_ask_defaults_to_the_configured_model_name() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config_path = temp_dir.path().join("gateway.toml");
    init_config(&config_path).unwrap();
    let text = fs::read_to_string(&config_path).unwrap();
    assert!(text.contains("model_name = \"orion\""), "{text}");
    fs::write(
        &config_path,
        text.replace("model_name = \"orion\"", "model_name = \"nova\""),
    )
    .unwrap();
    let (base_url, _shutdown) = start_ask_server(&config_path).await;

    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let out = cmd
        .args([
            "ask",
            "which model",
            "--no-stream",
            "--json",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .success();
    let parsed: serde_json::Value =
        serde_json::from_str(String::from_utf8(out.get_output().stdout.clone()).unwrap().trim()).unwrap();
    assert_eq!(parsed["model"], "nova");
    assert_eq!(parsed["choices"][0]["message"]["content"], "echo: which model");

    // The old default is now an unknown model.
    let mut cmd = Command::cargo_bin("gateway").unwrap();
    let out = cmd
        .args([
            "ask",
            "x",
            "--model",
            "orion",
            "--config",
            config_path.to_str().unwrap(),
            "--url",
            &base_url,
        ])
        .assert()
        .failure();
    let stderr = String::from_utf8(out.get_output().stderr.clone()).unwrap();
    assert!(stderr.contains("404"), "{stderr}");
}
