//! Integration tests for chat completions handler, streaming, fake adapter, keepalives, and cancellation.

mod support;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use support::guard::ServerGuard;

use futures::StreamExt;
use gateway::adapters::fake::FakeAdapter;
use gateway::config::{Config, ProfileConfig, ServerConfig};
use gateway::secret::Secret;
use support::zephium_decoder::decode_sse_stream;
use tokio::io::AsyncWriteExt;

const TEST_TOKEN: &str = "test-token-0123456789abcdef0123456789";

async fn setup_chat_server(keepalive_ms: Option<u64>) -> (String, FakeAdapter, ServerGuard) {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{port}");

    let mut aliases = BTreeMap::new();
    aliases.insert("claude-code-bridge".to_string(), "orion".to_string());

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TEST_TOKEN),
            allowed_agents: vec!["fake".to_string()],
            aliases,
            keepalive_seconds: 20,
            keepalive_ms,
            stream_default: true,
            ..ProfileConfig::default()
        },
    );

    let config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            body_limit_mb: 32,
            ..ServerConfig::default()
        },
        profiles,
        ..Config::default()
    };

    let fake = FakeAdapter::default();
    let temp_data = tempfile::tempdir().unwrap();
    let app = gateway::api::router_with_adapter_and_data_dir(
        config,
        std::sync::Arc::new(fake.clone()),
        temp_data.path().to_path_buf(),
    );

    tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    (base_url, fake, ServerGuard::new(shutdown_tx, temp_data))
}

#[tokio::test]
async fn test_streaming_text_through_decoder() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "Hello through the decoder!" }
            ],
            "stream": true,
            "stream_options": { "include_usage": true }
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let stream_text = res.text().await.unwrap();

    let decoded = decode_sse_stream(&stream_text).expect("stream decoding must succeed");
    assert_eq!(decoded.text, "echo: Hello through the decoder!");
    assert_eq!(decoded.finish, "stop");
    assert!(decoded.calls.is_empty());
    assert!(decoded.usage.prompt_tokens >= 1);
    assert!(decoded.usage.completion_tokens >= 1);
}

#[tokio::test]
async fn test_tools_with_one_and_with_several_calls() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    // 1. Single tool call
    let res1 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                {
                    "role": "user",
                    "content": r#"#tools [{"name": "lookup", "arguments": {"query": "gateway"}}] "#
                }
            ],
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "lookup",
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "query": { "type": "string" }
                            }
                        }
                    }
                }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res1.status(), 200);
    let text1 = res1.text().await.unwrap();
    let decoded1 = decode_sse_stream(&text1).expect("decode single tool call");
    assert_eq!(decoded1.finish, "tool_calls");
    assert_eq!(decoded1.calls.len(), 1);
    assert_eq!(decoded1.calls[0].name, "lookup");
    let parsed_args1: serde_json::Value = serde_json::from_str(&decoded1.calls[0].arguments).unwrap();
    assert_eq!(parsed_args1, serde_json::json!({ "query": "gateway" }));

    // 2. Several tool calls
    let res2 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                {
                    "role": "user",
                    "content": r#"#tools [{"name": "tool_a", "arguments": {"x": 1}}, {"name": "tool_b", "arguments": {"y": 2}}]"#
                }
            ],
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "tool_a",
                        "parameters": {
                            "type": "object",
                            "properties": { "x": { "type": "integer" } }
                        }
                    }
                },
                {
                    "type": "function",
                    "function": {
                        "name": "tool_b",
                        "parameters": {
                            "type": "object",
                            "properties": { "y": { "type": "integer" } }
                        }
                    }
                }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res2.status(), 200);
    let text2 = res2.text().await.unwrap();
    let decoded2 = decode_sse_stream(&text2).expect("decode multiple tool calls");
    assert_eq!(decoded2.finish, "tool_calls");
    assert_eq!(decoded2.calls.len(), 2);
    assert_eq!(decoded2.calls[0].name, "tool_a");
    assert_eq!(decoded2.calls[1].name, "tool_b");
}

#[tokio::test]
async fn test_fail_directive_emits_error_chunk_then_done() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#fail please trigger error" }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let text = res.text().await.unwrap();

    assert!(text.contains(r#""error":{"code":"agent_error""#));
    assert!(text.contains("data: [DONE]\n\n"));

    let err_pos = text.find(r#""error""#).unwrap();
    let done_pos = text.find("data: [DONE]").unwrap();
    assert!(err_pos < done_pos, "error chunk must precede [DONE]");
}

#[tokio::test]
async fn test_non_streaming_reply() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "sync request" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: sync request");
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert!(body["usage"]["prompt_tokens"].as_u64().unwrap() >= 1);
    assert!(body["usage"]["completion_tokens"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn test_aliases_and_unknown_model() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    // 1. Alias `claude-code-bridge` resolves to `orion` and succeeds
    let res_alias = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "claude-code-bridge",
            "messages": [
                { "role": "user", "content": "test alias" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_alias.status(), 200);

    // 2. Unknown model returns 404 with code model_not_found
    let res_unknown = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "non-existent-model",
            "messages": [
                { "role": "user", "content": "test unknown" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_unknown.status(), 404);
    let body: serde_json::Value = res_unknown.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn test_keepalive_seen_during_slow_and_no_comment_starts_with_zephium() {
    // 50ms keepalive interval
    let (base_url, _fake, _shutdown) = setup_chat_server(Some(50)).await;
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#slow 150" }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let raw_text = res.text().await.unwrap();

    // Must see : keepalive\n\n
    assert!(
        raw_text.contains(": keepalive\n\n"),
        "stream must contain keepalive comment"
    );

    // Invariant: no comment starts with zephium
    for line in raw_text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with(':') {
            assert!(
                !trimmed.to_lowercase().starts_with(": zephium"),
                "no comment line may start with zephium: '{line}'"
            );
        }
    }

    // Must still decode cleanly via the Zephium decoder
    let decoded = decode_sse_stream(&raw_text).expect("keepalives ignored by decoder");
    assert!(decoded.text.contains("done"));
    assert_eq!(decoded.finish, "stop");
}

#[tokio::test]
async fn test_slow_first_chunk_arrives_before_agent_finishes() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    let start = Instant::now();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#slow 300" }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let mut stream = res.bytes_stream();

    // Read chunks until first content delta arrives
    let mut first_delta_time: Option<Duration> = None;
    while let Some(chunk_res) = stream.next().await {
        let bytes = chunk_res.unwrap();
        let s = String::from_utf8_lossy(&bytes);
        if s.contains("echo: #slow starting") {
            first_delta_time = Some(start.elapsed());
            break;
        }
    }

    let delta_time = first_delta_time.expect("first content delta must arrive");
    assert!(
        delta_time < Duration::from_millis(150),
        "first chunk arrived in {delta_time:?}, should be well under 150ms before the 300ms sleep finishes"
    );

    // Consume remainder
    while let Some(chunk_res) = stream.next().await {
        let _ = chunk_res.unwrap();
    }
    let total_elapsed = start.elapsed();
    assert!(
        total_elapsed >= Duration::from_millis(250),
        "total time was {total_elapsed:?}, expected >= 250ms"
    );
}

#[tokio::test]
async fn test_client_disconnect_calls_cancel_streaming_and_non_streaming() {
    let (base_url, fake, _shutdown) = setup_chat_server(None).await;

    // 1. Streaming disconnect
    {
        let client = reqwest::Client::new();
        let res = client
            .post(format!("{base_url}/v1/chat/completions"))
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .json(&serde_json::json!({
                "model": "orion",
                "messages": [
                    { "role": "user", "content": "#slow 500" }
                ],
                "stream": true
            }))
            .send()
            .await
            .unwrap();

        assert_eq!(res.status(), 200);
        let mut stream = res.bytes_stream();

        // Read until we see "echo: #slow starting"
        let mut seen = String::new();
        while !seen.contains("echo: #slow starting") {
            if let Some(Ok(chunk)) = stream.next().await {
                seen.push_str(&String::from_utf8_lossy(&chunk));
            } else {
                break;
            }
        }
        // Drop the stream, disconnecting the client mid-turn while fake is sleeping
        drop(stream);

        // Allow cancellation drop guard to fire
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            fake.cancel_count(),
            1,
            "streaming disconnect must trigger Adapter::cancel"
        );
    }

    // 2. Non-streaming disconnect via raw TCP stream
    {
        let url_parsed = reqwest::Url::parse(&base_url).unwrap();
        let addr = format!("127.0.0.1:{}", url_parsed.port().unwrap());
        let mut tcp_stream = tokio::net::TcpStream::connect(&addr).await.unwrap();

        let req_body = serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#slow 500" }
            ],
            "stream": false
        })
        .to_string();

        let http_request = format!(
            "POST /v1/chat/completions HTTP/1.1\r\n\
             Host: {}\r\n\
             Authorization: Bearer {}\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n\
             {}",
            addr,
            TEST_TOKEN,
            req_body.len(),
            req_body
        );

        tcp_stream.write_all(http_request.as_bytes()).await.unwrap();
        tcp_stream.flush().await.unwrap();

        // Wait briefly so the server receives the request and enters #slow sleep
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Drop the TCP connection before reply completes
        drop(tcp_stream);

        // Allow cancellation drop guard to fire
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(
            fake.cancel_count() >= 2,
            "non-streaming disconnect must trigger Adapter::cancel"
        );
    }
}

#[tokio::test]
async fn test_limits_tool_calls_and_text() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    // 1. 65 tool calls exceeds 64 limit
    let mut tool_calls = Vec::new();
    let mut offered_tools = Vec::new();
    for i in 0..65 {
        let name = format!("tool_{i}");
        tool_calls.push(serde_json::json!({
            "name": name,
            "arguments": {}
        }));
        offered_tools.push(serde_json::json!({
            "type": "function",
            "function": {
                "name": name,
                "parameters": { "type": "object" }
            }
        }));
    }
    let tools_prompt = format!("#tools {}", serde_json::to_string(&tool_calls).unwrap());

    let res1 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": tools_prompt }
            ],
            "tools": offered_tools,
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res1.status(), 200);
    let text1 = res1.text().await.unwrap();
    assert!(text1.contains(r#""code":"too_many_tool_calls""#));
    assert!(text1.contains("data: [DONE]\n\n"));

    // 2. Cumulative text exceeding 2 MiB limit
    // Send a prompt of > 2 MiB
    let huge_prompt = "a".repeat(2 * 1024 * 1024 + 100);
    let res2 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": huge_prompt }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res2.status(), 200);
    let text2 = res2.text().await.unwrap();
    assert!(text2.contains(r#""code":"text_too_large""#));
    assert!(text2.contains("data: [DONE]\n\n"));

    // 3. Cumulative tool arguments exceeding 2 MiB limit in streaming
    let chunk = "x".repeat(800 * 1024);
    let multi_tools = vec![
        serde_json::json!({ "name": "bulk_1", "arguments": { "payload": chunk } }),
        serde_json::json!({ "name": "bulk_2", "arguments": { "payload": chunk } }),
        serde_json::json!({ "name": "bulk_3", "arguments": { "payload": chunk } }),
    ];
    let offered_bulk = vec![
        serde_json::json!({ "type": "function", "function": { "name": "bulk_1", "parameters": { "type": "object" } } }),
        serde_json::json!({ "type": "function", "function": { "name": "bulk_2", "parameters": { "type": "object" } } }),
        serde_json::json!({ "type": "function", "function": { "name": "bulk_3", "parameters": { "type": "object" } } }),
    ];
    let cum_prompt = format!("#tools {}", serde_json::to_string(&multi_tools).unwrap());

    let res3 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": cum_prompt }
            ],
            "tools": offered_bulk,
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res3.status(), 200);
    let text3 = res3.text().await.unwrap();
    assert!(text3.contains(r#""code":"arguments_too_large""#));
    assert!(text3.contains("data: [DONE]\n\n"));

    // 4. Cumulative tool arguments exceeding 2 MiB limit in non-streaming
    let offered_bulk_nonstream = vec![
        serde_json::json!({ "type": "function", "function": { "name": "bulk_1", "parameters": { "type": "object" } } }),
        serde_json::json!({ "type": "function", "function": { "name": "bulk_2", "parameters": { "type": "object" } } }),
        serde_json::json!({ "type": "function", "function": { "name": "bulk_3", "parameters": { "type": "object" } } }),
    ];
    let res4 = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": cum_prompt }
            ],
            "tools": offered_bulk_nonstream,
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res4.status(), 400);
    let text4 = res4.text().await.unwrap();
    assert!(text4.contains("MAX_TOOL_ARGUMENT_BYTES exceeded"));
}

#[tokio::test]
async fn test_chat_developer_role_accepted() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    // 1. Non-streaming
    let res_sync = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "developer", "content": "You are a helpful assistant." },
                { "role": "user", "content": "hello" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_sync.status(), 200);
    let body: serde_json::Value = res_sync.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["choices"][0]["message"]["content"], "echo: hello");

    // 2. Streaming
    let res_stream = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "developer", "content": "You are a helpful assistant." },
                { "role": "user", "content": "hello streaming" }
            ],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_stream.status(), 200);
    let stream_text = res_stream.text().await.unwrap();
    let decoded = decode_sse_stream(&stream_text).expect("stream decoding must succeed");
    assert_eq!(decoded.text, "echo: hello streaming");
    assert_eq!(decoded.finish, "stop");
}

#[tokio::test]
async fn test_chat_invalid_role_lists_developer() {
    let (base_url, _fake, _shutdown) = setup_chat_server(None).await;
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "unknown", "content": "hello" }
            ]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
    let raw = res.text().await.unwrap();
    assert!(
        raw.contains("Expected one of: system, developer, user, assistant, tool"),
        "error message must list developer, got: {raw}"
    );
}
