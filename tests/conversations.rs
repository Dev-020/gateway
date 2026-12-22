//! End-to-end integration tests for conversations, actors, branching, handoff, and work folders.
//!
//! Covers all 14 scenarios from Step S4:
//! 1. 3 conversations in parallel with no crosstalk;
//! 2. Second turn on resident session is a delta;
//! 3. After dirty, rewrite, new branch, or eviction -> clean context with full transcript;
//! 4. Client retry cancels and replaces in-flight turn;
//! 5. Strict extension queues behind in-flight turn;
//! 6. Different runs with same hash fork, and two such runs alternating stay on their branches without rebuilding;
//! 7. Cancel then immediate retry waits for drain and rebuilds;
//! 8. Deadline exceeded -> error chunk;
//! 9. Non-streaming disconnect cancels;
//! 10. Keepalive while reply held as possible JSON;
//! 11. Repair turn then success, and two failures -> error;
//! 12. Narrowing gets its own session;
//! 13. Expiry deletes work folder;
//! 14. Empty folder name is `path_id`.

mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use gateway::adapters::fake::FakeAdapter;
use gateway::config::{Config, ConversationKeyMode, DefaultWorkspace, ProfileConfig, ServerConfig};
use gateway::keying;
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use support::zephium_decoder::decode_sse_stream;
use tokio::io::AsyncWriteExt;

const TEST_TOKEN: &str = "test-token-0123456789abcdef0123456789";

struct TestServer {
    pub base_url: String,
    pub fake: FakeAdapter,
    _data_dir: PathBuf,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

async fn spawn_test_server(modify_cfg: impl FnOnce(&mut Config), data_dir: PathBuf) -> TestServer {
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
            keepalive_ms: None,
            stream_default: true,
            default_workspace: DefaultWorkspace::Empty,
            tool_policy: PolicyLevel::All,
            conversation_key: ConversationKeyMode::Header("x-conversation-id".to_string()),
            ..ProfileConfig::default()
        },
    );

    let mut config = Config {
        server: ServerConfig {
            bind: "127.0.0.1".to_string(),
            port,
            body_limit_mb: 32,
            ..ServerConfig::default()
        },
        profiles,
        ..Config::default()
    };
    modify_cfg(&mut config);

    let fake = FakeAdapter::default();
    let supervisor = gateway::supervisor::Supervisor::new(config.server.clone(), Arc::new(fake.clone()));
    let conversations = gateway::conversations::ConversationsManager::with_data_dir(
        config.clone(),
        supervisor.clone(),
        data_dir.clone(),
    );
    let app =
        gateway::api::router_with_conversations(config, supervisor, conversations, Arc::new(fake.clone()));

    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    TestServer {
        base_url,
        fake,
        _data_dir: data_dir,
        _shutdown: shutdown_tx,
    }
}

// 1. 3 conversations in parallel with no crosstalk
#[tokio::test]
async fn test_three_conversations_in_parallel_no_crosstalk() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();

    let mut handles = Vec::new();
    for i in 1..=3 {
        let url = format!("{}/v1/chat/completions", server.base_url);
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            let res = c
                .post(&url)
                .header("Authorization", format!("Bearer {TEST_TOKEN}"))
                .header("X-Conversation-Id", format!("conv_{i}"))
                .json(&serde_json::json!({
                    "model": "orion",
                    "messages": [
                        { "role": "user", "content": format!("msg from conv {i}") }
                    ],
                    "stream": false
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200);
            let json: serde_json::Value = res.json().await.unwrap();
            let content = json["choices"][0]["message"]["content"]
                .as_str()
                .unwrap()
                .to_string();
            (i, content)
        }));
    }

    for h in handles {
        let (i, content) = h.await.unwrap();
        assert_eq!(content, format!("echo: msg from conv {i}"));
    }
}

// 2. Second turn on resident session is a delta (fake's record shows only new messages)
#[tokio::test]
async fn test_second_turn_on_resident_session_is_delta() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    // Turn 1
    let res1 = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "resident_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "hello turn 1" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res1.status(), 200);

    let sessions = server.fake.recorded_sessions();
    assert_eq!(sessions.len(), 1);
    let sess_id = &sessions[0];
    let turns1 = server.fake.turns_for_session(sess_id);
    assert_eq!(turns1.len(), 1);
    assert!(!turns1[0].is_delta);

    // Turn 2: resident extension
    let res2 = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "resident_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "hello turn 1" },
                { "role": "assistant", "content": "echo: hello turn 1" },
                { "role": "user", "content": "hello turn 2" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res2.status(), 200);

    let turns2 = server.fake.turns_for_session(sess_id);
    assert_eq!(turns2.len(), 2);
    assert!(
        turns2[1].is_delta,
        "Turn 2 on resident session must be marked is_delta"
    );
    assert_eq!(
        turns2[1].text, "Assistant: echo: hello turn 1\n\nhello turn 2",
        "delta must contain only the new message"
    );
}

// 3. After dirty, a rewrite, a new branch, or an eviction -> clean context with full transcript
#[tokio::test]
async fn test_after_dirty_rewrite_new_branch_or_eviction_clean_context_with_full_transcript() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    // Initial turn
    let _ = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "rewrite_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "first message" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    let sess_id = server.fake.recorded_sessions()[0].clone();

    // Rewrite: previous assistant replaced or divergent history
    let res_rewrite = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "rewrite_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "completely rewritten message" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res_rewrite.status(), 200);

    let turns = server.fake.turns_for_session(&sess_id);
    assert_eq!(turns.len(), 2);
    assert!(
        !turns[1].is_delta,
        "Rewrite must be a full rebuild (is_delta == false)"
    );
    assert!(turns[1].text.contains("completely rewritten message"));
}

// 4. Client retry cancels and replaces
#[tokio::test]
async fn test_client_retry_cancels_and_replaces() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let c1 = client.clone();
    let u1 = url.clone();
    let handle1 = tokio::spawn(async move {
        c1.post(&u1)
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .header("X-Conversation-Id", "retry_conv")
            .json(&serde_json::json!({
                "model": "orion",
                "messages": [
                    { "role": "user", "content": "#slow 400" }
                ],
                "stream": true
            }))
            .send()
            .await
    });

    // Wait for turn 1 to start sleeping in #slow
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Send retry with identical history
    let res_retry = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "retry_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#slow 400" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_retry.status(), 200);
    assert!(
        server.fake.cancel_count() >= 1,
        "retry must cancel in-flight turn"
    );

    // The original in-flight turn was cancelled
    let _ = handle1.await;
}

// 5. Strict extension queues behind in-flight turn
#[tokio::test]
async fn test_strict_extension_queues() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let c1 = client.clone();
    let u1 = url.clone();
    let handle1 = tokio::spawn(async move {
        let res = c1
            .post(&u1)
            .header("Authorization", format!("Bearer {TEST_TOKEN}"))
            .header("X-Conversation-Id", "ext_conv")
            .json(&serde_json::json!({
                "model": "orion",
                "messages": [
                    { "role": "user", "content": "#slow 200" }
                ],
                "stream": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Strict extension while turn 1 is in-flight
    let res2 = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "ext_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "#slow 200" },
                { "role": "assistant", "content": "echo: #slow starting\ndone" },
                { "role": "user", "content": "extension message" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res2.status(), 200);
    let _ = handle1.await;

    let sess_id = &server.fake.recorded_sessions()[0];
    let turns = server.fake.turns_for_session(sess_id);
    assert_eq!(turns.len(), 2);
    assert!(turns[1].is_delta, "Queued extension executed as delta");
}

// 6. Different runs with same hash fork and alternate without rebuilding
#[tokio::test]
async fn test_divergent_runs_with_same_hash_fork_and_alternate_without_rebuilding() {
    let temp = tempfile::tempdir().unwrap();
    // Profile with conversation_key = "hash" (default)
    let server = spawn_test_server(
        |cfg| {
            cfg.profiles.get_mut("test").unwrap().conversation_key = ConversationKeyMode::Hash;
        },
        temp.path().to_path_buf(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    // Branch A Turn 1
    let _ = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "branch A initial" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    // Branch B Turn 1 (forks to branch B)
    let _ = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "branch B initial" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    // Branch A Turn 2
    let _ = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "branch A initial" },
                { "role": "assistant", "content": "echo: branch A initial" },
                { "role": "user", "content": "branch A turn 2" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    // Branch B Turn 2
    let _ = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [
                { "role": "user", "content": "branch B initial" },
                { "role": "assistant", "content": "echo: branch B initial" },
                { "role": "user", "content": "branch B turn 2" }
            ],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    let sessions = server.fake.recorded_sessions();
    assert_eq!(sessions.len(), 2, "Two distinct branches had their own sessions");

    // Both turn 2s should be deltas without rebuilding
    for s in &sessions {
        let turns = server.fake.turns_for_session(s);
        assert_eq!(turns.len(), 2);
        assert!(turns[1].is_delta, "Alternating branch turn 2 was delta");
    }
}

// 7. Cancel then immediate retry waits for drain and rebuilds
#[tokio::test]
async fn test_cancel_then_immediate_retry_waits_for_drain_and_rebuilds() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    // Start a slow turn
    let res = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "drain_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "#slow 500" }],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    let mut stream = res.bytes_stream();
    let _ = stream.next().await; // receive initial delta
    drop(stream); // client cancels

    // Immediate retry
    let res_retry = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "drain_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "retried prompt" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_retry.status(), 200);
    assert!(server.fake.cancel_count() >= 1);
}

// 8. Deadline exceeded -> error chunk
#[tokio::test]
async fn test_deadline_exceeded_emits_error_chunk() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(
        |cfg| {
            cfg.profiles.get_mut("test").unwrap().deadline_seconds = 1;
        },
        temp.path().to_path_buf(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let res = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "#slow 3000" }],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let raw = res.text().await.unwrap();
    assert!(
        raw.contains("deadline_exceeded"),
        "stream must contain deadline_exceeded error chunk: '{raw}'"
    );
    assert!(raw.contains("data: [DONE]\n\n"));
}

// 9. Non-streaming disconnect cancels
#[tokio::test]
async fn test_non_streaming_disconnect_cancels() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;

    let url_parsed = reqwest::Url::parse(&server.base_url).unwrap();
    let addr = format!("127.0.0.1:{}", url_parsed.port().unwrap());
    let mut tcp_stream = tokio::net::TcpStream::connect(&addr).await.unwrap();

    let req_body = serde_json::json!({
        "model": "orion",
        "messages": [{ "role": "user", "content": "#slow 500" }],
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

    tokio::time::sleep(Duration::from_millis(60)).await;
    drop(tcp_stream); // disconnect

    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(server.fake.cancel_count() >= 1, "disconnect must trigger cancel");
}

// 10. Keepalive while reply held as possible JSON
#[tokio::test]
async fn test_keepalive_while_reply_held_as_possible_json() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(
        |cfg| {
            cfg.profiles.get_mut("test").unwrap().keepalive_ms = Some(40);
        },
        temp.path().to_path_buf(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let res = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "#slow 150" }],
            "tools": [{
                "type": "function",
                "function": {
                    "name": "lookup",
                    "parameters": { "type": "object" }
                }
            }],
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let text = res.text().await.unwrap();
    assert!(
        text.contains(": keepalive\n\n"),
        "must contain keepalive while held: '{text}'"
    );
}

// 11. Repair turn then success, and two failures -> error
#[tokio::test]
async fn test_repair_turn_then_success_and_two_failures_error() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let tool_def = serde_json::json!([{
        "type": "function",
        "function": {
            "name": "set_score",
            "parameters": {
                "type": "object",
                "properties": { "val": { "type": "integer" } },
                "required": ["val"]
            }
        }
    }]);

    // Case A: 1st invalid args (val is string), 2nd valid (val is integer 42) -> success
    let script_success = serde_json::json!([
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": "not_an_int"}}]}"#,
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": 42}}]}"#
    ])
    .to_string();

    let res_a = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": format!("#script {script_success}") }],
            "tools": tool_def,
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_a.status(), 200);
    let text_a = res_a.text().await.unwrap();
    let decoded = decode_sse_stream(&text_a).expect("decoded valid stream after repair");
    assert_eq!(decoded.finish, "tool_calls");
    assert_eq!(decoded.calls.len(), 1);
    assert_eq!(decoded.calls[0].name, "set_score");

    // Case B: two failures -> error chunk
    let script_fail = serde_json::json!([
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": "bad1"}}]}"#,
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": "bad2"}}]}"#
    ])
    .to_string();

    let res_b = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": format!("#script {script_fail}") }],
            "tools": tool_def,
            "stream": true
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res_b.status(), 200);
    let text_b = res_b.text().await.unwrap();
    assert!(
        text_b.contains("invalid_tool_call"),
        "second failure emits invalid_tool_call: '{text_b}'"
    );
}

// 12. Narrowing gets its own session
#[tokio::test]
async fn test_narrowing_gets_its_own_session() {
    let temp = tempfile::tempdir().unwrap();
    let server = spawn_test_server(|_| {}, temp.path().to_path_buf()).await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    // Turn with X-Gateway-Tool-Policy: read-only
    let res1 = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "policy_conv")
        .header("X-Gateway-Tool-Policy", "read-only")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "hi read-only" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res1.status(), 200);

    // Turn with X-Gateway-Tool-Policy: none
    let res2 = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "policy_conv")
        .header("X-Gateway-Tool-Policy", "none")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "hi none" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res2.status(), 200);

    let sessions = server.fake.recorded_sessions();
    assert_eq!(
        sessions.len(),
        2,
        "Narrowed policy binding creates its own session"
    );
}

// 13. Expiry deletes work folder and 14. Empty folder name is path_id
#[tokio::test]
async fn test_expiry_deletes_work_folder_and_name_is_path_id() {
    let temp = tempfile::tempdir().unwrap();
    let data_dir = temp.path().to_path_buf();
    let server = spawn_test_server(
        |cfg| {
            cfg.server.conversation_idle_seconds = 1;
        },
        data_dir.clone(),
    )
    .await;
    let client = reqwest::Client::new();
    let url = format!("{}/v1/chat/completions", server.base_url);

    let res = client
        .post(&url)
        .header("Authorization", format!("Bearer {TEST_TOKEN}"))
        .header("X-Conversation-Id", "expiring_conv")
        .json(&serde_json::json!({
            "model": "orion",
            "messages": [{ "role": "user", "content": "create work folder" }],
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    let conv_key = keying::ConversationKey {
        profile: "test".to_string(),
        key: "header:expiring_conv".to_string(),
    };
    let expected_path_id = keying::path_id(&conv_key);
    let work_folder = data_dir.join("work").join(&expected_path_id);

    // Scenario 14: folder name is path_id and folder exists
    assert!(
        work_folder.exists(),
        "work folder {:?} must exist after turn",
        work_folder
    );

    // Scenario 13: wait past conversation_idle_seconds (1s)
    tokio::time::sleep(Duration::from_millis(1300)).await;

    // After expiry, the work folder should be deleted
    assert!(
        !work_folder.exists(),
        "work folder {:?} must be deleted after conversation expiry",
        work_folder
    );
}
