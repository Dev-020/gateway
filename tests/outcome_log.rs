//! The outcome log (`src/outcome.rs`): one JSON line per finished turn, and never any content.
//!
//! Every server test uses a temp data folder; nothing here touches the real
//! `%LOCALAPPDATA%/gateway/logs`.

mod support;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use gateway::adapters::fake::FakeAdapter;
use gateway::adapters::{Adapter, AgentKind};
use gateway::config::{Config, ConversationKeyMode, DefaultWorkspace, ProfileConfig, ServerConfig};
use gateway::keying;
use gateway::outcome::{
    Failure, OutcomeLog, OutcomeRecord, RouteInfo, UsageInfo, failure_code, read_outcomes,
};
use gateway::policy::PolicyLevel;
use gateway::secret::Secret;
use serde_json::{Value, json};
use support::server::wait_until;
use tempfile::TempDir;

const TOKEN: &str = "test-token-0123456789abcdef0123456789";
const WAIT: Duration = Duration::from_secs(10);

struct Srv {
    base: String,
    fake: FakeAdapter,
    pi: FakeAdapter,
    data: PathBuf,
    _temp: TempDir,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

/// A server with two fake agents (`fake` and `pi`), a temp data folder and the outcome log.
async fn spawn(
    allowed: &[&str],
    default_agent: Option<&str>,
    fake: FakeAdapter,
    pi: FakeAdapter,
    modify: impl FnOnce(&mut Config),
    outcome: Option<OutcomeLog>,
) -> Srv {
    let temp = tempfile::tempdir().expect("temp dir");
    let data = temp.path().to_path_buf();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "test".to_string(),
        ProfileConfig {
            token: Secret::new(TOKEN),
            allowed_agents: allowed.iter().map(|s| s.to_string()).collect(),
            default_agent: default_agent.map(str::to_string),
            keepalive_seconds: 20,
            stream_default: false,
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
            max_resident_agents: 32,
            ..ServerConfig::default()
        },
        profiles,
        ..Config::default()
    };
    config
        .agents
        .insert("claude".to_string(), gateway::config::AgentConfig::default());
    modify(&mut config);
    config.validate().expect("valid config");

    let mut adapters: std::collections::HashMap<AgentKind, Arc<dyn Adapter>> =
        std::collections::HashMap::new();
    adapters.insert(AgentKind::Fake, Arc::new(fake.clone()));
    adapters.insert(AgentKind::Claude, Arc::new(fake.rekinded(AgentKind::Claude)));
    adapters.insert(AgentKind::Pi, Arc::new(pi.clone()));
    let supervisor = gateway::supervisor::Supervisor::new_with_adapters(config.server.clone(), adapters);
    let conversations = match outcome {
        Some(log) => gateway::conversations::ConversationsManager::with_outcome_log(
            config.clone(),
            supervisor.clone(),
            data.clone(),
            log,
        ),
        None => gateway::conversations::ConversationsManager::with_data_dir(
            config.clone(),
            supervisor.clone(),
            data.clone(),
        ),
    };
    let app =
        gateway::api::router_with_conversations(config, supervisor, conversations, Arc::new(fake.clone()));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    Srv {
        base: format!("http://127.0.0.1:{port}"),
        fake,
        pi,
        data,
        _temp: temp,
        _shutdown: shutdown_tx,
    }
}

/// One fake agent, `fake`.
async fn spawn_one(modify: impl FnOnce(&mut Config)) -> Srv {
    spawn(
        &["fake"],
        None,
        FakeAdapter::default(),
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        modify,
        None,
    )
    .await
}

/// Two fake agents, `fake` (the default) and `pi`.
async fn spawn_two(fake: FakeAdapter) -> Srv {
    spawn(
        &["claude", "pi"],
        Some("claude"),
        fake,
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        |_| {},
        None,
    )
    .await
}

impl Srv {
    async fn post_raw(
        &self,
        conv: &str,
        model: &str,
        messages: Value,
        extra: Value,
        stream: bool,
    ) -> reqwest::Response {
        let mut body = json!({"model": model, "messages": messages, "stream": stream});
        if let (Some(b), Some(e)) = (body.as_object_mut(), extra.as_object()) {
            for (k, v) in e {
                b.insert(k.clone(), v.clone());
            }
        }
        reqwest::Client::new()
            .post(format!("{}/v1/chat/completions", self.base))
            .header("Authorization", format!("Bearer {TOKEN}"))
            .header("X-Conversation-Id", conv)
            .json(&body)
            .send()
            .await
            .expect("request sent")
    }

    /// A non-streaming turn; returns the status.
    async fn turn(&self, conv: &str, model: &str, messages: Value) -> u16 {
        let res = self.post_raw(conv, model, messages, json!({}), false).await;
        let status = res.status().as_u16();
        let _ = res.text().await;
        status
    }

    fn logs(&self) -> PathBuf {
        self.data.join("logs")
    }

    /// Every record under `logs/`, oldest file first.
    fn records(&self) -> Vec<OutcomeRecord> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(self.logs())
            .map(|d| d.filter_map(|e| e.ok()).map(|e| e.path()).collect())
            .unwrap_or_default();
        files.sort();
        files
            .iter()
            .flat_map(|f| read_outcomes(f).unwrap_or_default())
            .collect()
    }

    async fn wait_records(&self, n: usize) -> Vec<OutcomeRecord> {
        wait_until(&format!("{n} outcome records"), WAIT, || {
            self.records().len() >= n
        })
        .await;
        self.records()
    }

    /// All bytes under `logs/`.
    fn log_bytes(&self) -> String {
        let mut all = String::new();
        if let Ok(dir) = std::fs::read_dir(self.logs()) {
            for e in dir.flatten() {
                all.push_str(&std::fs::read_to_string(e.path()).unwrap_or_default());
            }
        }
        all
    }
}

fn user(t: &str) -> Value {
    json!({"role": "user", "content": t})
}

fn assistant(t: &str) -> Value {
    json!({"role": "assistant", "content": t})
}

fn lookup_tool() -> Value {
    json!({"tools": [{"type": "function", "function": {
        "name": "lookup", "parameters": {"type": "object"}}}]})
}

fn conv_hash(key: &str) -> String {
    keying::sha256_hex(format!("header:{key}").as_bytes())[..16].to_string()
}

// ---------------------------------------------------------------------------------------------
// The turns
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_text_turn_is_one_well_formed_record() {
    let s = spawn_one(|_| {}).await;
    assert_eq!(s.turn("conv-text", "orion", json!([user("hello")])).await, 200);
    let recs = s.wait_records(1).await;
    assert_eq!(recs.len(), 1);
    let r = &recs[0];
    assert_eq!(r.profile, "test");
    assert_eq!(r.conversation, conv_hash("conv-text"));
    assert_eq!(r.conversation.len(), 16);
    assert_eq!((r.branch, r.turn), (0, 1));
    let route = r.route.as_ref().expect("a route");
    assert_eq!(route.agent, "fake");
    assert!(!route.reason.is_empty());
    assert!(!route.moved_pin && !route.override_);
    assert_eq!(r.escalated_to, None);
    assert_eq!(r.agent.as_deref(), Some("fake"));
    assert!(r.generation.is_some());
    assert_eq!(r.history.as_deref(), Some("rebuilt"));
    assert_eq!(r.result, "text");
    assert_eq!(r.error_code, None);
    assert!(!r.repair_turn);
    assert_eq!(r.tool_calls, 0);
    assert!(!r.streaming);
    assert!(r.media.is_empty());
    assert!(r.first_byte_ms.is_some());
    assert!(r.first_byte_ms.unwrap_or(u64::MAX) <= r.latency_ms);
    assert_eq!(r.usage, None);
    assert!(
        r.ts.ends_with('Z') && r.ts.len() == "2026-11-12T08:30:00.123Z".len(),
        "{}",
        r.ts
    );
    // The file is named for the UTC date of `ts`.
    let name = format!("outcomes-{}.jsonl", &r.ts[..10]);
    assert!(s.logs().join(name).exists());
}

#[tokio::test]
async fn a_streaming_turn_is_logged_as_streaming() {
    let s = spawn_one(|_| {}).await;
    let res = s
        .post_raw("conv-stream", "orion", json!([user("hi")]), json!({}), true)
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    let recs = s.wait_records(1).await;
    assert!(recs[0].streaming);
    assert_eq!(recs[0].result, "text");
}

#[tokio::test]
async fn a_tool_call_turn_counts_calls_and_never_names_them() {
    let s = spawn_one(|_| {}).await;
    let prompt = r#"#tools [{"name": "lookup", "arguments": {"q": "x"}}, {"name": "lookup", "arguments": {"q": "y"}}]"#;
    let res = s
        .post_raw("conv-tools", "orion", json!([user(prompt)]), lookup_tool(), false)
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "tool_calls");
    assert_eq!(recs[0].tool_calls, 2);
    assert!(!recs[0].repair_turn);
    assert!(!s.log_bytes().contains("lookup"), "tool names must not be logged");
}

#[tokio::test]
async fn a_repair_turn_is_marked() {
    let s = spawn_one(|_| {}).await;
    let tool = json!({"tools": [{"type": "function", "function": {
        "name": "set_score", "parameters": {"type": "object",
            "properties": {"val": {"type": "integer"}}, "required": ["val"]}}}]});
    let script = json!([
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": "not_an_int"}}]}"#,
        r#"{"tool_calls": [{"name": "set_score", "arguments": {"val": 42}}]}"#
    ])
    .to_string();
    let res = s
        .post_raw(
            "conv-repair",
            "orion",
            json!([user(&format!("#script {script}"))]),
            tool,
            false,
        )
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    let recs = s.wait_records(1).await;
    assert!(recs[0].repair_turn);
    assert_eq!(recs[0].result, "tool_calls");
    assert_eq!(recs[0].tool_calls, 1);
}

#[tokio::test]
async fn an_error_turn_has_a_code_and_none_of_the_agents_text() {
    let s = spawn_one(|_| {}).await;
    assert_eq!(s.turn("conv-err", "orion", json!([user("#error")])).await, 500);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "error");
    assert_eq!(recs[0].error_code.as_deref(), Some("agent_error"));
    assert_eq!(recs[0].escalated_to, None);
    assert_eq!(recs[0].agent.as_deref(), Some("fake"));
    let bytes = s.log_bytes();
    assert!(!bytes.contains("simulated"), "agent error text leaked: {bytes}");
    assert!(!bytes.contains("#error"), "{bytes}");
}

#[tokio::test]
async fn a_turn_no_agent_can_take_is_logged_without_a_route() {
    let s = spawn(
        &["fake"],
        None,
        FakeAdapter::builder()
            .input(vec![gateway::adapters::Modality::Text])
            .build(),
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        |_| {},
        None,
    )
    .await;
    let image = json!({"role": "user", "content": [
        {"type": "text", "text": "what is this?"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]});
    assert_eq!(s.turn("conv-img", "orion", json!([image])).await, 400);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "error");
    assert_eq!(recs[0].error_code.as_deref(), Some("unsupported_content"));
    assert_eq!(recs[0].route, None);
    assert_eq!(recs[0].agent, None);
    assert_eq!(recs[0].history, None);
    assert_eq!(recs[0].media, vec!["image".to_string()]);
}

#[tokio::test]
async fn an_escalated_turn_names_both_agents() {
    let s = spawn_two(FakeAdapter::builder().send_failure("boom-secret-text").build()).await;
    assert_eq!(s.turn("conv-esc", "orion", json!([user("hi")])).await, 200);
    let recs = s.wait_records(1).await;
    let r = &recs[0];
    assert_eq!(r.route.as_ref().map(|x| x.agent.as_str()), Some("claude"));
    assert_eq!(r.escalated_to.as_deref(), Some("pi"));
    assert_eq!(r.agent.as_deref(), Some("pi"));
    assert_eq!(r.result, "text");
    assert_eq!(r.history.as_deref(), Some("rebuilt"));
    assert!(!s.log_bytes().contains("boom-secret-text"));
    assert_eq!(s.pi.start_count(), 1);
}

#[tokio::test]
async fn a_moved_pin_is_logged_with_its_reason() {
    let s = spawn_two(FakeAdapter::default()).await;
    assert_eq!(
        s.turn("conv-pin", "orion/claude", json!([user("one")])).await,
        200
    );
    assert_eq!(
        s.turn(
            "conv-pin",
            "orion/pi",
            json!([user("one"), assistant("echo: one"), user("two")])
        )
        .await,
        200
    );
    let recs = s.wait_records(2).await;
    let r = &recs[1];
    assert_eq!(r.turn, 2);
    let route = r.route.as_ref().expect("a route");
    assert_eq!(route.agent, "pi");
    assert!(route.moved_pin);
    assert!(route.override_);
    assert!(route.reason.contains("override"), "{}", route.reason);
    assert_eq!(
        r.history.as_deref(),
        Some("rebuilt"),
        "a moved pin rebuilds the history"
    );
    assert!(!recs[0].route.as_ref().is_some_and(|x| x.moved_pin));
    assert!(recs[0].route.as_ref().is_some_and(|x| x.override_));
}

#[tokio::test]
async fn history_goes_as_delta_then_as_rebuilt() {
    let s = spawn_one(|_| {}).await;
    let t1 = json!([user("a")]);
    let t2 = json!([user("a"), assistant("echo: a"), user("b")]);
    let t3 = json!([
        {"role": "system", "content": "a new system prompt"},
        user("a"), assistant("echo: a"), user("b"), assistant("echo: b"), user("c")
    ]);
    assert_eq!(s.turn("conv-hist", "orion", t1).await, 200);
    assert_eq!(s.turn("conv-hist", "orion", t2).await, 200);
    assert_eq!(s.turn("conv-hist", "orion", t3).await, 200);
    let recs = s.wait_records(3).await;
    let hist: Vec<_> = recs.iter().map(|r| r.history.as_deref()).collect();
    assert_eq!(hist, vec![Some("rebuilt"), Some("delta"), Some("rebuilt")]);
    let turns: Vec<_> = recs.iter().map(|r| r.turn).collect();
    assert_eq!(turns, vec![1, 2, 3]);
    assert!(recs.iter().all(|r| r.branch == 0));
}

#[tokio::test]
async fn usage_is_recorded_when_the_agent_reports_it() {
    let s = spawn_one(|_| {}).await;
    assert_eq!(
        s.turn("conv-usage", "orion", json!([user("#usage count me")]))
            .await,
        200
    );
    assert_eq!(s.turn("conv-nousage", "orion", json!([user("plain")])).await, 200);
    let recs = s.wait_records(2).await;
    let with = recs
        .iter()
        .find(|r| r.conversation == conv_hash("conv-usage"))
        .expect("usage record");
    assert_eq!(
        with.usage,
        Some(UsageInfo {
            input_tokens: 12,
            output_tokens: 34
        })
    );
    let without = recs
        .iter()
        .find(|r| r.conversation == conv_hash("conv-nousage"))
        .expect("plain record");
    assert_eq!(without.usage, None);
}

#[tokio::test]
async fn media_kinds_are_logged() {
    let s = spawn_one(|_| {}).await;
    let image = json!({"role": "user", "content": [
        {"type": "text", "text": "what is this?"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]});
    assert_eq!(s.turn("conv-media", "orion", json!([image])).await, 200);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].media, vec!["image".to_string()]);
    assert_eq!(recs[0].result, "text");
}

#[tokio::test]
async fn a_client_disconnect_is_a_cancelled_record() {
    let s = spawn_one(|_| {}).await;
    let res = s
        .post_raw(
            "conv-cancel",
            "orion",
            json!([user("#slow 2000")]),
            json!({}),
            true,
        )
        .await;
    assert_eq!(res.status(), 200);
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(res);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "cancelled");
    assert_eq!(recs[0].error_code, None);
    assert!(recs[0].streaming);
}

#[tokio::test]
async fn a_replaced_turn_is_a_superseded_record() {
    let s = spawn_one(|_| {}).await;
    let url = format!("{}/v1/chat/completions", s.base);
    let first = tokio::spawn({
        let url = url.clone();
        async move {
            // Keep reading: dropping the response would be a disconnect, not a supersede.
            if let Ok(res) = reqwest::Client::new()
                .post(&url)
                .header("Authorization", format!("Bearer {TOKEN}"))
                .header("X-Conversation-Id", "conv-retry")
                .json(&json!({"model": "orion", "messages": [user("#slow 800")], "stream": true}))
                .send()
                .await
            {
                let _ = res.text().await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        s.turn("conv-retry", "orion", json!([user("#slow 800")])).await,
        200
    );
    let _ = first.await;
    let recs = s.wait_records(2).await;
    let results: Vec<_> = recs.iter().map(|r| r.result.as_str()).collect();
    assert!(results.contains(&"superseded"), "{results:?}");
    assert!(results.contains(&"text"), "{results:?}");
    let sup = recs
        .iter()
        .find(|r| r.result == "superseded")
        .expect("superseded");
    assert_eq!(sup.turn, 1);
    assert_eq!(recs.iter().find(|r| r.result == "text").map(|r| r.turn), Some(2));
}

#[tokio::test]
async fn the_deadline_is_an_error_record_with_its_code() {
    let s = spawn_one(|cfg| {
        if let Some(p) = cfg.profiles.get_mut("test") {
            p.deadline_seconds = 1;
        }
    })
    .await;
    assert_eq!(
        s.turn("conv-deadline", "orion", json!([user("#slow 5000")]))
            .await,
        504
    );
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "error");
    assert_eq!(recs[0].error_code.as_deref(), Some("deadline_exceeded"));
}

// ---------------------------------------------------------------------------------------------
// What must never be there
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn no_message_content_reaches_the_log() {
    let s = spawn_one(|_| {}).await;
    let conv = "CANARY-CONV-7f3a9c";
    let canaries = [
        conv,
        "CANARY-SYSTEM-91bc",
        "CANARY-USER-55de",
        "CANARY-ARGS-22aa",
        "CANARY-ERR-4410",
        "CANARY-IMG-0c0c",
        TOKEN,
        "lookup",
    ];
    let prompt = r#"CANARY-USER-55de #tools [{"name": "lookup", "arguments": {"q": "CANARY-ARGS-22aa"}}]"#;
    let res = s
        .post_raw(
            conv,
            "orion",
            json!([{"role": "system", "content": "CANARY-SYSTEM-91bc"}, user(prompt)]),
            lookup_tool(),
            true,
        )
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    // The canary is in the agent's own error text, which must never be copied into the record.
    s.fake
        .set_send_failure(Some("agent failed: CANARY-ERR-4410".to_string()));
    assert_eq!(s.turn(conv, "orion", json!([user("plain")])).await, 500);
    s.fake.set_send_failure(None);
    let image = json!({"role": "user", "content": [
        {"type": "text", "text": "CANARY-IMG-0c0c"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]});
    assert_eq!(s.turn("CANARY-CONV-7f3a9c-b", "orion", json!([image])).await, 200);
    let recs = s.wait_records(3).await;
    assert_eq!(recs.len(), 3);

    // Everything under logs/, whatever the file is called.
    let mut seen = 0;
    let mut stack = vec![s.logs()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).expect("logs dir").flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            seen += 1;
            let text = std::fs::read_to_string(&p).expect("log file");
            let name = p
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            for c in canaries {
                assert!(!text.contains(c), "{c:?} found in {name}");
                assert!(!name.contains(c), "{c:?} found in a file name");
            }
        }
    }
    assert!(seen >= 1);
    // And the conversation is the hash, not the key.
    assert!(recs.iter().any(|r| r.conversation == conv_hash(conv)));
}

#[tokio::test]
async fn twenty_parallel_turns_give_twenty_well_formed_lines() {
    let s = spawn_one(|_| {}).await;
    let mut handles = Vec::new();
    let client = reqwest::Client::new();
    for i in 0..20 {
        let c = client.clone();
        let url = format!("{}/v1/chat/completions", s.base);
        handles.push(tokio::spawn(async move {
            let res = c
                .post(&url)
                .header("Authorization", format!("Bearer {TOKEN}"))
                .header("X-Conversation-Id", format!("par-{i}"))
                .json(&json!({"model": "orion", "messages": [user(&format!("msg {i}"))], "stream": false}))
                .send()
                .await
                .expect("sent");
            res.status().as_u16()
        }));
    }
    for h in handles {
        assert_eq!(h.await.expect("joined"), 200);
    }
    s.wait_records(20).await;
    // Every line of every file parses on its own: no interleaving.
    let mut lines = 0;
    for e in std::fs::read_dir(s.logs()).expect("logs").flatten() {
        let text = std::fs::read_to_string(e.path()).expect("file");
        assert!(text.ends_with('\n'));
        for line in text.lines() {
            serde_json::from_str::<OutcomeRecord>(line).unwrap_or_else(|e| panic!("bad line {line:?}: {e}"));
            lines += 1;
        }
    }
    assert_eq!(lines, 20);
}

#[tokio::test]
async fn outcome_log_false_writes_nothing() {
    let s = spawn_one(|cfg| cfg.gateway.outcome_log = false).await;
    assert_eq!(s.turn("conv-off", "orion", json!([user("hello")])).await, 200);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let entries = std::fs::read_dir(s.logs()).map(|d| d.count()).unwrap_or(0);
    assert_eq!(entries, 0, "no log file when outcome_log = false");
}

#[tokio::test]
async fn a_full_channel_drops_records_and_the_turns_still_succeed() {
    // A channel of one that nobody reads: the first record fits, the rest are dropped.
    let (tx, _rx) = tokio::sync::mpsc::channel::<OutcomeRecord>(1);
    let log = OutcomeLog::with_sender(tx);
    let s = spawn(
        &["fake"],
        None,
        FakeAdapter::default(),
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        |_| {},
        Some(log.clone()),
    )
    .await;
    for i in 0..5 {
        assert_eq!(
            s.turn(&format!("full-{i}"), "orion", json!([user("hi")])).await,
            200
        );
    }
    wait_until("drops counted", WAIT, || log.dropped() == 4).await;
    assert_eq!(s.fake.start_count(), 5);
}

#[test]
fn the_default_config_turns_the_log_on() {
    assert!(Config::default().gateway.outcome_log);
    let cfg: Config = toml::from_str("[gateway]\noutcome_log = false\n").expect("parses");
    assert!(!cfg.gateway.outcome_log);
    let cfg: Config = toml::from_str("[gateway]\nmodel_name = \"orion\"\n").expect("parses");
    assert!(cfg.gateway.outcome_log);
}

// ---------------------------------------------------------------------------------------------
// Why an agent failed (#024)
// ---------------------------------------------------------------------------------------------

#[test]
fn each_failure_has_one_code() {
    let agent = [
        (
            "Provider stopped with: MALFORMED_FUNCTION_CALL",
            "tool_call_malformed",
        ),
        ("HTTP 401: nope", "auth"),
        ("status=403", "auth"),
        ("Unauthorized", "auth"),
        ("Forbidden", "auth"),
        ("Invalid API Key", "auth"),
        ("Not logged in \u{b7} Please run /login", "auth"),
        ("authentication_error", "auth"),
        ("402 Paid Model - Credits Required", "quota"),
        ("insufficient funds", "quota"),
        ("Your AI credits balance is too low to continue.", "quota"),
        ("billing hard limit", "quota"),
        ("RESOURCE_EXHAUSTED", "quota"),
        ("daily limit reached", "quota"),
        ("429 Too Many Requests", "rate_limit"),
        ("rate limit hit", "rate_limit"),
        (r#"{"type":"rate_limited","code":"1300"}"#, "rate_limit"),
        ("maximum context length is 8192", "context_length"),
        ("context_length_exceeded", "context_length"),
        ("exceeds the context window", "context_length"),
        ("too many tokens", "context_length"),
        ("Prompt is too long", "context_length"),
        ("agent process exited mid-turn", "process_exited"),
        ("agent process closed", "process_exited"),
        ("agent exited before ready", "process_exited"),
        ("500 INTERNAL", "provider_error"),
        ("got a 502.", "provider_error"),
        ("(503)", "provider_error"),
        ("504", "provider_error"),
        ("Error 529", "provider_error"),
        ("Overloaded", "provider_error"),
        ("Internal Server Error", "provider_error"),
        ("Bad Gateway", "provider_error"),
        ("Service Unavailable", "provider_error"),
        ("request timed out", "network"),
        ("timeout", "network"),
        ("Connection reset", "network"),
        ("network error", "network"),
        ("DNS lookup failed", "network"),
        ("ECONNREFUSED", "network"),
        ("getaddrinfo ENOTFOUND host", "network"),
        ("fetch failed", "network"),
        // The first rule wins.
        ("429: you exceeded your quota", "quota"),
        ("401 rate limit", "auth"),
        ("MALFORMED_FUNCTION_CALL (500)", "tool_call_malformed"),
        ("503: connection timed out", "provider_error"),
        // A status is a whole number only.
        ("used 1429 tokens", "other"),
        ("4290 ms", "other"),
        ("1,429 items", "other"),
        ("took 1.500 s", "other"),
        ("request req_01a429Kq", "other"),
        ("something else", "other"),
        ("", "other"),
    ];
    for (text, code) in agent {
        assert_eq!(failure_code(Failure::Agent(text)), code, "{text:?}");
    }

    assert_eq!(failure_code(Failure::StartTimeout), "start_timeout");
    let start = [
        ("fake start failure", "start_failed"),
        ("agent readiness failed: 401 Unauthorized", "auth"),
        ("agent readiness failed: no credits", "quota"),
        ("agent readiness failed: 429", "rate_limit"),
        ("agent process exited before ready", "start_failed"),
        ("agent readiness timed out", "start_failed"),
        ("503 overloaded", "start_failed"),
        ("MALFORMED_FUNCTION_CALL", "start_failed"),
    ];
    for (text, code) in start {
        assert_eq!(failure_code(Failure::StartFailed(text)), code, "{text:?}");
    }
}

fn failing(message: &str) -> FakeAdapter {
    FakeAdapter::builder().send_failure(message).build()
}

#[tokio::test]
async fn an_escalated_turn_says_why() {
    let s = spawn_two(failing("HTTP 503 from the provider")).await;
    assert_eq!(s.turn("conv-why", "orion", json!([user("hi")])).await, 200);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].escalated_to.as_deref(), Some("pi"));
    assert_eq!(recs[0].failure.as_deref(), Some("provider_error"));
    assert_eq!(recs[0].error_code, None);
}

#[tokio::test]
async fn a_failed_turn_with_no_fallback_says_why() {
    let s = spawn(
        &["fake"],
        None,
        failing("429 slow down"),
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        |_| {},
        None,
    )
    .await;
    assert_eq!(s.turn("conv-nofb", "orion", json!([user("hi")])).await, 500);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].escalated_to, None);
    assert_eq!(recs[0].failure.as_deref(), Some("rate_limit"));
    assert_eq!(recs[0].error_code.as_deref(), Some("agent_error"));
}

#[tokio::test]
async fn when_both_agents_fail_the_first_reason_is_kept() {
    let s = spawn(
        &["claude", "pi"],
        Some("claude"),
        failing("invalid api key"),
        FakeAdapter::builder()
            .kind(AgentKind::Pi)
            .send_failure("quota exceeded")
            .build(),
        |_| {},
        None,
    )
    .await;
    assert_eq!(s.turn("conv-both", "orion", json!([user("hi")])).await, 500);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].escalated_to.as_deref(), Some("pi"));
    assert_eq!(recs[0].failure.as_deref(), Some("auth"));
    assert_eq!(recs[0].error_code.as_deref(), Some("agent_error"));
}

#[tokio::test]
async fn an_error_after_content_says_why() {
    let s = spawn_one(|_| {}).await;
    let res = s
        .post_raw(
            "conv-late",
            "orion",
            json!([user("#text-then-error")]),
            json!({}),
            true,
        )
        .await;
    assert_eq!(res.status(), 200);
    let _ = res.text().await;
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].result, "error");
    assert_eq!(recs[0].failure.as_deref(), Some("other"));
}

#[tokio::test]
async fn a_failed_start_and_a_start_timeout_say_why() {
    let broken = FakeAdapter::builder().start_failure(true).build();
    let slow = FakeAdapter::builder()
        .start_delay(Duration::from_secs(30))
        .build();
    for (fake, code) in [(broken, "start_failed"), (slow, "start_timeout")] {
        let s = spawn(
            &["claude", "pi"],
            Some("claude"),
            fake,
            FakeAdapter::builder().kind(AgentKind::Pi).build(),
            |cfg| cfg.server.start_timeout_seconds = 1,
            None,
        )
        .await;
        assert_eq!(s.turn("conv-start", "orion", json!([user("hi")])).await, 200);
        let recs = s.wait_records(1).await;
        assert_eq!(recs[0].escalated_to.as_deref(), Some("pi"), "{code}");
        assert_eq!(recs[0].failure.as_deref(), Some(code));
    }
}

#[tokio::test]
async fn a_successful_turn_has_a_null_failure() {
    let s = spawn_one(|_| {}).await;
    assert_eq!(s.turn("conv-ok", "orion", json!([user("hi")])).await, 200);
    let recs = s.wait_records(1).await;
    assert_eq!(recs[0].failure, None);
    let line: Value = serde_json::from_str(s.log_bytes().trim()).expect("one line");
    assert_eq!(line.get("failure"), Some(&Value::Null));
}

#[test]
fn a_line_from_before_the_failure_field_still_reads() {
    let mut old: Value =
        serde_json::from_str(&line_of(&sample("2026-11-12T00:00:00.000Z", 1))).expect("json");
    assert!(old.as_object_mut().and_then(|o| o.remove("failure")).is_some());
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("o.jsonl");
    std::fs::write(&path, format!("{old}\n")).expect("write");
    let recs = read_outcomes(&path).expect("reads");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].failure, None);
}

/// Everything traced by this test binary, from the first call on.
fn captured_tracing() -> Arc<Mutex<Vec<u8>>> {
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
            all.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    static BUFFER: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    BUFFER
        .get_or_init(|| {
            let buffer = Arc::new(Mutex::new(Vec::new()));
            let sink = buffer.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .with_writer(move || Sink(sink.clone()))
                .init();
            buffer
        })
        .clone()
}

#[tokio::test]
async fn agent_error_text_reaches_neither_the_log_nor_tracing() {
    const SECRET: &str = "SENTINEL-sk-9b1f0c7e";
    let traced = captured_tracing();

    // Escalated, then failed again on the second agent.
    let both = spawn(
        &["claude", "pi"],
        Some("claude"),
        failing(&format!("quota exceeded for {SECRET}")),
        FakeAdapter::builder()
            .kind(AgentKind::Pi)
            .send_failure(format!("ECONNRESET {SECRET}"))
            .build(),
        |_| {},
        None,
    )
    .await;
    assert_eq!(both.turn("conv-s1", "orion", json!([user("hi")])).await, 500);

    // A failed start, whose text is the supervisor's too.
    let start = spawn(
        &["fake"],
        None,
        FakeAdapter::builder()
            .start_failure_message(format!("401 bad key {SECRET}"))
            .build(),
        FakeAdapter::builder().kind(AgentKind::Pi).build(),
        |_| {},
        None,
    )
    .await;
    assert_eq!(start.turn("conv-s2", "orion", json!([user("hi")])).await, 500);

    for srv in [&both, &start] {
        srv.wait_records(1).await;
        assert!(!srv.log_bytes().contains(SECRET), "{}", srv.log_bytes());
    }
    assert_eq!(both.records()[0].failure.as_deref(), Some("quota"));
    assert_eq!(start.records()[0].failure.as_deref(), Some("auth"));

    let traced = String::from_utf8_lossy(&traced.lock().unwrap_or_else(|e| e.into_inner())).into_owned();
    assert!(!traced.contains(SECRET), "error text was traced");
    // The capture works, and each failed attempt has its one warning.
    let warned = |wanted: &str| {
        traced
            .lines()
            .any(|l| l.contains("WARN") && l.contains("agent attempt failed") && l.contains(wanted))
    };
    assert!(warned(r#"from=claude to=pi failure="quota""#), "{traced}");
    assert!(warned(r#"from=pi failure="network""#), "{traced}");
    assert!(warned(r#"from=fake failure="auth""#), "{traced}");
}

// ---------------------------------------------------------------------------------------------
// The writer and the reader
// ---------------------------------------------------------------------------------------------

fn sample(ts: &str, turn: u64) -> OutcomeRecord {
    OutcomeRecord {
        ts: ts.to_string(),
        profile: "p".to_string(),
        conversation: "0123456789abcdef".to_string(),
        branch: 0,
        turn,
        route: Some(RouteInfo {
            agent: "fake".to_string(),
            reason: "default".to_string(),
            moved_pin: false,
            override_: false,
        }),
        escalated_to: None,
        agent: Some("fake".to_string()),
        generation: Some(1),
        history: Some("rebuilt".to_string()),
        latency_ms: 5,
        first_byte_ms: Some(2),
        usage: None,
        result: "text".to_string(),
        error_code: None,
        failure: None,
        repair_turn: false,
        tool_calls: 0,
        streaming: false,
        media: Vec::new(),
    }
}

fn line_of(r: &OutcomeRecord) -> String {
    serde_json::to_string(r).expect("serialises")
}

#[test]
fn the_record_uses_the_documented_field_names() {
    let v: Value = serde_json::from_str(&line_of(&sample("2026-11-12T00:00:00.000Z", 1))).expect("json");
    assert_eq!(v["route"]["override"], json!(false));
    assert!(v["route"].get("override_").is_none());
    for key in [
        "ts",
        "profile",
        "conversation",
        "branch",
        "turn",
        "route",
        "escalated_to",
        "agent",
        "generation",
        "history",
        "latency_ms",
        "first_byte_ms",
        "usage",
        "result",
        "error_code",
        "failure",
        "repair_turn",
        "tool_calls",
        "streaming",
        "media",
    ] {
        assert!(v.get(key).is_some(), "missing {key}");
    }
}

#[test]
fn the_reader_skips_blank_lines_and_a_torn_last_line() {
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("o.jsonl");
    let a = line_of(&sample("2026-11-12T00:00:00.000Z", 1));
    let b = line_of(&sample("2026-11-12T00:00:01.000Z", 2));
    std::fs::write(&path, format!("{a}\n\n{b}\n\n{}", &a[..a.len() / 2])).expect("write");
    let recs = read_outcomes(&path).expect("reads");
    assert_eq!(recs.iter().map(|r| r.turn).collect::<Vec<_>>(), vec![1, 2]);
}

#[test]
fn the_reader_errors_on_a_torn_line_in_the_middle() {
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("o.jsonl");
    let a = line_of(&sample("2026-11-12T00:00:00.000Z", 1));
    std::fs::write(&path, format!("{a}\n{}\n{a}\n", &a[..a.len() / 2])).expect("write");
    let err = read_outcomes(&path).expect_err("a bad line before the last is an error");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("line 2"), "{err}");
}

#[test]
fn the_reader_reports_a_missing_file() {
    let dir = tempfile::tempdir().expect("temp");
    assert!(read_outcomes(&dir.path().join("nope.jsonl")).is_err());
}

fn files_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|d| {
            d.flatten()
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

#[tokio::test]
async fn the_writer_opens_the_next_days_file_when_the_date_changes() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    // 2026-11-12 23:59:59.900 UTC; day 20_769 starts at 20_769 * 86_400 s.
    let now_ms = Arc::new(AtomicU64::new((20_769 * 86_400 + 86_399) * 1000 + 900));
    let clock = {
        let now_ms = now_ms.clone();
        Arc::new(move || UNIX_EPOCH + Duration::from_millis(now_ms.load(Ordering::SeqCst)))
            as Arc<dyn Fn() -> SystemTime + Send + Sync>
    };
    let log = OutcomeLog::start_with(&logs, true, clock, 16);
    assert!(logs.is_dir(), "the folder is made at start");

    let ts1 = log.now_rfc3339();
    assert_eq!(ts1, "2026-11-12T23:59:59.900Z");
    log.record(sample(&ts1, 1));
    now_ms.fetch_add(200, Ordering::SeqCst); // 00:00:00.100 the next day
    let ts2 = log.now_rfc3339();
    assert_eq!(ts2, "2026-11-13T00:00:00.100Z");
    log.record(sample(&ts2, 2));
    log.record(sample(&ts2, 3));

    wait_until("the second day's file", WAIT, || {
        read_outcomes(&logs.join("outcomes-2026-11-13.jsonl"))
            .map(|r| r.len() == 2)
            .unwrap_or(false)
    })
    .await;
    assert_eq!(
        files_in(&logs),
        vec![
            "outcomes-2026-11-12.jsonl".to_string(),
            "outcomes-2026-11-13.jsonl".to_string()
        ]
    );
    let first = read_outcomes(&logs.join("outcomes-2026-11-12.jsonl")).expect("first day");
    assert_eq!(first.iter().map(|r| r.turn).collect::<Vec<_>>(), vec![1]);
}

#[tokio::test]
async fn an_io_error_drops_the_record_and_is_counted() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    let log = OutcomeLog::start(&logs, true);
    // Replace the folder with a file: opening a day file inside it fails.
    std::fs::remove_dir_all(&logs).expect("remove");
    std::fs::write(&logs, b"not a folder").expect("file in its place");
    log.record(sample("2026-11-12T00:00:00.000Z", 1));
    wait_until("an io error counted", WAIT, || log.io_errors() == 1).await;
    assert_eq!(log.dropped(), 0);
}

#[tokio::test]
async fn a_disabled_log_makes_no_folder() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    let log = OutcomeLog::start(&logs, false);
    assert!(!log.is_enabled());
    log.record(sample("2026-11-12T00:00:00.000Z", 1));
    assert!(!logs.exists());
}

#[test]
fn the_reader_skips_a_tail_torn_inside_a_utf8_character() {
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("o.jsonl");
    let mut rec = sample("2026-11-12T00:00:00.000Z", 1);
    rec.profile = "\u{e9}quipe".to_string();
    let a = line_of(&rec);
    let mut bytes = format!("{a}\n{a}\n").into_bytes();
    // Cut a third line inside the two-byte "\u{e9}".
    let cut = a.find('\u{e9}').expect("accent") + 1;
    bytes.extend_from_slice(&a.as_bytes()[..cut]);
    assert!(std::str::from_utf8(&bytes).is_err());
    std::fs::write(&path, bytes).expect("write");
    let recs = read_outcomes(&path).expect("a torn UTF-8 tail is a torn line");
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].profile, "\u{e9}quipe");
}

#[test]
fn the_reader_handles_crlf_lines() {
    let dir = tempfile::tempdir().expect("temp");
    let path = dir.path().join("o.jsonl");
    let a = line_of(&sample("2026-11-12T00:00:00.000Z", 1));
    std::fs::write(&path, format!("{a}\r\n{a}\r\n")).expect("write");
    assert_eq!(read_outcomes(&path).expect("reads").len(), 2);
}

#[tokio::test]
async fn the_writer_cuts_a_torn_tail_before_it_appends() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    std::fs::create_dir_all(&logs).expect("logs");
    let file = logs.join("outcomes-2026-11-12.jsonl");
    let old = line_of(&sample("2026-11-12T00:00:00.000Z", 1));
    // A crash left a partial line, cut inside a multi-byte character too.
    let mut bytes = format!("{old}\n").into_bytes();
    bytes.extend_from_slice(&old.as_bytes()[..20]);
    bytes.extend_from_slice(&[0xC3]);
    std::fs::write(&file, bytes).expect("seed");

    let log = OutcomeLog::start(&logs, true);
    log.record(sample("2026-11-12T00:00:01.000Z", 2));
    log.record(sample("2026-11-12T00:00:02.000Z", 3));
    wait_until("both records", WAIT, || {
        read_outcomes(&file).map(|r| r.len() == 3).unwrap_or(false)
    })
    .await;
    let recs = read_outcomes(&file).expect("the whole file reads");
    assert_eq!(recs.iter().map(|r| r.turn).collect::<Vec<_>>(), vec![1, 2, 3]);
    let text = std::fs::read_to_string(&file).expect("utf-8 again");
    assert!(text.ends_with('\n'));
    assert_eq!(text.lines().count(), 3);
}

#[tokio::test]
async fn an_empty_day_file_stays_empty_until_a_record_comes() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    std::fs::create_dir_all(&logs).expect("logs");
    let file = logs.join("outcomes-2026-11-12.jsonl");
    std::fs::write(&file, b"").expect("seed");
    let log = OutcomeLog::start(&logs, true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(std::fs::metadata(&file).expect("meta").len(), 0);
    log.record(sample("2026-11-12T00:00:01.000Z", 1));
    wait_until("the record", WAIT, || {
        read_outcomes(&file).map(|r| r.len() == 1).unwrap_or(false)
    })
    .await;
}

#[tokio::test]
async fn the_writer_recovers_when_the_logs_folder_is_gone() {
    let dir = tempfile::tempdir().expect("temp");
    let logs = dir.path().join("logs");
    let log = OutcomeLog::start(&logs, true);
    std::fs::remove_dir_all(&logs).expect("remove the folder");
    log.record(sample("2026-11-12T00:00:01.000Z", 1));
    let file = logs.join("outcomes-2026-11-12.jsonl");
    wait_until("the folder and record are back", WAIT, || {
        read_outcomes(&file).map(|r| r.len() == 1).unwrap_or(false)
    })
    .await;
    assert_eq!(log.io_errors(), 0);
}

#[test]
fn expired_oauth_login_is_classed_as_auth_for_agent_and_start_failures() {
    let msg = "Failed to authenticate: OAuth session expired and could not be refreshed";
    assert_eq!(failure_code(Failure::Agent(msg)), "auth");
    assert_eq!(failure_code(Failure::StartFailed(msg)), "auth");
    assert_eq!(
        failure_code(Failure::Agent("HTTP 402 insufficient credits")),
        "quota"
    );
    assert_eq!(
        failure_code(Failure::Agent("HTTP 429 rate limit exceeded")),
        "rate_limit"
    );
    assert_eq!(
        failure_code(Failure::StartFailed("429 too many requests")),
        "rate_limit"
    );
}
