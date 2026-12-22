//! Repository tests for the first P2 review's findings (F1–F15 of `BRIEF_004_P2_fix.md`).
//!
//! Each is a port of the outside probe `review/p2/pNN_*.py` of the same number, run in-process
//! (the HTTP server over a fake adapter, a `TempDir` that lives as long as the server, and the
//! paused clock where timing matters). Where a probe's wall-clock pause only served the old
//! `elapsed().as_secs()` LRU bug (F12), the test relies on the order of use instead.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use gateway::adapters::{
    Adapter, AgentEvent, AgentKind, AgentTurn, Capabilities, Health, SessionHandle, SessionSpec, TurnOutcome,
};
use gateway::config::ServerConfig;
use gateway::conversations::{ConversationsManager, TurnRequest};
use gateway::keying::{Binding, ConversationKey};
use gateway::policy::{PermissionKind, PermissionRequest, PolicyLevel, decide};
use gateway::supervisor::Supervisor;
use gateway::workspace::{self, Existence};
use serde_json::{Value, json};
use support::server::{
    TestServer, assistant, chat, data_lines, dir_has_entries, read_stream_to_end, read_stream_until, start,
    system, user,
};

const SECS_5: Duration = Duration::from_secs(5);

async fn post_with(srv: &TestServer, conv: &str, headers: &[(&str, &str)], body: Value) -> (u16, Value) {
    let mut b = reqwest::Client::new()
        .post(srv.url())
        .bearer_auth(support::server::TOKEN)
        .header(support::server::CONV_HEADER, conv)
        .json(&body);
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let res = b.send().await.expect("request sent");
    let status = res.status().as_u16();
    (status, res.json().await.unwrap_or(Value::Null))
}

async fn post_json(srv: &TestServer, conv: &str, body: Value) -> (u16, Value) {
    post_with(srv, conv, &[], body).await
}

fn content(body: &Value) -> String {
    body["choices"][0]["message"]["content"]
        .as_str()
        .unwrap_or("")
        .to_string()
}

/// Read a whole streaming reply.
async fn stream_text(srv: &TestServer, conv: &str, body: Value) -> String {
    let mut res = srv.post(conv, body).await;
    read_stream_to_end(&mut res, Duration::from_secs(15)).await
}

// F1 (B1): `--data-dir` is used for empty work folders.
#[tokio::test]
async fn f01_data_dir_is_used_for_work_folders() {
    let srv = start(|_| {}).await;
    let (status, _) = post_json(&srv, "f1", chat(vec![user("check data-dir isolation")], false)).await;
    assert_eq!(status, 200);
    let work = srv.data_dir.join("work");
    assert!(
        dir_has_entries(&work),
        "<data-dir>/work/<path_id> was not created under {}",
        srv.data_dir.display()
    );
}

// F2 (B2): a system message does not break prefix matching.
#[tokio::test]
async fn f02_system_message_keeps_the_session_delta() {
    let srv = start(|_| {}).await;
    let script = user(r#"#script ["turn1_ok", "turn2_delta_preserved"]"#);
    let sys = system("You are a helpful assistant.");
    let (s1, b1) = post_json(&srv, "f2", chat(vec![sys.clone(), script.clone()], false)).await;
    assert_eq!((s1, content(&b1)), (200, "turn1_ok".to_string()));
    let (s2, b2) = post_json(
        &srv,
        "f2",
        chat(vec![sys, script, assistant("turn1_ok"), user("follow up")], false),
    )
    .await;
    assert_eq!(s2, 200);
    assert_eq!(
        content(&b2),
        "turn2_delta_preserved",
        "turn 2 with a system message rebuilt instead of sending a delta"
    );
}

// F3 (B3): up to 4 branches run at once, the 5th is 503 conversation_busy, forks keep their state.
#[tokio::test]
async fn f03_branches_fork_concurrently_and_the_fifth_is_busy() {
    let srv = Arc::new(
        start(|cfg| {
            cfg.server.max_resident_agents = 8;
        })
        .await,
    );
    let mut readers = Vec::new();
    for i in 0..4 {
        let srv = srv.clone();
        readers.push(tokio::spawn(async move {
            let mut res = srv
                .post(
                    "shared-k1",
                    chat(vec![user(&format!("branch-{i} #slow 1200"))], true),
                )
                .await;
            read_stream_until(&mut res, "#slow starting", SECS_5).await;
            read_stream_to_end(&mut res, SECS_5).await;
        }));
    }
    // All four must be running at once: wait for each to have started.
    tokio::time::timeout(Duration::from_secs(3), async {
        while srv.fake.recorded_sessions().len() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("4 divergent turns under one key serialized instead of forking concurrently");
    let (s5, b5) = post_json(&srv, "shared-k1", chat(vec![user("branch-4-overflow")], false)).await;
    assert_eq!(s5, 503, "{b5}");
    assert_eq!(b5["error"]["code"], "conversation_busy");
    for r in readers {
        r.await.unwrap();
    }

    // Two forked branches keep independent state.
    let (a, b) = tokio::join!(
        stream_text(&srv, "shared-k2", chat(vec![user("forkA #slow 400")], true)),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            stream_text(&srv, "shared-k2", chat(vec![user("forkB #slow 400")], true)).await
        }
    );
    assert!(a.contains("done") && b.contains("done"));
    for (root, step) in [("forkA #slow 400", "stepA2"), ("forkB #slow 400", "stepB2")] {
        let (s, body) = post_json(
            &srv,
            "shared-k2",
            chat(
                vec![user(root), assistant("branch_initial_reply"), user(step)],
                false,
            ),
        )
        .await;
        assert_eq!(s, 200);
        assert!(
            content(&body).contains("Assistant:"),
            "forked branch did not extend as a delta: {:?}",
            content(&body)
        );
    }
}

// F4 (B4): a cancelled turn's session stays Draining until the turn ends or the grace runs out.
#[tokio::test]
async fn f04_cancel_drains_for_the_grace_period_before_the_retry() {
    let srv = Arc::new(
        start(|cfg| {
            cfg.server.max_resident_agents = 16;
            cfg.server.cancel_grace_seconds = 1;
            cfg.server.slot_wait_seconds = 10;
        })
        .await,
    );
    let mut runs = Vec::new();
    for i in 0..4 {
        let srv = srv.clone();
        runs.push(tokio::spawn(async move {
            let conv = format!("drain-{i}");
            let mut res = srv
                .post(&conv, chat(vec![user("#ignore-cancel #slow 4000")], true))
                .await;
            read_stream_until(&mut res, "#slow starting", SECS_5).await;
            drop(res);
            let t_cancel = Instant::now();
            tokio::time::sleep(Duration::from_millis(30)).await;
            let (status, body) = post_json(&srv, &conv, chat(vec![user("after_cancel")], false)).await;
            (status, body, t_cancel.elapsed())
        }));
    }
    for r in runs {
        let (status, body, elapsed) = r.await.unwrap();
        assert_eq!(status, 200, "{body}");
        assert!(
            elapsed >= Duration::from_millis(750),
            "the retry acquired in {elapsed:?}, before the 1 s cancel grace"
        );
    }
}

// F5 (B5): a non-streaming retry cancels the turn in flight.
#[tokio::test]
async fn f05_non_streaming_retry_cancels_the_turn_in_flight() {
    let srv = Arc::new(start(|_| {}).await);
    let mut runs = Vec::new();
    for i in 0..5 {
        let srv = srv.clone();
        runs.push(tokio::spawn(async move {
            let conv = format!("ns-retry-{i}");
            let payload = chat(vec![user(&format!("job-{i} #slow 700"))], false);
            let t0 = Instant::now();
            let first = {
                let (srv, conv, payload) = (srv.clone(), conv.clone(), payload.clone());
                tokio::spawn(async move { post_json(&srv, &conv, payload).await })
            };
            tokio::time::sleep(Duration::from_millis(120)).await;
            let second = post_json(&srv, &conv, payload).await;
            let first = first.await.unwrap();
            (first.0, second.0, t0.elapsed())
        }));
    }
    for r in runs {
        let (s1, s2, total) = r.await.unwrap();
        assert_ne!(s1, 200, "the in-flight non-streaming turn was not cancelled");
        assert_eq!(s2, 200, "the retry failed");
        assert!(
            total < Duration::from_millis(1250),
            "the retry waited behind the first turn: {total:?}"
        );
    }
}

// F6 (B6): switching the tool policy rebuilds instead of sending a delta to a stale session.
#[tokio::test]
async fn f06_policy_switch_rebuilds_a_clean_context() {
    let srv = start(|_| {}).await;
    let u1 = user(r#"#script ["s1_turn1", "BUG_STALE_DELTA_TO_S1"]"#);
    let (s1, b1) = post_json(&srv, "pol", chat(vec![u1.clone()], false)).await;
    assert_eq!((s1, content(&b1)), (200, "s1_turn1".to_string()));
    let (s2, b2) = post_with(
        &srv,
        "pol",
        &[("X-Gateway-Tool-Policy", "none")],
        chat(
            vec![u1.clone(), assistant("s1_turn1"), user("turn2_under_none")],
            false,
        ),
    )
    .await;
    assert_eq!(s2, 200, "{b2}");
    let r2 = content(&b2);
    let (s3, b3) = post_json(
        &srv,
        "pol",
        chat(
            vec![
                u1,
                assistant("s1_turn1"),
                user("turn2_under_none"),
                assistant(&r2),
                user("turn3_back_to_all"),
            ],
            false,
        ),
    )
    .await;
    assert_eq!(s3, 200, "{b3}");
    assert_eq!(
        content(&b3),
        "echo: turn3_back_to_all",
        "turn 3 went as a delta to a stale session"
    );
}

// F7 (B7): bad client tools are 400, and a delta carries a changed tool.
#[tokio::test]
async fn f07_client_tools_are_validated_and_a_delta_carries_changes() {
    let srv = start(|_| {}).await;
    let hi = vec![user("hi")];

    let mut bad_choice = chat(hi.clone(), false);
    bad_choice["tool_choice"] = json!("invalid_mode");
    assert_eq!(
        post_json(&srv, "f7a", bad_choice).await.0,
        400,
        "invalid tool_choice"
    );

    let mut unoffered = chat(hi.clone(), false);
    unoffered["tools"] =
        json!([{"type":"function","function":{"name":"offered_fn","parameters":{"type":"object"}}}]);
    unoffered["tool_choice"] = json!({"type":"function","function":{"name":"unoffered_fn"}});
    assert_eq!(
        post_json(&srv, "f7b", unoffered).await.0,
        400,
        "unoffered named tool_choice"
    );

    let mut bad_schema = chat(hi, false);
    bad_schema["tools"] = json!([{"type":"function","function":{"name":"bad_schema_fn","parameters":{"type":"not_a_valid_schema_type"}}}]);
    assert_eq!(
        post_json(&srv, "f7c", bad_schema).await.0,
        400,
        "invalid tool schema"
    );

    let tool = |desc: &str, params: Value| json!([{"type":"function","function":{"name":"get_weather","description":desc,"parameters":params}}]);
    let first = "turn1 with the first tool version";
    let mut t1 = chat(vec![user(first)], false);
    t1["tools"] = tool("Fetch weather", json!({"type": "object"}));
    t1["tool_choice"] = json!("auto");
    let (s1, b1) = post_json(&srv, "f7d", t1).await;
    assert_eq!(s1, 200, "{b1}");
    let r1 = content(&b1);

    let mut t2 = chat(
        vec![user(first), assistant(&r1), user("plain text answer please")],
        false,
    );
    t2["tools"] = tool(
        "Fetch weather by city",
        json!({"type":"object","properties":{"city":{"type":"string"}}}),
    );
    t2["tool_choice"] = json!("auto");
    let (s2, b2) = post_json(&srv, "f7d", t2).await;
    assert_eq!(s2, 200, "{b2}");
    let r2 = content(&b2);
    assert!(
        r2.matches(first).count() < 2,
        "turn 2 was a rebuild, not a delta: {r2:?}"
    );
    assert!(
        r2.contains("The client offers the tool `get_weather`") && r2.contains("Fetch weather by city"),
        "the delta omitted the changed client tool offer: {r2:?}"
    );
}

// F8 (B8): a repaired call leaves a clean history, a stream error marks the branch dirty, and the
// deadline covers the repair turn.
#[tokio::test]
async fn f08_repair_history_dirty_state_and_deadline() {
    let srv = start(|cfg| {
        cfg.profiles.get_mut("test").unwrap().deadline_seconds = 1;
    })
    .await;
    let ping = json!([{"type":"function","function":{"name":"ping","parameters":{"type":"object","properties":{}}}}]);

    // A: after a repair, the next turn is still a delta.
    let u1 = format!(
        "#script {}",
        json!([
            "{not valid json",
            r#"{"tool_calls":[{"name":"ping","arguments":{}}]}"#,
            "after_repair_delta_ok"
        ])
    );
    let mut a1 = chat(vec![user(&u1)], false);
    a1["tools"] = ping.clone();
    let (sa1, ba1) = post_json(&srv, "repair-hist", a1).await;
    assert_eq!(sa1, 200, "{ba1}");
    let tcs = ba1["choices"][0]["message"]["tool_calls"].clone();
    let call_id = tcs[0]["id"].as_str().expect("a repaired tool call").to_string();
    assert_eq!(tcs[0]["function"]["name"], "ping");
    let mut a2 = chat(
        vec![
            user(&u1),
            json!({"role": "assistant", "content": null, "tool_calls": tcs}),
            json!({"role": "tool", "tool_call_id": call_id, "content": "pong"}),
            user("summarize"),
        ],
        false,
    );
    a2["tools"] = ping.clone();
    a2["tool_choice"] = json!("none");
    let (sa2, ba2) = post_json(&srv, "repair-hist", a2).await;
    assert_eq!(sa2, 200, "{ba2}");
    assert_eq!(
        content(&ba2),
        "after_repair_delta_ok",
        "the repair turn corrupted the delivered history and forced a rebuild"
    );

    // B: a streaming error marks the branch dirty.
    let u1b = r#"#script ["t1_ok", "unused_on_fail", "BUG_DIRTY_STREAM_SESSION_REUSED"]"#;
    let sse1 = stream_text(&srv, "stream-err-dirty", chat(vec![user(u1b)], true)).await;
    assert!(sse1.contains("t1_ok"), "{sse1:?}");
    let sse2 = stream_text(
        &srv,
        "stream-err-dirty",
        chat(vec![user(u1b), assistant("t1_ok"), user("#fail")], true),
    )
    .await;
    assert!(sse2.contains("agent_error"), "{sse2:?}");
    let (sb3, bb3) = post_json(
        &srv,
        "stream-err-dirty",
        chat(
            vec![user(u1b), assistant("t1_ok"), user("retry_after_stream_error")],
            false,
        ),
    )
    .await;
    assert_eq!(sb3, 200, "{bb3}");
    assert_ne!(
        content(&bb3),
        "BUG_DIRTY_STREAM_SESSION_REUSED",
        "a streaming error did not mark the branch dirty"
    );

    // C: the deadline applies during the repair turn.
    let mut c = chat(vec![user(r##"#script ["{bad json", "#slow 3500"]"##)], false);
    c["tools"] = ping;
    let t0 = Instant::now();
    let (sc, bc) = post_json(&srv, "repair-deadline", c).await;
    assert_eq!(sc, 504, "{bc}");
    assert_eq!(bc["error"]["code"], "deadline_exceeded");
    assert!(
        t0.elapsed() < Duration::from_millis(2200),
        "took {:?}",
        t0.elapsed()
    );
}

// F9 (B9): trailing dots and spaces cannot reach a protected file.
#[test]
fn f09_trailing_dot_and_space_cannot_bypass_protected_files() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let ws_resolved = workspace::resolve_path(&ws, Existence::MustExist).unwrap();

    #[cfg(windows)]
    {
        // The OS behaviour the policy has to account for: writing `.mcp.json.` creates `.mcp.json`.
        std::fs::write(ws.join(".mcp.json."), "{}").unwrap();
        assert!(
            ws.join(".mcp.json").exists(),
            "Windows strips a trailing dot on create"
        );
        std::fs::remove_file(ws.join(".mcp.json")).unwrap();
    }

    for candidate in [
        format!("{}\\.mcp.json.", ws.display()),
        format!("{}\\.mcp.json ", ws.display()),
        format!("{}\\.gitmodules.", ws.display()),
    ] {
        let req = PermissionRequest {
            kind: PermissionKind::Edit,
            paths: vec![candidate.clone()],
            url: None,
            query: None,
        };
        let dec = decide(PolicyLevel::All, std::slice::from_ref(&ws_resolved), &req);
        assert!(
            !dec.is_allow(),
            "Edit on protected file alias '{candidate}' must be rejected, got {dec:?}"
        );
    }
}

// F10 (S1): a start that fails on a missing adapter gives its slot back.
#[tokio::test]
async fn f10_missing_adapter_does_not_leak_the_slot() {
    let srv = start(|cfg| {
        cfg.server.max_resident_agents = 1;
        cfg.server.slot_wait_seconds = 1;
    })
    .await;
    let mut to_claude = chat(vec![user("probe missing adapter")], false);
    to_claude["model"] = json!("orion/claude");
    let (s1, _) = post_json(&srv, "f10a", to_claude).await;
    assert_ne!(s1, 200, "orion/claude without an adapter should fail");
    let (s2, b2) = post_json(&srv, "f10b", chat(vec![user("healthy_fake_turn")], false)).await;
    assert_eq!(s2, 200, "the failed start leaked its slot: {b2}");
}

struct SpecRecorder {
    last_spec: std::sync::Mutex<Option<SessionSpec>>,
    kind: AgentKind,
}

#[async_trait::async_trait]
impl Adapter for SpecRecorder {
    fn kind(&self) -> AgentKind {
        self.kind.clone()
    }
    async fn start(
        &self,
        spec: &SessionSpec,
    ) -> Result<SessionHandle, Box<dyn std::error::Error + Send + Sync>> {
        *self.last_spec.lock().unwrap() = Some(spec.clone());
        Ok(SessionHandle {
            id: "rec-1".to_string(),
        })
    }
    async fn send(
        &self,
        _s: &SessionHandle,
        _turn: AgentTurn,
        _out: tokio::sync::mpsc::Sender<AgentEvent>,
    ) -> Result<TurnOutcome, Box<dyn std::error::Error + Send + Sync>> {
        Ok(TurnOutcome::default())
    }
    async fn cancel(&self, _s: &SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn stop(&self, _s: SessionHandle) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn new_context(
        &self,
        _s: &SessionHandle,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        Ok(false)
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn health(&self) -> Health {
        Health {
            available: true,
            message: None,
        }
    }
}

// F11 (S2): the protocol prompt is set when a session starts.
#[tokio::test]
async fn f11_supervisor_start_populates_the_protocol_prompt() {
    let tmp = tempfile::tempdir().unwrap();
    let rec = Arc::new(SpecRecorder {
        last_spec: std::sync::Mutex::new(None),
        kind: AgentKind::Claude,
    });
    let sup = Supervisor::new(ServerConfig::default(), rec.clone());
    let binding = Binding {
        key: ConversationKey {
            profile: "cli".to_string(),
            key: "k1".to_string(),
        },
        branch: 0,
        policy: PolicyLevel::ReadOnly,
        dirs: vec![tmp.path().to_path_buf()],
    };
    let _lease = sup.acquire(&binding, AgentKind::Claude, false).await.unwrap();
    let spec = rec
        .last_spec
        .lock()
        .unwrap()
        .clone()
        .expect("start must be called");
    let prompt = spec
        .protocol_prompt
        .expect("SessionSpec::protocol_prompt must be populated, got None");
    assert!(
        prompt.contains("You answer for a client application."),
        "unexpected protocol_prompt: {prompt}"
    );
}

// F12 (S3): a rewrite takes the least recently used branch, not the most recent.
#[tokio::test]
async fn f12_rewrite_takes_the_lru_branch_and_keeps_the_mru() {
    let srv = start(|cfg| {
        cfg.server.max_resident_agents = 8;
    })
    .await;
    let conv = "lru-k";
    let (a, b) = tokio::join!(
        stream_text(&srv, conv, chat(vec![user("b0_root #slow 400")], true)),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            stream_text(&srv, conv, chat(vec![user("b1_root #slow 400")], true)).await
        }
    );
    assert!(a.contains("done") && b.contains("done"));
    let slow_reply = "initial_branch_reply";
    let b0_script = r#"#script ["b0_1", "b0_preserved"]"#;
    let b1_script = r#"#script ["b1_1", "b1_preserved"]"#;

    // Branch 0 is used first (LRU), then branch 1 (MRU).
    post_json(
        &srv,
        conv,
        chat(
            vec![user("b0_root #slow 400"), assistant(slow_reply), user(b0_script)],
            false,
        ),
    )
    .await;
    let (s_b1, body_b1) = post_json(
        &srv,
        conv,
        chat(
            vec![user("b1_root #slow 400"), assistant(slow_reply), user(b1_script)],
            false,
        ),
    )
    .await;
    assert_eq!(s_b1, 200, "{body_b1}");

    // An unrelated root forces a rewrite of one idle branch: the LRU one.
    post_json(&srv, conv, chat(vec![user("completely_unrelated_turn")], false)).await;

    let (s, body) = post_json(
        &srv,
        conv,
        chat(
            vec![
                user("b1_root #slow 400"),
                assistant(slow_reply),
                user(b1_script),
                assistant("b1_1"),
                user("verify_b1"),
            ],
            false,
        ),
    )
    .await;
    assert_eq!(s, 200, "{body}");
    assert_eq!(
        content(&body),
        "b1_preserved",
        "the MRU branch was rewritten instead of the LRU one"
    );
}

// F13 (S4): a held reply over 2 MiB is text_too_large.
#[tokio::test]
async fn f13_held_text_over_the_limit_is_text_too_large() {
    let srv = start(|_| {}).await;
    let oversized = "A".repeat(2 * 1024 * 1024 + 4096);
    let mut body = chat(
        vec![user(&format!("#reply {}", json!({ "text": oversized })))],
        false,
    );
    body["tools"] = json!([{"type":"function","function":{"name":"ping","parameters":{"type":"object"}}}]);
    body["tool_choice"] = json!("auto");
    let (status, b) = post_json(&srv, "f13", body).await;
    assert_eq!(status, 400, "a >2 MiB held reply bypassed MAX_TEXT_BYTES");
    assert_eq!(b["error"]["code"], "text_too_large");
}

// F14 (N1): no debug printing in the turn code, and one chunk id per stream.
#[tokio::test]
async fn f14_no_debug_prints_and_one_chunk_id_per_stream() {
    let src = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/conversations.rs"),
    )
    .expect("read conversations.rs");
    for (n, line) in src.lines().enumerate() {
        assert!(
            !line.contains("eprintln!") && !line.contains("println!") && !line.contains("DEBUG:"),
            "src/conversations.rs:{} writes to stdout/stderr: {line}",
            n + 1
        );
    }

    let srv = start(|_| {}).await;
    let text = stream_text(&srv, "f14", chat(vec![user("one id please")], true)).await;
    let ids: Vec<String> = data_lines(&text)
        .iter()
        .filter_map(|d| serde_json::from_str::<Value>(d).ok())
        .filter_map(|v| v["id"].as_str().map(str::to_string))
        .collect();
    assert!(ids.len() >= 3, "expected role, text and finish chunks: {text:?}");
    assert!(
        ids.iter().all(|i| *i == ids[0]),
        "chunk ids differ within one stream: {ids:?}"
    );
}

// F15 (N2): expired conversations leave the manager's map.
#[tokio::test(start_paused = true)]
async fn f15_expired_conversation_actors_are_pruned() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = gateway::config::Config::default();
    cfg.server.conversation_idle_seconds = 1;
    let fake = Arc::new(gateway::adapters::fake::FakeAdapter::default());
    let sup = Supervisor::new(cfg.server.clone(), fake);
    let mgr = ConversationsManager::new(cfg, sup, tmp.path().to_path_buf());
    let profile = Arc::new(support::server::profile());

    for i in 0..5 {
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let messages = vec![user("hi")];
        let req = TurnRequest {
            key: ConversationKey {
                profile: "cli".to_string(),
                key: format!("ephemeral-{i}"),
            },
            profile_name: "cli".to_string(),
            profile: profile.clone(),
            policy: PolicyLevel::None,
            model: "orion".to_string(),
            agent_override: None,
            raw_request: json!({ "model": "orion", "messages": messages }),
            messages,
            stream: false,
            include_usage: false,
        };
        let _ = mgr
            .submit_turn(req, rx)
            .await
            .map_err(|e| e.1.0.error.message)
            .unwrap();
    }

    assert_eq!(mgr.active_conversations_count(), 5);
    tokio::time::advance(Duration::from_secs(3)).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        mgr.active_conversations_count(),
        0,
        "expired actors leaked in the manager's actors map"
    );
}

// AGY has its own tools, gated by the policy. The protocol prompt must say so.
async fn agy_protocol_prompt(policy: PolicyLevel) -> String {
    let tmp = tempfile::tempdir().unwrap();
    let rec = Arc::new(SpecRecorder {
        last_spec: std::sync::Mutex::new(None),
        kind: AgentKind::Agy,
    });
    let sup = Supervisor::new(ServerConfig::default(), rec.clone());
    let binding = Binding {
        key: ConversationKey {
            profile: "cli".to_string(),
            key: "agy-tools".to_string(),
        },
        branch: 0,
        policy,
        dirs: vec![tmp.path().to_path_buf()],
    };
    let _lease = sup.acquire(&binding, AgentKind::Agy, false).await.unwrap();
    let spec = rec
        .last_spec
        .lock()
        .unwrap()
        .clone()
        .expect("start must be called");
    spec.protocol_prompt.expect("protocol_prompt must be set")
}

#[tokio::test]
async fn agy_protocol_prompt_names_its_own_tools_by_policy() {
    let none = agy_protocol_prompt(PolicyLevel::None).await;
    assert!(none.contains("you have none"), "{none}");

    let ro = agy_protocol_prompt(PolicyLevel::ReadOnly).await;
    assert!(!ro.contains("you have none"), "{ro}");
    assert!(ro.contains("file reading"), "{ro}");
    assert!(!ro.contains("file editing"), "{ro}");

    let all = agy_protocol_prompt(PolicyLevel::All).await;
    assert!(all.contains("file editing") && !all.contains("commands"), "{all}");

    let unr = agy_protocol_prompt(PolicyLevel::Unrestricted).await;
    assert!(unr.contains("commands"), "{unr}");
}
