//! Repository tests for the second P2 review's findings (G1–G13).
//!
//! Each test was written first and seen to fail before the fix.

mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use gateway::config::ConversationKeyMode;
use gateway::conversations::TurnOutput;
use serde_json::{Value, json};
use support::server::{
    BigAdapter, GateAdapter, RepairAdapter, TestServer, assistant, chat, data_lines, read_stream_to_end,
    read_stream_until, start, start_with_adapter, system, user,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECS_5: Duration = Duration::from_secs(5);

/// POST in a background task; resolves to `(status, json body)`.
fn spawn_post(srv: &Arc<TestServer>, conv: &str, body: Value) -> tokio::task::JoinHandle<(u16, Value)> {
    let srv = srv.clone();
    let conv = conv.to_string();
    tokio::spawn(async move {
        let res = srv.post(&conv, body).await;
        let status = res.status().as_u16();
        let body: Value = res.json().await.unwrap_or(Value::Null);
        (status, body)
    })
}

fn content(body: &Value) -> String {
    body["choices"][0]["message"]["content"]
        .as_str()
        .unwrap_or("")
        .to_string()
}

// ---------------------------------------------------------------------------------------------
// G1 (B1, K1): different keys never share a conversation
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g01_different_keys_never_share_a_conversation() {
    let srv = start(|cfg| {
        cfg.profiles.get_mut("test").unwrap().conversation_key = ConversationKeyMode::Hash;
    })
    .await;
    let script = user(r#"#script ["a1","a2","a3"]"#);
    let sys_a = system("You are run A.");
    let sys_b = system("You are run B, a different client run.");

    let r = srv
        .post_plain(chat(vec![sys_a.clone(), script.clone()], false))
        .await;
    assert_eq!(TestServer::content_of(r).await, "a1", "setup: run A turn 1");

    // Run B: another system prompt, so another key, but A's messages plus one.
    let r = srv
        .post_plain(chat(
            vec![sys_b, script.clone(), assistant("a1"), user("b-next")],
            false,
        ))
        .await;
    assert_eq!(r.status().as_u16(), 200, "setup: run B");

    // Run A turn 2: a strict extension of A's own branch -> a delta -> the script's second line.
    let r = srv
        .post_plain(chat(vec![sys_a, script, assistant("a1"), user("a-next")], false))
        .await;
    assert_eq!(
        TestServer::content_of(r).await,
        "a2",
        "run B (another key) was merged into run A's conversation"
    );
}

// ---------------------------------------------------------------------------------------------
// G2 (B2): a failed queued start does not strand the queue
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g02_failed_queued_start_does_not_strand_the_queue() {
    let srv = Arc::new(start(|_| {}).await);
    let u1 = user("a #slow 400");

    let mut t1 = srv.post("g2", chat(vec![u1.clone()], true)).await;
    read_stream_until(&mut t1, "#slow starting", SECS_5).await;

    // Q1: a strict extension that cannot start (the model names `claude`, which has no adapter).
    let mut q1_body = chat(vec![u1.clone(), assistant("x"), user("b")], false);
    q1_body["model"] = json!("orion/claude");
    let q1 = spawn_post(&srv, "g2", q1_body);
    tokio::time::sleep(Duration::from_millis(120)).await;
    // Q2: a valid strict extension, queued behind Q1.
    let q2 = spawn_post(
        &srv,
        "g2",
        chat(vec![u1, assistant("x"), user("c #reply ok-c")], false),
    );

    let q1 = tokio::time::timeout(SECS_5, q1)
        .await
        .expect("Q1 never answered")
        .unwrap();
    assert!(q1.0 >= 400, "Q1 should fail to start, got {} {}", q1.0, q1.1);
    let q2 = tokio::time::timeout(SECS_5, q2)
        .await
        .expect("Q2 queued behind a failed queued start never ran")
        .unwrap();
    assert_eq!(q2.0, 200, "Q2: {}", q2.1);
    assert_eq!(content(&q2.1), "ok-c");
    let _ = read_stream_to_end(&mut t1, SECS_5).await;
}

// ---------------------------------------------------------------------------------------------
// G3 (S1): a stream superseded by a retry ends with an error chunk and [DONE]
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g03_superseded_stream_ends_with_error_chunk_and_done() {
    let srv = Arc::new(start(|_| {}).await);
    for i in 0..3 {
        let conv = format!("g3-{i}");
        let msgs = vec![user(&format!("r{i} #slow 2000"))];
        let mut t1 = srv.post(&conv, chat(msgs.clone(), true)).await;
        read_stream_until(&mut t1, "#slow starting", SECS_5).await;

        let retry = srv.post(&conv, chat(msgs, false)).await;
        assert_eq!(retry.status().as_u16(), 200, "iteration {i}: the retry");

        let rest = read_stream_to_end(&mut t1, SECS_5).await;
        let data = data_lines(&rest);
        assert_eq!(
            data.last().map(String::as_str),
            Some("[DONE]"),
            "iteration {i}: the superseded stream ended without [DONE]; tail: {:?}",
            data.iter().rev().take(2).collect::<Vec<_>>()
        );
        let prev: Value = serde_json::from_str(&data[data.len() - 2]).unwrap_or(Value::Null);
        assert_eq!(
            prev["error"]["code"], "superseded",
            "iteration {i}: [DONE] must follow an error chunk with code superseded, got {prev}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// G4 (S2): a retry keeps the queued extensions; a replaced queued retry gets an explicit error
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g04_retry_keeps_the_queued_extensions() {
    let srv = Arc::new(start(|_| {}).await);
    let u1 = user("q #slow 600");

    let mut t1 = srv.post("g4", chat(vec![u1.clone()], true)).await;
    read_stream_until(&mut t1, "#slow starting", SECS_5).await;

    let q = spawn_post(
        &srv,
        "g4",
        chat(
            vec![u1.clone(), assistant("x"), user("after #reply after-ok")],
            false,
        ),
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let r = spawn_post(&srv, "g4", chat(vec![u1], false));

    let r = tokio::time::timeout(Duration::from_secs(10), r)
        .await
        .expect("retry")
        .unwrap();
    assert_eq!(r.0, 200, "the retry: {}", r.1);
    let q = tokio::time::timeout(Duration::from_secs(10), q)
        .await
        .expect("queued")
        .unwrap();
    assert_eq!(
        q.0, 200,
        "the queued extension was dropped by the retry: HTTP {} {}",
        q.0, q.1
    );
    assert_eq!(content(&q.1), "after-ok");
    let _ = read_stream_to_end(&mut t1, SECS_5).await;
}

fn manager(
    gate: GateAdapter,
    modify: impl FnOnce(&mut gateway::config::Config),
) -> (gateway::conversations::ConversationsManager, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let mut cfg = gateway::config::Config::default();
    cfg.profiles
        .insert("test".to_string(), support::server::profile());
    modify(&mut cfg);
    let sup = gateway::supervisor::Supervisor::new(cfg.server.clone(), Arc::new(gate));
    let mgr =
        gateway::conversations::ConversationsManager::with_data_dir(cfg, sup, temp.path().to_path_buf());
    (mgr, temp)
}

fn turn_request(conv: &str, messages: Vec<Value>, stream: bool) -> gateway::conversations::TurnRequest {
    gateway::conversations::TurnRequest {
        key: gateway::keying::ConversationKey {
            profile: "test".to_string(),
            key: conv.to_string(),
        },
        profile_name: "test".to_string(),
        profile: Arc::new(support::server::profile()),
        policy: gateway::policy::PolicyLevel::All,
        model: "orion".to_string(),
        agent_override: None,
        raw_request: json!({ "model": "orion", "messages": messages }),
        messages,
        stream,
        include_usage: false,
    }
}

/// On a single-threaded runtime two retries sent back to back reach the actor before the turn in
/// flight has reported its cancel, so the second finds the first still queued.
#[tokio::test(flavor = "current_thread")]
async fn g04b_a_replaced_queued_retry_gets_an_explicit_error() {
    let gate = GateAdapter::default();
    let (mgr, _temp) = manager(gate.clone(), |_| {});
    let msgs = vec![user("x #hold")];

    let (_c, rx) = tokio::sync::oneshot::channel::<()>();
    let t1 = mgr
        .submit_turn(turn_request("g4b", msgs.clone(), true), rx)
        .await
        .expect("T1");
    let mut t1 = match t1 {
        TurnOutput::Streaming(s) => s,
        TurnOutput::NonStreaming(_) => panic!("T1 should stream"),
    };
    use futures::StreamExt;
    let mut seen = String::new();
    while !seen.contains("holding") {
        let b = tokio::time::timeout(SECS_5, t1.next())
            .await
            .expect("T1 text")
            .expect("T1 open")
            .unwrap();
        seen.push_str(&String::from_utf8_lossy(&b));
    }

    let spawn_retry = |mgr: gateway::conversations::ConversationsManager, msgs: Vec<Value>| {
        tokio::spawn(async move {
            let (_c, rx) = tokio::sync::oneshot::channel::<()>();
            mgr.submit_turn(turn_request("g4b", msgs, false), rx).await
        })
    };
    let r1 = spawn_retry(mgr.clone(), msgs.clone());
    let r2 = spawn_retry(mgr.clone(), msgs.clone());
    tokio::task::yield_now().await;

    let r1 = tokio::time::timeout(Duration::from_secs(2), r1)
        .await
        .expect("R1 never answered")
        .unwrap();
    match r1 {
        Err((status, body)) => {
            assert_eq!(
                status.as_u16(),
                409,
                "R1 should be told it was replaced: {}",
                body.0.error.message
            );
            assert_eq!(body.0.error.code.as_deref(), Some("superseded"));
        }
        Ok(_) => panic!("R1 ran although a newer retry replaced it"),
    }
    gate.release();
    let r2 = tokio::time::timeout(Duration::from_secs(10), r2)
        .await
        .expect("R2")
        .unwrap();
    assert!(r2.is_ok(), "R2 should run once the turn in flight ends");
    let _ = tokio::time::timeout(SECS_5, async { while t1.next().await.is_some() {} }).await;
}

// ---------------------------------------------------------------------------------------------
// G5 (S3): the actor never waits for a slot, so a retry cancels at once
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g05_a_branch_waiting_for_a_slot_does_not_hold_up_a_retry() {
    let srv = Arc::new(
        start(|cfg| {
            cfg.server.max_resident_agents = 1;
            cfg.server.slot_wait_seconds = 4;
        })
        .await,
    );
    let u1 = user("h #slow 9000");
    let mut t1 = srv.post("g5", chat(vec![u1.clone()], true)).await;
    read_stream_until(&mut t1, "#slow starting", SECS_5).await;

    // D diverges: a second branch, which waits up to 4 s for the only slot.
    let d = spawn_post(&srv, "g5", chat(vec![user("divergent")], false));
    tokio::time::sleep(Duration::from_millis(500)).await;

    let t_r = Instant::now();
    let r = spawn_post(&srv, "g5", chat(vec![u1], false));
    let _ = read_stream_to_end(&mut t1, Duration::from_secs(15)).await;
    let lag = t_r.elapsed();
    let _ = tokio::time::timeout(Duration::from_secs(20), d).await;
    let _ = tokio::time::timeout(Duration::from_secs(20), r).await;
    assert!(
        lag < Duration::from_millis(1500),
        "the retry was held behind branch 1's slot wait; T1 ended {lag:?} after the retry"
    );
}

// ---------------------------------------------------------------------------------------------
// G6 (S4): a queued stream gets headers and keepalives at once; the deadline counts from arrival
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g06_queued_stream_gets_headers_and_keepalives_at_once() {
    let srv = Arc::new(
        start(|cfg| {
            cfg.profiles.get_mut("test").unwrap().keepalive_ms = Some(200);
        })
        .await,
    );
    let u1 = user("k #slow 3000");
    let mut t1 = srv.post("g6", chat(vec![u1.clone()], true)).await;
    read_stream_until(&mut t1, "#slow starting", SECS_5).await;

    let body = chat(vec![u1, assistant("x"), user("next")], true);
    let mut q = tokio::time::timeout(Duration::from_millis(1500), srv.post("g6", body))
        .await
        .expect("a queued streaming turn got no response headers within 1.5 s");
    assert_eq!(q.status().as_u16(), 200);
    let first = tokio::time::timeout(Duration::from_millis(1500), q.chunk())
        .await
        .expect("a queued streaming turn got no keepalive within 1.5 s")
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b": keepalive\n\n");
}

#[tokio::test]
async fn g06b_deadline_runs_from_the_requests_arrival() {
    let srv = Arc::new(
        start(|cfg| {
            cfg.profiles.get_mut("test").unwrap().deadline_seconds = 2;
        })
        .await,
    );
    let u1 = user("d #slow 1500");
    let mut t1 = srv.post("g6b", chat(vec![u1.clone()], true)).await;
    read_stream_until(&mut t1, "#slow starting", SECS_5).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Q arrives 0.3 s into T1, starts at 1.5 s and would run 1.5 s: past its own 2 s deadline.
    let t_q = Instant::now();
    let mut q = srv
        .post("g6b", chat(vec![u1, assistant("x"), user("q #slow 1500")], true))
        .await;
    let text = read_stream_to_end(&mut q, Duration::from_secs(8)).await;
    assert!(
        text.contains("deadline_exceeded"),
        "the deadline did not count the time Q spent queued ({:?} after arrival): {text}",
        t_q.elapsed()
    );
    assert!(
        t_q.elapsed() < Duration::from_millis(2900),
        "took {:?}",
        t_q.elapsed()
    );
}

// ---------------------------------------------------------------------------------------------
// G7 (S5): a retry that lands after the last cancel point still rebuilds
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g07_retry_after_the_last_cancel_point_rebuilds() {
    let srv = Arc::new(start(|_| {}).await);
    let mark = "BIGTEXT";
    let big = format!("{mark}{}", "x".repeat(1_900_000));
    let tools = json!([{"type":"function","function":{"name":"noop","parameters":{"type":"object"}}}]);
    for i in 0..2 {
        let conv = format!("g7-{i}");
        let msgs = vec![user(&format!("#reply {}", json!({ "text": big })))];
        let payload = |stream: bool| {
            let mut b = chat(msgs.clone(), stream);
            b["tools"] = tools.clone();
            b["tool_choice"] = json!("auto");
            b
        };

        // T1 over a raw socket with a tiny receive buffer: it reads only the headers.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let mut s = socket
            .connect(format!("127.0.0.1:{}", srv.port).parse().unwrap())
            .await
            .unwrap();
        let body = serde_json::to_vec(&payload(true)).unwrap();
        let head = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {}\r\n\
             x-conversation-id: {conv}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            support::server::TOKEN,
            body.len()
        );
        s.write_all(head.as_bytes()).await.unwrap();
        s.write_all(&body).await.unwrap();
        // The fake replies at once; the gateway is now blocked writing the held text.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let retry = spawn_post(&srv, &conv, payload(false));
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut raw = Vec::new();
        let mut buf = vec![0u8; 65536];
        let read_all = async {
            loop {
                let n = s.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
                if raw.len() > 64 && String::from_utf8_lossy(&raw[raw.len() - 64..]).contains("[DONE]") {
                    break;
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(20), read_all).await;
        drop(s);

        let (status, rbody) = tokio::time::timeout(Duration::from_secs(30), retry)
            .await
            .expect("the retry never answered")
            .unwrap();
        assert_eq!(status, 200, "iteration {i}: {rbody}");
        let got = content(&rbody);
        assert!(
            got.starts_with(mark),
            "iteration {i}: the retry ran as an empty delta; it answered {:?} instead of the rebuilt reply",
            &got[..got.len().min(60)]
        );
    }
}

// ---------------------------------------------------------------------------------------------
// G8 (S6): text_too_large cancels the agent and drains the session
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g08_text_too_large_cancels_and_drains() {
    let adapter = BigAdapter::default();
    let srv = start_with_adapter(|_| {}, Arc::new(adapter.clone())).await;
    let mut first = srv.post("g8", chat(vec![user("#big")], true)).await;
    let text = read_stream_to_end(&mut first, Duration::from_secs(20)).await;
    assert!(text.contains("text_too_large"), "setup: no text_too_large chunk");

    let second = srv.post("g8", chat(vec![user("after")], false)).await;
    assert_eq!(second.status().as_u16(), 200, "setup: the second turn");

    let max = adapter.max_inflight.load(Ordering::SeqCst);
    let cancels = adapter.cancels.load(Ordering::SeqCst);
    assert_eq!(
        max, 1,
        "two sends in flight on one session after text_too_large (cancels={cancels})"
    );
    assert!(cancels >= 1, "the agent was never cancelled");
}

// ---------------------------------------------------------------------------------------------
// G9 (S7): the repair loop reads past a non-text event
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g09_repair_reply_with_a_non_text_event_completes() {
    let adapter = RepairAdapter::default();
    let srv = start_with_adapter(
        |cfg| {
            cfg.profiles.get_mut("test").unwrap().deadline_seconds = 4;
        },
        Arc::new(adapter.clone()),
    )
    .await;
    let mut body = chat(vec![user("hi")], false);
    body["tools"] = json!([{"type":"function","function":{"name":"noop","parameters":{"type":"object"}}}]);
    let res = srv.post("g9", body).await;
    let status = res.status().as_u16();
    let text = res.text().await.unwrap();
    assert_eq!(
        status,
        200,
        "repair turn stalled until the deadline: {}",
        &text[..text.len().min(200)]
    );
    assert!(text.contains(&"a".repeat(300)), "repair text lost");
    assert_eq!(adapter.turns.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------------------------------------
// G10 (N1): keepalive bytes are exactly `: keepalive\n\n`
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn g10_keepalives_are_exactly_the_bridges_bytes() {
    let srv = start(|cfg| {
        cfg.profiles.get_mut("test").unwrap().keepalive_ms = Some(100);
    })
    .await;
    let mut res = srv.post("g10", chat(vec![user("ka #slow 700")], true)).await;
    let text = read_stream_to_end(&mut res, Duration::from_secs(10)).await;
    let comments: Vec<&str> = text.split("\n\n").filter(|e| e.starts_with(':')).collect();
    assert!(!comments.is_empty(), "setup: no keepalive seen in {text:?}");
    assert!(
        comments.iter().all(|c| *c == ": keepalive"),
        "keepalives are not ': keepalive\\n\\n': {comments:?}"
    );
    assert!(
        !text.contains("\n\n\n"),
        "extra blank lines in the stream: {text:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// G13 (b): a command that reaches the actor as it expires is served, not dropped
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn g13b_idle_expiry_does_not_lose_a_command() {
    let (mgr, _temp) = manager(GateAdapter::default(), |cfg| {
        cfg.server.conversation_idle_seconds = 10;
    });
    for i in 0..30 {
        let conv = format!("g13-{i}");
        let msgs = vec![user("hi")];
        // The second turn is sent at the very instant the actor's idle timer fires: its sleep is
        // registered first, so the runtime wakes it first and its command is waiting when the
        // actor polls both.
        let mgr2 = mgr.clone();
        let conv2 = conv.clone();
        let msgs2 = vec![user("hi"), assistant("echo: hi"), user("again")];
        let second = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let (_c, rx) = tokio::sync::oneshot::channel::<()>();
            let r = mgr2.submit_turn(turn_request(&conv2, msgs2, false), rx).await;
            r.map(|_| ()).map_err(|e| e.1.0.error.message)
        });
        tokio::task::yield_now().await;
        let (_c, rx) = tokio::sync::oneshot::channel::<()>();
        mgr.submit_turn(turn_request(&conv, msgs.clone(), false), rx)
            .await
            .unwrap_or_else(|e| panic!("setup turn {i}: {}", e.1.0.error.message));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let r = second.await.unwrap();
        assert!(
            r.is_ok(),
            "iteration {i}: a command arriving at expiry was lost: {r:?}"
        );
    }
}
